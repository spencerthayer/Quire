//! Phase 6 tests. ElevenReader and its sign-in service are a local scripted fixture.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, Request, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router};
use http_body_util::BodyExt;
use quire::config::{AppConfig, SecretString};
use quire::db;
use quire::delivery::elevenreader::ElevenReader;
use quire::editions::profiles::{Profile, save_profile};
use quire::editions::{self, EditionRow};
use quire::web::{AppState, create_router};
use serde_json::{Value, json};
use tempfile::TempDir;
use tower::ServiceExt;

const CSRF: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const REFRESH: &str = "refresh-secret";

/// `(path, authorization, body)`
type Received = (String, String, String);

#[derive(Clone, Default)]
struct Service {
    replies: Arc<Mutex<VecDeque<(u16, Value)>>>,
    received: Arc<Mutex<Vec<Received>>>,
}

impl Service {
    fn push(&self, status: u16, body: Value) {
        self.replies.lock().unwrap().push_back((status, body));
    }

    fn sign_in(&self, token: &str) {
        self.push(200, json!({"id_token": token, "expires_in": "3600"}));
    }

    fn paths(&self) -> Vec<String> {
        let received = self.received.lock().unwrap();
        received.iter().map(|(path, _, _)| path.clone()).collect()
    }
}

/// With no scripted reply left, the request hangs.
async fn handle(
    State(service): State<Service>,
    uri: Uri,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let authorization = headers
        .get(header::AUTHORIZATION)
        .map(|v| v.to_str().unwrap().to_string())
        .unwrap_or_default();
    service.received.lock().unwrap().push((
        uri.path().to_string(),
        authorization,
        String::from_utf8_lossy(&body).to_string(),
    ));
    let reply = service.replies.lock().unwrap().pop_front();
    let Some((status, body)) = reply else {
        return std::future::pending().await;
    };
    let status = StatusCode::from_u16(status).unwrap();
    ([(header::RETRY_AFTER, "7200")], (status, Json(body))).into_response()
}

async fn setup(overrides: &[(&str, &str)]) -> (TempDir, AppState, Service) {
    let service = Service::default();
    let app = Router::new().fallback(handle).with_state(service.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let (tmp, st) = setup_at(overrides, addr).await;
    (tmp, st, service)
}

async fn setup_at(overrides: &[(&str, &str)], addr: SocketAddr) -> (TempDir, AppState) {
    let tmp = TempDir::new().unwrap();
    let mut env: HashMap<String, String> = [
        ("QUIRE_DATA_DIR", tmp.path().display().to_string()),
        (
            "QUIRE_DATABASE_URL",
            format!("sqlite://{}", tmp.path().join("d.db").display()),
        ),
        ("QUIRE_TIMEZONE", "UTC".to_string()),
        ("QUIRE_ELEVENREADER_REFRESH_TOKEN", REFRESH.to_string()),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect();
    for (key, value) in overrides {
        env.insert(key.to_string(), value.to_string());
    }
    let config = AppConfig::from_map(&env).unwrap();
    let pool = db::init_pool(&config.database_url, &config.data_dir)
        .await
        .unwrap();
    let mut st = AppState::new(pool, config);
    let client = ElevenReader::with_urls(
        SecretString::new(REFRESH),
        &format!("http://{addr}/token"),
        &format!("http://{addr}/upload"),
    )
    .unwrap();
    st.coordinator.set_delivery(Arc::new(client));
    (tmp, st)
}

/// Insert a finished edition together with its files.
async fn add_edition(st: &AppState) -> i64 {
    let id = sqlx::query(
        "INSERT INTO editions (title, publication_date, status, output_file_path)
         VALUES ('Edition', '2026-12-25', 'completed', 'x')",
    )
    .execute(&st.db)
    .await
    .unwrap()
    .last_insert_rowid();
    std::fs::create_dir_all(editions::editions_dir(&st.config.data_dir)).unwrap();
    for format in ["epub", "txt"] {
        let path = editions::edition_file(&st.config.data_dir, id, format);
        std::fs::write(path, format!("{format} bytes")).unwrap();
    }
    id
}

async fn send(st: &AppState) -> bool {
    st.coordinator
        .delivery_worker()
        .process_next()
        .await
        .unwrap()
}

async fn state(st: &AppState, id: i64) -> (String, String) {
    let EditionRow {
        delivery_status,
        delivery_error,
        ..
    } = editions::get_edition(&st.db, id).await.unwrap();
    (
        delivery_status.unwrap_or_default(),
        delivery_error.unwrap_or_default(),
    )
}

async fn post(st: &AppState, uri: &str, form: &str) -> (StatusCode, String) {
    let request = Request::post(uri)
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .header(header::COOKIE, format!("quire_csrf={CSRF}"))
        .body(Body::from(form.to_string()))
        .unwrap();
    let response = create_router(st.clone()).oneshot(request).await.unwrap();
    let location = response
        .headers()
        .get(header::LOCATION)
        .map(|v| v.to_str().unwrap().to_string())
        .unwrap_or_default();
    (response.status(), location)
}

async fn request_delivery(st: &AppState, id: i64) -> String {
    let form = format!("csrf_token={CSRF}");
    post(st, &format!("/editions/{id}/deliver"), &form).await.1
}

async fn page(st: &AppState, uri: &str) -> String {
    let request = Request::get(uri).body(Body::empty()).unwrap();
    let response = create_router(st.clone()).oneshot(request).await.unwrap();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(bytes.to_vec()).unwrap()
}

#[tokio::test]
async fn uploads_with_one_sign_in_and_never_twice() {
    let (_tmp, st, service) = setup(&[]).await;
    let (first, second) = (add_edition(&st).await, add_edition(&st).await);
    assert!(!send(&st).await, "nothing is sent without a request");
    assert!(page(&st, "/editions").await.contains("/editions/1/deliver"));

    for id in [first, second] {
        assert!(request_delivery(&st, id).await.ends_with("delivery_queued"));
    }
    service.sign_in("access-1");
    service.push(200, json!({"read_id": "u:abc"}));
    service.push(200, json!({"unknown": true}));
    assert!(send(&st).await && send(&st).await && !send(&st).await);
    assert_eq!(state(&st, first).await.0, "delivered");
    assert_eq!(state(&st, second).await.0, "delivered");
    assert_eq!(service.paths(), ["/token", "/upload", "/upload"]);
    {
        let received = service.received.lock().unwrap();
        assert!(received[0].2.contains("grant_type=refresh_token"));
        assert!(received[0].2.contains(REFRESH));
        assert_eq!(received[1].1, "Bearer access-1");
        let upload = &received[1].2;
        assert!(upload.contains("name=\"from_document\""));
        assert!(upload.contains("filename=\"quire-2026-12-25-1.epub\""));
        assert!(upload.contains("application/epub+zip") && upload.contains("epub bytes"));
        assert!(!upload.contains(REFRESH));
    }
    let (reference,): (Option<String>,) =
        sqlx::query_as("SELECT delivery_ref FROM editions WHERE id = ?")
            .bind(first)
            .fetch_one(&st.db)
            .await
            .unwrap();
    assert_eq!(reference.as_deref(), Some("u:abc"));

    let answer = request_delivery(&st, first).await;
    assert!(answer.ends_with("delivery_already_requested"));
    assert!(!send(&st).await);
    assert!(!page(&st, "/editions").await.contains("/deliver\""));
}

#[tokio::test]
async fn retries_only_when_nothing_was_accepted() {
    let (_tmp, st, service) = setup(&[("QUIRE_ELEVENREADER_FORMAT", "txt")]).await;
    let id = add_edition(&st).await;
    request_delivery(&st, id).await;
    service.sign_in("access-1");
    for attempt in 1..=6 {
        service.push(429, json!({"detail": {"message": "Slow down access-1"}}));
        assert!(send(&st).await);
        let (status, error) = state(&st, id).await;
        assert_eq!(status, if attempt < 6 { "queued" } else { "failed" });
        assert!(
            error.ends_with("(HTTP 429): Slow down [REDACTED]"),
            "{error}"
        );
        assert!(!send(&st).await, "waits before retrying");
        // The server asked for two hours.
        let (wait,): (f64,) = sqlx::query_as(
            "SELECT (julianday(delivery_next_at) - julianday('now')) * 24 FROM editions",
        )
        .fetch_one(&st.db)
        .await
        .unwrap();
        assert!(attempt == 6 || (1.9..2.1).contains(&wait), "{wait}");
        sqlx::query("UPDATE editions SET delivery_next_at = NULL")
            .execute(&st.db)
            .await
            .unwrap();
    }
    assert!(!send(&st).await);
    assert!(service.received.lock().unwrap()[1].2.contains("txt bytes"));

    for (status, body, expected) in [
        (500, json!({}), "may have arrived"),
        (
            413,
            json!({"detail": "Too large"}),
            "refused the file (HTTP 413): Too large",
        ),
    ] {
        assert!(page(&st, "/editions").await.contains("Try Again"));
        request_delivery(&st, id).await;
        service.push(status, body);
        assert!(send(&st).await);
        let (status, error) = state(&st, id).await;
        assert_eq!(status, "failed");
        assert!(error.contains(expected), "{error}");
    }
}

#[tokio::test]
async fn renews_a_revoked_sign_in_once_and_reports_a_bad_token() {
    let (_tmp, st, service) = setup(&[]).await;
    let id = add_edition(&st).await;
    request_delivery(&st, id).await;
    service.sign_in("old");
    service.push(401, json!({}));
    service.sign_in("new");
    service.push(200, json!({"read": {"read_id": "r"}}));
    assert!(send(&st).await);
    assert_eq!(state(&st, id).await.0, "delivered");
    assert_eq!(service.received.lock().unwrap()[3].1, "Bearer new");

    let id = add_edition(&st).await;
    request_delivery(&st, id).await;
    service.push(401, json!({}));
    service.push(400, json!({"error": {"message": "INVALID_REFRESH_TOKEN"}}));
    assert!(send(&st).await);
    let (status, error) = state(&st, id).await;
    assert_eq!(status, "failed");
    assert!(error.contains("Set a new QUIRE_ELEVENREADER_REFRESH_TOKEN"));
}

#[tokio::test]
async fn unreachable_service_is_retried() {
    // Port 1 refuses connections.
    let (_tmp, st) = setup_at(&[], "127.0.0.1:1".parse().unwrap()).await;
    let id = add_edition(&st).await;
    request_delivery(&st, id).await;
    assert!(send(&st).await);
    let (status, error) = state(&st, id).await;
    assert_eq!(status, "queued");
    assert!(error.contains("Could not reach"));
}

#[tokio::test]
async fn interrupted_uploads_are_not_repeated() {
    let (_tmp, st, service) = setup(&[]).await;
    let id = add_edition(&st).await;
    request_delivery(&st, id).await;
    service.sign_in("access");
    let handle = st
        .coordinator
        .spawn_background_loop(Duration::from_millis(20));
    tokio::time::timeout(Duration::from_secs(5), async {
        while service.paths().len() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("background worker did not upload");
    st.coordinator.signal_shutdown();
    let clean = tokio::time::timeout(Duration::from_secs(5), handle).await;
    assert!(clean.unwrap().unwrap());
    assert!(state(&st, id).await.1.contains("check your library"));

    sqlx::query("UPDATE editions SET delivery_status = 'sending', delivery_error = NULL")
        .execute(&st.db)
        .await
        .unwrap();
    st.coordinator.recover_startup_state().await.unwrap();
    let (status, error) = state(&st, id).await;
    assert_eq!(status, "failed");
    assert!(error.contains("check your library"));
}

#[tokio::test]
async fn sends_scheduled_editions_only_when_turned_on() {
    for (deliver, token, scheduled, expected) in [
        (true, REFRESH, true, "queued"),
        (true, REFRESH, false, ""),
        (false, REFRESH, true, ""),
        (true, "", true, ""),
    ] {
        let (_tmp, st, _service) = setup(&[("QUIRE_ELEVENREADER_REFRESH_TOKEN", token)]).await;
        let profile = Profile {
            deliver,
            enabled: false,
            ..Default::default()
        };
        let profile = save_profile(&st.db, &profile).await.unwrap();
        sqlx::query(
            "INSERT INTO articles (canonical_url, title, extracted_content, extracted_content_type)
             VALUES ('https://example.com/a', 'A', '<p>Text</p>', 'html')",
        )
        .execute(&st.db)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO editions
                 (title, publication_date, scheduled, profile_id, window_start, window_end)
             VALUES ('E', '2026-12-25', ?, ?, '2000-01-01T00:00:00Z', '2099-01-01T00:00:00Z')",
        )
        .bind(scheduled)
        .bind(profile)
        .execute(&st.db)
        .await
        .unwrap();
        assert!(
            st.coordinator
                .edition_worker()
                .process_next()
                .await
                .unwrap()
        );
        assert_eq!(state(&st, 1).await.0, expected, "{deliver} {scheduled}");
    }
}

#[tokio::test]
async fn protects_the_token_and_validates_requests() {
    let (_tmp, st, _service) = setup(&[]).await;
    let id = add_edition(&st).await;
    let deliver = format!("/editions/{id}/deliver");
    let ok = format!("csrf_token={CSRF}");
    assert_eq!(
        post(&st, &deliver, "csrf_token=bad").await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        post(&st, "/editions/99/deliver", &ok).await.0,
        StatusCode::NOT_FOUND
    );
    sqlx::query("UPDATE editions SET output_file_path = NULL")
        .execute(&st.db)
        .await
        .unwrap();
    assert_eq!(post(&st, &deliver, &ok).await.0, StatusCode::CONFLICT);
    let invalid = format!("{ok}&elevenreader_format=pdf");
    assert_eq!(
        post(&st, "/settings", &invalid).await.0,
        StatusCode::BAD_REQUEST
    );
    for uri in ["/settings", "/editions", "/"] {
        assert!(!page(&st, uri).await.contains(REFRESH), "{uri}");
    }

    let (_tmp, st, _service) = setup(&[("QUIRE_ELEVENREADER_REFRESH_TOKEN", "")]).await;
    add_edition(&st).await;
    assert_eq!(post(&st, &deliver, &ok).await.0, StatusCode::CONFLICT);
    let html = page(&st, "/editions").await;
    assert!(html.contains("unofficial API") && !html.contains("/deliver\""));
}
