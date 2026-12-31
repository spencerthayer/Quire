//! Phase 7 tests: feed rules, profiles, the activity log, notifications, and login.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, Request, StatusCode, header};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use http_body_util::BodyExt;
use quire::articles::extractor::extract_from_feed_text;
use quire::articles::{claim_next_extraction_job, complete_extraction_job};
use quire::config::AppConfig;
use quire::db;
use quire::editions::profiles::{Profile, list_profiles, save_profile};
use quire::events::{EventRow, list_events, record_feed_health};
use quire::feeds::rules::{FeedRules, extraction_rules};
use quire::feeds::{self, NewFeedInput};
use quire::web::{AppState, create_router};
use tempfile::TempDir;
use tower::ServiceExt;

const CSRF: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

async fn setup(overrides: &[(&str, &str)]) -> (TempDir, AppState) {
    let tmp = TempDir::new().unwrap();
    let mut env = HashMap::from([
        (
            "QUIRE_DATA_DIR".to_string(),
            tmp.path().display().to_string(),
        ),
        (
            "QUIRE_DATABASE_URL".to_string(),
            format!("sqlite://{}", tmp.path().join("a.db").display()),
        ),
    ]);
    for (key, value) in overrides {
        env.insert(key.to_string(), value.to_string());
    }
    let config = AppConfig::from_map(&env).unwrap();
    let pool = db::init_pool(&config.database_url, &config.data_dir)
        .await
        .unwrap();
    (tmp, AppState::new(pool, config))
}

async fn add_feed(st: &AppState, name: &str, tags: &str, rules: FeedRules) -> i64 {
    let input = NewFeedInput {
        name: name.to_string(),
        feed_url: format!("https://example.com/{name}.xml"),
        tags: tags.to_string(),
        rules,
        ..Default::default()
    };
    feeds::create_feed(&st.db, input).await.unwrap().id
}

/// Store an article whose full text comes from the feed.
async fn add_article(st: &AppState, feed: i64, name: &str, words: usize) {
    let text = format!("<p>{}</p>", "word ".repeat(words));
    let id = sqlx::query(
        "INSERT INTO articles (feed_id, canonical_url, title, description, extracted_content_type)
         VALUES (?, ?, ?, ?, 'none')",
    )
    .bind(feed)
    .bind(format!("https://example.com/{name}"))
    .bind(name)
    .bind(&text)
    .execute(&st.db)
    .await
    .unwrap()
    .last_insert_rowid();
    for sql in [
        "INSERT INTO article_feed_sources (article_id, feed_id) VALUES (?1, ?2)",
        "INSERT INTO article_extraction_jobs (article_id, status) SELECT ?1, 'queued' WHERE ?2 > 0",
    ] {
        sqlx::query(sql)
            .bind(id)
            .bind(feed)
            .execute(&st.db)
            .await
            .unwrap();
    }
    let job = claim_next_extraction_job(&st.db).await.unwrap().unwrap();
    let outcome = extract_from_feed_text(&job.canonical_url, job.description.clone()).await;
    assert!(
        complete_extraction_job(&st.db, &job, &outcome)
            .await
            .unwrap()
    );
}

async fn events(st: &AppState) -> Vec<EventRow> {
    list_events(&st.db, 50).await.unwrap()
}

async fn send(st: &AppState, request: Request<Body>) -> (StatusCode, String) {
    let response = create_router(st.clone()).oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&bytes).to_string())
}

async fn post(st: &AppState, uri: &str, form: &str) -> (StatusCode, String) {
    let request = Request::post(uri)
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .header(header::COOKIE, format!("quire_csrf={CSRF}"))
        .body(Body::from(format!("csrf_token={CSRF}&{form}")))
        .unwrap();
    send(st, request).await
}

#[tokio::test]
async fn profiles_select_by_tag_and_length() {
    let (_tmp, st) = setup(&[]).await;
    let rules = FeedRules {
        min_words: 50,
        use_feed_text: true,
        ..Default::default()
    };
    let tech = add_feed(&st, "tech", "Tech, News", rules).await;
    let other = add_feed(&st, "other", "biotech", FeedRules::default()).await;
    add_article(&st, tech, "too-short-for-feed", 49).await;
    add_article(&st, tech, "medium", 50).await;
    add_article(&st, tech, "long", 300).await;
    add_article(&st, other, "other-tag", 300).await;
    assert_eq!(extraction_rules(&st.db, 1).await.unwrap(), (true, None));

    for (tags, min_words, expected) in [
        ("tech", 0, vec!["long", "medium"]),
        ("sports, TECH", 200, vec!["long"]),
        ("", 0, vec!["long", "medium", "other-tag"]),
    ] {
        let profile = Profile {
            name: format!("{tags} {min_words}"),
            tags: tags.to_string(),
            min_words,
            enabled: false,
            ..Default::default()
        };
        let id = save_profile(&st.db, &profile).await.unwrap();
        let form = format!("days=1&profile_id={id}");
        assert_eq!(post(&st, "/editions", &form).await.0, StatusCode::SEE_OTHER);
        assert!(
            st.coordinator
                .edition_worker()
                .process_next()
                .await
                .unwrap()
        );
        let titles: Vec<(String,)> = sqlx::query_as(
            "SELECT a.title FROM edition_articles e INNER JOIN articles a ON a.id = e.article_id
             WHERE e.edition_id = (SELECT MAX(id) FROM editions) ORDER BY a.title",
        )
        .fetch_all(&st.db)
        .await
        .unwrap();
        let titles: Vec<&str> = titles.iter().map(|(t,)| t.as_str()).collect();
        assert_eq!(titles, expected, "{tags:?} {min_words}");
        // Its editions outlive a profile.
        let deleted = post(&st, &format!("/profiles/{id}/delete"), "").await;
        assert_eq!(deleted.0, StatusCode::SEE_OTHER);
    }
    let log = events(&st).await;
    assert_eq!(log.len(), 3);
    assert_eq!(log[0].kind, "edition_ready");
    assert!(log[0].message.ends_with(": 3 articles."));
}

#[tokio::test]
async fn changed_keywords_fetch_the_whole_feed_again() {
    let (_tmp, st) = setup(&[]).await;
    let id = add_feed(&st, "f", "", FeedRules::default()).await;
    sqlx::query("UPDATE feeds SET etag = 'x', last_modified = 'y'")
        .execute(&st.db)
        .await
        .unwrap();
    let base = "name=f&feed_url=https%3A%2F%2Fexample.com%2Ff.xml";
    let uri = format!("/feeds/{id}");
    let feed = || async { feeds::get_feed_by_id(&st.db, id).await.unwrap() };

    let form = format!("{base}&min_words=10&content_selector=.post&use_feed_text=true");
    assert_eq!(post(&st, &uri, &form).await.0, StatusCode::SEE_OTHER);
    assert_eq!(feed().await.etag.as_deref(), Some("x"));
    assert_eq!(feed().await.rules.min_words, 10);

    let form = format!("{base}&block_keywords=ads%2C+sponsored++post");
    assert_eq!(post(&st, &uri, &form).await.0, StatusCode::SEE_OTHER);
    assert_eq!(feed().await.rules.block_keywords, "ads, sponsored post");
    assert_eq!(
        (feed().await.etag, feed().await.last_modified),
        (None, None)
    );

    for invalid in ["min_words=x", "min_words=-1", "content_selector=div%5B"] {
        let (status, page) = post(&st, &uri, &format!("{base}&{invalid}")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
        assert!(page.contains("alert-error"));
    }
}

type Received = Arc<Mutex<Vec<(HeaderMap, String)>>>;

/// A notification server that answers with the given statuses, then 200.
async fn notification_server(statuses: &[u16]) -> (String, Received) {
    let received = Received::default();
    let statuses = Arc::new(Mutex::new(statuses.to_vec()));
    let app = Router::new()
        .fallback(
            |State((received, statuses)): State<(Received, Arc<Mutex<Vec<u16>>>)>,
             headers: HeaderMap,
             body: String| async move {
                received.lock().unwrap().push((headers, body));
                let mut statuses = statuses.lock().unwrap();
                let status = if statuses.is_empty() {
                    200
                } else {
                    statuses.remove(0)
                };
                StatusCode::from_u16(status).unwrap()
            },
        )
        .with_state((received.clone(), statuses));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/topic-secret", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, received)
}

async fn fail_feed(st: &AppState) {
    let mut tx = st.db.begin().await.unwrap();
    for failures in 0..5 {
        record_feed_health(&mut tx, "Néws", failures, failures + 1, Some("HTTP 500"))
            .await
            .unwrap();
    }
    record_feed_health(&mut tx, "Néws", 5, 0, None)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}

#[tokio::test]
async fn notifies_once_per_event_and_retries() {
    let (url, received) = notification_server(&[503]).await;
    let (_tmp, st) = setup(&[("QUIRE_NOTIFY_URL", &url), ("QUIRE_NOTIFY_TOKEN", "tk")]).await;
    fail_feed(&st).await;
    let notifier = st.coordinator.notifier();
    assert!(notifier.process_next().await.unwrap());
    assert!(notifier.process_next().await.unwrap());
    assert!(!notifier.process_next().await.unwrap(), "waits to retry");
    sqlx::query("UPDATE events SET notify_next_at = NULL")
        .execute(&st.db)
        .await
        .unwrap();
    assert!(notifier.process_next().await.unwrap());
    assert!(!notifier.process_next().await.unwrap());
    {
        let received = received.lock().unwrap();
        assert_eq!(received.len(), 3);
        let (headers, body) = &received[0];
        assert_eq!(headers["title"], "Quire: Feed failing");
        assert_eq!(headers["priority"], "high");
        assert_eq!(headers["authorization"], "Bearer tk");
        assert_eq!(body, "Néws failed 3 times in a row. HTTP 500");
        assert_eq!(received[1].1, "Néws works again.");
    }
    assert!(
        events(&st)
            .await
            .iter()
            .all(|e| e.notify_status.as_deref() == Some("sent"))
    );

    // Only problems, as JSON. A test is always sent.
    let form = "notify_events=failures&notify_format=json";
    assert_eq!(post(&st, "/settings", form).await.0, StatusCode::SEE_OTHER);
    fail_feed(&st).await;
    assert_eq!(
        post(&st, "/activity/test", "").await.0,
        StatusCode::SEE_OTHER
    );
    while notifier.process_next().await.unwrap() {}
    let kinds: Vec<String> = received.lock().unwrap()[3..]
        .iter()
        .map(|(_, body)| serde_json::from_str::<serde_json::Value>(body).unwrap())
        .map(|body| body["event"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(kinds, ["feed_failing", "test"]);

    for uri in ["/activity", "/settings"] {
        let page = send(&st, Request::get(uri).body(Body::empty()).unwrap()).await;
        assert_eq!(page.0, StatusCode::OK);
        assert!(!page.1.contains("topic-secret"), "{uri}");
    }
}

#[tokio::test]
async fn events_without_an_address_are_not_sent_later() {
    let (_tmp, st) = setup(&[]).await;
    fail_feed(&st).await;
    while st.coordinator.notifier().process_next().await.unwrap() {}
    let log = events(&st).await;
    assert_eq!(log.len(), 2);
    assert!(log.iter().all(|e| e.notify_status.is_none()));
    assert_eq!(
        post(&st, "/activity/test", "").await.0,
        StatusCode::CONFLICT
    );
}

#[tokio::test]
async fn login_protects_everything_but_the_health_check() {
    let (_tmp, st) = setup(&[
        ("QUIRE_AUTH_USERNAME", "sam"),
        ("QUIRE_AUTH_PASSWORD", "pä:ss"),
    ])
    .await;
    let get = |uri: &str, login: Option<String>| {
        let mut request = Request::get(uri);
        if let Some(login) = login {
            request = request.header(header::AUTHORIZATION, login);
        }
        request.body(Body::empty()).unwrap()
    };
    let basic = |login: &str| Some(format!("Basic {}", STANDARD.encode(login)));

    assert_eq!(send(&st, get("/health", None)).await.0, StatusCode::OK);
    for uri in ["/", "/settings", "/static/styles.css", "/health/", "/nope"] {
        assert_eq!(
            send(&st, get(uri, None)).await.0,
            StatusCode::UNAUTHORIZED,
            "{uri}"
        );
    }
    assert_eq!(
        post(&st, "/feeds/fetch-all", "").await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send(&st, get("/", basic("sam:wrong"))).await.0,
        StatusCode::UNAUTHORIZED
    );
    let (status, page) = send(&st, get("/settings", basic("sam:pä:ss"))).await;
    assert_eq!(status, StatusCode::OK);
    assert!(!page.contains("pä:ss"));

    for incomplete in ["QUIRE_AUTH_USERNAME", "QUIRE_AUTH_PASSWORD"] {
        let env = HashMap::from([(incomplete.to_string(), "x".to_string())]);
        assert!(AppConfig::from_map(&env).is_err(), "{incomplete}");
    }
}

#[tokio::test]
async fn upgrade_turns_saved_schedules_into_profiles() {
    let tmp = TempDir::new().unwrap();
    let url = format!("sqlite://{}", tmp.path().join("old.db").display());
    let options: sqlx::sqlite::SqliteConnectOptions = url.parse().unwrap();
    let options = options.create_if_missing(true);
    let mut old = sqlx::migrate!("./migrations");
    old.migrations.to_mut().retain(|m| m.version <= 10);
    db::run_migrations(&old, &options).await.unwrap();
    let pool = sqlx::SqlitePool::connect_with(options).await.unwrap();
    sqlx::raw_sql(
        "INSERT INTO settings (key, value) VALUES
             ('edition_daily_enabled', 'false'), ('edition_weekly_enabled', 'true'),
             ('edition_weekday', 'friday'), ('edition_time', '18:30'),
             ('edition_max_articles', '7'), ('edition_briefing', 'false'),
             ('elevenreader_auto', 'true'), ('timezone', 'UTC');
         INSERT INTO editions (title, publication_date, trigger_type, status) VALUES
             ('Daily', '2026-12-01', 'daily', 'completed'),
             ('Weekly', '2026-12-04', 'weekly', 'completed'),
             ('Own', '2026-12-05', 'manual', 'completed');",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;

    let pool = db::init_pool(&url, tmp.path()).await.unwrap();
    let profiles = list_profiles(&pool).await.unwrap();
    assert_eq!(profiles.len(), 1);
    let p = &profiles[0];
    assert_eq!(
        (p.name.as_str(), p.schedule().as_str()),
        ("Weekly Edition", "Friday at 18:30")
    );
    assert_eq!((p.max_articles, p.max_per_feed), (7, 5));
    assert!(p.enabled && p.deliver && !p.briefing);
    let editions: Vec<(String, bool, Option<i64>)> =
        sqlx::query_as("SELECT title, scheduled, profile_id FROM editions ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        editions,
        [
            ("Daily".to_string(), true, None),
            ("Weekly".to_string(), true, Some(p.id)),
            ("Own".to_string(), false, None),
        ]
    );
    let settings = db::get_all_settings(&pool).await.unwrap();
    assert_eq!(settings.len(), 1, "only unrelated settings remain");
}
