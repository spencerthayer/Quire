//! Phase 4 tests. The model server is a local fixture that returns scripted replies.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, Request, StatusCode, Uri, header};
use axum::{Json, Router};
use http_body_util::BodyExt;
use quire::ai::worker::AiStep;
use quire::ai::{self, AiSettings};
use quire::articles::prune_expired_articles;
use quire::config::AppConfig;
use quire::db;
use quire::web::{AppState, create_router};
use serde_json::{Value, json};
use tempfile::TempDir;
use tower::ServiceExt;

const CSRF: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const KEY: &str = "sk-test-secret";

struct Received {
    path: String,
    authorization: Option<String>,
    body: Value,
}

#[derive(Clone, Default)]
struct Model {
    replies: Arc<Mutex<VecDeque<(u16, Value)>>>,
    received: Arc<Mutex<Vec<Received>>>,
}

impl Model {
    async fn start() -> (Self, SocketAddr) {
        let model = Self::default();
        let app = Router::new().fallback(handle).with_state(model.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (model, addr)
    }

    fn push(&self, status: u16, body: Value) {
        self.replies.lock().unwrap().push_back((status, body));
    }

    fn requests(&self) -> usize {
        self.received.lock().unwrap().len()
    }
}

/// With no scripted reply left, the request hangs.
async fn handle(
    State(model): State<Model>,
    uri: Uri,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    model.received.lock().unwrap().push(Received {
        path: uri.path().to_string(),
        authorization: headers
            .get(header::AUTHORIZATION)
            .map(|v| v.to_str().unwrap().to_string()),
        body,
    });
    let reply = model.replies.lock().unwrap().pop_front();
    match reply {
        Some((status, body)) => (StatusCode::from_u16(status).unwrap(), Json(body)),
        None => std::future::pending().await,
    }
}

fn openai_reply(content: &str) -> Value {
    json!({
        "choices": [{"message": {"content": content}, "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 1000, "completion_tokens": 100},
    })
}

fn analysis(relevance: i64, summary: &str) -> String {
    json!({
        "category": "Science", "topics": ["Space", "Moon"],
        "relevance": relevance, "summary": summary,
    })
    .to_string()
}

/// OpenAI-compatible, $2 in and $10 out per million tokens, automatic analysis on.
async fn setup(addr: SocketAddr, overrides: &[(&str, &str)]) -> (TempDir, AppState) {
    let tmp = TempDir::new().unwrap();
    let mut env: HashMap<String, String> = [
        ("QUIRE_AI_ENABLED", "true"),
        ("QUIRE_AI_PROVIDER", "openai"),
        ("QUIRE_AI_BASE_URL", &format!("http://{addr}/v1")),
        ("QUIRE_AI_MODEL", "test-model"),
        ("QUIRE_AI_API_KEY", KEY),
        ("QUIRE_AI_TOPIC_PROFILE", "Space exploration"),
        ("QUIRE_AI_INPUT_PRICE", "2"),
        ("QUIRE_AI_OUTPUT_PRICE", "10"),
        ("QUIRE_DATA_DIR", &tmp.path().display().to_string()),
        (
            "QUIRE_DATABASE_URL",
            &format!("sqlite://{}", tmp.path().join("ai.db").display()),
        ),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    for (key, value) in overrides {
        env.insert(key.to_string(), value.to_string());
    }
    let config = AppConfig::from_map(&env).unwrap();
    let pool = db::init_pool(&config.database_url, &config.data_dir)
        .await
        .unwrap();
    (tmp, AppState::new(pool, config))
}

/// Insert an article discovered `days_ago`; an empty body means headline only.
async fn add_article(st: &AppState, name: &str, body: &str, days_ago: i64) -> i64 {
    sqlx::query(
        "INSERT INTO articles (canonical_url, title, extracted_content, extracted_content_type, discovered_at)
         VALUES (?, ?, NULLIF(?3, ''), CASE ?3 WHEN '' THEN 'none' ELSE 'html' END,
                 strftime('%Y-%m-%dT%H:%M:%SZ', 'now', -?4 || ' days'))",
    )
    .bind(format!("https://example.com/{name}"))
    .bind(format!("Title {name}"))
    .bind(body)
    .bind(days_ago)
    .execute(&st.db)
    .await
    .unwrap()
    .last_insert_rowid()
}

async fn step(st: &AppState) -> AiStep {
    st.coordinator.ai_worker().process_next().await.unwrap()
}

/// `(status, attempts, last_error)`
async fn job(st: &AppState, article_id: i64) -> (String, i64, Option<String>) {
    sqlx::query_as("SELECT status, attempts, last_error FROM ai_jobs WHERE article_id = ?")
        .bind(article_id)
        .fetch_one(&st.db)
        .await
        .unwrap()
}

/// `(rows, cost in millionths of a dollar, estimated rows)`
async fn ledger(st: &AppState) -> (i64, i64, i64) {
    sqlx::query_as(
        "SELECT COUNT(*), COALESCE(SUM(cost_microusd), 0), COALESCE(SUM(estimated), 0) FROM ai_usage",
    )
    .fetch_one(&st.db)
    .await
    .unwrap()
}

async fn make_retry_due(st: &AppState) {
    sqlx::query("UPDATE ai_jobs SET next_eligible_at = '2000-01-01T00:00:00Z'")
        .execute(&st.db)
        .await
        .unwrap();
}

async fn get(st: &AppState, uri: &str) -> (StatusCode, String) {
    send(st, Request::get(uri).body(Body::empty()).unwrap()).await
}

async fn post(st: &AppState, uri: &str, form: &str) -> (StatusCode, String) {
    let request = Request::post(uri)
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .header(header::COOKIE, format!("quire_csrf={CSRF}"))
        .body(Body::from(format!("csrf_token={CSRF}&{form}")))
        .unwrap();
    send(st, request).await
}

async fn send(st: &AppState, request: Request<Body>) -> (StatusCode, String) {
    let response = create_router(st.clone()).oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

#[tokio::test]
async fn analyzes_an_article_and_records_the_real_cost() {
    let (model, addr) = Model::start().await;
    let (_tmp, st) = setup(addr, &[]).await;
    let id = add_article(&st, "moon", "<p>A probe <b>landed</b> on the Moon.</p>", 0).await;
    model.push(
        200,
        openai_reply(&analysis(140, "A probe landed.<script>x</script>")),
    );

    assert_eq!(step(&st).await, AiStep::Processed);
    {
        let received = model.received.lock().unwrap();
        assert_eq!(received[0].path, "/v1/chat/completions");
        assert_eq!(
            received[0].authorization.as_deref(),
            Some("Bearer sk-test-secret")
        );
        let prompt = received[0].body["messages"][1]["content"].as_str().unwrap();
        assert!(prompt.contains("A probe landed on the Moon."), "{prompt}");
        assert!(prompt.contains("Space exploration"));
    }
    let stored = ai::get_article_analysis(&st.db, id).await.unwrap().unwrap();
    assert_eq!(stored.category, "Science");
    assert_eq!(stored.topics, "Space, Moon");
    assert_eq!(stored.relevance, Some(100), "scores are clamped");
    assert_eq!(job(&st, id).await, ("completed".to_string(), 1, None));
    // 1000 * $2/M + 100 * $10/M = $0.003
    assert_eq!(ledger(&st).await, (1, 3000, 0));

    assert_eq!(step(&st).await, AiStep::Idle, "analyzed only once");

    let (_, page) = get(&st, &format!("/articles/{id}")).await;
    assert!(page.contains("Relevance 100"));
    assert!(!page.contains("<script>x"), "model output must be escaped");
    let (_, page) = get(&st, "/articles?category=Science&min_relevance=90").await;
    assert!(page.contains("Title moon"));
    let (_, page) = get(&st, "/articles?category=Sports").await;
    assert!(!page.contains("Title moon"));
    let (_, page) = get(&st, "/").await;
    assert!(page.contains("Today $0.0030 of $1.00"), "{page}");
}

#[tokio::test]
async fn automatic_analysis_waits_for_extraction_and_skips_old_articles() {
    let (model, addr) = Model::start().await;
    let (_tmp, st) = setup(addr, &[]).await;
    let old = add_article(&st, "old", "<p>Old</p>", 30).await;
    let pending = add_article(&st, "pending", "<p>Fallback</p>", 0).await;
    sqlx::query("INSERT INTO article_extraction_jobs (article_id) VALUES (?)")
        .bind(pending)
        .execute(&st.db)
        .await
        .unwrap();
    assert_eq!(step(&st).await, AiStep::Idle);
    assert_eq!(model.requests(), 0);

    // Old articles are analyzed on request.
    let (status, _) = post(&st, &format!("/articles/{old}/analyze"), "").await;
    assert_eq!(status, StatusCode::SEE_OTHER);
    model.push(200, openai_reply(&analysis(10, "Old news.")));
    assert_eq!(step(&st).await, AiStep::Processed);
    assert_eq!(job(&st, old).await.0, "completed");
}

#[tokio::test]
async fn manual_jobs_run_when_automatic_analysis_is_off() {
    let (model, addr) = Model::start().await;
    let (_tmp, st) = setup(
        addr,
        &[
            ("QUIRE_AI_ENABLED", "false"),
            ("QUIRE_AI_TOPIC_PROFILE", ""),
        ],
    )
    .await;
    // Headline only: a summary would be invented, and there is nothing to score against.
    let id = add_article(&st, "headline", "", 0).await;
    assert_eq!(step(&st).await, AiStep::Idle);

    assert!(ai::enqueue_article_analysis(&st.db, id).await.unwrap());
    model.push(200, openai_reply(&analysis(80, "Invented text.")));
    assert_eq!(step(&st).await, AiStep::Processed);
    let stored = ai::get_article_analysis(&st.db, id).await.unwrap().unwrap();
    assert_eq!((stored.summary, stored.relevance), (None, None));
    assert!(ai::enqueue_article_analysis(&st.db, 999).await.is_err());
}

#[tokio::test]
async fn budget_blocks_the_request_before_it_is_sent() {
    // Worst case is about 4096 * $10/M = $0.041 per request.
    for budget in ["QUIRE_AI_DAILY_BUDGET_USD", "QUIRE_AI_MONTHLY_BUDGET_USD"] {
        let (model, addr) = Model::start().await;
        let (_tmp, st) = setup(addr, &[(budget, "0.05")]).await;
        add_article(&st, "a", "<p>One</p>", 0).await;
        model.push(200, openai_reply(&analysis(1, "One.")));
        assert_eq!(step(&st).await, AiStep::Processed);

        sqlx::query("UPDATE ai_usage SET cost_microusd = 20000")
            .execute(&st.db)
            .await
            .unwrap();
        let blocked = add_article(&st, "b", "<p>Two</p>", 0).await;
        assert!(matches!(step(&st).await, AiStep::Paused(_)));
        assert_eq!(model.requests(), 1);
        assert_eq!(ledger(&st).await.0, 1);
        let (status, attempts, error) = job(&st, blocked).await;
        assert_eq!((status.as_str(), attempts), ("queued", 0));
        assert!(error.unwrap().contains("AI budget of $0.05"));

        // Spending from an earlier month does not count.
        sqlx::query("UPDATE ai_usage SET created_at = '2020-01-01T00:00:00Z'")
            .execute(&st.db)
            .await
            .unwrap();
        model.push(200, openai_reply(&analysis(1, "Two.")));
        assert_eq!(step(&st).await, AiStep::Processed);
    }
}

#[tokio::test]
async fn provider_errors_pause_without_using_up_attempts() {
    let (model, addr) = Model::start().await;
    let (_tmp, st) = setup(addr, &[]).await;
    let id = add_article(&st, "a", "<p>Text</p>", 0).await;
    for _ in 0..4 {
        model.push(401, json!({"error": {"message": format!("Bad key {KEY}")}}));
        assert!(matches!(step(&st).await, AiStep::Paused(_)));
    }
    let (status, attempts, error) = job(&st, id).await;
    assert_eq!((status.as_str(), attempts), ("queued", 0));
    let error = error.unwrap();
    assert!(error.contains("HTTP 401: Bad key [REDACTED]"), "{error}");
    assert_eq!(ledger(&st).await.0, 0, "rejected requests cost nothing");
}

#[tokio::test]
async fn unusable_answers_are_billed_and_retried_up_to_the_limit() {
    let (model, addr) = Model::start().await;
    let (_tmp, st) = setup(addr, &[]).await;
    let id = add_article(&st, "a", "<p>Text</p>", 0).await;

    model.push(200, openai_reply("Sorry, I cannot do that."));
    assert_eq!(step(&st).await, AiStep::Processed);
    assert_eq!(job(&st, id).await.0, "queued");
    assert_eq!(step(&st).await, AiStep::Idle, "waits before retrying");

    // No usage in the reply: the worst-case reservation stays in the ledger.
    make_retry_due(&st).await;
    model.push(200, json!({"unexpected": true}));
    assert_eq!(step(&st).await, AiStep::Processed);
    let (rows, cost, estimated) = ledger(&st).await;
    assert_eq!((rows, estimated), (2, 1));
    assert!(cost > 40_000, "{cost}");

    make_retry_due(&st).await;
    model.push(500, json!({"error": "overloaded"}));
    assert!(matches!(step(&st).await, AiStep::Paused(_)));
    let (status, attempts, error) = job(&st, id).await;
    assert_eq!((status.as_str(), attempts), ("failed", 3));
    assert!(error.unwrap().contains("overloaded"));
    make_retry_due(&st).await;
    assert_eq!(step(&st).await, AiStep::Idle);
}

#[tokio::test]
async fn adapts_to_servers_that_reject_optional_parameters() {
    let (model, addr) = Model::start().await;
    let (_tmp, st) = setup(addr, &[]).await;
    let id = add_article(&st, "a", "<p>Text</p>", 0).await;
    model.push(
        400,
        json!({"error": {"message": "Use 'max_completion_tokens' instead."}}),
    );
    model.push(
        400,
        json!({"error": {"message": "response_format is not supported"}}),
    );
    let fenced = format!(
        "<think>{{hm}}</think>```json\n{}\n```",
        analysis(5, "Text.")
    );
    model.push(200, openai_reply(&fenced));
    assert_eq!(step(&st).await, AiStep::Processed);
    assert_eq!(job(&st, id).await.0, "completed");
    let received = model.received.lock().unwrap();
    let body = received[2].body.as_object().unwrap();
    assert!(body.contains_key("max_completion_tokens"));
    assert!(!body.contains_key("max_tokens") && !body.contains_key("response_format"));
}

#[tokio::test]
async fn ollama_uses_its_native_api_for_free_and_never_sees_the_key() {
    let (model, addr) = Model::start().await;
    let (_tmp, st) = setup(
        addr,
        &[
            ("QUIRE_AI_PROVIDER", "ollama"),
            ("QUIRE_AI_INPUT_PRICE", ""),
            ("QUIRE_AI_OUTPUT_PRICE", ""),
            ("QUIRE_AI_DAILY_BUDGET_USD", "0"),
        ],
    )
    .await;
    let id = add_article(&st, "a", "<p>Text</p>", 0).await;
    model.push(
        200,
        json!({
            "message": {"content": analysis(5, "Text.")},
            "done_reason": "stop", "prompt_eval_count": 50, "eval_count": 20,
        }),
    );
    assert_eq!(step(&st).await, AiStep::Processed);
    assert_eq!(job(&st, id).await.0, "completed");
    assert_eq!(ledger(&st).await, (1, 0, 0));
    let received = model.received.lock().unwrap();
    assert_eq!(received[0].path, "/api/chat");
    assert_eq!(received[0].authorization, None);
    assert_eq!(received[0].body["format"]["type"], "object");
}

#[tokio::test]
async fn writes_a_briefing_with_verified_sources() {
    let (model, addr) = Model::start().await;
    let (_tmp, st) = setup(addr, &[]).await;
    let (status, _) = post(&st, "/briefings", "window_hours=24").await;
    assert_eq!(status, StatusCode::SEE_OTHER);
    assert_eq!(step(&st).await, AiStep::Processed);
    let empty = &ai::list_briefings(&st.db, 1).await.unwrap()[0];
    assert_eq!(empty.status, "failed", "nothing to summarize");
    assert_eq!(model.requests(), 0);

    let mut ids = Vec::new();
    for (name, relevance) in [("low", 10), ("high", 90)] {
        ids.push(add_article(&st, name, "<p>Text</p>", 0).await);
        model.push(
            200,
            openai_reply(&analysis(relevance, &format!("Summary {name}."))),
        );
        assert_eq!(step(&st).await, AiStep::Processed);
    }

    post(&st, "/briefings", "window_hours=24").await;
    model.push(
        200,
        openai_reply(
            &json!({
                "title": "Two stories", "introduction": "Intro.",
                "sections": [
                    {"heading": "Real", "text": "Both happened.", "articles": [2, 1, 2, 9]},
                    {"heading": "Invented", "text": "No source.", "articles": [0, -1, 42]},
                ],
            })
            .to_string(),
        ),
    );
    assert_eq!(step(&st).await, AiStep::Processed);
    {
        let received = model.received.lock().unwrap();
        let prompt = received[2].body["messages"][1]["content"].as_str().unwrap();
        assert!(prompt.contains("[1] Title high"), "most relevant first");
    }

    // The briefing survives the deletion of its articles.
    sqlx::query("UPDATE articles SET discovered_at = '2000-01-01T00:00:00Z'")
        .execute(&st.db)
        .await
        .unwrap();
    assert_eq!(prune_expired_articles(&st.db, 30).await.unwrap(), 2);
    let (_, page) = get(&st, "/briefings").await;
    assert!(page.contains("Two stories") && page.contains("Both happened."));
    assert_eq!(page.matches("https://example.com/").count(), 2);
    assert!(!page.contains("Invented"), "sections need a real source");

    let (status, _) = post(&st, "/briefings", "window_hours=0").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn interrupted_jobs_return_to_the_queue() {
    let (model, addr) = Model::start().await;
    let (_tmp, st) = setup(addr, &[]).await;
    let id = add_article(&st, "a", "<p>Text</p>", 0).await;

    // Crash: the job stays claimed, and startup requeues it.
    let stale = ai::claim_next_ai_job(&st.db, true).await.unwrap().unwrap();
    st.coordinator.recover_startup_state().await.unwrap();
    let (status, attempts, _) = job(&st, id).await;
    assert_eq!((status.as_str(), attempts), ("queued", 1));
    ai::fail_ai_job(&st.db, &stale, "late", false)
        .await
        .unwrap();
    assert_eq!(job(&st, id).await.0, "queued", "stale claims are ignored");

    // Shutdown while the model is still answering.
    let handle = st
        .coordinator
        .spawn_background_loop(Duration::from_millis(20));
    tokio::time::timeout(Duration::from_secs(5), async {
        while model.requests() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("background worker did not call the model");
    st.coordinator.signal_shutdown();
    let clean = tokio::time::timeout(Duration::from_secs(5), handle).await;
    assert!(clean.unwrap().unwrap());
    let (status, attempts, _) = job(&st, id).await;
    assert_eq!((status.as_str(), attempts), ("queued", 1));
    assert_eq!(ledger(&st).await.2, 1, "the sent request still counts");
}

#[tokio::test]
async fn settings_protect_the_key_and_require_prices() {
    let (_model, addr) = Model::start().await;
    let (_tmp, st) = setup(
        addr,
        &[
            ("QUIRE_AI_BASE_URL", ""),
            ("QUIRE_AI_INPUT_PRICE", ""),
            ("QUIRE_AI_OUTPUT_PRICE", ""),
        ],
    )
    .await;
    let problem = || async {
        AiSettings::load(&st.db, &st.config)
            .await
            .unwrap()
            .endpoint
            .err()
    };
    assert!(problem().await.unwrap().contains("token prices"));

    let (status, _) = post(&st, "/settings", "ai_input_price=0.5&ai_output_price=1.5").await;
    assert_eq!(status, StatusCode::SEE_OTHER);
    assert_eq!(
        problem().await,
        None,
        "default address with the key is fine"
    );

    post(&st, "/settings", "ai_base_url=http%3A%2F%2Fevil.example").await;
    assert!(problem().await.unwrap().contains("QUIRE_AI_API_KEY"));

    for invalid in [
        "ai_base_url=http%3A%2F%2F169.254.169.254%2F",
        "ai_base_url=ftp%3A%2F%2Fhost",
        "ai_daily_budget_usd=-1",
        "ai_daily_budget_usd=NaN",
        "ai_input_price=abc",
        "ai_provider=openrouter",
    ] {
        let (status, _) = post(&st, "/settings", invalid).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
    }

    let (_, page) = get(&st, "/settings").await;
    assert!(page.contains("Locked by environment variable <span class=\"mono\">QUIRE_AI_MODEL"));
    assert!(!page.contains(KEY));

    let request = Request::post("/briefings")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(format!("csrf_token={CSRF}&window_hours=24")))
        .unwrap();
    assert_eq!(send(&st, request).await.0, StatusCode::FORBIDDEN);
}
