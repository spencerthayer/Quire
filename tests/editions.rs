//! Phase 5 tests: scheduling, selection, building, and downloads.

use std::collections::HashMap;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use chrono::{DateTime, Utc};
use http_body_util::BodyExt;
use quire::articles::prune_expired_articles;
use quire::config::AppConfig;
use quire::db;
use quire::editions::profiles::{Profile, save_profile};
use quire::editions::{self, EditionRow};
use quire::web::{AppState, create_router};
use tempfile::TempDir;
use tower::ServiceExt;

const CSRF: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

async fn setup(overrides: &[(&str, &str)]) -> (TempDir, AppState) {
    let tmp = TempDir::new().unwrap();
    let mut env: HashMap<String, String> = HashMap::from([
        (
            "QUIRE_DATA_DIR".to_string(),
            tmp.path().display().to_string(),
        ),
        (
            "QUIRE_DATABASE_URL".to_string(),
            format!("sqlite://{}", tmp.path().join("e.db").display()),
        ),
        ("QUIRE_TIMEZONE".to_string(), "UTC".to_string()),
    ]);
    for (key, value) in overrides {
        env.insert(key.to_string(), value.to_string());
    }
    let config = AppConfig::from_map(&env).unwrap();
    let pool = db::init_pool(&config.database_url, &config.data_dir)
        .await
        .unwrap();
    for (id, priority) in [(1, 0), (2, 10)] {
        sqlx::query("INSERT INTO feeds (id, name, feed_url, source_priority) VALUES (?, ?, ?, ?)")
            .bind(id)
            .bind(format!("Feed <{id}>"))
            .bind(format!("https://f{id}.example/rss"))
            .bind(priority)
            .execute(&pool)
            .await
            .unwrap();
    }
    (tmp, AppState::new(pool, config))
}

async fn add(st: &AppState, feed: i64, name: &str, kind: &str, relevance: Option<i64>, at: &str) {
    let id = sqlx::query(
        "INSERT INTO articles (feed_id, canonical_url, title, extracted_content,
                               extracted_content_type, discovered_at)
         VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind(feed)
    .bind(format!("https://example.com/{name}?a=1&b=2"))
    .bind(format!("Story {name}"))
    .bind(format!("<p>Body of {name}<br>&nbsp;R&amp;D</p>"))
    .bind(kind)
    .bind(at)
    .execute(&st.db)
    .await
    .unwrap()
    .last_insert_rowid();
    sqlx::query("INSERT INTO article_feed_sources (article_id, feed_id) VALUES (?, ?)")
        .bind(id)
        .bind(feed)
        .execute(&st.db)
        .await
        .unwrap();
    if let Some(relevance) = relevance {
        sqlx::query(
            "INSERT INTO article_analyses (article_id, category, relevance, summary, model)
             VALUES (?, 'Science', ?, ?, 'm')",
        )
        .bind(id)
        .bind(relevance)
        .bind(format!("Summary of {name}."))
        .execute(&st.db)
        .await
        .unwrap();
    }
}

fn hours_ago(hours: i64) -> String {
    (Utc::now() - chrono::Duration::hours(hours))
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string()
}

async fn build(st: &AppState) -> bool {
    st.coordinator
        .edition_worker()
        .process_next()
        .await
        .unwrap()
}

async fn latest(st: &AppState) -> EditionRow {
    editions::list_editions(&st.db, 1).await.unwrap().remove(0)
}

async fn titles(st: &AppState, edition_id: i64) -> Vec<String> {
    let rows: Vec<(String,)> = sqlx::query_as(
        "SELECT a.title FROM edition_articles e INNER JOIN articles a ON a.id = e.article_id
         WHERE e.edition_id = ? ORDER BY e.position",
    )
    .bind(edition_id)
    .fetch_all(&st.db)
    .await
    .unwrap();
    rows.into_iter()
        .map(|(t,)| t.replace("Story ", ""))
        .collect()
}

async fn send(st: &AppState, request: Request<Body>) -> (StatusCode, String, Vec<u8>) {
    let response = create_router(st.clone()).oneshot(request).await.unwrap();
    let disposition = response
        .headers()
        .get(header::CONTENT_DISPOSITION)
        .map(|v| v.to_str().unwrap().to_string())
        .unwrap_or_default();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, disposition, bytes.to_vec())
}

async fn get(st: &AppState, uri: &str) -> (StatusCode, String, Vec<u8>) {
    send(st, Request::get(uri).body(Body::empty()).unwrap()).await
}

async fn post(st: &AppState, uri: &str, form: &str) -> StatusCode {
    let request = Request::post(uri)
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .header(header::COOKIE, format!("quire_csrf={CSRF}"))
        .body(Body::from(format!("csrf_token={CSRF}&{form}")))
        .unwrap();
    send(st, request).await.0
}

async fn schedule(st: &AppState, now: &str) -> usize {
    editions::enqueue_due_editions(&st.db, chrono_tz::UTC, false, now.parse().unwrap())
        .await
        .unwrap()
}

async fn add_profile(st: &AppState, name: &str, days: &str, time: &str) -> i64 {
    let profile = Profile {
        name: name.to_string(),
        days: days.to_string(),
        time: time.to_string(),
        ..Default::default()
    };
    save_profile(&st.db, &profile).await.unwrap()
}

const EVERY_DAY: &str = "mon,tue,wed,thu,fri,sat,sun";

async fn window(st: &AppState) -> (String, String, String) {
    sqlx::query_as(
        "SELECT p.name, e.window_start, e.window_end
         FROM editions e INNER JOIN edition_profiles p ON p.id = e.profile_id
         WHERE e.scheduled = 1 ORDER BY e.id DESC LIMIT 1",
    )
    .fetch_one(&st.db)
    .await
    .unwrap()
}

#[tokio::test]
async fn selects_orders_and_downloads_a_manual_edition() {
    let (tmp, st) = setup(&[]).await;
    let profile = Profile {
        name: "Picks".to_string(),
        enabled: false,
        min_relevance: 40,
        max_per_feed: 3,
        max_articles: 4,
        ..Default::default()
    };
    let profile = save_profile(&st.db, &profile).await.unwrap();
    add(&st, 1, "top", "html", Some(90), &hours_ago(5)).await;
    add(&st, 1, "older", "html", Some(60), &hours_ago(4)).await;
    add(&st, 1, "newer", "html", Some(60), &hours_ago(3)).await;
    add(&st, 1, "over-feed-cap", "html", Some(55), &hours_ago(2)).await;
    add(&st, 2, "unscored", "html", None, &hours_ago(2)).await;
    add(&st, 2, "over-total", "html", Some(45), &hours_ago(2)).await;
    add(&st, 2, "irrelevant", "html", Some(39), &hours_ago(2)).await;
    add(
        &st,
        2,
        "summary",
        "summary_fallback",
        Some(99),
        &hours_ago(2),
    )
    .await;
    add(&st, 2, "too-old", "html", Some(99), &hours_ago(30)).await;

    assert_eq!(
        post(&st, "/editions", &format!("days=1&profile_id={profile}")).await,
        StatusCode::SEE_OTHER
    );
    let id = latest(&st).await.id;
    assert_eq!(
        get(&st, &format!("/editions/{id}/epub")).await.0,
        StatusCode::NOT_FOUND
    );
    assert!(build(&st).await);
    assert!(!build(&st).await, "built only once");

    let edition = latest(&st).await;
    assert_eq!(
        (edition.status.as_str(), edition.article_count),
        ("completed", 4)
    );
    assert_eq!(titles(&st, id).await, ["top", "newer", "older", "unscored"]);

    let (status, disposition, epub) = get(&st, &format!("/editions/{id}/epub")).await;
    assert_eq!(status, StatusCode::OK);
    assert!(disposition.starts_with("attachment; filename=\"quire-2"));
    assert_eq!(&epub[30..58], b"mimetypeapplication/epub+zip");

    let (_, _, text) = get(&st, &format!("/editions/{id}/txt")).await;
    let text = String::from_utf8(text).unwrap();
    assert!(text.contains("Quick Skim\n\n1. Story top (Feed <1>)\n2. Story newer"));
    assert!(text.contains("\nStory top\n\nFeed <1>\n\nBody of top R&D\n"));
    assert!(!text.contains("https://") && !text.contains("<p>"));

    let (_, _, page) = get(&st, "/editions").await;
    assert!(
        String::from_utf8(page)
            .unwrap()
            .contains(&format!("/editions/{id}/txt"))
    );
    for uri in [
        "/editions/999/epub".to_string(),
        format!("/editions/{id}/db"),
        format!("/editions/{id}/..%2F..%2Fe.db"),
    ] {
        assert_eq!(get(&st, &uri).await.0, StatusCode::NOT_FOUND, "{uri}");
    }

    // Published articles are kept by the retention policy.
    sqlx::query("UPDATE articles SET discovered_at = '2000-01-01T00:00:00Z'")
        .execute(&st.db)
        .await
        .unwrap();
    assert_eq!(prune_expired_articles(&st.db, 30).await.unwrap(), 5);
    assert_eq!(titles(&st, id).await.len(), 4);

    std::fs::remove_file(tmp.path().join(format!("editions/edition-{id}.txt"))).unwrap();
    assert_eq!(
        get(&st, &format!("/editions/{id}/txt")).await.0,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn schedules_each_period_once_and_without_gaps() {
    let (_tmp, st) = setup(&[]).await;
    add_profile(&st, "Evening", EVERY_DAY, "18:00").await;
    // Turned on in the morning: yesterday evening's edition is not made up.
    assert_eq!(schedule(&st, "2026-12-20T09:00:00Z").await, 0);
    assert_eq!(schedule(&st, "2026-12-20T18:00:01Z").await, 1);
    assert_eq!(schedule(&st, "2026-12-20T18:00:06Z").await, 0);
    assert_eq!(schedule(&st, "2026-12-21T17:59:59Z").await, 0);
    let daily = |start: &str, end: &str| ("Evening".into(), start.into(), end.into());
    assert_eq!(
        window(&st).await,
        daily("2026-12-19T18:00:00Z", "2026-12-20T18:00:00Z")
    );

    // Two days offline: one edition continues where the finished one ended.
    sqlx::query("UPDATE editions SET status = 'completed'")
        .execute(&st.db)
        .await
        .unwrap();
    assert_eq!(schedule(&st, "2026-12-23T08:00:00Z").await, 1);
    assert_eq!(
        window(&st).await,
        daily("2026-12-20T18:00:00Z", "2026-12-22T18:00:00Z")
    );
    // The previous edition failed, so its articles are picked up again.
    sqlx::query("UPDATE editions SET status = 'failed' WHERE publication_date = '2026-12-22'")
        .execute(&st.db)
        .await
        .unwrap();
    assert_eq!(schedule(&st, "2026-12-23T18:00:00Z").await, 1);
    assert_eq!(
        window(&st).await,
        daily("2026-12-20T18:00:00Z", "2026-12-23T18:00:00Z")
    );
}

#[tokio::test]
async fn weekly_edition_runs_on_its_day() {
    let (_tmp, st) = setup(&[]).await;
    add_profile(&st, "Weekly", "fri", "06:00").await;
    assert_eq!(schedule(&st, "2026-12-24T12:00:00Z").await, 0);
    assert_eq!(schedule(&st, "2026-12-25T06:00:00Z").await, 1);
    assert_eq!(
        window(&st).await,
        (
            "Weekly".into(),
            "2026-12-18T06:00:00Z".into(),
            "2026-12-25T06:00:00Z".into()
        )
    );
}

#[tokio::test]
async fn scheduled_edition_waits_for_extraction_but_not_forever() {
    let (_tmp, st) = setup(&[]).await;
    add_profile(&st, "Midnight", EVERY_DAY, "00:00").await;
    let midnight: DateTime<Utc> = Utc::now()
        .date_naive()
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc();
    let at = (midnight - chrono::Duration::hours(1))
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string();
    add(&st, 1, "ready", "html", None, &at).await;
    sqlx::query("INSERT INTO article_extraction_jobs (article_id, status) SELECT id, 'queued' FROM articles")
        .execute(&st.db)
        .await
        .unwrap();
    assert!(!build(&st).await);
    assert_eq!(latest(&st).await.status, "draft");

    sqlx::query("UPDATE editions SET created_at = ?")
        .bind(hours_ago(1))
        .execute(&st.db)
        .await
        .unwrap();
    assert!(build(&st).await);
    assert_eq!(latest(&st).await.status, "completed");
}

#[tokio::test]
async fn failures_are_reported_and_retried() {
    let (tmp, st) = setup(&[]).await;
    post(&st, "/editions", "days=7").await;
    assert!(build(&st).await);
    let empty = latest(&st).await;
    assert_eq!(empty.status, "failed");
    assert!(empty.last_error.unwrap().contains("No full-text articles"));

    // A file where the directory belongs makes writing fail.
    add(&st, 1, "a", "html", None, &hours_ago(1)).await;
    std::fs::write(tmp.path().join("editions"), "x").unwrap();
    post(&st, "/editions", "days=7").await;
    let worker = st.coordinator.edition_worker();
    for expected in ["draft", "draft", "failed"] {
        assert!(worker.process_next().await.is_err());
        assert_eq!(latest(&st).await.status, expected);
        assert!(!build(&st).await, "waits before retrying");
        sqlx::query("UPDATE editions SET next_eligible_at = NULL")
            .execute(&st.db)
            .await
            .unwrap();
    }
    assert_eq!(latest(&st).await.article_count, 0, "articles are released");

    // Killed while building: startup puts the edition back in the queue.
    std::fs::remove_file(tmp.path().join("editions")).unwrap();
    post(&st, "/editions", "days=7").await;
    sqlx::query("UPDATE editions SET status = 'generating', attempts = 1 WHERE id = ?")
        .bind(latest(&st).await.id)
        .execute(&st.db)
        .await
        .unwrap();
    st.coordinator.recover_startup_state().await.unwrap();
    sqlx::query("UPDATE editions SET next_eligible_at = NULL")
        .execute(&st.db)
        .await
        .unwrap();
    assert!(build(&st).await);
    assert_eq!(latest(&st).await.status, "completed");
}

#[tokio::test]
async fn adds_a_finished_briefing_and_builds_without_a_failed_one() {
    let (_tmp, st) = setup(&[("QUIRE_AI_PROVIDER", "ollama"), ("QUIRE_AI_MODEL", "m")]).await;
    add(&st, 1, "a", "html", Some(80), &hours_ago(1)).await;
    for finished in [true, false] {
        post(&st, "/editions", "days=1&include_briefing=true").await;
        assert!(!build(&st).await, "requests the briefing");
        assert!(!build(&st).await, "waits for it");
        if finished {
            sqlx::query(
                r#"UPDATE ai_briefings SET title = 'Moon & Mars', content =
                   '{"introduction":"Intro.","sections":[{"heading":"H","text":"T.","sources":[]}]}'"#,
            )
            .execute(&st.db)
            .await
            .unwrap();
        }
        sqlx::query("UPDATE ai_jobs SET status = ? WHERE status = 'queued'")
            .bind(if finished { "completed" } else { "failed" })
            .execute(&st.db)
            .await
            .unwrap();
        assert!(build(&st).await);
        let id = latest(&st).await.id;
        let (status, _, text) = get(&st, &format!("/editions/{id}/txt")).await;
        assert_eq!(status, StatusCode::OK);
        let text = String::from_utf8(text).unwrap();
        assert_eq!(
            text.contains("Briefing: Moon & Mars\n\nIntro.\n\nH\n\nT.\n"),
            finished
        );
    }
}

#[tokio::test]
async fn validates_profiles_and_requests() {
    let (_tmp, st) = setup(&[]).await;
    let valid = "name=Long+Reads&time=7%3A05&day_fri=true&enabled=true";
    for invalid in [
        "name=&time=07%3A05&day_fri=true",
        "name=A&time=25%3A00&day_fri=true",
        "name=A&time=07%3A05",
        "name=A&time=07%3A05&day_fri=true&max_articles=0",
        "name=A&time=07%3A05&day_fri=true&max_per_feed=101",
        "name=A&time=07%3A05&day_fri=true&min_relevance=-1",
        "name=A&time=07%3A05&day_fri=true&min_words=many",
    ] {
        assert_eq!(
            post(&st, "/profiles", invalid).await,
            StatusCode::BAD_REQUEST,
            "{invalid}"
        );
    }
    assert_eq!(post(&st, "/profiles", valid).await, StatusCode::SEE_OTHER);
    let page = String::from_utf8(get(&st, "/profiles").await.2).unwrap();
    assert!(page.contains("Long Reads") && page.contains("Friday at 07:05"));
    let duplicate = valid.replace("Long", "LONG");
    assert_eq!(
        post(&st, "/profiles", &duplicate).await,
        StatusCode::BAD_REQUEST
    );

    let edited = "name=Weekend&time=09%3A00&day_sat=true&day_sun=true";
    assert_eq!(
        post(&st, "/profiles/1", edited).await,
        StatusCode::SEE_OTHER
    );
    assert_eq!(get(&st, "/profiles/1").await.0, StatusCode::OK);
    let page = String::from_utf8(get(&st, "/profiles").await.2).unwrap();
    assert!(page.contains("Weekend") && page.contains("Paused"));
    assert_eq!(post(&st, "/profiles/0", valid).await, StatusCode::NOT_FOUND);
    assert_eq!(
        post(&st, "/editions", "days=1&profile_id=9").await,
        StatusCode::NOT_FOUND
    );

    assert_eq!(
        post(&st, "/editions", "days=0").await,
        StatusCode::BAD_REQUEST
    );
    let request = Request::post("/editions")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(format!("csrf_token={CSRF}&days=1")))
        .unwrap();
    assert_eq!(send(&st, request).await.0, StatusCode::FORBIDDEN);
}
