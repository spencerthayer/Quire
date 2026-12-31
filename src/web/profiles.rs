//! Pages for publication profiles.

use std::collections::HashMap;

use askama::Template;
use axum::Router;
use axum::extract::{Form, Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{get, post};

use super::{
    APP_VERSION, AppState, CsrfOnlyPayload, FlashQuery, ensure_csrf_token, map_flash_code,
    render_html, verify_csrf,
};
use crate::editions::profiles::{self, DAYS, Profile};
use crate::error::{AppError, AppResult};

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/profiles", get(list_page).post(create_handler))
        .route("/profiles/{id}", get(edit_page).post(update_handler))
        .route("/profiles/{id}/delete", post(delete_handler))
}

#[derive(Template)]
#[template(path = "profiles.html")]
struct ProfilesTemplate {
    app_version: &'static str,
    active_nav: &'static str,
    profiles: Vec<Profile>,
    /// Contents of the form. ID 0 creates a profile.
    form: Profile,
    days: [(&'static str, &'static str); 7],
    timezone: String,
    delivery_ready: bool,
    csrf_token: String,
    flash_message: Option<String>,
    error_message: Option<String>,
}

async fn render(
    state: &AppState,
    form: Profile,
    (csrf_token, set_cookie): (String, Option<HeaderValue>),
    flash_message: Option<String>,
    error_message: Option<String>,
) -> AppResult<Response> {
    let failed = error_message.is_some();
    let tpl = ProfilesTemplate {
        app_version: APP_VERSION,
        active_nav: "profiles",
        profiles: profiles::list_profiles(&state.db).await?,
        form,
        days: DAYS,
        timezone: state.coordinator.load_runtime_config().await?.timezone,
        delivery_ready: state.config.elevenreader_refresh_token.is_some(),
        csrf_token,
        flash_message,
        error_message,
    };
    let mut response = render_html(tpl, set_cookie)?;
    if failed {
        *response.status_mut() = StatusCode::BAD_REQUEST;
    }
    Ok(response)
}

fn new_profile() -> Profile {
    Profile {
        name: String::new(),
        ..Default::default()
    }
}

async fn list_page(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<FlashQuery>,
) -> AppResult<Response> {
    let flash = map_flash_code(query.msg.as_deref());
    render(
        &state,
        new_profile(),
        ensure_csrf_token(&headers),
        flash,
        None,
    )
    .await
}

async fn edit_page(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<i64>,
) -> AppResult<Response> {
    let profile = profiles::get_profile(&state.db, id).await?;
    render(&state, profile, ensure_csrf_token(&headers), None, None).await
}

fn parse_form(id: i64, form: &HashMap<String, String>) -> (Profile, Option<String>) {
    let text = |key: &str| form.get(key).cloned().unwrap_or_default();
    let mut error = None;
    let mut number = |key: &str, label: &str, default: i64| {
        let raw = text(key);
        match raw.trim() {
            "" => default,
            raw => raw.parse().unwrap_or_else(|_| {
                error.get_or_insert(format!("{label} must be a whole number."));
                default
            }),
        }
    };
    let (max_articles, max_per_feed, min_relevance, min_words) = (
        number("max_articles", "Max articles", 20),
        number("max_per_feed", "Max articles per feed", 5),
        number("min_relevance", "Minimum relevance", 0),
        number("min_words", "Minimum length", 0),
    );
    let days: Vec<&str> = DAYS
        .iter()
        .map(|(day, _)| *day)
        .filter(|day| form.contains_key(&format!("day_{day}")))
        .collect();
    let profile = Profile {
        id,
        name: text("name"),
        enabled: form.contains_key("enabled"),
        days: days.join(","),
        time: text("time"),
        tags: text("tags"),
        max_articles,
        max_per_feed,
        min_relevance,
        min_words,
        briefing: form.contains_key("briefing"),
        deliver: form.contains_key("deliver"),
    };
    (profile, error)
}

async fn save(
    state: AppState,
    headers: HeaderMap,
    id: i64,
    form: HashMap<String, String>,
) -> AppResult<Response> {
    let token = form.get("csrf_token").cloned().unwrap_or_default();
    verify_csrf(&headers, &token)?;
    let (profile, error) = parse_form(id, &form);
    let result = match error {
        Some(message) => Err(AppError::Validation(message)),
        None => profiles::save_profile(&state.db, &profile).await,
    };
    match result {
        Ok(_) => {
            state.coordinator.notify_workers();
            Ok(Redirect::to("/profiles?msg=profile_saved").into_response())
        }
        Err(AppError::Validation(message) | AppError::Conflict(message)) => {
            render(&state, profile, (token, None), None, Some(message)).await
        }
        Err(other) => Err(other),
    }
}

async fn create_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<HashMap<String, String>>,
) -> AppResult<Response> {
    save(state, headers, 0, form).await
}

async fn update_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<i64>,
    Form(form): Form<HashMap<String, String>>,
) -> AppResult<Response> {
    // ID 0 would create a profile.
    profiles::get_profile(&state.db, id).await?;
    save(state, headers, id, form).await
}

async fn delete_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<i64>,
    Form(form): Form<CsrfOnlyPayload>,
) -> AppResult<Response> {
    verify_csrf(&headers, &form.csrf_token)?;
    profiles::delete_profile(&state.db, id).await?;
    Ok(Redirect::to("/profiles?msg=profile_deleted").into_response())
}
