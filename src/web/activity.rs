//! The activity log page.

use askama::Template;
use axum::Router;
use axum::extract::{Form, Query, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{get, post};

use super::{
    APP_VERSION, AppState, CsrfOnlyPayload, FlashQuery, ensure_csrf_token, map_flash_code,
    render_html, verify_csrf,
};
use crate::config::format_timestamp_for_tz;
use crate::error::{AppError, AppResult};
use crate::events::{self, EventKind, EventRow};

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/activity", get(page))
        .route("/activity/test", post(test_handler))
}

struct EventView {
    row: EventRow,
    label: &'static str,
    failure: bool,
    created_display: String,
}

#[derive(Template)]
#[template(path = "activity.html")]
struct ActivityTemplate {
    app_version: &'static str,
    active_nav: &'static str,
    events: Vec<EventView>,
    notify_ready: bool,
    csrf_token: String,
    flash_message: Option<String>,
}

async fn page(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<FlashQuery>,
) -> AppResult<Response> {
    let (csrf_token, set_cookie) = ensure_csrf_token(&headers);
    let timezone = state.coordinator.load_runtime_config().await?.timezone;
    let events = events::list_events(&state.db, 200)
        .await?
        .into_iter()
        .map(|row| {
            let kind = EventKind::parse(&row.kind);
            EventView {
                label: kind.map_or("Event", EventKind::label),
                failure: kind.is_some_and(EventKind::is_failure),
                created_display: format_timestamp_for_tz(&row.created_at, &timezone),
                row,
            }
        })
        .collect();
    let tpl = ActivityTemplate {
        app_version: APP_VERSION,
        active_nav: "activity",
        events,
        notify_ready: state.config.notify_url.is_some(),
        csrf_token,
        flash_message: map_flash_code(query.msg.as_deref()),
    };
    render_html(tpl, set_cookie)
}

async fn test_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<CsrfOnlyPayload>,
) -> AppResult<Response> {
    verify_csrf(&headers, &form.csrf_token)?;
    if state.config.notify_url.is_none() {
        return Err(AppError::Conflict(
            "Set QUIRE_NOTIFY_URL and restart Quire first.".to_string(),
        ));
    }
    let mut tx = state.db.begin().await?;
    let message = "Notifications from Quire work.";
    events::record(&mut tx, EventKind::Test, None, message).await?;
    tx.commit().await?;
    state.coordinator.notify_workers();
    Ok(Redirect::to("/activity?msg=test_queued").into_response())
}
