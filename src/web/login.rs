//! Optional HTTP Basic login in front of every page except the health check.

use std::time::Duration;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use sha2::{Digest, Sha256};

use crate::config::SecretString;

/// Slows down password guessing.
const WRONG_LOGIN_DELAY: Duration = Duration::from_secs(1);

pub fn protect(router: Router, name: &str, password: &SecretString) -> Router {
    let expected = digest(&STANDARD.encode(format!("{name}:{}", password.expose_secret())));
    router.layer(middleware::from_fn_with_state(expected, require_login))
}

/// Comparing digests does not reveal through timing how much of a guess was right.
fn digest(credentials: &str) -> [u8; 32] {
    Sha256::digest(credentials.as_bytes()).into()
}

async fn require_login(State(expected): State<[u8; 32]>, request: Request, next: Next) -> Response {
    // The container health check has no credentials.
    if request.uri().path() == "/health" {
        return next.run(request).await;
    }
    let credentials = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("basic"))
        .map(|(_, credentials)| digest(credentials.trim()));
    if credentials == Some(expected) {
        return next.run(request).await;
    }
    if credentials.is_some() {
        tokio::time::sleep(WRONG_LOGIN_DELAY).await;
    }
    (
        StatusCode::UNAUTHORIZED,
        [(
            header::WWW_AUTHENTICATE,
            "Basic realm=\"Quire\", charset=\"UTF-8\"",
        )],
        "Login required.",
    )
        .into_response()
}
