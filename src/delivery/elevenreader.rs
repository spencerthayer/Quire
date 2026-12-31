//! Experimental ElevenReader client. ElevenLabs does not document this API and may change
//! it at any time. The requests follow github.com/MIt9/mcp-elevenreader (MIT).

use std::time::{Duration, Instant};

use reqwest::StatusCode;
use reqwest::multipart::{Form, Part};
use serde_json::Value;
use tokio::sync::Mutex;

use crate::config::SecretString;
use crate::delivery::{Delivery, DeliveryError, DeliveryFuture, Document};
use crate::feeds::fetcher::parse_retry_after;

/// Identifies the ElevenReader web app to Firebase. Public, and the same for every user.
const TOKEN_URL: &str =
    "https://securetoken.googleapis.com/v1/token?key=AIzaSyDSJy4Xs8dz8NNlAImw1CKWbWl23JTf-F0";
const UPLOAD_URL: &str = "https://api.elevenlabs.io/v1/reader/reads/add/v2";
const EXPIRY_MARGIN: Duration = Duration::from_secs(60);

pub struct ElevenReader {
    http: reqwest::Client,
    refresh_token: SecretString,
    token_url: String,
    upload_url: String,
    /// The current access token and when to stop using it.
    access: Mutex<Option<(SecretString, Instant)>>,
}

enum UploadError {
    Unauthorized,
    Delivery(DeliveryError),
}

impl ElevenReader {
    pub fn new(refresh_token: SecretString) -> reqwest::Result<Self> {
        Self::with_urls(refresh_token, TOKEN_URL, UPLOAD_URL)
    }

    pub fn with_urls(
        refresh_token: SecretString,
        token_url: &str,
        upload_url: &str,
    ) -> reqwest::Result<Self> {
        Ok(Self {
            // Redirects are refused so the tokens only reach the two known hosts.
            http: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(10))
                .timeout(Duration::from_secs(120))
                .build()?,
            refresh_token,
            token_url: token_url.to_string(),
            upload_url: upload_url.to_string(),
            access: Mutex::new(None),
        })
    }

    async fn access_token(&self) -> Result<SecretString, DeliveryError> {
        let mut access = self.access.lock().await;
        if let Some((token, expires)) = access.as_ref()
            && Instant::now() < *expires
        {
            return Ok(token.clone());
        }
        let retry = |message: &str, after| DeliveryError::Retry {
            message: message.to_string(),
            after,
        };
        let response = self
            .http
            .post(&self.token_url)
            .form(&[
                ("grant_type", "refresh_token"),
                ("refresh_token", self.refresh_token.expose_secret()),
            ])
            .send()
            .await
            .map_err(|_| retry("Could not reach the ElevenReader sign-in service.", None))?;
        let status = response.status();
        let after = parse_retry_after(response.headers());
        if status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
            return Err(retry(
                "The ElevenReader sign-in service is unavailable.",
                after,
            ));
        }
        if !status.is_success() {
            return Err(DeliveryError::Rejected(
                "ElevenReader sign-in failed. Set a new QUIRE_ELEVENREADER_REFRESH_TOKEN and restart Quire."
                    .to_string(),
            ));
        }
        let body: Value = response
            .json()
            .await
            .map_err(|_| retry("The ElevenReader sign-in reply could not be read.", None))?;
        let Some(token) = body["id_token"].as_str() else {
            return Err(DeliveryError::Rejected(
                "The ElevenReader sign-in reply has changed. Quire needs an update.".to_string(),
            ));
        };
        // Firebase sends the lifetime as a string.
        let lifetime = body["expires_in"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .or_else(|| body["expires_in"].as_u64())
            .unwrap_or(0)
            .min(24 * 3600);
        let token = SecretString::new(token);
        let usable = Duration::from_secs(lifetime).saturating_sub(EXPIRY_MARGIN);
        *access = Some((token.clone(), Instant::now() + usable));
        Ok(token)
    }

    async fn upload(
        &self,
        document: &Document,
        token: &SecretString,
    ) -> Result<Option<String>, UploadError> {
        let failed = |err| Err(UploadError::Delivery(err));
        let part = Part::bytes(document.bytes.clone())
            .file_name(document.file_name.clone())
            .mime_str(document.content_type)
            .map_err(|e| UploadError::Delivery(DeliveryError::Rejected(e.to_string())))?;
        let sent = self
            .http
            .post(&self.upload_url)
            .bearer_auth(token.expose_secret())
            .multipart(Form::new().part("from_document", part))
            .send()
            .await;
        let response = match sent {
            Ok(response) => response,
            Err(err) if err.is_connect() => {
                return failed(DeliveryError::Retry {
                    message: "Could not connect to ElevenReader.".to_string(),
                    after: None,
                });
            }
            Err(_) => return failed(unclear("The connection to ElevenReader was lost")),
        };
        let status = response.status();
        let after = parse_retry_after(response.headers());
        // A reply that cannot be read does not change what the status says.
        let body: Value = response.json().await.unwrap_or_default();
        let detail = body
            .pointer("/detail/message")
            .or_else(|| body.get("detail"))
            .and_then(Value::as_str)
            .map(|text| {
                let text = text.replace(token.expose_secret(), "[REDACTED]");
                format!(": {}", text.chars().take(300).collect::<String>())
            })
            .unwrap_or_default();
        let code = status.as_u16();
        match status {
            _ if status.is_success() => Ok(body
                .get("read_id")
                .or_else(|| body.pointer("/read/read_id"))
                .and_then(Value::as_str)
                .map(String::from)),
            StatusCode::UNAUTHORIZED => Err(UploadError::Unauthorized),
            StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE => {
                failed(DeliveryError::Retry {
                    message: format!("ElevenReader is busy (HTTP {code}){detail}"),
                    after,
                })
            }
            _ if status.is_server_error() => {
                failed(unclear(&format!("ElevenReader returned HTTP {code}")))
            }
            _ => failed(DeliveryError::Rejected(format!(
                "ElevenReader refused the file (HTTP {code}){detail}"
            ))),
        }
    }
}

fn unclear(what: &str) -> DeliveryError {
    DeliveryError::Unclear(format!(
        "{what}. The edition may have arrived, so check your library before trying again."
    ))
}

impl Delivery for ElevenReader {
    fn deliver<'a>(&'a self, document: &'a Document) -> DeliveryFuture<'a> {
        Box::pin(async move {
            for _ in 0..2 {
                let token = self.access_token().await?;
                match self.upload(document, &token).await {
                    Ok(reference) => return Ok(reference),
                    Err(UploadError::Delivery(err)) => return Err(err),
                    // The access token may have been revoked early; get a new one once.
                    Err(UploadError::Unauthorized) => *self.access.lock().await = None,
                }
            }
            Err(DeliveryError::Rejected(
                "ElevenReader did not accept the sign-in. Its unofficial API may have changed."
                    .to_string(),
            ))
        })
    }
}
