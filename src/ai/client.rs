//! Chat client for Ollama's native API and OpenAI-compatible servers.

use std::time::Duration;

use reqwest::StatusCode;
use serde_json::{Value, json};
use url::Url;

use crate::ai::{AiEndpoint, AiProvider};
use crate::feeds::fetcher::parse_retry_after;

/// Upper bound on generated tokens. Reasoning models spend part of it on thinking.
pub const MAX_OUTPUT_TOKENS: u32 = 4096;
/// Ollama's default context can be 4096 tokens, and it silently drops what does not fit.
const OLLAMA_CONTEXT_TOKENS: u32 = 12_288;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(300);
const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct ChatRequest {
    pub system: String,
    pub user: String,
    pub schema_name: &'static str,
    pub schema: Value,
}

impl ChatRequest {
    /// High estimate: ordinary text averages about 4 bytes per token.
    pub fn estimated_input_tokens(&self) -> u32 {
        let bytes = self.system.len() + self.user.len() + self.schema.to_string().len();
        u32::try_from(bytes.div_ceil(3) + 100).unwrap_or(u32::MAX)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ChatReply {
    pub content: String,
    /// `(input, output)`, when the server reported both.
    pub usage: Option<(u32, u32)>,
    pub truncated: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureScope {
    /// Unreachable, unauthorized, unknown model, or rate limited. Every job would fail.
    Provider,
    /// Server error or timeout. Might be the server or this input.
    Unclear,
    /// This input was rejected.
    Request,
}

#[derive(Debug, Clone)]
pub struct ChatError {
    pub message: String,
    pub scope: FailureScope,
    pub maybe_billed: bool,
    pub retry_after: Option<Duration>,
}

impl ChatError {
    fn new(scope: FailureScope, maybe_billed: bool, message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            scope,
            maybe_billed,
            retry_after: None,
        }
    }
}

pub async fn chat(endpoint: &AiEndpoint, request: &ChatRequest) -> Result<ChatReply, ChatError> {
    // Redirects are refused so the API key and article text only reach the configured host.
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(10))
        .timeout(REQUEST_TIMEOUT)
        .build()
        .map_err(|e| ChatError::new(FailureScope::Provider, false, format!("HTTP client: {e}")))?;

    let url = chat_url(endpoint);
    let mut body = request_body(endpoint, request);
    loop {
        let (status, retry_after, bytes) = send(&client, endpoint, &url, &body).await?;
        if status.is_success() {
            return parse_reply(endpoint.provider, &bytes);
        }
        let detail = error_detail(endpoint, &bytes);
        // Compatible servers disagree on two parameters. Each adjustment can apply only
        // once, so this loop sends at most three requests.
        if status == StatusCode::BAD_REQUEST && drop_unsupported_parameter(&mut body, &detail) {
            continue;
        }
        let scope = match status.as_u16() {
            300..=399 | 401 | 402 | 403 | 404 | 429 => FailureScope::Provider,
            408 | 500..=599 => FailureScope::Unclear,
            _ => FailureScope::Request,
        };
        let mut message = format!("AI server returned HTTP {}", status.as_u16());
        if !detail.is_empty() {
            message = format!("{message}: {detail}");
        }
        let mut err = ChatError::new(scope, false, message);
        err.retry_after = retry_after;
        return Err(err);
    }
}

fn chat_url(endpoint: &AiEndpoint) -> Url {
    let mut url = endpoint.base_url.clone();
    let path = url.path().trim_end_matches('/').to_string();
    let path = match endpoint.provider {
        // Accept the OpenAI-style `/v1` address that Ollama documents as well.
        AiProvider::Ollama => {
            let root = path
                .strip_suffix("/v1")
                .or_else(|| path.strip_suffix("/api"))
                .unwrap_or(&path);
            format!("{root}/api/chat")
        }
        AiProvider::OpenAi | AiProvider::OpenRouter if path.is_empty() => {
            "/v1/chat/completions".to_string()
        }
        AiProvider::OpenAi | AiProvider::OpenRouter => format!("{path}/chat/completions"),
    };
    url.set_path(&path);
    url
}

fn request_body(endpoint: &AiEndpoint, request: &ChatRequest) -> Value {
    let messages = json!([
        {"role": "system", "content": request.system},
        {"role": "user", "content": request.user},
    ]);
    match endpoint.provider {
        AiProvider::Ollama => json!({
            "model": endpoint.model,
            "messages": messages,
            "stream": false,
            "think": false,
            "format": request.schema,
            "options": {
                "num_ctx": OLLAMA_CONTEXT_TOKENS,
                "num_predict": MAX_OUTPUT_TOKENS,
            },
        }),
        AiProvider::OpenAi | AiProvider::OpenRouter => json!({
            "model": endpoint.model,
            "messages": messages,
            "stream": false,
            "max_tokens": MAX_OUTPUT_TOKENS,
            "response_format": {
                "type": "json_schema",
                "json_schema": {
                    "name": request.schema_name,
                    "strict": true,
                    "schema": request.schema,
                },
            },
        }),
    }
}

/// Newer OpenAI models want `max_completion_tokens`; some servers lack
/// `response_format`. The prompt also asks for JSON, so the schema is optional.
fn drop_unsupported_parameter(body: &mut Value, detail: &str) -> bool {
    let Some(fields) = body.as_object_mut() else {
        return false;
    };
    if detail.contains("max_completion_tokens")
        && let Some(limit) = fields.remove("max_tokens")
    {
        fields.insert("max_completion_tokens".to_string(), limit);
        return true;
    }
    (detail.contains("response_format") || detail.contains("json_schema"))
        && fields.remove("response_format").is_some()
}

async fn send(
    client: &reqwest::Client,
    endpoint: &AiEndpoint,
    url: &Url,
    body: &Value,
) -> Result<(StatusCode, Option<Duration>, Vec<u8>), ChatError> {
    let mut builder = client.post(url.clone()).json(body);
    if let Some(key) = &endpoint.api_key {
        builder = builder.bearer_auth(key.expose_secret());
    }
    let mut response = builder.send().await.map_err(transport_error)?;
    let status = response.status();
    let retry_after = parse_retry_after(response.headers());
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(transport_error)? {
        if bytes.len() + chunk.len() > MAX_RESPONSE_BYTES {
            return Err(ChatError::new(
                FailureScope::Request,
                true,
                "AI server response was too large.",
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok((status, retry_after, bytes))
}

fn transport_error(err: reqwest::Error) -> ChatError {
    if err.is_connect() {
        ChatError::new(
            FailureScope::Provider,
            false,
            "Could not connect to the AI server.",
        )
    } else if err.is_timeout() {
        ChatError::new(
            FailureScope::Unclear,
            true,
            format!(
                "AI server did not answer within {} seconds.",
                REQUEST_TIMEOUT.as_secs()
            ),
        )
    } else {
        ChatError::new(
            FailureScope::Unclear,
            true,
            "Connection to the AI server was interrupted.",
        )
    }
}

fn parse_reply(provider: AiProvider, bytes: &[u8]) -> Result<ChatReply, ChatError> {
    let invalid = || {
        ChatError::new(
            FailureScope::Request,
            true,
            "AI server sent a response in an unknown format.",
        )
    };
    let body: Value = serde_json::from_slice(bytes).map_err(|_| invalid())?;
    let (content, finish, input, output) = match provider {
        AiProvider::Ollama => (
            &body["message"]["content"],
            &body["done_reason"],
            &body["prompt_eval_count"],
            &body["eval_count"],
        ),
        AiProvider::OpenAi | AiProvider::OpenRouter => (
            &body["choices"][0]["message"]["content"],
            &body["choices"][0]["finish_reason"],
            &body["usage"]["prompt_tokens"],
            &body["usage"]["completion_tokens"],
        ),
    };
    let count = |v: &Value| v.as_u64().and_then(|n| u32::try_from(n).ok());
    Ok(ChatReply {
        content: content.as_str().ok_or_else(invalid)?.to_string(),
        usage: count(input).zip(count(output)),
        truncated: finish.as_str() == Some("length"),
    })
}

/// Only the server's own error message is kept, never the raw body: the base URL is
/// editable in the browser, and the body could come from any host on the network.
fn error_detail(endpoint: &AiEndpoint, bytes: &[u8]) -> String {
    let Ok(body) = serde_json::from_slice::<Value>(bytes) else {
        return String::new();
    };
    let mut message = body["error"]["message"]
        .as_str()
        .or_else(|| body["error"].as_str())
        .unwrap_or_default()
        .to_string();
    if let Some(key) = &endpoint.api_key {
        message = message.replace(key.expose_secret(), "[REDACTED]");
    }
    message.chars().take(300).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn url_for(provider: AiProvider, base: &str) -> String {
        chat_url(&AiEndpoint {
            provider,
            base_url: Url::parse(base).unwrap(),
            model: "m".to_string(),
            api_key: None,
            input_price: 0.0,
            output_price: 0.0,
        })
        .to_string()
    }

    #[test]
    fn chat_url_accepts_common_base_url_forms() {
        for base in [
            "http://h:1",
            "http://h:1/",
            "http://h:1/v1",
            "http://h:1/api/",
        ] {
            assert_eq!(url_for(AiProvider::Ollama, base), "http://h:1/api/chat");
        }
        for base in ["http://h:1", "http://h:1/v1", "http://h:1/v1/"] {
            assert_eq!(
                url_for(AiProvider::OpenAi, base),
                "http://h:1/v1/chat/completions"
            );
        }
        assert_eq!(
            url_for(AiProvider::OpenRouter, "https://openrouter.ai/api/v1"),
            "https://openrouter.ai/api/v1/chat/completions"
        );
    }
}
