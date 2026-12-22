//! Why an upstream call gave no payload, shared by the provider facades.

use std::fmt;

use axum::http::{HeaderValue, StatusCode, header};
use axum::response::Response;
use serde_json::Value;

/// How long an upstream 404 is remembered.
pub const MISS_TTL_SECS: i64 = 6 * 3600;

#[derive(Debug)]
pub enum UpstreamError {
    /// The provider says that the id does not exist, with its body when that was JSON.
    NotFound(Option<Value>),
    RateLimited {
        retry_after: Option<HeaderValue>,
    },
    Other(String),
}

impl fmt::Display for UpstreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(_) => f.write_str("upstream status: 404 Not Found"),
            Self::RateLimited { .. } => f.write_str("upstream status: 429 Too Many Requests"),
            Self::Other(message) => f.write_str(message),
        }
    }
}

impl From<String> for UpstreamError {
    fn from(message: String) -> Self {
        Self::Other(message)
    }
}

/// The JSON body of a successful response. A 401 or 403 is about the server-side key, so it is
/// never reported as the client's.
pub async fn read_json(resp: reqwest::Response) -> Result<Value, UpstreamError> {
    match resp.status() {
        reqwest::StatusCode::NOT_FOUND => {
            let body = resp.bytes().await.ok();
            return Err(UpstreamError::NotFound(
                body.and_then(|bytes| serde_json::from_slice(&bytes).ok()).filter(Value::is_object),
            ));
        }
        reqwest::StatusCode::TOO_MANY_REQUESTS => {
            let retry_after = resp.headers().get(header::RETRY_AFTER).cloned();
            return Err(UpstreamError::RateLimited { retry_after });
        }
        _ => {}
    }
    let resp =
        resp.error_for_status().map_err(|e| format!("upstream status: {}", e.without_url()))?;
    let bytes = resp.bytes().await.map_err(|e| format!("upstream body: {}", e.without_url()))?;
    serde_json::from_slice(&bytes).map_err(|e| UpstreamError::Other(format!("upstream json: {e}")))
}

/// Answers 429 in the provider's own error shape, with the upstream's `Retry-After`.
pub fn rate_limited(mut response: Response, retry_after: Option<HeaderValue>) -> Response {
    *response.status_mut() = StatusCode::TOO_MANY_REQUESTS;
    if let Some(value) = retry_after {
        response.headers_mut().insert(header::RETRY_AFTER, value);
    }
    response
}
