//! Why an upstream call gave no payload, shared by the provider facades.

use std::fmt;

use serde_json::Value;

/// How long an upstream 404 or a search without results is remembered.
pub const MISS_TTL_SECS: i64 = 6 * 3600;

/// How long a series that still runs, or a season with new episodes, is remembered.
pub const RUNNING_TTL_SECS: i64 = 12 * 3600;

/// Whether one of these episodes aired in the last two weeks or is still to come: their titles,
/// texts and pictures arrive around that time.
pub fn has_new_episodes(episodes: &Value, date_key: &str) -> bool {
    let recent = crate::date::days_ago(14);
    let new = |episode: &Value| episode[date_key].as_str().is_some_and(|date| date > &*recent);
    episodes.as_array().is_some_and(|episodes| episodes.iter().any(new))
}

#[derive(Debug)]
pub enum UpstreamError {
    /// The provider says that the id does not exist, with its body when that was JSON.
    NotFound(Option<Value>),
    RateLimited {
        retry_after: Option<String>,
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

/// Why a provider service has no answer. The router puts it in the provider's own error shape.
#[derive(Debug)]
pub enum Failure {
    /// Nothing cached, and no server-side key to ask upstream with.
    NotConfigured,
    Upstream(UpstreamError),
}

impl From<UpstreamError> for Failure {
    fn from(err: UpstreamError) -> Self {
        Self::Upstream(err)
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
            let retry_after = resp
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .map(ToString::to_string);
            return Err(UpstreamError::RateLimited { retry_after });
        }
        _ => {}
    }
    let resp =
        resp.error_for_status().map_err(|e| format!("upstream status: {}", e.without_url()))?;
    let bytes = resp.bytes().await.map_err(|e| format!("upstream body: {}", e.without_url()))?;
    serde_json::from_slice(&bytes).map_err(|e| UpstreamError::Other(format!("upstream json: {e}")))
}
