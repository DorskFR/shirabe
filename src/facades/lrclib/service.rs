//! LRCLIB rules: cache first, one upstream call per question, and none during a rate limit.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use serde_json::Value;

use super::resource::{self, Cached};
use crate::AppState;
use crate::facades::upstream::{UpstreamError, read_json};
use crate::telemetry::client::TracedSend;

/// Longer requests are answered but not remembered.
const MAX_KEY_LEN: usize = 1000;
const MAX_HOLD: Duration = Duration::from_secs(3600);

pub type Params = Vec<(String, String)>;

/// What the requests in progress share.
#[derive(Default)]
pub struct Traffic {
    in_flight: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Set by an upstream 429: nothing is asked before then.
    hold_until: Mutex<Option<Instant>>,
}

impl Traffic {
    fn slot(&self, key: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut slots = self.in_flight.lock().unwrap_or_else(PoisonError::into_inner);
        slots.retain(|_, slot| Arc::strong_count(slot) > 1);
        slots.entry(key.to_string()).or_default().clone()
    }

    fn hold_left(&self) -> Option<Duration> {
        let until = *self.hold_until.lock().unwrap_or_else(PoisonError::into_inner);
        until?.checked_duration_since(Instant::now()).filter(|left| !left.is_zero())
    }

    fn hold(&self, retry_after: Option<&str>) {
        let seconds = retry_after.and_then(|v| v.parse().ok());
        if let Some(seconds) = seconds {
            let until = Instant::now() + Duration::from_secs(seconds).min(MAX_HOLD);
            *self.hold_until.lock().unwrap_or_else(PoisonError::into_inner) = Some(until);
        }
    }
}

/// Requests that LRCLIB answers alike share a key: letter case, spacing and fractions of a second
/// make no difference to its matching.
fn lookup_key(kind: &str, params: &[(String, String)]) -> Option<String> {
    let mut key = kind.to_string();
    for (name, value) in params {
        let value = match value.parse::<f64>() {
            Ok(seconds) if name == "duration" => format!("{seconds:.0}"),
            _ => value.split_whitespace().collect::<Vec<_>>().join(" ").to_lowercase(),
        };
        key.push('\u{1f}');
        key.push_str(name);
        key.push('=');
        key.push_str(&value);
    }
    (key.len() <= MAX_KEY_LEN && !key.contains('\0')).then_some(key)
}

#[tracing::instrument(skip_all, fields(lrclib.path = path, otel.status_code = tracing::field::Empty, otel.status_description = tracing::field::Empty))]
async fn fetch(state: &AppState, path: &str, params: &Params) -> Result<Value, UpstreamError> {
    let client = crate::http::client_builder()
        .user_agent(concat!("shirabe/", env!("CARGO_PKG_VERSION")))
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(30))
        .build()
        .map_err(|e| format!("http client: {e}"))?;
    let url = format!("{}/{path}", state.config.lrclib_api_base.trim_end_matches('/'));
    let sent = client.get(&url).query(params).send_traced().await;
    let answer = match sent {
        Ok(resp) => read_json(resp).await,
        Err(e) => Err(UpstreamError::Other(format!("upstream request: {}", e.without_url()))),
    };
    if let Err(UpstreamError::Other(e)) = &answer {
        crate::telemetry::record_error(&tracing::Span::current(), e);
    }
    answer
}

fn answer_from(cached: Cached) -> Result<Value, UpstreamError> {
    match cached {
        Cached::Found(payload) => Ok(payload),
        Cached::NoSuchTrack => Err(UpstreamError::NotFound(None)),
    }
}

#[tracing::instrument(skip_all, fields(lrclib.kind = kind, cache.hit = tracing::field::Empty))]
pub async fn cached_fetch(
    state: &AppState,
    traffic: &Traffic,
    kind: &str,
    path: &str,
    params: Params,
) -> Result<Value, UpstreamError> {
    let key = if kind == "id" { Some(path.to_string()) } else { lookup_key(kind, &params) };
    let pool = state.pools.shirabe.as_ref();
    let cache = pool.zip(key.as_deref());
    let span = tracing::Span::current();

    if let Some((pool, key)) = cache
        && let Some(cached) = resource::read(pool, key).await
    {
        span.record("cache.hit", true);
        return answer_from(cached);
    }
    let slot = traffic.slot(key.as_deref().unwrap_or_default());
    let _turn = if key.is_some() { Some(slot.lock().await) } else { None };
    // Whoever had the turn before may have asked the same question.
    if let Some((pool, key)) = cache
        && let Some(cached) = resource::read(pool, key).await
    {
        span.record("cache.hit", true);
        return answer_from(cached);
    }
    span.record("cache.hit", false);

    if let Some(left) = traffic.hold_left() {
        let retry_after = Some((left.as_secs() + 1).to_string());
        return Err(UpstreamError::RateLimited { retry_after });
    }
    let answer = fetch(state, path, &params).await;
    if let Err(UpstreamError::RateLimited { retry_after }) = &answer {
        traffic.hold(retry_after.as_deref());
    }
    if let Some((pool, key)) = cache {
        let stored = match &answer {
            Ok(payload) => resource::write(pool, key, Some(payload)).await,
            Err(UpstreamError::NotFound(_)) => resource::write(pool, key, None).await,
            Err(_) => Ok(()),
        };
        if let Err(e) = stored {
            tracing::warn!(error = %e, kind, "lrclib cache write failed");
        }
    }
    if let Err(UpstreamError::Other(e)) = &answer {
        tracing::warn!(error = %e, kind, "lrclib upstream failed");
    }
    answer
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(pairs: &[(&str, &str)]) -> Params {
        pairs.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())).collect()
    }

    #[test]
    fn equal_questions_share_a_key() {
        let key = |pairs: &[(&str, &str)]| lookup_key("get", &params(pairs)).unwrap();
        let base = key(&[("track_name", "Night  Call"), ("duration", "258.3")]);
        assert_eq!(base, key(&[("track_name", " night call "), ("duration", "258")]));
        assert_ne!(base, key(&[("track_name", "night call"), ("duration", "261")]));
        assert_ne!(key(&[("track_name", "a=b")]), key(&[("track_name", "a"), ("album_name", "b")]));
        assert_eq!(lookup_key("get", &params(&[("track_name", &"x".repeat(2000))])), None);
        assert_eq!(lookup_key("get", &params(&[("track_name", "a\0b")])), None);
    }
}
