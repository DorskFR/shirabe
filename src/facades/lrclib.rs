//! LRCLIB facade: `https://lrclib.net/api/*` under `/lrclib/api/*`, with the upstream's JSON.
//!
//! Cache-first over the `shirabe` database. A lyrics record is kept for good. A search result and a
//! "no such track" are asked again after a week, because LRCLIB adds missing tracks over time.
//! Without a database every request goes upstream. The write endpoints are not served.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use axum::extract::{Path, Query, State};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Extension, Json, Router};
use serde_json::{Value, json};
use sqlx::{PgPool, Row};

use super::upstream::{UpstreamError, rate_limited, read_json};
use crate::AppState;
use crate::telemetry::client::TracedSend;

const REFRESH_AFTER: &str = "7 days";
/// Longer requests are answered but not remembered.
const MAX_KEY_LEN: usize = 1000;
const MAX_HOLD: Duration = Duration::from_secs(3600);

type Params = Vec<(String, String)>;

/// What the requests in progress share.
#[derive(Default)]
struct Traffic {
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

    fn hold(&self, retry_after: Option<&HeaderValue>) {
        let seconds = retry_after.and_then(|v| v.to_str().ok()).and_then(|v| v.parse().ok());
        if let Some(seconds) = seconds {
            let until = Instant::now() + Duration::from_secs(seconds).min(MAX_HOLD);
            *self.hold_until.lock().unwrap_or_else(PoisonError::into_inner) = Some(until);
        }
    }
}

pub fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/lrclib/api/get", get(by_signature))
        .route("/lrclib/api/get/{id}", get(by_id))
        .route("/lrclib/api/search", get(search))
        .route("/lrclib/api/v2/search", get(search_v2))
        .layer(Extension(Arc::new(Traffic::default())))
}

fn error(status: StatusCode, name: &str, message: &str) -> Response {
    let body = json!({ "message": message, "name": name, "statusCode": status.as_u16() });
    (status, Json(body)).into_response()
}

fn track_not_found() -> Response {
    error(StatusCode::NOT_FOUND, "TrackNotFound", "Failed to find specified track")
}

fn failure(kind: &str, err: UpstreamError) -> Response {
    match err {
        UpstreamError::NotFound(Some(body)) => (StatusCode::NOT_FOUND, Json(body)).into_response(),
        UpstreamError::NotFound(None) => track_not_found(),
        UpstreamError::RateLimited { retry_after } => rate_limited(
            error(StatusCode::TOO_MANY_REQUESTS, "TooManyRequests", "Too many requests to LRCLIB"),
            retry_after,
        ),
        UpstreamError::Other(e) => {
            tracing::warn!(error = %e, kind, "lrclib upstream failed");
            error(StatusCode::BAD_GATEWAY, "UpstreamError", "LRCLIB upstream error")
        }
    }
}

/// The known parameters with a value, in a fixed order; anything else is dropped.
fn pick(params: &[(String, String)], names: &[&str]) -> Params {
    names
        .iter()
        .filter_map(|name| {
            params.iter().find(|(key, value)| key == name && !value.trim().is_empty()).cloned()
        })
        .collect()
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

enum Cached {
    Found(Value),
    NoSuchTrack,
}

async fn cache_get(pool: &PgPool, key: &str) -> Option<Cached> {
    let row = sqlx::query(
        "SELECT coalesce(r.payload, l.results) AS payload
         FROM shirabe.lrclib_lookup l
         LEFT JOIN shirabe.lrclib_record r ON r.id = l.record_id
         WHERE l.lookup_key = $1
           AND (l.record_id IS NOT NULL OR l.fetched_at > now() - $2::interval)",
    )
    .bind(key)
    .bind(REFRESH_AFTER)
    .fetch_optional(pool)
    .await
    .inspect_err(|e| tracing::warn!(error = %e, "lrclib cache read failed"))
    .ok()??;
    let payload: Option<Value> = row.try_get("payload").ok()?;
    Some(payload.map_or(Cached::NoSuchTrack, Cached::Found))
}

async fn store_record(pool: &PgPool, payload: &Value) -> Result<Option<i64>, sqlx::Error> {
    let Some(id) = payload.get("id").and_then(Value::as_i64) else {
        return Ok(None);
    };
    sqlx::query(
        "INSERT INTO shirabe.lrclib_record (id, payload) VALUES ($1, $2)
         ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload, fetched_at = now()",
    )
    .bind(id)
    .bind(payload)
    .execute(pool)
    .await?;
    Ok(Some(id))
}

/// `answer` is a record, a list of search results, or `None` for a 404.
async fn cache_put(pool: &PgPool, key: &str, answer: Option<&Value>) -> Result<(), sqlx::Error> {
    let results = answer.filter(|value| value.is_array());
    let record_id = match answer {
        Some(record) if results.is_none() => match store_record(pool, record).await? {
            Some(id) => Some(id),
            None => return Ok(()),
        },
        _ => None,
    };
    sqlx::query(
        "INSERT INTO shirabe.lrclib_lookup (lookup_key, record_id, results) VALUES ($1, $2, $3)
         ON CONFLICT (lookup_key) DO UPDATE SET
             record_id = EXCLUDED.record_id, results = EXCLUDED.results, fetched_at = now()",
    )
    .bind(key)
    .bind(record_id)
    .bind(results)
    .execute(pool)
    .await?;
    Ok(())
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

fn answer_from(cached: Cached) -> Response {
    match cached {
        Cached::Found(payload) => Json(payload).into_response(),
        Cached::NoSuchTrack => track_not_found(),
    }
}

#[tracing::instrument(skip_all, fields(lrclib.kind = kind, cache.hit = tracing::field::Empty))]
async fn cached_fetch(
    state: &AppState,
    traffic: &Traffic,
    kind: &str,
    path: &str,
    params: Params,
) -> Response {
    let key = if kind == "id" { Some(path.to_string()) } else { lookup_key(kind, &params) };
    let pool = state.pools.shirabe.as_ref();
    let cache = pool.zip(key.as_deref());
    let span = tracing::Span::current();

    if let Some((pool, key)) = cache
        && let Some(cached) = cache_get(pool, key).await
    {
        span.record("cache.hit", true);
        return answer_from(cached);
    }
    let slot = traffic.slot(key.as_deref().unwrap_or_default());
    let _turn = if key.is_some() { Some(slot.lock().await) } else { None };
    // Whoever had the turn before may have asked the same question.
    if let Some((pool, key)) = cache
        && let Some(cached) = cache_get(pool, key).await
    {
        span.record("cache.hit", true);
        return answer_from(cached);
    }
    span.record("cache.hit", false);

    if let Some(left) = traffic.hold_left() {
        let retry_after = Some(HeaderValue::from(left.as_secs() + 1));
        return failure(kind, UpstreamError::RateLimited { retry_after });
    }
    let answer = fetch(state, path, &params).await;
    if let Err(UpstreamError::RateLimited { retry_after }) = &answer {
        traffic.hold(retry_after.as_ref());
    }
    if let Some((pool, key)) = cache {
        let stored = match &answer {
            Ok(payload) => cache_put(pool, key, Some(payload)).await,
            Err(UpstreamError::NotFound(_)) => cache_put(pool, key, None).await,
            Err(_) => Ok(()),
        };
        if let Err(e) = stored {
            tracing::warn!(error = %e, kind, "lrclib cache write failed");
        }
    }
    answer.map_or_else(|err| failure(kind, err), |payload| Json(payload).into_response())
}

fn missing(name: &str) -> Response {
    let message = format!("Failed to deserialize query string: missing field `{name}`");
    (StatusCode::BAD_REQUEST, message).into_response()
}

async fn by_signature(
    State(state): State<Arc<AppState>>,
    Extension(traffic): Extension<Arc<Traffic>>,
    Query(params): Query<Params>,
) -> Response {
    let params = pick(&params, &["track_name", "artist_name", "album_name", "duration"]);
    for name in ["track_name", "artist_name"] {
        if !params.iter().any(|(key, _)| key == name) {
            return missing(name);
        }
    }
    cached_fetch(&state, &traffic, "get", "get", params).await
}

async fn by_id(
    State(state): State<Arc<AppState>>,
    Extension(traffic): Extension<Arc<Traffic>>,
    Path(id): Path<i64>,
) -> Response {
    cached_fetch(&state, &traffic, "id", &format!("get/{id}"), Vec::new()).await
}

async fn search(
    State(state): State<Arc<AppState>>,
    Extension(traffic): Extension<Arc<Traffic>>,
    Query(params): Query<Params>,
) -> Response {
    let params = pick(&params, &["q", "track_name", "artist_name", "album_name"]);
    cached_fetch(&state, &traffic, "search", "search", params).await
}

async fn search_v2(
    State(state): State<Arc<AppState>>,
    Extension(traffic): Extension<Arc<Traffic>>,
    Query(params): Query<Params>,
) -> Response {
    let params = pick(&params, &["q", "track_name", "artist_name", "album_name"]);
    cached_fetch(&state, &traffic, "v2/search", "v2/search", params).await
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

    #[test]
    fn unknown_and_blank_parameters_are_dropped() {
        let given = params(&[("x", "1"), ("artist_name", "B"), ("album_name", " "), ("q", "A")]);
        assert_eq!(
            pick(&given, &["q", "artist_name", "album_name"]),
            params(&[("q", "A"), ("artist_name", "B")])
        );
    }
}
