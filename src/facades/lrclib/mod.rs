//! LRCLIB facade: `https://lrclib.net/api/*` under `/lrclib/api/*`, with the upstream's JSON.
//!
//! The local copy (`LRCLIB_DATABASE_URL`) answers first. What it doesn't have is asked upstream,
//! cache-first over the `shirabe` database: a lyrics record is kept for good, a search result and a
//! "no such track" are asked again after a week, because LRCLIB adds missing tracks over time.
//! `v2/search` always takes the upstream way. The write endpoints are not served.

mod library;
mod resource;
mod service;

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Extension, Json, Router};
use serde_json::json;

use self::service::{Params, Traffic};
use super::rate_limited;
use super::upstream::UpstreamError;
use crate::AppState;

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

fn failure(err: UpstreamError) -> Response {
    match err {
        UpstreamError::NotFound(Some(body)) => (StatusCode::NOT_FOUND, Json(body)).into_response(),
        UpstreamError::NotFound(None) => track_not_found(),
        UpstreamError::RateLimited { retry_after } => rate_limited(
            error(StatusCode::TOO_MANY_REQUESTS, "TooManyRequests", "Too many requests to LRCLIB"),
            retry_after.as_deref(),
        ),
        UpstreamError::Other(_) => {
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

async fn lyrics(
    state: &AppState,
    traffic: &Traffic,
    kind: &str,
    path: &str,
    params: Params,
) -> Response {
    service::lyrics(state, traffic, kind, path, params)
        .await
        .map_or_else(failure, |payload| Json(payload).into_response())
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
    lyrics(&state, &traffic, "get", "get", params).await
}

async fn by_id(
    State(state): State<Arc<AppState>>,
    Extension(traffic): Extension<Arc<Traffic>>,
    Path(id): Path<i64>,
) -> Response {
    lyrics(&state, &traffic, "id", &format!("get/{id}"), Vec::new()).await
}

async fn search(
    State(state): State<Arc<AppState>>,
    Extension(traffic): Extension<Arc<Traffic>>,
    Query(params): Query<Params>,
) -> Response {
    let params = pick(&params, &["q", "track_name", "artist_name", "album_name"]);
    lyrics(&state, &traffic, "search", "search", params).await
}

async fn search_v2(
    State(state): State<Arc<AppState>>,
    Extension(traffic): Extension<Arc<Traffic>>,
    Query(params): Query<Params>,
) -> Response {
    let params = pick(&params, &["q", "track_name", "artist_name", "album_name"]);
    lyrics(&state, &traffic, "v2/search", "v2/search", params).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(pairs: &[(&str, &str)]) -> Params {
        pairs.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())).collect()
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
