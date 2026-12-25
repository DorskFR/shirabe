//! TMDB v3 facade (SHIB-6).
//!
//! ┌──────────────────────────────────────────────────────────────────────────┐
//! │ ATTRIBUTION — TMDB                                                          │
//! │                                                                            │
//! │ This product uses the TMDB API but is not endorsed or certified by TMDB.   │
//! │ Data and images are courtesy of The Movie Database (https://themoviedb.org)│
//! └──────────────────────────────────────────────────────────────────────────┘
//!
//! Mounts the exact `/3/*` endpoints Kusaritoi's TMDB provider calls, mirroring
//! the upstream v3 JSON shapes. The inbound `api_key` query param is **accepted
//! and ignored** — Shirabe holds the real key server-side (`TMDB_API_KEY`).
//!
//! Each handler is cache-first: it serves a fresh row from `tmdb_cache` (in the
//! dedicated `tmdb` DB; TTL = `TMDB_CACHE_TTL_DAYS`, default 7d) when present,
//! otherwise calls the TMDB v3 API once with the held key and stores the payload.
//! A second identical call is served from cache and never hits upstream.
//!
//! An upstream 404 passes through as 404 and is remembered for six hours; a 429
//! passes through with its `Retry-After`; every other failure is a 502.
//!
//! Detail lookups union the client's `append_to_response` with the facade's own
//! per-kind set; a cached payload is served only when it carries every append
//! section the client asked for. Search ranking ties are broken by `popularity`.
//!
//! Graceful degradation: when `TMDB_API_KEY` is unset, a request that would need
//! upstream returns a clean 503 in TMDB's error shape
//! (`{status_code, status_message}`) — never a panic — while cached rows are still
//! served. The API server still boots and serves `/ws/2` + the other facades.

mod resource;
mod service;

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{Value, json};

use super::rate_limited;
use super::upstream::{Failure, UpstreamError};
use crate::AppState;

/// Build the `/3` route group.
pub fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/3/configuration", get(configuration))
        .route("/3/search/tv", get(search_tv))
        .route("/3/search/movie", get(search_movie))
        .route("/3/tv/{id}", get(tv))
        .route("/3/tv/{id}/season/{n}", get(tv_season))
        .route("/3/movie/{id}", get(movie))
        .route("/3/find/{id}", get(find))
}

/// `GET /3/configuration` → static TMDB image-config block, answered locally.
async fn configuration() -> Response {
    Json(json!({
        "images": {
            "base_url": "http://image.tmdb.org/t/p/",
            "secure_base_url": "https://image.tmdb.org/t/p/",
            "backdrop_sizes": ["w300", "w780", "w1280", "original"],
            "logo_sizes": ["w45", "w92", "w154", "w185", "w300", "w500", "original"],
            "poster_sizes": ["w92", "w154", "w185", "w342", "w500", "w780", "original"],
            "profile_sizes": ["w45", "w185", "h632", "original"],
            "still_sizes": ["w92", "w185", "w300", "original"]
        },
        "change_keys": []
    }))
    .into_response()
}

/// TMDB-shaped error body + status. Used when the key is absent or upstream fails.
fn tmdb_error(status: StatusCode, code: i64, message: &str) -> Response {
    (status, Json(json!({ "status_code": code, "status_message": message }))).into_response()
}

/// The 503 returned when no server-side key is configured and the request can't be
/// served from cache.
fn not_configured() -> Response {
    tmdb_error(StatusCode::SERVICE_UNAVAILABLE, 7, "TMDB source not configured")
}

fn failure_response(err: UpstreamError) -> Response {
    match err {
        UpstreamError::NotFound(body) => body.map_or_else(
            || {
                tmdb_error(
                    StatusCode::NOT_FOUND,
                    34,
                    "The resource you requested could not be found.",
                )
            },
            |body| (StatusCode::NOT_FOUND, Json(body)).into_response(),
        ),
        UpstreamError::RateLimited { retry_after } => rate_limited(
            tmdb_error(StatusCode::TOO_MANY_REQUESTS, 25, "TMDB rate limit reached"),
            retry_after.as_deref(),
        ),
        UpstreamError::Other(_) => tmdb_error(StatusCode::BAD_GATEWAY, 11, "TMDB upstream error"),
    }
}

fn answer(result: Result<Value, Failure>) -> Response {
    match result {
        Ok(payload) => Json(payload).into_response(),
        Err(Failure::NotConfigured) => not_configured(),
        Err(Failure::Upstream(err)) => failure_response(err),
    }
}

async fn search(state: &AppState, kind: &str, params: &Value) -> Response {
    let Some(raw) = params.get("query").and_then(Value::as_str) else {
        return tmdb_error(StatusCode::BAD_REQUEST, 22, "query parameter is required");
    };
    answer(service::search(state, kind, raw).await)
}

fn client_appends(params: &Value) -> Vec<String> {
    params
        .get("append_to_response")
        .and_then(Value::as_str)
        .unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect()
}

async fn detail(state: &AppState, kind: &str, id: &str, params: &Value) -> Response {
    let Ok(id) = id.parse::<i64>() else {
        return tmdb_error(StatusCode::BAD_REQUEST, 34, "invalid id");
    };
    answer(service::detail(state, kind, id, &client_appends(params)).await)
}

/// `GET /3/search/tv?query=` → `{results:[{id,name,first_air_date,…}]}`.
#[tracing::instrument(skip_all)]
async fn search_tv(State(state): State<Arc<AppState>>, Query(params): Query<Value>) -> Response {
    search(&state, "tv", &params).await
}

/// `GET /3/search/movie?query=` → `{results:[{id,title,release_date,overview,…}]}`.
#[tracing::instrument(skip_all)]
async fn search_movie(State(state): State<Arc<AppState>>, Query(params): Query<Value>) -> Response {
    search(&state, "movie", &params).await
}

/// `GET /3/tv/{id}?append_to_response=content_ratings` →
/// `{name,first_air_date,seasons:[…],external_ids:{imdb_id},content_ratings:{…}}`.
#[tracing::instrument(skip_all)]
async fn tv(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Query(params): Query<Value>,
) -> Response {
    detail(&state, "tv", &id, &params).await
}

/// `GET /3/movie/{id}?append_to_response=external_ids,release_dates` →
/// `{title,release_date,runtime,imdb_id,external_ids:{imdb_id},release_dates:{…}}`.
#[tracing::instrument(skip_all)]
async fn movie(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Query(params): Query<Value>,
) -> Response {
    detail(&state, "movie", &id, &params).await
}

/// `GET /3/find/{id}?external_source=imdb_id|tvdb_id` →
/// `{movie_results:[…],tv_results:[…],tv_episode_results:[…],…}`.
#[tracing::instrument(skip_all)]
async fn find(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Query(params): Query<Value>,
) -> Response {
    let source = params.get("external_source").and_then(Value::as_str).unwrap_or_default();
    let Some(external) = service::ExternalId::parse(source, &id) else {
        return tmdb_error(StatusCode::BAD_REQUEST, 34, "invalid id or external_source");
    };
    answer(service::find(&state, external).await)
}

/// `GET /3/tv/{id}/season/{n}` → `{episodes:[{episode_number,name,runtime}]}`.
#[tracing::instrument(skip_all, fields(tmdb.id = %id, tmdb.season = %n))]
async fn tv_season(
    State(state): State<Arc<AppState>>,
    Path((id, n)): Path<(String, String)>,
) -> Response {
    let (Ok(tv_id), Ok(season)) = (id.parse::<i64>(), n.parse::<i64>()) else {
        return tmdb_error(StatusCode::BAD_REQUEST, 34, "invalid id");
    };
    if !(1..i64::MAX / 10_000).contains(&tv_id) || !(0..10_000).contains(&season) {
        return tmdb_error(StatusCode::BAD_REQUEST, 34, "invalid id");
    }
    answer(service::tv_season(&state, tv_id, season).await)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Client `append_to_response` parsing: split on commas, trimmed, empties
    /// dropped; absent param yields an empty set.
    #[test]
    fn client_appends_parses_param() {
        let params = json!({ "append_to_response": " external_ids , release_dates ,, " });
        assert_eq!(client_appends(&params), vec!["external_ids", "release_dates"]);
        assert_eq!(client_appends(&json!({})), Vec::<String>::new());
        assert_eq!(client_appends(&json!({ "append_to_response": "" })), Vec::<String>::new());
    }
}
