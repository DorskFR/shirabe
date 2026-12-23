//! axum handlers implementing the MusicBrainz ws/2 subset the consumer uses.

use std::sync::Arc;

use axum::Json;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::header::CONTENT_TYPE;
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tracing::field::Empty;

use crate::error::{ApiQuery, ApiResult, traced};
use crate::models::ReleaseGroupBrowseResponse;
use crate::service::Search;
use crate::{AppState, service};

/// Common query string for the search endpoints.
#[derive(Debug, Deserialize)]
pub struct SearchParams {
    pub query: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
    // `fmt` is accepted for compatibility and only enters the cache key — shapes
    // are fixed per endpoint. `inc` is honoured by the artist lookup
    // (url-rels, genres, tags, annotation) and the release-group lookup
    // (genres, tags).
    pub fmt: Option<String>,
    pub inc: Option<String>,
}

/// Query string for the release-group browse endpoint (`?artist=<mbid>`).
#[derive(Debug, Deserialize)]
pub struct BrowseParams {
    pub artist: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
    #[allow(dead_code)]
    pub fmt: Option<String>,
    #[allow(dead_code)]
    pub inc: Option<String>,
}

impl From<SearchParams> for Search {
    fn from(params: SearchParams) -> Self {
        let SearchParams { query, limit, offset, fmt, inc: _ } = params;
        Self { query: query.unwrap_or_default(), limit, offset, fmt }
    }
}

/// Through a `Value`, which sorts the keys of a record.
fn record_json<T: Serialize>(record: T) -> Json<Value> {
    Json(serde_json::to_value(record).expect("record serializes"))
}

fn json_response(body: Bytes) -> Response {
    ([(CONTENT_TYPE, "application/json")], body).into_response()
}

/// `GET /ws/2/artist`
#[tracing::instrument(
    skip_all,
    fields(
        mb.entity = "artist",
        search.query = Empty,
        search.limit = Empty,
        search.offset = Empty,
        result.count = Empty,
        otel.status_code = Empty,
        otel.status_description = Empty,
    )
)]
pub async fn search_artist(
    State(state): State<Arc<AppState>>,
    ApiQuery(params): ApiQuery<SearchParams>,
) -> ApiResult<Response> {
    traced(service::search_artists(&state, params.into()).await.map(json_response))
}

/// `GET /ws/2/release`
#[tracing::instrument(
    skip_all,
    fields(
        mb.entity = "release",
        search.query = Empty,
        search.limit = Empty,
        search.offset = Empty,
        search.browse_arid = Empty,
        result.count = Empty,
        otel.status_code = Empty,
        otel.status_description = Empty,
    )
)]
pub async fn search_release(
    State(state): State<Arc<AppState>>,
    ApiQuery(params): ApiQuery<SearchParams>,
) -> ApiResult<Response> {
    traced(service::search_releases(&state, params.into()).await.map(json_response))
}

/// `GET /ws/2/recording`
#[tracing::instrument(
    skip_all,
    fields(
        mb.entity = "recording",
        search.query = Empty,
        search.limit = Empty,
        search.offset = Empty,
        result.count = Empty,
        otel.status_code = Empty,
        otel.status_description = Empty,
    )
)]
pub async fn search_recording(
    State(state): State<Arc<AppState>>,
    ApiQuery(params): ApiQuery<SearchParams>,
) -> ApiResult<Response> {
    traced(service::search_recordings(&state, params.into()).await.map(json_response))
}

/// `GET /ws/2/artist/{mbid}`
#[tracing::instrument(
    skip_all,
    fields(
        mb.entity = "artist",
        mb.mbid = %mbid,
        mb.inc = params.inc.as_deref().unwrap_or_default(),
        otel.status_code = Empty,
        otel.status_description = Empty,
    )
)]
pub async fn lookup_artist(
    State(state): State<Arc<AppState>>,
    Path(mbid): Path<String>,
    ApiQuery(params): ApiQuery<SearchParams>,
) -> ApiResult<Json<Value>> {
    traced(service::artist(&state, &mbid, params.inc.as_deref()).await.map(record_json))
}

/// `GET /ws/2/release/{mbid}`
#[tracing::instrument(
    skip_all,
    fields(
        mb.entity = "release",
        mb.mbid = %mbid,
        otel.status_code = Empty,
        otel.status_description = Empty,
    )
)]
pub async fn lookup_release(
    State(state): State<Arc<AppState>>,
    Path(mbid): Path<String>,
) -> ApiResult<Json<Value>> {
    traced(service::release(&state, &mbid).await.map(record_json))
}

/// `GET /ws/2/recording/{mbid}`
#[tracing::instrument(
    skip_all,
    fields(
        mb.entity = "recording",
        mb.mbid = %mbid,
        otel.status_code = Empty,
        otel.status_description = Empty,
    )
)]
pub async fn lookup_recording(
    State(state): State<Arc<AppState>>,
    Path(mbid): Path<String>,
) -> ApiResult<Json<Value>> {
    traced(service::recording(&state, &mbid).await.map(record_json))
}

/// `GET /ws/2/release-group?artist={mbid}`
#[tracing::instrument(
    skip_all,
    fields(
        mb.entity = "release-group",
        mb.artist_mbid = params.artist.as_deref().unwrap_or_default(),
        search.limit = Empty,
        search.offset = Empty,
        result.count = Empty,
        otel.status_code = Empty,
        otel.status_description = Empty,
    )
)]
pub async fn browse_release_group(
    State(state): State<Arc<AppState>>,
    ApiQuery(params): ApiQuery<BrowseParams>,
) -> ApiResult<Json<ReleaseGroupBrowseResponse>> {
    let BrowseParams { artist, limit, offset, .. } = params;
    traced(service::release_groups_of(&state, artist.as_deref(), limit, offset).await.map(Json))
}

/// `GET /ws/2/release-group/{mbid}`
#[tracing::instrument(
    skip_all,
    fields(
        mb.entity = "release-group",
        mb.mbid = %mbid,
        mb.inc = params.inc.as_deref().unwrap_or_default(),
        otel.status_code = Empty,
        otel.status_description = Empty,
    )
)]
pub async fn lookup_release_group(
    State(state): State<Arc<AppState>>,
    Path(mbid): Path<String>,
    ApiQuery(params): ApiQuery<SearchParams>,
) -> ApiResult<Json<Value>> {
    traced(service::release_group(&state, &mbid, params.inc.as_deref()).await.map(record_json))
}

/// `GET /health`, `GET /healthz` and `GET /ws/2` ping.
#[tracing::instrument(
    skip_all,
    fields(otel.status_code = Empty, otel.status_description = Empty)
)]
pub async fn health(State(state): State<Arc<AppState>>) -> ApiResult<Json<Value>> {
    traced(service::ping(&state).await)?;
    Ok(Json(json!({ "status": "ok" })))
}

/// `GET /version`.
pub async fn version() -> Json<Value> {
    Json(json!({ "version": env!("CARGO_PKG_VERSION") }))
}

/// `GET /health/sources` — per-source observability.
///
/// For every registered source, merges the live `Source::health()` probe with the
/// persisted `shirabe.source` row (last_refresh_at/status/detail written by
/// `shirabe sync <source>` CronJob runs), so a stale or errored source is obvious
/// at a glance via the `healthy` rollup. Degrades gracefully when the writable
/// shirabe pool is absent (reports only what live `health()` can determine).
#[tracing::instrument(skip_all)]
pub async fn health_sources(
    State(state): State<Arc<AppState>>,
) -> Json<crate::sources::SourcesHealthReport> {
    Json(state.registry.health_report().await)
}
