//! axum handlers implementing the MusicBrainz ws/2 subset the consumer uses.

use std::future::Future;
use std::sync::Arc;

use axum::Json;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::header::CONTENT_TYPE;
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tracing::Span;
use tracing::field::Empty;
use uuid::Uuid;

use crate::error::{ApiError, ApiQuery, ApiResult, traced};
use crate::models::{
    ArtistSearchResponse, RecordingSearchResponse, ReleaseGroupBrowseResponse,
    ReleaseSearchResponse,
};
use crate::repo::SearchPage;
use crate::search::SessionKnobs;
use crate::search_cache::{Computed, SearchKey};
use crate::{AppState, query, repo};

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

/// Serialise a search response the same way `axum::Json` does, so cached and
/// fresh bodies are byte-identical.
fn json_bytes<T: Serialize>(value: &T) -> Bytes {
    Bytes::from(serde_json::to_vec(value).expect("search response serializes"))
}

fn json_response(body: Bytes) -> Response {
    ([(CONTENT_TYPE, "application/json")], body).into_response()
}

/// Run a search through the response cache: serve a fresh hit, otherwise
/// execute `search` once for every concurrent identical request. `search`
/// returns the response and whether it timed out; a timed-out one is served
/// but not stored, so a retry reaches the database again.
async fn cached_search<F, Fut, T>(
    state: &AppState,
    key: SearchKey,
    search: F,
) -> ApiResult<Response>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = ApiResult<(T, bool)>>,
    T: Serialize,
{
    let body = state
        .search_cache
        .get_or_compute(key, || async {
            let (response, timed_out) = search().await?;
            Ok::<_, ApiError>(Computed { body: json_bytes(&response), cacheable: !timed_out })
        })
        .await?;
    Ok(json_response(body))
}

/// Record the resolved paging of a search on the handler span.
fn record_paging(span: &Span, query: &str, limit: i64, offset: i64) {
    span.record("search.query", query);
    span.record("search.limit", limit);
    span.record("search.offset", offset);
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
    let span = Span::current();
    traced(
        async {
            let raw = params.query.unwrap_or_default();
            let parsed = query::parse(&raw);
            // Artist endpoint: the name is the bare query (or an explicit artist:field).
            let name = parsed
                .bare
                .or(parsed.artist)
                .ok_or_else(|| ApiError::BadRequest("missing query".into()))?;
            let limit = state.config.resolve_limit(params.limit);
            let offset = resolve_offset(params.offset);
            record_paging(&span, &raw, limit, offset);
            let key = SearchKey::new("artist", &raw, limit, offset, params.fmt.as_deref());
            cached_search(&state, key, || async {
                let SearchPage { count, items: artists, timed_out } = repo::search_artists(
                    state.pool(),
                    &name,
                    limit,
                    offset,
                    state.config.similarity_threshold,
                    SessionKnobs::from_config(&state.config),
                )
                .await?;
                span.record("result.count", count);
                Ok((ArtistSearchResponse { count, offset, artists }, timed_out))
            })
            .await
        }
        .await,
    )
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
    let span = Span::current();
    traced(
        async {
            let raw = params.query.unwrap_or_default();
            let parsed = query::parse(&raw);
            let limit = state.config.resolve_limit(params.limit);
            let offset = resolve_offset(params.offset);
            record_paging(&span, &raw, limit, offset);
            let key = SearchKey::new("release", &raw, limit, offset, params.fmt.as_deref());
            if let Some(arid) = parsed.arid.as_deref() {
                let gid = parse_mbid(arid)?;
                span.record("search.browse_arid", tracing::field::display(gid));
                return cached_search(&state, key, || async {
                    let (count, releases) = repo::browse_releases_by_artist(
                        state.pool(),
                        gid,
                        parsed.primary_type.as_deref(),
                        parsed.status.as_deref(),
                        limit,
                        offset,
                    )
                    .await?;
                    span.record("result.count", count);
                    Ok((ReleaseSearchResponse { count, offset, releases }, false))
                })
                .await;
            }
            let title = parsed
                .release
                .clone()
                .or_else(|| parsed.bare.clone())
                .ok_or_else(|| ApiError::BadRequest("missing release title".into()))?;
            cached_search(&state, key, || async {
                let SearchPage { count, items: releases, timed_out } = repo::search_releases(
                    state.pool(),
                    &title,
                    repo::ReleaseFilters {
                        artist: parsed.artist.as_deref(),
                        year: parsed.date_year.as_deref(),
                        primary_type: parsed.primary_type.as_deref(),
                        status: parsed.status.as_deref(),
                    },
                    limit,
                    offset,
                    state.config.similarity_threshold,
                    SessionKnobs::from_config(&state.config),
                )
                .await?;
                span.record("result.count", count);
                Ok((ReleaseSearchResponse { count, offset, releases }, timed_out))
            })
            .await
        }
        .await,
    )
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
    let span = Span::current();
    traced(
        async {
            let raw = params.query.unwrap_or_default();
            let parsed = query::parse(&raw);
            let title = parsed
                .recording
                .clone()
                .or_else(|| parsed.bare.clone())
                .ok_or_else(|| ApiError::BadRequest("missing recording title".into()))?;
            let limit = state.config.resolve_limit(params.limit);
            let offset = resolve_offset(params.offset);
            record_paging(&span, &raw, limit, offset);
            let key = SearchKey::new("recording", &raw, limit, offset, params.fmt.as_deref());
            cached_search(&state, key, || async {
                let SearchPage { count, items: recordings, timed_out } = repo::search_recordings(
                    state.pool(),
                    &title,
                    parsed.artist.as_deref(),
                    limit,
                    offset,
                    state.config.similarity_threshold,
                    SessionKnobs::from_config(&state.config),
                )
                .await?;
                span.record("result.count", count);
                Ok((RecordingSearchResponse { count, offset, recordings }, timed_out))
            })
            .await
        }
        .await,
    )
}

fn resolve_offset(offset: Option<i64>) -> i64 {
    offset.unwrap_or(0).max(0)
}

/// Parse a path MBID, mapping malformed UUIDs to 400.
fn parse_mbid(raw: &str) -> ApiResult<Uuid> {
    Uuid::parse_str(raw).map_err(|_| ApiError::BadRequest(format!("invalid mbid: {raw}")))
}

/// True when an `inc=` param (space/`+`-separated list) contains the given token.
fn inc_has(inc: Option<&str>, token: &str) -> bool {
    inc.is_some_and(|s| s.split([' ', '+']).any(|t| t == token))
}

fn artist_includes(inc: Option<&str>) -> repo::ArtistIncludes {
    repo::ArtistIncludes {
        url_rels: inc_has(inc, "url-rels"),
        genres: inc_has(inc, "genres"),
        tags: inc_has(inc, "tags"),
        annotation: inc_has(inc, "annotation"),
    }
}

fn release_group_includes(inc: Option<&str>) -> repo::ReleaseGroupIncludes {
    repo::ReleaseGroupIncludes { genres: inc_has(inc, "genres"), tags: inc_has(inc, "tags") }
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
    traced(
        async {
            let gid = parse_mbid(&mbid)?;
            let inc = artist_includes(params.inc.as_deref());
            let artist =
                repo::lookup_artist(state.pool(), gid, inc).await?.ok_or(ApiError::NotFound)?;
            Ok(Json(serde_json::to_value(artist).expect("artist serializes")))
        }
        .await,
    )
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
    traced(
        async {
            let gid = parse_mbid(&mbid)?;
            let release =
                repo::lookup_release(state.pool(), gid).await?.ok_or(ApiError::NotFound)?;
            Ok(Json(serde_json::to_value(release).expect("release serializes")))
        }
        .await,
    )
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
    traced(
        async {
            let gid = parse_mbid(&mbid)?;
            let recording =
                repo::lookup_recording(state.pool(), gid).await?.ok_or(ApiError::NotFound)?;
            Ok(Json(serde_json::to_value(recording).expect("recording serializes")))
        }
        .await,
    )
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
    let span = Span::current();
    traced(
        async {
            let artist = params
                .artist
                .as_deref()
                .ok_or_else(|| ApiError::BadRequest("missing artist".into()))?;
            let gid = parse_mbid(artist)?;
            let limit = state.config.resolve_limit(params.limit);
            let offset = resolve_offset(params.offset);
            span.record("search.limit", limit);
            span.record("search.offset", offset);
            let (total, release_groups) =
                repo::browse_release_groups(state.pool(), gid, limit, offset).await?;
            span.record("result.count", total);
            Ok(Json(ReleaseGroupBrowseResponse {
                release_group_count: total,
                release_group_offset: offset,
                release_groups,
            }))
        }
        .await,
    )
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
    traced(
        async {
            let gid = parse_mbid(&mbid)?;
            let inc = release_group_includes(params.inc.as_deref());
            let group = repo::lookup_release_group(state.pool(), gid, inc)
                .await?
                .ok_or(ApiError::NotFound)?;
            Ok(Json(serde_json::to_value(group).expect("release group serializes")))
        }
        .await,
    )
}

/// `GET /health`, `GET /healthz` and `GET /ws/2` ping.
#[tracing::instrument(
    skip_all,
    fields(otel.status_code = Empty, otel.status_description = Empty)
)]
pub async fn health(State(state): State<Arc<AppState>>) -> ApiResult<Json<Value>> {
    traced(repo::ping(state.pool()).await.map_err(ApiError::from))?;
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

#[cfg(test)]
mod tests {
    use super::{artist_includes, inc_has, release_group_includes, resolve_offset};

    #[test]
    fn resolve_offset_defaults_and_clamps() {
        assert_eq!(resolve_offset(None), 0);
        assert_eq!(resolve_offset(Some(0)), 0);
        assert_eq!(resolve_offset(Some(50)), 50);
        assert_eq!(resolve_offset(Some(-1)), 0);
        assert_eq!(resolve_offset(Some(i64::MIN)), 0);
    }

    #[test]
    fn inc_has_matches_tokens() {
        assert!(inc_has(Some("url-rels"), "url-rels"));
        assert!(inc_has(Some("aliases+url-rels"), "url-rels"));
        assert!(inc_has(Some("aliases url-rels"), "url-rels"));
        assert!(!inc_has(Some("url-rels-extra"), "url-rels"));
        assert!(!inc_has(Some("aliases"), "url-rels"));
        assert!(!inc_has(None, "url-rels"));
    }

    #[test]
    fn artist_includes_requires_each_token() {
        let inc = artist_includes(Some("genres+tags+url-rels+annotation"));
        assert!(inc.url_rels && inc.genres && inc.tags && inc.annotation);

        let inc = artist_includes(Some("genres"));
        assert!(inc.genres);
        assert!(!inc.url_rels && !inc.tags && !inc.annotation);

        let inc = artist_includes(Some("aliases"));
        assert!(!inc.url_rels && !inc.genres && !inc.tags && !inc.annotation);

        let inc = artist_includes(None);
        assert!(!inc.url_rels && !inc.genres && !inc.tags && !inc.annotation);
    }

    #[test]
    fn release_group_includes_requires_each_token() {
        let inc = release_group_includes(Some("genres+tags"));
        assert!(inc.genres && inc.tags);

        let inc = release_group_includes(Some("artist-credits+releases+genres"));
        assert!(inc.genres);
        assert!(!inc.tags);

        let inc = release_group_includes(Some("artist-credits+releases"));
        assert!(!inc.genres && !inc.tags);

        let inc = release_group_includes(None);
        assert!(!inc.genres && !inc.tags);
    }
}
