//! The ws/2 rules: what a query asks for, which lookup answers it, and the search cache.
//! HTTP is in [`crate::handlers`], the SQL in [`crate::repo`].

use std::future::Future;

use axum::body::Bytes;
use serde::Serialize;
use tracing::Span;
use uuid::Uuid;

use crate::error::{ApiError, ApiResult};
use crate::models::{
    ArtistLookup, ArtistSearchResponse, Recording, RecordingSearchResponse, Release,
    ReleaseGroupBrowseResponse, ReleaseGroupDetail, ReleaseSearchResponse,
};
use crate::repo::{self, SearchPage};
use crate::search::SessionKnobs;
use crate::search_cache::{Computed, SearchKey};
use crate::{AppState, query};

/// One search request as the client sent it.
#[derive(Debug, Default)]
pub struct Search {
    pub query: String,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
    /// Only enters the cache key: shapes are fixed per endpoint.
    pub fmt: Option<String>,
}

struct Paging {
    limit: i64,
    offset: i64,
    key: SearchKey,
}

impl Search {
    /// Resolves the paging and records it on the handler's span.
    fn paging(&self, state: &AppState, entity: &'static str) -> Paging {
        let limit = state.config.resolve_limit(self.limit);
        let offset = resolve_offset(self.offset);
        let span = Span::current();
        span.record("search.query", self.query.as_str());
        span.record("search.limit", limit);
        span.record("search.offset", offset);
        let key = SearchKey::new(entity, &self.query, limit, offset, self.fmt.as_deref());
        Paging { limit, offset, key }
    }
}

/// Serialise a search response the same way `axum::Json` does, so cached and
/// fresh bodies are byte-identical.
fn json_bytes<T: Serialize>(value: &T) -> Bytes {
    Bytes::from(serde_json::to_vec(value).expect("search response serializes"))
}

/// Run a search through the response cache: serve a fresh hit, otherwise
/// execute `search` once for every concurrent identical request. `search`
/// returns the response and whether it timed out; a timed-out one is served
/// but not stored, so a retry reaches the database again.
async fn cached_search<F, Fut, T>(state: &AppState, key: SearchKey, search: F) -> ApiResult<Bytes>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = ApiResult<(T, bool)>>,
    T: Serialize,
{
    state
        .search_cache
        .get_or_compute(key, || async {
            let (response, timed_out) = search().await?;
            Ok::<_, ApiError>(Computed { body: json_bytes(&response), cacheable: !timed_out })
        })
        .await
}

pub async fn search_artists(state: &AppState, request: Search) -> ApiResult<Bytes> {
    let span = Span::current();
    let parsed = query::parse(&request.query);
    // Artist endpoint: the name is the bare query (or an explicit artist:field).
    let name = parsed
        .bare
        .or(parsed.artist)
        .ok_or_else(|| ApiError::BadRequest("missing query".into()))?;
    let Paging { limit, offset, key } = request.paging(state, "artist");
    cached_search(state, key, || async {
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

pub async fn search_releases(state: &AppState, request: Search) -> ApiResult<Bytes> {
    let span = Span::current();
    let parsed = query::parse(&request.query);
    let Paging { limit, offset, key } = request.paging(state, "release");
    if let Some(arid) = parsed.arid.as_deref() {
        let gid = parse_mbid(arid)?;
        span.record("search.browse_arid", tracing::field::display(gid));
        return cached_search(state, key, || async {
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
    cached_search(state, key, || async {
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

pub async fn search_recordings(state: &AppState, request: Search) -> ApiResult<Bytes> {
    let span = Span::current();
    let parsed = query::parse(&request.query);
    let title = parsed
        .recording
        .clone()
        .or_else(|| parsed.bare.clone())
        .ok_or_else(|| ApiError::BadRequest("missing recording title".into()))?;
    let Paging { limit, offset, key } = request.paging(state, "recording");
    cached_search(state, key, || async {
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

fn resolve_offset(offset: Option<i64>) -> i64 {
    offset.unwrap_or(0).max(0)
}

/// Parse an MBID, mapping malformed UUIDs to 400.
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

pub async fn artist(state: &AppState, mbid: &str, inc: Option<&str>) -> ApiResult<ArtistLookup> {
    let gid = parse_mbid(mbid)?;
    repo::lookup_artist(state.pool(), gid, artist_includes(inc)).await?.ok_or(ApiError::NotFound)
}

pub async fn release(state: &AppState, mbid: &str) -> ApiResult<Release> {
    let gid = parse_mbid(mbid)?;
    repo::lookup_release(state.pool(), gid).await?.ok_or(ApiError::NotFound)
}

pub async fn recording(state: &AppState, mbid: &str) -> ApiResult<Recording> {
    let gid = parse_mbid(mbid)?;
    repo::lookup_recording(state.pool(), gid).await?.ok_or(ApiError::NotFound)
}

pub async fn release_group(
    state: &AppState,
    mbid: &str,
    inc: Option<&str>,
) -> ApiResult<ReleaseGroupDetail> {
    let gid = parse_mbid(mbid)?;
    repo::lookup_release_group(state.pool(), gid, release_group_includes(inc))
        .await?
        .ok_or(ApiError::NotFound)
}

pub async fn release_groups_of(
    state: &AppState,
    artist: Option<&str>,
    limit: Option<i64>,
    offset: Option<i64>,
) -> ApiResult<ReleaseGroupBrowseResponse> {
    let artist = artist.ok_or_else(|| ApiError::BadRequest("missing artist".into()))?;
    let gid = parse_mbid(artist)?;
    let limit = state.config.resolve_limit(limit);
    let offset = resolve_offset(offset);
    let span = Span::current();
    span.record("search.limit", limit);
    span.record("search.offset", offset);
    let (total, release_groups) =
        repo::browse_release_groups(state.pool(), gid, limit, offset).await?;
    span.record("result.count", total);
    Ok(ReleaseGroupBrowseResponse {
        release_group_count: total,
        release_group_offset: offset,
        release_groups,
    })
}

pub async fn ping(state: &AppState) -> ApiResult<()> {
    Ok(repo::ping(state.pool()).await?)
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
