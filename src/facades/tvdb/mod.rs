//! TheTVDB v4 facade (SHIB-7).
//!
//! ┌──────────────────────────────────────────────────────────────────────────┐
//! │ ATTRIBUTION / LICENSING — TheTVDB                                           │
//! │                                                                            │
//! │ Metadata provided by TheTVDB (https://thetvdb.com). This deployment uses a │
//! │ single licensed project API key (+ optional operator PIN) held strictly    │
//! │ server-side. The real key/PIN are NEVER re-exposed to clients: `/v4/login` │
//! │ ACCEPTS any client apikey/pin and mints a Shirabe token instead, while the │
//! │ real key is used in-process to obtain the upstream bearer.                 │
//! └──────────────────────────────────────────────────────────────────────────┘
//!
//! Mounts the exact `/v4/*` endpoints Kusaritoi's TVDB provider calls, mirroring
//! the upstream v4 JSON shapes. Each data handler is cache-first: it serves a fresh
//! row from `tvdb_cache` (in the dedicated `tvdb` DB; TTL = `TVDB_CACHE_TTL_DAYS`,
//! default 7d) when present, otherwise calls the v4 API once with the in-memory
//! server bearer and stores the payload. A second identical call is served from
//! cache and never hits upstream.
//!
//! An upstream 404 passes through as 404 and is remembered for six hours; a 429
//! passes through with its `Retry-After`; every other failure is a 502.
//!
//! `name`, `aliases`, and `translations` are preserved verbatim in the cached
//! payload so non-latin names survive (Kusaritoi scores against these).
//!
//! `/v4/search` drops the upstream `links` block (consumers don't page search).
//!
//! Graceful degradation: when `TVDB_API_KEY` is unset, a request that would need
//! upstream returns a clean failure in TheTVDB's `{status:"failure", message}` shape
//! (HTTP 503) — never a panic — while cached rows are still served. The API server
//! still boots and serves `/ws/2` + the other facades.

mod resource;
mod service;

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};

use super::rate_limited;
use super::upstream::{Failure, UpstreamError};
use crate::AppState;

/// Build the `/v4` route group.
pub fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/v4/login", post(login))
        .route("/v4/search", get(search))
        .route("/v4/series/{id}", get(series))
        .route("/v4/series/{id}/extended", get(series_extended))
        .route("/v4/series/{id}/episodes/{season_type}", get(series_episodes))
        .route("/v4/series/{id}/episodes/{season_type}/{lang}", get(series_episodes_lang))
        .route("/v4/movies/{id}", get(movie))
        .route("/v4/series/slug/{slug}", get(series_by_slug))
        .route("/v4/movies/slug/{slug}", get(movie_by_slug))
}

/// TheTVDB-shaped failure body + status. Used when the key is absent or upstream
/// fails. Shape: `{ "status": "failure", "message": "…" }`.
fn tvdb_failure(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({ "status": "failure", "message": message }))).into_response()
}

/// The 503 returned when no server-side key is configured and the request can't be
/// served from cache.
fn not_configured() -> Response {
    tvdb_failure(StatusCode::SERVICE_UNAVAILABLE, "TheTVDB source not configured")
}

/// Parse a TheTVDB id that may be either a bare integer (`1396`) or a prefixed slug
/// (`series-1396` / `movie-1396`) into the numeric id used upstream.
fn numeric_id(raw: &str) -> Option<i64> {
    raw.rsplit('-').next().unwrap_or(raw).parse::<i64>().ok()
}

/// A path segment safe to forward upstream: rejects decoded `/`, `?`, `..` etc.
fn is_path_token(raw: &str) -> bool {
    !raw.is_empty() && raw.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
}

fn failure_response(err: UpstreamError) -> Response {
    match err {
        UpstreamError::NotFound(body) => body.map_or_else(
            || tvdb_failure(StatusCode::NOT_FOUND, "NotFoundException: not found"),
            |body| (StatusCode::NOT_FOUND, Json(body)).into_response(),
        ),
        UpstreamError::RateLimited { retry_after } => rate_limited(
            tvdb_failure(StatusCode::TOO_MANY_REQUESTS, "TheTVDB rate limit reached"),
            retry_after.as_deref(),
        ),
        UpstreamError::Other(_) => tvdb_failure(StatusCode::BAD_GATEWAY, "TheTVDB upstream error"),
    }
}

fn answer(result: Result<Value, Failure>) -> Response {
    match result {
        Ok(payload) => Json(payload).into_response(),
        Err(Failure::NotConfigured) => not_configured(),
        Err(Failure::Upstream(err)) => failure_response(err),
    }
}

/// `POST /v4/login` — accept any client apikey/pin and mint a Shirabe token.
///
/// The real project key/PIN stay server-side; we do NOT proxy the client's creds.
/// For the single-tenant homelab the minted token is a constant the facade also
/// accepts back as a Bearer (any Bearer is accepted on data calls). When no
/// server-side key is configured this still returns a clean failure (so Kusaritoi
/// sees a graceful error), never a 500.
#[tracing::instrument(skip_all)]
async fn login(State(state): State<Arc<AppState>>) -> Response {
    if state.config.tvdb_api_key.is_none() {
        return not_configured();
    }
    // Mint a Shirabe-scoped token. It is opaque to the client and never carries the
    // real key. The data handlers accept any Bearer in single-tenant operation.
    Json(json!({ "data": { "token": SHIRABE_TOKEN } })).into_response()
}

/// The opaque token `/v4/login` mints. Constant for the single-tenant homelab; it
/// never embeds the real upstream key/PIN.
const SHIRABE_TOKEN: &str = "shirabe-tvdb-token";

/// `GET /v4/search?type=series&query=` → `{data:[{tvdb_id,name,year,aliases,
/// translations,…}]}`.
#[tracing::instrument(skip_all)]
async fn search(State(state): State<Arc<AppState>>, Query(params): Query<Value>) -> Response {
    let Some(raw) = params.get("query").and_then(Value::as_str) else {
        return tvdb_failure(StatusCode::BAD_REQUEST, "query parameter is required");
    };
    let search_type = params.get("type").and_then(Value::as_str).unwrap_or("series");
    answer(service::search(&state, raw, search_type).await)
}

async fn series_detail(state: &AppState, id: &str, extended: bool) -> Response {
    let Some(id) = numeric_id(id) else {
        return tvdb_failure(StatusCode::BAD_REQUEST, "invalid series id");
    };
    answer(service::series_detail(state, id, extended).await)
}

/// `GET /v4/series/{id}`.
#[tracing::instrument(skip_all)]
async fn series(State(state): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    series_detail(&state, &id, false).await
}

/// `GET /v4/series/{id}/extended` → `{data:{name,firstAired,seasons:[…],remoteIds}}`.
#[tracing::instrument(skip_all)]
async fn series_extended(State(state): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    series_detail(&state, &id, true).await
}

/// `GET /v4/series/{id}/episodes/{season_type}?season=&page=` → paginated episodes.
/// `{data:{episodes:[…]}, links:{next}}`. One page is fetched per call (Kusaritoi
/// walks `links.next`); the cache key includes the season type, season, and page.
#[tracing::instrument(skip_all)]
async fn series_episodes(
    State(state): State<Arc<AppState>>,
    Path((id_raw, season_type)): Path<(String, String)>,
    Query(params): Query<Value>,
) -> Response {
    episodes(&state, &id_raw, &season_type, None, &params).await
}

/// `GET /v4/series/{id}/episodes/{season_type}/{lang}?season=&page=` → the same
/// paginated episodes with names/overviews translated to `lang` (e.g. `eng`).
#[tracing::instrument(skip_all)]
async fn series_episodes_lang(
    State(state): State<Arc<AppState>>,
    Path((id_raw, season_type, lang)): Path<(String, String, String)>,
    Query(params): Query<Value>,
) -> Response {
    if !is_path_token(&lang) {
        return tvdb_failure(StatusCode::BAD_REQUEST, "invalid language");
    }
    episodes(&state, &id_raw, &season_type, Some(&lang), &params).await
}

async fn episodes(
    state: &AppState,
    id_raw: &str,
    season_type: &str,
    lang: Option<&str>,
    params: &Value,
) -> Response {
    let Some(series_id) = numeric_id(id_raw) else {
        return tvdb_failure(StatusCode::BAD_REQUEST, "invalid series id");
    };
    if !is_path_token(season_type) {
        return tvdb_failure(StatusCode::BAD_REQUEST, "invalid season type");
    }
    let season = params.get("season").and_then(value_as_str_or_num);
    let page = params.get("page").and_then(value_as_str_or_num).unwrap_or_else(|| "0".to_string());
    let is_number = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if !is_number(&page) || season.as_deref().is_some_and(|s| !is_number(s)) {
        return tvdb_failure(StatusCode::BAD_REQUEST, "invalid season or page");
    }
    let query = service::EpisodePage { series_id, season_type, lang, season, page };
    answer(service::episodes(state, query).await)
}

/// Read a query param that may arrive as a JSON string or number into a string.
fn value_as_str_or_num(v: &Value) -> Option<String> {
    v.as_str().map(ToString::to_string).or_else(|| v.as_i64().map(|n| n.to_string()))
}

/// `GET /v4/movies/{id}` → movie record (cross-IDs via `remoteIds`).
#[tracing::instrument(skip_all)]
async fn movie(State(state): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    let Some(id) = numeric_id(&id) else {
        return tvdb_failure(StatusCode::BAD_REQUEST, "invalid movie id");
    };
    answer(service::movie(&state, id).await)
}

async fn by_slug(state: &AppState, kind: &str, slug: &str) -> Response {
    let valid = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-';
    if slug.is_empty() || slug.len() > 200 || !slug.bytes().all(valid) {
        return tvdb_failure(StatusCode::BAD_REQUEST, "invalid slug");
    }
    answer(service::by_slug(state, kind, slug).await)
}

/// `GET /v4/series/slug/{slug}`: the series behind a TheTVDB link.
#[tracing::instrument(skip_all)]
async fn series_by_slug(State(state): State<Arc<AppState>>, Path(slug): Path<String>) -> Response {
    by_slug(&state, "series", &slug).await
}

/// `GET /v4/movies/slug/{slug}`: the film behind a TheTVDB link.
#[tracing::instrument(skip_all)]
async fn movie_by_slug(State(state): State<Arc<AppState>>, Path(slug): Path<String>) -> Response {
    by_slug(&state, "movies", &slug).await
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use axum::http::Request;
    use clap::Parser;
    use tower::ServiceExt;

    use super::*;
    use crate::config::Cli;
    use crate::db::{Pools, connect_lazy};
    use crate::facades::coverart::CoverArtState;
    use crate::sources::Registry;
    use crate::sources::tvdb::TokenStore;

    fn test_state(tvdb_api_key: Option<&str>) -> Arc<AppState> {
        let mut args = vec!["shirabe", "--database-url", "postgres://x/x"];
        if let Some(key) = tvdb_api_key {
            args.extend(["--tvdb-api-key", key]);
        }
        let config = Cli::try_parse_from(args).unwrap().config;
        let pools = Pools {
            musicbrainz: connect_lazy("postgres://x/x", 1).unwrap(),
            shirabe: None,
            imdb: None,
            tmdb: None,
            tvdb: None,
            fanart: None,
            lrclib: None,
        };
        let tvdb_tokens = TokenStore::new();
        let registry = Registry::with_defaults(pools.clone(), config.clone(), tvdb_tokens.clone());
        let coverart = CoverArtState::new(&config);
        let search_cache = AppState::search_cache_for(&config);
        Arc::new(AppState { pools, config, registry, tvdb_tokens, coverart, search_cache })
    }

    async fn post_login(state: Arc<AppState>, content_type: Option<&str>, body: Body) -> Response {
        let mut req = Request::builder().method("POST").uri("/v4/login");
        if let Some(ct) = content_type {
            req = req.header("content-type", ct);
        }
        router().with_state(state).oneshot(req.body(body).unwrap()).await.unwrap()
    }

    async fn body_json(resp: Response) -> Value {
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    /// `/v4/login` accepts any body — empty `{}`, real-looking creds, malformed
    /// JSON, or no body at all — and mints `{data:{token}}`.
    #[tokio::test]
    async fn login_accepts_any_body() {
        let cases: [(Option<&str>, &str); 4] = [
            (Some("application/json"), "{}"),
            (Some("application/json"), r#"{"apikey":"client-key","pin":"1234"}"#),
            (Some("application/json"), "not json at all"),
            (None, ""),
        ];
        for (ct, body) in cases {
            let resp = post_login(test_state(Some("real-key")), ct, Body::from(body)).await;
            assert_eq!(resp.status(), StatusCode::OK, "body {body:?}");
            let json = body_json(resp).await;
            assert_eq!(json["data"]["token"], SHIRABE_TOKEN, "body {body:?}");
        }
    }

    /// Without a server-side key `/v4/login` is 503 in TheTVDB failure shape.
    #[tokio::test]
    async fn login_503_when_key_unset() {
        let resp = post_login(test_state(None), Some("application/json"), Body::from("{}")).await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let json = body_json(resp).await;
        assert_eq!(json["status"], "failure");
    }

    /// A bare integer, a `series-` slug, and a `movie-` slug all resolve to the
    /// numeric id; non-numeric tails are rejected.
    #[test]
    fn parses_numeric_and_slug_ids() {
        assert_eq!(numeric_id("1396"), Some(1396));
        assert_eq!(numeric_id("series-1396"), Some(1396));
        assert_eq!(numeric_id("movie-42"), Some(42));
        assert_eq!(numeric_id("series-abc"), None);
        assert_eq!(numeric_id(""), None);
    }

    #[test]
    fn path_token_rejects_traversal_and_query() {
        for ok in ["default", "official", "eng", "pt-br"] {
            assert!(is_path_token(ok), "{ok}");
        }
        for bad in ["", "..", "a/b", "x?page=1", "e ng", "a:b", "a%2Fb"] {
            assert!(!is_path_token(bad), "{bad}");
        }
    }
}
