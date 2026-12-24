//! fanart.tv v3 facade.
//!
//! ┌──────────────────────────────────────────────────────────────────────────┐
//! │ ATTRIBUTION — fanart.tv                                                     │
//! │                                                                            │
//! │ Artwork provided by fanart.tv (https://fanart.tv). This deployment uses a  │
//! │ single project API key (+ optional personal `client_key`) held strictly    │
//! │ server-side (`FANART_API_KEY` / `FANART_PERSONAL_API_KEY`); the real key is │
//! │ NEVER re-exposed to clients.                                                │
//! └──────────────────────────────────────────────────────────────────────────┘
//!
//! Mounts the `/v3/*` endpoints Kusaritoi's fanart.tv provider calls, mirroring the
//! upstream v3 JSON shapes. Each handler is cache-first: it serves a fresh row from
//! `fanart_cache` (in the dedicated `fanart` DB; TTL = `FANART_CACHE_TTL_DAYS`,
//! default 7d) when present, otherwise calls the v3 API once with the held key,
//! stores the payload, and returns it. A second identical call is served from cache
//! and never hits upstream.
//!
//! Client-supplied credentials (an `api-key` header or an `?api_key=` query param)
//! are accepted and ignored: they never cause an error and never reach the upstream
//! request or the cache key — Shirabe always uses its own server-side key.
//!
//! An upstream 404 passes through as 404 (authoritative "no artwork for this id",
//! safe for consumers to negative-cache); other upstream failures surface as 502.
//!
//! Graceful degradation: when `FANART_API_KEY` is unset, a request that would need
//! upstream returns a clean 503 in fanart.tv's `{status:"error", error message}`
//! shape — never a panic — while cached rows are still served. The API server still
//! boots and serves `/ws/2` + the other facades.
//!
//! Asset URLs (`assets.fanart.tv/...`) in responses are rewritten to route through
//! the caache byte proxy (`/_ia/<host>/<path>`) so large images are fetched + cached
//! there rather than streamed straight to the timeout-bound client.

mod resource;
mod service;

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{Value, json};

use self::service::Failure;
use crate::AppState;

/// Build the `/v3` route group.
pub fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/v3/music/{mbid}", get(music))
        .route("/v3/music/albums/{mbid}", get(music_albums))
        .route("/v3/movies/{id}", get(movies))
        .route("/v3/tv/{id}", get(tv))
}

/// fanart.tv-shaped error body + status. Used when the key is absent or upstream
/// fails. Shape: `{ "status": "error", "error message": "…" }`.
fn fanart_error(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({ "status": "error", "error message": message }))).into_response()
}

/// The 503 returned when no server-side key is configured and the request can't be
/// served from cache.
fn not_configured() -> Response {
    fanart_error(StatusCode::SERVICE_UNAVAILABLE, "fanart.tv source not configured")
}

fn answer(result: Result<Value, Failure>) -> Response {
    match result {
        Ok(payload) => Json(payload).into_response(),
        Err(Failure::NotConfigured) => not_configured(),
        Err(Failure::NotFound(body)) => (StatusCode::NOT_FOUND, Json(body)).into_response(),
        Err(Failure::Upstream) => fanart_error(StatusCode::BAD_GATEWAY, "fanart.tv upstream error"),
    }
}

async fn artwork(state: &AppState, key: &str, kind: &str, path: &str) -> Response {
    if key.is_empty() || !key.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') {
        return fanart_error(StatusCode::BAD_REQUEST, "invalid id");
    }
    answer(service::cached_fetch(state, key, kind, path).await)
}

/// `GET /v3/music/{mbid}` → artist artwork (`artistthumb`, `artistbackground`,
/// `musiclogo`, `hdmusiclogo`, `musicbanner`, …).
#[tracing::instrument(skip_all)]
async fn music(State(state): State<Arc<AppState>>, Path(mbid): Path<String>) -> Response {
    artwork(&state, &mbid, "music", &format!("music/{mbid}")).await
}

/// `GET /v3/music/albums/{mbid}` → album artwork (`albumcover`, `cdart`) keyed by
/// the artist MBID.
#[tracing::instrument(skip_all)]
async fn music_albums(State(state): State<Arc<AppState>>, Path(mbid): Path<String>) -> Response {
    artwork(&state, &mbid, "music_albums", &format!("music/albums/{mbid}")).await
}

/// `GET /v3/movies/{id}` → movie artwork keyed by TMDB or IMDb id.
#[tracing::instrument(skip_all)]
async fn movies(State(state): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    artwork(&state, &id, "movies", &format!("movies/{id}")).await
}

/// `GET /v3/tv/{id}` → TV artwork keyed by TheTVDB id.
#[tracing::instrument(skip_all)]
async fn tv(State(state): State<Arc<AppState>>, Path(id): Path<String>) -> Response {
    artwork(&state, &id, "tv", &format!("tv/{id}")).await
}

#[cfg(test)]
mod tests {
    use axum::body::{Body, to_bytes};
    use axum::http::Request;
    use clap::Parser;
    use tower::ServiceExt;

    use super::*;
    use crate::config::Cli;
    use crate::db::{Pools, connect_lazy};
    use crate::facades::coverart::CoverArtState;
    use crate::sources::Registry;
    use crate::sources::tvdb::TokenStore;

    fn test_state() -> Arc<AppState> {
        let cli = Cli::try_parse_from(["shirabe", "--database-url", "postgres://x/x"]).unwrap();
        let mut config = cli.config;
        config.fanart_api_key = None;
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

    async fn body_json(resp: Response) -> Value {
        let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    /// A client-sent `api-key` header or `?api_key=` query param is accepted and
    /// ignored: same clean response as a bare request, never a 4xx. With no
    /// server-side key configured every variant degrades to the same 503.
    #[tokio::test]
    async fn client_credentials_accepted_and_ignored() {
        let state = test_state();
        let requests = [
            Request::builder().uri("/v3/music/abc").body(Body::empty()).unwrap(),
            Request::builder()
                .uri("/v3/music/abc?api_key=client-supplied-key")
                .body(Body::empty())
                .unwrap(),
            Request::builder()
                .uri("/v3/music/abc")
                .header("api-key", "client-supplied-key")
                .body(Body::empty())
                .unwrap(),
        ];
        for req in requests {
            let app = router().with_state(state.clone());
            let resp = app.oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
            let body = body_json(resp).await;
            assert_eq!(body["status"], "error");
        }
    }

    /// An upstream 404 passes through as 404 with the upstream body, so consumers
    /// can negative-cache the miss instead of retrying a transient-looking 502.
    #[tokio::test]
    async fn upstream_404_passes_through_as_404() {
        let upstream_body = json!({ "status": "error", "error message": "id not found" });
        let resp = answer(Err(Failure::NotFound(upstream_body.clone())));
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        assert_eq!(body_json(resp).await, upstream_body);
    }

    /// Non-404 upstream failures stay 502 with the fanart-shaped error body.
    #[tokio::test]
    async fn other_upstream_failures_are_502() {
        let resp = answer(Err(Failure::Upstream));
        assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
        let body = body_json(resp).await;
        assert_eq!(body["status"], "error");
        assert_eq!(body["error message"], "fanart.tv upstream error");
    }
}
