//! Native-shape provider facades.
//!
//! Shirabe exposes each upstream provider's *native* API surface under a
//! version-native prefix on one host, so Kusaritoi consumes Shirabe by pointing
//! that provider's `base_url` at Shirabe with no client code change:
//!
//! - `/ws/2/*` — MusicBrainz ws/2 subset (implemented; see [`crate::handlers`]).
//! - `/v4/*`   — TheTVDB v4 facade (implemented; see [`tvdb`]).
//! - `/3/*`    — TMDB v3 facade (implemented; see [`tmdb`]).
//! - `/v3/*`   — fanart.tv v3 facade (implemented; see [`fanart`]).
//! - `/lrclib/api/*` — LRCLIB lyrics (see [`lrclib`]); only under this prefix, because
//!   `/api` names no provider.
//! - `/release`, `/release-group`, `/_ia/*` — Cover Art Archive proxy (see
//!   [`coverart`]), the native fold-in of the standalone `caache` image cache.
//!
//! Each native prefix is also served under a self-describing provider alias (the
//! same router, nested) so operators need not know the upstream's version number.
//! Both forms hit the same handlers; embedded paths stay canonical (native):
//!
//! | native                        | alias                        |
//! | ----------------------------- | ---------------------------- |
//! | `/ws/2/*`                     | `/musicbrainz/ws/2/*`        |
//! | `/3/*`                        | `/tmdb/3/*`                  |
//! | `/v4/*`                       | `/tvdb/v4/*`                 |
//! | `/v3/*`                       | `/fanart/v3/*`               |
//! | `/release`, `/release-group`, `/_ia/*` | `/coverart/…`       |
//!
//! Both the TVDB `/v4` (SHIB-7) and TMDB `/3` (SHIB-6) facades are cache-first over
//! their respective `shirabe.*_cache` tables, with lazy upstream hydration using a
//! server-side key (TVDB additionally mints its own bearer token from the project
//! key + optional PIN). The full contract is documented in
//! `docs/shirabe-api-contract.md`.
//!
//! A provider is split by layer: `mod.rs` is the router (HTTP in and out, the provider's error
//! shape), `service.rs` the rules (cache first, merging, what to ask upstream), `resource.rs`
//! the SQL. Only the router sees axum types. [`coverart`] has no SQL and is one file.

pub mod coverart;
pub mod fanart;
pub mod lrclib;
pub mod tmdb;
pub mod tvdb;
mod upstream;

use axum::http::{HeaderValue, StatusCode, header};
use axum::response::Response;

/// Answers 429 in the provider's own error shape, with the upstream's `Retry-After`.
fn rate_limited(mut response: Response, retry_after: Option<&str>) -> Response {
    *response.status_mut() = StatusCode::TOO_MANY_REQUESTS;
    if let Some(value) = retry_after.and_then(|value| HeaderValue::from_str(value).ok()) {
        response.headers_mut().insert(header::RETRY_AFTER, value);
    }
    response
}
