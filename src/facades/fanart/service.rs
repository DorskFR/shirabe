//! fanart.tv rules: cache first, then one upstream call with the server-side key.

use serde_json::{Value, json};

use super::resource;
use crate::telemetry::client::TracedSend;
use crate::{AppState, images};

/// fanart.tv JSON keys whose values are ABSOLUTE image URLs (on `assets.fanart.tv`).
/// Every artwork entry exposes its bytes under a `url` field, with an optional
/// smaller `preview`. When a caache base is configured each is rewritten to route
/// through the caache `/_ia/<host>/<path>` proxy. Applied recursively to the whole
/// payload (nested artwork arrays: `artistthumb`, `musiclogo`, `albums.*`, …).
const FANART_IMAGE_URL_KEYS: &[&str] = &["url", "preview"];

/// Recursively rewrite fanart.tv absolute image-URL fields in `value` to route
/// through the caache proxy. A None/empty base disables rewriting (no-op). Only
/// absolute http(s) values are rewritten. Stateless: only URL strings change.
fn rewrite_image_urls(base: Option<&str>, value: &mut Value) {
    let Some(base) = base.filter(|b| !b.is_empty()) else {
        return;
    };
    rewrite_image_urls_inner(base, value);
}

fn rewrite_image_urls_inner(base: &str, value: &mut Value) {
    match value {
        Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                if FANART_IMAGE_URL_KEYS.contains(&k.as_str())
                    && let Some(url) = v.as_str()
                {
                    *v = Value::String(images::rewrite_through_caache(base, url));
                    continue;
                }
                rewrite_image_urls_inner(base, v);
            }
        }
        Value::Array(arr) => {
            for v in arr.iter_mut() {
                rewrite_image_urls_inner(base, v);
            }
        }
        _ => {}
    }
}

/// Fetch a fresh cached payload for `(key, kind)`, honouring the configured TTL.
/// Returns `None` on miss / stale / no pool.
#[tracing::instrument(skip_all, fields(fanart.kind = kind, fanart.key = key, cache.hit = tracing::field::Empty))]
async fn cache_get(state: &AppState, key: &str, kind: &str) -> Option<Value> {
    let hit = cache_lookup(state, key, kind).await;
    tracing::Span::current().record("cache.hit", hit.is_some());
    hit
}

async fn cache_lookup(state: &AppState, key: &str, kind: &str) -> Option<Value> {
    let pool = state.pools.fanart.as_ref()?;
    let ttl_days = state.config.fanart_cache_ttl_days;
    if ttl_days <= 0 {
        return None;
    }
    resource::read(pool, key, kind, ttl_days).await.ok()?
}

/// Best-effort: a cache write failure is logged but does not fail the request.
#[tracing::instrument(skip_all, fields(fanart.kind = kind, fanart.key = key))]
async fn cache_put(state: &AppState, key: &str, kind: &str, payload: &Value) {
    let Some(pool) = state.pools.fanart.as_ref() else {
        return;
    };
    if let Err(e) = resource::write(pool, key, kind, payload).await {
        tracing::warn!(error = %e, kind, key, "fanart cache write failed");
    }
}

/// Why there is no artwork to serve.
#[derive(Debug)]
pub enum Failure {
    /// Nothing cached, and no server-side key to ask upstream with.
    NotConfigured,
    /// The upstream's own answer for an unknown id.
    NotFound(Value),
    Upstream,
}

enum UpstreamError {
    NotFound(Value),
    Other(String),
}

/// The upstream query string, built ONLY from server-side config — client-supplied
/// credentials never reach it.
fn upstream_query(api_key: &str, client_key: Option<&str>) -> Vec<(&'static str, String)> {
    let mut query = vec![("api_key", api_key.to_string())];
    if let Some(client_key) = client_key {
        query.push(("client_key", client_key.to_string()));
    }
    query
}

/// Perform an upstream fanart.tv v3 GET, returning the parsed JSON body. `path` is
/// the endpoint path under the configured API base (no leading slash). The held project
/// `api_key` (and optional personal `client_key`) are appended as query params.
#[tracing::instrument(skip_all, fields(fanart.path = path, otel.status_code = tracing::field::Empty, otel.status_description = tracing::field::Empty))]
async fn upstream_get(state: &AppState, path: &str) -> Result<Value, UpstreamError> {
    let result = fetch_upstream(state, path).await;
    if let Err(UpstreamError::Other(e)) = &result {
        crate::telemetry::record_error(&tracing::Span::current(), e);
    }
    result
}

async fn fetch_upstream(state: &AppState, path: &str) -> Result<Value, UpstreamError> {
    let Some(api_key) = state.config.fanart_api_key.as_deref() else {
        return Err(UpstreamError::Other("fanart.tv api key not configured".to_string()));
    };
    let client = crate::http::client_builder()
        .user_agent(concat!("shirabe/", env!("CARGO_PKG_VERSION")))
        .connect_timeout(std::time::Duration::from_secs(10))
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .map_err(|e| UpstreamError::Other(format!("http client: {e}")))?;
    let query = upstream_query(api_key, state.config.fanart_personal_api_key.as_deref());
    let url = format!("{}/{path}", state.config.fanart_api_base.trim_end_matches('/'));
    let resp = client
        .get(&url)
        .query(&query)
        .send_traced()
        .await
        .map_err(|e| UpstreamError::Other(format!("upstream request: {}", e.without_url())))?;
    let status = resp.status();
    if status == reqwest::StatusCode::NOT_FOUND {
        let body = resp
            .bytes()
            .await
            .ok()
            .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
            .unwrap_or_else(|| json!({ "status": "error", "error message": "not found" }));
        return Err(UpstreamError::NotFound(body));
    }
    if !status.is_success() {
        return Err(UpstreamError::Other(format!("upstream status: {status}")));
    }
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| UpstreamError::Other(format!("upstream body: {}", e.without_url())))?;
    serde_json::from_slice::<Value>(&bytes)
        .map_err(|e| UpstreamError::Other(format!("upstream json: {e}")))
}

/// Serve a fresh cached row for `(key, kind)`, else fetch the upstream `path` once and
/// cache it, always rewriting asset URLs through caache.
#[tracing::instrument(skip_all, fields(fanart.kind = kind, fanart.key = key))]
pub async fn cached_fetch(
    state: &AppState,
    key: &str,
    kind: &str,
    path: &str,
) -> Result<Value, Failure> {
    let mut payload = match cache_get(state, key, kind).await {
        Some(cached) => cached,
        None if state.config.fanart_api_key.is_none() => return Err(Failure::NotConfigured),
        None => match upstream_get(state, path).await {
            Ok(payload) => {
                cache_put(state, key, kind, &payload).await;
                payload
            }
            Err(UpstreamError::NotFound(body)) => return Err(Failure::NotFound(body)),
            Err(UpstreamError::Other(e)) => {
                tracing::warn!(error = %e, kind, key, "fanart upstream failed");
                return Err(Failure::Upstream);
            }
        },
    };
    rewrite_image_urls(state.config.caache_base_url.as_deref(), &mut payload);
    Ok(payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Absolute fanart.tv asset URLs nested in artwork arrays (and their `preview`
    /// thumbnails) are rewritten through caache; a None base is a no-op.
    #[test]
    fn rewrites_nested_asset_urls() {
        let base = "https://caache.dorsk.dev";
        let mut payload = json!({
            "name": "Radiohead",
            "mbid_id": "a74b1b7f-71a5-4011-9441-d0b5e4122711",
            "artistthumb": [
                {
                    "id": "10714",
                    "url": "https://assets.fanart.tv/fanart/music/a74b/artistthumb/x.jpg",
                    "likes": "3"
                }
            ],
            "musiclogo": [
                {
                    "id": "1234",
                    "url": "https://assets.fanart.tv/fanart/music/a74b/musiclogo/y.png",
                    "preview": "http://assets.fanart.tv/preview/fanart/music/a74b/musiclogo/y.png"
                }
            ]
        });
        rewrite_image_urls(Some(base), &mut payload);
        assert_eq!(
            payload["artistthumb"][0]["url"],
            "https://caache.dorsk.dev/_ia/assets.fanart.tv/fanart/music/a74b/artistthumb/x.jpg"
        );
        assert_eq!(
            payload["musiclogo"][0]["url"],
            "https://caache.dorsk.dev/_ia/assets.fanart.tv/fanart/music/a74b/musiclogo/y.png"
        );
        assert_eq!(
            payload["musiclogo"][0]["preview"],
            "https://caache.dorsk.dev/_ia/assets.fanart.tv/preview/fanart/music/a74b/musiclogo/y.png"
        );
        // Non-URL fields untouched.
        assert_eq!(payload["name"], "Radiohead");
        assert_eq!(payload["mbid_id"], "a74b1b7f-71a5-4011-9441-d0b5e4122711");
        assert_eq!(payload["artistthumb"][0]["likes"], "3");

        // None base disables rewriting.
        let mut original =
            json!({ "artistthumb": [{ "url": "https://assets.fanart.tv/fanart/music/a/x.jpg" }] });
        rewrite_image_urls(None, &mut original);
        assert_eq!(
            original["artistthumb"][0]["url"],
            "https://assets.fanart.tv/fanart/music/a/x.jpg"
        );
    }

    /// The upstream query string comes only from server-side config.
    #[test]
    fn upstream_query_uses_only_server_side_keys() {
        assert_eq!(upstream_query("server-key", None), vec![("api_key", "server-key".to_string())]);
        assert_eq!(
            upstream_query("server-key", Some("personal")),
            vec![("api_key", "server-key".to_string()), ("client_key", "personal".to_string())]
        );
    }
}
