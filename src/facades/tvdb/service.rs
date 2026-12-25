//! TheTVDB rules: cache first, then one upstream call with the server-side bearer.

use serde_json::{Value, json};

use super::resource;
use crate::facades::upstream::{
    Failure, MISS_TTL_SECS, RUNNING_TTL_SECS, UpstreamError, has_new_episodes, read_json,
};
use crate::telemetry::client::TracedSend;
use crate::{AppState, images, search};

/// TheTVDB JSON keys whose values are ABSOLUTE image URLs (e.g. on
/// `artworks.thetvdb.com`). When a caache base is configured, each is rewritten to
/// route through the caache `/_ia/<host>/<path>` proxy. Applied recursively to
/// search + detail payloads (top-level images, nested artworks arrays, …).
const TVDB_IMAGE_URL_KEYS: &[&str] =
    &["image", "image_url", "thumbnail", "thumbnail_url", "poster", "banner", "fanart", "artwork"];

/// Recursively rewrite TheTVDB absolute image-URL fields in `value` to route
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
                if TVDB_IMAGE_URL_KEYS.contains(&k.as_str())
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

/// Fetch a fresh cached payload for `(id, kind)`, honouring the configured TTL.
/// Returns `None` on miss / stale / no pool.
#[tracing::instrument(skip_all, fields(tvdb.kind = kind, tvdb.id = id, cache.hit = tracing::field::Empty))]
async fn cache_get(state: &AppState, id: i64, kind: &str) -> Option<Value> {
    let hit = cache_read(state, id, kind, state.config.tvdb_cache_ttl_days * 86_400).await;
    tracing::Span::current().record("cache.hit", hit.is_some());
    hit
}

/// A remembered search. One that found nothing is asked again as soon as a 404: titles get added.
async fn search_get(state: &AppState, id: i64, kind: &str) -> Option<Value> {
    let found = cache_get(state, id, kind).await?;
    if found["data"].as_array().is_some_and(|list| !list.is_empty()) {
        return Some(found);
    }
    cache_read(state, id, kind, miss_ttl(state)).await
}

/// A remembered record, unless it is of a running series and older than half a day.
async fn record_get(state: &AppState, id: i64, kind: &str) -> Option<Value> {
    let found = cache_get(state, id, kind).await?;
    let running = match kind {
        "series" | "series_extended" => found["data"]["status"]["name"] != "Ended",
        "series_episodes" => has_new_episodes(&found["data"]["episodes"], "aired"),
        _ => false,
    };
    if !running {
        return Some(found);
    }
    let ttl = RUNNING_TTL_SECS.min(state.config.tvdb_cache_ttl_days * 86_400);
    cache_read(state, id, kind, ttl).await
}

fn miss_ttl(state: &AppState) -> i64 {
    MISS_TTL_SECS.min(state.config.tvdb_cache_ttl_days * 86_400)
}

/// A remembered 404 for `(id, kind)`, stored under its own kind.
async fn miss_get(state: &AppState, id: i64, kind: &str) -> Option<UpstreamError> {
    let body = cache_read(state, id, &miss_kind(kind), miss_ttl(state)).await?;
    Some(UpstreamError::NotFound(Some(body).filter(Value::is_object)))
}

/// Passes the error of an upstream call on. A 404 is remembered.
async fn failed(state: &AppState, id: i64, kind: &str, err: UpstreamError) -> Failure {
    if let UpstreamError::NotFound(body) = &err {
        cache_put(state, id, &miss_kind(kind), body.as_ref().unwrap_or(&Value::Null)).await;
    }
    err.into()
}

fn miss_kind(kind: &str) -> String {
    format!("{kind}_404")
}

async fn cache_read(state: &AppState, id: i64, kind: &str, ttl_secs: i64) -> Option<Value> {
    let pool = state.pools.tvdb.as_ref()?;
    if ttl_secs <= 0 {
        return None;
    }
    resource::read(pool, id, kind, ttl_secs).await.ok()?
}

/// Best-effort: a cache write failure is logged but does not fail the request.
#[tracing::instrument(skip_all, fields(tvdb.kind = kind, tvdb.id = id))]
async fn cache_put(state: &AppState, id: i64, kind: &str, payload: &Value) {
    let Some(pool) = state.pools.tvdb.as_ref() else {
        return;
    };
    if let Err(e) = resource::write(pool, id, kind, payload).await {
        tracing::warn!(error = %e, kind, id, "tvdb cache write failed");
    }
}

fn with_images(state: &AppState, mut payload: Value) -> Value {
    rewrite_image_urls(state.config.caache_base_url.as_deref(), &mut payload);
    payload
}

/// Hash a search/string key to a stable non-negative cache id (search rows and
/// movie/series ids that aren't plain integers share the (id, kind) cache space).
fn stable_cache_id(key: &str) -> i64 {
    // FNV-1a 64-bit, folded into the signed range. Deterministic across runs.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in key.as_bytes() {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    i64::try_from(hash >> 1).unwrap_or(0)
}

/// Perform an upstream TheTVDB v4 GET with the in-memory server bearer, returning
/// the parsed JSON body. `path` is the endpoint path under the configured API base
/// (no leading slash); `extra` are query pairs. Refreshes the token once on a 401
/// and retries.
#[tracing::instrument(skip_all, fields(tvdb.path = path), err(level = "info"))]
async fn upstream_get(
    state: &AppState,
    path: &str,
    extra: &[(&str, String)],
) -> Result<Value, UpstreamError> {
    let client = crate::http::client_builder()
        .user_agent(concat!("shirabe/", env!("CARGO_PKG_VERSION")))
        .connect_timeout(std::time::Duration::from_secs(10))
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .map_err(|e| format!("http client: {e}"))?;
    let url = format!("{}/{path}", state.config.tvdb_api_base.trim_end_matches('/'));

    let mut bearer = state.tvdb_tokens.bearer(&state.config).await?;
    for attempt in 0..2 {
        let resp = client
            .get(&url)
            .bearer_auth(&bearer)
            .query(extra)
            .send_traced()
            .await
            .map_err(|e| format!("upstream request: {}", e.without_url()))?;
        if resp.status() == reqwest::StatusCode::UNAUTHORIZED && attempt == 0 {
            // Token lapsed early; force a fresh login and retry once.
            bearer = state.tvdb_tokens.force_refresh(&state.config).await?;
            continue;
        }
        return read_json(resp).await;
    }
    Err(UpstreamError::Other("upstream auth retry exhausted".to_string()))
}

/// Merge a live TheTVDB `{data:[…]}` payload into `data`, deduping by `tvdb_id`.
/// Existing (local-cache-sourced) entries take precedence.
fn merge_live_data(data: &mut Vec<Value>, live: &Value) {
    use std::collections::HashSet;
    let key = |v: &Value| -> Option<String> {
        v.get("tvdb_id").and_then(|k| {
            k.as_str().map(ToString::to_string).or_else(|| k.as_i64().map(|n| n.to_string()))
        })
    };
    let seen: HashSet<String> = data.iter().filter_map(&key).collect();
    if let Some(arr) = live.get("data").and_then(Value::as_array) {
        for item in arr {
            match key(item) {
                Some(k) if seen.contains(&k) => {}
                _ => data.push(item.clone()),
            }
        }
    }
}

/// Always the live v4 API on a cache miss: the local index has no `tvdb_id`.
/// `name`/`aliases`/`translations` are preserved verbatim so Kusaritoi can score
/// against the native + non-latin variants.
#[tracing::instrument(skip_all, fields(search.query = tracing::field::Empty, search.type = tracing::field::Empty))]
pub async fn search(state: &AppState, raw: &str, search_type: &str) -> Result<Value, Failure> {
    let Some(query) = search::normalize_query(raw) else {
        return Ok(json!({ "status": "success", "data": [] }));
    };
    let span = tracing::Span::current();
    span.record("search.query", query.as_str());
    span.record("search.type", search_type);
    let cache_kind = format!("search_{search_type}");
    let cache_id = stable_cache_id(&query);

    if let Some(cached) = search_get(state, cache_id, &cache_kind).await {
        return Ok(with_images(state, cached));
    }
    if state.config.tvdb_api_key.is_none() {
        return Err(Failure::NotConfigured);
    }

    let extra = [("type", search_type.to_string()), ("query", query)];
    match upstream_get(state, "search", &extra).await {
        Ok(live) => {
            let mut data: Vec<Value> = Vec::new();
            merge_live_data(&mut data, &live);
            let payload = json!({ "status": "success", "data": data });
            cache_put(state, cache_id, &cache_kind, &payload).await;
            Ok(with_images(state, payload))
        }
        Err(e) => {
            tracing::warn!(error = %e, "tvdb search upstream failed");
            Err(e.into())
        }
    }
}

/// One record, cache first. An upstream 404 is remembered.
async fn cached_record(
    state: &AppState,
    cache_id: i64,
    cache_kind: &str,
    path: &str,
    extra: &[(&str, String)],
) -> Result<Value, Failure> {
    if let Some(cached) = record_get(state, cache_id, cache_kind).await {
        return Ok(with_images(state, cached));
    }
    if let Some(miss) = miss_get(state, cache_id, cache_kind).await {
        return Err(miss.into());
    }
    if state.config.tvdb_api_key.is_none() {
        return Err(Failure::NotConfigured);
    }
    match upstream_get(state, path, extra).await {
        Ok(payload) => {
            cache_put(state, cache_id, cache_kind, &payload).await;
            Ok(with_images(state, payload))
        }
        Err(e) => {
            tracing::warn!(error = %e, path, "tvdb {cache_kind} upstream failed");
            if !matches!(e, UpstreamError::NotFound(_))
                && let Some(older) = cache_get(state, cache_id, cache_kind).await
            {
                return Ok(with_images(state, older));
            }
            Err(failed(state, cache_id, cache_kind, e).await)
        }
    }
}

/// `extended` rides the `…/extended` upstream path and carries `remoteIds`.
#[tracing::instrument(skip_all, fields(tvdb.id = id, tvdb.extended = extended))]
pub async fn series_detail(state: &AppState, id: i64, extended: bool) -> Result<Value, Failure> {
    let (cache_kind, path) = if extended {
        ("series_extended", format!("series/{id}/extended"))
    } else {
        ("series", format!("series/{id}"))
    };
    cached_record(state, id, cache_kind, &path, &[]).await
}

/// The record behind the name in a TheTVDB link. `kind` is `series` or `movies`; the caller has
/// checked the slug.
#[tracing::instrument(skip(state))]
pub async fn by_slug(state: &AppState, kind: &str, slug: &str) -> Result<Value, Failure> {
    let id = stable_cache_id(slug);
    cached_record(state, id, &format!("{kind}_slug"), &format!("{kind}/slug/{slug}"), &[]).await
}

pub struct EpisodePage<'a> {
    pub series_id: i64,
    pub season_type: &'a str,
    pub lang: Option<&'a str>,
    pub season: Option<String>,
    pub page: String,
}

/// One page of episodes. Must stay a passthrough: `links.next` (null/absent on the last
/// page) is the consumer's only pagination stop signal.
#[tracing::instrument(skip_all, fields(tvdb.id = query.series_id, tvdb.season_type = query.season_type, tvdb.lang = query.lang.unwrap_or_default()))]
pub async fn episodes(state: &AppState, query: EpisodePage<'_>) -> Result<Value, Failure> {
    let EpisodePage { series_id, season_type, lang, season, page } = query;
    let mut cache_key =
        format!("{series_id}:{season_type}:{}:{page}", season.as_deref().unwrap_or_default());
    let mut path = format!("series/{series_id}/episodes/{season_type}");
    if let Some(lang) = lang {
        cache_key.push(':');
        cache_key.push_str(lang);
        path.push('/');
        path.push_str(lang);
    }
    let mut extra: Vec<(&str, String)> = vec![("page", page)];
    if let Some(season) = season {
        extra.push(("season", season));
    }
    cached_record(state, stable_cache_id(&cache_key), "series_episodes", &path, &extra).await
}

/// The extended movie record carries `remoteIds`, which consumers read.
#[tracing::instrument(skip_all, fields(tvdb.id = id))]
pub async fn movie(state: &AppState, id: i64) -> Result<Value, Failure> {
    cached_record(state, id, "movie", &format!("movies/{id}/extended"), &[]).await
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The episodes response is a passthrough: a non-null `links.next` survives, and
    /// on the last page `links.next` stays null — the consumer's only stop signal.
    #[test]
    fn episodes_response_preserves_links() {
        let mid_page = json!({
            "status": "success",
            "data": { "episodes": [ { "id": 1, "image":
                "https://artworks.thetvdb.com/banners/episodes/e.jpg" } ] },
            "links": {
                "prev": null,
                "self": "https://api4.thetvdb.com/v4/series/81797/episodes/default?page=0",
                "next": "https://api4.thetvdb.com/v4/series/81797/episodes/default?page=1",
                "total_items": 120, "page_size": 100
            }
        });
        let mut json = mid_page;
        rewrite_image_urls(Some("https://img.example"), &mut json);
        assert_eq!(
            json["links"]["next"],
            "https://api4.thetvdb.com/v4/series/81797/episodes/default?page=1"
        );
        assert_eq!(json["links"]["total_items"], 120);
        assert_eq!(
            json["data"]["episodes"][0]["image"],
            "https://img.example/_ia/artworks.thetvdb.com/banners/episodes/e.jpg"
        );

        let last_page = json!({
            "status": "success",
            "data": { "episodes": [ { "id": 2 } ] },
            "links": { "prev": null, "next": null, "total_items": 1 }
        });
        let mut json = last_page;
        rewrite_image_urls(None, &mut json);
        assert!(json["links"].get("next").is_some_and(Value::is_null));
    }

    /// `artworks[]` entries keep `type` (int and numeric-string forms; 1=banner,
    /// 3=background) and `score` intact while their image URLs are rewritten.
    #[test]
    fn artworks_type_and_score_survive_rewrite() {
        let mut payload = json!({ "data": { "artworks": [
            { "id": 10, "type": 1, "score": 100_005,
              "image": "https://artworks.thetvdb.com/banners/graphical/b.jpg" },
            { "id": 11, "type": "3", "score": 99_998,
              "image": "https://artworks.thetvdb.com/banners/fanart/original/f.jpg",
              "thumbnail": "https://artworks.thetvdb.com/banners/fanart/original/f_t.jpg" }
        ] } });
        rewrite_image_urls(Some("https://img.example"), &mut payload);
        let arts = payload["data"]["artworks"].as_array().unwrap();
        assert_eq!(arts[0]["type"], 1);
        assert_eq!(arts[0]["score"], 100_005);
        assert_eq!(
            arts[0]["image"],
            "https://img.example/_ia/artworks.thetvdb.com/banners/graphical/b.jpg"
        );
        assert_eq!(arts[1]["type"], "3");
        assert_eq!(arts[1]["score"], 99_998);
        assert_eq!(
            arts[1]["thumbnail"],
            "https://img.example/_ia/artworks.thetvdb.com/banners/fanart/original/f_t.jpg"
        );
    }

    /// Stable cache id is deterministic, query-sensitive, and non-negative.
    #[test]
    fn stable_cache_id_is_stable() {
        assert_eq!(stable_cache_id("breaking bad"), stable_cache_id("breaking bad"));
        assert_ne!(stable_cache_id("breaking bad"), stable_cache_id("better call saul"));
        assert!(stable_cache_id("breaking bad") >= 0);
    }

    /// A v4 search payload carrying a non-latin `name`, `aliases`, and
    /// `translations` round-trips through serde untouched — Kusaritoi scores against
    /// these, so they must survive verbatim in the cached payload.
    #[test]
    fn search_payload_preserves_aliases_and_translations() {
        let raw = r#"{ "data": [ {
            "tvdb_id": "series-81797",
            "name": "ワンピース",
            "year": "1999",
            "aliases": ["One Piece", "ワンピース"],
            "translations": { "jpn": "ワンピース", "eng": "One Piece" }
        } ] }"#;
        let parsed: Value = serde_json::from_str(raw).expect("parses");
        let first = &parsed["data"][0];
        assert_eq!(first["name"], "ワンピース");
        assert_eq!(first["aliases"][1], "ワンピース");
        assert_eq!(first["translations"]["jpn"], "ワンピース");
        // Re-serialising preserves the non-latin glyphs (no ascii-escaping loss).
        let round = serde_json::to_string(&parsed).expect("serialises");
        assert!(round.contains("ワンピース"));
    }

    /// A v4 series-extended record exposes its `remoteIds`; the IMDb id is picked up
    /// for self-linking and a bare integer id is used.
    #[test]
    fn series_extended_remote_ids_extractable() {
        let raw = r#"{ "data": {
            "id": 81797,
            "name": "One Piece",
            "remoteIds": [
                { "id": "tt0388629", "type": 2, "sourceName": "IMDB" },
                { "id": "37854", "type": 12, "sourceName": "TheMovieDB.com" }
            ]
        } }"#;
        let parsed: Value = serde_json::from_str(raw).expect("parses");
        let remote = parsed["data"]["remoteIds"].as_array().expect("array");
        let imdb = remote
            .iter()
            .find(|e| e["sourceName"].as_str() == Some("IMDB"))
            .and_then(|e| e["id"].as_str());
        assert_eq!(imdb, Some("tt0388629"));
    }

    /// Live search data merges into the result set deduping by `tvdb_id`; an entry
    /// already present locally is not duplicated, preserving its native shape.
    #[test]
    fn merge_live_data_dedupes_by_tvdb_id() {
        let mut data = vec![json!({ "tvdb_id": "series-81797", "name": "One Piece" })];
        let live = json!({ "data": [
            { "tvdb_id": "series-81797", "name": "One Piece (live)" }, // dup → dropped
            { "tvdb_id": "series-1396", "name": "Breaking Bad" },       // new → kept
            { "tvdb_id": 4242, "name": "Numeric Id Series" }            // numeric id form
        ] });
        merge_live_data(&mut data, &live);
        let ids: Vec<String> = data
            .iter()
            .filter_map(|d| {
                d["tvdb_id"]
                    .as_str()
                    .map(ToString::to_string)
                    .or_else(|| d["tvdb_id"].as_i64().map(|n| n.to_string()))
            })
            .collect();
        assert_eq!(ids, vec!["series-81797", "series-1396", "4242"]);
        // The locally-present entry kept its own name (live dup did not overwrite).
        assert_eq!(data[0]["name"], "One Piece");
    }

    /// Absolute TheTVDB artwork URLs (top-level and in nested artworks arrays) are
    /// rewritten through caache; a None base is a no-op.
    #[test]
    fn rewrites_nested_artwork_urls() {
        let base = "https://caache.dorsk.dev";
        let mut payload = json!({
            "data": {
                "image": "https://artworks.thetvdb.com/banners/posters/x.jpg",
                "artworks": [
                    { "image": "https://artworks.thetvdb.com/banners/a.jpg",
                      "thumbnail": "https://artworks.thetvdb.com/banners/a_t.jpg" }
                ]
            }
        });
        rewrite_image_urls(Some(base), &mut payload);
        assert_eq!(
            payload["data"]["image"],
            "https://caache.dorsk.dev/_ia/artworks.thetvdb.com/banners/posters/x.jpg"
        );
        assert_eq!(
            payload["data"]["artworks"][0]["thumbnail"],
            "https://caache.dorsk.dev/_ia/artworks.thetvdb.com/banners/a_t.jpg"
        );

        // None base disables rewriting.
        let mut original = json!({ "image": "https://artworks.thetvdb.com/banners/a.jpg" });
        rewrite_image_urls(None, &mut original);
        assert_eq!(original["image"], "https://artworks.thetvdb.com/banners/a.jpg");
    }
}
