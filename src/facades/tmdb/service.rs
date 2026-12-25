//! TMDB rules: cache first, the local title index before the live search, one upstream call.

use std::collections::HashMap;

use serde_json::{Value, json};

use super::resource;
use crate::facades::upstream::{
    Failure, MISS_TTL_SECS, RUNNING_TTL_SECS, UpstreamError, has_new_episodes, read_json,
};
use crate::search::{self, ScoredHit, SessionKnobs};
use crate::telemetry::client::TracedSend;
use crate::{AppState, images};

/// TMDB JSON keys whose values are RELATIVE image paths (e.g. `/abc.jpg`). When a
/// caache base is configured, each is rewritten to the absolute upstream URL and
/// then routed through the caache proxy. Applied recursively to search + detail
/// payloads (results, seasons, episodes, profiles, …).
const TMDB_IMAGE_PATH_KEYS: &[&str] =
    &["poster_path", "backdrop_path", "profile_path", "still_path", "logo_path", "file_path"];

/// Recursively rewrite TMDB relative image-path fields in `value` to route through
/// the caache proxy. A None/empty base disables rewriting (no-op). `null` image
/// values are left untouched. Stateless: only URL strings change.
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
                if TMDB_IMAGE_PATH_KEYS.contains(&k.as_str())
                    && let Some(path) = v.as_str()
                {
                    let upstream = images::tmdb_poster_url(path);
                    *v = Value::String(images::rewrite_through_caache(base, &upstream));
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
#[tracing::instrument(skip_all, fields(tmdb.kind = kind, tmdb.id = id, cache.hit = tracing::field::Empty))]
async fn cache_get(state: &AppState, id: i64, kind: &str) -> Option<Value> {
    let hit = cache_read(state, id, kind, state.config.tmdb_cache_ttl_days * 86_400).await;
    tracing::Span::current().record("cache.hit", hit.is_some());
    hit
}

/// A remembered search. One that found nothing is asked again as soon as a 404: titles get added.
async fn found_get(state: &AppState, id: i64, kind: &str, lists: &[&str]) -> Option<Value> {
    let found = cache_get(state, id, kind).await?;
    let full = |list: &&str| found[*list].as_array().is_some_and(|list| !list.is_empty());
    if lists.iter().any(full) {
        return Some(found);
    }
    cache_read(state, id, kind, miss_ttl(state)).await
}

/// A remembered record, unless it is of a running series and older than half a day.
async fn record_get(state: &AppState, id: i64, kind: &str) -> Option<Value> {
    let found = cache_get(state, id, kind).await?;
    let over = |status: &str| matches!(status, "Ended" | "Canceled");
    let running = match kind {
        "tv" => !found["status"].as_str().is_some_and(over),
        "tv_season" => has_new_episodes(&found["episodes"], "air_date"),
        _ => false,
    };
    if !running {
        return Some(found);
    }
    let ttl = RUNNING_TTL_SECS.min(state.config.tmdb_cache_ttl_days * 86_400);
    cache_read(state, id, kind, ttl).await
}

/// What to say when upstream fails: the older record where there is one.
async fn older_or(
    state: &AppState,
    id: i64,
    kind: &str,
    err: UpstreamError,
) -> Result<Value, Failure> {
    if !matches!(err, UpstreamError::NotFound(_))
        && let Some(older) = cache_get(state, id, kind).await
    {
        return Ok(older);
    }
    Err(failed(state, id, kind, err).await)
}

fn miss_ttl(state: &AppState) -> i64 {
    MISS_TTL_SECS.min(state.config.tmdb_cache_ttl_days * 86_400)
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
    let pool = state.pools.tmdb.as_ref()?;
    if ttl_secs <= 0 {
        return None;
    }
    resource::read(pool, id, kind, ttl_secs).await.ok()?
}

/// Best-effort: a cache write failure is logged but does not fail the request.
#[tracing::instrument(skip_all, fields(tmdb.kind = kind, tmdb.id = id))]
async fn cache_put(state: &AppState, id: i64, kind: &str, payload: &Value) {
    let Some(pool) = state.pools.tmdb.as_ref() else {
        return;
    };
    if let Err(e) = resource::write(pool, id, kind, payload).await {
        tracing::warn!(error = %e, kind, id, "tmdb cache write failed");
    }
}

fn with_images(state: &AppState, mut payload: Value) -> Value {
    rewrite_image_urls(state.config.caache_base_url.as_deref(), &mut payload);
    payload
}

/// Batch [`cache_get`]: fresh cached payloads for many ids of one `kind`.
#[tracing::instrument(skip_all, fields(tmdb.kind = kind, batch.size = ids.len(), result.count = tracing::field::Empty))]
async fn cache_get_many(state: &AppState, ids: &[i64], kind: &str) -> HashMap<i64, Value> {
    let ttl_days = state.config.tmdb_cache_ttl_days;
    let Some(pool) = state.pools.tmdb.as_ref().filter(|_| ttl_days > 0 && !ids.is_empty()) else {
        return HashMap::new();
    };
    let found = resource::read_many(pool, ids, kind, ttl_days).await.unwrap_or_default();
    tracing::Span::current().record("result.count", found.len());
    found
}

/// Perform an upstream TMDB v3 GET, returning the parsed JSON body. `path` is the
/// endpoint path under the configured API base (no leading slash); `extra` are
/// extra query pairs appended after the held `api_key`.
#[tracing::instrument(skip_all, fields(tmdb.path = path), err(level = "info"))]
async fn upstream_get(
    base: &str,
    key: &str,
    path: &str,
    extra: &[(&str, String)],
) -> Result<Value, UpstreamError> {
    let client = crate::http::client_builder()
        .user_agent(concat!("shirabe/", env!("CARGO_PKG_VERSION")))
        .connect_timeout(std::time::Duration::from_secs(10))
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .map_err(|e| format!("http client: {e}"))?;
    let mut query: Vec<(&str, String)> = vec![("api_key", key.to_string())];
    query.extend(extra.iter().map(|(k, v)| (*k, v.clone())));
    let url = format!("{}/{path}", base.trim_end_matches('/'));
    let resp = client
        .get(&url)
        .query(&query)
        .send_traced()
        .await
        .map_err(|e| format!("upstream request: {}", e.without_url()))?;
    read_json(resp).await
}

/// Sort a TMDB `results` array in place by descending `popularity` (ranking ties).
fn rank_by_popularity(results: &mut Value) {
    if let Some(arr) = results.as_array_mut() {
        arr.sort_by(|a, b| {
            let pa = a.get("popularity").and_then(Value::as_f64).unwrap_or(0.0);
            let pb = b.get("popularity").and_then(Value::as_f64).unwrap_or(0.0);
            pb.partial_cmp(&pa).unwrap_or(std::cmp::Ordering::Equal)
        });
    }
}

/// Bump to invalidate stale cached search payloads when the result shape changes.
const SEARCH_SHAPE_VERSION: u64 = 4;

/// Hash a search query string to a stable cache id (search rows are keyed by id +
/// kind like detail rows; the query has no numeric id of its own).
fn search_cache_id(query: &str) -> i64 {
    // FNV-1a 64-bit, folded into the signed range. Deterministic across runs.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in SEARCH_SHAPE_VERSION.to_le_bytes().iter().chain(query.as_bytes()) {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    // Top bit cleared by `>> 1`, so the cast is always non-negative.
    i64::try_from(hash >> 1).unwrap_or(0)
}

/// Max local hits to consider per search.
const SEARCH_LIMIT: i64 = 20;

/// Render a local [`ScoredHit`] (sourced from `tmdb_id_index`, so its id
/// is a TMDB numeric id) into a TMDB v3 search result object. The index holds the
/// original-language title, so it fills `original_name` (tv) or `original_title`
/// (movie); the display title comes from a donor.
fn local_hit_to_result(hit: &ScoredHit, kind: &str) -> Option<Value> {
    let id = hit.tmdb_id()?; // unresolved IMDb-tconst hits have no TMDB id → skipped
    let mut obj = json!({
        "id": id,
        "popularity": hit.popularity.unwrap_or(0.0),
        "adult": hit.adult.unwrap_or(false),
    });
    let name_field = if kind == "movie" { "original_title" } else { "original_name" };
    obj[name_field] = json!(hit.name);
    Some(obj)
}

/// Wrap a `results` array in the standard TMDB search envelope
/// `{page, results, total_pages, total_results}` (single-page semantics).
fn envelope(results: Value) -> Value {
    let total = results.as_array().map_or(0, Vec::len);
    let mut payload = json!({ "page": 1, "total_pages": 1, "total_results": total });
    payload["results"] = results;
    payload
}

/// Recompute the envelope counters after the `results` array changed.
fn finalize_envelope(payload: &mut Value) {
    let total = payload.get("results").and_then(Value::as_array).map_or(0, Vec::len);
    payload["page"] = json!(1);
    payload["total_pages"] = json!(1);
    payload["total_results"] = json!(total);
}

/// Build an enveloped TMDB v3 search payload from local hits, ranked by popularity.
fn local_results_payload(hits: &[ScoredHit], kind: &str) -> Value {
    let mut results: Value =
        json!(hits.iter().filter_map(|h| local_hit_to_result(h, kind)).collect::<Vec<_>>());
    rank_by_popularity(&mut results);
    envelope(results)
}

/// Search-result fields the local index cannot supply (it holds only
/// id/name/popularity/adult); copied from a live duplicate during merge.
const LIVE_ENRICH_KEYS: &[&str] = &[
    "title",
    "name",
    "release_date",
    "first_air_date",
    "original_title",
    "original_name",
    "original_language",
    "overview",
    "vote_average",
    "vote_count",
    "genre_ids",
    "video",
    "backdrop_path",
    "poster_path",
];

/// Fill any [`LIVE_ENRICH_KEYS`] missing (absent or `null`) from `local` with the
/// value from the live `donor`. Local-authoritative fields (id, popularity, original title)
/// are left untouched.
fn enrich_from_live(local: &mut Value, donor: &Value) {
    let (Some(dst), Some(src)) = (local.as_object_mut(), donor.as_object()) else {
        return;
    };
    for key in LIVE_ENRICH_KEYS {
        let Some(v) = src.get(*key) else {
            continue;
        };
        if dst.get(*key).is_none_or(Value::is_null) {
            dst.insert((*key).to_string(), v.clone());
        }
    }
}

/// Search-result fields consumers score on; every served result must carry them.
fn required_search_fields(kind: &str) -> [&'static str; 4] {
    match kind {
        "movie" => ["title", "original_title", "release_date", "overview"],
        _ => ["name", "original_name", "first_air_date", "overview"],
    }
}

fn has_required_fields(result: &Value, kind: &str) -> bool {
    required_search_fields(kind).iter().all(|k| result.get(*k).is_some_and(|v| !v.is_null()))
}

fn any_result_missing_fields(payload: &Value, kind: &str) -> bool {
    payload
        .get("results")
        .and_then(Value::as_array)
        .is_some_and(|arr| arr.iter().any(|r| !has_required_fields(r, kind)))
}

/// Last-resort fill so the required fields are always present: the display and the
/// `original_*` title stand in for each other (TMDB's own value when untranslated), dates
/// and overview to `""` (the shape TMDB emits for unknowns).
fn ensure_result_fields(payload: &mut Value, kind: &str) {
    let (orig_key, name_key, date_key) = match kind {
        "movie" => ("original_title", "title", "release_date"),
        _ => ("original_name", "name", "first_air_date"),
    };
    let Some(arr) = payload.get_mut("results").and_then(Value::as_array_mut) else {
        return;
    };
    for r in arr {
        let Some(obj) = r.as_object_mut() else {
            continue;
        };
        for (key, other) in [(orig_key, name_key), (name_key, orig_key)] {
            if obj.get(key).is_none_or(Value::is_null) {
                let fallback =
                    obj.get(other).filter(|v| !v.is_null()).cloned().unwrap_or_else(|| json!(""));
                obj.insert(key.to_string(), fallback);
            }
        }
        for key in [date_key, "overview"] {
            if obj.get(key).is_none_or(Value::is_null) {
                obj.insert(key.to_string(), json!(""));
            }
        }
    }
}

/// Fill missing required fields on local search results from already-hydrated
/// detail payloads in `tmdb_cache`, avoiding a live call when the answer is local.
#[tracing::instrument(skip_all, fields(tmdb.kind = kind))]
async fn enrich_from_cached_details(state: &AppState, kind: &str, payload: &mut Value) {
    let Some(arr) = payload.get("results").and_then(Value::as_array) else {
        return;
    };
    let ids: Vec<i64> = arr
        .iter()
        .filter(|r| !has_required_fields(r, kind))
        .filter_map(|r| r.get("id").and_then(Value::as_i64))
        .collect();
    let details = cache_get_many(state, &ids, kind).await;
    if details.is_empty() {
        return;
    }
    if let Some(arr) = payload.get_mut("results").and_then(Value::as_array_mut) {
        for r in arr {
            if let Some(donor) = r.get("id").and_then(Value::as_i64).and_then(|id| details.get(&id))
            {
                enrich_from_live(r, donor);
            }
        }
    }
}

/// Merge a live TMDB `{results:[…]}` payload into an existing results array,
/// deduping by `id` (local hits take precedence for ranking truth — popularity,
/// adult — but are enriched with the live result's richer search fields), and
/// re-rank the combined set by popularity.
fn merge_live_results(results: &mut Vec<Value>, live: &Value) {
    let mut index: HashMap<i64, usize> = results
        .iter()
        .enumerate()
        .filter_map(|(i, r)| r.get("id").and_then(Value::as_i64).map(|id| (id, i)))
        .collect();
    if let Some(arr) = live.get("results").and_then(Value::as_array) {
        for item in arr {
            match item.get("id").and_then(Value::as_i64) {
                Some(id) if index.contains_key(&id) => {
                    enrich_from_live(&mut results[index[&id]], item);
                }
                Some(id) => {
                    index.insert(id, results.len());
                    results.push(item.clone());
                }
                None => results.push(item.clone()),
            }
        }
    }
    let mut wrapped = json!(std::mem::take(results));
    rank_by_popularity(&mut wrapped);
    *results = wrapped.as_array().cloned().unwrap_or_default();
}

/// Search for `tv` / `movie`.
///
/// Local-first: search the deployed index (`tmdb_id_index` + IMDb akas)
/// FIRST; on a thin or empty local result, fall through to the live API and MERGE
/// (dedupe by id). Cache holds the merged payload so the second identical call is
/// served without re-hitting upstream. A payload that needed the live API but did
/// not get it is served uncached, so the next call tries upstream again.
#[tracing::instrument(skip_all, fields(tmdb.kind = kind, search.query = tracing::field::Empty))]
pub async fn search(state: &AppState, kind: &str, raw: &str) -> Result<Value, Failure> {
    let Some(query) = search::normalize_query(raw) else {
        return Ok(local_results_payload(&[], kind));
    };
    tracing::Span::current().record("search.query", query.as_str());
    let cache_kind = format!("search_{kind}");
    let cache_id = search_cache_id(&query);

    if let Some(cached) = found_get(state, cache_id, &cache_kind, &["results"]).await {
        return Ok(with_images(state, cached));
    }

    // 1) Local index first (graceful: absent pools contribute nothing).
    let local_hits = search::local_tmdb_search(
        state.pools.imdb.as_ref(),
        state.pools.tmdb.as_ref(),
        &query,
        kind,
        SEARCH_LIMIT,
        SessionKnobs::from_config(&state.config),
    )
    .await;

    // Only hits with a TMDB id are renderable as native results; unresolved
    // IMDb-tconst hits must not count toward the thinness gate either — a strong
    // akas match without a known TMDB id is a reason TO consult the live API
    // (which can actually name the title), never to suppress it (SHIB-15).
    let renderable: Vec<ScoredHit> =
        local_hits.iter().filter(|h| h.tmdb_id().is_some()).cloned().collect();

    let mut payload = local_results_payload(&renderable, kind);
    enrich_from_cached_details(state, kind, &mut payload).await;

    // 2) Fall through to the live API and merge on a thin/miss local result, or
    //    when local results still lack fields consumers score on.
    let needs_live =
        search::is_thin_result(&renderable) || any_result_missing_fields(&payload, kind);
    let mut live_merged = false;
    if needs_live {
        if let Some(key) = state.config.tmdb_api_key.as_deref() {
            let path = format!("search/{kind}");
            match upstream_get(&state.config.tmdb_api_base, key, &path, &[("query", query)]).await {
                Ok(live) => {
                    if let Some(arr) = payload.get_mut("results").and_then(Value::as_array_mut) {
                        let mut results = std::mem::take(arr);
                        merge_live_results(&mut results, &live);
                        payload["results"] = json!(results);
                    }
                    live_merged = true;
                }
                // The local index knows neither dates nor display titles: alone it can pass
                // one unrelated film off as the only match.
                Err(e) => {
                    tracing::warn!(error = %e, kind, "tmdb search upstream failed");
                    return Err(e.into());
                }
            }
        }
        // No key: serve whatever the local index produced, possibly nothing.
        if payload.get("results").and_then(Value::as_array).is_none_or(Vec::is_empty)
            && state.config.tmdb_api_key.is_none()
            && state.pools.tmdb.as_ref().is_none()
        {
            return Err(Failure::NotConfigured);
        }
    }

    ensure_result_fields(&mut payload, kind);
    finalize_envelope(&mut payload);
    if live_merged || !needs_live {
        cache_put(state, cache_id, &cache_kind, &payload).await;
    }
    Ok(with_images(state, payload))
}

/// Append sections the facade itself always needs per detail `kind`, over and
/// above whatever the client asks for.
fn facade_appends(kind: &str) -> &'static [&'static str] {
    match kind {
        "movie" => &["external_ids", "release_dates"],
        _ => &["external_ids", "content_ratings"],
    }
}

/// Union of the facade's per-kind appends and the client's, deduped and sorted
/// so the upstream query string is deterministic.
fn union_appends(kind: &str, client: &[String]) -> String {
    let mut set: std::collections::BTreeSet<&str> = facade_appends(kind).iter().copied().collect();
    set.extend(client.iter().map(String::as_str));
    set.into_iter().collect::<Vec<_>>().join(",")
}

/// Each appended section lands as a top-level key named after its path, so a
/// cached payload satisfies the request iff every client-requested key exists,
/// or upstream is known to ignore that name for this title.
fn cached_satisfies(payload: &Value, client: &[String]) -> bool {
    client.iter().all(|k| payload.get(k).is_some() || absent_appends(payload).any(|a| a == k))
}

/// Requested sections that upstream left out, kept in the cached payload and never served.
const ABSENT_APPENDS: &str = "_shirabe_absent_appends";
/// The names come from the client.
const MAX_ABSENT_APPENDS: usize = 20;
const MAX_APPEND_NAME: usize = 40;

fn absent_appends(payload: &Value) -> impl Iterator<Item = &str> {
    payload
        .get(ABSENT_APPENDS)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
}

fn note_absent_appends(payload: &mut Value, before: Option<&Value>, client: &[String]) {
    let known = before.into_iter().flat_map(absent_appends);
    let absent: std::collections::BTreeSet<&str> = client
        .iter()
        .map(String::as_str)
        .chain(known)
        .filter(|name| name.len() <= MAX_APPEND_NAME && payload.get(name).is_none())
        .take(MAX_ABSENT_APPENDS)
        .collect();
    if absent.is_empty() {
        return;
    }
    let absent = json!(absent);
    if let Some(fields) = payload.as_object_mut() {
        fields.insert(ABSENT_APPENDS.to_string(), absent);
    }
}

/// Details for `tv` / `movie`. The upstream fetch always requests
/// the union of the client's `append_to_response` and the facade's per-kind set,
/// stored under the base `kind` cache key: richer payloads are supersets, so one
/// cache row serves every append combination once hydrated. A cached row lacking
/// a requested section forces a re-fetch instead of shadowing the richer request.
#[tracing::instrument(skip_all, fields(tmdb.kind = kind, tmdb.id = id))]
pub async fn detail(
    state: &AppState,
    kind: &str,
    id: i64,
    appends: &[String],
) -> Result<Value, Failure> {
    let serve = |mut payload: Value| {
        if let Some(fields) = payload.as_object_mut() {
            fields.remove(ABSENT_APPENDS);
        }
        with_images(state, payload)
    };

    let cached = record_get(state, id, kind).await;
    if let Some(payload) = &cached
        && cached_satisfies(payload, appends)
    {
        return Ok(serve(payload.clone()));
    }

    if cached.is_none()
        && let Some(miss) = miss_get(state, id, kind).await
    {
        return Err(miss.into());
    }

    let Some(key) = state.config.tmdb_api_key.as_deref() else {
        return cached.map(serve).ok_or(Failure::NotConfigured);
    };

    let path = format!("{kind}/{id}");
    match upstream_get(
        &state.config.tmdb_api_base,
        key,
        &path,
        &[("append_to_response", union_appends(kind, appends))],
    )
    .await
    {
        Ok(mut payload) => {
            note_absent_appends(&mut payload, cached.as_ref(), appends);
            cache_put(state, id, kind, &payload).await;
            Ok(serve(payload))
        }
        Err(e) => {
            tracing::warn!(error = %e, kind, id, "tmdb detail upstream failed");
            match cached {
                Some(payload) => Ok(serve(payload)),
                None => older_or(state, id, kind, e).await.map(serve),
            }
        }
    }
}

const FIND_LISTS: [&str; 5] =
    ["movie_results", "tv_results", "tv_season_results", "tv_episode_results", "person_results"];

/// The ids of other providers that lead to a TMDB title.
#[derive(Clone, Copy, Debug)]
pub enum ExternalId {
    Imdb(i64),
    Tvdb(i64),
}

impl ExternalId {
    /// `None` for a source or an id that TMDB would not know.
    pub fn parse(source: &str, id: &str) -> Option<Self> {
        let number = |digits: &str| {
            let valid =
                (1..=10).contains(&digits.len()) && digits.bytes().all(|b| b.is_ascii_digit());
            digits.parse().ok().filter(|_| valid)
        };
        match source {
            "imdb_id" => id.strip_prefix("tt").and_then(number).map(Self::Imdb),
            "tvdb_id" => number(id).map(Self::Tvdb),
            _ => None,
        }
    }
}

/// The titles behind another provider's id. An unknown id is an answer with empty lists, and is
/// remembered no longer than a 404.
#[tracing::instrument(skip(state))]
pub async fn find(state: &AppState, external: ExternalId) -> Result<Value, Failure> {
    let (number, id, source) = match external {
        // IMDb pads its numbers to seven digits.
        ExternalId::Imdb(number) => (number, format!("tt{number:07}"), "imdb_id"),
        ExternalId::Tvdb(number) => (number, number.to_string(), "tvdb_id"),
    };
    let kind = format!("find_{source}");
    if let Some(cached) = found_get(state, number, &kind, &FIND_LISTS).await {
        return Ok(with_images(state, cached));
    }
    let Some(key) = state.config.tmdb_api_key.as_deref() else {
        return Err(Failure::NotConfigured);
    };
    let query = [("external_source", source.to_string())];
    let found = upstream_get(&state.config.tmdb_api_base, key, &format!("find/{id}"), &query)
        .await
        .inspect_err(|e| tracing::warn!(error = %e, "tmdb find upstream failed"))?;
    cache_put(state, number, &kind, &found).await;
    Ok(with_images(state, found))
}

/// The caller has checked that `tv_id * 10_000 + season` is a valid, unique cache id.
pub async fn tv_season(state: &AppState, tv_id: i64, season: i64) -> Result<Value, Failure> {
    let cache_kind = "tv_season";
    let cache_id = tv_id * 10_000 + season;

    if let Some(cached) = record_get(state, cache_id, cache_kind).await {
        return Ok(with_images(state, cached));
    }
    if let Some(miss) = miss_get(state, cache_id, cache_kind).await {
        return Err(miss.into());
    }
    let Some(key) = state.config.tmdb_api_key.as_deref() else {
        return Err(Failure::NotConfigured);
    };

    let path = format!("tv/{tv_id}/season/{season}");
    match upstream_get(&state.config.tmdb_api_base, key, &path, &[]).await {
        Ok(payload) => {
            cache_put(state, cache_id, cache_kind, &payload).await;
            Ok(with_images(state, payload))
        }
        Err(e) => {
            tracing::warn!(error = %e, tv_id, season, "tmdb season upstream failed");
            older_or(state, cache_id, cache_kind, e).await.map(|older| with_images(state, older))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A failing upstream fails the helper span, and the server key never
    /// reaches the error string, the span attributes or the span events.
    #[tokio::test]
    async fn upstream_5xx_fails_the_span_without_leaking_the_key() {
        use opentelemetry::trace::Status;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        use crate::telemetry::testing::Capture;

        let capture = Capture::install();
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/movie/603"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&server)
            .await;

        let err =
            upstream_get(&server.uri(), "server-key", "movie/603", &[("language", "en".into())])
                .await
                .expect_err("500 is an error");
        let err = err.to_string();
        assert!(err.starts_with("upstream status: HTTP status server error (500"), "{err}");
        assert!(!err.contains("server-key"), "{err}");

        let span = &capture.named("upstream_get")[0];
        assert!(matches!(span.status, Status::Error { .. }));
        for span in capture.spans() {
            let rendered = format!("{:?} {:?}", span.attributes, span.events);
            assert!(!rendered.contains("server-key"), "{}: {rendered}", span.name);
        }
    }

    /// The same query hashes to the same stable cache id; different queries differ.
    #[test]
    fn search_cache_id_is_stable() {
        assert_eq!(search_cache_id("matrix"), search_cache_id("matrix"));
        assert_ne!(search_cache_id("matrix"), search_cache_id("inception"));
        assert!(search_cache_id("matrix") >= 0);
    }

    /// Ranking sorts results by descending popularity (ties broken by popularity).
    #[test]
    fn ranks_results_by_popularity() {
        let mut results = json!([
            {"id":1,"popularity":3.0},
            {"id":2,"popularity":10.0},
            {"id":3,"popularity":7.0}
        ]);
        rank_by_popularity(&mut results);
        let ids: Vec<i64> =
            results.as_array().unwrap().iter().map(|r| r["id"].as_i64().unwrap()).collect();
        assert_eq!(ids, vec![2, 3, 1]);
    }

    /// A local hit with a numeric (tmdb) id renders to a native v3 result; the
    /// movie shape uses `original_title`, the tv shape `original_name`. IMDb-tconst ids (no
    /// TMDB id) are skipped.
    #[test]
    fn local_hit_renders_native_shape() {
        let hit = ScoredHit {
            id: "603".into(),
            name: "The Matrix".into(),
            score: 95,
            popularity: Some(52.4),
            adult: Some(false),
        };
        let movie = local_hit_to_result(&hit, "movie").unwrap();
        assert_eq!(movie["id"], 603);
        assert_eq!(movie["original_title"], "The Matrix");
        assert!(movie.get("title").is_none(), "the index does not know the display title");
        assert_eq!(movie["popularity"], 52.4);
        let tv = local_hit_to_result(&hit, "tv").unwrap();
        assert_eq!(tv["original_name"], "The Matrix");

        let tconst = ScoredHit {
            id: "tt0133093".into(),
            name: "The Matrix".into(),
            score: 95,
            popularity: None,
            adult: None,
        };
        assert!(local_hit_to_result(&tconst, "movie").is_none());
    }

    /// SHIB-15 repro: "gintama" locally yields a strong IMDb-tconst akas hit
    /// (unrenderable — no TMDB id) plus weak trigram junk. The renderable subset
    /// the handler now gates on must (a) exclude the tconst hit from the payload
    /// AND (b) be judged thin, so the live merge runs instead of serving junk.
    #[test]
    fn unresolved_tconst_hits_do_not_suppress_live_merge() {
        let local_hits = [
            ScoredHit {
                id: "tt0988818".into(), // Gintama, exact akas match, unresolved
                name: "Gintama".into(),
                score: 100,
                popularity: None,
                adult: None,
            },
            ScoredHit {
                id: "1001".into(),
                name: "Gina".into(),
                score: 50,
                popularity: Some(3.0),
                adult: Some(false),
            },
            ScoredHit {
                id: "1002".into(),
                name: "Ginirama".into(),
                score: 45,
                popularity: Some(1.0),
                adult: Some(false),
            },
        ];
        let renderable: Vec<ScoredHit> =
            local_hits.iter().filter(|h| h.tmdb_id().is_some()).cloned().collect();
        assert_eq!(renderable.len(), 2); // tconst hit not renderable
        assert!(search::is_thin_result(&renderable)); // weak-only → live merge runs
        // The old gate over ALL local hits called this confident — guard against
        // reintroducing it.
        let payload = local_results_payload(&renderable, "tv");
        let results = payload["results"].as_array().unwrap();
        assert_eq!(results.len(), 2);
        // tconst hit skipped, not mislabelled under a wrong id.
        assert!(results.iter().all(|r| r["name"].as_str() != Some("Gintama")));
    }

    /// Live results merge into the local set, deduped by `id`, then re-ranked by
    /// popularity. A live duplicate of a local id is dropped.
    #[test]
    fn merge_live_results_dedupes_and_ranks() {
        let mut results = vec![
            json!({ "id": 603, "title": "The Matrix", "popularity": 52.4 }),
            json!({ "id": 11, "title": "Star Wars", "popularity": 80.0 }),
        ];
        let live = json!({ "results": [
            { "id": 603, "title": "The Matrix (dup)", "popularity": 1.0 }, // dup → dropped
            { "id": 99, "title": "New One", "popularity": 200.0 }           // new → kept, ranks first
        ] });
        merge_live_results(&mut results, &live);
        let ids: Vec<i64> = results.iter().map(|r| r["id"].as_i64().unwrap()).collect();
        assert_eq!(ids, vec![99, 11, 603]); // popularity-ranked, 603 kept its local copy
        assert_eq!(results[2]["title"], "The Matrix"); // local copy retained, not the dup
    }

    /// A live duplicate of a local hit enriches the local result with the richer
    /// search fields (release_date &c.) it lacks, without overwriting local truth
    /// (id, popularity, title) or clobbering fields already present locally.
    #[test]
    fn merge_live_results_enriches_local_duplicate() {
        let mut results = vec![json!({ "id": 603, "title": "The Matrix", "popularity": 52.4 })];
        let live = json!({ "results": [
            {
                "id": 603,
                "title": "The Matrix (live)",
                "popularity": 1.0,
                "release_date": "1999-03-30",
                "original_title": "The Matrix",
                "original_language": "en",
                "vote_average": 8.2,
                "genre_ids": [28, 878],
            }
        ] });
        merge_live_results(&mut results, &live);
        assert_eq!(results.len(), 1);
        let m = &results[0];
        assert_eq!(m["release_date"], "1999-03-30");
        assert_eq!(m["original_title"], "The Matrix");
        assert_eq!(m["vote_average"], 8.2);
        assert_eq!(m["genre_ids"], json!([28, 878]));
        assert_eq!(m["title"], "The Matrix"); // local truth kept, not "(live)"
        assert_eq!(m["popularity"], 52.4); // local popularity kept
    }

    /// A `null` local field is treated as absent and filled from the live donor.
    #[test]
    fn enrich_fills_null_but_keeps_present() {
        let mut local = json!({ "id": 1, "release_date": null, "overview": "local" });
        let donor = json!({ "release_date": "2001-01-01", "overview": "live" });
        enrich_from_live(&mut local, &donor);
        assert_eq!(local["release_date"], "2001-01-01");
        assert_eq!(local["overview"], "local"); // present → not overwritten
    }

    /// Local search payloads carry the full TMDB envelope, counters included.
    #[test]
    fn local_payload_has_search_envelope() {
        let hits = [ScoredHit {
            id: "603".into(),
            name: "The Matrix".into(),
            score: 95,
            popularity: Some(52.4),
            adult: Some(false),
        }];
        let payload = local_results_payload(&hits, "movie");
        assert_eq!(payload["page"], 1);
        assert_eq!(payload["total_pages"], 1);
        assert_eq!(payload["total_results"], 1);
        assert_eq!(payload["results"].as_array().unwrap().len(), 1);

        let empty = local_results_payload(&[], "tv");
        assert_eq!(empty["page"], 1);
        assert_eq!(empty["total_pages"], 1);
        assert_eq!(empty["total_results"], 0);
        assert_eq!(empty["results"], json!([]));
    }

    /// After a live merge changes `results`, the envelope counters are recomputed.
    #[test]
    fn finalize_envelope_recounts_results() {
        let mut payload = envelope(json!([]));
        payload["results"] = json!([{"id": 1}, {"id": 2}, {"id": 3}]);
        finalize_envelope(&mut payload);
        assert_eq!(payload["total_results"], 3);
        assert_eq!(payload["total_pages"], 1);
        assert_eq!(payload["page"], 1);
    }

    /// The upstream append set is the facade's per-kind needs unioned with the
    /// client's, deduped and deterministic.
    #[test]
    fn append_union_covers_facade_and_client() {
        let none: Vec<String> = vec![];
        assert_eq!(union_appends("movie", &none), "external_ids,release_dates");
        assert_eq!(union_appends("tv", &none), "content_ratings,external_ids");
        let client = vec!["release_dates".to_string(), "credits".to_string()];
        assert_eq!(union_appends("movie", &client), "credits,external_ids,release_dates");
        let client = vec!["content_ratings".to_string()];
        assert_eq!(union_appends("tv", &client), "content_ratings,external_ids");
    }

    /// A cached payload satisfies a request only when every client-requested
    /// append section is present — a basic cached row must not shadow a richer
    /// request, while a richer row serves a basic one.
    #[test]
    fn cached_payload_must_cover_requested_appends() {
        let basic = json!({ "id": 603, "external_ids": { "imdb_id": "tt0133093" } });
        let rich = json!({
            "id": 603,
            "external_ids": { "imdb_id": "tt0133093" },
            "release_dates": { "results": [] }
        });
        let wants_certs = vec!["external_ids".to_string(), "release_dates".to_string()];
        assert!(!cached_satisfies(&basic, &wants_certs));
        assert!(cached_satisfies(&rich, &wants_certs));
        assert!(cached_satisfies(&basic, &[]));
        assert!(cached_satisfies(&rich, &["external_ids".to_string()]));
    }

    /// Results missing the score-bearing fields are detected per kind; `null`
    /// counts as missing.
    #[test]
    fn detects_results_missing_required_fields() {
        let complete = json!({ "results": [{
            "id": 603, "title": "The Matrix",
            "original_title": "The Matrix", "release_date": "1999-03-30", "overview": "…"
        }] });
        assert!(!any_result_missing_fields(&complete, "movie"));

        let bare = json!({ "results": [{ "id": 603, "title": "The Matrix" }] });
        assert!(any_result_missing_fields(&bare, "movie"));

        let null_date = json!({ "results": [{
            "id": 1, "name": "X", "original_name": "X", "first_air_date": null, "overview": ""
        }] });
        assert!(any_result_missing_fields(&null_date, "tv"));
        assert!(!any_result_missing_fields(&json!({ "results": [] }), "tv"));
    }

    /// The last-resort fill guarantees the required fields on every result:
    /// `original_*` falls back to the display title, dates/overview to `""`;
    /// values already present are untouched.
    #[test]
    fn ensure_fields_fills_missing_and_keeps_present() {
        let mut payload = json!({ "results": [
            { "id": 1, "title": "Local Only" },
            { "id": 2, "title": "Rich", "original_title": "Riche",
              "release_date": "2001-01-01", "overview": "kept" }
        ] });
        ensure_result_fields(&mut payload, "movie");
        let r = &payload["results"];
        assert_eq!(r[0]["original_title"], "Local Only");
        assert_eq!(r[0]["release_date"], "");
        assert_eq!(r[0]["overview"], "");
        assert_eq!(r[1]["original_title"], "Riche");
        assert_eq!(r[1]["release_date"], "2001-01-01");
        assert_eq!(r[1]["overview"], "kept");

        let mut tv = json!({ "results": [{ "id": 3, "name": "銀魂", "first_air_date": null }] });
        ensure_result_fields(&mut tv, "tv");
        assert_eq!(tv["results"][0]["original_name"], "銀魂");
        assert_eq!(tv["results"][0]["first_air_date"], "");
        assert_eq!(tv["results"][0]["overview"], "");
        assert!(!any_result_missing_fields(&tv, "tv"));
    }

    /// A cached detail payload donates the required search fields to a bare
    /// local result via the same enrichment path live merges use.
    #[test]
    fn detail_payload_enriches_bare_local_result() {
        let mut local = json!({ "id": 603, "title": "The Matrix", "popularity": 52.4 });
        let detail = json!({
            "id": 603, "title": "The Matrix", "original_title": "The Matrix",
            "release_date": "1999-03-30", "overview": "A hacker…", "runtime": 136,
            "external_ids": { "imdb_id": "tt0133093" }
        });
        enrich_from_live(&mut local, &detail);
        assert!(has_required_fields(&local, "movie"));
        assert_eq!(local["release_date"], "1999-03-30");
        assert_eq!(local["overview"], "A hacker…");
        assert!(local.get("runtime").is_none());
        assert!(local.get("external_ids").is_none());
    }

    /// Relative TMDB image paths in nested results are rewritten through caache;
    /// `null` images are left untouched and a None/empty base is a no-op.
    #[test]
    fn rewrites_nested_image_paths() {
        let base = "https://caache.dorsk.dev";
        let mut payload = json!({
            "results": [
                { "id": 1, "poster_path": "/a.jpg", "backdrop_path": null },
                { "id": 2, "profile_path": "/b.jpg" }
            ]
        });
        rewrite_image_urls(Some(base), &mut payload);
        assert_eq!(
            payload["results"][0]["poster_path"],
            "https://caache.dorsk.dev/_ia/image.tmdb.org/t/p/original/a.jpg"
        );
        assert!(payload["results"][0]["backdrop_path"].is_null());
        assert_eq!(
            payload["results"][1]["profile_path"],
            "https://caache.dorsk.dev/_ia/image.tmdb.org/t/p/original/b.jpg"
        );

        // None / empty base disables rewriting.
        let mut original = json!({ "poster_path": "/a.jpg" });
        rewrite_image_urls(None, &mut original);
        assert_eq!(original["poster_path"], "/a.jpg");
        rewrite_image_urls(Some(""), &mut original);
        assert_eq!(original["poster_path"], "/a.jpg");
    }

    /// The index name is the original title: the display title comes from the live
    /// duplicate, and without a donor the original stands in for it.
    #[test]
    fn the_display_title_comes_from_the_donor_not_from_the_index() {
        let hit = ScoredHit {
            id: "129".into(),
            name: "千と千尋の神隠し".into(),
            score: 95,
            popularity: Some(90.0),
            adult: Some(false),
        };
        let mut payload = local_results_payload(&[hit], "movie");
        assert!(any_result_missing_fields(&payload, "movie"));

        let live = json!({ "results": [{
            "id": 129, "title": "Spirited Away", "original_title": "千と千尋の神隠し",
            "release_date": "2001-07-20", "overview": "x"
        }] });
        let mut results = payload["results"].as_array().unwrap().clone();
        merge_live_results(&mut results, &live);
        assert_eq!(results[0]["title"], "Spirited Away");
        assert_eq!(results[0]["original_title"], "千と千尋の神隠し");
        assert!(has_required_fields(&results[0], "movie"));

        ensure_result_fields(&mut payload, "movie");
        assert_eq!(payload["results"][0]["title"], "千と千尋の神隠し");
    }

    #[test]
    fn a_section_upstream_ignores_is_remembered_within_bounds() {
        let asked: Vec<String> = ["images", "bogus"].map(String::from).to_vec();
        let mut payload = json!({ "id": 1, "images": {} });
        note_absent_appends(&mut payload, None, &asked);
        assert_eq!(payload[ABSENT_APPENDS], json!(["bogus"]));
        assert!(cached_satisfies(&payload, &asked));
        assert!(!cached_satisfies(&payload, &["credits".to_string()]));

        let mut many: Vec<String> = (0..50).map(|n| format!("name{n}")).collect();
        many.push("x".repeat(41));
        let mut next = json!({ "id": 1 });
        note_absent_appends(&mut next, Some(&payload), &many);
        assert_eq!(next[ABSENT_APPENDS].as_array().unwrap().len(), MAX_ABSENT_APPENDS);
        assert!(!absent_appends(&next).any(|name| name.len() > MAX_APPEND_NAME));
    }
}
