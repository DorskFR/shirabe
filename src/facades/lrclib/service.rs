//! LRCLIB rules: the local copy first, then the cache, one upstream call per question, and none
//! during a rate limit.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use serde_json::Value;

use super::library::{self, Question};
use super::resource::{self, Cached};
use crate::AppState;
use crate::facades::upstream::{UpstreamError, read_json};
use crate::telemetry::client::TracedSend;

/// Longer requests are answered but not remembered.
const MAX_KEY_LEN: usize = 1000;
const LIBRARY_LIMIT: Duration = Duration::from_secs(1);
const MAX_HOLD: Duration = Duration::from_secs(3600);

pub type Params = Vec<(String, String)>;

/// What the requests in progress share.
#[derive(Default)]
pub struct Traffic {
    in_flight: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Set by an upstream 429: nothing is asked before then.
    hold_until: Mutex<Option<Instant>>,
}

impl Traffic {
    fn slot(&self, key: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut slots = self.in_flight.lock().unwrap_or_else(PoisonError::into_inner);
        slots.retain(|_, slot| Arc::strong_count(slot) > 1);
        slots.entry(key.to_string()).or_default().clone()
    }

    fn hold_left(&self) -> Option<Duration> {
        let until = *self.hold_until.lock().unwrap_or_else(PoisonError::into_inner);
        until?.checked_duration_since(Instant::now()).filter(|left| !left.is_zero())
    }

    fn hold(&self, retry_after: Option<&str>) {
        let seconds = retry_after.and_then(|v| v.parse().ok());
        if let Some(seconds) = seconds {
            let until = Instant::now() + Duration::from_secs(seconds).min(MAX_HOLD);
            *self.hold_until.lock().unwrap_or_else(PoisonError::into_inner) = Some(until);
        }
    }
}

/// Requests that LRCLIB answers alike share a key: letter case, spacing and fractions of a second
/// make no difference to its matching.
fn lookup_key(kind: &str, params: &[(String, String)]) -> Option<String> {
    let mut key = kind.to_string();
    for (name, value) in params {
        let value = match value.parse::<f64>() {
            Ok(seconds) if name == "duration" => format!("{seconds:.0}"),
            _ => value.split_whitespace().collect::<Vec<_>>().join(" ").to_lowercase(),
        };
        key.push('\u{1f}');
        key.push_str(name);
        key.push('=');
        key.push_str(&value);
    }
    (key.len() <= MAX_KEY_LEN && !key.contains('\0')).then_some(key)
}

#[tracing::instrument(skip_all, fields(lrclib.path = path, otel.status_code = tracing::field::Empty, otel.status_description = tracing::field::Empty))]
async fn fetch(state: &AppState, path: &str, params: &Params) -> Result<Value, UpstreamError> {
    let client = crate::http::client_builder()
        .user_agent(concat!("shirabe/", env!("CARGO_PKG_VERSION")))
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(30))
        .build()
        .map_err(|e| format!("http client: {e}"))?;
    let url = format!("{}/{path}", state.config.lrclib_api_base.trim_end_matches('/'));
    let sent = client.get(&url).query(params).send_traced().await;
    let answer = match sent {
        Ok(resp) => read_json(resp).await,
        Err(e) => Err(UpstreamError::Other(format!("upstream request: {}", e.without_url()))),
    };
    if let Err(UpstreamError::Other(e)) = &answer {
        crate::telemetry::record_error(&tracing::Span::current(), e);
    }
    answer
}

fn answer_from(cached: Cached) -> Result<Value, UpstreamError> {
    match cached {
        Cached::Found(payload) => Ok(payload),
        Cached::NoSuchTrack => Err(UpstreamError::NotFound(None)),
    }
}

/// A title without what editions add to it: "Song (Remastered)", "Song - 2011 Remaster". The
/// length still tells whether the lyrics fit.
fn bare_title(title: &str) -> Option<String> {
    const ADDED: [&str; 8] =
        ["remaster", "version", "edit", "mix", "live", "mono", "stereo", "demo"];
    let mut bare = String::new();
    let mut depth = 0_u32;
    for c in title.chars() {
        match c {
            '(' | '[' | '（' => depth += 1,
            ')' | ']' | '）' => depth = depth.saturating_sub(1),
            _ if depth == 0 => bare.push(c),
            _ => {}
        }
    }
    if let Some((song, added)) = bare.rsplit_once(" - ")
        && ADDED.iter().any(|word| added.to_lowercase().contains(word))
    {
        bare = song.to_string();
    }
    let bare = bare.trim();
    (bare != title.trim() && bare.chars().any(char::is_alphanumeric)).then(|| bare.to_string())
}

fn question(params: &[(String, String)]) -> Question<'_> {
    let get = |name: &str| params.iter().find(|(key, _)| key == name).map(|(_, v)| v.as_str());
    Question {
        words: get("q"),
        track: get("track_name"),
        artist: get("artist_name"),
        album: get("album_name"),
        duration: get("duration").and_then(|v| v.parse().ok()),
    }
}

/// The local copy's answer and whether it is good enough to not ask LRCLIB; `None` when it has nothing, so that LRCLIB is asked.
async fn from_library(
    state: &AppState,
    kind: &str,
    path: &str,
    params: &[(String, String)],
) -> Option<(Value, bool)> {
    let pool = state.pools.lrclib.as_ref()?;
    // PostgreSQL text can't hold a NUL.
    if params.iter().any(|(_, value)| value.contains('\0')) {
        return None;
    }
    let asked = question(params);
    let answer = match kind {
        "id" => {
            let id = path.strip_prefix("get/")?.parse().ok()?;
            library::by_id(pool, id).await.map(|found| found.map(|record| (record, true)))
        }
        "get" => library::by_signature(pool, &asked)
            .await
            .map(|found| found.map(|record| (record, true))),
        "search" if asked.words.or(asked.track).is_some() => {
            let mut answer = library::search(pool, &asked).await;
            let bare = asked.track.and_then(bare_title);
            if let (Ok((found, _)), Some(bare)) = (&answer, &bare)
                && found.is_empty()
            {
                answer = library::search(pool, &Question { track: Some(bare), ..asked }).await;
            }
            answer.map(|(found, best)| (!found.is_empty()).then_some((Value::Array(found), best)))
        }
        _ => return None,
    };
    answer.inspect_err(|e| tracing::warn!(error = %e, kind, "lrclib library read failed")).ok()?
}

#[tracing::instrument(skip_all, fields(lrclib.kind = kind, lrclib.local = tracing::field::Empty))]
pub async fn lyrics(
    state: &AppState,
    traffic: &Traffic,
    kind: &str,
    path: &str,
    params: Params,
) -> Result<Value, UpstreamError> {
    // Also covers waiting for a connection: a stopped database must not hold up the answer.
    let local = tokio::time::timeout(LIBRARY_LIMIT, from_library(state, kind, path, &params))
        .await
        .unwrap_or_default();
    tracing::Span::current().record("lrclib.local", local.is_some());
    let Some((record, best)) = local else {
        return cached_fetch(state, traffic, kind, path, params).await;
    };
    if !best {
        return cached_fetch(state, traffic, kind, path, params).await.or(Ok(record));
    }
    // The timing of single words is only in the Lyricsfile, which the local copy leaves out.
    if record["hasWordSync"] == true {
        let path = format!("get/{}", record["id"]);
        if let Ok(full) = cached_fetch(state, traffic, "id", &path, Vec::new()).await {
            return Ok(full);
        }
    }
    Ok(record)
}

#[tracing::instrument(skip_all, fields(lrclib.kind = kind, cache.hit = tracing::field::Empty))]
async fn cached_fetch(
    state: &AppState,
    traffic: &Traffic,
    kind: &str,
    path: &str,
    params: Params,
) -> Result<Value, UpstreamError> {
    let key = if kind == "id" { Some(path.to_string()) } else { lookup_key(kind, &params) };
    let pool = state.pools.shirabe.as_ref();
    let cache = pool.zip(key.as_deref());
    let span = tracing::Span::current();

    if let Some((pool, key)) = cache
        && let Some(cached) = resource::read(pool, key).await
    {
        span.record("cache.hit", true);
        return answer_from(cached);
    }
    let slot = traffic.slot(key.as_deref().unwrap_or_default());
    let _turn = if key.is_some() { Some(slot.lock().await) } else { None };
    // Whoever had the turn before may have asked the same question.
    if let Some((pool, key)) = cache
        && let Some(cached) = resource::read(pool, key).await
    {
        span.record("cache.hit", true);
        return answer_from(cached);
    }
    span.record("cache.hit", false);

    if let Some(left) = traffic.hold_left() {
        let retry_after = Some((left.as_secs() + 1).to_string());
        return Err(UpstreamError::RateLimited { retry_after });
    }
    let answer = fetch(state, path, &params).await;
    if let Err(UpstreamError::RateLimited { retry_after }) = &answer {
        traffic.hold(retry_after.as_deref());
    }
    if let Some((pool, key)) = cache {
        let stored = match &answer {
            Ok(payload) => resource::write(pool, key, Some(payload)).await,
            Err(UpstreamError::NotFound(_)) => resource::write(pool, key, None).await,
            Err(_) => Ok(()),
        };
        if let Err(e) = stored {
            tracing::warn!(error = %e, kind, "lrclib cache write failed");
        }
    }
    if let Err(UpstreamError::Other(e)) = &answer {
        tracing::warn!(error = %e, kind, "lrclib upstream failed");
    }
    answer
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(pairs: &[(&str, &str)]) -> Params {
        pairs.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())).collect()
    }

    #[test]
    fn a_title_loses_what_editions_add() {
        for (title, bare) in [
            ("Creep (Remastered) [Mono]", Some("Creep")),
            ("Heroes - 2017 Remaster", Some("Heroes")),
            ("恋（Live）", Some("恋")),
            ("Anti - Hero", None),
            ("Yesterday", None),
            ("(Intro)", None),
        ] {
            assert_eq!(bare_title(title).as_deref(), bare, "{title}");
        }
    }

    #[test]
    fn equal_questions_share_a_key() {
        let key = |pairs: &[(&str, &str)]| lookup_key("get", &params(pairs)).unwrap();
        let base = key(&[("track_name", "Night  Call"), ("duration", "258.3")]);
        assert_eq!(base, key(&[("track_name", " night call "), ("duration", "258")]));
        assert_ne!(base, key(&[("track_name", "night call"), ("duration", "261")]));
        assert_ne!(key(&[("track_name", "a=b")]), key(&[("track_name", "a"), ("album_name", "b")]));
        assert_eq!(lookup_key("get", &params(&[("track_name", &"x".repeat(2000))])), None);
        assert_eq!(lookup_key("get", &params(&[("track_name", "a\0b")])), None);
    }
}
