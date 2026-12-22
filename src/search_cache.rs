//! In-process response cache for the ws/2 search endpoints, with single-flight
//! collapsing of concurrent identical searches.
//!
//! Lidarr retries a slow search several times and fans the same query out
//! across its own workers, so one expensive trigram search can be running
//! N times at once against the mirror. Every search is keyed by its normalised
//! inputs; a hit serves the serialised JSON bytes, a miss runs the DB search
//! once while identical concurrent callers wait for that result. Only
//! successful, complete responses are stored: errors propagate, and a response
//! marked not cacheable reaches only the callers already waiting for it.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Bytes;
use tokio::time::Instant;

/// Normalised identity of one search request.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SearchKey {
    pub entity: &'static str,
    pub query: String,
    pub limit: i64,
    pub offset: i64,
    pub fmt: String,
}

impl SearchKey {
    /// Build a key, folding the query the same way Postgres does for scoring:
    /// trimmed, lower-cased, inner whitespace runs collapsed. `pg_trgm`,
    /// `to_tsvector('simple')` and `f_unaccent` are all case-insensitive and
    /// split on whitespace, so two queries that fold to the same key produce
    /// byte-identical responses.
    #[must_use]
    pub fn new(
        entity: &'static str,
        query: &str,
        limit: i64,
        offset: i64,
        fmt: Option<&str>,
    ) -> Self {
        let query = query.split_whitespace().map(str::to_lowercase).collect::<Vec<_>>().join(" ");
        let fmt = fmt.unwrap_or("json").trim().to_lowercase();
        Self { entity, query, limit, offset, fmt }
    }
}

/// One in-flight search: the leader parks its result here for the waiters.
type Slot = tokio::sync::Mutex<Option<Bytes>>;

/// Outcome of one search run.
#[derive(Debug)]
pub struct Computed {
    pub body: Bytes,
    pub cacheable: bool,
}

struct Entry {
    body: Bytes,
    expires_at: Instant,
}

/// `order` holds exactly the keys of `entries`, oldest insert first. Every
/// entry gets the same TTL, so insert order is also expiry order and the
/// expired entries are always a prefix of `order`.
#[derive(Default)]
struct Inner {
    entries: HashMap<SearchKey, Entry>,
    order: VecDeque<SearchKey>,
    inflight: HashMap<SearchKey, Arc<Slot>>,
}

impl Inner {
    fn evict_expired(&mut self, now: Instant) {
        while let Some(front) = self.order.front() {
            if self.entries.get(front).is_some_and(|e| e.expires_at > now) {
                break;
            }
            if let Some(front) = self.order.pop_front() {
                self.entries.remove(&front);
            }
        }
    }
}

/// Bounded TTL cache of serialised search responses. Cloning shares the store.
#[derive(Clone)]
pub struct SearchCache {
    inner: Arc<Mutex<Inner>>,
    ttl: Duration,
    max_entries: usize,
}

impl SearchCache {
    /// A TTL of zero or a zero capacity disables storage; single-flight still
    /// collapses concurrent identical searches into one DB round-trip.
    #[must_use]
    pub fn new(ttl: Duration, max_entries: usize) -> Self {
        Self { inner: Arc::new(Mutex::new(Inner::default())), ttl, max_entries }
    }

    #[must_use]
    pub const fn enabled(&self) -> bool {
        !self.ttl.is_zero() && self.max_entries > 0
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.lock().unwrap().entries.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[must_use]
    pub fn get(&self, key: &SearchKey) -> Option<Bytes> {
        if !self.enabled() {
            return None;
        }
        let now = Instant::now();
        let mut inner = self.inner.lock().unwrap();
        match inner.entries.get(key) {
            Some(e) if e.expires_at > now => Some(e.body.clone()),
            Some(_) => {
                inner.evict_expired(now);
                None
            }
            None => None,
        }
    }

    pub fn insert(&self, key: SearchKey, body: Bytes) {
        if !self.enabled() {
            return;
        }
        let now = Instant::now();
        let mut inner = self.inner.lock().unwrap();
        inner.evict_expired(now);
        if inner.entries.remove(&key).is_some() {
            inner.order.retain(|k| k != &key);
        }
        while inner.entries.len() >= self.max_entries {
            let Some(oldest) = inner.order.pop_front() else { break };
            inner.entries.remove(&oldest);
        }
        inner.order.push_back(key.clone());
        inner.entries.insert(key, Entry { body, expires_at: now + self.ttl });
    }

    /// Serve `key` from cache, or run `compute` once for all concurrent callers
    /// of the same key. A failed compute is not cached: waiters re-run it
    /// themselves, one at a time.
    #[tracing::instrument(
        skip_all,
        fields(
            cache.entity = key.entity,
            cache.enabled = self.enabled(),
            cache.hit = tracing::field::Empty,
            cache.single_flight = tracing::field::Empty,
        )
    )]
    pub async fn get_or_compute<F, Fut, E>(&self, key: SearchKey, compute: F) -> Result<Bytes, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Computed, E>>,
    {
        let span = tracing::Span::current();
        if let Some(hit) = self.get(&key) {
            span.record("cache.hit", true);
            return Ok(hit);
        }
        let slot = {
            let mut inner = self.inner.lock().unwrap();
            inner.inflight.entry(key.clone()).or_default().clone()
        };
        let mut guard = slot.lock().await;
        let shared = guard.clone().or_else(|| self.get(&key));
        if let Some(hit) = shared {
            drop(guard);
            self.release_inflight(&key, &slot);
            span.record("cache.hit", true);
            span.record("cache.single_flight", true);
            return Ok(hit);
        }
        span.record("cache.hit", false);
        let result = compute().await;
        if let Ok(computed) = &result {
            *guard = Some(computed.body.clone());
            if computed.cacheable {
                self.insert(key.clone(), computed.body.clone());
            }
            self.retire_inflight(&key, &slot);
        }
        drop(guard);
        self.release_inflight(&key, &slot);
        result.map(|computed| computed.body)
    }

    /// Detach a filled slot: its waiters still read it, later callers must not.
    fn retire_inflight(&self, key: &SearchKey, slot: &Arc<Slot>) {
        let mut inner = self.inner.lock().unwrap();
        if inner.inflight.get(key).is_some_and(|current| Arc::ptr_eq(current, slot)) {
            inner.inflight.remove(key);
        }
    }

    fn release_inflight(&self, key: &SearchKey, slot: &Arc<Slot>) {
        let mut inner = self.inner.lock().unwrap();
        // The map's own clone plus ours: nobody else is waiting on this key.
        if Arc::strong_count(slot) <= 2
            && inner.inflight.get(key).is_some_and(|current| Arc::ptr_eq(current, slot))
        {
            inner.inflight.remove(key);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    fn key(q: &str) -> SearchKey {
        SearchKey::new("release", q, 25, 0, None)
    }

    fn complete(body: &'static [u8]) -> Computed {
        Computed { body: Bytes::from_static(body), cacheable: true }
    }

    #[test]
    fn key_normalises_case_whitespace_and_fmt() {
        let a = SearchKey::new("release", "  Harbour   LIGHTS ", 25, 0, None);
        let b = SearchKey::new("release", "harbour lights", 25, 0, Some("JSON"));
        assert_eq!(a, b);
        assert_ne!(a, SearchKey::new("artist", "harbour lights", 25, 0, None));
        assert_ne!(a, SearchKey::new("release", "harbour lights", 10, 0, None));
        assert_ne!(a, SearchKey::new("release", "harbour lights", 25, 25, None));
        assert_ne!(a, SearchKey::new("release", "harbour lights", 25, 0, Some("xml")));
    }

    #[tokio::test(start_paused = true)]
    async fn entries_expire_after_ttl() {
        let cache = SearchCache::new(Duration::from_secs(40), 10);
        cache.insert(key("a"), Bytes::from_static(b"1"));
        tokio::time::advance(Duration::from_secs(39)).await;
        assert_eq!(cache.get(&key("a")).as_deref(), Some(&b"1"[..]));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(cache.get(&key("a")).is_none());
        assert!(cache.is_empty());
    }

    #[test]
    fn capacity_evicts_oldest_insert() {
        let cache = SearchCache::new(Duration::from_secs(60), 2);
        cache.insert(key("a"), Bytes::from_static(b"1"));
        cache.insert(key("b"), Bytes::from_static(b"2"));
        cache.insert(key("c"), Bytes::from_static(b"3"));
        assert_eq!(cache.len(), 2);
        assert!(cache.get(&key("a")).is_none());
        assert!(cache.get(&key("b")).is_some());
        assert!(cache.get(&key("c")).is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn order_stays_bounded_across_many_ttls() {
        let max = 4;
        let cache = SearchCache::new(Duration::from_secs(10), max);
        for i in 0..200_usize {
            cache.insert(key(&format!("q{i}")), Bytes::from_static(b"x"));
            let _ = cache.get(&key(&format!("q{}", i.saturating_sub(3))));
            tokio::time::advance(Duration::from_secs(3)).await;
            let inner = cache.inner.lock().unwrap();
            assert!(inner.order.len() <= max, "order grew to {}", inner.order.len());
            assert_eq!(inner.order.len(), inner.entries.len());
        }
    }

    #[test]
    fn reinserting_a_live_key_keeps_one_order_slot() {
        let cache = SearchCache::new(Duration::from_secs(60), 2);
        cache.insert(key("a"), Bytes::from_static(b"1"));
        cache.insert(key("b"), Bytes::from_static(b"2"));
        cache.insert(key("a"), Bytes::from_static(b"3"));
        cache.insert(key("c"), Bytes::from_static(b"4"));
        assert!(cache.get(&key("b")).is_none());
        assert_eq!(cache.get(&key("a")).as_deref(), Some(&b"3"[..]));
        assert_eq!(cache.inner.lock().unwrap().order.len(), 2);
    }

    #[test]
    fn zero_ttl_or_capacity_disables_storage() {
        for cache in
            [SearchCache::new(Duration::ZERO, 10), SearchCache::new(Duration::from_secs(60), 0)]
        {
            assert!(!cache.enabled());
            cache.insert(key("a"), Bytes::from_static(b"1"));
            assert!(cache.get(&key("a")).is_none());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_identical_searches_compute_once() {
        let cache = SearchCache::new(Duration::from_secs(60), 10);
        let calls = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for _ in 0..8 {
            let cache = cache.clone();
            let calls = calls.clone();
            tasks.push(tokio::spawn(async move {
                cache
                    .get_or_compute(key("same"), || async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        Ok::<_, ()>(complete(b"body"))
                    })
                    .await
            }));
        }
        for t in tasks {
            assert_eq!(t.await.unwrap().unwrap(), Bytes::from_static(b"body"));
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(cache.inner.lock().unwrap().inflight.is_empty());
    }

    #[tokio::test]
    async fn errors_are_not_cached_and_do_not_poison_waiters() {
        let cache = SearchCache::new(Duration::from_secs(60), 10);
        let r: Result<Bytes, &str> = cache.get_or_compute(key("x"), || async { Err("db") }).await;
        assert_eq!(r, Err("db"));
        assert!(cache.get(&key("x")).is_none());
        let r: Result<Bytes, &str> =
            cache.get_or_compute(key("x"), || async { Ok(complete(b"ok")) }).await;
        assert_eq!(r.unwrap(), Bytes::from_static(b"ok"));
        assert!(cache.inner.lock().unwrap().inflight.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn uncacheable_results_reach_waiters_but_no_later_caller() {
        let cache = SearchCache::new(Duration::from_secs(60), 10);
        let partial = Bytes::from_static(b"partial");
        let calls = Arc::new(AtomicUsize::new(0));
        let tasks: Vec<_> = (0..8)
            .map(|_| {
                let (cache, calls, body) = (cache.clone(), calls.clone(), partial.clone());
                tokio::spawn(async move {
                    cache
                        .get_or_compute(key("slow"), || async move {
                            calls.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            Ok::<_, ()>(Computed { body, cacheable: false })
                        })
                        .await
                })
            })
            .collect();
        for t in tasks {
            assert_eq!(t.await.unwrap().unwrap(), partial);
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(cache.is_empty());

        let retry =
            cache.get_or_compute(key("slow"), || async { Ok::<_, ()>(complete(b"full")) }).await;
        assert_eq!(retry.unwrap(), Bytes::from_static(b"full"));
        assert_eq!(cache.get(&key("slow")).unwrap(), Bytes::from_static(b"full"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_lingering_waiter_does_not_keep_an_uncacheable_result_alive() {
        let cache = SearchCache::new(Duration::from_secs(60), 10);
        let mut lingering = None;
        let result = cache
            .get_or_compute(key("slow"), || {
                lingering = cache.inner.lock().unwrap().inflight.get(&key("slow")).cloned();
                async { Ok::<_, ()>(Computed { body: Bytes::new(), cacheable: false }) }
            })
            .await;
        assert_eq!(result.unwrap(), Bytes::new());
        assert!(lingering.is_some());

        let retry =
            cache.get_or_compute(key("slow"), || async { Ok::<_, ()>(complete(b"full")) }).await;
        assert_eq!(retry.unwrap(), Bytes::from_static(b"full"));
    }

    #[tokio::test]
    async fn spans_nest_under_the_caller_and_record_hit_or_miss() {
        use tracing::Instrument;

        use crate::telemetry::testing::{Capture, attribute};

        let capture = Capture::install();
        let cache = SearchCache::new(Duration::from_secs(60), 10);
        let caller = tracing::info_span!("shirabe.caller");
        async {
            for _ in 0..2 {
                let body = cache
                    .get_or_compute(key("q"), || async {
                        tokio::spawn(
                            async { tracing::info_span!("shirabe.spawned").in_scope(|| ()) }
                                .in_current_span(),
                        )
                        .await
                        .unwrap();
                        Ok::<_, ()>(complete(b"body"))
                    })
                    .await
                    .unwrap();
                assert_eq!(body, Bytes::from_static(b"body"));
            }
        }
        .instrument(caller)
        .await;

        let caller = &capture.named("shirabe.caller")[0];
        let cached = capture.named("get_or_compute");
        assert_eq!(cached.len(), 2);
        for span in &cached {
            assert_eq!(span.parent_span_id, caller.span_context.span_id());
            assert_eq!(attribute(span, "cache.entity").as_deref(), Some("release"));
        }
        assert_eq!(attribute(&cached[0], "cache.hit").as_deref(), Some("false"));
        assert_eq!(attribute(&cached[1], "cache.hit").as_deref(), Some("true"));
        let spawned = &capture.named("shirabe.spawned")[0];
        assert_eq!(spawned.parent_span_id, cached[0].span_context.span_id());
        assert_eq!(spawned.span_context.trace_id(), caller.span_context.trace_id());
    }

    #[tokio::test(start_paused = true)]
    async fn disabled_cache_still_single_flights() {
        let cache = SearchCache::new(Duration::ZERO, 0);
        let calls = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for _ in 0..4 {
            let cache = cache.clone();
            let calls = calls.clone();
            tasks.push(tokio::spawn(async move {
                cache
                    .get_or_compute(key("same"), || async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(30)).await;
                        Ok::<_, ()>(complete(b"body"))
                    })
                    .await
            }));
        }
        for t in tasks {
            t.await.unwrap().unwrap();
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(cache.is_empty());
        assert!(cache.inner.lock().unwrap().inflight.is_empty());
    }
}
