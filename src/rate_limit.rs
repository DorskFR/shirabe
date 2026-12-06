//! Per-client token-bucket rate limiting for public routes.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use axum::Json;
use axum::extract::{ConnectInfo, Request};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use serde_json::json;
use tokio::time::Instant;

/// Above this many tracked clients, idle (full) buckets are dropped first.
const PRUNE_AT: usize = 10_000;

#[derive(Clone, Copy)]
struct Bucket {
    tokens: f64,
    at: Instant,
}

/// Token buckets keyed by client address: `per_sec` refill, `burst` capacity.
/// IPv6 clients share one bucket per /64.
pub struct RateLimiter {
    per_sec: f64,
    burst: f64,
    trust_forwarded_for: bool,
    buckets: Mutex<HashMap<IpAddr, Bucket>>,
}

impl RateLimiter {
    /// `per_sec == 0` disables limiting. With `trust_forwarded_for`, the client
    /// is the last `X-Forwarded-For` hop (the one the fronting proxy appended).
    #[must_use]
    pub fn new(per_sec: u32, burst: u32, trust_forwarded_for: bool) -> Self {
        Self {
            per_sec: f64::from(per_sec),
            burst: f64::from(burst.max(1)),
            trust_forwarded_for,
            buckets: Mutex::new(HashMap::new()),
        }
    }

    #[must_use]
    pub fn enabled(&self) -> bool {
        self.per_sec > 0.0
    }

    fn refilled(&self, bucket: Bucket, now: Instant) -> f64 {
        let elapsed = now.saturating_duration_since(bucket.at).as_secs_f64();
        elapsed.mul_add(self.per_sec, bucket.tokens).min(self.burst)
    }

    /// Spend one token for `client` at `now`, or return how long until one is
    /// available.
    pub fn check(&self, client: IpAddr, now: Instant) -> Result<(), Duration> {
        let key = bucket_key(client);
        let mut buckets = self.buckets.lock().unwrap_or_else(PoisonError::into_inner);
        if buckets.len() >= PRUNE_AT && !buckets.contains_key(&key) {
            buckets.retain(|_, b| self.refilled(*b, now) < self.burst);
        }
        let bucket = buckets.entry(key).or_insert(Bucket { tokens: self.burst, at: now });
        let tokens = self.refilled(*bucket, now);
        let allowed = tokens >= 1.0;
        *bucket = Bucket { tokens: if allowed { tokens - 1.0 } else { tokens }, at: now };
        drop(buckets);
        if allowed { Ok(()) } else { Err(Duration::from_secs_f64((1.0 - tokens) / self.per_sec)) }
    }

    #[must_use]
    pub fn client_ip(&self, headers: &HeaderMap, peer: Option<IpAddr>) -> IpAddr {
        let forwarded = || {
            headers
                .get_all("x-forwarded-for")
                .iter()
                .next_back()?
                .to_str()
                .ok()?
                .rsplit(',')
                .next()?
                .trim()
                .parse()
                .ok()
        };
        self.trust_forwarded_for
            .then(forwarded)
            .flatten()
            .or(peer)
            .unwrap_or(IpAddr::V4(Ipv4Addr::UNSPECIFIED))
    }

    #[cfg(test)]
    fn tracked(&self) -> usize {
        self.buckets.lock().unwrap().len()
    }
}

const fn bucket_key(ip: IpAddr) -> IpAddr {
    let IpAddr::V6(v6) = ip else { return ip };
    if let Some(v4) = v6.to_ipv4_mapped() {
        return IpAddr::V4(v4);
    }
    let s = v6.segments();
    IpAddr::V6(Ipv6Addr::new(s[0], s[1], s[2], s[3], 0, 0, 0, 0))
}

/// Middleware body: pass the request through or answer 429 with `Retry-After`.
pub async fn enforce(limiter: &RateLimiter, req: Request, next: Next) -> Response {
    if !limiter.enabled() {
        return next.run(req).await;
    }
    let peer = req.extensions().get::<ConnectInfo<SocketAddr>>().map(|c| c.0.ip());
    let client = limiter.client_ip(req.headers(), peer);
    match limiter.check(client, Instant::now()) {
        Ok(()) => next.run(req).await,
        Err(wait) => too_many_requests(wait),
    }
}

fn too_many_requests(wait: Duration) -> Response {
    let secs = wait.as_secs_f64().ceil().max(1.0) as u64;
    let mut resp =
        (StatusCode::TOO_MANY_REQUESTS, Json(json!({ "error": "shirabe: rate limited" })))
            .into_response();
    resp.headers_mut().insert(header::RETRY_AFTER, HeaderValue::from(secs));
    resp
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    #[test]
    fn burst_then_refill() {
        let limiter = RateLimiter::new(2, 3, false);
        let t0 = Instant::now();
        for _ in 0..3 {
            assert!(limiter.check(ip("203.0.113.1"), t0).is_ok());
        }
        assert_eq!(limiter.check(ip("203.0.113.1"), t0), Err(Duration::from_millis(500)));
        assert!(limiter.check(ip("203.0.113.1"), t0 + Duration::from_millis(499)).is_err());
        let t1 = t0 + Duration::from_secs(1);
        assert!(limiter.check(ip("203.0.113.1"), t1).is_ok());
        assert!(limiter.check(ip("203.0.113.1"), t1).is_ok());
        assert!(limiter.check(ip("203.0.113.1"), t1).is_err());
    }

    #[test]
    fn refill_is_capped_at_burst() {
        let limiter = RateLimiter::new(10, 2, false);
        let t0 = Instant::now();
        let later = t0 + Duration::from_secs(3600);
        assert!(limiter.check(ip("203.0.113.1"), later).is_ok());
        assert!(limiter.check(ip("203.0.113.1"), later).is_ok());
        assert!(limiter.check(ip("203.0.113.1"), later).is_err());
    }

    #[test]
    fn clients_are_independent_and_ipv6_shares_a_slash_64() {
        let limiter = RateLimiter::new(1, 1, false);
        let t0 = Instant::now();
        assert!(limiter.check(ip("203.0.113.1"), t0).is_ok());
        assert!(limiter.check(ip("203.0.113.2"), t0).is_ok());
        assert!(limiter.check(ip("2001:db8:1:2::1"), t0).is_ok());
        assert!(limiter.check(ip("2001:db8:1:2:ffff::9"), t0).is_err());
        assert!(limiter.check(ip("2001:db8:1:3::1"), t0).is_ok());
        assert!(limiter.check(ip("::ffff:203.0.113.1"), t0).is_err());
    }

    #[test]
    fn idle_buckets_are_pruned_when_the_table_is_full() {
        let limiter = RateLimiter::new(1, 1, false);
        let t0 = Instant::now();
        for i in 0..PRUNE_AT {
            let addr = Ipv4Addr::from(0x0a00_0000 + u32::try_from(i).unwrap());
            limiter.check(IpAddr::V4(addr), t0).unwrap();
        }
        assert_eq!(limiter.tracked(), PRUNE_AT);
        limiter.check(ip("203.0.113.1"), t0 + Duration::from_secs(5)).unwrap();
        assert_eq!(limiter.tracked(), 1);
    }

    #[test]
    fn client_ip_uses_last_forwarded_hop_only_when_trusted() {
        let mut headers = HeaderMap::new();
        headers.append("x-forwarded-for", HeaderValue::from_static("198.51.100.7, 10.0.0.1"));
        headers.append("x-forwarded-for", HeaderValue::from_static("192.0.2.9"));
        let peer = Some(ip("10.1.2.3"));
        assert_eq!(RateLimiter::new(1, 1, true).client_ip(&headers, peer), ip("192.0.2.9"));
        assert_eq!(RateLimiter::new(1, 1, false).client_ip(&headers, peer), ip("10.1.2.3"));

        let bogus = HeaderMap::from_iter([(
            header::HeaderName::from_static("x-forwarded-for"),
            HeaderValue::from_static("not-an-ip"),
        )]);
        assert_eq!(RateLimiter::new(1, 1, true).client_ip(&bogus, peer), ip("10.1.2.3"));
        assert_eq!(
            RateLimiter::new(1, 1, true).client_ip(&HeaderMap::new(), None),
            IpAddr::V4(Ipv4Addr::UNSPECIFIED)
        );
    }

    #[test]
    fn zero_rate_disables() {
        assert!(!RateLimiter::new(0, 10, false).enabled());
        assert!(RateLimiter::new(1, 10, false).enabled());
    }

    #[tokio::test]
    async fn rejection_is_json_429_with_retry_after() {
        let resp = too_many_requests(Duration::from_millis(1500));
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(resp.headers()[header::RETRY_AFTER], "2");
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["error"], "shirabe: rate limited");
    }
}
