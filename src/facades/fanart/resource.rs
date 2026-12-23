//! The `fanart_cache` queries.

use serde_json::Value;
use sqlx::{PgPool, Row};

/// Is a cache row fresh? `age_secs` is `now - fetched_at`; rows at/under the TTL
/// (in days) are served, older rows are re-fetched. A non-positive TTL disables
/// caching (always stale). The live freshness test runs in SQL; this pure mirror
/// documents and unit-tests the TTL semantics.
#[must_use]
#[cfg_attr(not(test), allow(dead_code))]
const fn is_fresh(age_secs: i64, ttl_days: i64) -> bool {
    if ttl_days <= 0 {
        return false;
    }
    age_secs >= 0 && age_secs <= ttl_days * 86_400
}

/// A cached payload for `(key, kind)` younger than `ttl_days`.
pub async fn read(
    pool: &PgPool,
    key: &str,
    kind: &str,
    ttl_days: i64,
) -> Result<Option<Value>, sqlx::Error> {
    sqlx::query(
        "SELECT payload FROM fanart_cache
         WHERE cache_key = $1 AND kind = $2
           AND fetched_at >= now() - ($3 || ' days')::interval",
    )
    .bind(key)
    .bind(kind)
    .bind(ttl_days.to_string())
    .fetch_optional(pool)
    .await?
    .map(|row| row.try_get("payload"))
    .transpose()
}

/// Store (upsert) a payload with `fetched_at = now()`.
pub async fn write(
    pool: &PgPool,
    key: &str,
    kind: &str,
    payload: &Value,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO fanart_cache (cache_key, kind, payload, fetched_at)
         VALUES ($1, $2, $3, now())
         ON CONFLICT (cache_key, kind) DO UPDATE SET
             payload    = EXCLUDED.payload,
             fetched_at = EXCLUDED.fetched_at",
    )
    .bind(key)
    .bind(kind)
    .bind(payload)
    .execute(pool)
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::is_fresh;

    /// TTL staleness: rows within the window are fresh; older or future-skewed rows
    /// are not; a non-positive TTL disables caching.
    #[test]
    fn cache_ttl_freshness() {
        let week = 7 * 86_400;
        assert!(is_fresh(0, 7)); // just written
        assert!(is_fresh(week - 1, 7)); // within window
        assert!(is_fresh(week, 7)); // exactly at TTL boundary → fresh
        assert!(!is_fresh(week + 1, 7)); // past TTL → stale
        assert!(!is_fresh(-5, 7)); // clock skew (future) → stale
        assert!(!is_fresh(0, 0)); // TTL disabled
        assert!(!is_fresh(0, -1)); // negative TTL disabled
    }
}
