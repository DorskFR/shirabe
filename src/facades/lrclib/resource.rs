//! The `shirabe.lrclib_*` queries.

use serde_json::Value;
use sqlx::{PgPool, Row};

const REFRESH_AFTER: &str = "7 days";

pub enum Cached {
    Found(Value),
    NoSuchTrack,
}

pub async fn read(pool: &PgPool, key: &str) -> Option<Cached> {
    let row = sqlx::query(
        "SELECT coalesce(r.payload, l.results) AS payload
         FROM shirabe.lrclib_lookup l
         LEFT JOIN shirabe.lrclib_record r ON r.id = l.record_id
         WHERE l.lookup_key = $1
           AND (l.record_id IS NOT NULL OR l.fetched_at > now() - $2::interval)",
    )
    .bind(key)
    .bind(REFRESH_AFTER)
    .fetch_optional(pool)
    .await
    .inspect_err(|e| tracing::warn!(error = %e, "lrclib cache read failed"))
    .ok()??;
    let payload: Option<Value> = row.try_get("payload").ok()?;
    Some(payload.map_or(Cached::NoSuchTrack, Cached::Found))
}

async fn store_record(pool: &PgPool, payload: &Value) -> Result<Option<i64>, sqlx::Error> {
    let Some(id) = payload.get("id").and_then(Value::as_i64) else {
        return Ok(None);
    };
    sqlx::query(
        "INSERT INTO shirabe.lrclib_record (id, payload) VALUES ($1, $2)
         ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload, fetched_at = now()",
    )
    .bind(id)
    .bind(payload)
    .execute(pool)
    .await?;
    Ok(Some(id))
}

/// `answer` is a record, a list of search results, or `None` for a 404.
pub async fn write(pool: &PgPool, key: &str, answer: Option<&Value>) -> Result<(), sqlx::Error> {
    let results = answer.filter(|value| value.is_array());
    let record_id = match answer {
        Some(record) if results.is_none() => match store_record(pool, record).await? {
            Some(id) => Some(id),
            None => return Ok(()),
        },
        _ => None,
    };
    sqlx::query(
        "INSERT INTO shirabe.lrclib_lookup (lookup_key, record_id, results) VALUES ($1, $2, $3)
         ON CONFLICT (lookup_key) DO UPDATE SET
             record_id = EXCLUDED.record_id, results = EXCLUDED.results, fetched_at = now()",
    )
    .bind(key)
    .bind(record_id)
    .bind(results)
    .execute(pool)
    .await?;
    Ok(())
}
