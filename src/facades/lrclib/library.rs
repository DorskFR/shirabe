//! Reads from the local copy of LRCLIB (`migrations/lrclib/`).

use std::collections::HashMap;

use futures_util::future::try_join_all;
use serde_json::{Value, json};
use sqlx::postgres::PgRow;
use sqlx::{PgPool, Postgres, Row, Transaction};

use crate::sources::lrclib::unpack;

/// The copy sits on slow disks: a search that takes longer than this goes to LRCLIB instead.
const TIME_LIMIT: &str = "SET LOCAL statement_timeout = '1s'";

/// The song is chosen before its lyrics are read: famous ones are there hundreds of times.
const BY_SIGNATURE: &str = "
    WITH first AS MATERIALIZED (
        SELECT * FROM lrclib_track
        WHERE lrclib_signature(name, artist_name) = lrclib_signature($1, $2)
          AND ($3::text IS NULL OR lrclib_key(album_name) = lrclib_key($3))
          AND ($4::float8 IS NULL OR duration BETWEEN $4 - 2 AND $4 + 2)
        ORDER BY id LIMIT 1
    )
    SELECT t.id, t.name, t.artist_name, t.album_name, t.duration,
           l.instrumental, l.word_sync, l.body
    FROM first t JOIN lrclib_lyrics l ON l.id = t.lyrics_id";

const BY_ID: &str = "
    SELECT t.id, t.name, t.artist_name, t.album_name, t.duration,
           l.instrumental, l.word_sync, l.body
    FROM lrclib_track t JOIN lrclib_lyrics l ON l.id = t.lyrics_id
    WHERE t.id = $1";

/// `$1` is every word asked for, `$2` to `$4` the title, artist and album when asked for apart.
/// `cut` tells that the words are so common that better answers may have been left out.
/// Famous songs are there hundreds of times, and callers choose by length: each length comes once,
/// the most frequent first.
const SEARCH: &str = "
    WITH copies AS MATERIALIZED (
        SELECT * FROM lrclib_track
        WHERE $2::text IS NOT NULL AND $3::text IS NOT NULL
          AND lrclib_signature(name, artist_name) = lrclib_signature($2, $3)
        LIMIT 4000
    ), found AS MATERIALIZED (
        SELECT * FROM copies
        UNION
        (SELECT * FROM lrclib_track
         WHERE (SELECT count(DISTINCT round(duration)) FROM copies) < 10
           AND lrclib_words(name || ' ' || artist_name || ' ' || album_name) @> lrclib_words($1)
         LIMIT 200)
    ), matching AS MATERIALIZED (
        SELECT found.*, lrclib_key(name) AS title, lrclib_key(artist_name) AS artist
        FROM found
        WHERE ($3::text IS NULL OR lrclib_words(artist_name) @> lrclib_words($3))
          AND ($4::text IS NULL
               OR strpos(' ' || lrclib_key(album_name) || ' ',
                         ' ' || lrclib_key($4) || ' ') > 0)
    ), ranked AS (
        SELECT id, lyrics_id, name, artist_name, album_name, duration,
               ($2::text IS NOT NULL AND title = lrclib_key($2))::int
                   + ($3::text IS NOT NULL AND artist = lrclib_key($3))::int AS exact,
               count(*) OVER same AS copies,
               row_number() OVER (same ORDER BY id) AS nth
        FROM matching
        WHERE $2::text IS NULL
           OR strpos(' ' || title || ' ', ' ' || lrclib_key($2) || ' ') > 0
        WINDOW same AS (PARTITION BY title, artist, round(duration))
    ), best AS MATERIALIZED (
        SELECT *, length(name) + length(artist_name) + length(album_name) AS letters
        FROM ranked WHERE nth = 1
        ORDER BY exact DESC, copies DESC, letters, id
        LIMIT 20
    )
    SELECT id, lyrics_id, name, artist_name, album_name, duration,
           (SELECT count(*) FROM found) >= 200 AND NOT EXISTS (SELECT FROM copies) AS cut
    FROM best
    ORDER BY exact DESC, copies DESC, letters, id";

const LYRICS: &str = "
    SELECT id, instrumental, word_sync, body FROM lrclib_lyrics WHERE id = ANY($1)";
/// Each text is two moves of the disk. Asked for side by side, the disks take them side by side.
const LYRICS_PER_QUERY: usize = 5;

#[derive(Debug, Default)]
pub struct Question<'a> {
    pub words: Option<&'a str>,
    pub track: Option<&'a str>,
    pub artist: Option<&'a str>,
    pub album: Option<&'a str>,
    pub duration: Option<f64>,
}

fn record(row: &PgRow, lyrics: &PgRow) -> anyhow::Result<Value> {
    let [plain, synced] = unpack(lyrics.try_get("body")?)?;
    let name: String = row.try_get("name")?;
    Ok(json!({
        "id": row.try_get::<i64, _>("id")?,
        "name": name,
        "trackName": name,
        "artistName": row.try_get::<String, _>("artist_name")?,
        "albumName": row.try_get::<String, _>("album_name")?,
        "duration": row.try_get::<Option<f64>, _>("duration")?,
        "instrumental": lyrics.try_get::<bool, _>("instrumental")?,
        "hasWordSync": lyrics.try_get::<bool, _>("word_sync")?,
        "plainLyrics": plain,
        "syncedLyrics": synced,
        "lyricsfile": null,
    }))
}

async fn session(pool: &PgPool) -> Result<Transaction<'static, Postgres>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query(TIME_LIMIT).execute(&mut *tx).await?;
    Ok(tx)
}

pub async fn by_id(pool: &PgPool, id: i64) -> anyhow::Result<Option<Value>> {
    let mut tx = session(pool).await?;
    sqlx::query(BY_ID)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .as_ref()
        .map(|row| record(row, row))
        .transpose()
}

pub async fn by_signature(pool: &PgPool, asked: &Question<'_>) -> anyhow::Result<Option<Value>> {
    let mut tx = session(pool).await?;
    let row = sqlx::query(BY_SIGNATURE)
        .bind(asked.track)
        .bind(asked.artist)
        .bind(asked.album)
        .bind(asked.duration)
        .fetch_optional(&mut *tx)
        .await?;
    row.as_ref().map(|row| record(row, row)).transpose()
}

/// The records, and whether they are surely the best ones.
pub async fn search(pool: &PgPool, asked: &Question<'_>) -> anyhow::Result<(Vec<Value>, bool)> {
    let words = asked.words.map_or_else(
        || [asked.track, asked.artist, asked.album].map(Option::unwrap_or_default).join(" "),
        str::to_string,
    );
    if !words.chars().any(char::is_alphanumeric) {
        return Ok((Vec::new(), true));
    }
    let mut tx = session(pool).await?;
    // Without this the planner may read the whole track list for a word it knows is common.
    sqlx::query("SET LOCAL enable_seqscan = off").execute(&mut *tx).await?;
    let rows = sqlx::query(SEARCH)
        .bind(words)
        .bind(asked.track)
        .bind(asked.artist)
        .bind(asked.album)
        .fetch_all(&mut *tx)
        .await?;
    drop(tx);
    let cut = rows.first().is_some_and(|row| row.try_get("cut").unwrap_or(false));
    let ids = rows.iter().map(|row| row.try_get("lyrics_id")).collect::<Result<Vec<i64>, _>>()?;
    let queries =
        ids.chunks(LYRICS_PER_QUERY).map(|ids| sqlx::query(LYRICS).bind(ids).fetch_all(pool));
    let mut lyrics = HashMap::new();
    for row in try_join_all(queries).await?.into_iter().flatten() {
        lyrics.insert(row.try_get::<i64, _>("id")?, row);
    }
    let found = rows
        .iter()
        .zip(&ids)
        .filter_map(|(row, id)| Some(record(row, lyrics.get(id)?)))
        .collect::<anyhow::Result<_>>()?;
    Ok((found, !cut))
}
