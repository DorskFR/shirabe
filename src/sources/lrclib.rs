//! LRCLIB: a local copy of every track's current lyrics, filled from the public database dump.
//!
//! The dump is a gzipped SQLite file, over 130 GiB unpacked and growing. It is never stored: the
//! rows are read while it downloads and only tracks with lyrics are kept. LRCLIB publishes a full
//! dump about once a month and nothing smaller, so a run first looks for a newer one, then writes
//! only the lyrics that are not here yet. The track list is replaced in one step.

use std::io::Read;
use std::time::{Duration, Instant};

use anyhow::{Context, bail, ensure};
use async_trait::async_trait;
use axum::body::Bytes;
use futures_util::{StreamExt, TryStreamExt};
use reqwest::header::{ETAG, IF_RANGE, RANGE};
use serde::Deserialize;
use serde_json::json;
use sqlx::postgres::PgPoolCopyExt;
use sqlx::{AssertSqlSafe, Connection, PgConnection, PgPool};
use tokio::sync::mpsc;

use super::sqlite_stream::{Row, Rows, Value};
use super::{IngestMode, RefreshCtx, RefreshReport, Source, SourceHealth};
use crate::config::Config;
use crate::telemetry::client::TracedSend;

const TRACK_COLUMNS: usize = 11;
const LYRICS_COLUMNS: usize = 13;
const TRACK_BATCH_BYTES: usize = 1 << 20;
const LYRICS_BATCH_ROWS: usize = 4000;
/// A batch that takes longer to write means busy disks: the import then rests as long as it wrote.
const BUSY: Duration = Duration::from_millis(400);
const ENCODERS: usize = 3;
const MAX_RETRIES: u32 = 20;
const MAX_TRIES: i32 = 3;

const COPY_LYRICS: &str =
    "COPY lrclib_lyrics (id, instrumental, word_sync, body) FROM STDIN (FORMAT binary)";

/// Index name and definition. The new track list gets them under a `_new` name.
const TRACK_INDEXES: &[(&str, &str)] = &[
    ("lrclib_track_pkey", "UNIQUE INDEX <name> ON <table> (id)"),
    (
        "lrclib_track_signature_idx",
        "INDEX <name> ON <table> (lrclib_signature(name, artist_name), duration)",
    ),
    (
        "lrclib_track_words_idx",
        "INDEX <name> ON <table> USING gin \
         (lrclib_words(name || ' ' || artist_name || ' ' || album_name)) WITH (fastupdate = off)",
    ),
];

pub struct LrclibSource {
    pool: Option<PgPool>,
    config: Config,
}

impl LrclibSource {
    pub const ID: &'static str = "lrclib";

    #[must_use]
    pub const fn new(pool: Option<PgPool>, config: Config) -> Self {
        Self { pool, config }
    }
}

#[derive(Deserialize)]
struct DumpList {
    objects: Vec<Dump>,
}

#[derive(Deserialize)]
struct Dump {
    key: String,
}

/// The newest "classic" dump: the full edition only adds LRCLIB's own copy of the same lyrics.
fn newest(list: DumpList) -> Option<String> {
    list.objects
        .into_iter()
        .map(|dump| dump.key)
        .filter(|key| {
            key.strip_prefix("lrclib-db-dump-classic-")
                .and_then(|rest| rest.strip_suffix(".sqlite3.gz"))
                .is_some_and(|stamp| stamp.bytes().all(|b| b.is_ascii_alphanumeric()))
        })
        .max()
}

/// The chunks of a download, as a blocking reader.
struct Chunks {
    from: mpsc::Receiver<anyhow::Result<Bytes>>,
    chunk: Bytes,
}

impl Read for Chunks {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        while self.chunk.is_empty() {
            match self.from.blocking_recv() {
                Some(chunk) => self.chunk = chunk.map_err(std::io::Error::other)?,
                None => return Ok(0),
            }
        }
        let size = out.len().min(self.chunk.len());
        out[..size].copy_from_slice(&self.chunk.split_to(size));
        Ok(size)
    }
}

/// Sends the file at `url` chunk by chunk and goes on where it was when the connection breaks.
async fn download(
    client: &reqwest::Client,
    url: &str,
    to: &mpsc::Sender<anyhow::Result<Bytes>>,
) -> anyhow::Result<()> {
    let mut at = 0_u64;
    let mut total = None;
    let mut etag = None;
    let mut failures = 0;
    loop {
        let mut request = client.get(url);
        if at > 0 {
            request = request.header(RANGE, format!("bytes={at}-"));
            if let Some(etag) = &etag {
                request = request.header(IF_RANGE, etag);
            }
        }
        let error = match request.send_traced().await.and_then(reqwest::Response::error_for_status)
        {
            Ok(response) => {
                ensure!(
                    at == 0 || response.status() == reqwest::StatusCode::PARTIAL_CONTENT,
                    "the dump changed during its download"
                );
                if at == 0 {
                    total = response.content_length();
                    etag = response.headers().get(ETAG).cloned();
                }
                let mut body = response.bytes_stream();
                loop {
                    match body.next().await {
                        Some(Ok(chunk)) => {
                            at += chunk.len() as u64;
                            failures = 0;
                            if to.send(Ok(chunk)).await.is_err() {
                                return Ok(());
                            }
                        }
                        Some(Err(e)) => break e.to_string(),
                        None if total.is_none_or(|total| at >= total) => return Ok(()),
                        None => break "the connection closed early".to_string(),
                    }
                }
            }
            Err(e) => e.without_url().to_string(),
        };
        failures += 1;
        if failures > MAX_RETRIES {
            bail!("download stopped at byte {at}: {error}");
        }
        tracing::warn!(at, failures, error, "lrclib dump download interrupted");
        tokio::time::sleep(Duration::from_secs(u64::from(failures.min(6)) * 5)).await;
    }
}

/// A set of row ids. LRCLIB numbers its rows without large gaps.
#[derive(Default)]
struct Ids {
    bits: Vec<u64>,
    len: u64,
}

impl Ids {
    fn insert(&mut self, id: i64) {
        let Ok(id) = usize::try_from(id) else { return };
        let word = id / 64;
        if word >= self.bits.len() {
            self.bits.resize(word + 1, 0);
        }
        let bit = 1 << (id % 64);
        self.len += u64::from(self.bits[word] & bit == 0);
        self.bits[word] |= bit;
    }

    fn remove(&mut self, id: i64) -> bool {
        let Ok(id) = usize::try_from(id) else { return false };
        let bit = 1 << (id % 64);
        let found = self.bits.get(id / 64).is_some_and(|word| word & bit != 0);
        if found {
            self.bits[id / 64] &= !bit;
            self.len -= 1;
        }
        found
    }

    fn contains(&self, id: i64) -> bool {
        usize::try_from(id)
            .is_ok_and(|id| self.bits.get(id / 64).is_some_and(|word| word >> (id % 64) & 1 == 1))
    }
}

struct Lyrics {
    id: i64,
    instrumental: bool,
    word_sync: bool,
    plain: Option<String>,
    synced: Option<String>,
}

enum Batch {
    /// COPY text lines.
    Tracks(Vec<u8>),
    Lyrics(Vec<Lyrics>),
}

fn copy_text(value: Option<String>, out: &mut Vec<u8>) {
    for byte in value.unwrap_or_default().bytes() {
        match byte {
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\t' | b'\n' | b'\r' | 0 => out.push(b' '),
            _ => out.push(byte),
        }
    }
}

/// `tracks`: id, name, name_lower, artist_name, artist_name_lower, album_name, album_name_lower,
/// duration, last_lyrics_id, created_at, updated_at.
fn track_line(mut row: Row, out: &mut Vec<u8>) -> Option<i64> {
    let lyrics_id = row.columns[8].as_int()?;
    let duration = row.columns[7].as_real().map_or_else(|| r"\N".to_string(), |d| d.to_string());
    let mut text = |i: usize| std::mem::replace(&mut row.columns[i], Value::Null).into_text();
    let (name, artist, album) = (text(1), text(3), text(5));
    out.extend_from_slice(format!("{}\t{lyrics_id}\t{duration}\t", row.id).as_bytes());
    copy_text(name, out);
    out.push(b'\t');
    copy_text(artist, out);
    out.push(b'\t');
    copy_text(album, out);
    out.push(b'\n');
    Some(lyrics_id)
}

/// `lyrics`: id, plain_lyrics, synced_lyrics, track_id, has_plain_lyrics, has_synced_lyrics,
/// instrumental, source, created_at, updated_at, lyricsfile, has_lyricsfile, has_word_sync.
fn lyrics_of(mut row: Row) -> Lyrics {
    let flag = |value: &Value| value.as_int() == Some(1);
    let (instrumental, word_sync) = (flag(&row.columns[6]), flag(&row.columns[12]));
    let mut text = |i: usize| std::mem::replace(&mut row.columns[i], Value::Null).into_text();
    let (plain, synced) = (text(1), text(2));
    Lyrics { id: row.id, instrumental, word_sync, plain, synced }
}

/// Reads the dump and sends the tracks, then the lyrics they point to that are not in `known`.
fn read_dump(
    input: impl Read,
    known: &Ids,
    to: &mpsc::Sender<Batch>,
) -> anyhow::Result<serde_json::Value> {
    let gunzip = flate2::read::MultiGzDecoder::new(std::io::BufReader::new(input));
    let mut rows = Rows::new(std::io::BufReader::with_capacity(1 << 20, gunzip), |_, columns| {
        columns == TRACK_COLUMNS || columns == LYRICS_COLUMNS
    })?;
    let mut wanted = Ids::default();
    let (mut tracks, mut lyrics) = (0_u64, 0_u64);
    let mut lines = Vec::with_capacity(TRACK_BATCH_BYTES + 4096);
    let mut batch = Vec::with_capacity(LYRICS_BATCH_ROWS);
    let mut in_lyrics = false;
    let send = |batch| to.blocking_send(batch).context("the database side stopped");
    while let Some(row) = rows.next_row()? {
        if row.columns.len() == TRACK_COLUMNS {
            ensure!(!in_lyrics, "the dump has tracks after lyrics");
            if let Some(lyrics_id) = track_line(row, &mut lines) {
                tracks += 1;
                if !known.contains(lyrics_id) {
                    wanted.insert(lyrics_id);
                }
            }
            if lines.len() >= TRACK_BATCH_BYTES {
                send(Batch::Tracks(std::mem::take(&mut lines)))?;
            }
            continue;
        }
        if !in_lyrics {
            in_lyrics = true;
            send(Batch::Tracks(std::mem::take(&mut lines)))?;
        }
        if wanted.remove(row.id) {
            lyrics += 1;
            batch.push(lyrics_of(row));
            if batch.len() >= LYRICS_BATCH_ROWS {
                send(Batch::Lyrics(std::mem::take(&mut batch)))?;
            }
        }
        if wanted.len == 0 {
            break;
        }
    }
    ensure!(tracks > 0 && in_lyrics, "the dump has no tracks or no lyrics");
    let missing = wanted.len;
    if missing + rows.lost() > 0 {
        tracing::warn!(missing, unreadable = rows.lost(), "lrclib: the dump is not complete");
    }
    ensure!(
        missing + rows.lost() <= tracks / 1000 + 1,
        "{missing} lyrics are missing from the dump, {} rows were unreadable",
        rows.lost()
    );
    send(Batch::Lyrics(batch))?;
    Ok(
        json!({ "tracks": tracks, "new_lyrics": lyrics, "missing_lyrics": missing, "unreadable_rows": rows.lost() }),
    )
}

/// `deflate` is reused: setting one up costs far more than compressing a song.
fn pack(
    deflate: &mut flate2::Compress,
    plain: Option<&str>,
    synced: Option<&str>,
) -> anyhow::Result<Vec<u8>> {
    let json = serde_json::to_vec(&[plain, synced])?;
    deflate.reset();
    // Room for text that doesn't shrink, so that one call always finishes.
    let mut out = Vec::with_capacity(json.len() + json.len() / 100 + 64);
    let status = deflate.compress_vec(&json, &mut out, flate2::FlushCompress::Finish)?;
    ensure!(status == flate2::Status::StreamEnd, "compressed lyrics did not fit");
    out.shrink_to_fit();
    Ok(out)
}

pub fn unpack(body: &[u8]) -> anyhow::Result<[Option<String>; 2]> {
    Ok(serde_json::from_reader(flate2::read::DeflateDecoder::new(body))?)
}

/// One complete binary COPY of a batch.
fn encode(batch: &[Lyrics]) -> anyhow::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(batch.len() * 1200);
    out.extend_from_slice(b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0");
    let mut deflate = flate2::Compress::new(flate2::Compression::default(), false);
    for lyrics in batch {
        let body = pack(&mut deflate, lyrics.plain.as_deref(), lyrics.synced.as_deref())?;
        out.extend_from_slice(&4_i16.to_be_bytes());
        out.extend_from_slice(&8_i32.to_be_bytes());
        out.extend_from_slice(&lyrics.id.to_be_bytes());
        for flag in [lyrics.instrumental, lyrics.word_sync] {
            out.extend_from_slice(&1_i32.to_be_bytes());
            out.push(u8::from(flag));
        }
        out.extend_from_slice(&i32::try_from(body.len())?.to_be_bytes());
        out.extend_from_slice(&body);
    }
    out.extend_from_slice(&(-1_i16).to_be_bytes());
    Ok(out)
}

/// The table is made in the transaction that fills it, so Postgres can skip its log and a later
/// vacuum, which would hold up the lyrics.
async fn load_tracks(
    conn: &mut PgConnection,
    batches: &mut mpsc::Receiver<Batch>,
) -> anyhow::Result<Option<Batch>> {
    let mut tx = conn.begin().await?;
    sqlx::raw_sql(
        "DROP TABLE IF EXISTS lrclib_track_load; CREATE TABLE lrclib_track_load (LIKE lrclib_track)
             WITH (autovacuum_enabled = false)",
    )
    .execute(&mut *tx)
    .await?;
    let mut copy = tx.copy_in_raw("COPY lrclib_track_load FROM STDIN (FREEZE)").await?;
    let next = loop {
        match batches.recv().await {
            Some(Batch::Tracks(lines)) => {
                copy.send(lines).await?;
            }
            next => break next,
        }
    };
    copy.finish().await?;
    if next.is_some() {
        tx.commit().await?;
    }
    Ok(next)
}

fn index_sql(definition: &str, name: &str, table: &str) -> String {
    format!("CREATE {}", definition.replace("<name>", name).replace("<table>", table))
}

/// Popular songs are there hundreds of times. Next to each other they are read at once; as they
/// come in the dump, each is one more move of the disk.
const SORT_TRACKS: &str = "
    SET work_mem = '256MB';
    DROP TABLE IF EXISTS lrclib_track_new;
    CREATE TABLE lrclib_track_new WITH (autovacuum_enabled = false) AS
        SELECT * FROM lrclib_track_load
        ORDER BY lrclib_key(artist_name) COLLATE \"C\", lrclib_key(name) COLLATE \"C\", duration;
    DROP TABLE lrclib_track_load";

/// Sorts and indexes the new track list, then puts it in the place of the old one.
async fn switch_tracks(conn: &mut PgConnection, dump: &str) -> anyhow::Result<()> {
    tracing::info!("lrclib: sorting the tracks");
    sqlx::raw_sql(SORT_TRACKS).execute(&mut *conn).await?;
    for (name, definition) in TRACK_INDEXES {
        tracing::info!(index = name, "lrclib: building index");
        let sql = index_sql(definition, &format!("{name}_new"), "lrclib_track_new");
        sqlx::query(AssertSqlSafe(sql)).execute(&mut *conn).await?;
    }
    sqlx::raw_sql("ANALYZE lrclib_track_new; ANALYZE lrclib_lyrics").execute(&mut *conn).await?;
    let mut tx = conn.begin().await?;
    sqlx::raw_sql(
        "DROP TABLE lrclib_track; ALTER TABLE lrclib_track_new RENAME TO lrclib_track;
         ALTER TABLE lrclib_track RESET (autovacuum_enabled)",
    )
    .execute(&mut *tx)
    .await?;
    for (name, _) in TRACK_INDEXES {
        sqlx::query(AssertSqlSafe(format!("ALTER INDEX {name}_new RENAME TO {name}")))
            .execute(&mut *tx)
            .await?;
    }
    sqlx::query("UPDATE lrclib_dump SET imported_at = now() WHERE name = $1")
        .bind(dump)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    sqlx::query(
        "DELETE FROM lrclib_lyrics l
         WHERE NOT EXISTS (SELECT FROM lrclib_track t WHERE t.lyrics_id = l.id)",
    )
    .execute(conn)
    .await?;
    Ok(())
}

async fn import(
    pool: &PgPool,
    client: &reqwest::Client,
    url: &str,
    dump: &str,
) -> anyhow::Result<serde_json::Value> {
    // Closed when dropped, which gives the lock back however the import ends.
    let mut conn = pool.acquire().await?.detach();
    let alone: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock(hashtext('lrclib import'))")
        .fetch_one(&mut conn)
        .await?;
    ensure!(alone, "another import is running");
    let tries: i32 = sqlx::query_scalar(
        "INSERT INTO lrclib_dump AS d (name, tries) VALUES ($1, 1)
         ON CONFLICT (name) DO UPDATE SET tries = least(d.tries, $2) + 1 RETURNING tries",
    )
    .bind(dump)
    .bind(MAX_TRIES)
    .fetch_one(&mut conn)
    .await?;
    ensure!(
        tries <= MAX_TRIES,
        "{dump} failed {MAX_TRIES} times; delete its row in lrclib_dump to try again"
    );
    let mut known = Ids::default();
    let mut ids = sqlx::query_scalar::<_, i64>("SELECT id FROM lrclib_lyrics").fetch(pool);
    while let Some(id) = ids.try_next().await? {
        known.insert(id);
    }
    drop(ids);
    tracing::info!(dump, known = known.len, "lrclib: reading the dump");

    let (chunks_in, chunks) = mpsc::channel(256);
    let (batches_in, mut batches) = mpsc::channel(4);
    let (client, url) = (client.clone(), url.to_string());
    let fetching = tokio::spawn(async move {
        if let Err(e) = download(&client, &url, &chunks_in).await {
            let _ = chunks_in.send(Err(e)).await;
        }
    });
    let reading = tokio::task::spawn_blocking(move || {
        read_dump(Chunks { from: chunks, chunk: Bytes::new() }, &known, &batches_in)
    });

    let first = load_tracks(&mut conn, &mut batches).await?;
    tracing::info!("lrclib: tracks are in, reading lyrics");
    let mut encoded = futures_util::stream::iter(first)
        .chain(futures_util::stream::poll_fn(move |cx| batches.poll_recv(cx)))
        .map(|batch| async move {
            let Batch::Lyrics(batch) = batch else { bail!("tracks after lyrics") };
            tokio::task::spawn_blocking(move || encode(&batch)).await?
        })
        .buffered(ENCODERS);
    let mut written = 0_u64;
    while let Some(batch) = encoded.next().await {
        // Someone who holds this lock pauses the import.
        sqlx::raw_sql(
            "SELECT pg_advisory_lock_shared(hashtext('lrclib pause'));
             SELECT pg_advisory_unlock_shared(hashtext('lrclib pause'))",
        )
        .execute(&mut conn)
        .await?;
        let started = Instant::now();
        let mut copy = pool.copy_in_raw(COPY_LYRICS).await?;
        copy.send(batch?).await?;
        let before = written;
        written += copy.finish().await?;
        let took = started.elapsed();
        if took > BUSY {
            tokio::time::sleep(took).await;
        }
        if before / 1_000_000 != written / 1_000_000 {
            tracing::info!(written, "lrclib: lyrics written");
        }
    }
    drop(encoded);
    let detail = reading.await??;
    fetching.abort();
    switch_tracks(&mut conn, dump).await?;
    Ok(detail)
}

#[async_trait]
impl Source for LrclibSource {
    fn id(&self) -> &str {
        Self::ID
    }

    fn ingest_mode(&self) -> IngestMode {
        IngestMode::BulkDump
    }

    #[tracing::instrument(skip_all, fields(sync.source = Self::ID))]
    async fn refresh(&self, _ctx: &RefreshCtx) -> RefreshReport {
        let Some(pool) = self.pool.as_ref() else {
            return RefreshReport::failed("LRCLIB_DATABASE_URL is not set");
        };
        match self.update(pool).await {
            Ok(report) => report,
            Err(e) => RefreshReport::failed(format!("lrclib sync failed: {e:#}")),
        }
    }

    async fn health(&self) -> SourceHealth {
        let (reachable, detail) = match self.pool.as_ref() {
            None => (false, "LRCLIB_DATABASE_URL is not set; lyrics come from lrclib.net".into()),
            Some(pool) => match latest(pool).await {
                Ok(Some(dump)) => (true, format!("serving {dump}")),
                Ok(None) => (true, "no dump imported yet".to_string()),
                Err(e) => (false, format!("lrclib library unreachable: {e}")),
            },
        };
        SourceHealth { source: Self::ID.to_string(), reachable, detail }
    }
}

async fn latest(pool: &PgPool) -> Result<Option<String>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT name FROM lrclib_dump WHERE imported_at IS NOT NULL
         ORDER BY imported_at DESC LIMIT 1",
    )
    .fetch_optional(pool)
    .await
}

impl LrclibSource {
    async fn update(&self, pool: &PgPool) -> anyhow::Result<RefreshReport> {
        let client = crate::http::client_builder()
            .user_agent(concat!("shirabe/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(Duration::from_secs(20))
            .read_timeout(Duration::from_secs(60))
            .build()?;
        let list = client.get(&self.config.lrclib_dump_index).send_traced().await?;
        let list: DumpList = serde_json::from_slice(&list.error_for_status()?.bytes().await?)
            .context("list of LRCLIB dumps")?;
        let dump = newest(list).context("LRCLIB lists no dump")?;
        if latest(pool).await?.as_deref() >= Some(dump.as_str()) {
            return Ok(RefreshReport::ok(format!("{dump} is still the newest dump"))
                .with_detail(json!({ "dump": dump })));
        }
        let url = format!("{}/{dump}", self.config.lrclib_dump_base.trim_end_matches('/'));
        let mut detail = import(pool, &client, &url, &dump).await?;
        detail["dump"] = json!(dump);
        Ok(RefreshReport::ok(format!("imported {dump}")).with_detail(detail))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_newest_classic_dump_is_chosen() {
        let list = |keys: &[&str]| DumpList {
            objects: keys.iter().map(|key| Dump { key: (*key).to_string() }).collect(),
        };
        let old = "lrclib-db-dump-classic-20261212T131152Z.sqlite3.gz";
        let new = "lrclib-db-dump-classic-20270102T000000Z.sqlite3.gz";
        let full = "lrclib-db-dump-20270203T000000Z.sqlite3.gz";
        assert_eq!(newest(list(&[new, full, old])).as_deref(), Some(new));
        assert_eq!(newest(list(&[full, "lrclib-db-dump-classic-../x.sqlite3.gz"])), None);
    }

    #[test]
    fn a_set_of_ids_counts_what_it_holds() {
        let mut ids = Ids::default();
        for id in [3, 200, 3, -1] {
            ids.insert(id);
        }
        assert_eq!(ids.len, 2);
        assert!(ids.contains(200) && !ids.contains(4) && !ids.contains(9999));
        assert!(ids.remove(3) && !ids.remove(3) && !ids.remove(9999));
        assert_eq!(ids.len, 1);
    }

    #[test]
    fn packed_lyrics_come_back_as_they_were() {
        let mut deflate = flate2::Compress::new(flate2::Compression::default(), false);
        let mut noise = 1_u32;
        let noise: String = std::iter::repeat_with(|| {
            noise = noise.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            char::from_u32(0x4e00 + (noise >> 16) % 20_000).unwrap()
        })
        .take(50_000)
        .collect();
        for text in ["", "夜に\n駆ける", &noise] {
            let body = pack(&mut deflate, Some(text), None).unwrap();
            assert_eq!(unpack(&body).unwrap(), [Some(text.to_string()), None]);
        }
    }
}
