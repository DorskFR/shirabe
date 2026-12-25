//! Read-only query layer against the MusicBrainz Postgres mirror (`musicbrainz`
//! schema). Uses sqlx runtime queries (no compile-time macros) so the build
//! never needs a live DB.

use std::collections::HashMap;

use sqlx::postgres::{PgArguments, PgRow};
use sqlx::{PgConnection, PgPool, Postgres, Row};
use uuid::Uuid;

use crate::date::{DateEvent, select_release_date};
use crate::models::{
    Alias, Artist, ArtistCredit, ArtistLookup, ArtistRef, Genre, Medium, Recording, RecordingRef,
    Relation, Release, ReleaseGroup, ReleaseGroupDetail, ReleaseGroupRelease, ReleaseStub, Tag,
    Track, UrlRelation, UrlResource,
};
use crate::queries;
use crate::search::{SessionKnobs, configure_search_session, set_statement_timeout};

/// Scale a pg_trgm similarity (0.0-1.0) into a MusicBrainz-style score (0-100).
///
/// `similarity()` returns Postgres `real` (FLOAT4), so the score is decoded as
/// `f32`; we widen to `f64` only for the arithmetic here.
fn to_score(similarity: f32) -> i32 {
    (f64::from(similarity) * 100.0).round().clamp(0.0, 100.0) as i32
}

/// `COUNT(*) OVER ()` total; 0 on an empty page, see [`total_past_the_end`].
fn total_from(rows: &[PgRow]) -> i64 {
    rows.first().and_then(|r| r.try_get("total").ok()).unwrap_or(0)
}

fn dedup_ids(mut ids: Vec<i32>) -> Vec<i32> {
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// One page of search results plus the total match count.
#[derive(Debug)]
pub struct SearchPage<T> {
    pub count: i64,
    pub items: Vec<T>,
    /// A step hit its `statement_timeout`: `items` may be missing matches, so
    /// the page says nothing about what the database holds.
    pub timed_out: bool,
}

struct BoundedRows {
    rows: Vec<PgRow>,
    timed_out: bool,
}

impl BoundedRows {
    /// Take the rows of a later step, keeping an earlier step's timeout.
    fn replace_with(&mut self, next: Self) {
        self.rows = next.rows;
        self.timed_out |= next.timed_out;
    }
}

/// Rows of `query`, or none when it hits the session `statement_timeout`
/// (SQLSTATE 57014): an over-broad search answers empty instead of failing.
async fn fetch_bounded(
    query: sqlx::query::Query<'_, Postgres, PgArguments>,
    conn: &mut PgConnection,
) -> Result<BoundedRows, sqlx::Error> {
    match query.fetch_all(conn).await {
        Ok(rows) => Ok(BoundedRows { rows, timed_out: false }),
        Err(e) if is_statement_timeout(&e) => {
            tracing::Span::current().record("search.timed_out", true);
            Ok(BoundedRows { rows: Vec::new(), timed_out: true })
        }
        Err(e) => Err(e),
    }
}

/// The total of a search whose page at `offset` came back empty, when that page is past the end:
/// `first` is the same search at offset 0, limit 1. `None` when the search matches nothing.
async fn total_past_the_end(
    first: sqlx::query::Query<'_, Postgres, PgArguments>,
    offset: i64,
    conn: &mut PgConnection,
) -> Result<Option<i64>, sqlx::Error> {
    if offset == 0 {
        return Ok(None);
    }
    let found = fetch_bounded(first, conn).await?;
    Ok(Some(total_from(&found.rows)).filter(|total| *total > 0))
}

fn is_statement_timeout(e: &sqlx::Error) -> bool {
    e.as_database_error().and_then(sqlx::error::DatabaseError::code).as_deref() == Some("57014")
}

/// Trigram fuzzy fallback for a search whose FTS primary matched nothing,
/// capped at [`SessionKnobs::fuzzy_timeout_ms`]. Skipped when `has_trigrams` says that
/// `text`, in the form `query` compares, has no trigrams to match.
#[tracing::instrument(skip_all, fields(search.timed_out = tracing::field::Empty), err(level = "info"))]
async fn fetch_fuzzy(
    text: &str,
    has_trigrams: &'static str,
    query: sqlx::query::Query<'_, Postgres, PgArguments>,
    conn: &mut PgConnection,
    knobs: SessionKnobs<'_>,
) -> Result<BoundedRows, sqlx::Error> {
    if !sqlx::query_scalar(has_trigrams).bind(text).fetch_one(&mut *conn).await? {
        return Ok(BoundedRows { rows: Vec::new(), timed_out: false });
    }
    set_statement_timeout(conn, knobs.fuzzy_timeout_ms()).await?;
    let rows = fetch_bounded(query, conn).await;
    set_statement_timeout(conn, knobs.statement_timeout_ms).await?;
    rows
}

/// Trigram cutoff for resolving a typo'd artist: the session's looser title
/// cutoff matches so many credits (anything with "the") that fetching them
/// takes seconds.
const CREDIT_SIMILARITY_THRESHOLD: f32 = 0.5;

/// The credit ids an artist-qualified search is scoped to: full-text matches,
/// else trigram matches under the fuzzy cap. `threshold` is the session's
/// trigram cutoff, restored afterwards. The flag reports a timed-out step.
#[tracing::instrument(skip_all, fields(credits.count = tracing::field::Empty, search.timed_out = tracing::field::Empty), err(level = "info"))]
async fn resolve_artist_credits(
    artist: &str,
    threshold: f64,
    knobs: SessionKnobs<'_>,
    conn: &mut PgConnection,
) -> Result<(Vec<i32>, bool), sqlx::Error> {
    let mut found =
        fetch_bounded(sqlx::query(queries::RESOLVE_ARTIST_CREDITS).bind(artist), conn).await?;
    if found.rows.is_empty() {
        sqlx::query("SELECT set_limit($1)")
            .bind(CREDIT_SIMILARITY_THRESHOLD)
            .execute(&mut *conn)
            .await?;
        let fuzzy = fetch_fuzzy(
            artist,
            queries::HAS_TRIGRAMS,
            sqlx::query(queries::RESOLVE_ARTIST_CREDITS_FUZZY).bind(artist),
            conn,
            knobs,
        )
        .await;
        sqlx::query("SELECT set_limit($1)").bind(threshold as f32).execute(&mut *conn).await?;
        found.replace_with(fuzzy?);
    }
    let ids: Vec<i32> = found.rows.iter().filter_map(|r| r.try_get("id").ok()).collect();
    tracing::Span::current().record("credits.count", ids.len());
    Ok((ids, found.timed_out))
}

/// The artist an artist-qualified search is scoped to. "Various Artists" has
/// too many releases to scope by; its searches stay title-first.
fn scoping_artist(artist: Option<&str>) -> Option<&str> {
    artist.map(str::trim).filter(|a| !a.is_empty() && !a.eq_ignore_ascii_case("various artists"))
}

// ── Batched (set-based) hydration ─────────────────────────
//
// SHIB-17: search hydration previously fanned out into O(rows) sequential
// round-trips (per-release date/status/comment/track-count/group/credit, and a
// deeply nested per-recording→per-release repeat for recording search). These
// `batch_*` helpers replace that fan-out with one `= ANY($1)` query per data
// kind, assembling the results in-memory keyed by id. Callers re-emit rows in
// the original rank order, so the JSON contract (including artist-credit
// position ordering) is unchanged.

/// Aliases for many artists at once, keyed by artist id, preserving `id ASC`
/// order within each artist (matches the per-row loader).
#[tracing::instrument(skip_all, fields(batch.size = artist_ids.len()), err(level = "info"))]
async fn batch_artist_aliases(
    pool: &PgPool,
    artist_ids: &[i32],
) -> Result<HashMap<i32, Vec<Alias>>, sqlx::Error> {
    let mut map: HashMap<i32, Vec<Alias>> = HashMap::new();
    if artist_ids.is_empty() {
        return Ok(map);
    }
    let rows = sqlx::query(queries::BATCH_ARTIST_ALIASES).bind(artist_ids).fetch_all(pool).await?;
    for r in rows {
        let aid: i32 = r.try_get("artist")?;
        map.entry(aid)
            .or_default()
            .push(Alias { name: r.get("name"), sort_name: r.try_get("sort_name").ok() });
    }
    Ok(map)
}

/// Ordered artist-credits for many `artist_credit` ids at once, keyed by
/// `artist_credit` id and preserving `position ASC` order within each credit.
/// When `with_aliases` is set, each artist's aliases are batched in one extra
/// query and attached (recording credits carry aliases per the contract).
#[tracing::instrument(skip_all, fields(batch.size = ac_ids.len(), with_aliases), err(level = "info"))]
async fn batch_artist_credits(
    pool: &PgPool,
    ac_ids: &[i32],
    with_aliases: bool,
) -> Result<HashMap<i32, Vec<ArtistCredit>>, sqlx::Error> {
    let mut map: HashMap<i32, Vec<ArtistCredit>> = HashMap::new();
    if ac_ids.is_empty() {
        return Ok(map);
    }
    let rows = sqlx::query(queries::BATCH_ARTIST_CREDITS).bind(ac_ids).fetch_all(pool).await?;

    let aliases_map = if with_aliases {
        let aids =
            dedup_ids(rows.iter().filter_map(|r| r.try_get::<i32, _>("artist_id").ok()).collect());
        batch_artist_aliases(pool, &aids).await?
    } else {
        HashMap::new()
    };

    for r in rows {
        let ac_id: i32 = r.try_get("ac_id")?;
        let artist_id: i32 = r.try_get("artist_id")?;
        let gid: Uuid = r.try_get("artist_gid")?;
        let aliases = if with_aliases {
            aliases_map.get(&artist_id).cloned().unwrap_or_default()
        } else {
            Vec::new()
        };
        map.entry(ac_id).or_default().push(ArtistCredit {
            name: r.try_get("credit_name")?,
            joinphrase: r.try_get("join_phrase")?,
            artist: ArtistRef { id: gid.to_string(), name: r.try_get("credit_name")?, aliases },
        });
    }
    Ok(map)
}

/// Release-groups for many rg ids at once, keyed by rg id.
#[tracing::instrument(skip_all, fields(batch.size = rg_ids.len()), err(level = "info"))]
async fn batch_release_groups(
    pool: &PgPool,
    rg_ids: &[i32],
) -> Result<HashMap<i32, ReleaseGroup>, sqlx::Error> {
    let mut map = HashMap::new();
    if rg_ids.is_empty() {
        return Ok(map);
    }
    let rows = sqlx::query(queries::BATCH_RELEASE_GROUPS).bind(rg_ids).fetch_all(pool).await?;
    for r in rows {
        let id: i32 = r.try_get("id")?;
        let gid: Uuid = r.get("gid");
        map.insert(
            id,
            ReleaseGroup { id: gid.to_string(), primary_type: r.try_get("primary_type").ok() },
        );
    }
    Ok(map)
}

/// Secondary-type names for many release groups at once, keyed by rg id.
#[tracing::instrument(skip_all, fields(batch.size = rg_ids.len()), err(level = "info"))]
async fn batch_release_group_secondary_types(
    pool: &PgPool,
    rg_ids: &[i32],
) -> Result<HashMap<i32, Vec<String>>, sqlx::Error> {
    let mut map: HashMap<i32, Vec<String>> = HashMap::new();
    if rg_ids.is_empty() {
        return Ok(map);
    }
    let rows = sqlx::query(queries::BATCH_RELEASE_GROUP_SECONDARY_TYPES)
        .bind(rg_ids)
        .fetch_all(pool)
        .await?;
    for r in rows {
        let rg: i32 = r.try_get("rg")?;
        map.entry(rg).or_default().push(r.get("name"));
    }
    Ok(map)
}

/// Collapsed release dates for many releases at once, keyed by release id.
/// Missing releases are simply absent (callers default to "").
#[tracing::instrument(skip_all, fields(batch.size = release_ids.len()), err(level = "info"))]
async fn batch_release_dates(
    pool: &PgPool,
    release_ids: &[i32],
) -> Result<HashMap<i32, String>, sqlx::Error> {
    let mut map = HashMap::new();
    if release_ids.is_empty() {
        return Ok(map);
    }
    let rows = sqlx::query(queries::BATCH_RELEASE_DATES).bind(release_ids).fetch_all(pool).await?;

    let mut events: HashMap<i32, Vec<DateEvent>> = HashMap::new();
    for r in rows {
        let rel: i32 = r.try_get("rel")?;
        events.entry(rel).or_default().push(DateEvent {
            year: r.try_get("y").ok(),
            month: r.try_get("m").ok(),
            day: r.try_get("d").ok(),
            is_xw: r.try_get("is_xw").unwrap_or(false),
        });
    }
    map.extend(collapse_dates(events));
    Ok(map)
}

fn collapse_dates(events: HashMap<i32, Vec<DateEvent>>) -> HashMap<i32, String> {
    events.into_iter().map(|(rel, evs)| (rel, select_release_date(&evs))).collect()
}

/// Release status names for many releases at once, keyed by release id (absent
/// when the release has no status → caller emits `None`).
#[tracing::instrument(skip_all, fields(batch.size = release_ids.len()), err(level = "info"))]
async fn batch_release_statuses(
    pool: &PgPool,
    release_ids: &[i32],
) -> Result<HashMap<i32, String>, sqlx::Error> {
    let mut map = HashMap::new();
    if release_ids.is_empty() {
        return Ok(map);
    }
    let rows =
        sqlx::query(queries::BATCH_RELEASE_STATUSES).bind(release_ids).fetch_all(pool).await?;
    for r in rows {
        let id: i32 = r.try_get("id")?;
        map.insert(id, r.get("name"));
    }
    Ok(map)
}

/// Non-empty release disambiguation comments for many releases at once.
#[tracing::instrument(skip_all, fields(batch.size = release_ids.len()), err(level = "info"))]
async fn batch_release_comments(
    pool: &PgPool,
    release_ids: &[i32],
) -> Result<HashMap<i32, String>, sqlx::Error> {
    let mut map = HashMap::new();
    if release_ids.is_empty() {
        return Ok(map);
    }
    let rows =
        sqlx::query(queries::BATCH_RELEASE_COMMENTS).bind(release_ids).fetch_all(pool).await?;
    for r in rows {
        let id: i32 = r.try_get("id")?;
        let c: String = r.get("comment");
        if !c.is_empty() {
            map.insert(id, c);
        }
    }
    Ok(map)
}

/// Summed medium track-counts for many releases at once (absent when 0).
#[tracing::instrument(skip_all, fields(batch.size = release_ids.len()), err(level = "info"))]
async fn batch_release_track_counts(
    pool: &PgPool,
    release_ids: &[i32],
) -> Result<HashMap<i32, u32>, sqlx::Error> {
    let mut map = HashMap::new();
    if release_ids.is_empty() {
        return Ok(map);
    }
    let rows =
        sqlx::query(queries::BATCH_RELEASE_TRACK_COUNTS).bind(release_ids).fetch_all(pool).await?;
    for r in rows {
        let rel: i32 = r.try_get("rel")?;
        let total: i64 = r.try_get("total")?;
        if total > 0 {
            map.insert(rel, total as u32);
        }
    }
    Ok(map)
}

/// Intermediate (Clone-able) media/track carriers so a release that appears
/// under several recordings can be materialised into fresh `Medium`/`Track`
/// model instances per occurrence without cloning the (non-Clone) model types.
#[derive(Clone)]
struct MediaData {
    id: i32,
    position: i32,
    track_count: i32,
    title: Option<String>,
    format: Option<String>,
    tracks: Vec<TrackData>,
}

#[derive(Clone)]
struct TrackData {
    track_gid: Uuid,
    track_name: String,
    position: i32,
    number: String,
    rec_gid: Uuid,
    rec_name: String,
    rec_length: Option<i32>,
    artist_credit: Vec<ArtistCredit>,
}

fn media_to_model(data: Vec<MediaData>) -> Vec<Medium> {
    data.into_iter()
        .map(|m| Medium {
            id: m.id.to_string(),
            position: m.position as u32,
            track_count: m.track_count as u32,
            title: m.title,
            format: m.format,
            tracks: m
                .tracks
                .into_iter()
                .map(|t| Track {
                    id: t.track_gid.to_string(),
                    title: t.track_name,
                    position: t.position as u32,
                    number: t.number,
                    recording: RecordingRef {
                        id: t.rec_gid.to_string(),
                        title: t.rec_name,
                        length: t.rec_length,
                    },
                    artist_credit: t.artist_credit,
                })
                .collect(),
        })
        .collect()
}

/// Recording search media keyed by `(recording, release)`: only the media that
/// hold the recording, each with only its track(s).
#[tracing::instrument(skip_all, fields(batch.size = recording_ids.len()), err(level = "info"))]
async fn batch_recording_media(
    pool: &PgPool,
    recording_ids: &[i32],
) -> Result<HashMap<(i32, i32), Vec<MediaData>>, sqlx::Error> {
    let mut map: HashMap<(i32, i32), Vec<MediaData>> = HashMap::new();
    if recording_ids.is_empty() {
        return Ok(map);
    }
    let rows =
        sqlx::query(queries::BATCH_RECORDING_MEDIA).bind(recording_ids).fetch_all(pool).await?;
    let ac_ids =
        dedup_ids(rows.iter().filter_map(|r| r.try_get::<i32, _>("track_ac").ok()).collect());
    let ac_map = batch_artist_credits(pool, &ac_ids, false).await?;

    for r in rows {
        let key = (r.try_get::<i32, _>("rec")?, r.try_get::<i32, _>("rel")?);
        let mid: i32 = r.try_get("id")?;
        let track_ac: Option<i32> = r.try_get("track_ac").ok();
        let track = TrackData {
            track_gid: r.try_get("track_gid")?,
            track_name: r.try_get("track_name")?,
            position: r.try_get("track_position")?,
            number: r.try_get("number")?,
            rec_gid: r.try_get("rec_gid")?,
            rec_name: r.try_get("rec_name")?,
            rec_length: r.try_get("rec_length").ok(),
            artist_credit: track_ac.and_then(|ac| ac_map.get(&ac).cloned()).unwrap_or_default(),
        };
        let media = map.entry(key).or_default();
        match media.last_mut() {
            Some(medium) if medium.id == mid => medium.tracks.push(track),
            _ => media.push(MediaData {
                id: mid,
                position: r.try_get("position")?,
                track_count: r.try_get("track_count")?,
                title: r.try_get::<String, _>("title").ok().filter(|s| !s.is_empty()),
                format: r.try_get("format").ok(),
                tracks: vec![track],
            }),
        }
    }
    Ok(map)
}

// ── Artist search ─────────────────────────────────────────

/// `GET /ws/2/artist?query=<name>&inc=aliases`
///
/// Trigram-ranks artists by name / sort-name and attaches their aliases.
#[tracing::instrument(skip_all, fields(search.query = name, search.limit = limit, search.offset = offset), err(level = "info"))]
pub async fn search_artists(
    pool: &PgPool,
    name: &str,
    limit: i64,
    offset: i64,
    threshold: f64,
    knobs: SessionKnobs<'_>,
) -> Result<SearchPage<Artist>, sqlx::Error> {
    // SHIB-23: FTS + f_unaccent whole-word fast path across artist.name /
    // sort_name / artist_alias.name (3 UNION branches, de-duped by id with MAX
    // score so a name/sort_name/alias hit all compete). Accent-folded, so 'bjork'
    // matches 'Björk'. Trigram `%` fallback only when FTS matches nothing (typo'd /
    // partial query). SHIB-20: the alias branch keeps alias-only recall (localised
    // / alternate names), previously loaded per-row by FK but never searched.
    let mut conn = pool.acquire().await?;
    configure_search_session(&mut conn, threshold, knobs).await?;
    let mut timed_out = false;
    let page = |limit: i64, offset: i64| {
        sqlx::query(queries::SEARCH_ARTISTS).bind(name).bind(limit).bind(offset)
    };
    let mut rows = page(limit, offset).fetch_all(&mut *conn).await?;
    let past_end = if rows.is_empty() {
        total_past_the_end(page(1, 0), offset, &mut conn).await?
    } else {
        None
    };
    if rows.is_empty() && past_end.is_none() {
        BoundedRows { rows, timed_out } = fetch_fuzzy(
            name,
            queries::HAS_TRIGRAMS,
            sqlx::query(queries::SEARCH_ARTISTS_FUZZY).bind(name).bind(limit).bind(offset),
            &mut conn,
            knobs,
        )
        .await?;
    }
    drop(conn);
    let total = past_end.unwrap_or_else(|| total_from(&rows));

    // SHIB-17: batch all artists' aliases in one query instead of one per row.
    let ids: Vec<i32> = rows.iter().filter_map(|r| r.try_get::<i32, _>("id").ok()).collect();
    let mut aliases_map = batch_artist_aliases(pool, &ids).await?;

    let mut artists = Vec::with_capacity(rows.len());
    for row in rows {
        let id: i32 = row.try_get("id")?;
        let gid: Uuid = row.try_get("gid")?;
        let score: f32 = row.try_get("score")?;
        let aliases = aliases_map.remove(&id).unwrap_or_default();
        let comment: String = row.try_get("comment").unwrap_or_default();
        artists.push(Artist {
            id: gid.to_string(),
            name: row.try_get("name")?,
            score: Some(to_score(score)),
            aliases,
            disambiguation: if comment.is_empty() { None } else { Some(comment) },
            artist_type: row.try_get("type_name").ok(),
            country: row.try_get("country").ok(),
        });
    }
    Ok(SearchPage { count: total, items: artists, timed_out })
}

// ── Artist lookup ─────────────────────────────────────────

#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Default, Clone, Copy)]
pub struct ArtistIncludes {
    pub url_rels: bool,
    pub genres: bool,
    pub tags: bool,
    pub annotation: bool,
}

/// `GET /ws/2/artist/{mbid}[?inc=url-rels+genres+tags+annotation]`
#[tracing::instrument(skip_all, fields(mb.mbid = %gid), err(level = "info"))]
pub async fn lookup_artist(
    pool: &PgPool,
    gid: Uuid,
    inc: ArtistIncludes,
) -> Result<Option<ArtistLookup>, sqlx::Error> {
    let Some(row) = sqlx::query(queries::LOOKUP_ARTIST).bind(gid).fetch_optional(pool).await?
    else {
        return Ok(None);
    };

    let id: i32 = row.try_get("id")?;
    let comment: String = row.try_get("comment").unwrap_or_default();
    let relations =
        if inc.url_rels { load_artist_url_relations(pool, id).await? } else { Vec::new() };
    let genres = if inc.genres { Some(load_artist_genres(pool, id).await?) } else { None };
    let tags = if inc.tags { Some(load_artist_tags(pool, id).await?) } else { None };
    let annotation =
        if inc.annotation { Some(load_artist_annotation(pool, id).await?) } else { None };

    Ok(Some(ArtistLookup {
        id: row.try_get::<Uuid, _>("gid")?.to_string(),
        name: row.try_get("name")?,
        sort_name: row.try_get("sort_name")?,
        artist_type: row.try_get("type_name").ok(),
        disambiguation: if comment.is_empty() { None } else { Some(comment) },
        relations,
        genres,
        tags,
        annotation,
    }))
}

/// artist-url relations (`l_artist_url`) for an artist lookup. Maps
/// `link_type.name` to the ws/2 relation `type` and `url.url` to
/// `relation.url.resource`.
async fn load_artist_url_relations(
    pool: &PgPool,
    artist_id: i32,
) -> Result<Vec<UrlRelation>, sqlx::Error> {
    let rows =
        sqlx::query(queries::LOAD_ARTIST_URL_RELATIONS).bind(artist_id).fetch_all(pool).await?;

    Ok(rows
        .into_iter()
        .map(|r| UrlRelation {
            rel_type: r.get("rel_type"),
            direction: r.get("direction"),
            url: UrlResource { resource: r.get("resource") },
        })
        .collect())
}

async fn load_artist_genres(pool: &PgPool, artist_id: i32) -> Result<Vec<Genre>, sqlx::Error> {
    let rows = sqlx::query(queries::LOAD_ARTIST_GENRES).bind(artist_id).fetch_all(pool).await?;
    rows.into_iter()
        .map(|r| {
            let gid: Uuid = r.try_get("gid")?;
            Ok(Genre { id: gid.to_string(), name: r.try_get("name")?, count: r.try_get("count")? })
        })
        .collect()
}

async fn load_artist_tags(pool: &PgPool, artist_id: i32) -> Result<Vec<Tag>, sqlx::Error> {
    let rows = sqlx::query(queries::LOAD_ARTIST_TAGS).bind(artist_id).fetch_all(pool).await?;
    rows.into_iter()
        .map(|r| Ok(Tag { name: r.try_get("name")?, count: r.try_get("count")? }))
        .collect()
}

async fn load_artist_annotation(
    pool: &PgPool,
    artist_id: i32,
) -> Result<Option<String>, sqlx::Error> {
    let row =
        sqlx::query(queries::LOAD_ARTIST_ANNOTATION).bind(artist_id).fetch_optional(pool).await?;
    Ok(row.and_then(|r| r.try_get::<Option<String>, _>("text").ok().flatten()))
}

async fn load_artist_aliases(pool: &PgPool, artist_id: i32) -> Result<Vec<Alias>, sqlx::Error> {
    let rows = sqlx::query(queries::LOAD_ARTIST_ALIASES).bind(artist_id).fetch_all(pool).await?;
    Ok(rows
        .into_iter()
        .map(|r| Alias { name: r.get("name"), sort_name: r.try_get("sort_name").ok() })
        .collect())
}

// ── Artist credits ────────────────────────────────────────

/// Load the ordered artist-credit for one `artist_credit` id, optionally with
/// each artist's aliases (recording credits include aliases per the contract).
async fn load_artist_credit(
    pool: &PgPool,
    artist_credit_id: i32,
    with_aliases: bool,
) -> Result<Vec<ArtistCredit>, sqlx::Error> {
    let rows =
        sqlx::query(queries::LOAD_ARTIST_CREDIT).bind(artist_credit_id).fetch_all(pool).await?;

    let mut credits = Vec::with_capacity(rows.len());
    for row in rows {
        let artist_id: i32 = row.try_get("artist_id")?;
        let gid: Uuid = row.try_get("artist_gid")?;
        let aliases =
            if with_aliases { load_artist_aliases(pool, artist_id).await? } else { Vec::new() };
        credits.push(ArtistCredit {
            name: row.try_get("credit_name")?,
            joinphrase: row.try_get("join_phrase")?,
            artist: ArtistRef { id: gid.to_string(), name: row.try_get("credit_name")?, aliases },
        });
    }
    Ok(credits)
}

/// The release group a release belongs to.
pub async fn release_group_of(pool: &PgPool, release: Uuid) -> Result<Option<Uuid>, sqlx::Error> {
    sqlx::query_scalar(queries::RELEASE_GROUP_OF).bind(release).fetch_optional(pool).await
}

// ── Release dates ─────────────────────────────────────────

/// Gather all date events for a release across `release_country` and
/// `release_unknown_country`, then collapse to one MB partial date string.
async fn release_date(pool: &PgPool, release_id: i32) -> Result<String, sqlx::Error> {
    let rows = sqlx::query(queries::RELEASE_DATE).bind(release_id).fetch_all(pool).await?;

    let events: Vec<DateEvent> = rows
        .into_iter()
        .map(|r| DateEvent {
            year: r.try_get("y").ok(),
            month: r.try_get("m").ok(),
            day: r.try_get("d").ok(),
            is_xw: r.try_get("is_xw").unwrap_or(false),
        })
        .collect();
    Ok(select_release_date(&events))
}

// ── Release search ────────────────────────────────────────

#[derive(Debug, Default, Clone, Copy)]
pub struct ReleaseFilters<'a> {
    pub artist: Option<&'a str>,
    pub year: Option<&'a str>,
    pub primary_type: Option<&'a str>,
    pub status: Option<&'a str>,
}

/// `GET /ws/2/release?query=release:(..) AND artist:(..) [AND date:(YYYY*)]`
#[tracing::instrument(skip_all, fields(search.query = title, search.artist = filters.artist.unwrap_or_default(), search.limit = limit, search.offset = offset, search.timed_out = tracing::field::Empty), err(level = "info"))]
pub async fn search_releases(
    pool: &PgPool,
    title: &str,
    filters: ReleaseFilters<'_>,
    limit: i64,
    offset: i64,
    threshold: f64,
    knobs: SessionKnobs<'_>,
) -> Result<SearchPage<Release>, sqlx::Error> {
    // SHIB-22: FTS whole-word fast path (0.4ms warm vs ~350ms for the trigram `%`
    // scan), ranked by similarity() with an optional artist-credit similarity bonus
    // so title stays the dominant signal; trigram `%` fallback only when FTS matches
    // nothing (typo'd / partial query).
    let mut conn = pool.acquire().await?;
    configure_search_session(&mut conn, threshold, knobs).await?;
    let year_i32 = filters.year.and_then(|y| y.parse::<i32>().ok());
    let mut past_end = None;
    let BoundedRows { rows, timed_out } = if let Some(artist) = scoping_artist(filters.artist) {
        let (credits, credits_timed_out) =
            resolve_artist_credits(artist, threshold, knobs, &mut conn).await?;
        let scoped = |sql, limit: i64, offset: i64| {
            sqlx::query(sql)
                .bind(title)
                .bind(artist)
                .bind(year_i32)
                .bind(limit)
                .bind(filters.primary_type)
                .bind(filters.status)
                .bind(offset)
                .bind(&credits)
        };
        let mut found = BoundedRows { rows: Vec::new(), timed_out: credits_timed_out };
        if !credits.is_empty() {
            found.replace_with(
                fetch_bounded(scoped(queries::SEARCH_RELEASES_BY_ARTIST, limit, offset), &mut conn)
                    .await?,
            );
            if found.rows.is_empty() {
                let first = scoped(queries::SEARCH_RELEASES_BY_ARTIST, 1, 0);
                past_end = total_past_the_end(first, offset, &mut conn).await?;
            }
            if found.rows.is_empty() && past_end.is_none() {
                let fuzzy = scoped(queries::SEARCH_RELEASES_BY_ARTIST_FUZZY, limit, offset);
                found.replace_with(
                    fetch_fuzzy(title, queries::HAS_TRIGRAMS_UNACCENTED, fuzzy, &mut conn, knobs)
                        .await?,
                );
            }
        }
        found
    } else {
        let page = |sql, limit: i64, offset: i64| {
            sqlx::query(sql)
                .bind(title)
                .bind(filters.artist)
                .bind(year_i32)
                .bind(limit)
                .bind(filters.primary_type)
                .bind(filters.status)
                .bind(offset)
        };
        let mut found =
            fetch_bounded(page(queries::SEARCH_RELEASES, limit, offset), &mut conn).await?;
        if found.rows.is_empty() {
            let first = page(queries::SEARCH_RELEASES, 1, 0);
            past_end = total_past_the_end(first, offset, &mut conn).await?;
        }
        if found.rows.is_empty() && past_end.is_none() {
            let fuzzy = page(queries::SEARCH_RELEASES_FUZZY, limit, offset);
            found.replace_with(
                fetch_fuzzy(title, queries::HAS_TRIGRAMS, fuzzy, &mut conn, knobs).await?,
            );
        }
        found
    };
    drop(conn);
    let count = past_end.unwrap_or_else(|| total_from(&rows));
    let items = hydrate_release_search_rows(pool, rows).await?;
    Ok(SearchPage { count, items, timed_out })
}

/// `GET /ws/2/release?query=arid:{mbid} [AND primarytype:.. AND status:..]`
#[tracing::instrument(skip_all, fields(mb.artist_mbid = %artist_gid, search.limit = limit, search.offset = offset), err(level = "info"))]
pub async fn browse_releases_by_artist(
    pool: &PgPool,
    artist_gid: Uuid,
    primary_type: Option<&str>,
    status: Option<&str>,
    limit: i64,
    offset: i64,
) -> Result<(i64, Vec<Release>), sqlx::Error> {
    let page = |limit: i64, offset: i64| {
        sqlx::query(queries::BROWSE_RELEASES_BY_ARTIST)
            .bind(artist_gid)
            .bind(primary_type)
            .bind(status)
            .bind(limit)
            .bind(offset)
    };
    let rows = page(limit, offset).fetch_all(pool).await?;
    let total = if rows.is_empty() && offset > 0 {
        total_from(&page(1, 0).fetch_all(pool).await?)
    } else {
        total_from(&rows)
    };
    Ok((total, hydrate_release_search_rows(pool, rows).await?))
}

struct ReleaseMaps {
    artist_credits: HashMap<i32, Vec<ArtistCredit>>,
    release_groups: HashMap<i32, ReleaseGroup>,
    dates: HashMap<i32, String>,
    statuses: HashMap<i32, String>,
    comments: HashMap<i32, String>,
    track_counts: HashMap<i32, u32>,
}

struct ReleaseSeed {
    id: i32,
    gid: Uuid,
    title: String,
    score: Option<i32>,
    artist_credit_id: i32,
    release_group_id: Option<i32>,
}

fn assemble_release(seed: ReleaseSeed, media: Vec<Medium>, maps: &ReleaseMaps) -> Release {
    // The batched total, since recording search carries only the matched media.
    let track_count = maps
        .track_counts
        .get(&seed.id)
        .copied()
        .or_else(|| (!media.is_empty()).then(|| media.iter().map(|m| m.track_count).sum()));
    Release {
        id: seed.gid.to_string(),
        title: seed.title,
        date: maps.dates.get(&seed.id).cloned().unwrap_or_default(),
        score: seed.score,
        status: maps.statuses.get(&seed.id).cloned(),
        disambiguation: maps.comments.get(&seed.id).cloned(),
        artist_credit: maps.artist_credits.get(&seed.artist_credit_id).cloned().unwrap_or_default(),
        track_count,
        release_group: seed.release_group_id.and_then(|r| maps.release_groups.get(&r).cloned()),
        media,
        relations: Vec::new(),
    }
}

#[tracing::instrument(skip_all, fields(batch.size = rows.len()), err(level = "info"))]
async fn hydrate_release_search_rows(
    pool: &PgPool,
    rows: Vec<PgRow>,
) -> Result<Vec<Release>, sqlx::Error> {
    // SHIB-17: collect keys across all rows and batch every per-release load into
    // one set-based query each (credits, groups, dates, statuses, comments,
    // track-counts) rather than ~6 round-trips per row. Rows are then re-emitted
    // in rank order from the in-memory maps.
    let release_ids: Vec<i32> =
        rows.iter().filter_map(|r| r.try_get::<i32, _>("id").ok()).collect();
    let ac_ids: Vec<i32> =
        rows.iter().filter_map(|r| r.try_get::<i32, _>("artist_credit").ok()).collect();
    let rg_ids: Vec<i32> =
        rows.iter().filter_map(|r| r.try_get::<i32, _>("release_group").ok()).collect();

    let maps = ReleaseMaps {
        artist_credits: batch_artist_credits(pool, &ac_ids, false).await?,
        release_groups: batch_release_groups(pool, &rg_ids).await?,
        dates: batch_release_dates(pool, &release_ids).await?,
        statuses: batch_release_statuses(pool, &release_ids).await?,
        comments: batch_release_comments(pool, &release_ids).await?,
        track_counts: batch_release_track_counts(pool, &release_ids).await?,
    };

    let mut releases = Vec::with_capacity(rows.len());
    for row in rows {
        let title_score: f32 = row.try_get("title_score")?;
        let seed = ReleaseSeed {
            id: row.try_get("id")?,
            gid: row.try_get("gid")?,
            title: row.try_get("name")?,
            score: Some(to_score(title_score)),
            artist_credit_id: row.try_get("artist_credit")?,
            release_group_id: row.try_get("release_group").ok(),
        };
        releases.push(assemble_release(seed, Vec::new(), &maps));
    }
    Ok(releases)
}

async fn load_release_group(
    pool: &PgPool,
    rg_id: Option<i32>,
) -> Result<Option<ReleaseGroup>, sqlx::Error> {
    let Some(rg_id) = rg_id else { return Ok(None) };
    let row = sqlx::query(queries::LOAD_RELEASE_GROUP).bind(rg_id).fetch_optional(pool).await?;
    Ok(row.map(|r| {
        let gid: Uuid = r.get("gid");
        ReleaseGroup { id: gid.to_string(), primary_type: r.try_get("primary_type").ok() }
    }))
}

async fn load_release_status(
    pool: &PgPool,
    release_id: i32,
) -> Result<Option<String>, sqlx::Error> {
    let row =
        sqlx::query(queries::LOAD_RELEASE_STATUS).bind(release_id).fetch_optional(pool).await?;
    Ok(row.map(|r| r.get("name")))
}

async fn load_release_comment(
    pool: &PgPool,
    release_id: i32,
) -> Result<Option<String>, sqlx::Error> {
    let row =
        sqlx::query(queries::LOAD_RELEASE_COMMENT).bind(release_id).fetch_optional(pool).await?;
    Ok(row.and_then(|r| {
        let c: String = r.get("comment");
        if c.is_empty() { None } else { Some(c) }
    }))
}

// ── Release lookup (full) ─────────────────────────────────

/// `GET /ws/2/release/{mbid}?inc=...media+recordings+...rels`
#[tracing::instrument(skip_all, fields(mb.mbid = %gid), err(level = "info"))]
pub async fn lookup_release(pool: &PgPool, gid: Uuid) -> Result<Option<Release>, sqlx::Error> {
    let Some(row) = sqlx::query(queries::LOOKUP_RELEASE).bind(gid).fetch_optional(pool).await?
    else {
        return Ok(None);
    };

    let id: i32 = row.try_get("id")?;
    let artist_credit_id: i32 = row.try_get("artist_credit")?;
    let rg_id: Option<i32> = row.try_get("release_group").ok();

    let artist_credit = load_artist_credit(pool, artist_credit_id, false).await?;
    let release_group = load_release_group(pool, rg_id).await?;
    let date = release_date(pool, id).await?;
    let status = load_release_status(pool, id).await?;
    let disambiguation = load_release_comment(pool, id).await?;
    let media = load_media(pool, id).await?;
    let track_count = Some(media.iter().map(|m| m.track_count).sum()).filter(|c: &u32| *c > 0);
    let relations = load_release_relations(pool, id).await?;

    Ok(Some(Release {
        id: row.try_get::<Uuid, _>("gid")?.to_string(),
        title: row.try_get("name")?,
        date,
        score: None,
        status,
        disambiguation,
        artist_credit,
        track_count,
        release_group,
        media,
        relations,
    }))
}

/// Load all media (discs) for a release, ordered by position, each with tracks.
async fn load_media(pool: &PgPool, release_id: i32) -> Result<Vec<Medium>, sqlx::Error> {
    let rows = sqlx::query(queries::LOAD_MEDIA).bind(release_id).fetch_all(pool).await?;

    let mut media = Vec::with_capacity(rows.len());
    for row in rows {
        let medium_id: i32 = row.try_get("id")?;
        let position: i32 = row.try_get("position")?;
        let track_count: i32 = row.try_get("track_count")?;
        let title: Option<String> =
            row.try_get::<String, _>("title").ok().filter(|s| !s.is_empty());
        let tracks = load_tracks(pool, medium_id).await?;
        media.push(Medium {
            id: medium_id.to_string(),
            position: position as u32,
            track_count: track_count as u32,
            title,
            format: row.try_get("format").ok(),
            tracks,
        });
    }
    Ok(media)
}

/// Load tracks for one medium, ordered by position, with their recordings and
/// any track-level artist credit (for compilations).
async fn load_tracks(pool: &PgPool, medium_id: i32) -> Result<Vec<Track>, sqlx::Error> {
    let rows = sqlx::query(queries::LOAD_TRACKS).bind(medium_id).fetch_all(pool).await?;

    let mut tracks = Vec::with_capacity(rows.len());
    for row in rows {
        let track_gid: Uuid = row.try_get("track_gid")?;
        let rec_gid: Uuid = row.try_get("rec_gid")?;
        let position: i32 = row.try_get("position")?;
        let track_ac: Option<i32> = row.try_get("track_ac").ok();

        // Track-level credit is only meaningful when present; the consumer
        // treats it as optional (compilations).
        let artist_credit = match track_ac {
            Some(ac) => load_artist_credit(pool, ac, false).await?,
            None => Vec::new(),
        };

        tracks.push(Track {
            id: track_gid.to_string(),
            title: row.try_get("track_name")?,
            position: position as u32,
            number: row.try_get("number")?,
            recording: RecordingRef {
                id: rec_gid.to_string(),
                title: row.try_get("rec_name")?,
                length: row.try_get("rec_length").ok(),
            },
            artist_credit,
        });
    }
    Ok(tracks)
}

/// release-release relations (`l_release_release`) for a release lookup.
async fn load_release_relations(
    pool: &PgPool,
    release_id: i32,
) -> Result<Vec<Relation>, sqlx::Error> {
    let rows =
        sqlx::query(queries::LOAD_RELEASE_RELATIONS).bind(release_id).fetch_all(pool).await?;

    Ok(rows
        .into_iter()
        .map(|r| {
            let gid: Uuid = r.get("gid");
            Relation {
                direction: r.get("direction"),
                release: Some(ReleaseStub { id: gid.to_string(), title: r.get("name") }),
                recording: None,
            }
        })
        .collect())
}

// ── Release-group browse / lookup ─────────────────────────

fn first_release_date(row: &PgRow) -> String {
    DateEvent {
        year: row.try_get("y").ok(),
        month: row.try_get("m").ok(),
        day: row.try_get("d").ok(),
        is_xw: false,
    }
    .render()
}

#[tracing::instrument(skip_all, fields(batch.size = rows.len()), err(level = "info"))]
async fn hydrate_release_groups(
    pool: &PgPool,
    rows: Vec<PgRow>,
) -> Result<Vec<ReleaseGroupDetail>, sqlx::Error> {
    let rg_ids: Vec<i32> = rows.iter().filter_map(|r| r.try_get::<i32, _>("id").ok()).collect();
    let ac_ids: Vec<i32> =
        rows.iter().filter_map(|r| r.try_get::<i32, _>("artist_credit").ok()).collect();
    let ac_map = batch_artist_credits(pool, &ac_ids, false).await?;
    let mut st_map = batch_release_group_secondary_types(pool, &rg_ids).await?;

    let mut groups = Vec::with_capacity(rows.len());
    for row in rows {
        let id: i32 = row.try_get("id")?;
        let gid: Uuid = row.try_get("gid")?;
        let ac_id: i32 = row.try_get("artist_credit")?;
        groups.push(ReleaseGroupDetail {
            id: gid.to_string(),
            title: row.try_get("name")?,
            primary_type: row.try_get("primary_type").ok(),
            secondary_types: st_map.remove(&id).unwrap_or_default(),
            first_release_date: first_release_date(&row),
            disambiguation: row.try_get("comment").unwrap_or_default(),
            artist_credit: ac_map.get(&ac_id).cloned().unwrap_or_default(),
            genres: None,
            tags: None,
            releases: None,
        });
    }
    Ok(groups)
}

/// `GET /ws/2/release-group?artist={mbid}&limit=&offset=`
///
/// Returns `(total, page)`: the full count for the artist plus one stable page
/// ordered by first-release-date then gid.
#[tracing::instrument(skip_all, fields(mb.artist_mbid = %artist_gid, search.limit = limit, search.offset = offset), err(level = "info"))]
pub async fn browse_release_groups(
    pool: &PgPool,
    artist_gid: Uuid,
    limit: i64,
    offset: i64,
) -> Result<(i64, Vec<ReleaseGroupDetail>), sqlx::Error> {
    let total: i64 = sqlx::query(queries::BROWSE_RELEASE_GROUPS_COUNT)
        .bind(artist_gid)
        .fetch_one(pool)
        .await?
        .try_get("total")?;
    let rows = sqlx::query(queries::BROWSE_RELEASE_GROUPS)
        .bind(artist_gid)
        .bind(limit)
        .bind(offset)
        .fetch_all(pool)
        .await?;
    let groups = hydrate_release_groups(pool, rows).await?;
    Ok((total, groups))
}

#[derive(Debug, Default, Clone, Copy)]
pub struct ReleaseGroupIncludes {
    pub genres: bool,
    pub tags: bool,
}

/// `GET /ws/2/release-group/{mbid}?inc=artist-credits+releases[+genres+tags]`
#[tracing::instrument(skip_all, fields(mb.mbid = %gid), err(level = "info"))]
pub async fn lookup_release_group(
    pool: &PgPool,
    gid: Uuid,
    inc: ReleaseGroupIncludes,
) -> Result<Option<ReleaseGroupDetail>, sqlx::Error> {
    let Some(row) =
        sqlx::query(queries::LOOKUP_RELEASE_GROUP).bind(gid).fetch_optional(pool).await?
    else {
        return Ok(None);
    };
    let rg_id: i32 = row.try_get("id")?;
    let mut group = hydrate_release_groups(pool, vec![row]).await?.remove(0);
    group.genres =
        if inc.genres { Some(load_release_group_genres(pool, rg_id).await?) } else { None };
    group.tags = if inc.tags { Some(load_release_group_tags(pool, rg_id).await?) } else { None };
    group.releases = Some(load_release_group_releases(pool, rg_id).await?);
    Ok(Some(group))
}

async fn load_release_group_genres(pool: &PgPool, rg_id: i32) -> Result<Vec<Genre>, sqlx::Error> {
    let rows = sqlx::query(queries::LOAD_RELEASE_GROUP_GENRES).bind(rg_id).fetch_all(pool).await?;
    rows.into_iter()
        .map(|r| {
            let gid: Uuid = r.try_get("gid")?;
            Ok(Genre { id: gid.to_string(), name: r.try_get("name")?, count: r.try_get("count")? })
        })
        .collect()
}

async fn load_release_group_tags(pool: &PgPool, rg_id: i32) -> Result<Vec<Tag>, sqlx::Error> {
    let rows = sqlx::query(queries::LOAD_RELEASE_GROUP_TAGS).bind(rg_id).fetch_all(pool).await?;
    rows.into_iter()
        .map(|r| Ok(Tag { name: r.try_get("name")?, count: r.try_get("count")? }))
        .collect()
}

async fn load_release_group_releases(
    pool: &PgPool,
    rg_id: i32,
) -> Result<Vec<ReleaseGroupRelease>, sqlx::Error> {
    let rows =
        sqlx::query(queries::LOAD_RELEASE_GROUP_RELEASES).bind(rg_id).fetch_all(pool).await?;
    let release_ids: Vec<i32> =
        rows.iter().filter_map(|r| r.try_get::<i32, _>("id").ok()).collect();
    let date_map = batch_release_dates(pool, &release_ids).await?;

    let mut releases = Vec::with_capacity(rows.len());
    for r in rows {
        let id: i32 = r.try_get("id")?;
        let gid: Uuid = r.try_get("gid")?;
        releases.push(ReleaseGroupRelease {
            id: gid.to_string(),
            date: date_map.get(&id).cloned().unwrap_or_default(),
            status: r.try_get("status").ok(),
        });
    }
    Ok(releases)
}

// ── Recording search ──────────────────────────────────────

/// `GET /ws/2/recording?query=recording:".." AND artist:".."&inc=releases+...+media`
#[tracing::instrument(skip_all, fields(search.query = title, search.artist = artist.unwrap_or_default(), search.limit = limit, search.offset = offset, search.timed_out = tracing::field::Empty), err(level = "info"))]
pub async fn search_recordings(
    pool: &PgPool,
    title: &str,
    artist: Option<&str>,
    limit: i64,
    offset: i64,
    threshold: f64,
    knobs: SessionKnobs<'_>,
) -> Result<SearchPage<Recording>, sqlx::Error> {
    // SHIB-22: FTS whole-word fast path, ranked by similarity(); trigram `%`
    // fallback only when FTS matches nothing. Recording is 36M rows, where the old
    // trigram-`%`-primary scan timed out — FTS reduces the candidate set to the
    // handful of rows containing every query word before ranking.
    let mut conn = pool.acquire().await?;
    configure_search_session(&mut conn, threshold, knobs).await?;
    // Title-only recording searches get no trigram fallback: a `%` scan of the
    // recording table can run for minutes past its statement_timeout.
    let mut past_end = None;
    let BoundedRows { rows, timed_out } = if let Some(artist) = scoping_artist(artist) {
        let (credits, credits_timed_out) =
            resolve_artist_credits(artist, threshold, knobs, &mut conn).await?;
        let scoped = |sql, limit: i64, offset: i64| {
            sqlx::query(sql).bind(title).bind(artist).bind(limit).bind(offset).bind(&credits)
        };
        let mut found = BoundedRows { rows: Vec::new(), timed_out: credits_timed_out };
        if !credits.is_empty() {
            found.replace_with(
                fetch_bounded(
                    scoped(queries::SEARCH_RECORDINGS_BY_ARTIST, limit, offset),
                    &mut conn,
                )
                .await?,
            );
            if found.rows.is_empty() {
                let first = scoped(queries::SEARCH_RECORDINGS_BY_ARTIST, 1, 0);
                past_end = total_past_the_end(first, offset, &mut conn).await?;
            }
            if found.rows.is_empty() && past_end.is_none() {
                let fuzzy = scoped(queries::SEARCH_RECORDINGS_BY_ARTIST_FUZZY, limit, offset);
                found.replace_with(
                    fetch_fuzzy(title, queries::HAS_TRIGRAMS_UNACCENTED, fuzzy, &mut conn, knobs)
                        .await?,
                );
            }
        }
        found
    } else {
        let page = |limit: i64, offset: i64| {
            sqlx::query(queries::SEARCH_RECORDINGS)
                .bind(title)
                .bind(artist)
                .bind(limit)
                .bind(offset)
        };
        let found = fetch_bounded(page(limit, offset), &mut conn).await?;
        if found.rows.is_empty() {
            past_end = total_past_the_end(page(1, 0), offset, &mut conn).await?;
        }
        found
    };
    drop(conn);
    let total = past_end.unwrap_or_else(|| total_from(&rows));

    // SHIB-17: batch the artist-credits (with aliases) for every recording in one
    // query, and batch-hydrate the nested recording→releases fan-out (media +
    // tracks + release metadata) across ALL recordings at once instead of the
    // former per-recording-per-release N+1.
    let rec_ids: Vec<i32> = rows.iter().filter_map(|r| r.try_get::<i32, _>("id").ok()).collect();
    let ac_ids: Vec<i32> =
        rows.iter().filter_map(|r| r.try_get::<i32, _>("artist_credit").ok()).collect();
    let ac_map = batch_artist_credits(pool, &ac_ids, true).await?;
    // inc=releases+media: full release shapes incl. media/tracks.
    let mut releases_map = batch_recording_releases(pool, &rec_ids, true).await?;

    let mut recordings = Vec::with_capacity(rows.len());
    for row in rows {
        let rec_id: i32 = row.try_get("id")?;
        let gid: Uuid = row.try_get("gid")?;
        let title_score: f32 = row.try_get("title_score")?;
        let ac_id: i32 = row.try_get("artist_credit")?;

        let artist_credit = ac_map.get(&ac_id).cloned().unwrap_or_default();
        let releases = releases_map.remove(&rec_id).unwrap_or_default();

        recordings.push(Recording {
            id: gid.to_string(),
            title: row.try_get("name")?,
            length: row.try_get("length").ok(),
            score: Some(to_score(title_score)),
            artist_credit,
            releases,
        });
    }
    Ok(SearchPage { count: total, items: recordings, timed_out })
}

// ── Recording lookup ──────────────────────────────────────

/// `GET /ws/2/recording/{mbid}?inc=releases+artist-credits+aliases`
#[tracing::instrument(skip_all, fields(mb.mbid = %gid), err(level = "info"))]
pub async fn lookup_recording(pool: &PgPool, gid: Uuid) -> Result<Option<Recording>, sqlx::Error> {
    let Some(row) = sqlx::query(queries::LOOKUP_RECORDING).bind(gid).fetch_optional(pool).await?
    else {
        return Ok(None);
    };

    let rec_id: i32 = row.try_get("id")?;
    let ac_id: i32 = row.try_get("artist_credit")?;
    let artist_credit = load_artist_credit(pool, ac_id, true).await?;
    // Lookup does not request media; emit lightweight release shapes.
    let mut releases_map = batch_recording_releases(pool, &[rec_id], false).await?;
    let releases = releases_map.remove(&rec_id).unwrap_or_default();

    Ok(Some(Recording {
        id: row.try_get::<Uuid, _>("gid")?.to_string(),
        title: row.try_get("name")?,
        length: row.try_get("length").ok(),
        score: None,
        artist_credit,
        releases,
    }))
}

/// All releases that contain each of the given recordings (via medium/track),
/// keyed by recording id and ordered `r.id ASC` within each recording. When
/// `with_media` is set, each release carries its media/tracks (recording search
/// needs this).
///
/// SHIB-17: this batches the whole nested fan-out — one join query maps every
/// recording to its releases, then all distinct release ids across every
/// recording are hydrated with a fixed handful of set-based queries (credits,
/// groups, dates, statuses, comments, track-counts, and media/tracks when
/// requested). A release shared by several recordings is materialised into a
/// fresh `Release` per occurrence from the shared in-memory maps.
#[tracing::instrument(skip_all, fields(batch.size = recording_ids.len(), with_media), err(level = "info"))]
async fn batch_recording_releases(
    pool: &PgPool,
    recording_ids: &[i32],
    with_media: bool,
) -> Result<HashMap<i32, Vec<Release>>, sqlx::Error> {
    let mut result: HashMap<i32, Vec<Release>> = HashMap::new();
    if recording_ids.is_empty() {
        return Ok(result);
    }
    let rows =
        sqlx::query(queries::BATCH_RECORDING_RELEASES).bind(recording_ids).fetch_all(pool).await?;

    // Distinct keys across every recording's releases, hydrated once.
    let release_ids =
        dedup_ids(rows.iter().filter_map(|r| r.try_get::<i32, _>("id").ok()).collect());
    let ac_ids: Vec<i32> =
        rows.iter().filter_map(|r| r.try_get::<i32, _>("artist_credit").ok()).collect();
    let rg_ids: Vec<i32> =
        rows.iter().filter_map(|r| r.try_get::<i32, _>("release_group").ok()).collect();

    let mut media_map =
        if with_media { batch_recording_media(pool, recording_ids).await? } else { HashMap::new() };
    let maps = ReleaseMaps {
        artist_credits: batch_artist_credits(pool, &ac_ids, false).await?,
        release_groups: batch_release_groups(pool, &rg_ids).await?,
        dates: batch_release_dates(pool, &release_ids).await?,
        statuses: batch_release_statuses(pool, &release_ids).await?,
        comments: batch_release_comments(pool, &release_ids).await?,
        track_counts: batch_release_track_counts(pool, &release_ids).await?,
    };

    for row in rows {
        let rec: i32 = row.try_get("rec")?;
        let id: i32 = row.try_get("id")?;
        let seed = ReleaseSeed {
            id,
            gid: row.try_get("gid")?,
            title: row.try_get("name")?,
            score: None,
            artist_credit_id: row.try_get("artist_credit")?,
            release_group_id: row.try_get("release_group").ok(),
        };
        let media = media_to_model(media_map.remove(&(rec, id)).unwrap_or_default());
        result.entry(rec).or_default().push(assemble_release(seed, media, &maps));
    }
    Ok(result)
}

/// Cheap connectivity probe used by the health endpoint.
#[tracing::instrument(skip_all, err(level = "info"))]
pub async fn ping(pool: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::query(queries::PING).execute(pool).await.map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn searches_scope_to_a_named_artist_except_various_artists() {
        assert_eq!(scoping_artist(Some(" The Cardigans ")), Some("The Cardigans"));
        assert_eq!(scoping_artist(Some("Various Artists")), None);
        assert_eq!(scoping_artist(Some("various artists")), None);
        assert_eq!(scoping_artist(Some("  ")), None);
        assert_eq!(scoping_artist(None), None);
    }

    fn uuid(n: u128) -> Uuid {
        Uuid::from_u128(n)
    }

    fn credit(name: &str) -> ArtistCredit {
        ArtistCredit {
            name: name.into(),
            joinphrase: String::new(),
            artist: ArtistRef { id: uuid(9).to_string(), name: name.into(), aliases: Vec::new() },
        }
    }

    fn empty_maps() -> ReleaseMaps {
        ReleaseMaps {
            artist_credits: HashMap::new(),
            release_groups: HashMap::new(),
            dates: HashMap::new(),
            statuses: HashMap::new(),
            comments: HashMap::new(),
            track_counts: HashMap::new(),
        }
    }

    fn seed(id: i32, ac_id: i32, rg_id: Option<i32>) -> ReleaseSeed {
        ReleaseSeed {
            id,
            gid: uuid(u128::try_from(id).unwrap()),
            title: format!("release {id}"),
            score: None,
            artist_credit_id: ac_id,
            release_group_id: rg_id,
        }
    }

    fn track(name: &str, position: i32) -> TrackData {
        TrackData {
            track_gid: uuid(100),
            track_name: name.into(),
            position,
            number: position.to_string(),
            rec_gid: uuid(200),
            rec_name: format!("{name} (recording)"),
            rec_length: Some(215_000),
            artist_credit: Vec::new(),
        }
    }

    #[test]
    fn to_score_scales_and_clamps() {
        assert_eq!(to_score(0.0), 0);
        assert_eq!(to_score(1.0), 100);
        assert_eq!(to_score(0.456), 46);
        assert_eq!(to_score(0.995), 100);
        assert_eq!(to_score(1.7), 100);
        assert_eq!(to_score(-0.3), 0);
    }

    #[test]
    fn dedup_ids_sorts_and_dedups() {
        assert_eq!(dedup_ids(vec![]), Vec::<i32>::new());
        assert_eq!(dedup_ids(vec![3, 1, 3, 2, 1]), vec![1, 2, 3]);
        assert_eq!(dedup_ids(vec![5]), vec![5]);
    }

    #[test]
    fn collapse_dates_picks_earliest_per_release() {
        let mut events = HashMap::new();
        events.insert(
            1,
            vec![
                DateEvent { year: Some(1999), month: Some(6), day: None, is_xw: false },
                DateEvent { year: Some(1997), month: Some(9), day: Some(20), is_xw: false },
            ],
        );
        events.insert(2, vec![DateEvent { year: None, month: Some(3), day: None, is_xw: false }]);

        let map = collapse_dates(events);
        assert_eq!(map[&1], "1997-09-20");
        assert_eq!(map[&2], "");
    }

    #[test]
    fn collapse_dates_empty() {
        assert!(collapse_dates(HashMap::new()).is_empty());
    }

    #[test]
    fn media_to_model_empty() {
        assert!(media_to_model(Vec::new()).is_empty());
    }

    #[test]
    fn media_to_model_preserves_order_and_maps_fields() {
        let data = vec![
            MediaData {
                id: 11,
                position: 1,
                track_count: 2,
                title: Some("Disc One".into()),
                format: Some("CD".into()),
                tracks: vec![track("Alpha", 1), track("Beta", 2)],
            },
            MediaData {
                id: 12,
                position: 2,
                track_count: 0,
                title: None,
                format: None,
                tracks: vec![],
            },
        ];

        let media = media_to_model(data);
        assert_eq!(media.len(), 2);

        let first = &media[0];
        assert_eq!(first.id, "11");
        assert_eq!(first.position, 1);
        assert_eq!(first.track_count, 2);
        assert_eq!(first.title.as_deref(), Some("Disc One"));
        assert_eq!(first.format.as_deref(), Some("CD"));
        assert_eq!(first.tracks.len(), 2);
        assert_eq!(first.tracks[0].title, "Alpha");
        assert_eq!(first.tracks[0].position, 1);
        assert_eq!(first.tracks[0].number, "1");
        assert_eq!(first.tracks[0].id, uuid(100).to_string());
        assert_eq!(first.tracks[0].recording.id, uuid(200).to_string());
        assert_eq!(first.tracks[0].recording.title, "Alpha (recording)");
        assert_eq!(first.tracks[0].recording.length, Some(215_000));
        assert_eq!(first.tracks[1].title, "Beta");

        let second = &media[1];
        assert_eq!(second.id, "12");
        assert_eq!(second.position, 2);
        assert!(second.title.is_none());
        assert!(second.format.is_none());
        assert!(second.tracks.is_empty());
    }

    #[test]
    fn assemble_release_defaults_on_empty_maps() {
        let rel = assemble_release(seed(7, 70, None), Vec::new(), &empty_maps());
        assert_eq!(rel.id, uuid(7).to_string());
        assert_eq!(rel.title, "release 7");
        assert_eq!(rel.date, "");
        assert!(rel.score.is_none());
        assert!(rel.status.is_none());
        assert!(rel.disambiguation.is_none());
        assert!(rel.artist_credit.is_empty());
        assert!(rel.track_count.is_none());
        assert!(rel.release_group.is_none());
        assert!(rel.media.is_empty());
        assert!(rel.relations.is_empty());
    }

    #[test]
    fn assemble_release_pulls_from_maps_by_key() {
        let mut maps = empty_maps();
        maps.artist_credits.insert(70, vec![credit("Björk"), credit("Thom Yorke")]);
        maps.release_groups.insert(
            5,
            ReleaseGroup { id: uuid(5).to_string(), primary_type: Some("Album".into()) },
        );
        maps.dates.insert(7, "1997-09-20".into());
        maps.statuses.insert(7, "Official".into());
        maps.comments.insert(7, "UK edition".into());
        maps.track_counts.insert(7, 10);

        let rel = assemble_release(seed(7, 70, Some(5)), Vec::new(), &maps);
        assert_eq!(rel.date, "1997-09-20");
        assert_eq!(rel.status.as_deref(), Some("Official"));
        assert_eq!(rel.disambiguation.as_deref(), Some("UK edition"));
        assert_eq!(rel.track_count, Some(10));
        assert_eq!(rel.release_group.as_ref().unwrap().id, uuid(5).to_string());
        let names: Vec<&str> = rel.artist_credit.iter().map(|c| c.artist.name.as_str()).collect();
        assert_eq!(names, ["Björk", "Thom Yorke"], "credit position order preserved");
    }

    #[test]
    fn assemble_release_ignores_other_releases_keys() {
        let mut maps = empty_maps();
        maps.dates.insert(8, "2001".into());
        maps.statuses.insert(8, "Bootleg".into());
        maps.track_counts.insert(8, 3);

        let rel = assemble_release(seed(7, 70, Some(5)), Vec::new(), &maps);
        assert_eq!(rel.date, "");
        assert!(rel.status.is_none());
        assert!(rel.track_count.is_none());
        assert!(rel.release_group.is_none(), "rg id 5 absent from map");
    }

    #[test]
    fn assemble_release_track_count_prefers_the_release_total() {
        let media = || {
            media_to_model(vec![MediaData {
                id: 1,
                position: 2,
                track_count: 5,
                title: None,
                format: None,
                tracks: vec![],
            }])
        };
        let mut maps = empty_maps();
        maps.track_counts.insert(7, 13);
        let rel = assemble_release(seed(7, 70, None), media(), &maps);
        assert_eq!(rel.track_count, Some(13), "partial recording-search media keep the total");

        let rel = assemble_release(seed(7, 70, None), media(), &empty_maps());
        assert_eq!(rel.track_count, Some(5), "media sum when no total is known");
    }

    #[test]
    fn assemble_release_track_count_falls_back_without_media() {
        let mut maps = empty_maps();
        maps.track_counts.insert(7, 99);
        let rel = assemble_release(seed(7, 70, None), Vec::new(), &maps);
        assert_eq!(rel.track_count, Some(99));
    }
}
