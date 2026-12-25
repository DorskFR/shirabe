//! MB facade behaviour against a seeded musicbrainz-schema fixture DB: every
//! ws/2 route returns real 200 payloads in the MB hyphenated-key contract, plus
//! DB-backed 404s. #[ignore]d; run via `make test-integration`.

mod common;

use axum::http::StatusCode;
use common::{
    ABSENT_MBID, ARTIST_MBID, RECORDING_MBID, RELEASE_GROUP_MBID, RELEASE_MBID, get, mb_fixture_db,
    mb_fixture_db_ctype_c, state_with_db,
};
use shirabe::repo;
use shirabe::search::SessionKnobs;

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn ws2_search_endpoints_serve_fixture_data() {
    let db = mb_fixture_db().await;
    let st = state_with_db(&db, &[]);

    let (status, body) = get(&st, "/health").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "ok");

    let (status, body) = get(&st, "/ws/2/artist?query=seaside%20radio").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["count"], 1);
    assert_eq!(body["offset"], 0);
    let artist = &body["artists"][0];
    assert_eq!(artist["id"], ARTIST_MBID);
    assert_eq!(artist["name"], "Seaside Radio");
    assert_eq!(artist["score"], 100);
    assert_eq!(artist["aliases"][0]["name"], "Régio Costera");
    assert_eq!(artist["aliases"][0]["sort-name"], "Costera, Régio");

    let (status, body) = get(&st, "/ws/2/artist?query=regio%20costera").await;
    assert_eq!(status, StatusCode::OK, "alias search, accent-folded");
    assert_eq!(body["artists"][0]["id"], ARTIST_MBID);

    let (status, body) = get(&st, "/ws/2/artist?query=seasid").await;
    assert_eq!(status, StatusCode::OK, "trigram fallback on partial query");
    assert_eq!(body["artists"][0]["id"], ARTIST_MBID);

    let (status, body) = get(&st, "/ws/2/release?query=harbour%20lights").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["count"], 2);
    let release = &body["releases"][0];
    assert_eq!(release["title"], "Harbour Lights");
    assert_eq!(release["status"], "Official");
    assert_eq!(release["artist-credit"][0]["artist"]["name"], "Seaside Radio");
    assert_eq!(release["release-group"]["id"], RELEASE_GROUP_MBID);
    let dates: Vec<&str> =
        body["releases"].as_array().unwrap().iter().map(|r| r["date"].as_str().unwrap()).collect();
    assert!(dates.contains(&"1997-05-21") && dates.contains(&"1998"), "dates: {dates:?}");

    let (status, body) =
        get(&st, &format!("/ws/2/release?query=arid:{ARTIST_MBID}%20AND%20status:official")).await;
    assert_eq!(status, StatusCode::OK, "arid browse path");
    assert_eq!(body["count"], 2);
    assert_eq!(body["releases"][0]["id"], RELEASE_MBID);
    assert_eq!(body["releases"][0]["track-count"], 2);

    let (status, body) = get(&st, "/music/recording?query=lighthouse%20keeper").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["count"], 1);
    let rec = &body["recordings"][0];
    assert_eq!(rec["id"], RECORDING_MBID);
    assert_eq!(rec["length"], 387_000);
    assert_eq!(rec["releases"][0]["media"][0]["track-count"], 2);
    assert_eq!(rec["releases"][0]["media"][0]["format"], "CD");
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn ws2_lookup_endpoints_serve_fixture_data() {
    let db = mb_fixture_db().await;
    let st = state_with_db(&db, &[]);

    let (status, body) =
        get(&st, &format!("/ws/2/artist/{ARTIST_MBID}?inc=url-rels%2Bgenres%2Btags%2Bannotation"))
            .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["name"], "Seaside Radio");
    assert_eq!(body["sort-name"], "Seaside Radio");
    assert_eq!(body["type"], "Group");
    assert_eq!(body["disambiguation"], "test band");
    assert_eq!(body["relations"][0]["type"], "official homepage");
    assert_eq!(body["relations"][0]["url"]["resource"], "https://seaside-radio.example");
    assert_eq!(body["genres"][0]["name"], "rock");
    assert_eq!(body["genres"][0]["count"], 5);
    assert_eq!(body["tags"][0]["name"], "rock");
    assert_eq!(body["annotation"], "seaside radio annotation");

    let (status, body) = get(&st, &format!("/musicbrainz/ws/2/release/{RELEASE_MBID}")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["title"], "Harbour Lights");
    assert_eq!(body["date"], "1997-05-21");
    assert_eq!(body["disambiguation"], "deluxe edition");
    assert_eq!(body["track-count"], 2);
    let medium = &body["media"][0];
    assert_eq!(medium["format"], "CD");
    assert_eq!(medium["tracks"][0]["title"], "Foghorn Morning");
    assert_eq!(medium["tracks"][1]["recording"]["id"], RECORDING_MBID);
    assert_eq!(body["relations"][0]["direction"], "forward");

    let (status, body) = get(&st, &format!("/music/recording/{RECORDING_MBID}")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["title"], "Lighthouse Keeper");
    assert_eq!(body["artist-credit"][0]["artist"]["aliases"][0]["name"], "Régio Costera");
    assert_eq!(body["releases"][0]["id"], RELEASE_MBID);

    let (status, body) = get(&st, &format!("/ws/2/release-group/{RELEASE_GROUP_MBID}")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["title"], "Harbour Lights");
    assert_eq!(body["primary-type"], "Album");
    assert_eq!(body["secondary-types"][0], "Live");
    assert_eq!(body["first-release-date"], "1997-05-21");
    assert_eq!(body["releases"].as_array().unwrap().len(), 2);
    assert_eq!(body["releases"][0]["status"], "Official");
    assert!(body.get("genres").is_none(), "genres absent without inc");
    assert!(body.get("tags").is_none(), "tags absent without inc");

    let (status, body) =
        get(&st, &format!("/ws/2/release-group/{RELEASE_GROUP_MBID}?inc=genres%2Btags")).await;
    assert_eq!(status, StatusCode::OK);
    let genres = body["genres"].as_array().unwrap();
    assert_eq!(genres.len(), 1, "only genre-named tags: {genres:?}");
    assert_eq!(genres[0]["id"], "99999999-9999-4999-8999-999999999999");
    assert_eq!(genres[0]["name"], "rock");
    assert_eq!(genres[0]["count"], 4);
    let tags = body["tags"].as_array().unwrap();
    assert_eq!(tags.len(), 2, "zero-count tag filtered: {tags:?}");
    assert_eq!(tags[0]["name"], "rock");
    assert_eq!(tags[0]["count"], 4);
    assert_eq!(tags[1]["name"], "seen live");
    assert_eq!(tags[1]["count"], 2);
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn ws2_browse_and_db_backed_404s() {
    let db = mb_fixture_db().await;
    let st = state_with_db(&db, &[]);

    let (status, body) = get(&st, &format!("/ws/2/release-group?artist={ARTIST_MBID}")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["release-group-count"], 1);
    assert_eq!(body["release-group-offset"], 0);
    let rg = &body["release-groups"][0];
    assert_eq!(rg["id"], RELEASE_GROUP_MBID);
    assert_eq!(rg["primary-type"], "Album");
    assert_eq!(rg["artist-credit"][0]["artist"]["id"], ARTIST_MBID);

    let (status, body) = get(&st, &format!("/ws/2/release-group?artist={ABSENT_MBID}")).await;
    assert_eq!(status, StatusCode::OK, "unknown artist browses empty, not 404");
    assert_eq!(body["release-group-count"], 0);

    for path in [
        format!("/ws/2/artist/{ABSENT_MBID}"),
        format!("/ws/2/release/{ABSENT_MBID}"),
        format!("/ws/2/recording/{ABSENT_MBID}"),
        format!("/ws/2/release-group/{ABSENT_MBID}"),
        format!("/music/artist/{ABSENT_MBID}"),
    ] {
        let (status, body) = get(&st, &path).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{path}");
        assert_eq!(body["error"], "not found", "{path}");
    }

    let (status, body) = get(&st, "/ws/2/artist?query=zzzzqqqq").await;
    assert_eq!(status, StatusCode::OK, "no-match search is an empty 200");
    assert_eq!(body["count"], 0);
    assert_eq!(body["artists"], serde_json::json!([]));
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn ws2_search_artist_filter_and_response_cache() {
    let db = mb_fixture_db().await;
    let st = state_with_db(&db, &[]);

    let (status, body) =
        get(&st, "/ws/2/release?query=release:(harbour%20lights)%20AND%20artist:(seaside%20radio)")
            .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["count"], 2, "artist filter keeps the credited releases");
    assert_eq!(body["releases"][0]["artist-credit"][0]["artist"]["name"], "Seaside Radio");

    let (status, body) = get(
        &st,
        "/ws/2/release?query=release:(harbour%20lights)%20AND%20artist:(moorland%20echoes)",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["count"], 0, "artist filter drops releases credited to someone else");
    assert_eq!(body["releases"], serde_json::json!([]));

    let (status, body) = get(
        &st,
        "/ws/2/release?query=release:(harbour%20lights)%20AND%20artist:(seaside%20radio)%20AND%20date:(1997*)",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["count"], 1, "artist + year filters compose");
    assert_eq!(body["releases"][0]["id"], RELEASE_MBID);

    let (status, body) =
        get(&st, "/ws/2/release?query=release:(harbor%20lite)%20AND%20artist:(seaside%20radio)")
            .await;
    assert_eq!(status, StatusCode::OK, "trigram fallback honours the artist filter");
    assert_eq!(body["count"], 2);

    let (status, body) = get(
        &st,
        "/ws/2/recording?query=recording:(lighthouse%20keeper)%20AND%20artist:(seaside%20radio)",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["count"], 1);
    assert_eq!(body["recordings"][0]["id"], RECORDING_MBID);

    let (status, body) = get(
        &st,
        "/ws/2/recording?query=recording:(lighthouse%20keeper)%20AND%20artist:(moorland%20echoes)",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["count"], 0);

    let cached = st.search_cache.len();
    assert!(cached >= 6, "every successful search is cached, got {cached}");
    let (_, again) = get(
        &st,
        "/ws/2/recording?query=Recording:(LIGHTHOUSE%20%20keeper)%20AND%20artist:(Seaside%20Radio)",
    )
    .await;
    assert_eq!(st.search_cache.len(), cached, "case/whitespace variants share one entry");
    assert_eq!(again["count"], 1);
    let (_, paged) = get(
        &st,
        "/ws/2/recording?query=recording:(lighthouse%20keeper)%20AND%20artist:(seaside%20radio)&offset=1",
    )
    .await;
    assert_eq!(paged["recordings"], serde_json::json!([]));
    assert_eq!(st.search_cache.len(), cached + 1, "offset is part of the key");

    let off = state_with_db(&db, &["--search-cache-ttl-secs", "0"]);
    let (status, _) = get(&off, "/ws/2/artist?query=seaside%20radio").await;
    assert_eq!(status, StatusCode::OK);
    assert!(off.search_cache.is_empty(), "TTL 0 disables storage");
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn artist_qualified_searches_are_scoped_to_the_artist() {
    let db = mb_fixture_db().await;
    let st = state_with_db(&db, &[]);

    let (status, body) =
        get(&st, "/ws/2/release?query=release:(lights)%20AND%20artist:(seaside%20radio)").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["count"], 2, "a word of the title matches within the artist");

    let (status, body) =
        get(&st, "/ws/2/release?query=release:(harbour%20lights)%20AND%20artist:(seasid%20radoi)")
            .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["count"], 2, "a typo'd artist falls back to trigram credits");

    let (status, body) =
        get(&st, "/ws/2/recording?query=recording:(keeper)%20AND%20artist:(seaside%20radio)").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["count"], 1);
    assert_eq!(body["recordings"][0]["id"], RECORDING_MBID);

    let (status, body) = get(
        &st,
        "/ws/2/recording?query=recording:(lighthous%20kepper)%20AND%20artist:(seaside%20radio)",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["count"], 1, "a typo'd title falls back to similarity within the artist");

    let (status, body) = get(&st, "/ws/2/recording?query=lighthous%20kepper").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["count"], 0, "title-only recording search has no trigram fallback");

    let (status, body) = get(&st, "/ws/2/release?query=harbor%20lite").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["count"], 2, "title-only release search keeps its trigram fallback");
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn merged_mbids_resolve_to_the_canonical_entity() {
    let db = mb_fixture_db().await;
    let st = state_with_db(&db, &[]);

    for (path, canonical) in [
        ("/ws/2/artist/a1111111-1111-4111-8111-111111111111", ARTIST_MBID),
        ("/ws/2/release/a3333333-3333-4333-8333-333333333333", RELEASE_MBID),
        ("/ws/2/release-group/a2222222-2222-4222-8222-222222222222", RELEASE_GROUP_MBID),
        (
            "/ws/2/recording/a5555555-5555-4555-8555-555555555555",
            "55555555-5555-4555-8555-555555555555",
        ),
    ] {
        let (status, body) = get(&st, path).await;
        assert_eq!(status, StatusCode::OK, "{path}");
        assert_eq!(body["id"], canonical, "{path}");
    }

    let merged = "a1111111-1111-4111-8111-111111111111";
    let (_, body) = get(&st, &format!("/ws/2/release-group?artist={merged}")).await;
    assert_eq!(body["release-group-count"], 1, "the catalog of a merged artist");
    assert_eq!(body["release-groups"][0]["id"], RELEASE_GROUP_MBID);
    let (_, body) = get(&st, &format!("/ws/2/release?query=arid:{merged}")).await;
    assert_eq!(body["count"], 2, "the releases of a merged artist");
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn a_primary_type_filter_takes_several_types() {
    let url = mb_fixture_db().await;
    let pool = shirabe::db::connect(&url, 1).await.unwrap();
    sqlx::raw_sql(
        "INSERT INTO musicbrainz.release_group_primary_type (id, name) VALUES (2, 'EP');
         INSERT INTO musicbrainz.release_group (id, gid, name, artist_credit, type)
         VALUES (10, gen_random_uuid(), 'Harbour Lights EP', 1, 2);
         INSERT INTO musicbrainz.release (id, gid, name, artist_credit, release_group, status)
         VALUES (10, gen_random_uuid(), 'Harbour Lights EP', 1, 10, 1);",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
    let st = state_with_db(&url, &[]);

    for scope in [
        format!("arid:{ARTIST_MBID}"),
        "release:(harbour%20lights)".to_string(),
        "release:(harbour%20lights)%20AND%20artist:(seaside%20radio)".to_string(),
        "release:(harbour%20lite)".to_string(),
        "release:(harbour%20lite)%20AND%20artist:(seaside%20radio)".to_string(),
    ] {
        for (types, count) in [("(album%20OR%20ep)", 3), ("album", 2), ("(EP)", 1), ("(other)", 0)]
        {
            let path = format!(
                "/ws/2/release?query={scope}%20AND%20primarytype:{types}%20AND%20status:official"
            );
            let (status, body) = get(&st, &path).await;
            assert_eq!(status, StatusCode::OK, "{path}");
            assert_eq!(body["count"], count, "{path}");
        }
    }
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn recording_search_media_carry_only_the_matched_track() {
    let db = mb_fixture_db().await;
    let st = state_with_db(&db, &[]);

    let (status, body) = get(
        &st,
        "/ws/2/recording?query=recording:(lighthouse%20keeper)%20AND%20artist:(seaside%20radio)&inc=releases+artist-credits+media",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let release = &body["recordings"][0]["releases"][0];
    assert_eq!(release["track-count"], 2, "the release total, not the matched media");
    let media = release["media"].as_array().unwrap();
    assert_eq!(media.len(), 1);
    assert_eq!(media[0]["track-count"], 2);
    let tracks = media[0]["tracks"].as_array().unwrap();
    assert_eq!(tracks.len(), 1, "only the matched recording's track");
    assert_eq!(tracks[0]["position"], 2);
    assert_eq!(tracks[0]["recording"]["id"], RECORDING_MBID);
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn search_session_uses_the_configured_statement_timeout() {
    let db = mb_fixture_db().await;
    let pool = sqlx::postgres::PgPoolOptions::new().max_connections(1).connect(&db).await.unwrap();
    let knobs = SessionKnobs { work_mem: "64MB", statement_timeout_ms: 4321 };

    // "seasid" misses the FTS primary, so the fuzzy fallback runs and must
    // restore the configured cap rather than a built-in default.
    let page = repo::search_artists(&pool, "seasid", 5, 0, 0.3, knobs).await.unwrap();
    assert_eq!(page.count, 1, "fuzzy fallback path ran");

    let timeout: String =
        sqlx::query_scalar("SHOW statement_timeout").fetch_one(&pool).await.unwrap();
    assert_eq!(timeout, "4321ms");
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn timed_out_searches_are_not_served_from_cache_afterwards() {
    let db = mb_fixture_db().await;
    let st = state_with_db(&db, &["--statement-timeout-ms", "1000"]);
    let locker = shirabe::db::connect(&db, 1).await.unwrap();
    let release = "/ws/2/release?query=harbour%20lights";
    let recording =
        "/ws/2/recording?query=recording:(lighthouse%20keeper)%20AND%20artist:(seaside%20radio)";

    // A lock wait counts towards statement_timeout, like a slow mirror would.
    // `artist_credit` makes the recording search lose the artist's credit ids.
    let mut lock = locker.begin().await.unwrap();
    sqlx::query("LOCK TABLE musicbrainz.release, musicbrainz.artist_credit")
        .execute(&mut *lock)
        .await
        .unwrap();
    let ((release_status, releases), (recording_status, recordings)) =
        tokio::join!(get(&st, release), get(&st, recording));
    assert_eq!((release_status, recording_status), (StatusCode::OK, StatusCode::OK));
    assert_eq!((&releases["count"], &recordings["count"]), (&0.into(), &0.into()));
    lock.rollback().await.unwrap();

    let (_, releases) = get(&st, release).await;
    assert_eq!(releases["count"], 2, "the retry searches the recovered database");
    let (_, recordings) = get(&st, recording).await;
    assert_eq!(recordings["count"], 1, "a timed-out credit lookup is not cached either");
    assert_eq!(st.search_cache.len(), 2, "complete answers are still cached");
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn a_page_past_the_end_is_empty_and_keeps_the_total() {
    let db = mb_fixture_db().await;
    let st = state_with_db(&db, &[]);
    let arid = format!("/ws/2/release?query=arid:{ARTIST_MBID}");
    for (path, list, total) in [
        ("/ws/2/artist?query=seaside%20radio", "artists", 1),
        ("/ws/2/release?query=harbour%20lights", "releases", 2),
        (
            "/ws/2/release?query=release:(harbour%20lights)%20AND%20artist:(seaside%20radio)",
            "releases",
            2,
        ),
        (arid.as_str(), "releases", 2),
        ("/ws/2/recording?query=lighthouse%20keeper", "recordings", 1),
        (
            "/ws/2/recording?query=recording:(lighthouse%20keeper)%20AND%20artist:(seaside%20radio)",
            "recordings",
            1,
        ),
    ] {
        for offset in [total, total + 100] {
            let (status, body) = get(&st, &format!("{path}&offset={offset}")).await;
            assert_eq!(status, StatusCode::OK, "{path}");
            assert_eq!(body["count"], total, "{path} at {offset}");
            assert_eq!(body[list], serde_json::json!([]), "{path} at {offset}");
        }
    }

    let fuzzy = "/ws/2/release?query=release:(harbor%20lite)%20AND%20artist:(seaside%20radio)";
    let (_, first) = get(&st, &format!("{fuzzy}&limit=1")).await;
    let (_, second) = get(&st, &format!("{fuzzy}&limit=1&offset=1")).await;
    assert_eq!(second["count"], 2, "a search that began in fuzzy pages on in fuzzy");
    assert_ne!(first["releases"][0]["id"], second["releases"][0]["id"]);
}

const KNOBS: SessionKnobs<'_> = SessionKnobs { work_mem: "64MB", statement_timeout_ms: 5000 };
const JAPANESE: &str = "クリスマス・ソング～女性ボーカル編～";
const CHINESE: &str = "百城千校少儿原创作品";
const MIXED: &str = "百城 live";

/// A pool on the C-type fixture with a Japanese, a Chinese and a mixed title.
async fn cjk_pool() -> sqlx::PgPool {
    let pool = shirabe::db::connect(&mb_fixture_db_ctype_c().await, 1).await.unwrap();
    sqlx::query(
        "INSERT INTO musicbrainz.release (id, gid, name, artist_credit, release_group, status, comment)
         SELECT 100 + n, gen_random_uuid(), title, 1, 1, 1, ''
         FROM unnest($1::text[]) WITH ORDINALITY AS t(title, n)",
    )
    .bind([JAPANESE, CHINESE, MIXED].map(ToString::to_string).to_vec())
    .execute(&pool)
    .await
    .unwrap();
    pool
}

/// The titles found, and whether a step timed out.
async fn releases(
    pool: &sqlx::PgPool,
    title: &str,
    artist: Option<&str>,
    threshold: f64,
) -> (Vec<String>, bool) {
    let filters = repo::ReleaseFilters { artist, ..Default::default() };
    let page = repo::search_releases(pool, title, filters, 25, 0, threshold, KNOBS).await.unwrap();
    (page.items.into_iter().map(|r| r.title).collect(), page.timed_out)
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn cjk_titles_are_found_by_whole_words_and_mixed_ones_by_trigrams() {
    let pool = cjk_pool().await;
    let found = |title: &str| (vec![title.to_string()], false);
    assert_eq!(releases(&pool, JAPANESE, None, 0.3).await, found(JAPANESE));
    assert_eq!(releases(&pool, "クリスマス・ソング", None, 0.3).await, found(JAPANESE));
    assert_eq!(releases(&pool, CHINESE, None, 0.3).await, found(CHINESE));
    assert_eq!(releases(&pool, CHINESE, Some("Seaside Radio"), 0.3).await, found(CHINESE));
    assert_eq!(releases(&pool, "百城 liv", None, 0.3).await, found(MIXED));
}

/// At a cutoff of 0 every row a trigram search looks at matches, so rows mean that it ran.
#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn a_text_without_trigrams_skips_the_trigram_search() {
    let pool = cjk_pool().await;
    let nothing = (Vec::<String>::new(), false);
    assert!(!releases(&pool, "Harbor", None, 0.0).await.0.is_empty(), "a cutoff of 0 tells");

    let artist = Some("Seaside Radio");
    for absent in ["存在しない曲", "不存在的专辑", "…"] {
        assert_eq!(releases(&pool, absent, None, 0.0).await, nothing, "release {absent}");
        assert_eq!(releases(&pool, absent, artist, 0.0).await, nothing, "artist's {absent}");
        let page = repo::search_artists(&pool, absent, 25, 0, 0.0, KNOBS).await.unwrap();
        assert_eq!((page.count, page.timed_out), (0, false), "artist {absent}");
        let page = repo::search_recordings(&pool, absent, artist, 25, 0, 0.0, KNOBS).await.unwrap();
        assert_eq!((page.count, page.timed_out), (0, false), "recording {absent}");
    }
}

/// Within an artist the unaccented text is compared, and there full-width letters are ASCII.
#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn a_full_width_typo_is_still_found_within_an_artist() {
    let pool = cjk_pool().await;
    let (titles, _) =
        releases(&pool, "ＨＡＲＢＯＵＲ ＬＩＧＨＴ", Some("Seaside Radio"), 0.3).await;
    assert_eq!(titles, ["Harbour Lights", "Harbour Lights"]);
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn a_dash_in_a_title_does_not_exclude_the_word_after_it() {
    let pool = shirabe::db::connect(&mb_fixture_db().await, 1).await.unwrap();
    sqlx::raw_sql(
        "INSERT INTO musicbrainz.release (id, gid, name, artist_credit, release_group, status)
         VALUES (10, gen_random_uuid(), 'Harbor', 1, 1, 1),
                (11, gen_random_uuid(), 'Harbor (live)', 1, 1, 1);
         INSERT INTO musicbrainz.recording (id, gid, name, artist_credit)
         VALUES (10, gen_random_uuid(), 'Harbor', 1),
                (11, gen_random_uuid(), 'Harbor (live)', 1);",
    )
    .execute(&pool)
    .await
    .unwrap();

    for artist in [None, Some("Seaside Radio")] {
        for title in ["Harbor - Live", "Harbor – Live"] {
            let (found, _) = releases(&pool, title, artist, 0.3).await;
            assert_eq!(found, ["Harbor (live)"], "release {title} by {artist:?}");
            let page =
                repo::search_recordings(&pool, title, artist, 25, 0, 0.3, KNOBS).await.unwrap();
            let found: Vec<_> = page.items.into_iter().map(|r| r.title).collect();
            assert_eq!(found, ["Harbor (live)"], "recording {title} by {artist:?}");
        }
        let (found, _) = releases(&pool, "- Harbor", artist, 0.3).await;
        assert_eq!(found, ["Harbor", "Harbor (live)"], "a leading dash, by {artist:?}");
    }
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn a_credit_carries_the_printed_name_and_what_joins_it_to_the_next() {
    let url = mb_fixture_db().await;
    let pool = shirabe::db::connect(&url, 1).await.unwrap();
    sqlx::query(
        "UPDATE musicbrainz.artist_credit_name SET name = 'S. Radio', join_phrase = ' feat. '
         WHERE artist_credit = 1",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
    let st = state_with_db(&url, &[]);
    for query in [
        format!("release/{RELEASE_MBID}?fmt=json&inc=artist-credits+media+recordings"),
        format!("release-group/{RELEASE_GROUP_MBID}?fmt=json&inc=artist-credits+releases"),
        format!("recording/{RECORDING_MBID}?fmt=json&inc=artist-credits+releases"),
    ] {
        let (_, body) = get(&st, &format!("/ws/2/{query}")).await;
        let credit = &body["artist-credit"][0];
        assert_eq!(credit["name"], "S. Radio", "{query}");
        assert_eq!(credit["joinphrase"], " feat. ", "{query}");
        assert_eq!(credit["artist"]["id"], ARTIST_MBID, "{query}");
    }
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn a_release_without_a_cover_shows_the_one_of_its_group() {
    let upstream = wiremock::MockServer::start().await;
    let answer = |route: String, status: u16| {
        let found = wiremock::ResponseTemplate::new(status)
            .insert_header("location", "https://archive.org/download/x/front.jpg");
        wiremock::Mock::given(wiremock::matchers::path(route)).respond_with(found)
    };
    answer(format!("/release/{RELEASE_MBID}/front-500"), 404).mount(&upstream).await;
    answer(format!("/release/{RELEASE_MBID}/back"), 404).mount(&upstream).await;
    answer(format!("/release/{RECORDING_MBID}/front"), 404).mount(&upstream).await;
    answer(format!("/release-group/{RELEASE_GROUP_MBID}/front-500"), 307).mount(&upstream).await;
    let dir = tempfile::tempdir().unwrap();
    let st = state_with_db(
        &mb_fixture_db().await,
        &[
            "--coverart-upstream-base",
            &upstream.uri(),
            "--coverart-cache-dir",
            dir.path().to_str().unwrap(),
        ],
    );
    for (route, status) in [
        (format!("/coverart/release/{RELEASE_MBID}/front-500"), 307),
        (format!("/release/{RELEASE_MBID}/front-500"), 307),
        (format!("/release/{RELEASE_MBID}/back"), 404),
        (format!("/release/{RECORDING_MBID}/front"), 404),
    ] {
        let resp = common::send(&st, "GET", &route).await;
        assert_eq!(resp.status().as_u16(), status, "{route}");
    }
}
