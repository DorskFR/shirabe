//! `/lrclib` against a stub upstream with the answers lrclib.net gave on 22 December 2026.

mod common;

use axum::http::{StatusCode, header};
use common::{get, provider_db, send, state};
use serde_json::{Value, json};
use wiremock::matchers::{header_regex, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

const NIGHTCALL: &str =
    "/lrclib/api/get?track_name=Nightcall&artist_name=Kavinsky&album_name=OutRun&duration=258";

fn record() -> Value {
    json!({
        "id": 576_671, "name": "Nightcall", "trackName": "Nightcall", "artistName": "Kavinsky",
        "albumName": "OutRun", "duration": 258.0, "instrumental": false, "hasWordSync": true,
        "plainLyrics": "la la", "syncedLyrics": "[00:01.00] la la"
    })
}

fn not_found() -> Value {
    json!({ "message": "Failed to find specified track", "name": "TrackNotFound", "statusCode": 404 })
}

#[tokio::test]
async fn without_a_database_answers_pass_through_in_the_upstream_shape() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/get"))
        .and(query_param("artist_name", "Kavinsky"))
        .and(query_param("duration", "258"))
        .and(header_regex("user-agent", "^shirabe/[0-9.]+$"))
        .respond_with(ResponseTemplate::new(200).set_body_json(record()))
        .mount(&server)
        .await;
    Mock::given(path("/get/7"))
        .respond_with(ResponseTemplate::new(404).set_body_json(not_found()))
        .mount(&server)
        .await;
    Mock::given(path("/search")).respond_with(ResponseTemplate::new(500)).mount(&server).await;
    let st = state(&["--lrclib-api-base", &server.uri()]);

    assert_eq!(get(&st, NIGHTCALL).await, (StatusCode::OK, record()));
    assert_eq!(get(&st, "/lrclib/api/get/7").await, (StatusCode::NOT_FOUND, not_found()));
    assert_eq!(get(&st, "/lrclib/api/search?q=x").await.0, StatusCode::BAD_GATEWAY);
    let bare = send(&st, "GET", "/lrclib/api/get?track_name=Nightcall").await;
    assert_eq!(bare.status(), StatusCode::BAD_REQUEST);
    assert_eq!(send(&st, "POST", "/lrclib/api/publish").await.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn a_rate_limit_passes_through_and_holds_back_the_next_calls() {
    let server = MockServer::start().await;
    Mock::given(path("/search"))
        .respond_with(ResponseTemplate::new(429).insert_header("retry-after", "40"))
        .expect(1)
        .mount(&server)
        .await;
    let app = shirabe::build_router(state(&["--lrclib-api-base", &server.uri()]));
    for query in ["a", "b"] {
        let request = axum::http::Request::get(format!("/lrclib/api/search?q={query}"))
            .body(axum::body::Body::empty())
            .unwrap();
        let resp = tower::ServiceExt::oneshot(app.clone(), request).await.unwrap();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        let wait: u64 = resp.headers()[header::RETRY_AFTER].to_str().unwrap().parse().unwrap();
        assert!((35..=40).contains(&wait), "{wait}");
    }
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn a_track_is_asked_once_and_kept_a_miss_is_asked_again_after_a_week() {
    let server = MockServer::start().await;
    Mock::given(path("/get"))
        .and(query_param("track_name", "Nightcall"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(record())
                .set_delay(std::time::Duration::from_millis(200)),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/get"))
        .and(query_param("track_name", "Nothing"))
        .respond_with(ResponseTemplate::new(404).set_body_json(not_found()))
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(path("/search"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([record()])))
        .expect(1)
        .mount(&server)
        .await;
    let url = provider_db("shirabe").await;
    let st = state(&["--lrclib-api-base", &server.uri(), "--shirabe-database-url", &url]);
    let pool = shirabe::db::connect(&url, 1).await.unwrap();

    let app = shirabe::build_router(st.clone());
    let ask = || {
        let request = axum::http::Request::get(NIGHTCALL).body(axum::body::Body::empty()).unwrap();
        tower::ServiceExt::oneshot(app.clone(), request)
    };
    let answers: [_; 3] = tokio::join!(ask(), ask(), ask()).into();
    for resp in answers {
        assert_eq!(common::body_json(resp.unwrap()).await, record());
    }

    let miss = "/lrclib/api/get?track_name=Nothing&artist_name=Nobody";
    for _ in 0..2 {
        assert_eq!(get(&st, miss).await, (StatusCode::NOT_FOUND, not_found()));
    }
    for _ in 0..2 {
        assert_eq!(get(&st, "/lrclib/api/search?q=night").await.1, json!([record()]));
    }

    sqlx::query("UPDATE shirabe.lrclib_lookup SET fetched_at = now() - interval '8 days' WHERE results IS NULL")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(get(&st, &NIGHTCALL.replace("Nightcall", "NIGHTCALL")).await.1, record());
    assert_eq!(get(&st, miss).await.0, StatusCode::NOT_FOUND);
    pool.close().await;
}

const DUMP: &[u8] = include_bytes!("fixtures/lrclib.sqlite3.gz");

/// Serves the dump over connections that each break after `most` bytes.
async fn breaking_dump_server(most: usize) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = vec![0; 8192];
            let size = socket.read(&mut request).await.unwrap();
            let request = String::from_utf8_lossy(&request[..size]).to_lowercase();
            let from: usize = request
                .split_once("range: bytes=")
                .map_or(0, |(_, rest)| rest.split_once('-').unwrap().0.parse().unwrap());
            let status = if from == 0 { "200 OK" } else { "206 Partial Content" };
            let left = &DUMP[from..];
            let head = format!(
                "HTTP/1.1 {status}\r\netag: \"a\"\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                left.len()
            );
            socket.write_all(head.as_bytes()).await.unwrap();
            socket.write_all(&left[..left.len().min(most)]).await.unwrap();
            socket.shutdown().await.ok();
        }
    });
    base
}

/// Copies of a song have to lie next to each other: a slow disk moves once for all of them.
async fn assert_sorted(pool: &sqlx::PgPool) {
    let artists: Vec<String> =
        sqlx::query_scalar("SELECT lrclib_key(artist_name) FROM lrclib_track ORDER BY ctid")
            .fetch_all(pool)
            .await
            .unwrap();
    assert!(artists.is_sorted(), "{artists:?}");
}

/// 250 copies of one song, 200 of them of the same length.
async fn add_copies(pool: &sqlx::PgPool) {
    sqlx::query(
        "INSERT INTO lrclib_track SELECT 1000 + g, 2, greatest(g, 200), 'Love', 'The Beatles',
             'Take ' || g FROM generate_series(1, 250) g",
    )
    .execute(pool)
    .await
    .unwrap();
}

async fn set_tries(library: &str, dump: &str, tries: i32) {
    let pool = shirabe::db::connect(library, 1).await.unwrap();
    sqlx::query(
        "INSERT INTO lrclib_dump (name, tries) VALUES ($1, $2)
         ON CONFLICT (name) DO UPDATE SET tries = $2",
    )
    .bind(dump)
    .bind(tries)
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn the_local_copy_answers_first_and_what_it_lacks_goes_upstream() {
    let server = MockServer::start().await;
    let dump = "lrclib-db-dump-classic-20261212T131152Z.sqlite3.gz";
    Mock::given(path("/dumps"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "objects": [{ "key": dump, "size": DUMP.len(), "uploaded": "2026-12-12T19:39:27Z" }]
        })))
        .mount(&server)
        .await;
    Mock::given(path("/get/8"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "id": 8, "lyricsfile": "timed" })),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/get"))
        .respond_with(ResponseTemplate::new(404).set_body_json(not_found()))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/get/9"))
        .respond_with(ResponseTemplate::new(404).set_body_json(not_found()))
        .expect(1)
        .mount(&server)
        .await;
    let library = provider_db("lrclib").await;
    let own = provider_db("shirabe").await;
    let index = format!("{}/dumps", server.uri());
    let base = breaking_dump_server(4000).await;
    let args = [
        "--lrclib-api-base",
        &server.uri(),
        "--lrclib-dump-index",
        &index,
        "--lrclib-dump-base",
        &base,
        "--lrclib-database-url",
        &library,
        "--shirabe-database-url",
        &own,
    ];
    let st = state(&args);
    set_tries(&library, dump, 3).await;
    let given_up = st.registry.run_refresh("lrclib").await.unwrap();
    assert!(given_up.summary.contains("failed 3 times"), "{}", given_up.summary);
    set_tries(&library, dump, 2).await;
    let report = st.registry.run_refresh("lrclib").await.unwrap();
    assert!(report.ok, "{}", report.summary);
    assert_eq!(report.detail["tracks"], 9);
    assert_eq!(report.detail["new_lyrics"], 9);
    let pool = shirabe::db::connect(&library, 1).await.unwrap();
    assert_sorted(&pool).await;
    let again = st.registry.run_refresh("lrclib").await.unwrap();
    assert!(again.summary.contains("still the newest"), "{}", again.summary);

    let id = async |query: &str| get(&st, &format!("/lrclib/api/{query}")).await.1["id"].clone();
    assert_eq!(id("get?track_name=NIGHTCALL&artist_name=kavinsky&duration=260").await, 1);
    assert_eq!(id("get?track_name=Deja%20vu&artist_name=Beyonce%20feat%20Jay%20Z").await, 6);
    assert_eq!(id("get?track_name=%3F&artist_name=Outkast&album_name=stankonia").await, 7);
    assert_eq!(id("get?track_name=Nightcall&artist_name=Kavinsky&duration=261").await, json!(null));
    assert_eq!(id("get/9").await, json!(null), "a track without lyrics is asked upstream");

    let (_, song) = get(&st, "/lrclib/api/get?track_name=%E5%A4%9C%E3%81%AB%E9%A7%86%E3%81%91%E3%82%8B&artist_name=yoasobi").await;
    let plain = song["plainLyrics"].as_str().unwrap();
    assert_eq!(plain.lines().count(), 400);
    assert!(plain.ends_with("夜に駆ける line 399"));
    assert!(song["syncedLyrics"].as_str().unwrap().ends_with("[00:39.00] 夜に駆ける line 399"));
    let quiet = get(&st, "/lrclib/api/get/10").await.1;
    assert_eq!((&quiet["instrumental"], &quiet["plainLyrics"]), (&json!(true), &json!(null)));
    let timed = "get?track_name=word%20by%20word&artist_name=tab%5Cslash";
    assert_eq!(get(&st, &format!("/lrclib/api/{timed}")).await.1["lyricsfile"], "timed");

    let ids = async |query: &str| -> Vec<i64> {
        let found = get(&st, &format!("/lrclib/api/search?{query}")).await.1;
        found.as_array().unwrap().iter().map(|record| record["id"].as_i64().unwrap()).collect()
    };
    assert_eq!(ids("track_name=nightcall&artist_name=kavinsky").await, [1, 3]);
    assert_eq!(ids("q=nightcall").await, [1, 3, 2]);
    assert_eq!(
        ids("track_name=Nightcall%20%282014%20Edit%29&artist_name=london%20grammar").await,
        [2]
    );

    add_copies(&pool).await;
    Mock::given(path("/search"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([{ "id": 77 }])))
        .expect(2)
        .mount(&server)
        .await;
    assert_eq!(ids("q=love").await, [77], "too many matches to know the best");
    assert_eq!(ids("track_name=love&artist_name=beatles").await, [77]);
    let exact = ids("track_name=love&artist_name=the%20beatles").await;
    assert_eq!((exact.len(), exact[0]), (20, 1001), "the most frequent length first, each once");
    assert_eq!(
        ids("q=%E7%B1%B3%E6%B4%A5%E7%8E%84%E5%B8%AB%20%E3%81%8C%E3%82%89%E3%81%8F%E3%81%9F").await,
        [5]
    );
}

#[tokio::test]
async fn a_stopped_or_hanging_library_does_not_hold_up_the_answer() {
    let server = MockServer::start().await;
    Mock::given(path("/get"))
        .respond_with(ResponseTemplate::new(200).set_body_json(record()))
        .mount(&server)
        .await;
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hanging = format!("postgres://a:a@{}/lrclib", silent.local_addr().unwrap());
    let stopped = "postgres://a:a@127.0.0.1:1/lrclib".to_string();
    for library in [hanging, stopped] {
        let st = state(&["--lrclib-api-base", &server.uri(), "--lrclib-database-url", &library]);
        let started = std::time::Instant::now();
        assert_eq!(get(&st, NIGHTCALL).await, (StatusCode::OK, record()));
        assert!(started.elapsed().as_millis() < 1800, "{:?}", started.elapsed());
    }
}
