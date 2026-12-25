//! TMDB/TVDB/fanart facade behaviour against a wiremock upstream: success
//! pass-through + image-URL rewriting, upstream-error contracts (DB-free), and
//! the cache-first round trips against real provider cache DBs (#[ignore]d;
//! `make test-integration`).

mod common;

use axum::http::StatusCode;
use common::{get, provider_db, send, state};
use serde_json::json;
use wiremock::matchers::{header, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

// ── TMDB ──

#[tokio::test]
async fn tmdb_movie_detail_hydrates_from_upstream_and_rewrites_posters() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/movie/603"))
        .and(query_param("api_key", "test-key"))
        .and(query_param("append_to_response", "external_ids,release_dates"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": 603,
            "title": "The Matrix",
            "poster_path": "/poster.jpg",
            "imdb_id": "tt0133093",
            "external_ids": { "imdb_id": "tt0133093" },
            "release_dates": { "results": [] }
        })))
        .expect(1)
        .mount(&server)
        .await;

    let st = state(&[
        "--tmdb-api-key",
        "test-key",
        "--tmdb-api-base",
        &server.uri(),
        "--caache-base-url",
        "https://img.example",
    ]);
    let (status, body) = get(&st, "/3/movie/603").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["title"], "The Matrix");
    assert_eq!(body["external_ids"]["imdb_id"], "tt0133093");
    assert_eq!(
        body["poster_path"], "https://img.example/_ia/image.tmdb.org/t/p/original/poster.jpg",
        "poster must be rewritten through the image proxy"
    );
}

#[tokio::test]
async fn tmdb_upstream_error_is_502_in_tmdb_shape() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/tv/1396"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/tv/1396/season/1"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;

    let st = state(&["--tmdb-api-key", "test-key", "--tmdb-api-base", &server.uri()]);
    for p in ["/3/tv/1396", "/3/tv/1396/season/1", "/tmdb/3/tv/1396"] {
        let (status, body) = get(&st, p).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{p}");
        assert_eq!(body["status_code"], 11, "{p}");
    }
}

#[tokio::test]
async fn tmdb_search_merges_live_results_into_envelope() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/search/movie"))
        .and(query_param("api_key", "test-key"))
        .and(query_param("query", "matrix"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "page": 1,
            "results": [{
                "id": 603, "title": "The Matrix", "original_title": "The Matrix",
                "release_date": "1999-03-30", "overview": "hacker", "popularity": 52.4
            }],
            "total_pages": 1, "total_results": 1
        })))
        .expect(1)
        .mount(&server)
        .await;

    let st = state(&["--tmdb-api-key", "test-key", "--tmdb-api-base", &server.uri()]);
    let (status, body) = get(&st, "/3/search/movie?query=matrix").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["total_results"], 1);
    assert_eq!(body["page"], 1);
    let results = body["results"].as_array().unwrap();
    assert_eq!(results[0]["id"], 603);
    assert_eq!(results[0]["original_title"], "The Matrix");
    assert_eq!(results[0]["release_date"], "1999-03-30");
}

#[tokio::test]
async fn tmdb_search_upstream_failure_is_an_error_not_an_empty_answer() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/search/tv"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;

    let st = state(&["--tmdb-api-key", "test-key", "--tmdb-api-base", &server.uri()]);
    let (status, body) = get(&st, "/3/search/tv?query=zzz").await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(body["status_code"], 11);
}

#[tokio::test]
async fn tmdb_season_success_passes_through() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/tv/1396/season/2"))
        .and(query_param("api_key", "test-key"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "episodes": [{ "episode_number": 1, "name": "Pilot", "runtime": 47 }]
        })))
        .expect(1)
        .mount(&server)
        .await;

    let st = state(&["--tmdb-api-key", "test-key", "--tmdb-api-base", &server.uri()]);
    let (status, body) = get(&st, "/3/tv/1396/season/2").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["episodes"][0]["name"], "Pilot");
}

// ── TVDB ──

fn tvdb_login_mock() -> Mock {
    Mock::given(method("POST")).and(path("/login")).respond_with(
        ResponseTemplate::new(200).set_body_json(json!({ "data": { "token": "jwt-test" } })),
    )
}

#[tokio::test]
async fn tvdb_series_detail_uses_minted_bearer_and_passes_payload() {
    let server = MockServer::start().await;
    tvdb_login_mock().expect(1).mount(&server).await;
    Mock::given(method("GET"))
        .and(path("/series/81797"))
        .and(header("authorization", "Bearer jwt-test"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "status": "success",
            "data": { "id": 81797, "name": "ワンピース",
                      "image": "https://artworks.thetvdb.com/banners/posters/x.jpg" }
        })))
        .expect(1)
        .mount(&server)
        .await;

    let st = state(&[
        "--tvdb-api-key",
        "real-key",
        "--tvdb-api-base",
        &server.uri(),
        "--caache-base-url",
        "https://img.example",
    ]);
    let (status, body) = get(&st, "/v4/series/81797").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["name"], "ワンピース");
    assert_eq!(
        body["data"]["image"],
        "https://img.example/_ia/artworks.thetvdb.com/banners/posters/x.jpg"
    );
}

#[tokio::test]
async fn tvdb_extended_movie_and_episodes_routes_hit_expected_upstream_paths() {
    let server = MockServer::start().await;
    tvdb_login_mock().mount(&server).await;
    Mock::given(method("GET"))
        .and(path("/series/81797/extended"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": { "id": 81797, "remoteIds": [{ "id": "tt0388629", "sourceName": "IMDB" }] }
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/movies/42/extended"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "data": { "id": 42 } })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/series/81797/episodes/official/eng"))
        .and(query_param("page", "0"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": { "episodes": [{ "id": 1, "name": "Pilot" }] },
            "links": { "next": null }
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/series/81797/episodes/default"))
        .and(query_param("page", "0"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": { "episodes": [{ "id": 1 }] },
            "links": { "next": null }
        })))
        .expect(1)
        .mount(&server)
        .await;

    let st = state(&["--tvdb-api-key", "real-key", "--tvdb-api-base", &server.uri()]);
    let (status, body) = get(&st, "/v4/series/series-81797/extended").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["remoteIds"][0]["id"], "tt0388629");

    let (status, body) = get(&st, "/tvdb/v4/movies/42").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["id"], 42);

    let (status, body) = get(&st, "/v4/series/81797/episodes/default").await;
    assert_eq!(status, StatusCode::OK);
    assert!(body["links"]["next"].is_null(), "pagination stop signal must survive");

    let (status, body) = get(&st, "/v4/series/81797/episodes/official/eng").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["episodes"][0]["name"], "Pilot");
}

#[tokio::test]
async fn tvdb_search_wraps_live_data_and_upstream_error_is_502() {
    let server = MockServer::start().await;
    tvdb_login_mock().mount(&server).await;
    Mock::given(method("GET"))
        .and(path("/search"))
        .and(query_param("type", "series"))
        .and(query_param("query", "one piece"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": [{ "tvdb_id": "81797", "name": "One Piece", "aliases": ["ワンピース"] }]
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/series/500"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;

    let st = state(&["--tvdb-api-key", "real-key", "--tvdb-api-base", &server.uri()]);
    let (status, body) = get(&st, "/v4/search?type=series&query=one%20piece").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "success");
    assert_eq!(body["data"][0]["tvdb_id"], "81797");
    assert_eq!(body["data"][0]["aliases"][0], "ワンピース");

    let (status, body) = get(&st, "/v4/series/500").await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(body["status"], "failure");
}

// ── fanart ──

#[tokio::test]
async fn fanart_success_passes_through_and_rewrites_assets() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/music/11111111-1111-4111-8111-111111111111"))
        .and(query_param("api_key", "project-key"))
        .and(query_param("client_key", "personal-key"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "Seaside Radio",
            "mbid_id": "11111111-1111-4111-8111-111111111111",
            "artistthumb": [
                { "id": "1", "url": "https://assets.fanart.tv/fanart/music/a/x.jpg", "likes": "3" }
            ]
        })))
        .expect(1)
        .mount(&server)
        .await;

    let st = state(&[
        "--fanart-api-key",
        "project-key",
        "--fanart-personal-api-key",
        "personal-key",
        "--fanart-api-base",
        &server.uri(),
        "--caache-base-url",
        "https://img.example",
    ]);
    let (status, body) = get(&st, "/v3/music/11111111-1111-4111-8111-111111111111").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["name"], "Seaside Radio");
    assert_eq!(
        body["artistthumb"][0]["url"],
        "https://img.example/_ia/assets.fanart.tv/fanart/music/a/x.jpg"
    );
}

#[tokio::test]
async fn fanart_404_passes_through_and_5xx_becomes_502() {
    let server = MockServer::start().await;
    let miss = json!({ "status": "error", "error message": "id not found" });
    Mock::given(method("GET"))
        .and(path("/movies/603"))
        .respond_with(ResponseTemplate::new(404).set_body_json(miss.clone()))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/tv/81797"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/music/albums/11111111-1111-4111-8111-111111111111"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "albums": {} })))
        .expect(1)
        .mount(&server)
        .await;

    let st = state(&["--fanart-api-key", "project-key", "--fanart-api-base", &server.uri()]);
    let (status, body) = get(&st, "/v3/movies/603").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body, miss);

    let (status, body) = get(&st, "/fanart/v3/tv/81797").await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(body["status"], "error");
    assert_eq!(body["error message"], "fanart.tv upstream error");

    let (status, body) = get(&st, "/v3/music/albums/11111111-1111-4111-8111-111111111111").await;
    assert_eq!(status, StatusCode::OK);
    assert!(body["albums"].is_object());
}

#[tokio::test]
async fn an_unknown_id_is_404_and_a_rate_limit_429_in_the_provider_shape() {
    let server = MockServer::start().await;
    tvdb_login_mock().mount(&server).await;
    let gone =
        |p: &str| Mock::given(method("GET")).and(path(p)).respond_with(ResponseTemplate::new(404));
    let busy = |p: &str| {
        Mock::given(method("GET"))
            .and(path(p))
            .respond_with(ResponseTemplate::new(429).insert_header("retry-after", "7"))
    };
    for p in ["/movie/1", "/tv/1/season/1", "/series/1", "/movies/1/extended"] {
        gone(p).mount(&server).await;
    }
    for p in ["/movie/2", "/series/2"] {
        busy(p).mount(&server).await;
    }
    Mock::given(method("GET"))
        .and(path("/movie/3"))
        .respond_with(ResponseTemplate::new(401))
        .mount(&server)
        .await;
    let st = state(&[
        "--tmdb-api-key",
        "test-key",
        "--tmdb-api-base",
        &server.uri(),
        "--tvdb-api-key",
        "real-key",
        "--tvdb-api-base",
        &server.uri(),
    ]);
    for p in ["/3/movie/1", "/3/tv/1/season/1"] {
        let (status, body) = get(&st, p).await;
        assert_eq!((status, &body["status_code"]), (StatusCode::NOT_FOUND, &json!(34)), "{p}");
    }
    for p in ["/v4/series/1", "/v4/movies/1"] {
        let (status, body) = get(&st, p).await;
        assert_eq!((status, &body["status"]), (StatusCode::NOT_FOUND, &json!("failure")), "{p}");
    }
    for p in ["/3/movie/2", "/v4/series/2"] {
        let resp = send(&st, "GET", p).await;
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS, "{p}");
        assert_eq!(resp.headers().get("retry-after").unwrap(), "7", "{p}");
    }
    let (status, _) = get(&st, "/3/movie/3").await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "a refused server key is not the client's fault");
}

// ── DB-gated cache-first round trips ──

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn tmdb_detail_second_call_is_served_from_cache() {
    let db = provider_db("tmdb").await;
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/movie/603"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": 603, "title": "The Matrix",
            "external_ids": { "imdb_id": "tt0133093" },
            "release_dates": { "results": [] }
        })))
        .expect(1)
        .mount(&server)
        .await;

    let st = state(&[
        "--tmdb-api-key",
        "test-key",
        "--tmdb-api-base",
        &server.uri(),
        "--tmdb-database-url",
        &db,
    ]);
    for round in 1..=2 {
        let (status, body) = get(&st, "/3/movie/603").await;
        assert_eq!(status, StatusCode::OK, "round {round}");
        assert_eq!(body["title"], "The Matrix", "round {round}");
    }
    let pool = shirabe::db::connect(&db, 1).await.unwrap();
    let rows: i64 =
        sqlx::query_scalar("SELECT count(*) FROM tmdb_cache").fetch_one(&pool).await.unwrap();
    assert_eq!(rows, 1);
    pool.close().await;
}

/// Upstream fails twice, then recovers: both failed rounds must reach upstream and say so, and
/// only the recovered answer may be cached.
async fn assert_failed_search_is_not_cached(db: &str) {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/search/movie"))
        .respond_with(ResponseTemplate::new(500))
        .up_to_n_times(2)
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/search/movie"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "results": [{
                "id": 603, "title": "The Matrix", "original_title": "The Matrix",
                "release_date": "1999-03-30", "overview": "hacker", "popularity": 52.4
            }]
        })))
        .expect(1)
        .mount(&server)
        .await;

    let st = state(&[
        "--tmdb-api-key",
        "test-key",
        "--tmdb-api-base",
        &server.uri(),
        "--tmdb-database-url",
        db,
    ]);
    let pool = shirabe::db::connect(db, 1).await.unwrap();
    let cached_rows =
        || sqlx::query_scalar::<_, i64>("SELECT count(*) FROM tmdb_cache").fetch_one(&pool);

    for round in 1..=2 {
        let (status, body) = get(&st, "/3/search/movie?query=matrix").await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "round {round}");
        assert_eq!(body["results"], json!(null), "round {round}");
        let upstream_calls = server.received_requests().await.unwrap().len();
        assert_eq!(upstream_calls, round, "round {round} must reach upstream");
        assert_eq!(cached_rows().await.unwrap(), 0, "round {round}");
    }
    for round in 3..=4 {
        let (status, body) = get(&st, "/3/search/movie?query=matrix").await;
        assert_eq!(status, StatusCode::OK, "round {round}");
        assert_eq!(body["results"][0]["release_date"], "1999-03-30", "round {round}");
        assert_eq!(cached_rows().await.unwrap(), 1, "round {round}");
    }
    pool.close().await;
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn tmdb_search_thin_local_result_is_not_served_when_upstream_fails() {
    let db = provider_db("tmdb").await;
    let pool = shirabe::db::connect(&db, 1).await.unwrap();
    sqlx::query(
        "INSERT INTO tmdb_id_index (id, kind, name, popularity, adult)
         VALUES (603, 'movie', 'The Matrix', 50, false)",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;

    assert_failed_search_is_not_cached(&db).await;
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn tmdb_search_is_not_cached_when_index_and_upstream_fail() {
    let db = provider_db("tmdb").await;
    let pool = shirabe::db::connect(&db, 1).await.unwrap();
    sqlx::query("DROP TABLE tmdb_id_index").execute(&pool).await.unwrap();
    pool.close().await;

    assert_failed_search_is_not_cached(&db).await;
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn tvdb_series_second_call_is_served_from_cache() {
    let db = provider_db("tvdb").await;
    let server = MockServer::start().await;
    tvdb_login_mock().expect(1).mount(&server).await;
    Mock::given(method("GET"))
        .and(path("/series/81797"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": { "id": 81797, "name": "One Piece" }
        })))
        .expect(1)
        .mount(&server)
        .await;

    let st = state(&[
        "--tvdb-api-key",
        "real-key",
        "--tvdb-api-base",
        &server.uri(),
        "--tvdb-database-url",
        &db,
    ]);
    for round in 1..=2 {
        let (status, body) = get(&st, "/v4/series/81797").await;
        assert_eq!(status, StatusCode::OK, "round {round}");
        assert_eq!(body["data"]["name"], "One Piece", "round {round}");
    }
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn fanart_music_second_call_is_served_from_cache() {
    let db = provider_db("fanart").await;
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/music/11111111-1111-4111-8111-111111111111"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "name": "Seaside Radio" })))
        .expect(1)
        .mount(&server)
        .await;

    let st = state(&[
        "--fanart-api-key",
        "project-key",
        "--fanart-api-base",
        &server.uri(),
        "--fanart-database-url",
        &db,
    ]);
    for round in 1..=2 {
        let (status, body) = get(&st, "/v3/music/11111111-1111-4111-8111-111111111111").await;
        assert_eq!(status, StatusCode::OK, "round {round}");
        assert_eq!(body["name"], "Seaside Radio", "round {round}");
    }
}

#[tokio::test]
async fn tvdb_login_route_never_proxies_client_credentials() {
    let server = MockServer::start().await;
    let st = state(&["--tvdb-api-key", "real-key", "--tvdb-api-base", &server.uri()]);
    let resp = send(&st, "POST", "/v4/login").await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(
        server.received_requests().await.unwrap().is_empty(),
        "/v4/login must mint locally, never call upstream"
    );
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn a_missing_title_and_an_ignored_section_are_asked_upstream_once() {
    let films = provider_db("tmdb").await;
    let series = provider_db("tvdb").await;
    let server = MockServer::start().await;
    tvdb_login_mock().mount(&server).await;
    for p in ["/movie/404", "/series/404"] {
        Mock::given(method("GET"))
            .and(path(p))
            .respond_with(ResponseTemplate::new(404))
            .expect(1)
            .mount(&server)
            .await;
    }
    Mock::given(method("GET"))
        .and(path("/movie/603"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": 603, "title": "The Matrix", "external_ids": {}, "release_dates": {}
        })))
        .expect(1)
        .mount(&server)
        .await;
    let st = state(&[
        "--tmdb-api-key",
        "test-key",
        "--tmdb-api-base",
        &server.uri(),
        "--tmdb-database-url",
        &films,
        "--tvdb-api-key",
        "real-key",
        "--tvdb-api-base",
        &server.uri(),
        "--tvdb-database-url",
        &series,
    ]);
    for round in 1..=2 {
        for p in ["/3/movie/404", "/v4/series/404"] {
            assert_eq!(get(&st, p).await.0, StatusCode::NOT_FOUND, "{p} round {round}");
        }
        let (status, body) = get(&st, "/3/movie/603?append_to_response=bogus").await;
        assert_eq!(status, StatusCode::OK, "round {round}");
        assert!(body.get("_shirabe_absent_appends").is_none(), "round {round}: {body}");
    }
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn a_search_that_found_nothing_is_asked_again_after_six_hours() {
    for (provider, search, empty, list) in [
        ("tmdb", "/3/search/movie?query=new", json!({ "results": [] }), "results"),
        ("tvdb", "/v4/search?type=series&query=new", json!({ "data": [] }), "data"),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({ "data": { "token": "t" } })),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_json(empty))
            .expect(2)
            .mount(&server)
            .await;
        let db = provider_db(provider).await;
        let st = state(&[
            &format!("--{provider}-api-key"),
            "test-key",
            &format!("--{provider}-api-base"),
            &server.uri(),
            &format!("--{provider}-database-url"),
            &db,
        ]);
        let pool = shirabe::db::connect(&db, 1).await.unwrap();
        for hours in [0, 5, 7] {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {provider}_cache SET fetched_at = now() - interval '{hours} hours'"
            )))
            .execute(&pool)
            .await
            .unwrap();
            let (status, body) = get(&st, search).await;
            assert_eq!((status, &body[list]), (StatusCode::OK, &json!([])), "{provider}");
        }
        pool.close().await;
    }
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn an_imdb_or_tvdb_id_leads_to_the_tmdb_title_and_an_unknown_one_is_asked_again() {
    let server = MockServer::start().await;
    let buffy = json!({
        "movie_results": [], "person_results": [], "tv_episode_results": [],
        "tv_results": [{ "id": 95, "media_type": "tv", "name": "Buffy the Vampire Slayer" }],
        "tv_season_results": []
    });
    let nothing = json!({
        "movie_results": [], "person_results": [], "tv_episode_results": [],
        "tv_results": [], "tv_season_results": []
    });
    for (id, source, body, calls) in [
        ("tt0118276", "imdb_id", &buffy, 1),
        ("70327", "tvdb_id", &buffy, 1),
        ("tt9999999", "imdb_id", &nothing, 2),
    ] {
        Mock::given(method("GET"))
            .and(path(format!("/find/{id}")))
            .and(query_param("external_source", source))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .expect(calls)
            .mount(&server)
            .await;
    }
    let db = provider_db("tmdb").await;
    let st = state(&[
        "--tmdb-api-key",
        "test-key",
        "--tmdb-api-base",
        &server.uri(),
        "--tmdb-database-url",
        &db,
    ]);
    let pool = shirabe::db::connect(&db, 1).await.unwrap();
    for hours in [0, 5, 7] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE tmdb_cache SET fetched_at = now() - interval '{hours} hours'"
        )))
        .execute(&pool)
        .await
        .unwrap();
        for (query, expected) in [
            ("tt0118276?external_source=imdb_id", &buffy),
            ("70327?external_source=tvdb_id", &buffy),
            ("tt9999999?external_source=imdb_id", &nothing),
        ] {
            let answer = get(&st, &format!("/3/find/{query}")).await;
            assert_eq!(answer, (StatusCode::OK, expected.clone()), "{query}");
        }
    }
    for bad in [
        "tt12x?external_source=imdb_id",
        "95?external_source=imdb_id",
        "tt0118276",
        "95?external_source=facebook_id",
    ] {
        assert_eq!(get(&st, &format!("/3/find/{bad}")).await.0, StatusCode::BAD_REQUEST, "{bad}");
    }
    pool.close().await;
}

#[tokio::test]
async fn a_thetvdb_link_name_leads_to_its_record() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "data": { "token": "t" } })))
        .mount(&server)
        .await;
    for kind in ["series", "movies"] {
        Mock::given(method("GET"))
            .and(path(format!("/{kind}/slug/some-title-2")))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({ "status": "success", "data": { "id": 7 } })),
            )
            .expect(1)
            .mount(&server)
            .await;
    }
    let st = state(&["--tvdb-api-key", "test-key", "--tvdb-api-base", &server.uri()]);
    for kind in ["series", "movies"] {
        let (status, body) = get(&st, &format!("/v4/{kind}/slug/some-title-2")).await;
        assert_eq!((status, &body["data"]["id"]), (StatusCode::OK, &json!(7)));
        let bad = get(&st, &format!("/v4/{kind}/slug/a%2F..%2Fb")).await;
        assert_eq!(bad.0, StatusCode::BAD_REQUEST);
    }
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn a_running_series_is_asked_again_after_half_a_day_and_survives_an_outage() {
    let server = MockServer::start().await;
    let recent = shirabe::date::days_ago(3);
    let answers = [
        ("tv/1", json!({ "id": 1, "status": "Returning Series" }), 2),
        ("tv/2", json!({ "id": 2, "status": "Ended" }), 1),
        ("tv/1/season/6", json!({ "episodes": [{ "air_date": recent }] }), 2),
        ("tv/1/season/1", json!({ "episodes": [{ "air_date": "2020-10-02" }] }), 1),
    ];
    for (route, body, calls) in &answers {
        Mock::given(method("GET"))
            .and(path(format!("/{route}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        if *calls == 2 {
            Mock::given(method("GET"))
                .and(path(format!("/{route}")))
                .respond_with(ResponseTemplate::new(503))
                .expect(1)
                .mount(&server)
                .await;
        }
    }
    let db = provider_db("tmdb").await;
    let st = state(&[
        "--tmdb-api-key",
        "test-key",
        "--tmdb-api-base",
        &server.uri(),
        "--tmdb-database-url",
        &db,
    ]);
    let pool = shirabe::db::connect(&db, 1).await.unwrap();
    for hours in [0, 13] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE tmdb_cache SET fetched_at = now() - interval '{hours} hours'"
        )))
        .execute(&pool)
        .await
        .unwrap();
        for (route, body, _) in &answers {
            let answer = get(&st, &format!("/3/{route}")).await;
            assert_eq!(answer, (StatusCode::OK, body.clone()), "{route} after {hours} hours");
        }
    }
    let calls = server.received_requests().await.unwrap().len();
    assert_eq!(calls, 6, "ended series and old seasons stay remembered");
    pool.close().await;
}
