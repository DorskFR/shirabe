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
