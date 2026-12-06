//! DB-free behavioural coverage: every mount answers with the right status AND
//! body shape (error contracts, static payloads, graceful degradation), not just
//! non-404.

mod common;

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::response::Response;
use common::{body_json, get, send, state};
use serde_json::Value;
use shirabe::{AppState, build_router};
use tower::ServiceExt;

#[tokio::test]
async fn health_reports_db_failure_as_500_error_shape() {
    let st = state(&[]);
    for path in ["/health", "/healthz", "/ws/2", "/musicbrainz/ws/2", "/music/ws/2"] {
        let (status, body) = get(&st, path).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{path}");
        assert_eq!(body["error"], "internal database error", "{path}");
    }
}

#[tokio::test]
async fn health_sources_always_answers_with_report_shape() {
    let st = state(&[]);
    let (status, body) = get(&st, "/health/sources").await;
    assert_eq!(status, StatusCode::OK);
    let sources = body["sources"].as_array().expect("sources array");
    assert_ne!(sources.len(), 0);
    for s in sources {
        assert!(s["id"].is_string(), "source entry: {s}");
        assert!(s["healthy"].is_boolean(), "source entry: {s}");
        assert!(s["reachable"].is_boolean(), "source entry: {s}");
    }
}

#[tokio::test]
async fn ws2_search_missing_query_is_400_across_mounts() {
    let st = state(&[]);
    let cases = [
        ("/ws/2/artist", "missing query"),
        ("/musicbrainz/ws/2/artist", "missing query"),
        ("/music/artist", "missing query"),
        ("/music/ws/2/artist", "missing query"),
        ("/ws/2/release", "missing release title"),
        ("/music/release", "missing release title"),
        ("/ws/2/recording", "missing recording title"),
        ("/music/recording", "missing recording title"),
    ];
    for (path, msg) in cases {
        let (status, body) = get(&st, path).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
        assert_eq!(body["error"], msg, "{path}");
    }
}

#[tokio::test]
async fn ws2_bad_limit_and_offset_are_json_400() {
    let st = state(&[]);
    for path in [
        "/ws/2/artist?query=radiohead&limit=abc",
        "/musicbrainz/ws/2/artist?query=radiohead&offset=abc",
        "/music/artist?query=radiohead&limit=abc",
        "/ws/2/release-group?artist=00000000-0000-0000-0000-000000000000&limit=x",
    ] {
        let resp = send(&st, "GET", path).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{path}");
        let ct = resp.headers()["content-type"].to_str().unwrap().to_owned();
        assert!(ct.starts_with("application/json"), "{path}: {ct}");
        let body = body_json(resp).await;
        let msg = body["error"].as_str().unwrap_or_else(|| panic!("{path}: {body}"));
        assert!(msg.contains("Failed to deserialize query string"), "{path}: {msg}");
    }
}

#[tokio::test]
async fn ws2_malformed_mbid_is_400() {
    let st = state(&[]);
    for path in [
        "/ws/2/artist/not-a-uuid",
        "/ws/2/release/not-a-uuid",
        "/ws/2/recording/not-a-uuid",
        "/ws/2/release-group/not-a-uuid",
        "/musicbrainz/ws/2/artist/not-a-uuid",
        "/music/release/not-a-uuid",
        "/ws/2/release?query=arid:not-a-uuid",
    ] {
        let (status, body) = get(&st, path).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
        let msg = body["error"].as_str().unwrap_or_default();
        assert!(msg.contains("invalid mbid"), "{path}: {msg}");
    }
}

#[tokio::test]
async fn release_group_browse_requires_artist_param() {
    let st = state(&[]);
    let (status, body) = get(&st, "/ws/2/release-group").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"], "missing artist");
    let (status, body) = get(&st, "/music/release-group?artist=nope").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["error"].as_str().unwrap().contains("invalid mbid"));
}

#[tokio::test]
async fn wrong_method_and_unknown_route_shapes() {
    let st = state(&[]);
    let resp = send(&st, "POST", "/ws/2/artist").await;
    assert_eq!(resp.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(body_json(resp).await["error"], "shirabe: method not allowed: POST /ws/2/artist");

    let resp = send(&st, "GET", "/v4/login").await;
    assert_eq!(resp.status(), StatusCode::METHOD_NOT_ALLOWED);

    let resp = send(&st, "GET", "/tmdb/3/nope").await;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    assert_eq!(body_json(resp).await["error"], "shirabe: no such route: GET /tmdb/3/nope");
}

#[tokio::test]
async fn tmdb_configuration_is_static_and_mounted_twice() {
    let st = state(&[]);
    for path in ["/3/configuration", "/tmdb/3/configuration"] {
        let (status, body) = get(&st, path).await;
        assert_eq!(status, StatusCode::OK, "{path}");
        assert_eq!(body["images"]["secure_base_url"], "https://image.tmdb.org/t/p/", "{path}");
        assert!(body["images"]["poster_sizes"].as_array().is_some_and(|a| !a.is_empty()));
        assert!(body["change_keys"].is_array());
    }
}

#[tokio::test]
async fn tmdb_search_error_contract() {
    let st = state(&[]);
    let (status, body) = get(&st, "/3/search/movie").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["status_code"], 22);
    assert!(body["status_message"].is_string());

    let (status, body) = get(&st, "/3/search/tv?query=title!%3D%22x%22").await;
    assert_eq!(status, StatusCode::OK, "unanswerable query degrades to empty envelope");
    assert_eq!(body["results"], Value::Array(vec![]));
    assert_eq!(body["total_results"], 0);
    assert_eq!(body["page"], 1);

    let (status, body) = get(&st, "/tmdb/3/search/movie?query=zzz").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "no key + no local index");
    assert_eq!(body["status_code"], 7);
}

#[tokio::test]
async fn tmdb_detail_error_contract() {
    let st = state(&[]);
    let (status, body) = get(&st, "/3/movie/not-a-number").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["status_code"], 34);

    for path in ["/3/movie/603", "/3/tv/1396", "/tmdb/3/tv/1396", "/3/tv/1396/season/1"] {
        let (status, body) = get(&st, path).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}");
        assert_eq!(body["status_code"], 7, "{path}");
        assert_eq!(body["status_message"], "TMDB source not configured", "{path}");
    }

    for path in [
        "/3/tv/1396/season/one",
        "/3/tv/1396/season/10000",
        "/3/tv/1/season/-1",
        "/3/tv/0/season/1",
    ] {
        let (status, body) = get(&st, path).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
        assert_eq!(body["status_code"], 34, "{path}");
    }
}

#[tokio::test]
async fn tvdb_login_and_error_contract() {
    let st = state(&[]);
    let resp = send(&st, "POST", "/v4/login").await;
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = body_json(resp).await;
    assert_eq!(body["status"], "failure");

    let keyed = state(&["--tvdb-api-key", "k"]);
    for path in ["/v4/login", "/tvdb/v4/login"] {
        let resp = send(&keyed, "POST", path).await;
        assert_eq!(resp.status(), StatusCode::OK, "{path}");
        let body = body_json(resp).await;
        assert!(body["data"]["token"].is_string(), "{path}");
    }

    let (status, body) = get(&st, "/v4/search").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["status"], "failure");

    let (status, body) = get(&st, "/v4/search?query=title!%3D%22x%22").await;
    assert_eq!(status, StatusCode::OK, "unanswerable query degrades to empty data");
    assert_eq!(body["status"], "success");
    assert_eq!(body["data"], Value::Array(vec![]));

    for path in [
        "/v4/search?query=zzz",
        "/v4/series/1396",
        "/tvdb/v4/series/1396",
        "/v4/series/1396/extended",
        "/v4/series/1396/episodes/default",
        "/v4/series/1396/episodes/official/eng",
        "/v4/movies/42",
    ] {
        let (status, body) = get(&st, path).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}");
        assert_eq!(body["status"], "failure", "{path}");
    }

    for path in [
        "/v4/series/abc",
        "/v4/series/abc/extended",
        "/v4/series/abc/episodes/default",
        "/v4/series/abc/episodes/official/eng",
        "/v4/series/1396/episodes/official/e%20ng",
        "/v4/series/1396/episodes/..",
        "/v4/series/1396/episodes/x%2F..%2F..%2Fsearch%3Fquery%3Dx",
        "/v4/series/1396/episodes/de%3Ffault/eng",
        "/v4/series/1396/episodes/default?season=1:0&page=x",
        "/v4/series/1396/episodes/default?page=-1",
        "/v4/movies/abc",
    ] {
        let (status, body) = get(&st, path).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
        assert_eq!(body["status"], "failure", "{path}");
    }
}

#[tokio::test]
async fn fanart_not_configured_contract_on_every_route() {
    let st = state(&[]);
    for path in [
        "/v3/music/11111111-1111-4111-8111-111111111111",
        "/v3/music/albums/11111111-1111-4111-8111-111111111111",
        "/v3/movies/603",
        "/v3/tv/81797",
        "/fanart/v3/music/11111111-1111-4111-8111-111111111111",
        "/fanart/v3/tv/81797",
    ] {
        let (status, body) = get(&st, path).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}");
        assert_eq!(body["status"], "error", "{path}");
        assert!(body["error message"].is_string(), "{path}");
    }
}

#[tokio::test]
async fn fanart_rejects_ids_that_would_escape_the_upstream_path() {
    let st = state(&[]);
    for path in ["/v3/movies/..%2F..%2Fanything", "/v3/tv/1%3Fx=y", "/v3/music/a%20b"] {
        let (status, body) = get(&st, path).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
        assert_eq!(body["status"], "error", "{path}");
    }
}

#[tokio::test]
async fn coverart_ia_guard_rejects_private_hosts_on_both_mounts() {
    let st = state(&[]);
    for path in [
        "/_ia/127.0.0.1/some/image.jpg",
        "/_ia/10.0.0.1/some/image.jpg",
        "/coverart/_ia/127.0.0.1/some/image.jpg",
        "/_ia/localhost:9999/explicit/port.jpg",
    ] {
        let resp = send(&st, "GET", path).await;
        assert_eq!(resp.status(), StatusCode::FORBIDDEN, "{path}");
    }
}

#[tokio::test]
async fn version_reports_the_crate_version() {
    let (status, body) = get(&state(&[]), "/version").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::json!({ "version": env!("CARGO_PKG_VERSION") }));
}

async fn ia_from(st: &Arc<AppState>, path: &str, client: &str) -> Response {
    let req = Request::builder().uri(path).header("x-forwarded-for", format!("10.9.9.9, {client}"));
    build_router(st.clone()).oneshot(req.body(Body::empty()).unwrap()).await.unwrap()
}

#[tokio::test]
async fn ia_is_rate_limited_per_forwarded_client_on_both_mounts() {
    let st = state(&[
        "--ia-rate-limit-per-sec",
        "1",
        "--ia-rate-limit-burst",
        "2",
        "--trust-x-forwarded-for",
    ]);
    let ia = "/_ia/127.0.0.1/x.jpg";
    assert_eq!(ia_from(&st, ia, "198.51.100.1").await.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        ia_from(&st, "/coverart/_ia/127.0.0.1/x.jpg", "198.51.100.1").await.status(),
        StatusCode::FORBIDDEN
    );
    let limited = ia_from(&st, ia, "198.51.100.1").await;
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(limited.headers()["retry-after"], "1");
    assert_eq!(body_json(limited).await["error"], "shirabe: rate limited");

    assert_eq!(ia_from(&st, ia, "198.51.100.2").await.status(), StatusCode::FORBIDDEN);
    for path in ["/health/sources", "/version", "/3/configuration"] {
        assert_eq!(ia_from(&st, path, "198.51.100.1").await.status(), StatusCode::OK, "{path}");
    }
}

#[tokio::test]
async fn ia_rate_limit_zero_disables_it() {
    let st = state(&["--ia-rate-limit-per-sec", "0", "--ia-rate-limit-burst", "1"]);
    for _ in 0..5 {
        assert_eq!(send(&st, "GET", "/_ia/127.0.0.1/x.jpg").await.status(), StatusCode::FORBIDDEN);
    }
}

#[tokio::test]
async fn oversized_request_body_is_rejected() {
    let st = state(&["--debug-ui", "--debug-ui-token", "s3cret"]);
    let body = format!(r#"{{"name":"{}"}}"#, "x".repeat(shirabe::MAX_REQUEST_BODY_BYTES));
    let req = Request::builder()
        .method("POST")
        .uri("/debug/run")
        .header("authorization", "Bearer s3cret")
        .header("content-type", "application/json")
        .body(Body::from(body))
        .unwrap();
    let resp = build_router(st).oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
}

async fn debug_get(st: &Arc<AppState>, bearer: Option<&str>) -> Response {
    let mut req = Request::builder().method("GET").uri("/debug/queries");
    if let Some(b) = bearer {
        req = req.header("authorization", format!("Bearer {b}"));
    }
    build_router(st.clone()).oneshot(req.body(Body::empty()).unwrap()).await.unwrap()
}

#[tokio::test]
async fn debug_ui_is_absent_when_disabled() {
    let st = state(&["--debug-ui-token", "s3cret"]);
    assert_eq!(debug_get(&st, Some("s3cret")).await.status(), StatusCode::NOT_FOUND);
    let (status, _) = get(&st, "/debug/queries").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn debug_ui_is_absent_when_enabled_without_token() {
    for st in [state(&["--debug-ui"]), state(&["--debug-ui", "--debug-ui-token", ""])] {
        let (status, body) = get(&st, "/debug/queries").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(body["error"].is_string());
        let resp = send(&st, "POST", "/debug/run").await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }
}

#[tokio::test]
async fn debug_ui_requires_matching_bearer() {
    let st = state(&["--debug-ui", "--debug-ui-token", "s3cret"]);
    for bearer in [None, Some("wrong"), Some("s3cre"), Some("s3cret!")] {
        let resp = debug_get(&st, bearer).await;
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "{bearer:?}");
        assert_eq!(body_json(resp).await["error"], "unauthorized", "{bearer:?}");
    }
    let resp = send(&st, "POST", "/debug/run").await;
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    let resp = debug_get(&st, Some("s3cret")).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let ct = resp.headers()["content-type"].to_str().unwrap().to_owned();
    assert!(ct.starts_with("text/html"), "{ct}");
}

#[tokio::test]
async fn ws2_search_failures_are_never_cached() {
    let st = state(&[]);
    for path in [
        "/ws/2/release",
        "/ws/2/release?query=harbour%20lights",
        "/ws/2/artist?query=seaside",
        "/ws/2/recording?query=lighthouse",
    ] {
        let (status, body) = get(&st, path).await;
        assert!(status.is_client_error() || status.is_server_error(), "{path}: {status}");
        assert!(body["error"].is_string(), "{path}");
    }
    assert!(st.search_cache.is_empty(), "400s and 500s must not populate the search cache");
}
