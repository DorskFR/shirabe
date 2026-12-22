//! Cover Art proxy behaviour against a mock upstream: redirect rewriting, disk
//! manifest/byte caching (mount-invariant across `/coverart/...` and root), and
//! the `/_ia` byte layer via the insecure test seam. DB-free.

mod common;

use std::sync::Arc;
use std::time::Duration;

use axum::http::StatusCode;
use common::{body_bytes, send, state};
use serde_json::json;
use shirabe::AppState;
use shirabe::facades::coverart::MAX_BODY_BYTES;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn coverart_state(upstream: &str, cache_dir: &tempfile::TempDir, insecure: bool) -> Arc<AppState> {
    let dir = cache_dir.path().to_str().unwrap().to_string();
    let mut args = vec!["--coverart-upstream-base", upstream, "--coverart-cache-dir", dir.as_str()];
    if insecure {
        args.push("--coverart-insecure-ia");
    }
    state(&args)
}

#[tokio::test]
async fn redirect_location_is_rewritten_to_local_ia() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/release/33333333-3333-4333-8333-333333333333/front-500"))
        .respond_with(
            ResponseTemplate::new(307)
                .insert_header("location", "https://archive.org/download/mbid-x/front.jpg"),
        )
        .expect(1)
        .mount(&server)
        .await;

    let dir = tempfile::tempdir().unwrap();
    let st = coverart_state(&server.uri(), &dir, false);
    for (mount, cache) in [("", "MISS"), ("/coverart", "HIT"), ("", "HIT")] {
        let resp = send(
            &st,
            "GET",
            &format!("{mount}/release/33333333-3333-4333-8333-333333333333/front-500"),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::TEMPORARY_REDIRECT, "mount {mount:?}");
        assert_eq!(
            resp.headers().get("location").unwrap(),
            "/_ia/archive.org/download/mbid-x/front.jpg",
            "mount {mount:?}"
        );
        assert_eq!(resp.headers().get("x-cache-status").unwrap(), cache);
    }
}

#[tokio::test]
async fn a_redirect_to_a_refused_host_is_not_cached() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/release/33333333-3333-4333-8333-333333333333/back"))
        .respond_with(
            ResponseTemplate::new(307).insert_header("location", "https://evil.example/x.jpg"),
        )
        .expect(2)
        .mount(&server)
        .await;
    let dir = tempfile::tempdir().unwrap();
    let st = coverart_state(&server.uri(), &dir, false);
    for _ in 0..2 {
        let resp = send(&st, "GET", "/release/33333333-3333-4333-8333-333333333333/back").await;
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    }
}

#[tokio::test]
async fn manifest_is_cached_across_both_mount_forms() {
    let server = MockServer::start().await;
    let manifest = json!({ "images": [{ "front": true }] });
    Mock::given(method("GET"))
        .and(path("/release/33333333-3333-4333-8333-333333333333"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(manifest.clone())
                .insert_header("content-type", "application/json"),
        )
        .expect(1)
        .mount(&server)
        .await;

    let dir = tempfile::tempdir().unwrap();
    let st = coverart_state(&server.uri(), &dir, false);

    let first = send(&st, "GET", "/coverart/release/33333333-3333-4333-8333-333333333333").await;
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(first.headers().get("x-cache-status").unwrap(), "MISS");
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body_bytes(first).await).unwrap(),
        manifest
    );

    let second = send(&st, "GET", "/release/33333333-3333-4333-8333-333333333333").await;
    assert_eq!(second.status(), StatusCode::OK);
    assert_eq!(second.headers().get("x-cache-status").unwrap(), "HIT");
    assert_eq!(second.headers().get("content-type").unwrap(), "application/json");
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body_bytes(second).await).unwrap(),
        manifest
    );
}

#[tokio::test]
async fn release_group_404_is_negative_cached() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/release-group/22222222-2222-4222-8222-222222222222"))
        .respond_with(ResponseTemplate::new(404).set_body_json(json!({ "error": "not found" })))
        .expect(1)
        .mount(&server)
        .await;

    let dir = tempfile::tempdir().unwrap();
    let st = coverart_state(&server.uri(), &dir, false);
    let first = send(&st, "GET", "/release-group/22222222-2222-4222-8222-222222222222").await;
    assert_eq!(first.status(), StatusCode::NOT_FOUND);
    assert_eq!(first.headers().get("x-cache-status").unwrap(), "MISS");
    let second =
        send(&st, "GET", "/coverart/release-group/22222222-2222-4222-8222-222222222222").await;
    assert_eq!(second.status(), StatusCode::NOT_FOUND);
    assert_eq!(second.headers().get("x-cache-status").unwrap(), "HIT");
}

#[tokio::test]
async fn upstream_connection_failure_is_502() {
    let dir = tempfile::tempdir().unwrap();
    let st = coverart_state("http://127.0.0.1:1", &dir, false);
    let resp = send(&st, "GET", "/release/33333333-3333-4333-8333-333333333333").await;
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
}

#[tokio::test]
async fn ia_bytes_are_cached_mount_invariantly() {
    let server = MockServer::start().await;
    let png: &[u8] = b"\x89PNG-not-really";
    Mock::given(method("GET"))
        .and(path("/img/front.png"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(png, "image/png"))
        .expect(1)
        .mount(&server)
        .await;

    let dir = tempfile::tempdir().unwrap();
    let st = coverart_state("http://unused.invalid", &dir, true);
    let host = server.uri().trim_start_matches("http://").to_string();

    let first = send(&st, "GET", &format!("/_ia/{host}/img/front.png")).await;
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(first.headers().get("x-cache-status").unwrap(), "MISS");
    assert_eq!(first.headers().get("content-type").unwrap(), "image/png");
    assert_eq!(body_bytes(first).await, png);

    let second = send(&st, "GET", &format!("/coverart/_ia/{host}/img/front.png")).await;
    assert_eq!(second.status(), StatusCode::OK, "nested mount must share the byte cache");
    assert_eq!(second.headers().get("x-cache-status").unwrap(), "HIT");
    assert_eq!(second.headers().get("content-type").unwrap(), "image/png");
    assert_eq!(body_bytes(second).await, png);
}

fn assert_inert(resp: &axum::response::Response, what: &str) {
    let h = resp.headers();
    for (name, want) in [
        ("x-content-type-options", "nosniff"),
        ("content-security-policy", "default-src 'none'; sandbox"),
        ("content-disposition", "inline"),
    ] {
        assert_eq!(h.get(name).map(|v| v.to_str().unwrap()), Some(want), "{what}: {name}");
    }
}

#[tokio::test]
async fn ia_redirect_hops_follow_the_host_allowlist() {
    let server = MockServer::start().await;
    let host = server.uri().trim_start_matches("http://").to_string();
    let hops = [
        ("https://dn710006.ca.archive.org/r.jpg", Some("/_ia/dn710006.ca.archive.org/r.jpg")),
        ("https://cdn.example.org/r.jpg", None),
        ("//cdn.example.org/r.jpg", None),
        ("https://evilarchive.org/r.jpg", None),
        ("https://archive.org.evil.example/r.jpg", None),
    ];
    for (i, (to, _)) in hops.iter().enumerate() {
        for from in [format!("/bounce/{i}"), format!("/release/{i}")] {
            Mock::given(method("GET"))
                .and(path(from))
                .respond_with(ResponseTemplate::new(302).insert_header("location", *to))
                .mount(&server)
                .await;
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let st = coverart_state(&server.uri(), &dir, true);
    for (i, (to, want)) in hops.iter().enumerate() {
        for uri in [format!("/_ia/{host}/bounce/{i}"), format!("/release/{i}")] {
            let resp = send(&st, "GET", &uri).await;
            let location = resp.headers().get("location").map(|v| v.to_str().unwrap());
            assert_eq!(location, *want, "{uri} -> {to}");
            let status = if want.is_some() { StatusCode::FOUND } else { StatusCode::FORBIDDEN };
            assert_eq!(resp.status(), status, "{uri} -> {to}");
        }
    }
}

#[tokio::test]
async fn ia_refuses_hosts_off_the_allowlist() {
    let dir = tempfile::tempdir().unwrap();
    let st = coverart_state("http://unused.invalid", &dir, false);
    for host in ["example.com", "evilarchive.org", "archive.org.evil.example", "1.1.1.1"] {
        for uri in [
            format!("/_ia/{host}/"),
            format!("/_ia/{host}/x.jpg"),
            format!("/coverart/_ia/{host}/x.jpg"),
        ] {
            let resp = send(&st, "GET", &uri).await;
            assert_eq!(resp.status(), StatusCode::FORBIDDEN, "{uri}");
            assert_inert(&resp, &uri);
            assert_eq!(body_bytes(resp).await, b"forbidden host", "{uri}");
        }
    }
}

#[tokio::test]
async fn ia_serves_only_image_types_and_every_answer_is_inert() {
    let server = MockServer::start().await;
    let host = server.uri().trim_start_matches("http://").to_string();
    let octets = "application/octet-stream";
    let plain = "text/plain; charset=utf-8";
    let withheld = "upstream body is not an image";
    let cases = [
        (
            "a.jpg",
            200,
            "image/jpeg; charset=UTF-8",
            200,
            "image/jpeg; charset=UTF-8",
            "BODY",
            "HIT",
        ),
        ("a.svg", 200, "image/svg+xml", 200, "image/svg+xml", "BODY", "HIT"),
        ("a.json", 200, "application/json", 200, octets, "BODY", "HIT"),
        ("a.html", 200, "text/html", 502, plain, withheld, "MISS"),
        ("gone.jpg", 404, "text/html", 404, plain, withheld, "HIT"),
        ("down.jpg", 503, "text/html", 503, plain, withheld, "MISS"),
    ];
    for (name, status, ct, ..) in cases {
        Mock::given(method("GET"))
            .and(path(format!("/{name}")))
            .respond_with(ResponseTemplate::new(status).set_body_raw("BODY", ct))
            .mount(&server)
            .await;
    }

    let dir = tempfile::tempdir().unwrap();
    let st = coverart_state("http://unused.invalid", &dir, true);
    for (name, _, _, status, ct, body, second) in cases {
        for cache in ["MISS", second] {
            let resp = send(&st, "GET", &format!("/_ia/{host}/{name}")).await;
            assert_eq!(resp.status().as_u16(), status, "{name}");
            assert_eq!(resp.headers()["x-cache-status"], cache, "{name}");
            assert_eq!(resp.headers()["content-type"], ct, "{name}");
            assert_inert(&resp, name);
            assert_eq!(body_bytes(resp).await, body.as_bytes(), "{name}");
        }
    }
}

#[tokio::test]
async fn ia_answers_outside_the_handler_are_inert_too() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path().to_str().unwrap();
    let st = state(&[
        "--coverart-cache-dir",
        dir,
        "--ia-rate-limit-per-sec",
        "1",
        "--ia-rate-limit-burst",
        "2",
    ]);
    for (verb, uri, status) in [
        ("POST", "/_ia/archive.org/x.jpg", StatusCode::METHOD_NOT_ALLOWED),
        ("GET", "/_ia/archive.org", StatusCode::NOT_FOUND),
        ("GET", "/_ia/", StatusCode::NOT_FOUND),
        ("GET", "/_ia/example.com/x.jpg", StatusCode::FORBIDDEN),
        ("GET", "/coverart/_ia/example.com/x.jpg", StatusCode::FORBIDDEN),
        ("GET", "/_ia/example.com/x.jpg", StatusCode::TOO_MANY_REQUESTS),
    ] {
        let resp = send(&st, verb, uri).await;
        assert_eq!(resp.status(), status, "{verb} {uri}");
        assert_inert(&resp, uri);
    }
    let resp = send(&st, "GET", "/version").await;
    assert!(resp.headers().get("content-security-policy").is_none(), "scoped to /_ia");
}

#[tokio::test]
async fn ia_guard_still_applies_when_insecure_seam_is_off() {
    let dir = tempfile::tempdir().unwrap();
    let st = coverart_state("http://unused.invalid", &dir, false);
    let resp = send(&st, "GET", "/_ia/192.168.1.1/x.jpg").await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn ia_guard_blocks_reserved_literals_and_names_resolving_to_loopback() {
    let dir = tempfile::tempdir().unwrap();
    let st = coverart_state("http://unused.invalid", &dir, false);
    for host in ["100.64.0.1", "0.0.0.0", "198.18.0.1", "240.0.0.1", "localhost"] {
        let resp = send(&st, "GET", &format!("/_ia/{host}/x.jpg")).await;
        assert_eq!(resp.status(), StatusCode::FORBIDDEN, "{host}");
        assert_eq!(body_bytes(resp).await, b"forbidden host", "{host}");
    }
}

#[tokio::test]
async fn ia_guard_blocks_userinfo_and_non_canonical_ipv4_hosts() {
    let dir = tempfile::tempdir().unwrap();
    let st = coverart_state("http://unused.invalid", &dir, false);
    let mut leaked = Vec::new();
    for host in ["x@127.0.0.1", "2130706433", "127.1", "0x7f.0.0.1", "x@169.254.169.254"] {
        let resp = send(&st, "GET", &format!("/_ia/{host}/x.jpg")).await;
        let status = resp.status();
        let body = body_bytes(resp).await;
        if status != StatusCode::FORBIDDEN || body != b"forbidden host".as_slice() {
            leaked.push((host, status));
        }
    }
    assert!(leaked.is_empty(), "{leaked:?}");
}

#[tokio::test]
async fn concurrent_manifest_misses_are_single_flight() {
    let server = MockServer::start().await;
    let manifest = json!({ "images": [{ "front": true, "id": 1 }] });
    Mock::given(method("GET"))
        .and(path("/release/44444444-4444-4444-8444-444444444444"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(manifest.clone())
                .insert_header("content-type", "application/json")
                .set_delay(Duration::from_millis(200)),
        )
        .expect(1)
        .mount(&server)
        .await;

    let dir = tempfile::tempdir().unwrap();
    let st = coverart_state(&server.uri(), &dir, false);
    let tasks: Vec<_> = (0..8)
        .map(|i| {
            let st = Arc::clone(&st);
            let mount = if i % 2 == 0 { "" } else { "/coverart" };
            tokio::spawn(async move {
                let resp = send(
                    &st,
                    "GET",
                    &format!("{mount}/release/44444444-4444-4444-8444-444444444444"),
                )
                .await;
                (resp.status(), body_bytes(resp).await)
            })
        })
        .collect();
    for task in tasks {
        let (status, body) = task.await.unwrap();
        assert_eq!(status, StatusCode::OK);
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&body).unwrap(), manifest);
    }
}

fn cache_entries(dir: &tempfile::TempDir) -> usize {
    std::fs::read_dir(dir.path()).unwrap().count()
}

/// One-shot HTTP/1.1 server answering any request with a chunked body of
/// `total` bytes, so the client never sees a `Content-Length`.
async fn chunked_server(total: usize) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 4096];
        let mut req = Vec::new();
        loop {
            let n = sock.read(&mut buf).await.unwrap();
            req.extend_from_slice(&buf[..n]);
            if n == 0 || req.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
        }
        let head =
            "HTTP/1.1 200 OK\r\nContent-Type: image/png\r\nTransfer-Encoding: chunked\r\n\r\n";
        if sock.write_all(head.as_bytes()).await.is_err() {
            return;
        }
        let chunk = vec![b'x'; 64 * 1024];
        let mut sent = 0;
        while sent < total {
            let n = chunk.len().min(total - sent);
            let frame = format!("{n:x}\r\n");
            if sock.write_all(frame.as_bytes()).await.is_err()
                || sock.write_all(&chunk[..n]).await.is_err()
                || sock.write_all(b"\r\n").await.is_err()
            {
                return;
            }
            sent += n;
        }
        let _ = sock.write_all(b"0\r\n\r\n").await;
    });
    addr.to_string()
}

#[tokio::test]
async fn ia_body_under_cap_is_served_and_cached() {
    let server = MockServer::start().await;
    let body = vec![b'x'; 1024 * 1024];
    Mock::given(method("GET"))
        .and(path("/img/ok.png"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(body.clone(), "image/png"))
        .expect(1)
        .mount(&server)
        .await;

    let dir = tempfile::tempdir().unwrap();
    let st = coverart_state("http://unused.invalid", &dir, true);
    let host = server.uri().trim_start_matches("http://").to_string();

    let resp = send(&st, "GET", &format!("/_ia/{host}/img/ok.png")).await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_bytes(resp).await.len(), body.len());
    assert_eq!(cache_entries(&dir), 2);
}

#[tokio::test]
async fn ia_content_length_over_cap_is_rejected_and_not_cached() {
    let server = MockServer::start().await;
    let body = vec![b'x'; usize::try_from(MAX_BODY_BYTES).unwrap() + 1];
    Mock::given(method("GET"))
        .and(path("/img/huge.png"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(body, "image/png"))
        .mount(&server)
        .await;

    let dir = tempfile::tempdir().unwrap();
    let st = coverart_state("http://unused.invalid", &dir, true);
    let host = server.uri().trim_start_matches("http://").to_string();

    let resp = send(&st, "GET", &format!("/_ia/{host}/img/huge.png")).await;
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(body_bytes(resp).await, b"upstream body too large");
    assert_eq!(cache_entries(&dir), 0);
}

#[tokio::test]
async fn ia_chunked_body_over_cap_is_aborted_and_not_cached() {
    let host = chunked_server(usize::try_from(MAX_BODY_BYTES).unwrap() + 1).await;
    let dir = tempfile::tempdir().unwrap();
    let st = coverart_state("http://unused.invalid", &dir, true);

    let resp = send(&st, "GET", &format!("/_ia/{host}/img/stream.png")).await;
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(body_bytes(resp).await, b"upstream body too large");
    assert_eq!(cache_entries(&dir), 0);
}

#[tokio::test]
async fn manifest_over_cap_is_rejected_and_not_cached() {
    let server = MockServer::start().await;
    let body = vec![b' '; usize::try_from(MAX_BODY_BYTES).unwrap() + 1];
    Mock::given(method("GET"))
        .and(path("/release/55555555-5555-4555-8555-555555555555"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(body, "application/json"))
        .mount(&server)
        .await;

    let dir = tempfile::tempdir().unwrap();
    let st = coverart_state(&server.uri(), &dir, false);
    let resp = send(&st, "GET", "/release/55555555-5555-4555-8555-555555555555").await;
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(cache_entries(&dir), 0);
}
