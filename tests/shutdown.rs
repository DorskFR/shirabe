//! SIGTERM against the real binary, which connects to the mirror before it listens.
//! DB-gated: run with `make test-integration`.

use std::net::TcpListener;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use shirabe::http::client;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

struct Server {
    process: Child,
    base: String,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

impl Server {
    async fn start(tmdb: &MockServer) -> Self {
        let database = std::env::var("DATABASE_URL_TEST").expect("DATABASE_URL_TEST");
        let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let bind = format!("127.0.0.1:{port}");
        let process = Command::new(env!("CARGO_BIN_EXE_shirabe"))
            .env_clear()
            .args(["--database-url", &database, "--bind", &bind])
            .args(["--tmdb-api-key", "k", "--tmdb-api-base", &tmdb.uri()])
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let server = Self { process, base: format!("http://{bind}") };
        let probe = client();
        for _ in 0..200 {
            if probe.get(format!("{}/version", server.base)).send().await.is_ok() {
                return server;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("the server did not start");
    }

    fn terminate(&self) {
        let pid = self.process.id().to_string();
        assert!(Command::new("kill").args(["-TERM", &pid]).status().unwrap().success());
    }

    async fn exit_within(&mut self, limit: Duration) -> ExitStatus {
        let start = Instant::now();
        loop {
            if let Some(status) = self.process.try_wait().unwrap() {
                return status;
            }
            assert!(start.elapsed() < limit, "still running after {limit:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

async fn tmdb_answering_after(delay: Duration) -> MockServer {
    let upstream = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/movie/348"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({ "id": 348, "title": "Alien" }))
                .set_delay(delay),
        )
        .mount(&upstream)
        .await;
    upstream
}

async fn until_asked(upstream: &MockServer) {
    for _ in 0..200 {
        if !upstream.received_requests().await.unwrap().is_empty() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the request did not reach the upstream");
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn sigterm_finishes_the_open_request_then_exits() {
    let upstream = tmdb_answering_after(Duration::from_secs(1)).await;
    let mut server = Server::start(&upstream).await;
    let idle = client();
    idle.get(format!("{}/version", server.base)).send().await.unwrap().bytes().await.unwrap();

    let open = tokio::spawn(client().get(format!("{}/3/movie/348", server.base)).send());
    until_asked(&upstream).await;
    server.terminate();

    let status = server.exit_within(Duration::from_secs(4)).await;
    let answer = open.await.unwrap().expect("the open request is answered");
    assert_eq!(answer.status(), 200);
    let body: serde_json::Value = serde_json::from_slice(&answer.bytes().await.unwrap()).unwrap();
    assert_eq!(body["title"], "Alien");
    assert!(status.success(), "{status}");
}

#[tokio::test]
#[ignore = "needs postgres (DATABASE_URL_TEST); run via make test-integration"]
async fn sigterm_does_not_wait_for_a_request_that_hangs() {
    let upstream = tmdb_answering_after(Duration::from_secs(60)).await;
    let mut server = Server::start(&upstream).await;

    let open = tokio::spawn(client().get(format!("{}/3/movie/348", server.base)).send());
    until_asked(&upstream).await;
    server.terminate();

    let status = server.exit_within(Duration::from_secs(9)).await;
    assert!(status.success(), "{status}");
    assert!(open.await.unwrap().is_err());
}
