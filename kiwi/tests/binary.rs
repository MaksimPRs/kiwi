//! Smoke tests for the actual `kiwi` executable.

use std::net::TcpListener;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;

fn temporary_config(name: &str, yaml: &str) -> PathBuf {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock is after the epoch")
        .as_nanos();
    let path = std::env::temp_dir().join(format!("kiwi-{name}-{}-{unique}.yaml", std::process::id()));
    std::fs::write(&path, yaml).expect("temporary configuration must be writable");
    path
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("an ephemeral port must be available");
    listener.local_addr().expect("bound address").port()
}

fn bootstrap_yaml(peer_port: u16) -> String {
    format!(
        r#"
config:
  cluster-id: kiwi-binary
  current-node: node1
  listen: 127.0.0.1:{peer_port}
  advertise: 127.0.0.1:{peer_port}
  request-timeout: 200ms
  heartbeat-interval: 20ms
  election-timeout: 100ms
  bootstrap: true
  nodes:
    node1: "127.0.0.1:{peer_port}"
"#
    )
}

async fn health(port: u16) -> Option<String> {
    let mut stream = tokio::time::timeout(
        Duration::from_millis(250),
        tokio::net::TcpStream::connect(("127.0.0.1", port)),
    )
    .await
    .ok()?
    .ok()?;
    stream
        .write_all(b"GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
        .await
        .ok()?;
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_millis(250), stream.read_to_end(&mut response))
        .await
        .ok()?
        .ok()?;
    Some(String::from_utf8_lossy(&response).into_owned())
}

#[tokio::test]
async fn invalid_configuration_exits_nonzero_with_a_useful_message() {
    let path = temporary_config(
        "invalid",
        r#"
config:
  cluster-id: kiwi-binary
  current-node: node1
  listen: 127.0.0.1:11001
  advertise: 127.0.0.1:11001
  heartbeat-interval: 200ms
  election-timeout: 100ms
  nodes:
    node1: "127.0.0.1:11001"
"#,
    );

    let output = Command::new(env!("CARGO_BIN_EXE_kiwi"))
        .arg("--config")
        .arg(&path)
        .output()
        .await
        .expect("the kiwi binary must run");
    let _ = std::fs::remove_file(&path);

    assert!(!output.status.success(), "an invalid config must fail");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("election-timeout"),
        "the error must name the invalid setting, got: {stderr}"
    );
    assert!(
        !stderr.contains("panicked"),
        "invalid configuration must not panic, got: {stderr}"
    );
}

#[tokio::test]
async fn binary_starts_serves_health_and_shuts_down_cleanly() {
    let http_port = free_port();
    let peer_port = free_port();
    let path = temporary_config("bootstrap", &bootstrap_yaml(peer_port));

    let mut child = Command::new(env!("CARGO_BIN_EXE_kiwi"))
        .arg("--config")
        .arg(&path)
        .arg("--http-listen")
        .arg(format!("127.0.0.1:{http_port}"))
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("the kiwi binary must start");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(response) = health(http_port).await {
            if response.contains("200 OK") && response.contains("ok") {
                break;
            }
        }
        if let Some(status) = child.try_wait().expect("child status must be readable") {
            panic!("kiwi exited before serving /health: {status}");
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "kiwi did not serve /health in time"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let peer_health = health(peer_port).await;
    assert!(
        peer_health
            .as_deref()
            .is_some_and(|response| response.contains("200 OK") && response.contains("ok")),
        "the peer listener must serve /health, got: {peer_health:?}"
    );

    #[cfg(unix)]
    {
        let status = Command::new("kill")
            .arg("-TERM")
            .arg(child.id().expect("the child has an id").to_string())
            .status()
            .await
            .expect("kill must run");
        assert!(status.success(), "SIGTERM must reach kiwi");
    }
    #[cfg(not(unix))]
    child.start_kill().expect("the child must be killable");

    let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
        .await
        .expect("kiwi must exit after the shutdown signal")
        .expect("child status must be readable");
    let _ = std::fs::remove_file(&path);
    assert!(
        status.success(),
        "graceful shutdown must return a successful exit code, got {status}"
    );
}
