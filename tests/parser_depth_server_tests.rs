#![cfg(feature = "server")]
//! Verify server transports inherit the parser's recursion-depth protection.

use liven::config::{AppConfig, LimitsConfig, SecurityConfig, ServerConfig, StorageConfig};
use liven::server::run_server;
use liven::storage::StorageEngine;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn deep_filter_query() -> String {
    format!(
        "from(s) | filter({}n == 1{})",
        "(".repeat(500),
        ")".repeat(500)
    )
}

async fn start_server() -> (u16, u16, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let db_port = free_port();
    let ui_port = loop {
        let p = free_port();
        if p != db_port {
            break p;
        }
    };
    let config = AppConfig {
        version: env!("CARGO_PKG_VERSION").to_string(),
        server: ServerConfig {
            environment: "test".to_string(),
            host: "127.0.0.1".to_string(),
            db_port,
            webui_port: ui_port,
            max_connections: 1000,
            broadcast_capacity: 256,
            max_frame_mb: 64,
            auth_timeout_secs: 10,
            idle_timeout_secs: 0,
            max_pending_connections: 256,
            allow_insecure_transport: false,
            allow_insecure_webui: false,
            cors_allowed_origins: Vec::new(),
        },
        storage: StorageConfig {
            data_directory: dir.path().to_string_lossy().into_owned(),
            max_segment_size_mb: 10,
            sync_mode: "always".to_string(),
            format_version: 2,
            snapshot_interval_secs: 600,
        },
        limits: LimitsConfig {
            max_concurrent_streams: 64,
            max_streams_per_namespace: 0,
            max_key_bytes: 1024,
            max_namespace_component_bytes: 256,
            max_namespace_index_ram_mb: None,
            max_open_file_descriptors: 64,
            max_index_ram_mb: 64,
            max_segment_size_mb: 10,
            max_scan_results: 100_000,
            index_high_water_percent: 90,
            scan_threads: 0,
        },
        security: SecurityConfig {
            mode: "none".to_string(),
            auth_key: None,
            master_key: None,
            encryption: Default::default(),
            ztna: None,
        },
        retention: Default::default(),
        integrity: Default::default(),
        backup: Default::default(),
    };
    let engine = Arc::new(StorageEngine::new(dir.path(), 1024 * 1024).unwrap());
    tokio::spawn(async move {
        let _ = run_server(engine, config, true).await;
    });
    for port in [db_port, ui_port] {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while tokio::time::Instant::now() < deadline {
            if TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    (db_port, ui_port, dir)
}

async fn http_post(port: u16, path: &str, body: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    let response = String::from_utf8(response).unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap_or((&response, ""));
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .unwrap_or(0);
    (status, body.to_string())
}

async fn ws_connect(port: u16) -> TcpStream {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let request = format!(
        "GET /ws HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\
         Upgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        stream.read_exact(&mut byte).await.unwrap();
        head.push(byte[0]);
        if head.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let head = String::from_utf8(head).unwrap();
    assert!(head.starts_with("HTTP/1.1 101"), "{head}");
    stream
}

async fn ws_send_text(stream: &mut TcpStream, text: &str) {
    let payload = text.as_bytes();
    let mask = [0x12u8, 0x34, 0x56, 0x78];
    let mut frame = vec![0x81u8];
    if payload.len() < 126 {
        frame.push(0x80 | payload.len() as u8);
    } else if payload.len() <= u16::MAX as usize {
        frame.push(0x80 | 126);
        frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    } else {
        frame.push(0x80 | 127);
        frame.extend_from_slice(&(payload.len() as u64).to_be_bytes());
    }
    frame.extend_from_slice(&mask);
    for (i, byte) in payload.iter().enumerate() {
        frame.push(byte ^ mask[i % 4]);
    }
    stream.write_all(&frame).await.unwrap();
}

async fn ws_read_text(stream: &mut TcpStream) -> String {
    loop {
        let mut head = [0u8; 2];
        stream.read_exact(&mut head).await.unwrap();
        let opcode = head[0] & 0x0f;
        let mut len = (head[1] & 0x7f) as usize;
        if len == 126 {
            let mut ext = [0u8; 2];
            stream.read_exact(&mut ext).await.unwrap();
            len = u16::from_be_bytes(ext) as usize;
        } else if len == 127 {
            let mut ext = [0u8; 8];
            stream.read_exact(&mut ext).await.unwrap();
            len = u64::from_be_bytes(ext) as usize;
        }
        let mut payload = vec![0u8; len];
        stream.read_exact(&mut payload).await.unwrap();
        if opcode == 1 {
            return String::from_utf8(payload).unwrap();
        }
    }
}

async fn ws_read_until(stream: &mut TcpStream, needle: &str) -> String {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let text = ws_read_text(stream).await;
            if text.to_lowercase().contains(needle) {
                return text;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for WebSocket message containing {needle:?}"))
}

#[tokio::test]
async fn server_transports_reject_deep_queries_and_stay_usable() {
    let (db_port, ui_port, _dir) = start_server().await;
    let deep = deep_filter_query();

    // Native protocol.
    let mut native = liven::client::LivenClient::connect_with_auth_mode(
        &format!("127.0.0.1:{db_port}"),
        "test",
        "none",
    )
    .await
    .expect("native connect");
    let err = format!("{:?}", native.query(&deep).await.unwrap_err()).to_lowercase();
    assert!(err.contains("nesting"), "native error: {err}");
    assert!(native.query("status()").await.is_ok());

    // REST query endpoint.
    let body = serde_json::json!({ "query": deep }).to_string();
    let (status, response) = http_post(ui_port, "/api/query", &body).await;
    assert_eq!(status, 400, "REST response: {response}");
    assert!(response.to_lowercase().contains("nesting"), "{response}");
    let body = serde_json::json!({ "query": "status()" }).to_string();
    let (status, response) = http_post(ui_port, "/api/query", &body).await;
    assert_eq!(status, 200, "REST server unusable: {response}");

    // WebSocket query path.
    let mut ws = ws_connect(ui_port).await;
    let request = serde_json::json!({ "type": "query", "query": deep }).to_string();
    ws_send_text(&mut ws, &request).await;
    let response = ws_read_until(&mut ws, "nesting").await;
    assert!(
        response.to_lowercase().contains("error"),
        "unexpected WebSocket response: {response}"
    );
    ws_send_text(&mut ws, r#"{"type":"ping"}"#).await;
    let pong = ws_read_until(&mut ws, "pong").await;
    assert!(pong.to_lowercase().contains("pong"), "{pong}");
}
