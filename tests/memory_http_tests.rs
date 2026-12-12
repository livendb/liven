//! Agent memory over the HTTP API.
#![cfg(feature = "server")]

use liven::config::{
    AppConfig, AuthKeyConfig, LimitsConfig, SecurityConfig, ServerConfig, StorageConfig,
};
use liven::server::run_server;
use liven::storage::StorageEngine;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn config(dir: &std::path::Path, port: u16, mode: &str) -> AppConfig {
    AppConfig {
        version: env!("CARGO_PKG_VERSION").to_string(),
        server: ServerConfig {
            environment: "test".to_string(),
            host: "127.0.0.1".to_string(),
            db_port: port,
            webui_port: port - 1,
            max_connections: 10000,
            broadcast_capacity: 4096,
            max_frame_mb: 64,
            auth_timeout_secs: 10,
            idle_timeout_secs: 0,
            max_pending_connections: 256,
            allow_insecure_transport: false,
            cors_allowed_origins: Vec::new(),
        },
        storage: StorageConfig {
            data_directory: dir.to_string_lossy().to_string(),
            max_segment_size_mb: 10,
            sync_mode: "always".to_string(),
            format_version: 2,
            snapshot_interval_secs: 600,
        },
        limits: LimitsConfig {
            max_concurrent_streams: 10,
            max_streams_per_namespace: 0,
            max_key_bytes: 1024,
            max_namespace_component_bytes: 256,
            max_namespace_index_ram_mb: None,
            max_open_file_descriptors: 10,
            max_index_ram_mb: 10,
            max_segment_size_mb: 10,
            max_scan_results: 100_000,
            index_high_water_percent: 90,
            scan_threads: 0,
        },
        security: SecurityConfig {
            mode: mode.to_string(),
            auth_key: Some(AuthKeyConfig {
                system_stream: "test_keys".to_string(),
                allow_local_auto_generation: true,
            }),
            master_key: Some(
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into(),
            ),
            encryption: Default::default(),
            ztna: None,
        },
        retention: Default::default(),
        integrity: Default::default(),
        backup: Default::default(),
    }
}

async fn start(port: u16, mode: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), port, mode);
    let engine = Arc::new(StorageEngine::new(dir.path(), 1024 * 1024).unwrap());
    tokio::spawn(async move {
        let _ = run_server(engine, config, true).await;
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    dir
}

async fn post(port: u16, path: &str, body: serde_json::Value) -> (u16, serde_json::Value) {
    let body = body.to_string();
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8_lossy(&raw).to_string();
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    let body = text.split("\r\n\r\n").nth(1).unwrap_or("");
    // Tolerate chunked encoding: take the first JSON object in the body.
    let json = body
        .find('{')
        .and_then(|start| body.rfind('}').map(|end| &body[start..=end]))
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or(serde_json::Value::Null);
    (status, json)
}

#[tokio::test]
async fn remember_recall_forget_over_http() {
    let _dir = start(46401, "none").await;
    let ui = 46400;
    let ns = serde_json::json!(["acme", "agent-1"]);
    let (status, body) = post(
        ui,
        "/api/memory/remember",
        serde_json::json!({"namespace": ns, "text": "Prefers a window seat",
                           "embedding": [1.0, 0.0, 0.0], "metadata": {"source": "chat"}}),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let id = body["id"].as_str().unwrap().to_string();
    post(
        ui,
        "/api/memory/remember",
        serde_json::json!({"namespace": ns, "text": "Vegetarian", "embedding": [0.0, 1.0, 0.0]}),
    )
    .await;

    let (status, body) = post(
        ui,
        "/api/memory/recall",
        serde_json::json!({"namespace": ns, "embedding": [0.9, 0.1, 0.0], "k": 1}),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["results"][0]["id"], id);
    assert_eq!(body["results"][0]["metadata"]["source"], "chat");

    let (status, body) = post(
        ui,
        "/api/memory/forget",
        serde_json::json!({"namespace": ns, "id": id}),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(body["forgotten"], true);

    let (_, body) = post(
        ui,
        "/api/memory/recall",
        serde_json::json!({"namespace": ns, "embedding": [1.0, 0.0, 0.0], "k": 5}),
    )
    .await;
    assert!(
        body["results"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["text"] != "Prefers a window seat")
    );

    let (status, _) = post(
        ui,
        "/api/memory/recall",
        serde_json::json!({"namespace": ns, "embedding": [1.0, 0.0], "k": 1}),
    )
    .await;
    assert_eq!(status, 400, "dimension mismatch is a client error");
}

#[tokio::test]
async fn memory_endpoints_require_a_session_in_auth_key_mode() {
    let _dir = start(46403, "auth_key").await;
    let (status, _) = post(
        46402,
        "/api/memory/recall",
        serde_json::json!({"namespace": ["acme"], "embedding": [1.0], "k": 1}),
    )
    .await;
    assert_eq!(status, 401);
}
