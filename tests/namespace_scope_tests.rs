#![cfg(feature = "server")]

use liven::config::AppConfig;
use liven::embed::Liven;
use liven::server::run_server;
use liven::storage::StorageOptions;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
    listener.local_addr().expect("local addr").port()
}

async fn query_http(port: u16, query: &str) -> (u16, String) {
    let body = serde_json::json!({ "query": query }).to_string();
    let mut stream = TcpStream::connect(format!("127.0.0.1:{}", port))
        .await
        .expect("connect server");
    let req = format!(
        "POST /api/query HTTP/1.1\r\n\
         Host: 127.0.0.1:{}\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n{}",
        port,
        body.len(),
        body
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    let response = String::from_utf8(response).unwrap();
    let status = response
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or_default();
    (status, body)
}

fn keys_of(body: &str) -> Vec<String> {
    let records: Vec<serde_json::Value> = serde_json::from_str(body).unwrap();
    records
        .into_iter()
        .map(|r| r["key"].as_str().unwrap_or_default().to_string())
        .collect()
}

#[tokio::test]
async fn default_server_queries_do_not_leak_embedded_namespaces_after_reopen() {
    let dir = tempfile::tempdir().unwrap();

    // Write through the embedded API into default and non-default namespaces.
    {
        let db = Liven::open(dir.path()).unwrap();
        db.insert(
            "events",
            "default-key",
            serde_json::json!({"owner": "default"}),
        )
        .unwrap();
        let acme = db.namespace(&["acme"]);
        acme.insert("events", "acme-key", serde_json::json!({"owner": "acme"}))
            .unwrap();
        // Same stream/key as the default namespace must not shadow it.
        acme.insert(
            "events",
            "default-key",
            serde_json::json!({"owner": "acme-shadow"}),
        )
        .unwrap();
        acme.upsert(
            "events",
            "acme-key",
            serde_json::json!({"owner": "acme", "version": 2}),
        )
        .unwrap();
        acme.insert(
            "secret-only",
            "acme-only",
            serde_json::json!({"owner": "acme-secret"}),
        )
        .unwrap();
        let globex = db.namespace(&["globex", "tenant-2"]);
        globex
            .upsert(
                "events",
                "globex-key",
                serde_json::json!({"owner": "globex"}),
            )
            .unwrap();
    }

    // Reopen in server mode.
    let engine = Arc::new(
        StorageOptions::new(dir.path())
            .segment_size(1 << 20)
            .max_streams_per_namespace(1024)
            .open()
            .unwrap(),
    );

    // Intentional embedded namespace operations still work after reopen.
    let acme = engine.namespace(&["acme"]);
    let mut acme_keys: Vec<String> = acme
        .scan("events", usize::MAX)
        .unwrap()
        .into_iter()
        .map(|r| r.key.to_string())
        .collect();
    acme_keys.sort();
    assert_eq!(acme_keys, vec!["acme-key", "default-key"]);
    assert_eq!(acme.list_keys("secret-only"), vec!["acme-only".to_string()]);

    let db_port = free_port();
    let webui_port = free_port();
    let mut config =
        AppConfig::from_embedded(dir.path().to_string_lossy().as_ref(), 32, 16, 16, 64, 4096);
    config.server.environment = "test".to_string();
    config.server.host = "127.0.0.1".to_string();
    config.server.db_port = db_port;
    config.server.webui_port = webui_port;
    config.security.mode = "none".to_string();
    config.security.encryption.mode = "off".to_string();

    let engine_for_server = engine.clone();
    let handle = tokio::spawn(async move {
        let _ = run_server(engine_for_server, config, true).await;
    });

    let addr = format!("127.0.0.1:{}", webui_port);
    let mut up = false;
    for _ in 0..200 {
        if TcpStream::connect(&addr).await.is_ok() {
            up = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(up, "server dashboard did not start");

    // Default-scoped live query sees only the default namespace.
    let (status, body) = query_http(webui_port, r#"from("events")"#).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(keys_of(&body), vec!["default-key".to_string()]);
    assert!(!body.contains("acme-shadow"), "{body}");

    // History must not include records from same-named namespaced streams.
    let (status, body) = query_http(webui_port, r#"from("events") | history()"#).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(keys_of(&body), vec!["default-key".to_string()]);
    assert!(!body.contains("acme-shadow"), "{body}");

    // Key-filtered history fast path must also stay in the default namespace.
    let (status, body) = query_http(
        webui_port,
        r#"from("events") | history() | filter(key == "acme-key")"#,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert!(keys_of(&body).is_empty(), "{body}");

    // Time-range history fast path must also stay in the default namespace.
    let (status, body) = query_http(
        webui_port,
        r#"from("events") | history() | filter(timestamp >= 0)"#,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(keys_of(&body), vec!["default-key".to_string()]);

    // Aggregation must not include leaked namespaced records.
    let (status, body) = query_http(webui_port, r#"from("events") | history() | count()"#).await;
    assert_eq!(status, 200, "{body}");
    let count_records: Vec<serde_json::Value> = serde_json::from_str(&body).unwrap();
    assert_eq!(count_records.len(), 1);
    assert_eq!(count_records[0]["value"]["UInt"], 1, "{body}");

    // Whole-database history/scan queries must not expose other namespaces.
    let (status, body) = query_http(webui_port, "history()").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(keys_of(&body), vec!["default-key".to_string()]);

    let (status, body) = query_http(webui_port, r#"filter(owner == "acme")"#).await;
    assert_eq!(status, 200, "{body}");
    assert!(keys_of(&body).is_empty(), "{body}");

    // A stream that exists only in a namespace is not visible through the
    // default server scope.
    let (status, body) = query_http(webui_port, r#"from("secret-only")"#).await;
    assert_ne!(status, 200, "{body}");
    assert!(body.contains("does not exist"), "{body}");
    assert!(!body.contains("acme-only"), "{body}");

    handle.abort();
}
