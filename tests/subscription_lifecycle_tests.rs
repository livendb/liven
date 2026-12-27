#![cfg(feature = "server")]
//! Subscription lifecycle and cleanup: native tail/listen, WebSocket
//! tail/listen, disconnects, query-queue backpressure, revocation and shutdown.

use futures_util::{SinkExt, StreamExt};
use liven::client::LivenClient;
use liven::codec::{LivenCodec, LivenFrame};
use liven::config::{
    AppConfig, AuthKeyConfig, LimitsConfig, SecurityConfig, ServerConfig, StorageConfig,
};
use liven::server::{AuthKeyRecord, run_server};
use liven::storage::StorageEngine;
use liven::types::DataValue;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpSocket, TcpStream};
use tokio_util::codec::Framed;

const ADMIN_KEY: &str = "admin-key-for-subscription-lifecycle-tests-0123456789abcdef";
const OPERATOR_KEY: &str = "operator-key-for-subscription-lifecycle-tests-fedcba9876543210";

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn config_for(dir: &std::path::Path, db_port: u16, ui_port: u16) -> AppConfig {
    AppConfig {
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
            data_directory: dir.to_string_lossy().to_string(),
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
            mode: "auth_key".to_string(),
            auth_key: Some(AuthKeyConfig {
                system_stream: "auth_keys".to_string(),
                allow_local_auto_generation: true,
            }),
            master_key: Some(
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".to_string(),
            ),
            encryption: Default::default(),
            ztna: None,
        },
        retention: Default::default(),
        integrity: Default::default(),
        backup: Default::default(),
    }
}

fn key_record(key_id: &str, role: &str, raw_key: &str) -> AuthKeyRecord {
    let hash = blake3::hash(raw_key.as_bytes());
    AuthKeyRecord {
        key_id: key_id.to_string(),
        role: role.to_string(),
        auth_key: liven::security::hex_encode(hash.as_bytes()),
        status: "active".to_string(),
        allowed_tags: Vec::new(),
        stream_rules: Vec::new(),
    }
}

struct TestServer {
    db_port: u16,
    ui_port: u16,
    engine: Arc<StorageEngine>,
    dir: tempfile::TempDir,
}

async fn start_server() -> TestServer {
    start_server_with_max_scan(100_000).await
}

async fn start_server_with_max_scan(max_scan_results: usize) -> TestServer {
    let dir = tempfile::tempdir().unwrap();
    let db_port = free_port();
    let ui_port = loop {
        let p = free_port();
        if p != db_port {
            break p;
        }
    };
    let config = config_for(dir.path(), db_port, ui_port);
    let mut engine = StorageEngine::new(dir.path(), 1024 * 1024).unwrap();
    engine.set_max_scan_results(max_scan_results);
    let engine = Arc::new(engine);
    for rec in [
        key_record("admin", "admin", ADMIN_KEY),
        key_record("operator", "write-delete", OPERATOR_KEY),
    ] {
        engine
            .append(
                "auth_keys",
                &rec.key_id,
                DataValue::String(serde_json::to_string(&rec).unwrap()),
                false,
            )
            .unwrap();
    }
    let engine_clone = engine.clone();
    tokio::spawn(async move {
        let _ = run_server(engine_clone, config, true).await;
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
    TestServer {
        db_port,
        ui_port,
        engine,
        dir,
    }
}

async fn wait_for<F>(timeout: Duration, mut pred: F) -> bool
where
    F: FnMut() -> bool,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if pred() {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn native_connect(db_port: u16, key: &str) -> Framed<TcpStream, LivenCodec> {
    let addr = format!("127.0.0.1:{db_port}?auth_key={key}");
    LivenClient::connect_with_auth_mode(&addr, "test", "auth_key")
        .await
        .expect("native connect")
        .into_inner()
}

async fn status_active_connections(db_port: u16, key: &str) -> usize {
    let addr = format!("127.0.0.1:{db_port}?auth_key={key}");
    let mut client = LivenClient::connect_with_auth_mode(&addr, "status", "auth_key")
        .await
        .expect("status connect");
    let records = client.query("status()").await.expect("status query");
    let DataValue::String(json) = &records[0].value else {
        panic!("unexpected status value: {:?}", records[0].value);
    };
    let value: serde_json::Value = serde_json::from_str(json).unwrap();
    value["active_connections"].as_u64().unwrap() as usize
}

async fn ws_connect(ui_port: u16, session: &str) -> TcpStream {
    let stream = TcpStream::connect(("127.0.0.1", ui_port)).await.unwrap();
    ws_upgrade(stream, ui_port, session).await
}

async fn ws_upgrade(mut stream: TcpStream, ui_port: u16, session: &str) -> TcpStream {
    let req = format!(
        "GET /ws HTTP/1.1\r\nHost: 127.0.0.1:{ui_port}\r\n\
         Upgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         Cookie: liven_session={session}\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    loop {
        let mut byte = [0u8; 1];
        stream.read_exact(&mut byte).await.unwrap();
        buf.push(byte[0]);
        if buf.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let head = String::from_utf8(buf).unwrap();
    assert!(
        head.starts_with("HTTP/1.1 101"),
        "websocket handshake failed: {head}"
    );
    stream
}

async fn login(ui_port: u16, raw_key: &str) -> String {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{ui_port}"))
        .await
        .unwrap();
    let body = serde_json::json!({ "token": raw_key }).to_string();
    let req = format!(
        "POST /api/system/auth/login HTTP/1.1\r\nHost: 127.0.0.1:{ui_port}\r\n\
         content-type: application/json\r\nConnection: close\r\n\
         Content-Length: {}\r\n\r\n{}",
        body.len(),
        body
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    let resp = String::from_utf8(response).unwrap();
    let (head, _) = resp.split_once("\r\n\r\n").unwrap_or((&resp, ""));
    assert!(head.starts_with("HTTP/1.1 200"), "login failed: {head}");
    head.lines()
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            if k.trim().eq_ignore_ascii_case("set-cookie") {
                v.trim()
                    .strip_prefix("liven_session=")
                    .and_then(|s| s.split(';').next())
                    .map(str::to_string)
            } else {
                None
            }
        })
        .expect("session cookie")
}

async fn ws_send_text(stream: &mut TcpStream, text: &str) {
    let payload = text.as_bytes();
    let mask = [0x12u8, 0x34, 0x56, 0x78];
    let mut frame = vec![0x81u8];
    if payload.len() < 126 {
        frame.push(0x80 | payload.len() as u8);
    } else {
        frame.push(0x80 | 126);
        frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    }
    frame.extend_from_slice(&mask);
    for (i, b) in payload.iter().enumerate() {
        frame.push(b ^ mask[i % 4]);
    }
    stream.write_all(&frame).await.unwrap();
}

async fn ws_send_close(stream: &mut TcpStream) {
    let mask = [0x12u8, 0x34, 0x56, 0x78];
    let frame = [0x88u8, 0x80, mask[0], mask[1], mask[2], mask[3]];
    stream.write_all(&frame).await.unwrap();
}

async fn ws_read_text(stream: &mut TcpStream) -> Option<String> {
    let mut head = [0u8; 2];
    stream.read_exact(&mut head).await.ok()?;
    let opcode = head[0] & 0x0f;
    let masked = head[1] & 0x80 != 0;
    let mut len = (head[1] & 0x7f) as usize;
    if len == 126 {
        let mut b = [0u8; 2];
        stream.read_exact(&mut b).await.ok()?;
        len = u16::from_be_bytes(b) as usize;
    } else if len == 127 {
        let mut b = [0u8; 8];
        stream.read_exact(&mut b).await.ok()?;
        len = u64::from_be_bytes(b) as usize;
    }
    let mut mask = [0u8; 4];
    if masked {
        stream.read_exact(&mut mask).await.ok()?;
    }
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload).await.ok()?;
    if masked {
        for (i, b) in payload.iter_mut().enumerate() {
            *b ^= mask[i % 4];
        }
    }
    if opcode == 0x8 {
        return None;
    }
    String::from_utf8(payload).ok()
}

async fn ws_read_until(stream: &mut TcpStream, needle: &str) -> String {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let text = ws_read_text(stream).await?;
            if text.to_lowercase().contains(needle) {
                return Some(text);
            }
        }
    })
    .await
    .expect("timed out waiting for websocket message")
    .expect("websocket closed before expected message")
}

#[tokio::test]
async fn native_idle_tail_disconnect_releases_subscription_and_connection() {
    let server = start_server().await;
    let baseline = server.engine.broadcast_subscriber_count();
    let mut conn = native_connect(server.db_port, ADMIN_KEY).await;
    conn.send(LivenFrame::Query("tail(\"events\")".to_string()))
        .await
        .unwrap();
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.broadcast_subscriber_count() == baseline + 1
        })
        .await,
        "tail subscription was not registered"
    );
    drop(conn);
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.broadcast_subscriber_count() == baseline
        })
        .await,
        "idle tail subscription leaked after disconnect"
    );
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.conn_semaphore.available_permits() == server.engine.max_connections
        })
        .await,
        "native connection slot leaked after disconnect"
    );
    assert_eq!(
        status_active_connections(server.db_port, ADMIN_KEY).await,
        1
    );
    let _ = &server.dir;
}

#[tokio::test]
async fn native_wildcard_tail_abrupt_disconnect_releases_subscription() {
    let server = start_server().await;
    let baseline = server.engine.broadcast_subscriber_count();
    let mut conn = native_connect(server.db_port, OPERATOR_KEY).await;
    conn.send(LivenFrame::Query("tail(\"*\")".to_string()))
        .await
        .unwrap();
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.broadcast_subscriber_count() == baseline + 1
        })
        .await,
        "wildcard tail subscription was not registered"
    );
    // Drop without any protocol-level shutdown; the server only sees socket EOF.
    drop(conn);
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.broadcast_subscriber_count() == baseline
        })
        .await,
        "wildcard tail subscription leaked after abrupt disconnect"
    );
}

#[tokio::test]
async fn native_listen_disconnect_during_historical_replay_cleans_up() {
    let server = start_server().await;
    for i in 0..200 {
        server
            .engine
            .append(
                "events",
                &format!("k{i}"),
                DataValue::String("v".repeat(128)),
                false,
            )
            .unwrap();
    }
    let baseline = server.engine.broadcast_subscriber_count();
    let mut conn = native_connect(server.db_port, ADMIN_KEY).await;
    conn.send(LivenFrame::Query("from(\"events\").listen()".to_string()))
        .await
        .unwrap();
    // Close immediately after writing the listen query (during/just after the
    // historical replay). The old code subscribed unconditionally and then
    // blocked forever on an idle broadcast channel.
    drop(conn);
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.broadcast_subscriber_count() == baseline
        })
        .await,
        "listen subscription leaked after disconnect during replay"
    );
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.conn_semaphore.available_permits() == server.engine.max_connections
        })
        .await,
        "connection slot leaked after disconnect during listen replay"
    );
}

#[tokio::test]
async fn native_one_subscriber_disconnect_keeps_other_subscribers_working() {
    let server = start_server().await;
    let baseline = server.engine.broadcast_subscriber_count();
    let mut first = native_connect(server.db_port, ADMIN_KEY).await;
    let mut second = native_connect(server.db_port, ADMIN_KEY).await;
    first
        .send(LivenFrame::Query("tail(\"events\")".to_string()))
        .await
        .unwrap();
    second
        .send(LivenFrame::Query("tail(\"events\")".to_string()))
        .await
        .unwrap();
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.broadcast_subscriber_count() == baseline + 2
        })
        .await,
        "both tail subscriptions should be registered"
    );
    drop(first);
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.broadcast_subscriber_count() == baseline + 1
        })
        .await,
        "disconnecting one subscriber should release exactly one"
    );
    server
        .engine
        .append("events", "live", DataValue::String("ok".into()), false)
        .unwrap();
    let received = tokio::time::timeout(Duration::from_secs(3), second.next())
        .await
        .expect("remaining subscriber timed out")
        .expect("frame")
        .expect("decode");
    match received {
        LivenFrame::Records(records) => {
            assert!(records.iter().any(|r| r.key.as_str() == "live"));
        }
        other => panic!("unexpected frame: {other:?}"),
    }
    drop(second);
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.broadcast_subscriber_count() == baseline
        })
        .await,
        "remaining subscription leaked"
    );
}

#[tokio::test]
async fn native_disconnect_clears_active_connection_registry() {
    let server = start_server().await;
    let status_path = server.dir.path().join("liven.status");
    assert!(
        wait_for(Duration::from_secs(3), || status_path.exists()).await,
        "status file was not created"
    );
    let mut conns = Vec::new();
    for _ in 0..8 {
        conns.push(native_connect(server.db_port, ADMIN_KEY).await);
    }
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.conn_semaphore.available_permits()
                == server.engine.max_connections - conns.len()
        })
        .await,
        "connections were not registered with the engine"
    );
    drop(conns);
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.conn_semaphore.available_permits() == server.engine.max_connections
        })
        .await,
        "connection tasks did not exit"
    );
    let cleanup_done = SystemTime::now();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    let mut cleared = false;
    while tokio::time::Instant::now() < deadline {
        if let Ok(meta) = std::fs::metadata(&status_path)
            && meta.modified().ok().is_some_and(|m| m >= cleanup_done)
            && let Ok(contents) = std::fs::read_to_string(&status_path)
            && contents.contains("connections=0")
            && contents.contains("subscribers=0")
        {
            cleared = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        cleared,
        "active_connections registry retained stale entries after disconnect"
    );
}

#[tokio::test]
async fn websocket_idle_tail_disconnect_releases_subscription() {
    let server = start_server().await;
    let baseline = server.engine.broadcast_subscriber_count();
    let session = login(server.ui_port, ADMIN_KEY).await;

    for graceful_close in [false, true] {
        let mut ws = ws_connect(server.ui_port, &session).await;
        ws_send_text(&mut ws, r#"{"type":"query","query":"tail(\"events\")"}"#).await;
        assert!(
            wait_for(Duration::from_secs(3), || {
                server.engine.broadcast_subscriber_count() == baseline + 1
            })
            .await,
            "websocket tail subscription was not registered"
        );
        if graceful_close {
            ws_send_close(&mut ws).await;
            drop(ws);
        } else {
            drop(ws);
        }
        assert!(
            wait_for(Duration::from_secs(3), || {
                server.engine.broadcast_subscriber_count() == baseline
            })
            .await,
            "websocket tail subscription leaked after disconnect"
        );
    }
}

#[tokio::test]
async fn websocket_query_queue_full_disconnect_releases_subscription() {
    let server = start_server().await;
    let baseline = server.engine.broadcast_subscriber_count();
    let session = login(server.ui_port, ADMIN_KEY).await;
    let mut ws = ws_connect(server.ui_port, &session).await;
    ws_send_text(&mut ws, r#"{"type":"query","query":"tail(\"events\")"}"#).await;
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.broadcast_subscriber_count() == baseline + 1
        })
        .await,
        "websocket tail subscription was not registered"
    );
    // The first query is running the infinite tail loop in query_task. Five
    // more fill the channel; the sixth blocks the socket loop waiting for
    // capacity. Disconnecting here used to leave the socket loop stuck on
    // channel send forever because receiver.next() was no longer polled.
    for _ in 0..6 {
        ws_send_text(&mut ws, r#"{"type":"query","query":"status()"}"#).await;
    }
    tokio::time::sleep(Duration::from_millis(150)).await;
    drop(ws);
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.broadcast_subscriber_count() == baseline
        })
        .await,
        "subscription leaked while WebSocket query queue was full"
    );
}

#[tokio::test]
async fn websocket_live_delivery_disconnect_releases_subscription() {
    let server = start_server().await;
    let baseline = server.engine.broadcast_subscriber_count();
    let session = login(server.ui_port, ADMIN_KEY).await;
    let mut ws = ws_connect(server.ui_port, &session).await;
    ws_send_text(&mut ws, r#"{"type":"query","query":"tail(\"events\")"}"#).await;
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.broadcast_subscriber_count() == baseline + 1
        })
        .await,
        "websocket tail subscription was not registered"
    );
    server
        .engine
        .append("events", "first", DataValue::String("v".into()), false)
        .unwrap();
    let got = ws_read_until(&mut ws, "\"first\"").await;
    assert!(got.contains("query_result"), "{got}");
    drop(ws);
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.broadcast_subscriber_count() == baseline
        })
        .await,
        "websocket subscription leaked after disconnect during live delivery"
    );
}

#[tokio::test]
async fn websocket_historical_replay_disconnect_cleans_up() {
    let server = start_server().await;
    for i in 0..200 {
        server
            .engine
            .append(
                "events",
                &format!("k{i}"),
                DataValue::String("v".repeat(128)),
                false,
            )
            .unwrap();
    }
    let baseline = server.engine.broadcast_subscriber_count();
    let session = login(server.ui_port, ADMIN_KEY).await;
    let mut ws = ws_connect(server.ui_port, &session).await;
    ws_send_text(
        &mut ws,
        r#"{"type":"query","query":"from(\"events\").listen()"}"#,
    )
    .await;
    drop(ws);
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.broadcast_subscriber_count() == baseline
        })
        .await,
        "websocket listen subscription leaked after disconnect during replay"
    );
}

#[tokio::test]
async fn websocket_same_session_tab_close_keeps_other_tab_registered() {
    let server = start_server().await;
    let baseline = server.engine.broadcast_subscriber_count();
    let session = login(server.ui_port, ADMIN_KEY).await;

    let mut tab_a = ws_connect(server.ui_port, &session).await;
    let mut tab_b = ws_connect(server.ui_port, &session).await;
    // Ping each tab so handle_socket is running after registration.
    ws_send_text(&mut tab_a, r#"{"type":"ping"}"#).await;
    ws_send_text(&mut tab_b, r#"{"type":"ping"}"#).await;
    ws_read_until(&mut tab_a, "pong").await;
    ws_read_until(&mut tab_b, "pong").await;

    ws_send_text(&mut tab_a, r#"{"type":"query","query":"tail(\"events\")"}"#).await;
    ws_send_text(&mut tab_b, r#"{"type":"query","query":"tail(\"events\")"}"#).await;
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.broadcast_subscriber_count() == baseline + 2
        })
        .await,
        "both tab subscriptions should be registered"
    );

    // Close tab A. The old cleanup matched by session id and removed tab B's
    // registration too, so revoking the key would not close tab B.
    drop(tab_a);
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.broadcast_subscriber_count() == baseline + 1
        })
        .await,
        "closing tab A should release exactly one subscription"
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    server
        .engine
        .append(
            "events",
            "still-visible",
            DataValue::String("ok".into()),
            false,
        )
        .unwrap();
    let got = ws_read_until(&mut tab_b, "still-visible").await;
    assert!(got.contains("query_result"), "{got}");

    // Downgrade the key that backs the shared session; tab B must be evicted.
    let mut downgraded = key_record("admin", "read-only", ADMIN_KEY);
    downgraded.status = "active".to_string();
    server
        .engine
        .append(
            "auth_keys",
            "admin",
            DataValue::String(serde_json::to_string(&downgraded).unwrap()),
            false,
        )
        .unwrap();
    let closed = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match ws_read_text(&mut tab_b).await {
                None => return true,
                Some(_) => continue,
            }
        }
    })
    .await;
    assert_eq!(
        closed.ok(),
        Some(true),
        "tab B was not closed after downgrade"
    );
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.broadcast_subscriber_count() == baseline
        })
        .await,
        "tab B subscription leaked after revocation"
    );
}

#[tokio::test]
async fn native_listen_rejects_unsupported_live_stages_before_replay_or_subscription() {
    let server = start_server().await;
    server
        .engine
        .append(
            "events",
            "h1",
            DataValue::String(r#"{"keep":true,"n":1}"#.into()),
            false,
        )
        .unwrap();
    let baseline = server.engine.broadcast_subscriber_count();
    let mut conn = native_connect(server.db_port, ADMIN_KEY).await;

    for (query, needle) in [
        (r#"from("events") | count().listen()"#, "count"),
        (r#"from("events") | limit(1) .listen()"#, "limit"),
        (r#"from("events") | sort(n) .listen()"#, "sort"),
        (r#"from("events") | page(1, 2).listen()"#, "page"),
        (
            r#"from("events") | vector_filter(n, [1, 2], 0.5).listen()"#,
            "vector_filter",
        ),
        (
            r#"from("events") | vector_search(n, [1, 2], 1).listen()"#,
            "vector_search",
        ),
        (
            r#"from("events") | recall([1.0, 2.0], 1).listen()"#,
            "recall",
        ),
    ] {
        conn.send(LivenFrame::Query(query.to_string()))
            .await
            .unwrap();
        let frame = tokio::time::timeout(Duration::from_secs(3), conn.next())
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for error for {query}"))
            .expect("connection closed")
            .expect("decode error");
        match frame {
            LivenFrame::Err(msg) => {
                assert!(msg.contains("not supported"), "{query}: {msg}");
                assert!(msg.contains(needle), "{query}: {msg}");
            }
            other => panic!("expected unsupported-stage error for {query}, got {other:?}"),
        }
        assert_eq!(
            server.engine.broadcast_subscriber_count(),
            baseline,
            "unsupported subscription must not register a subscriber"
        );
    }

    // A setup error must leave the connection usable for other queries.
    conn.send(LivenFrame::Query("status()".to_string()))
        .await
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(3), conn.next())
        .await
        .expect("status timed out")
        .expect("connection closed")
        .expect("decode error");
    assert!(
        matches!(frame, LivenFrame::Records(_)),
        "unexpected frame: {frame:?}"
    );
    assert_eq!(server.engine.broadcast_subscriber_count(), baseline);
}

#[tokio::test]
async fn websocket_listen_rejects_unsupported_live_stages_before_replay_or_subscription() {
    let server = start_server().await;
    server
        .engine
        .append(
            "events",
            "h1",
            DataValue::String(r#"{"keep":true,"n":1}"#.into()),
            false,
        )
        .unwrap();
    let baseline = server.engine.broadcast_subscriber_count();
    let session = login(server.ui_port, ADMIN_KEY).await;
    let mut ws = ws_connect(server.ui_port, &session).await;

    for (query, needle) in [
        (r#"from("events") | count().listen()"#, "count"),
        (r#"from("events") | group(keep, count()).listen()"#, "group"),
        (
            r#"from("events") | sequence(keep == true, then: keep == true, within: 1000).listen()"#,
            "sequence",
        ),
        (r#"from("events") | limit(1).listen()"#, "limit"),
        (r#"from("events") | distinct(n).listen()"#, "distinct"),
    ] {
        let msg = serde_json::json!({"type": "query", "query": query}).to_string();
        ws_send_text(&mut ws, &msg).await;
        let text = ws_read_until(&mut ws, "\"error\"").await;
        assert!(text.contains("not supported"), "{query}: {text}");
        assert!(text.contains(needle), "{query}: {text}");
        assert_eq!(
            server.engine.broadcast_subscriber_count(),
            baseline,
            "unsupported subscription must not register a subscriber"
        );
    }
}

#[tokio::test]
async fn live_supported_pipeline_replays_history_and_filters_live_events() {
    let server = start_server().await;
    for (key, value) in [
        ("h1", r#"{"type":"click","amount":10,"note":"hist"}"#),
        ("h2", r#"{"type":"other","amount":20}"#),
    ] {
        server
            .engine
            .append("events", key, DataValue::String(value.into()), false)
            .unwrap();
    }
    let baseline = server.engine.broadcast_subscriber_count();
    let query = r#"from("events") | filter(type == "click") | map(type, amount) .listen()"#;

    let mut conn = native_connect(server.db_port, ADMIN_KEY).await;
    conn.send(LivenFrame::Query(query.to_string()))
        .await
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(3), conn.next())
        .await
        .expect("historical replay timed out")
        .expect("connection closed")
        .expect("decode error");
    let LivenFrame::Records(records) = frame else {
        panic!("expected historical records, got {frame:?}");
    };
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key.as_str(), "h1");
    let value = liven::executor::datavalue_to_json(&records[0].value);
    assert_eq!(value["type"], "click");
    assert_eq!(value["amount"], 10);
    assert!(value.get("note").is_none());
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.broadcast_subscriber_count() == baseline + 1
        })
        .await
    );
    server
        .engine
        .namespace(&["tenant"])
        .insert(
            "events",
            "private",
            DataValue::String(r#"{"type":"click","amount":99}"#.into()),
        )
        .unwrap();

    server
        .engine
        .append(
            "events",
            "l1",
            DataValue::String(r#"{"type":"click","amount":30}"#.into()),
            false,
        )
        .unwrap();
    server
        .engine
        .append(
            "events",
            "l2",
            DataValue::String(r#"{"type":"other","amount":40}"#.into()),
            false,
        )
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(3), conn.next())
        .await
        .expect("live event timed out")
        .expect("connection closed")
        .expect("decode error");
    let LivenFrame::Records(records) = frame else {
        panic!("expected live records, got {frame:?}");
    };
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key.as_str(), "l1");
    assert_eq!(
        liven::executor::datavalue_to_json(&records[0].value)["amount"],
        30
    );
    drop(conn);
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.broadcast_subscriber_count() == baseline
        })
        .await,
        "native listen subscription leaked after disconnect"
    );

    let session = login(server.ui_port, ADMIN_KEY).await;
    let mut ws = ws_connect(server.ui_port, &session).await;
    let msg = serde_json::json!({"type": "query", "query": query}).to_string();
    ws_send_text(&mut ws, &msg).await;
    let historical = ws_read_until(&mut ws, "\"h1\"").await;
    assert!(historical.contains("click"), "{historical}");
    assert!(!historical.contains("note"), "{historical}");
    server
        .engine
        .append(
            "events",
            "l3",
            DataValue::String(r#"{"type":"click","amount":50}"#.into()),
            false,
        )
        .unwrap();
    let live = ws_read_until(&mut ws, "\"l3\"").await;
    assert!(live.contains("50"), "{live}");
    drop(ws);
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.broadcast_subscriber_count() == baseline
        })
        .await,
        "websocket listen subscription leaked after disconnect"
    );
}

#[tokio::test]
async fn subscription_historical_replay_errors_are_reported_without_registration() {
    let server = start_server_with_max_scan(2).await;
    for i in 0..5 {
        server
            .engine
            .append(
                "events",
                &format!("k{i}"),
                DataValue::String(r#"{"type":"click"}"#.into()),
                false,
            )
            .unwrap();
    }
    let baseline = server.engine.broadcast_subscriber_count();

    let mut conn = native_connect(server.db_port, ADMIN_KEY).await;
    for (query, needle) in [
        (r#"from("events").listen()"#, "Scan result limit reached"),
        (r#"from("missing").listen()"#, "does not exist"),
    ] {
        conn.send(LivenFrame::Query(query.to_string()))
            .await
            .unwrap();
        let frame = tokio::time::timeout(Duration::from_secs(3), conn.next())
            .await
            .expect("native replay error timed out")
            .expect("connection closed")
            .expect("decode error");
        match frame {
            LivenFrame::Err(msg) => assert!(msg.contains(needle), "{query}: {msg}"),
            other => panic!("expected replay error for {query}, got {other:?}"),
        }
        assert_eq!(server.engine.broadcast_subscriber_count(), baseline);
    }
    drop(conn);

    let session = login(server.ui_port, ADMIN_KEY).await;
    let mut ws = ws_connect(server.ui_port, &session).await;
    for (query, needle) in [
        (r#"from("events").listen()"#, "Scan result limit reached"),
        (r#"from("missing").listen()"#, "does not exist"),
    ] {
        let msg = serde_json::json!({"type": "query", "query": query}).to_string();
        ws_send_text(&mut ws, &msg).await;
        let text = ws_read_until(&mut ws, "\"error\"").await;
        assert!(text.contains(needle), "{query}: {text}");
        assert_eq!(server.engine.broadcast_subscriber_count(), baseline);
    }
}

#[tokio::test]
async fn native_tail_resume_replays_durable_records_then_live() {
    let server = start_server().await;
    let baseline = server.engine.broadcast_subscriber_count();
    let first = server
        .engine
        .append("events", "e1", DataValue::UInt(1), false)
        .unwrap();
    let second = server
        .engine
        .append("events", "e2", DataValue::UInt(2), false)
        .unwrap();
    let mut conn = native_connect(server.db_port, ADMIN_KEY).await;
    conn.send(LivenFrame::Query(format!(
        r#"tail("events", after({}))"#,
        first.sequence_id
    )))
    .await
    .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(3), conn.next())
        .await
        .expect("resume replay timed out")
        .expect("connection closed")
        .expect("decode error");
    let LivenFrame::Records(records) = frame else {
        panic!("expected resumed records, got {frame:?}");
    };
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key.as_str(), "e2");
    assert_eq!(records[0].sequence_id, second.sequence_id);

    let third = server
        .engine
        .append("events", "e3", DataValue::UInt(3), false)
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(3), conn.next())
        .await
        .expect("live tail timed out")
        .expect("connection closed")
        .expect("decode error");
    let LivenFrame::Records(records) = frame else {
        panic!("expected live record, got {frame:?}");
    };
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key.as_str(), "e3");
    assert_eq!(records[0].sequence_id, third.sequence_id);

    drop(conn);
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.broadcast_subscriber_count() == baseline
        })
        .await,
        "resumed tail subscription leaked after disconnect"
    );
}

#[tokio::test]
async fn native_listen_after_skips_snapshot_and_resumes_durable_events() {
    let server = start_server().await;
    let baseline = server.engine.broadcast_subscriber_count();
    let first = server
        .engine
        .append("events", "h1", DataValue::UInt(1), false)
        .unwrap();
    server
        .engine
        .append("events", "h2", DataValue::UInt(2), false)
        .unwrap();
    let mut conn = native_connect(server.db_port, ADMIN_KEY).await;
    conn.send(LivenFrame::Query(format!(
        r#"from("events").listen(after({}))"#,
        first.sequence_id
    )))
    .await
    .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(3), conn.next())
        .await
        .expect("resume replay timed out")
        .expect("connection closed")
        .expect("decode error");
    let LivenFrame::Records(records) = frame else {
        panic!("expected resumed records, got {frame:?}");
    };
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key.as_str(), "h2");

    server
        .engine
        .append("events", "h3", DataValue::UInt(3), false)
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(3), conn.next())
        .await
        .expect("live listen timed out")
        .expect("connection closed")
        .expect("decode error");
    let LivenFrame::Records(records) = frame else {
        panic!("expected live record, got {frame:?}");
    };
    assert_eq!(records[0].key.as_str(), "h3");

    drop(conn);
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.broadcast_subscriber_count() == baseline
        })
        .await,
        "resumed listen subscription leaked after disconnect"
    );
}

async fn connect_with_small_receive_buffer(port: u16) -> TcpStream {
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(256 * 1024).unwrap();
    socket.connect(([127, 0, 0, 1], port).into()).await.unwrap()
}

fn seed_large_replay(engine: &StorageEngine) -> (u64, Vec<u64>) {
    let cursor = engine
        .append("events", "start", DataValue::Null, false)
        .unwrap()
        .sequence_id;
    let payload = DataValue::String("v".repeat(256 * 1024));
    let sequences = (0..48)
        .map(|i| {
            engine
                .append("events", &format!("replay-{i}"), payload.clone(), false)
                .unwrap()
                .sequence_id
        })
        .collect();
    (cursor, sequences)
}

async fn replay_sequence(conn: &mut Framed<TcpStream, LivenCodec>) -> u64 {
    let frame = tokio::time::timeout(Duration::from_secs(3), conn.next())
        .await
        .expect("replay timed out")
        .expect("connection closed during replay")
        .expect("replay frame failed to decode");
    let LivenFrame::Records(records) = frame else {
        panic!("expected replay records, got {frame:?}");
    };
    assert_eq!(records.len(), 1);
    records[0].sequence_id
}

#[tokio::test]
async fn native_partial_durable_replay_half_close_releases_and_resumes() {
    let server = start_server().await;
    let baseline = server.engine.broadcast_subscriber_count();
    let (start, sequences) = seed_large_replay(&server.engine);
    let codec = || LivenCodec::new(true).with_max_frame_len(512 * 1024);

    let replay_queries: [fn(u64) -> String; 2] = [
        |cursor| format!(r#"tail("events", after({cursor}))"#),
        |cursor| format!(r#"from("events").listen(after({cursor}))"#),
    ];
    for query in replay_queries {
        let stream = connect_with_small_receive_buffer(server.db_port).await;
        let mut conn = Framed::new(stream, codec());
        conn.send(LivenFrame::Connect {
            client_id: ADMIN_KEY.to_string(),
            protocol_version: Some(1),
        })
        .await
        .unwrap();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(3), conn.next()).await,
            Ok(Some(Ok(LivenFrame::Ok)))
        ));
        conn.send(LivenFrame::Query(query(start))).await.unwrap();
        let last_seen = replay_sequence(&mut conn).await;
        assert_eq!(last_seen, sequences[0]);
        assert_eq!(server.engine.broadcast_subscriber_count(), baseline + 1);

        // Keep the read half open without draining the rest of the replay.
        conn.get_mut().shutdown().await.unwrap();
        assert!(
            wait_for(Duration::from_secs(3), || {
                server.engine.broadcast_subscriber_count() == baseline
                    && server.engine.conn_semaphore.available_permits()
                        == server.engine.max_connections
            })
            .await,
            "half-close did not release subscription and connection during replay"
        );
        drop(conn);

        let mut resumed = native_connect(server.db_port, ADMIN_KEY).await;
        *resumed.codec_mut() = codec();
        resumed
            .send(LivenFrame::Query(query(last_seen)))
            .await
            .unwrap();
        for &sequence in &sequences[1..] {
            assert_eq!(replay_sequence(&mut resumed).await, sequence);
        }
        drop(resumed);
        assert!(
            wait_for(Duration::from_secs(3), || {
                server.engine.broadcast_subscriber_count() == baseline
                    && server.engine.conn_semaphore.available_permits()
                        == server.engine.max_connections
            })
            .await,
            "resumed subscription did not clean up"
        );
    }
}

#[tokio::test]
async fn native_tail_resume_rejects_ahead_and_protected_streams() {
    let server = start_server().await;
    let baseline = server.engine.broadcast_subscriber_count();
    let first = server
        .engine
        .append("events", "e1", DataValue::UInt(1), false)
        .unwrap();
    let ahead = first.sequence_id + 100;
    let mut conn = native_connect(server.db_port, ADMIN_KEY).await;
    conn.send(LivenFrame::Query(format!(
        r#"tail("events", after({ahead}))"#
    )))
    .await
    .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(3), conn.next())
        .await
        .expect("error timed out")
        .expect("connection closed")
        .expect("decode error");
    match frame {
        LivenFrame::Err(message) => {
            assert!(message.contains("ahead of current sequence"), "{message}");
        }
        other => panic!("expected error, got {other:?}"),
    }
    assert_eq!(server.engine.broadcast_subscriber_count(), baseline);

    // A non-admin key cannot subscribe to the protected authentication stream,
    // including through the resumable tail form.
    let mut operator = native_connect(server.db_port, OPERATOR_KEY).await;
    operator
        .send(LivenFrame::Query(
            r#"tail("auth_keys", after(0))"#.to_string(),
        ))
        .await
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(3), operator.next())
        .await
        .expect("protected error timed out")
        .expect("connection closed")
        .expect("decode error");
    match frame {
        LivenFrame::Err(message) => {
            assert!(message.contains("permission denied"), "{message}");
        }
        other => panic!("expected protected-stream error, got {other:?}"),
    }
    assert_eq!(server.engine.broadcast_subscriber_count(), baseline);
}

#[tokio::test]
async fn websocket_stalled_replay_releases_subscription_without_draining() {
    let server = start_server().await;
    let baseline = server.engine.broadcast_subscriber_count();
    let (start, _) = seed_large_replay(&server.engine);
    let session = login(server.ui_port, ADMIN_KEY).await;
    let stream = connect_with_small_receive_buffer(server.ui_port).await;
    let mut ws = ws_upgrade(stream, server.ui_port, &session).await;
    let query = serde_json::json!({
        "type": "query",
        "query": format!(r#"tail("events", after({start}))"#),
    });
    ws_send_text(&mut ws, &query.to_string()).await;
    ws_read_until(&mut ws, "replay-0").await;
    assert_eq!(server.engine.broadcast_subscriber_count(), baseline + 1);

    // The application pong competes with replay for the sender. Neither can
    // rely on the peer draining its receive buffer to unblock socket cleanup.
    ws_send_text(&mut ws, r#"{"type":"ping"}"#).await;
    assert!(
        wait_for(Duration::from_secs(10), || {
            server.engine.broadcast_subscriber_count() == baseline
        })
        .await,
        "stalled replay retained the subscription"
    );
}

#[tokio::test]
async fn websocket_tail_resume_replays_durable_then_live_records() {
    let server = start_server().await;
    let baseline = server.engine.broadcast_subscriber_count();
    let first = server
        .engine
        .append("events", "ws1", DataValue::UInt(1), false)
        .unwrap();
    server
        .engine
        .append("events", "ws2", DataValue::UInt(2), false)
        .unwrap();
    let session = login(server.ui_port, ADMIN_KEY).await;
    let mut ws = ws_connect(server.ui_port, &session).await;
    let msg = serde_json::json!({
        "type": "query",
        "query": format!(r#"tail("events", after({}))"#, first.sequence_id),
    })
    .to_string();
    ws_send_text(&mut ws, &msg).await;
    let resumed = ws_read_until(&mut ws, "ws2").await;
    assert!(resumed.contains("query_result"), "{resumed}");
    assert!(!resumed.contains("ws1"), "snapshot must not be replayed");
    server
        .engine
        .append("events", "ws3", DataValue::UInt(3), false)
        .unwrap();
    let live = ws_read_until(&mut ws, "ws3").await;
    assert!(live.contains("query_result"), "{live}");
    drop(ws);
    assert!(
        wait_for(Duration::from_secs(3), || {
            server.engine.broadcast_subscriber_count() == baseline
        })
        .await,
        "websocket resumed tail subscription leaked after disconnect"
    );
}

#[tokio::test]
async fn embedded_dropped_subscription_receiver_releases_slot() {
    let dir = tempfile::tempdir().unwrap();
    let db = liven::Liven::open(dir.path()).unwrap();
    assert_eq!(db.engine().broadcast_subscriber_count(), 0);
    let rx = db.subscribe();
    assert_eq!(db.engine().broadcast_subscriber_count(), 1);
    drop(rx);
    assert_eq!(db.engine().broadcast_subscriber_count(), 0);
    assert!(db.subscribe_sync(Duration::ZERO).unwrap().is_none());
    assert_eq!(db.engine().broadcast_subscriber_count(), 0);
}

#[test]
fn server_shutdown_with_active_subscription_releases_subscribers() {
    let dir = tempfile::tempdir().unwrap();
    let db_port = free_port();
    let ui_port = loop {
        let p = free_port();
        if p != db_port {
            break p;
        }
    };
    let config = config_for(dir.path(), db_port, ui_port);
    let engine = Arc::new(StorageEngine::new(dir.path(), 1024 * 1024).unwrap());
    let admin = key_record("admin", "admin", ADMIN_KEY);
    engine
        .append(
            "auth_keys",
            "admin",
            DataValue::String(serde_json::to_string(&admin).unwrap()),
            false,
        )
        .unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let engine_for_test = engine.clone();
    let _client_stream = rt.block_on(async move {
        let engine_clone = engine_for_test.clone();
        tokio::spawn(async move {
            let _ = run_server(engine_clone, config, true).await;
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
        let addr = format!("127.0.0.1:{db_port}?auth_key={ADMIN_KEY}");
        let client = LivenClient::connect_with_auth_mode(&addr, "test", "auth_key")
            .await
            .unwrap();
        let stream = client.listen("events").await.unwrap();
        assert!(
            wait_for(Duration::from_secs(3), || {
                engine_for_test.broadcast_subscriber_count() == 1
            })
            .await,
            "subscription was not active before shutdown"
        );
        stream
    });
    assert_eq!(engine.broadcast_subscriber_count(), 1);
    drop(rt);
    assert_eq!(
        engine.broadcast_subscriber_count(),
        0,
        "subscription task survived server runtime shutdown"
    );
    let _ = dir;
}

#[tokio::test]
async fn rust_client_filtered_replay_hands_off_to_concurrent_writes() {
    use liven::query::{Filter, Pipeline};
    let server = start_server().await;
    let baseline = server.engine.broadcast_subscriber_count();
    let addr = format!("127.0.0.1:{}", server.db_port);
    let mut writer = LivenClient::connect_with_id(&addr, ADMIN_KEY)
        .await
        .unwrap();
    let first = writer
        .insert("events", "checkpoint", serde_json::json!({"kind":"take"}))
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    let batch = writer
        .insert_many(
            "events",
            vec![
                ("replayed".into(), serde_json::json!({"kind":"take"})),
                ("filtered".into(), serde_json::json!({"kind":"skip"})),
            ],
        )
        .await
        .unwrap();
    assert_eq!(batch.len(), 2);
    assert!(batch[0].sequence_id < batch[1].sequence_id);
    let pipeline = || Pipeline::from("events").filter(Filter::field("kind").equals("take"));
    let client = LivenClient::connect_with_id(&addr, ADMIN_KEY)
        .await
        .unwrap();
    let mut snapshot = client.subscribe(&pipeline().build_listen()).await.unwrap();
    let mut keys = Vec::new();
    for _ in 0..2 {
        let row = tokio::time::timeout(Duration::from_secs(3), snapshot.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        keys.push(row.key.to_string());
    }
    keys.sort();
    assert_eq!(keys, ["checkpoint", "replayed"]);
    drop(snapshot);

    let client = LivenClient::connect_with_id(&addr, ADMIN_KEY)
        .await
        .unwrap();
    let mut feed = client
        .subscribe(&pipeline().build_listen_after(first[0].sequence_id))
        .await
        .unwrap();
    let writes = tokio::spawn(async move {
        writer
            .insert_many(
                "events",
                vec![
                    ("concurrent".into(), serde_json::json!({"kind":"take"})),
                    (
                        "concurrent-filtered".into(),
                        serde_json::json!({"kind":"skip"}),
                    ),
                ],
            )
            .await
            .unwrap()
    });
    let second = tokio::time::timeout(Duration::from_secs(3), feed.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(second.sequence_id, batch[0].sequence_id);
    let third = tokio::time::timeout(Duration::from_secs(3), feed.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(third.sequence_id, writes.await.unwrap()[0].sequence_id);
    assert_eq!(third.key.as_str(), "concurrent");
    drop(feed);
    assert!(
        wait_for(Duration::from_secs(3), || server
            .engine
            .broadcast_subscriber_count()
            == baseline)
        .await
    );

    let client = LivenClient::connect_with_id(&addr, ADMIN_KEY)
        .await
        .unwrap();
    let mut rejected = client.listen_after("events", u64::MAX).await.unwrap();
    let error = tokio::time::timeout(Duration::from_secs(3), rejected.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(error.to_string().contains("ahead of current sequence"));
    assert!(rejected.next().await.is_none());
}

#[tokio::test]
async fn rust_client_strings_and_quoted_projections_round_trip() {
    let server = start_server().await;
    let addr = format!("127.0.0.1:{}", server.db_port);
    let mut client = LivenClient::connect_with_id(&addr, ADMIN_KEY)
        .await
        .unwrap();
    let field = "field with spaces";
    let text = "quoted \" text \\ \u{0008}\u{000c}\u{0001}\n😀";
    let value = serde_json::json!({ (field): text, "filter_value": text });
    let single = client.insert("events", "1", value.clone()).await.unwrap();
    let batch = client
        .insert_many("events", vec![("2".into(), value.clone())])
        .await
        .unwrap();
    assert_eq!(single.len(), 1);
    assert_eq!(batch.len(), 1);
    assert!(
        client
            .insert_many(
                "events",
                vec![("3".into(), value.clone()), ("2".into(), value)]
            )
            .await
            .is_err()
    );
    assert!(client.get("events", "3").await.unwrap().is_empty());
    let filtered = client
        .filter(
            "events",
            liven::query::Filter::field("filter_value").equals(text),
        )
        .await
        .unwrap();
    assert_eq!(filtered.len(), 2);
    let projected = client.map("events", vec![field.into()]).await.unwrap();
    assert_eq!(projected.len(), 2);
    for row in projected {
        let DataValue::String(value) = row.value else {
            panic!("expected JSON projection")
        };
        let value: serde_json::Value = serde_json::from_str(&value).unwrap();
        assert_eq!(value[field], text);
    }
}
