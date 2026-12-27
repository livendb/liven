#![cfg(feature = "server")]
//! F11 regressions: blocking engine work is isolated from async network
//! handling, bounded, and cooperative with client cancellation.

use futures_util::StreamExt;
use liven::client::LivenClient;
use liven::config::{
    AppConfig, AuthKeyConfig, LimitsConfig, SecurityConfig, ServerConfig, StorageConfig,
};
use liven::executor::execute_query;
use liven::parser::parse_query;
use liven::server::{
    AuthKeyRecord, gate_wait_probe, reset_gate_wait_probe, reset_server_blocking_probe,
    reset_server_cancel_probe, run_server, server_blocking_limit, server_blocking_probe,
    server_cancel_probe, server_read_blocking_limit,
};
use liven::storage::{StorageEngine, StorageOptions, clear_scan_test_hook, set_scan_test_hook};
use liven::types::DataValue;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

static TEST_SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn serial() -> tokio::sync::MutexGuard<'static, ()> {
    TEST_SERIAL.lock().await
}

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn config_for(dir: &std::path::Path, db_port: u16, ui_port: u16, mode: &str) -> AppConfig {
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
            max_segment_size_mb: 64,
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
            max_index_ram_mb: 256,
            max_segment_size_mb: 64,
            max_scan_results: 100_000,
            index_high_water_percent: 90,
            scan_threads: 0,
        },
        security: SecurityConfig {
            mode: mode.to_string(),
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

fn open_engine(dir: &std::path::Path) -> Arc<StorageEngine> {
    Arc::new(
        StorageOptions::new(dir)
            .max_index_ram_bytes(64 * 1024 * 1024)
            .snapshot_interval_secs(0)
            .open()
            .unwrap(),
    )
}

async fn launch_server(
    engine: Arc<StorageEngine>,
    dir: &std::path::Path,
    mode: &str,
) -> (u16, u16) {
    let db_port = free_port();
    let ui_port = loop {
        let p = free_port();
        if p != db_port {
            break p;
        }
    };
    let config = config_for(dir, db_port, ui_port, mode);
    tokio::spawn(async move {
        let _ = run_server(engine, config, true).await;
    });
    for port in [db_port, ui_port] {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    (db_port, ui_port)
}

async fn send_http(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(String, String)],
    body: Option<&str>,
) -> std::io::Result<(u16, Vec<(String, String)>, String)> {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}")).await?;
    let content_len = body.map(|b| b.len()).unwrap_or(0);
    let mut req =
        format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n");
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    if body.is_some() {
        req.push_str(&format!("Content-Length: {content_len}\r\n"));
    }
    req.push_str("\r\n");
    if let Some(body) = body {
        req.push_str(body);
    }
    stream.write_all(req.as_bytes()).await?;
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await?;
    let resp = String::from_utf8_lossy(&response).to_string();
    let (head, body) = resp.split_once("\r\n\r\n").unwrap_or((&resp, ""));
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .unwrap_or(0);
    let mut parsed = Vec::new();
    for line in head.lines().skip(1) {
        if let Some((k, v)) = line.split_once(':') {
            parsed.push((k.trim().to_ascii_lowercase(), v.trim().to_string()));
        }
    }
    Ok((status, parsed, body.to_string()))
}

async fn login(ui_port: u16, raw_key: &str) -> (u16, Option<String>) {
    let body = serde_json::json!({ "token": raw_key }).to_string();
    let headers = vec![("content-type".to_string(), "application/json".to_string())];
    let Ok((status, hdrs, _)) = send_http(
        ui_port,
        "POST",
        "/api/system/auth/login",
        &headers,
        Some(&body),
    )
    .await
    else {
        return (0, None);
    };
    let session = hdrs.into_iter().find_map(|(k, v)| {
        if k == "set-cookie" {
            v.strip_prefix("liven_session=")
                .and_then(|s| s.split(';').next())
                .map(str::to_string)
        } else {
            None
        }
    });
    (status, session)
}

async fn native_connect(db_port: u16, mode: &str, raw: Option<&str>) -> LivenClient {
    let addr = match raw {
        Some(key) => format!("127.0.0.1:{db_port}?auth_key={key}"),
        None => format!("127.0.0.1:{db_port}"),
    };
    LivenClient::connect_with_auth_mode(&addr, "bench", mode)
        .await
        .unwrap()
}

async fn ws_connect(ui_port: u16, cookie: Option<&str>) -> TcpStream {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{ui_port}"))
        .await
        .unwrap();
    let cookie_line = cookie
        .map(|c| format!("Cookie: liven_session={c}\r\n"))
        .unwrap_or_default();
    let req = format!(
        "GET /ws HTTP/1.1\r\nHost: 127.0.0.1:{ui_port}\r\n\
         Upgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         {cookie_line}\r\n"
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
    assert!(String::from_utf8_lossy(&buf).starts_with("HTTP/1.1 101"));
    stream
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

async fn ws_read_until(stream: &mut TcpStream, needle: &str, timeout: Duration) -> String {
    tokio::time::timeout(timeout, async {
        loop {
            let Some(text) = ws_read_text(stream).await else {
                panic!("websocket closed before {needle}");
            };
            if text.contains(needle) {
                return text;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for websocket message containing {needle}"))
}

async fn wait_until<F>(timeout: Duration, mut pred: F) -> bool
where
    F: FnMut() -> bool,
{
    let deadline = Instant::now() + timeout;
    loop {
        if pred() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

struct ScanGate {
    target: String,
    started: AtomicUsize,
    released: AtomicBool,
    lock: Mutex<()>,
    cv: Condvar,
}

impl ScanGate {
    fn new(target: &str) -> Arc<Self> {
        Arc::new(Self {
            target: target.to_string(),
            started: AtomicUsize::new(0),
            released: AtomicBool::new(false),
            lock: Mutex::new(()),
            cv: Condvar::new(),
        })
    }

    fn install(self: &Arc<Self>) {
        let gate = Arc::clone(self);
        set_scan_test_hook(move |stream| {
            if stream != gate.target {
                return;
            }
            gate.started.fetch_add(1, Ordering::SeqCst);
            let mut guard = gate.lock.lock().unwrap();
            let deadline = Instant::now() + Duration::from_secs(4);
            while !gate.released.load(Ordering::SeqCst) {
                let now = Instant::now();
                if now >= deadline {
                    break;
                }
                let (next, _) = gate.cv.wait_timeout(guard, deadline - now).unwrap();
                guard = next;
            }
        });
    }

    fn started(&self) -> usize {
        self.started.load(Ordering::SeqCst)
    }

    fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
        self.cv.notify_all();
    }
}

struct HookGuard;
impl HookGuard {
    fn new() -> Self {
        Self
    }
}
impl Drop for HookGuard {
    fn drop(&mut self) {
        clear_scan_test_hook();
    }
}

fn auth_record(key_id: &str, role: &str, raw: &str) -> AuthKeyRecord {
    let hash = liven::security::hex_encode(blake3::hash(raw.as_bytes()).as_bytes());
    AuthKeyRecord {
        key_id: key_id.to_string(),
        role: role.to_string(),
        auth_key: hash,
        status: "active".to_string(),
        allowed_tags: Vec::new(),
        stream_rules: Vec::new(),
    }
}

fn append_auth(engine: &StorageEngine, key_id: &str, role: &str, raw: &str) {
    let rec = auth_record(key_id, role, raw);
    engine
        .append(
            "auth_keys",
            key_id,
            DataValue::String(serde_json::to_string(&rec).unwrap()),
            false,
        )
        .unwrap();
}

fn append_records(engine: &StorageEngine, stream: &str, count: usize) {
    let mut batch = Vec::with_capacity(count);
    for i in 0..count {
        batch.push((
            stream.to_string(),
            format!("k{i}"),
            DataValue::String(format!("v{i}")),
        ));
        if batch.len() == 500 {
            engine.append_batch(std::mem::take(&mut batch)).unwrap();
        }
    }
    if !batch.is_empty() {
        engine.append_batch(batch).unwrap();
    }
}

#[tokio::test]
async fn expensive_query_offload_keeps_runtime_and_cheap_requests_responsive() {
    let _serial = serial().await;
    let dir = tempfile::tempdir().unwrap();
    let engine = open_engine(dir.path());
    append_records(&engine, "f11_slow", 200);
    append_records(&engine, "f11_fast", 3);
    let (db_port, ui_port) = launch_server(engine.clone(), dir.path(), "none").await;

    let gate = ScanGate::new("f11_slow");
    gate.install();
    let _hook = HookGuard::new();
    reset_server_blocking_probe();

    let query_body = serde_json::json!({ "query": "from(\"f11_slow\") | count()" }).to_string();
    let expensive_task = tokio::spawn(async move {
        send_http(
            ui_port,
            "POST",
            "/api/query",
            &[("content-type".to_string(), "application/json".to_string())],
            Some(&query_body),
        )
        .await
    });
    assert!(
        wait_until(Duration::from_secs(3), || gate.started() == 1).await,
        "expensive query never entered the scan hook"
    );
    assert_eq!(server_blocking_probe().0, 1);

    // The async runtime must remain responsive while the scan is blocked.
    let (status, _, _) = tokio::time::timeout(
        Duration::from_secs(1),
        send_http(ui_port, "GET", "/api/health?type=live", &[], None),
    )
    .await
    .expect("health request timed out while expensive query blocked")
    .unwrap();
    assert_eq!(status, 200);

    // Cheap native query on a different stream.
    let mut native = native_connect(db_port, "none", None).await;
    let records = tokio::time::timeout(
        Duration::from_secs(1),
        native.query("from(\"f11_fast\") | get(\"k0\")"),
    )
    .await
    .expect("native lookup timed out")
    .unwrap();
    assert_eq!(records.len(), 1);

    // Cheap WebSocket query on a different stream.
    let mut ws = ws_connect(ui_port, None).await;
    ws_send_text(
        &mut ws,
        r#"{"type":"query","query":"from(\"f11_fast\") | get(\"k0\")"}"#,
    )
    .await;
    let ws_text = ws_read_until(&mut ws, "query_result", Duration::from_secs(2)).await;
    assert!(ws_text.contains("k0"), "unexpected ws: {ws_text}");
    drop(ws);

    gate.release();
    let (status, _, body) = expensive_task.await.unwrap().unwrap();
    assert_eq!(status, 200, "expensive query failed: {body}");
    assert!(body.contains("200"), "expected count 200 in body: {body}");
    assert!(wait_until(Duration::from_secs(2), || server_blocking_probe().0 == 0).await);
}

#[cfg(feature = "test-hooks")]
struct EnvGuard {
    key: &'static str,
    previous: Option<String>,
}

#[cfg(feature = "test-hooks")]
impl EnvGuard {
    fn set(key: &'static str, value: &str) -> Self {
        let previous = std::env::var(key).ok();
        // SAFETY: all env-mutating tests in this binary are serialized by
        // TEST_SERIAL and no other test reads this variable concurrently.
        unsafe { std::env::set_var(key, value) };
        Self { key, previous }
    }
}

#[cfg(feature = "test-hooks")]
impl Drop for EnvGuard {
    fn drop(&mut self) {
        // SAFETY: see EnvGuard::set.
        unsafe {
            match &self.previous {
                Some(v) => std::env::set_var(self.key, v),
                None => std::env::remove_var(self.key),
            }
        }
    }
}

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn rest_ingest_offloads_durability_wait_from_worker() {
    let _serial = serial().await;
    let dir = tempfile::tempdir().unwrap();
    let engine = open_engine(dir.path());
    let (_db_port, ui_port) = launch_server(engine.clone(), dir.path(), "none").await;
    reset_server_blocking_probe();

    let _stall = EnvGuard::set("LIVEN_TEST_FLUSH_STALL_MS", "600");
    let body = r#"[{"stream":"writes","key":"stalled","value":{"n":1}}]"#.to_string();
    let ingest_task = tokio::spawn(async move {
        send_http(
            ui_port,
            "POST",
            "/api/ingest",
            &[("content-type".to_string(), "application/json".to_string())],
            Some(&body),
        )
        .await
    });
    assert!(
        wait_until(Duration::from_secs(2), || server_blocking_probe().0 == 1).await,
        "ingest did not enter the blocking gate"
    );
    assert!(
        wait_until(Duration::from_secs(2), || {
            engine
                .commit_queue_health(Duration::from_millis(0))
                .is_err()
        })
        .await,
        "write acknowledgement was not waiting on the stalled flusher"
    );

    let (status, _, _) = tokio::time::timeout(
        Duration::from_secs(1),
        send_http(ui_port, "GET", "/api/health?type=live", &[], None),
    )
    .await
    .expect("health request timed out during stalled ingest")
    .unwrap();
    assert_eq!(status, 200);

    let (status, _, body) = ingest_task.await.unwrap().unwrap();
    assert_eq!(status, 200, "ingest failed: {body}");
    assert!(engine.get("writes", "stalled").unwrap().is_some());
    assert!(wait_until(Duration::from_secs(2), || server_blocking_probe().0 == 0).await);
}

#[tokio::test]
async fn historical_replay_cancellation_stops_scan_and_releases_permit_repeatedly() {
    let _serial = serial().await;
    let dir = tempfile::tempdir().unwrap();
    let engine = open_engine(dir.path());
    append_records(&engine, "f11_replay", 400);
    let (_db_port, ui_port) = launch_server(engine.clone(), dir.path(), "none").await;
    let subscribers_before = engine.broadcast_subscriber_count();

    let frames_before = engine.frames_read.load(Ordering::Relaxed);
    for _ in 0..3 {
        let gate = ScanGate::new("f11_replay");
        gate.install();
        let _hook = HookGuard::new();
        reset_server_blocking_probe();
        reset_server_cancel_probe();

        let mut ws = ws_connect(ui_port, None).await;
        ws_send_text(
            &mut ws,
            r#"{"type":"query","query":"from(\"f11_replay\").listen()"}"#,
        )
        .await;
        assert!(
            wait_until(Duration::from_secs(3), || gate.started() == 1).await,
            "historical replay never started"
        );
        assert_eq!(server_blocking_probe().0, 1);

        drop(ws);
        assert!(
            wait_until(Duration::from_secs(3), || server_cancel_probe() >= 1).await,
            "cancellation flag was not set after client disconnect"
        );
        // The permit remains owned by the still-running blocking closure.
        assert_eq!(server_blocking_probe().0, 1);

        gate.release();
        assert!(
            wait_until(Duration::from_secs(3), || server_blocking_probe().0 == 0).await,
            "cancelled blocking replay did not release its permit"
        );
        assert_eq!(
            engine.frames_read.load(Ordering::Relaxed),
            frames_before,
            "cancelled replay must stop before reading records"
        );
        assert_eq!(engine.broadcast_subscriber_count(), subscribers_before);
    }
}

#[tokio::test]
async fn blocking_gate_limits_concurrency_and_owns_permits_until_completion() {
    let _serial = serial().await;
    let dir = tempfile::tempdir().unwrap();
    let engine = open_engine(dir.path());
    append_records(&engine, "f11_gate", 50);
    let (db_port, _ui_port) = launch_server(engine.clone(), dir.path(), "none").await;
    let limit = server_read_blocking_limit();
    let total_limit = server_blocking_limit();
    assert!(limit >= 4);
    assert!(limit < total_limit, "write reserve must remain available");

    let gate = ScanGate::new("f11_gate");
    gate.install();
    let _hook = HookGuard::new();
    reset_server_blocking_probe();
    reset_server_cancel_probe();

    let mut handles = Vec::new();
    for _ in 0..limit {
        handles.push(tokio::spawn(async move {
            let mut client = native_connect(db_port, "none", None).await;
            client.query("from(\"f11_gate\") | count()").await
        }));
    }
    assert!(
        wait_until(Duration::from_secs(4), || gate.started() == limit).await,
        "blocking gate did not admit the configured number of read operations"
    );
    let (active, peak) = server_blocking_probe();
    assert_eq!(active, limit);
    assert_eq!(peak, limit);

    // Cancel two in-flight clients. Their permits must stay owned until the
    // blocking closures actually finish, so queued work cannot bypass the cap.
    let aborted_a = handles.remove(0);
    let aborted_b = handles.remove(0);
    aborted_a.abort();
    aborted_b.abort();
    assert!(
        wait_until(Duration::from_secs(2), || server_cancel_probe() >= 2).await,
        "cancelled native queries did not set their cancellation guards"
    );
    assert_eq!(server_blocking_probe().0, limit);

    let mut queued = Vec::new();
    for _ in 0..4 {
        queued.push(tokio::spawn(async move {
            let mut client = native_connect(db_port, "none", None).await;
            client.query("from(\"f11_gate\") | count()").await
        }));
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        server_blocking_probe().0,
        limit,
        "cancelled requests must not release permits early"
    );
    assert_eq!(gate.started(), limit, "queued work entered past the gate");
    assert_eq!(server_blocking_probe().1, limit);

    gate.release();
    for handle in handles {
        let result = handle.await.unwrap();
        assert!(result.is_ok(), "active query failed: {result:?}");
    }
    for handle in queued {
        let result = handle.await.unwrap();
        assert!(result.is_ok(), "queued query failed: {result:?}");
    }
    assert!(wait_until(Duration::from_secs(2), || server_blocking_probe().0 == 0).await);
    assert!(
        server_blocking_probe().1 <= total_limit,
        "blocking concurrency exceeded the configured cap"
    );
}

#[tokio::test]
async fn cancelled_request_waiting_for_read_permit_does_not_execute() {
    let _serial = serial().await;
    let dir = tempfile::tempdir().unwrap();
    let engine = open_engine(dir.path());
    append_records(&engine, "f11_wait", 30);
    let (db_port, _ui_port) = launch_server(engine.clone(), dir.path(), "none").await;
    let read_limit = server_read_blocking_limit();

    let gate = ScanGate::new("f11_wait");
    gate.install();
    let _hook = HookGuard::new();
    reset_server_blocking_probe();

    let mut readers = Vec::new();
    for _ in 0..read_limit {
        readers.push(tokio::spawn(async move {
            let mut client = native_connect(db_port, "none", None).await;
            client.query("from(\"f11_wait\") | count()").await
        }));
    }
    assert!(wait_until(Duration::from_secs(4), || gate.started() == read_limit).await);

    reset_gate_wait_probe();
    let waiter = tokio::spawn(async move {
        let mut client = native_connect(db_port, "none", None).await;
        client.query("from(\"f11_wait\") | count()").await
    });
    assert!(
        wait_until(Duration::from_secs(3), || gate_wait_probe().0 == 1).await,
        "cancellable request did not wait on the read permit"
    );
    waiter.abort();
    assert!(
        wait_until(Duration::from_secs(2), || gate_wait_probe().0 == 0).await,
        "cancelled waiter did not release its waiting state"
    );

    gate.release();
    for handle in readers {
        assert!(handle.await.unwrap().is_ok());
    }
    assert_eq!(
        gate.started(),
        read_limit,
        "cancelled queued request executed after permit release"
    );
    assert!(wait_until(Duration::from_secs(2), || server_blocking_probe().0 == 0).await);
}

#[tokio::test]
async fn write_progresses_while_all_read_permits_are_blocked() {
    let _serial = serial().await;
    let dir = tempfile::tempdir().unwrap();
    let engine = open_engine(dir.path());
    append_records(&engine, "f11_busy", 50);
    let (db_port, _ui_port) = launch_server(engine.clone(), dir.path(), "none").await;
    let read_limit = server_read_blocking_limit();
    let total_limit = server_blocking_limit();
    let reserve = total_limit - read_limit;
    assert!(reserve > 0);

    let gate = ScanGate::new("f11_busy");
    gate.install();
    let _hook = HookGuard::new();
    reset_server_blocking_probe();

    let mut reads = Vec::new();
    for _ in 0..read_limit {
        reads.push(tokio::spawn(async move {
            let mut client = native_connect(db_port, "none", None).await;
            client.query("from(\"f11_busy\") | count()").await
        }));
    }
    assert!(
        wait_until(Duration::from_secs(4), || gate.started() == read_limit).await,
        "read gate was not saturated"
    );

    let mut writes = Vec::new();
    for i in 0..reserve {
        writes.push(tokio::spawn(async move {
            let mut client = native_connect(db_port, "none", None).await;
            client
                .query(&format!(
                    "from(\"f11_writes\").insert(\"w{i}\", {{\"n\":{i}}})"
                ))
                .await
        }));
    }
    for (i, handle) in writes.into_iter().enumerate() {
        let result = tokio::time::timeout(Duration::from_secs(3), handle)
            .await
            .unwrap_or_else(|_| panic!("write {i} was starved by read scans"))
            .unwrap();
        assert!(result.is_ok(), "write {i} failed: {result:?}");
        assert!(
            engine
                .get("f11_writes", &format!("w{i}"))
                .unwrap()
                .is_some()
        );
    }
    assert_eq!(gate.started(), read_limit, "reads must still be blocked");

    gate.release();
    for handle in reads {
        assert!(handle.await.unwrap().is_ok());
    }
    assert!(wait_until(Duration::from_secs(2), || server_blocking_probe().0 == 0).await);
    assert!(server_blocking_probe().1 <= total_limit);
}

async fn run_queued_rest_revalidation_scenario(action: &str) {
    const ADMIN_RAW: &str = "f11-revalidation-admin-key-0123456789abcdef0123456789";
    const USER_RAW: &str = "f11-revalidation-user-key-0123456789abcdef0123456789a";
    let dir = tempfile::tempdir().unwrap();
    let engine = open_engine(dir.path());
    append_auth(&engine, "admin", "admin", ADMIN_RAW);
    append_auth(&engine, "user", "read-only", USER_RAW);
    append_records(&engine, "f11_fast", 3);
    append_records(&engine, "f11_queue", 20);
    let (db_port, ui_port) = launch_server(engine.clone(), dir.path(), "auth_key").await;

    let (status, admin_session) = login(ui_port, ADMIN_RAW).await;
    assert_eq!(status, 200);
    let admin_session = admin_session.expect("admin session");
    let (status, user_session) = login(ui_port, USER_RAW).await;
    assert_eq!(status, 200);
    let user_session = user_session.expect("user session");

    let read_limit = server_read_blocking_limit();
    let gate = ScanGate::new("f11_queue");
    gate.install();
    let _hook = HookGuard::new();
    reset_gate_wait_probe();

    let mut readers = Vec::new();
    for _ in 0..read_limit {
        readers.push(tokio::spawn(async move {
            let mut client = native_connect(db_port, "auth_key", Some(ADMIN_RAW)).await;
            client.query("from(\"f11_queue\") | count()").await
        }));
    }
    assert!(
        wait_until(Duration::from_secs(4), || gate.started() == read_limit).await,
        "read gate was not saturated"
    );

    let user_headers = vec![
        (
            "cookie".to_string(),
            format!("liven_session={user_session}"),
        ),
        ("content-type".to_string(), "application/json".to_string()),
    ];
    let query_body = serde_json::json!({ "query": "from(\"f11_fast\") | count()" }).to_string();
    let queued_headers = user_headers.clone();
    let queued = tokio::spawn(async move {
        send_http(
            ui_port,
            "POST",
            "/api/query",
            &queued_headers,
            Some(&query_body),
        )
        .await
    });
    assert!(
        wait_until(Duration::from_secs(3), || gate_wait_probe().1 > 0).await,
        "queued REST request never waited for a permit"
    );

    let admin_headers = vec![
        (
            "cookie".to_string(),
            format!("liven_session={admin_session}"),
        ),
        ("content-type".to_string(), "application/json".to_string()),
    ];
    let (status, _, body) = match action {
        "revoke" => {
            let body = serde_json::json!({ "key_id": "user" }).to_string();
            send_http(
                ui_port,
                "POST",
                "/api/system/auth/keys/revoke",
                &admin_headers,
                Some(&body),
            )
            .await
            .unwrap()
        }
        "logout" => send_http(
            ui_port,
            "POST",
            "/api/system/auth/logout",
            &user_headers,
            None,
        )
        .await
        .unwrap(),
        "role" => {
            let body = serde_json::json!({
                "key_id": "user",
                "role": "read-only",
                "stream_rules": [{ "stream": "other", "capabilities": ["read"] }]
            })
            .to_string();
            send_http(
                ui_port,
                "POST",
                "/api/system/auth/keys/role",
                &admin_headers,
                Some(&body),
            )
            .await
            .unwrap()
        }
        other => panic!("unknown action {other}"),
    };
    assert_eq!(status, 200, "{action} action failed: {body}");

    gate.release();
    for handle in readers {
        assert!(handle.await.unwrap().is_ok());
    }
    let (status, _, response_body) = queued.await.unwrap().unwrap();
    assert_eq!(
        status, 401,
        "{action}: queued REST request bypassed revalidation: {response_body}"
    );
}

#[tokio::test]
async fn rest_queued_requests_revalidate_after_revocation_logout_and_role_change() {
    let _serial = serial().await;
    run_queued_rest_revalidation_scenario("revoke").await;
    run_queued_rest_revalidation_scenario("logout").await;
    run_queued_rest_revalidation_scenario("role").await;
}

#[tokio::test]
async fn auth_revocation_during_blocked_expensive_query_cancels_and_revokes() {
    let _serial = serial().await;
    const ADMIN_ONE: &str = "f11-admin-one-key-0123456789abcdef0123456789abcdef";
    const ADMIN_TWO: &str = "f11-admin-two-key-0123456789abcdef0123456789abcdef";
    let dir = tempfile::tempdir().unwrap();
    let engine = open_engine(dir.path());
    append_auth(&engine, "admin-one", "admin", ADMIN_ONE);
    append_auth(&engine, "admin-two", "admin", ADMIN_TWO);
    append_records(&engine, "f11_revoke", 100);
    let (db_port, ui_port) = launch_server(engine.clone(), dir.path(), "auth_key").await;

    let (status, session) = login(ui_port, ADMIN_ONE).await;
    assert_eq!(status, 200);
    let session = session.expect("admin session");

    let gate = ScanGate::new("f11_revoke");
    gate.install();
    let _hook = HookGuard::new();
    reset_server_blocking_probe();

    let query_task = tokio::spawn(async move {
        let mut client = native_connect(db_port, "auth_key", Some(ADMIN_TWO)).await;
        client.query("from(\"f11_revoke\") | count()").await
    });
    assert!(
        wait_until(Duration::from_secs(3), || gate.started() == 1).await,
        "expensive query never entered the scan hook"
    );
    assert_eq!(server_blocking_probe().0, 1);
    reset_server_cancel_probe();

    let revoke_body = serde_json::json!({ "key_id": "admin-two" }).to_string();
    let headers = vec![
        ("cookie".to_string(), format!("liven_session={session}")),
        ("content-type".to_string(), "application/json".to_string()),
    ];
    let (status, _, body) = send_http(
        ui_port,
        "POST",
        "/api/system/auth/keys/revoke",
        &headers,
        Some(&revoke_body),
    )
    .await
    .unwrap();
    assert_eq!(status, 200, "revoke failed: {body}");
    assert!(
        wait_until(Duration::from_secs(3), || server_cancel_probe() >= 1).await,
        "revoked connection was not cancelled"
    );
    // The cancelled query's blocking closure still owns its permit while paused.
    assert_eq!(server_blocking_probe().0, 1);

    gate.release();
    let _ = query_task.await;
    assert!(wait_until(Duration::from_secs(3), || server_blocking_probe().0 == 0).await);

    let revoked = LivenClient::connect_with_auth_mode(
        &format!("127.0.0.1:{db_port}?auth_key={ADMIN_TWO}"),
        "bench",
        "auth_key",
    )
    .await;
    assert!(revoked.is_err(), "revoked key must not authenticate");
    let still_valid = LivenClient::connect_with_auth_mode(
        &format!("127.0.0.1:{db_port}?auth_key={ADMIN_ONE}"),
        "bench",
        "auth_key",
    )
    .await;
    assert!(
        still_valid.is_ok(),
        "unaffected admin key must still authenticate"
    );
}

#[tokio::test]
async fn blocking_task_panic_propagates_error_and_releases_permit() {
    let _serial = serial().await;
    let dir = tempfile::tempdir().unwrap();
    let engine = open_engine(dir.path());
    append_records(&engine, "f11_panic", 5);
    let (_db_port, ui_port) = launch_server(engine.clone(), dir.path(), "none").await;
    reset_server_blocking_probe();

    set_scan_test_hook(|stream| {
        if stream == "f11_panic" {
            panic!("injected scan panic");
        }
    });
    let _hook = HookGuard::new();
    let body = serde_json::json!({ "query": "from(\"f11_panic\") | count()" }).to_string();
    let (status, _, _) = send_http(
        ui_port,
        "POST",
        "/api/query",
        &[("content-type".to_string(), "application/json".to_string())],
        Some(&body),
    )
    .await
    .unwrap();
    assert_eq!(status, 500, "blocking panic must not look successful");
    assert!(wait_until(Duration::from_secs(2), || server_blocking_probe().0 == 0).await);

    drop(_hook);
    let (status, _, _) = send_http(ui_port, "GET", "/api/health?type=live", &[], None)
        .await
        .unwrap();
    assert_eq!(status, 200);
    let (status, _, body) = send_http(
        ui_port,
        "POST",
        "/api/query",
        &[("content-type".to_string(), "application/json".to_string())],
        Some(&body),
    )
    .await
    .unwrap();
    assert_eq!(status, 200, "query after panic failed: {body}");
}

#[tokio::test]
async fn subscription_cleanup_works_while_expensive_query_is_blocked() {
    let _serial = serial().await;
    let dir = tempfile::tempdir().unwrap();
    let engine = open_engine(dir.path());
    append_records(&engine, "f11_slow", 50);
    let (_db_port, _ui_port) = launch_server(engine.clone(), dir.path(), "none").await;
    let baseline = engine.broadcast_subscriber_count();

    let listener = native_connect(_db_port, "none", None).await;
    let listener = listener.listen("f11_sub").await.unwrap();
    assert!(
        wait_until(Duration::from_secs(2), || {
            engine.broadcast_subscriber_count() == baseline + 1
        })
        .await,
        "tail subscription was not registered"
    );

    let gate = ScanGate::new("f11_slow");
    gate.install();
    let _hook = HookGuard::new();
    let body = serde_json::json!({ "query": "from(\"f11_slow\") | count()" }).to_string();
    let query_task = tokio::spawn(async move {
        send_http(
            _ui_port,
            "POST",
            "/api/query",
            &[("content-type".to_string(), "application/json".to_string())],
            Some(&body),
        )
        .await
    });
    assert!(wait_until(Duration::from_secs(3), || gate.started() == 1).await);

    drop(listener);
    assert!(
        wait_until(Duration::from_secs(2), || {
            engine.broadcast_subscriber_count() == baseline
        })
        .await,
        "subscription cleanup was blocked by the expensive query"
    );

    gate.release();
    let (status, _, _) = query_task.await.unwrap().unwrap();
    assert_eq!(status, 200);
}

#[tokio::test]
async fn concurrent_reads_writes_and_cancelled_queries_keep_index_consistent() {
    let _serial = serial().await;
    let dir = tempfile::tempdir().unwrap();
    let engine = open_engine(dir.path());
    append_records(&engine, "f11_rw", 100);
    let (db_port, ui_port) = launch_server(engine.clone(), dir.path(), "none").await;

    let mut writers = Vec::new();
    for worker in 0..4 {
        let body = serde_json::Value::Array(
            (0..20)
                .map(|j| {
                    let n = worker * 20 + j;
                    serde_json::json!({
                        "stream": "f11_rw_writes",
                        "key": format!("w{n}"),
                        "value": { "n": n }
                    })
                })
                .collect(),
        )
        .to_string();
        writers.push(tokio::spawn(async move {
            send_http(
                ui_port,
                "POST",
                "/api/ingest",
                &[("content-type".to_string(), "application/json".to_string())],
                Some(&body),
            )
            .await
        }));
    }
    let mut readers = Vec::new();
    for _ in 0..2 {
        readers.push(tokio::spawn(async move {
            let mut client = native_connect(db_port, "none", None).await;
            let mut ok = 0usize;
            for _ in 0..20 {
                let records = client.query("from(\"f11_rw\") | count()").await?;
                if records.len() == 1 {
                    ok += 1;
                }
            }
            Ok::<_, std::io::Error>(ok)
        }));
    }
    for writer in writers {
        let (status, _, body) = writer.await.unwrap().unwrap();
        assert_eq!(status, 200, "write failed: {body}");
    }
    for reader in readers {
        assert_eq!(reader.await.unwrap().unwrap(), 20);
    }
    let mut all = native_connect(db_port, "none", None).await;
    let records = all
        .query("from(\"f11_rw_writes\") | count()")
        .await
        .unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].value, DataValue::UInt(80));
    let stored = engine.list_keys("f11_rw_writes").len();
    assert_eq!(stored, 80);
}

#[tokio::test]
async fn runtime_shutdown_with_outstanding_blocking_work_completes() {
    let _serial = serial().await;
    let dir = tempfile::tempdir().unwrap();
    let engine = open_engine(dir.path());
    append_records(&engine, "f11_shutdown", 200);
    let db_port = free_port();
    let ui_port = loop {
        let p = free_port();
        if p != db_port {
            break p;
        }
    };
    let config = config_for(dir.path(), db_port, ui_port, "none");

    let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server_engine = engine.clone();
    let server_thread = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let server = rt.handle().spawn(async move {
            let _ = run_server(server_engine, config, true).await;
        });
        rt.block_on(async move {
            let _ = shutdown_rx.await;
        });
        server.abort();
        drop(rt);
        let _ = done_tx.send(());
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", ui_port)).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let gate = ScanGate::new("f11_shutdown");
    gate.install();
    let _hook = HookGuard::new();
    reset_server_blocking_probe();
    reset_server_cancel_probe();
    let mut ws = ws_connect(ui_port, None).await;
    ws_send_text(
        &mut ws,
        r#"{"type":"query","query":"from(\"f11_shutdown\").listen()"}"#,
    )
    .await;
    assert!(wait_until(Duration::from_secs(3), || gate.started() == 1).await);
    drop(ws);
    assert!(wait_until(Duration::from_secs(3), || server_cancel_probe() >= 1).await);
    assert_eq!(server_blocking_probe().0, 1);

    let _ = shutdown_tx.send(());
    gate.release();
    let done = tokio::task::spawn_blocking(move || done_rx.recv_timeout(Duration::from_secs(3)))
        .await
        .unwrap();
    assert!(
        done.is_ok(),
        "runtime shutdown hung with outstanding blocking work"
    );
    server_thread.join().unwrap();
    assert!(wait_until(Duration::from_secs(2), || server_blocking_probe().0 == 0).await);
}

#[tokio::test]
async fn websocket_historical_replay_panic_returns_error_and_creates_no_subscription() {
    let _serial = serial().await;
    let dir = tempfile::tempdir().unwrap();
    let engine = open_engine(dir.path());
    append_records(&engine, "f11_ws_panic", 20);
    let (_db_port, ui_port) = launch_server(engine.clone(), dir.path(), "none").await;
    let baseline = engine.broadcast_subscriber_count();
    reset_server_blocking_probe();

    set_scan_test_hook(|stream| {
        if stream == "f11_ws_panic" {
            panic!("injected replay panic");
        }
    });
    let _hook = HookGuard::new();

    let mut ws = ws_connect(ui_port, None).await;
    ws_send_text(
        &mut ws,
        r#"{"type":"query","query":"from(\"f11_ws_panic\").listen()"}"#,
    )
    .await;
    let text = ws_read_until(
        &mut ws,
        "Historical replay task failed",
        Duration::from_secs(3),
    )
    .await;
    assert!(
        text.contains("internal_error"),
        "unexpected ws error: {text}"
    );
    assert_eq!(
        engine.broadcast_subscriber_count(),
        baseline,
        "failed replay must not open a live subscription"
    );
    assert!(wait_until(Duration::from_secs(2), || server_blocking_probe().0 == 0).await);
}

#[tokio::test]
async fn native_listen_replays_history_and_reports_replay_panic() {
    let _serial = serial().await;
    let dir = tempfile::tempdir().unwrap();
    let engine = open_engine(dir.path());
    append_records(&engine, "f11_native_listen", 5);
    let (db_port, _ui_port) = launch_server(engine.clone(), dir.path(), "none").await;
    let baseline = engine.broadcast_subscriber_count();

    let query = liven::query::Pipeline::from("f11_native_listen").build_listen();
    let client = native_connect(db_port, "none", None).await;
    let mut stream = client.subscribe(&query).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        for _ in 0..5 {
            stream
                .next()
                .await
                .unwrap()
                .expect("native listen replay should return historical records");
        }
    })
    .await
    .unwrap();
    drop(stream);
    assert!(
        wait_until(Duration::from_secs(2), || {
            engine.broadcast_subscriber_count() == baseline
        })
        .await,
        "native listen subscription leaked after disconnect"
    );

    reset_server_blocking_probe();
    set_scan_test_hook(|stream| {
        if stream == "f11_native_listen" {
            panic!("injected native replay panic");
        }
    });
    let _hook = HookGuard::new();
    let client = native_connect(db_port, "none", None).await;
    let mut stream = client.subscribe(&query).await.unwrap();
    let err = tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .expect("native listen panic must produce an error response")
        .expect("expected terminal error before EOF")
        .expect_err("panic must not look like a successful replay");
    assert!(stream.next().await.is_none());
    assert!(
        err.to_string().contains("Historical replay task failed"),
        "unexpected error: {err}"
    );
    assert_eq!(engine.broadcast_subscriber_count(), baseline);
    assert!(wait_until(Duration::from_secs(2), || server_blocking_probe().0 == 0).await);
}

#[tokio::test]
async fn cursor_pagination_enforces_scan_limit_across_transports() {
    let _serial = serial().await;
    let dir = tempfile::tempdir().unwrap();
    let mut engine = StorageOptions::new(dir.path())
        .max_index_ram_bytes(64 * 1024 * 1024)
        .snapshot_interval_secs(0)
        .open()
        .unwrap();
    engine.set_max_scan_results(3);
    let engine = Arc::new(engine);
    append_records(&engine, "paged", 10);
    append_records(&engine, "small", 2);
    let (db_port, ui_port) = launch_server(engine.clone(), dir.path(), "none").await;

    let oversized = r#"from("paged") | page(cursor(""), 10)"#;
    let embedded = execute_query(&engine, &parse_query(oversized).unwrap()).unwrap_err();
    assert!(
        embedded
            .to_string()
            .contains("Scan result limit reached (3 records)"),
        "{embedded}"
    );

    let mut native = native_connect(db_port, "none", None).await;
    let native_err = native.page_cursor("paged", "", 10).await.unwrap_err();
    assert!(
        native_err.to_string().contains("Scan result limit reached"),
        "{native_err}"
    );
    let bounded = native.page_cursor("paged", "", 2).await.unwrap();
    assert_eq!(
        bounded
            .iter()
            .map(|r| r.key.to_string())
            .collect::<Vec<_>>(),
        vec!["k0", "k1"]
    );

    let rest_headers = [("content-type".to_string(), "application/json".to_string())];
    let rest_body = serde_json::json!({"query": oversized}).to_string();
    let (status, _, body) = send_http(
        ui_port,
        "POST",
        "/api/query",
        &rest_headers,
        Some(&rest_body),
    )
    .await
    .unwrap();
    assert_eq!(status, 400);
    assert!(
        body.contains("Scan result limit reached (3 records)"),
        "{body}"
    );
    let rest_body =
        serde_json::json!({"query": r#"from("paged") | page(cursor(""), 2)"#}).to_string();
    let (status, _, body) = send_http(
        ui_port,
        "POST",
        "/api/query",
        &rest_headers,
        Some(&rest_body),
    )
    .await
    .unwrap();
    assert_eq!(status, 200, "{body}");
    let rows: Vec<serde_json::Value> = serde_json::from_str(&body).unwrap();
    assert_eq!(rows.len(), 2);

    let mut ws = ws_connect(ui_port, None).await;
    ws_send_text(
        &mut ws,
        r#"{"type":"query","query":"from(\"paged\") | page(cursor(\"k0\"), 10)"}"#,
    )
    .await;
    let ws_error = ws_read_until(&mut ws, "error", Duration::from_secs(2)).await;
    assert!(
        ws_error.contains("not supported") && ws_error.contains("page_cursor"),
        "{ws_error}"
    );
    ws_send_text(
        &mut ws,
        r#"{"type":"query","query":"from(\"small\") | page(cursor(\"\"), 2)"}"#,
    )
    .await;
    let ws_page = ws_read_until(&mut ws, "error", Duration::from_secs(2)).await;
    assert!(
        ws_page.contains("not supported") && ws_page.contains("page_cursor"),
        "{ws_page}"
    );
}
