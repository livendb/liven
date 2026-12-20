#![cfg(feature = "server")]
//! Health check: flusher aliveness and commit-queue progress, under load and
//! when the flusher is stalled or stopped.

use liven::config::{AppConfig, LimitsConfig, SecurityConfig, ServerConfig, StorageConfig};
use liven::server::run_server;
use liven::storage::StorageEngine;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

static ENV_LOCK: Mutex<()> = Mutex::new(());

struct EnvGuard {
    key: &'static str,
}

impl EnvGuard {
    fn set(key: &'static str, value: &str) -> Self {
        // SAFETY: tests in this binary are serialized by ENV_LOCK.
        unsafe {
            std::env::set_var(key, value);
        }
        Self { key }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        // SAFETY: tests in this binary are serialized by ENV_LOCK.
        unsafe {
            std::env::remove_var(self.key);
        }
    }
}

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn config_for(dir: &std::path::Path, db_port: u16, ui_port: u16) -> AppConfig {
    AppConfig {
        version: env!("CARGO_PKG_VERSION").to_string(),
        server: ServerConfig {
            environment: "development".to_string(),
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
            mode: "none".to_string(),
            auth_key: None,
            master_key: None,
            encryption: Default::default(),
            ztna: None,
        },
        retention: Default::default(),
        integrity: Default::default(),
        backup: Default::default(),
    }
}

async fn start_server(engine: Arc<StorageEngine>, dir: &std::path::Path) -> u16 {
    let db_port = free_port();
    let ui_port = loop {
        let p = free_port();
        if p != db_port {
            break p;
        }
    };
    let config = config_for(dir, db_port, ui_port);
    let engine_clone = engine.clone();
    tokio::spawn(async move {
        let _ = run_server(engine_clone, config, true).await;
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", ui_port)).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    ui_port
}

async fn get_health(ui_port: u16) -> (u16, String) {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{ui_port}"))
        .await
        .unwrap();
    let req = format!(
        "GET /api/health HTTP/1.1\r\nHost: 127.0.0.1:{ui_port}\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    let resp = String::from_utf8(response).unwrap();
    let (head, body) = resp.split_once("\r\n\r\n").unwrap_or((&resp, ""));
    let status: u16 = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    (status, body.to_string())
}

#[tokio::test]
async fn health_stays_healthy_under_sustained_concurrent_writes() {
    let _serial = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), 1024 * 1024).unwrap());
    let ui_port = start_server(engine.clone(), dir.path()).await;

    let stop = Arc::new(AtomicBool::new(false));
    let mut writers = Vec::new();
    for writer in 0..8usize {
        let engine = engine.clone();
        let stop = stop.clone();
        writers.push(std::thread::spawn(move || {
            let mut i = 0usize;
            while !stop.load(Ordering::Relaxed) {
                engine
                    .append(
                        "load",
                        &format!("w{writer}-{i}"),
                        liven::types::DataValue::Int(i as i64),
                        false,
                    )
                    .expect("append");
                i += 1;
                if i >= 400 {
                    break;
                }
            }
        }));
    }

    let mut checked = 0;
    while checked < 20 {
        let (status, body) = get_health(ui_port).await;
        assert_eq!(
            status, 200,
            "health must stay ready during concurrent writes: {body}"
        );
        checked += 1;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    stop.store(true, Ordering::Relaxed);
    for handle in writers {
        handle.join().unwrap();
    }
    let (status, body) = get_health(ui_port).await;
    assert_eq!(status, 200, "health after writes: {body}");
}

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn health_reports_unhealthy_when_flusher_is_stalled() {
    let _serial = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), 1024 * 1024).unwrap());
    let ui_port = start_server(engine.clone(), dir.path()).await;

    let _stall = EnvGuard::set("LIVEN_TEST_FLUSH_STALL_MS", "6500");
    let write_engine = engine.clone();
    let write = std::thread::spawn(move || {
        let _ = write_engine.append("stall", "k", liven::types::DataValue::Int(1), false);
    });
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Before the timeout the queue has pending work but is still making progress.
    let (status, body) = get_health(ui_port).await;
    assert_eq!(status, 200, "health too early: {body}");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    let mut unhealthy = None;
    while tokio::time::Instant::now() < deadline {
        let (status, body) = get_health(ui_port).await;
        if status == 503 {
            unhealthy = Some(body);
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let body = unhealthy.expect("stalled flusher must make health unhealthy");
    assert!(
        body.contains("commit queue has not made progress"),
        "unexpected health body: {body}"
    );

    write.join().unwrap();
}

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn health_reports_unhealthy_when_flusher_is_stopped() {
    let _serial = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), 1024 * 1024).unwrap());
    let ui_port = start_server(engine.clone(), dir.path()).await;

    let _fail_sync = EnvGuard::set("LIVEN_TEST_FAIL_SYNC", "1");
    let result = engine.append("stop", "k", liven::types::DataValue::Int(1), false);
    assert!(result.is_err(), "injected sync failure must fail the write");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let mut unhealthy = None;
    while tokio::time::Instant::now() < deadline {
        if !engine.is_flusher_alive() {
            let (status, body) = get_health(ui_port).await;
            if status == 503 {
                unhealthy = Some(body);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let body = unhealthy.expect("stopped flusher must make health unhealthy");
    assert!(
        body.contains("flusher thread is not running"),
        "unexpected health body: {body}"
    );
}
