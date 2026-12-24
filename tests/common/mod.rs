#![cfg(feature = "server")]

use liven::config::{AppConfig, LimitsConfig, SecurityConfig, ServerConfig, StorageConfig};
use liven::server::run_server;
use liven::storage::StorageEngine;
use std::sync::Arc;
use std::time::Duration;

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
    listener.local_addr().expect("local addr").port()
}

pub async fn start_test_server() -> (String, tempfile::TempDir, Arc<StorageEngine>) {
    let dir = tempfile::Builder::new()
        .prefix("liven_client_test_")
        .tempdir()
        .expect("tempdir");
    let db_port = free_port();
    let webui_port = free_port();
    let config = AppConfig {
        version: "test".to_string(),
        server: ServerConfig {
            environment: "test".to_string(),
            host: "127.0.0.1".to_string(),
            db_port,
            webui_port,
            max_connections: 10_000,
            broadcast_capacity: 4096,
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
    let engine =
        Arc::new(StorageEngine::new(&config.storage.data_directory, 1024 * 1024).expect("engine"));
    let config_clone = config.clone();
    let engine_clone = engine.clone();
    tokio::spawn(async move {
        let _ = run_server(engine_clone, config_clone, false).await;
    });

    let addr = format!("127.0.0.1:{db_port}");
    for _ in 0..200 {
        if tokio::net::TcpStream::connect(&addr).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    (addr, dir, engine)
}
