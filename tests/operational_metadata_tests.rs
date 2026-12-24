#![cfg(feature = "server")]
//! AUD-04: operational metadata exposure. Public health/config stay usable for
//! probes and client connectivity, while administrative metadata (bind host,
//! health diagnostics and detailed `status()` fields) requires an admin.

use liven::client::LivenClient;
use liven::config::{AppConfig, AuthKeyConfig};
use liven::executor::execute_query;
use liven::server::{AuthKeyRecord, run_server};
use liven::storage::StorageEngine;
use liven::types::{DataValue, Query};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const ADMIN_KEY: &str = "operational-metadata-test-admin-key-0123456789abcdef";
const READ_KEY: &str = "operational-metadata-test-read-key-fedcba9876543210";

const PUBLIC_STATUS_FIELDS: &[&str] = &[
    "active_connections",
    "sequence_id",
    "last_sequence",
    "writes",
    "reads",
    "live_keys",
    "total_streams",
    "ram_usage_bytes",
    "disk_bytes",
    "segment_count",
];

const ADMIN_STATUS_FIELDS: &[&str] = &[
    "max_connections",
    "broadcast_capacity",
    "broadcast_subscribers",
    "index_ram_bytes",
    "index_ram_limit_bytes",
    "index_high_water_bytes",
    "index_high_water_reached",
    "sync_mode",
    "flusher_alive",
    "integrity_scrub",
    "integrity_status",
    "integrity_head_seq",
    "compaction_due",
    "compaction_in_progress",
    "compaction_threshold_segments",
    "compaction_threshold_bytes",
    "active_segment_id",
    "flush_entries",
    "flush_batches",
    "flush_fsyncs",
];

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
    listener.local_addr().expect("local addr").port()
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

async fn send_http(
    port: u16,
    method: &str,
    path: &str,
    headers: Vec<(String, String)>,
    body: Option<&str>,
) -> (u16, Vec<(String, String)>, String) {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .expect("connect dashboard");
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
    if let Some(b) = body {
        req.push_str(b);
    }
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
    let mut parsed = Vec::new();
    for line in head.lines().skip(1) {
        if let Some((k, v)) = line.split_once(':') {
            parsed.push((k.trim().to_ascii_lowercase(), v.trim().to_string()));
        }
    }
    (status, parsed, body.to_string())
}

async fn login(ui_port: u16, raw_key: &str) -> String {
    let body = serde_json::json!({ "token": raw_key }).to_string();
    let (status, headers, _) = send_http(
        ui_port,
        "POST",
        "/api/system/auth/login",
        vec![("content-type".to_string(), "application/json".to_string())],
        Some(&body),
    )
    .await;
    assert_eq!(status, 200, "login failed");
    headers
        .into_iter()
        .find_map(|(k, v)| {
            if k == "set-cookie" {
                v.strip_prefix("liven_session=")
                    .and_then(|s| s.split(';').next())
                    .map(str::to_string)
            } else {
                None
            }
        })
        .expect("session cookie")
}

async fn get_config(ui_port: u16, session: Option<&str>) -> serde_json::Value {
    let headers = session
        .map(|s| vec![("cookie".to_string(), format!("liven_session={s}"))])
        .unwrap_or_default();
    let (status, _, body) = send_http(ui_port, "GET", "/api/system/config", headers, None).await;
    assert_eq!(status, 200, "config failed: {body}");
    serde_json::from_str(&body).expect("config JSON")
}

async fn rest_status(ui_port: u16, session: &str) -> serde_json::Value {
    let body = serde_json::json!({ "query": "status()" }).to_string();
    let (status, _, body) = send_http(
        ui_port,
        "POST",
        "/api/query",
        vec![
            ("cookie".to_string(), format!("liven_session={session}")),
            ("content-type".to_string(), "application/json".to_string()),
        ],
        Some(&body),
    )
    .await;
    assert_eq!(status, 200, "status query failed: {body}");
    let records: serde_json::Value = serde_json::from_str(&body).expect("records JSON");
    let value = &records[0]["value"];
    let json_str = value
        .get("String")
        .and_then(|v| v.as_str())
        .or_else(|| value.as_str())
        .expect("status string value");
    serde_json::from_str(json_str).expect("status metrics JSON")
}

async fn native_status(db_port: u16, raw_key: &str) -> serde_json::Value {
    let addr = format!("127.0.0.1:{db_port}?auth_key={raw_key}");
    let mut client = LivenClient::connect_with_auth_mode(&addr, "metadata-test", "auth_key")
        .await
        .expect("native connect");
    let records = client.query("status()").await.expect("native status");
    let DataValue::String(json) = &records[0].value else {
        panic!("unexpected status value: {:?}", records[0].value);
    };
    serde_json::from_str(json).expect("native status metrics JSON")
}

fn assert_restricted(metrics: &serde_json::Value) {
    let object = metrics.as_object().expect("metrics object");
    assert_eq!(object.len(), PUBLIC_STATUS_FIELDS.len(), "{metrics}");
    for field in PUBLIC_STATUS_FIELDS {
        assert!(
            object.contains_key(*field),
            "missing public field {field}: {metrics}"
        );
    }
    for field in ADMIN_STATUS_FIELDS {
        assert!(
            !object.contains_key(*field),
            "leaked admin field {field}: {metrics}"
        );
    }
}

fn assert_full(metrics: &serde_json::Value) {
    for field in PUBLIC_STATUS_FIELDS.iter().chain(ADMIN_STATUS_FIELDS) {
        assert!(
            metrics.get(*field).is_some(),
            "missing field {field}: {metrics}"
        );
    }
}

async fn start_server() -> (u16, u16, tempfile::TempDir, Arc<StorageEngine>) {
    let dir = tempfile::Builder::new()
        .prefix("liven_operational_metadata_")
        .tempdir()
        .expect("tempdir");
    let db_port = free_port();
    let webui_port = loop {
        let p = free_port();
        if p != db_port {
            break p;
        }
    };
    let mut config = AppConfig::from_embedded(&dir.path().to_string_lossy(), 10, 10, 10, 10, 4096);
    config.server.environment = "test".to_string();
    config.server.host = "127.0.0.1".to_string();
    config.server.db_port = db_port;
    config.server.webui_port = webui_port;
    config.server.allow_insecure_webui = false;
    config.server.allow_insecure_transport = false;
    config.security.mode = "auth_key".to_string();
    config.security.auth_key = Some(AuthKeyConfig {
        system_stream: "auth_keys".to_string(),
        allow_local_auto_generation: false,
    });
    config.security.master_key = Some("test-master-key".to_string());
    config.security.encryption.mode = "off".to_string();

    let engine = Arc::new(StorageEngine::new(&config.storage.data_directory, 1024 * 1024).unwrap());
    for record in [
        key_record("admin", "admin", ADMIN_KEY),
        key_record("reader", "read-only", READ_KEY),
    ] {
        engine
            .append(
                "auth_keys",
                &record.key_id,
                DataValue::String(serde_json::to_string(&record).unwrap()),
                false,
            )
            .unwrap();
    }

    let engine_for_server = engine.clone();
    let config_for_server = config.clone();
    tokio::spawn(async move {
        let _ = run_server(engine_for_server, config_for_server, true).await;
    });
    for _ in 0..200 {
        if TcpStream::connect(("127.0.0.1", webui_port)).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    (db_port, webui_port, dir, engine)
}

#[tokio::test]
async fn operational_metadata_is_limited_to_administrators() {
    let (db_port, ui_port, _dir, engine) = start_server().await;

    // Public config: connectivity info and the pre-login security mode only.
    let public_config = get_config(ui_port, None).await;
    assert!(public_config.get("host").is_none(), "{public_config}");
    assert!(public_config["version"].is_string(), "{public_config}");
    assert_eq!(public_config["webui_port"], ui_port, "{public_config}");
    assert_eq!(public_config["db_port"], db_port, "{public_config}");
    assert_eq!(
        public_config["security"]["mode"], "auth_key",
        "{public_config}"
    );

    // Essential public health checks stay available.
    let (status, _, body) =
        send_http(ui_port, "GET", "/api/health?type=live", Vec::new(), None).await;
    assert_eq!(status, 200, "liveness failed: {body}");
    let live: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(live["status"], "healthy");
    assert!(live.get("recovery").is_none(), "{live}");
    let (status, _, body) = send_http(ui_port, "GET", "/api/health", Vec::new(), None).await;
    assert_eq!(status, 200, "readiness failed: {body}");
    let ready: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(ready["status"], "healthy");
    assert!(ready.get("recovery").is_none(), "{ready}");

    let admin_session = login(ui_port, ADMIN_KEY).await;
    let read_session = login(ui_port, READ_KEY).await;

    // Non-admin config stays without the internal bind host; admin sees it.
    let read_config = get_config(ui_port, Some(&read_session)).await;
    assert!(read_config.get("host").is_none(), "{read_config}");
    let admin_config = get_config(ui_port, Some(&admin_session)).await;
    assert_eq!(admin_config["host"], "127.0.0.1", "{admin_config}");

    // Detailed status() metadata is admin-only on REST and native transports.
    assert_restricted(&rest_status(ui_port, &read_session).await);
    assert_restricted(&native_status(db_port, READ_KEY).await);
    assert_full(&rest_status(ui_port, &admin_session).await);
    assert_full(&native_status(db_port, ADMIN_KEY).await);

    // Embedded execution intentionally keeps the full status payload.
    let embedded = execute_query(&engine, &Query::Status).expect("embedded status");
    let DataValue::String(json) = &embedded[0].value else {
        panic!("unexpected embedded status value");
    };
    let metrics: serde_json::Value = serde_json::from_str(json).unwrap();
    assert_full(&metrics);

    // Health failure diagnostics are admin-only in auth_key mode, while the
    // status code and health status remain available to public probes.
    let _fail_sync = FailSyncGuard::set();
    assert!(
        engine
            .append("fail-sync", "k", DataValue::Int(1), false)
            .is_err(),
        "injected sync failure must fail the write"
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let mut unauth_body = None;
    while tokio::time::Instant::now() < deadline {
        if !engine.is_flusher_alive() {
            let (status, _, body) =
                send_http(ui_port, "GET", "/api/health", Vec::new(), None).await;
            if status == 503 {
                unauth_body = Some(body);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let unauth_body = unauth_body.expect("stopped flusher must make health unhealthy");
    let unauth_json: serde_json::Value = serde_json::from_str(&unauth_body).unwrap();
    assert_eq!(unauth_json["status"], "unhealthy", "{unauth_json}");
    assert!(unauth_json.get("reason").is_none(), "{unauth_json}");

    let (status, _, body) = send_http(
        ui_port,
        "GET",
        "/api/health",
        vec![(
            "cookie".to_string(),
            format!("liven_session={read_session}"),
        )],
        None,
    )
    .await;
    assert_eq!(status, 503, "{body}");
    let read_json: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(read_json["status"], "unhealthy", "{read_json}");
    assert!(read_json.get("reason").is_none(), "{read_json}");

    let (status, _, body) = send_http(
        ui_port,
        "GET",
        "/api/health",
        vec![(
            "cookie".to_string(),
            format!("liven_session={admin_session}"),
        )],
        None,
    )
    .await;
    assert_eq!(status, 503, "{body}");
    let admin_json: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(admin_json["status"], "unhealthy", "{admin_json}");
    assert!(
        admin_json["reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("flusher thread is not running")),
        "{admin_json}"
    );
}

struct FailSyncGuard;

impl FailSyncGuard {
    fn set() -> Self {
        // SAFETY: this test binary contains only this test.
        unsafe {
            std::env::set_var("LIVEN_TEST_FAIL_SYNC", "1");
        }
        Self
    }
}

impl Drop for FailSyncGuard {
    fn drop(&mut self) {
        // SAFETY: this test binary contains only this test.
        unsafe {
            std::env::remove_var("LIVEN_TEST_FAIL_SYNC");
        }
    }
}
