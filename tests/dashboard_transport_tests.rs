#![cfg(all(feature = "server", feature = "tls"))]

use liven::config::{AppConfig, AuthKeyConfig, ServerConfig, ZtnaConfig};
use liven::server::{AuthKeyRecord, run_server};
use liven::storage::StorageEngine;
use liven::types::DataValue;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
    listener.local_addr().expect("local addr").port()
}

async fn send_http_request(
    port: u16,
    method: &str,
    path: &str,
    headers: Vec<(String, String)>,
    body: Option<&str>,
) -> (u16, Vec<(String, String)>, String) {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{}", port))
        .await
        .expect("connect dashboard");
    let content_len = body.map(|b| b.len()).unwrap_or(0);
    let mut req = format!(
        "{} {} HTTP/1.1\r\n\
         Host: 127.0.0.1:{}\r\n\
         Connection: close\r\n",
        method, path, port
    );
    for (k, v) in headers {
        req.push_str(&format!("{}: {}\r\n", k, v));
    }
    if body.is_some() {
        req.push_str(&format!("Content-Length: {}\r\n", content_len));
    }
    req.push_str("\r\n");
    if let Some(b) = body {
        req.push_str(b);
    }
    stream.write_all(req.as_bytes()).await.unwrap();

    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    let resp_str = String::from_utf8(response).unwrap();
    let parts: Vec<&str> = resp_str.split("\r\n\r\n").collect();
    let header_lines: Vec<&str> = parts[0].split("\r\n").collect();
    let status_code: u16 = header_lines[0].split_whitespace().collect::<Vec<&str>>()[1]
        .parse()
        .unwrap();
    let mut parsed_headers = Vec::new();
    for line in header_lines.iter().skip(1) {
        if let Some(idx) = line.find(':') {
            parsed_headers.push((
                line[..idx].trim().to_lowercase(),
                line[idx + 1..].trim().to_string(),
            ));
        }
    }
    (
        status_code,
        parsed_headers,
        parts.get(1).unwrap_or(&"").to_string(),
    )
}

fn cookie_header(headers: &[(String, String)]) -> String {
    headers
        .iter()
        .find(|(k, _)| k == "set-cookie")
        .map(|(_, v)| v.clone())
        .expect("Set-Cookie header")
}

fn session_id(headers: &[(String, String)]) -> String {
    cookie_header(headers)
        .split(';')
        .next()
        .unwrap_or("")
        .strip_prefix("liven_session=")
        .unwrap_or("")
        .to_string()
}

fn test_config(
    data_dir: &str,
    db_port: u16,
    webui_port: u16,
    allow_insecure_webui: bool,
) -> AppConfig {
    let mut config = AppConfig::from_embedded(data_dir, 10, 10, 10, 10, 4096);
    config.server.environment = "test".to_string();
    config.server.host = "127.0.0.1".to_string();
    config.server.db_port = db_port;
    config.server.webui_port = webui_port;
    config.server.allow_insecure_webui = allow_insecure_webui;
    config.security.mode = "auth_key".to_string();
    config.security.auth_key = Some(AuthKeyConfig {
        system_stream: "auth_keys".to_string(),
        allow_local_auto_generation: false,
    });
    config.security.master_key = Some("test-master-key".to_string());
    config.security.encryption.mode = "off".to_string();
    config
}

const RAW_ADMIN_KEY: &str = "dashboard-transport-test-admin-key";

async fn start_dashboard(
    allow_insecure_webui: bool,
    allow_insecure_transport: bool,
) -> (u16, tempfile::TempDir, Arc<StorageEngine>) {
    let dir = tempfile::Builder::new()
        .prefix("liven_dashboard_transport_")
        .tempdir()
        .expect("tempdir");
    let db_port = free_port();
    let webui_port = free_port();
    let mut config = test_config(
        &dir.path().to_string_lossy(),
        db_port,
        webui_port,
        allow_insecure_webui,
    );
    config.server.allow_insecure_transport = allow_insecure_transport;
    let engine = Arc::new(StorageEngine::new(&config.storage.data_directory, 1024 * 1024).unwrap());

    let hash = blake3::hash(RAW_ADMIN_KEY.as_bytes());
    let auth_rec = AuthKeyRecord {
        key_id: "default-admin".to_string(),
        role: "admin".to_string(),
        auth_key: liven::security::hex_encode(hash.as_bytes()),
        status: "active".to_string(),
        allowed_tags: Vec::new(),
        stream_rules: Vec::new(),
    };
    engine
        .append(
            "auth_keys",
            "default-admin",
            DataValue::String(serde_json::to_string(&auth_rec).unwrap()),
            false,
        )
        .unwrap();

    let engine_for_server = engine.clone();
    let config_for_server = config.clone();
    tokio::spawn(async move {
        let _ = run_server(engine_for_server, config_for_server, true).await;
    });

    let addr = format!("127.0.0.1:{}", webui_port);
    for _ in 0..200 {
        if TcpStream::connect(&addr).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    (webui_port, dir, engine)
}

#[test]
fn dashboard_transport_validation_requires_loopback_or_explicit_proxy() {
    let mut config = AppConfig::from_embedded("./data", 32, 16, 16, 64, 4096);
    config.security.encryption.mode = "off".to_string();

    for host in ["127.0.0.1", "localhost", "::1", "[::1]"] {
        config.server.host = host.to_string();
        config.server.allow_insecure_webui = false;
        assert!(
            config.validate_webui_transport().is_ok(),
            "loopback host {host:?} must allow local HTTP"
        );
    }

    for host in ["0.0.0.0", "192.168.1.20", "db.example.com"] {
        config.server.host = host.to_string();
        config.server.allow_insecure_webui = false;
        let err = config.validate_webui_transport().unwrap_err();
        assert!(
            err.contains("plain HTTP"),
            "unexpected error for {host:?}: {err}"
        );
        assert!(err.contains("allow_insecure_webui"), "{err}");

        // Native-port opt-in must not enable the dashboard.
        config.server.allow_insecure_transport = true;
        assert!(
            config.validate_webui_transport().is_err(),
            "native allow_insecure_transport must not allow a remote dashboard"
        );

        config.server.allow_insecure_webui = true;
        assert!(
            config.validate_webui_transport().is_ok(),
            "explicit reverse-proxy opt-in must be accepted for {host:?}"
        );
        config.server.allow_insecure_transport = false;
        config.server.allow_insecure_webui = false;
    }

    // Native mTLS does not make the separate dashboard listener HTTPS.
    config.server.host = "0.0.0.0".to_string();
    config.server.allow_insecure_webui = false;
    config.security.ztna = Some(ZtnaConfig {
        enabled: true,
        cert_path: None,
        key_path: None,
        client_ca_path: None,
    });
    assert!(
        config.validate_webui_transport().is_err(),
        "ZTNA native TLS must not permit a plain HTTP remote dashboard"
    );
}

fn parse_server_config(path: &str) -> ServerConfig {
    let contents = std::fs::read_to_string(path).expect("read config");
    config::Config::builder()
        .add_source(config::File::from_str(&contents, config::FileFormat::Toml))
        .build()
        .expect("build config")
        .get::<ServerConfig>("server")
        .expect("deserialize ServerConfig")
}

#[test]
fn shipped_default_and_docker_configs_do_not_enable_insecure_dashboard() {
    let default = parse_server_config(concat!(env!("CARGO_MANIFEST_DIR"), "/liven.toml"));
    assert_eq!(default.host, "127.0.0.1");
    assert!(!default.allow_insecure_transport);
    assert!(!default.allow_insecure_webui);

    let docker = parse_server_config(concat!(env!("CARGO_MANIFEST_DIR"), "/docker/liven.toml"));
    assert_eq!(docker.host, "0.0.0.0");
    assert!(
        docker.allow_insecure_transport,
        "Docker native port has no certificates and keeps its explicit opt-in"
    );
    assert!(
        !docker.allow_insecure_webui,
        "shipped Docker config must not expose the dashboard remotely over plain HTTP"
    );

    let mut app = AppConfig::from_embedded("./data", 32, 16, 16, 64, 4096);
    app.server = docker;
    assert!(app.validate_webui_transport().is_err());
}

#[tokio::test]
async fn native_insecure_opt_in_does_not_start_remote_dashboard() {
    let dir = tempfile::tempdir().unwrap();
    let db_port = free_port();
    let webui_port = free_port();
    let mut config = test_config(&dir.path().to_string_lossy(), db_port, webui_port, false);
    config.server.host = "0.0.0.0".to_string();
    config.server.allow_insecure_transport = true;
    let engine = Arc::new(StorageEngine::new(&config.storage.data_directory, 1024 * 1024).unwrap());
    let engine_for_server = engine.clone();
    let config_for_server = config.clone();
    let handle = tokio::spawn(async move {
        let _ = run_server(engine_for_server, config_for_server, true).await;
    });

    let native_addr = format!("127.0.0.1:{}", db_port);
    let mut native_up = false;
    for _ in 0..200 {
        if TcpStream::connect(&native_addr).await.is_ok() {
            native_up = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(native_up, "native TCP listener must still start");

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        TcpStream::connect(format!("127.0.0.1:{}", webui_port))
            .await
            .is_err(),
        "dashboard must be disabled when allow_insecure_webui is false"
    );
    handle.abort();
}

#[tokio::test]
async fn local_http_cookie_is_not_secure_and_forwarded_headers_are_not_trusted() {
    // Native-port opt-in does not affect local dashboard cookies.
    let (webui_port, _dir, _engine) = start_dashboard(false, true).await;
    let body = serde_json::json!({ "token": RAW_ADMIN_KEY }).to_string();

    let (code, headers, _) = send_http_request(
        webui_port,
        "POST",
        "/api/system/auth/login",
        vec![
            ("content-type".to_string(), "application/json".to_string()),
            ("x-forwarded-proto".to_string(), "https".to_string()),
        ],
        Some(&body),
    )
    .await;
    assert_eq!(code, 200);
    let login_cookie = cookie_header(&headers);
    assert!(login_cookie.contains("HttpOnly"), "{login_cookie}");
    assert!(login_cookie.contains("SameSite=Lax"), "{login_cookie}");
    assert!(login_cookie.contains("Max-Age=28800"), "{login_cookie}");
    assert!(login_cookie.contains("Path=/"), "{login_cookie}");
    assert!(
        !login_cookie.contains("Secure"),
        "client-supplied X-Forwarded-Proto must not mark the cookie Secure: {login_cookie}"
    );

    let session = session_id(&headers);
    let (code, headers, _) = send_http_request(
        webui_port,
        "GET",
        "/api/system/auth/status",
        vec![
            ("cookie".to_string(), format!("liven_session={session}")),
            ("x-forwarded-proto".to_string(), "https".to_string()),
        ],
        None,
    )
    .await;
    assert_eq!(code, 200);
    let renewed = cookie_header(&headers);
    assert!(!renewed.contains("Secure"), "{renewed}");

    let (code, headers, _) = send_http_request(
        webui_port,
        "POST",
        "/api/system/auth/logout",
        vec![("cookie".to_string(), format!("liven_session={session}"))],
        None,
    )
    .await;
    assert_eq!(code, 200);
    let cleared = cookie_header(&headers);
    assert!(cleared.contains("Max-Age=0"), "{cleared}");
    assert!(!cleared.contains("Secure"), "{cleared}");
}

#[tokio::test]
async fn trusted_proxy_mode_marks_login_renewal_and_logout_cookies_secure() {
    let (webui_port, _dir, _engine) = start_dashboard(true, false).await;
    let body = serde_json::json!({ "token": RAW_ADMIN_KEY }).to_string();

    let (code, headers, _) = send_http_request(
        webui_port,
        "POST",
        "/api/system/auth/login",
        vec![
            ("content-type".to_string(), "application/json".to_string()),
            ("x-forwarded-proto".to_string(), "https".to_string()),
        ],
        Some(&body),
    )
    .await;
    assert_eq!(code, 200);
    let login_cookie = cookie_header(&headers);
    assert!(login_cookie.contains("HttpOnly"), "{login_cookie}");
    assert!(login_cookie.contains("SameSite=Lax"), "{login_cookie}");
    assert!(login_cookie.contains("Max-Age=28800"), "{login_cookie}");
    assert!(login_cookie.contains("Secure"), "{login_cookie}");

    let session = session_id(&headers);
    let (code, headers, _) = send_http_request(
        webui_port,
        "GET",
        "/api/system/auth/status",
        vec![
            ("cookie".to_string(), format!("liven_session={session}")),
            ("x-forwarded-proto".to_string(), "https".to_string()),
        ],
        None,
    )
    .await;
    assert_eq!(code, 200);
    let renewed = cookie_header(&headers);
    assert!(renewed.contains("Secure"), "{renewed}");
    assert!(renewed.contains("Max-Age=28800"), "{renewed}");

    let (code, headers, _) = send_http_request(
        webui_port,
        "POST",
        "/api/system/auth/logout",
        vec![("cookie".to_string(), format!("liven_session={session}"))],
        None,
    )
    .await;
    assert_eq!(code, 200);
    let cleared = cookie_header(&headers);
    assert!(cleared.contains("Secure"), "{cleared}");
    assert!(cleared.contains("Max-Age=0"), "{cleared}");

    let (code, _, body) = send_http_request(
        webui_port,
        "GET",
        "/api/system/auth/status",
        vec![("cookie".to_string(), format!("liven_session={session}"))],
        None,
    )
    .await;
    assert_eq!(code, 200);
    let status: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(!status["authenticated"].as_bool().unwrap());
}

#[tokio::test]
async fn login_rate_limit_blocks_repeated_failures_and_ignores_forwarded_headers() {
    let (webui_port, _dir, _engine) = start_dashboard(false, false).await;
    let bad = serde_json::json!({ "token": "wrong-key" }).to_string();

    for i in 0..5 {
        let (code, _, body) = send_http_request(
            webui_port,
            "POST",
            "/api/system/auth/login",
            vec![
                ("content-type".to_string(), "application/json".to_string()),
                ("x-forwarded-for".to_string(), format!("203.0.113.{i}")),
                ("x-real-ip".to_string(), format!("198.51.100.{i}")),
            ],
            Some(&bad),
        )
        .await;
        assert_eq!(code, 401, "attempt {i}: {body}");
    }

    let (code, headers, body) = send_http_request(
        webui_port,
        "POST",
        "/api/system/auth/login",
        vec![
            ("content-type".to_string(), "application/json".to_string()),
            ("x-forwarded-for".to_string(), "192.0.2.99".to_string()),
        ],
        Some(&bad),
    )
    .await;
    assert_eq!(code, 429, "{body}");
    assert!(body.contains("Too many authentication attempts"), "{body}");
    assert!(
        headers
            .iter()
            .any(|(k, v)| k == "retry-after" && v.parse::<u64>().is_ok_and(|n| n >= 1)),
        "missing Retry-After header: {headers:?}"
    );

    // A valid key cannot bypass the active rate limit from the same peer.
    let good = serde_json::json!({ "token": RAW_ADMIN_KEY }).to_string();
    let (code, _, _) = send_http_request(
        webui_port,
        "POST",
        "/api/system/auth/login",
        vec![
            ("content-type".to_string(), "application/json".to_string()),
            ("x-forwarded-for".to_string(), "192.0.2.99".to_string()),
        ],
        Some(&good),
    )
    .await;
    assert_eq!(code, 429);
}

#[tokio::test]
async fn successful_login_clears_failed_attempt_state() {
    let (webui_port, _dir, _engine) = start_dashboard(false, false).await;
    let bad = serde_json::json!({ "token": "wrong-key" }).to_string();
    let good = serde_json::json!({ "token": RAW_ADMIN_KEY }).to_string();

    for _ in 0..2 {
        let (code, _, _) = send_http_request(
            webui_port,
            "POST",
            "/api/system/auth/login",
            vec![("content-type".to_string(), "application/json".to_string())],
            Some(&bad),
        )
        .await;
        assert_eq!(code, 401);
    }

    let (code, headers, _) = send_http_request(
        webui_port,
        "POST",
        "/api/system/auth/login",
        vec![("content-type".to_string(), "application/json".to_string())],
        Some(&good),
    )
    .await;
    assert_eq!(code, 200);
    assert!(cookie_header(&headers).contains("liven_session="));

    // Four more failures are allowed after the success cleared the counter;
    // without the clear, the total would exceed the limit.
    for _ in 0..4 {
        let (code, _, _) = send_http_request(
            webui_port,
            "POST",
            "/api/system/auth/login",
            vec![("content-type".to_string(), "application/json".to_string())],
            Some(&bad),
        )
        .await;
        assert_eq!(code, 401);
    }

    let (code, _, _) = send_http_request(
        webui_port,
        "POST",
        "/api/system/auth/login",
        vec![("content-type".to_string(), "application/json".to_string())],
        Some(&good),
    )
    .await;
    assert_eq!(code, 200);
}
