//! Native-protocol limits: frame size cap, version detection, authentication
//! timeout and the pending-connection cap.

use bytes::BytesMut;
use liven::codec::{LivenCodec, LivenFrame};
use tokio_util::codec::{Decoder, Encoder};

#[test]
fn oversized_frame_is_rejected_before_buffering() {
    let mut codec = LivenCodec::default().with_max_frame_len(1024);
    // v1 header declaring a 1 GiB payload, with no payload bytes yet.
    let mut buf = BytesMut::new();
    buf.extend_from_slice(&[0x01]);
    buf.extend_from_slice(&(1u32 << 30).to_be_bytes());
    let err = codec.decode(&mut buf).unwrap_err();
    assert!(err.to_string().contains("exceeds"), "{err}");
    // Nothing was reserved for the declared length.
    assert!(buf.capacity() < 1 << 20);
}

#[test]
fn frames_within_the_cap_decode() {
    let mut codec = LivenCodec::default().with_max_frame_len(1024);
    let mut buf = BytesMut::new();
    codec
        .encode(LivenFrame::Query("status()".into()), &mut buf)
        .unwrap();
    match codec.decode(&mut buf).unwrap() {
        Some(LivenFrame::Query(q)) => assert_eq!(q, "status()"),
        other => panic!("unexpected {other:?}"),
    }
}

/// A legacy v0 frame (`[len u32][0x02][msgpack]`) starts with 0x00 and used to
/// be misread as v1.
#[test]
fn legacy_v0_frames_decode() {
    let payload = rmp_serde::to_vec(&LivenFrame::Query("status()".into())).unwrap();
    let mut buf = BytesMut::new();
    buf.extend_from_slice(&((payload.len() + 1) as u32).to_be_bytes());
    buf.extend_from_slice(&[0x02]);
    buf.extend_from_slice(&payload);
    let mut codec = LivenCodec::default();
    match codec.decode(&mut buf).unwrap() {
        Some(LivenFrame::Query(q)) => assert_eq!(q, "status()"),
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn unknown_version_byte_is_an_error() {
    let mut buf = BytesMut::from(&[0x7fu8, 0, 0, 0, 1, 2][..]);
    assert!(LivenCodec::default().decode(&mut buf).is_err());
}

#[cfg(feature = "server")]
mod server {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use liven::client::LivenClient;
    use liven::config::{
        AppConfig, AuthKeyConfig, LimitsConfig, SecurityConfig, ServerConfig, StorageConfig,
    };
    use liven::server::{AuthKeyRecord, run_server};
    use liven::storage::StorageEngine;
    use liven::types::DataValue;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::net::TcpStream;
    use tokio_util::codec::Framed;

    const ADMIN_KEY: &str = "a0b1c2d3e4f5a0b1c2d3e4f5a0b1c2d3e4f5a0b1c2d3e4f5a0b1c2d3e4f51234";

    fn config_with(dir: &std::path::Path, port: u16, mode: &str) -> AppConfig {
        AppConfig {
            version: env!("CARGO_PKG_VERSION").to_string(),
            server: ServerConfig {
                environment: "test".to_string(),
                host: "127.0.0.1".to_string(),
                db_port: port,
                webui_port: port - 1,
                max_connections: 10000,
                broadcast_capacity: 4096,
                max_frame_mb: 1,
                auth_timeout_secs: 1,
                idle_timeout_secs: 0,
                max_pending_connections: 2,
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
                    system_stream: "auth_keys".to_string(),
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

    async fn start(port: u16) -> tempfile::TempDir {
        start_with(port, "auth_key", false).await
    }

    async fn start_with(port: u16, mode: &str, ui: bool) -> tempfile::TempDir {
        start_with_cors(port, mode, ui, Vec::new()).await
    }

    async fn start_with_cors(
        port: u16,
        mode: &str,
        ui: bool,
        cors_allowed_origins: Vec<String>,
    ) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config_with(dir.path(), port, mode);
        config.server.cors_allowed_origins = cors_allowed_origins;
        let engine = Arc::new(StorageEngine::new(dir.path(), 1024 * 1024).unwrap());
        let record = AuthKeyRecord {
            key_id: "default-admin".to_string(),
            role: "admin".to_string(),
            auth_key: liven::security::hex_encode(blake3::hash(ADMIN_KEY.as_bytes()).as_bytes()),
            status: "active".to_string(),
            allowed_tags: Vec::new(),
            stream_rules: Vec::new(),
        };
        engine
            .append(
                "auth_keys",
                "default-admin",
                DataValue::String(serde_json::to_string(&record).unwrap()),
                false,
            )
            .unwrap();
        tokio::spawn(async move {
            let _ = run_server(engine, config, ui).await;
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        dir
    }

    async fn raw(port: u16) -> Framed<TcpStream, LivenCodec> {
        let stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        Framed::new(stream, LivenCodec::new(true))
    }

    #[tokio::test]
    async fn silent_connection_is_closed_after_the_auth_timeout() {
        let _dir = start(46201).await;
        let mut conn = raw(46201).await;
        let reply = tokio::time::timeout(Duration::from_secs(5), conn.next())
            .await
            .expect("server must answer within the auth timeout");
        match reply {
            Some(Ok(LivenFrame::Err(e))) => assert!(e.contains("auth_timeout"), "{e}"),
            other => panic!("expected an auth_timeout error, got {other:?}"),
        }
        assert!(conn.next().await.is_none(), "connection must be closed");
    }

    #[tokio::test]
    async fn requests_before_connect_are_refused() {
        let _dir = start(46203).await;
        let mut conn = raw(46203).await;
        conn.send(LivenFrame::Query("status()".into()))
            .await
            .unwrap();
        match conn.next().await {
            Some(Ok(LivenFrame::Err(e))) => assert!(e.contains("auth_required"), "{e}"),
            other => panic!("expected auth_required, got {other:?}"),
        }
        assert!(conn.next().await.is_none());
    }

    #[tokio::test]
    async fn pending_connections_are_capped_and_freed_on_auth() {
        let _dir = start(46205).await;
        // max_pending_connections = 2: hold two unauthenticated connections.
        let _a = raw(46205).await;
        let _b = raw(46205).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut third = raw(46205).await;
        let closed = tokio::time::timeout(Duration::from_millis(800), third.next())
            .await
            .expect("the third connection must be closed immediately");
        assert!(closed.is_none() || matches!(closed, Some(Err(_))));

        // Once the pending ones time out, an authenticated client gets in and
        // keeps working past the auth timeout (its pending slot was freed).
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let mut client = LivenClient::connect_with_auth_mode(
            &format!("127.0.0.1:46205?auth_key={ADMIN_KEY}"),
            "test",
            "auth_key",
        )
        .await
        .expect("authenticated client connects");
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert!(client.query("status()").await.is_ok());
    }

    #[tokio::test]
    async fn oversized_frame_closes_the_connection() {
        let _dir = start(46207).await;
        let mut client = LivenClient::connect_with_auth_mode(
            &format!("127.0.0.1:46207?auth_key={ADMIN_KEY}"),
            "test",
            "auth_key",
        )
        .await
        .unwrap();
        // max_frame_mb = 1: a 2 MiB query is refused.
        let big = format!("from(s) | filter(k == \"{}\")", "x".repeat(2 * 1024 * 1024));
        assert!(client.query(&big).await.is_err());
    }

    /// Sends a raw HTTP request; returns (status, lowercase headers).
    async fn http_raw(port: u16, request: &str) -> (u16, Vec<(String, String)>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        // Read only the response head: an upgrade or keep-alive response does
        // not close the socket.
        let mut raw = Vec::new();
        let mut buf = [0u8; 4096];
        while !raw.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf))
                .await
                .expect("response head within 5s")
                .unwrap();
            if n == 0 {
                break;
            }
            raw.extend_from_slice(&buf[..n]);
        }
        let text = String::from_utf8_lossy(&raw);
        let head = text.split("\r\n\r\n").next().unwrap_or("");
        let mut lines = head.split("\r\n");
        let status = lines
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|c| c.parse().ok())
            .unwrap_or(0);
        let headers = lines
            .filter_map(|l| l.split_once(':'))
            .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_string()))
            .collect();
        (status, headers)
    }

    /// Raw HTTP/1.1 request; returns (status, lowercase headers).
    async fn http(port: u16, path: &str, headers: &[(&str, &str)]) -> (u16, Vec<(String, String)>) {
        let mut req = format!("GET {path} HTTP/1.1\r\n");
        if !headers
            .iter()
            .any(|(k, _)| k.eq_ignore_ascii_case("connection"))
        {
            req.push_str("Connection: close\r\n");
        }
        if !headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("host")) {
            req.push_str(&format!("Host: 127.0.0.1:{port}\r\n"));
        }
        for (k, v) in headers {
            req.push_str(&format!("{k}: {v}\r\n"));
        }
        req.push_str("\r\n");
        http_raw(port, &req).await
    }

    /// Raw HTTP/1.1 GET; returns (status, lowercase headers, body).
    async fn http_body(port: u16, path: &str) -> (u16, Vec<(String, String)>, Vec<u8>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let req =
            format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n");
        stream.write_all(req.as_bytes()).await.unwrap();
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.unwrap();
        let split = raw
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .expect("response head terminator");
        let head = String::from_utf8_lossy(&raw[..split]).into_owned();
        let mut lines = head.split("\r\n");
        let status = lines
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|c| c.parse().ok())
            .unwrap_or(0);
        let headers = lines
            .filter_map(|l| l.split_once(':'))
            .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_string()))
            .collect();
        (status, headers, raw[split + 4..].to_vec())
    }

    fn header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
        headers
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    #[tokio::test]
    async fn http_responses_carry_security_headers_and_no_cors() {
        let _dir = start_with(46211, "auth_key", true).await;
        let ui = 46210;
        let (status, headers) = http(ui, "/api/health", &[]).await;
        assert_eq!(status, 200);
        assert_eq!(header(&headers, "x-content-type-options"), Some("nosniff"));
        assert_eq!(header(&headers, "x-frame-options"), Some("DENY"));
        let csp = header(&headers, "content-security-policy").expect("CSP header");
        assert!(csp.contains("frame-ancestors 'none'"), "{csp}");
        assert!(csp.contains("style-src 'self' 'unsafe-inline';"), "{csp}");
        assert!(csp.contains("font-src 'self';"), "{csp}");
        assert!(csp.contains("connect-src 'self' ws: wss:;"), "{csp}");
        assert!(!csp.contains("fonts.googleapis.com"), "{csp}");
        assert!(!csp.contains("fonts.gstatic.com"), "{csp}");
        // Same-origin browser request is fine and gets no CORS grant.
        let (status, headers) =
            http(ui, "/api/health", &[("Origin", "http://127.0.0.1:46210")]).await;
        assert_eq!(status, 200);
        assert!(header(&headers, "access-control-allow-origin").is_none());
    }

    #[tokio::test]
    async fn cross_origin_browser_requests_are_refused() {
        let _dir = start_with(46213, "auth_key", true).await;
        let ui = 46212;
        let (status, _) = http(ui, "/api/health", &[("Origin", "https://evil.example")]).await;
        assert_eq!(status, 403);
        // Including the WebSocket upgrade (cross-site WebSocket hijacking).
        let (status, _) = http(
            ui,
            "/ws",
            &[
                ("Origin", "https://evil.example"),
                ("Upgrade", "websocket"),
                ("Connection", "Upgrade"),
                ("Sec-WebSocket-Version", "13"),
                ("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ=="),
            ],
        )
        .await;
        assert_eq!(status, 403);
    }

    /// Without authentication, a rebound DNS name (Host is not loopback) is
    /// refused.
    #[tokio::test]
    async fn no_auth_mode_refuses_foreign_host_headers() {
        let _dir = start_with(46215, "none", true).await;
        let ui = 46214;
        let (status, _) = http(ui, "/api/health", &[("Host", "rebind.evil.example:46214")]).await;
        assert_eq!(status, 403);
        let (status, _) = http(ui, "/api/health", &[("Host", "localhost:46214")]).await;
        assert_eq!(status, 200);
    }

    /// A session id in the WebSocket URL is no longer accepted.
    #[tokio::test]
    async fn websocket_token_in_url_is_ignored() {
        let _dir = start_with(46217, "auth_key", true).await;
        let ui = 46216;
        let (status, _) = http(
            ui,
            "/ws?token=anything",
            &[
                ("Upgrade", "websocket"),
                ("Connection", "Upgrade"),
                ("Sec-WebSocket-Version", "13"),
                ("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ=="),
            ],
        )
        .await;
        assert_eq!(status, 401);
    }

    #[tokio::test]
    async fn no_auth_mode_accepts_only_strict_loopback_authorities() {
        let _dir = start_with(46221, "none", true).await;
        let ui = 46220;
        for host in [
            "127.0.0.1:46220",
            "127.0.0.2:46220",
            "127.255.255.254:46220",
            "[::1]:46220",
            "localhost:46220",
            "LOCALHOST:46220",
            "127.0.0.1",
            "localhost",
            "[::1]",
        ] {
            let (status, _) = http(ui, "/api/health", &[("Host", host)]).await;
            assert_eq!(
                status, 200,
                "expected loopback Host {host:?} to be accepted"
            );
        }
        for host in [
            "127.evil.example:46220",
            "127.0.0.1.evil.example:46220",
            "127.0.0.256:46220",
            "127.0.0:46220",
            "127.0.0.1:99999",
            "127.0.0.1:abc",
            "127.0.0.1:",
            "[::1:46220",
            "[127.0.0.1]:46220",
            "127.0.0.1@evil.example:46220",
            "evil.example@127.0.0.1:46220",
            "127.0.0.1:46220/path",
            "127.0.0.1:46220?x=1",
            "127.0.0.1:46220#frag",
            "localhost:46220:80",
            "::1",
        ] {
            let (status, _) = http(ui, "/api/health", &[("Host", host)]).await;
            assert_eq!(status, 403, "expected invalid Host {host:?} to be refused");
        }
        // Host and Origin use the same strict authority rules and comparison.
        let (status, _) = http(
            ui,
            "/api/health",
            &[
                ("Host", "LOCALHOST:46220"),
                ("Origin", "http://localhost:46220"),
            ],
        )
        .await;
        assert_eq!(status, 200);
        let (status, _) = http(
            ui,
            "/api/health",
            &[("Host", "[::1]:46220"), ("Origin", "http://[::1]:46220")],
        )
        .await;
        assert_eq!(status, 200);
        let (status, _) = http(
            ui,
            "/api/health",
            &[
                ("Host", "127.0.0.1:46220"),
                ("Origin", "http://127.0.0.1:46221"),
            ],
        )
        .await;
        assert_eq!(status, 403);
        let (status, _) = http(
            ui,
            "/api/health",
            &[("Host", "[::1]:46220"), ("Origin", "http://[::1]:46220")],
        )
        .await;
        assert_eq!(status, 200);
        let (status, _) = http(
            ui,
            "/api/health",
            &[
                ("Host", "127.0.0.1:46220"),
                ("Origin", "https://evil.example"),
            ],
        )
        .await;
        assert_eq!(status, 403);
        for origin in [
            "http://127.0.0.1:46220/path",
            "http://[::1:46220",
            "http://user@127.0.0.1:46220",
            "",
        ] {
            let (status, _) = http(
                ui,
                "/api/health",
                &[("Host", "127.0.0.1:46220"), ("Origin", origin)],
            )
            .await;
            assert_eq!(
                status, 403,
                "expected invalid Origin {origin:?} to be refused"
            );
        }
        // No Host header remains refused while unauthenticated.
        let (status, _) = http_raw(ui, "GET /api/health HTTP/1.0\r\n\r\n").await;
        assert_eq!(status, 403);
    }

    #[tokio::test]
    async fn invalid_loopback_like_host_and_matching_origin_are_refused() {
        let _dir = start_with(46223, "none", true).await;
        let ui = 46222;
        for host in [
            "127.evil.example:46222",
            "127.0.0.1.evil.example:46222",
            "evil.example@127.0.0.1:46222",
            "[127.0.0.1]:46222",
        ] {
            let origin = format!("http://{host}");
            let (status, _) = http(ui, "/api/health", &[("Host", host), ("Origin", &origin)]).await;
            assert_eq!(
                status, 403,
                "matching invalid Host/Origin {host:?} must not bypass the guard"
            );
        }
    }

    #[tokio::test]
    async fn configured_cors_origins_are_preserved_and_malformed_origins_refused() {
        let _dir = start_with_cors(
            46225,
            "auth_key",
            true,
            vec!["https://app.example/".to_string()],
        )
        .await;
        let ui = 46224;
        let (status, headers) = http(ui, "/api/health", &[("Origin", "https://app.example")]).await;
        assert_eq!(status, 200);
        assert_eq!(
            header(&headers, "access-control-allow-origin"),
            Some("https://app.example")
        );
        let (status, _) = http(ui, "/api/health", &[("Origin", "https://evil.example")]).await;
        assert_eq!(status, 403);
        for origin in [
            "http://127.0.0.1:46224/path",
            "http://127.0.0.1:46224?x=1",
            "http://127.0.0.1:46224#frag",
            "http://user@127.0.0.1:46224",
            "http://127.0.0.1:46224:80",
        ] {
            let (status, _) = http(ui, "/api/health", &[("Origin", origin)]).await;
            assert_eq!(
                status, 403,
                "expected malformed Origin {origin:?} to be refused"
            );
        }
    }

    #[tokio::test]
    async fn websocket_upgrades_enforce_strict_host_and_origin_validation() {
        let _dir = start_with(46227, "none", true).await;
        let ui = 46226;
        let upgrade = [
            ("Upgrade", "websocket"),
            ("Connection", "Upgrade"),
            ("Sec-WebSocket-Version", "13"),
            ("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ=="),
        ];

        // Valid same-origin upgrades succeed.
        let mut headers = upgrade.to_vec();
        headers.push(("Origin", "http://127.0.0.1:46226"));
        let (status, _) = http(ui, "/ws", &headers).await;
        assert_eq!(status, 101);
        let mut headers = upgrade.to_vec();
        headers.push(("Host", "LOCALHOST:46226"));
        headers.push(("Origin", "http://localhost:46226"));
        let (status, _) = http(ui, "/ws", &headers).await;
        assert_eq!(status, 101);

        // A matching but invalid Host/Origin pair cannot bypass validation.
        for host in [
            "127.evil.example:46226",
            "127.0.0.1.evil.example:46226",
            "[127.0.0.1]:46226",
        ] {
            let origin = format!("http://{host}");
            let mut headers = upgrade.to_vec();
            headers.push(("Host", host));
            headers.push(("Origin", &origin));
            let (status, _) = http(ui, "/ws", &headers).await;
            assert_eq!(
                status, 403,
                "invalid Host {host:?} must be refused before upgrade"
            );
        }

        // Malformed and cross-origin values are refused before upgrade.
        let mut headers = upgrade.to_vec();
        headers.push(("Origin", "http://127.0.0.1:46226/path"));
        let (status, _) = http(ui, "/ws", &headers).await;
        assert_eq!(status, 403);
        let mut headers = upgrade.to_vec();
        headers.push(("Origin", "https://evil.example"));
        let (status, _) = http(ui, "/ws", &headers).await;
        assert_eq!(status, 403);
        let mut headers = upgrade.to_vec();
        headers.push(("Origin", "null"));
        let (status, _) = http(ui, "/ws", &headers).await;
        assert_eq!(status, 403);
    }

    #[tokio::test]
    async fn duplicate_host_and_origin_headers_are_refused() {
        let _dir = start_with(46229, "none", true).await;
        let ui = 46228;
        for request in [
            "GET /api/health HTTP/1.1\r\nHost: localhost:46228\r\nHost: 127.evil.example:46228\r\nConnection: close\r\n\r\n",
            "GET /api/health HTTP/1.1\r\nHost: 127.evil.example:46228\r\nHost: localhost:46228\r\nConnection: close\r\n\r\n",
            "GET /api/health HTTP/1.1\r\nHost: localhost:46228\r\nHost: localhost:46228\r\nConnection: close\r\n\r\n",
            "GET /api/health HTTP/1.1\r\nHost: localhost:46228\r\nOrigin: http://localhost:46228\r\nOrigin: https://evil.example\r\nConnection: close\r\n\r\n",
            "GET /api/health HTTP/1.1\r\nHost: localhost:46228\r\nOrigin: https://evil.example\r\nOrigin: http://localhost:46228\r\nConnection: close\r\n\r\n",
            "GET /api/health HTTP/1.1\r\nHost: localhost:46228\r\nOrigin: http://localhost:46228, https://evil.example\r\nConnection: close\r\n\r\n",
        ] {
            let (status, _) = http_raw(ui, request).await;
            assert_eq!(status, 403, "request must be refused: {request:?}");
        }
        // A single valid Host/Origin still works.
        let (status, _) = http(ui, "/api/health", &[("Origin", "http://127.0.0.1:46228")]).await;
        assert_eq!(status, 200);
        // WebSocket upgrades with duplicate Host or Origin are refused too.
        let ws_duplicate_host = "GET /ws HTTP/1.1\r\nHost: localhost:46228\r\nHost: 127.evil.example:46228\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nOrigin: http://localhost:46228\r\n\r\n";
        let (status, _) = http_raw(ui, ws_duplicate_host).await;
        assert_eq!(status, 403);
        let ws_duplicate_origin = "GET /ws HTTP/1.1\r\nHost: localhost:46228\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nOrigin: http://localhost:46228\r\nOrigin: https://evil.example\r\n\r\n";
        let (status, _) = http_raw(ui, ws_duplicate_origin).await;
        assert_eq!(status, 403);
    }

    #[tokio::test]
    async fn missing_host_never_upgrades_websocket_in_none_mode() {
        let _dir = start_with(46231, "none", true).await;
        let ui = 46230;
        let request = "GET /ws HTTP/1.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n";
        let (status, _) = http_raw(ui, request).await;
        assert!(
            matches!(status, 400 | 403),
            "missing Host must not upgrade; got {status}"
        );
    }

    #[tokio::test]
    async fn dashboard_fonts_are_served_locally_and_csp_allows_no_external_fonts() {
        let _dir = start_with(46233, "none", true).await;
        let ui = 46232;

        let (status, headers, index_body) = http_body(ui, "/").await;
        assert_eq!(status, 200);
        let index = String::from_utf8_lossy(&index_body);
        assert!(!index.contains("fonts.googleapis.com"), "{index}");
        assert!(!index.contains("fonts.gstatic.com"), "{index}");
        let csp = header(&headers, "content-security-policy").expect("CSP header");
        assert!(csp.contains("font-src 'self';"), "{csp}");
        assert!(csp.contains("style-src 'self' 'unsafe-inline';"), "{csp}");
        assert!(!csp.contains("fonts.googleapis.com"), "{csp}");
        assert!(!csp.contains("fonts.gstatic.com"), "{csp}");

        for path in [
            "/fonts/dm-sans-latin.woff2",
            "/fonts/dm-sans-latin-ext.woff2",
            "/fonts/dm-mono-400-latin.woff2",
            "/fonts/dm-mono-400-latin-ext.woff2",
            "/fonts/dm-mono-500-latin.woff2",
            "/fonts/dm-mono-500-latin-ext.woff2",
        ] {
            let (status, headers, body) = http_body(ui, path).await;
            assert_eq!(status, 200, "{path}");
            assert_eq!(
                header(&headers, "content-type"),
                Some("font/woff2"),
                "{path}"
            );
            assert!(body.starts_with(b"wOF2"), "{path}");
            assert!(body.len() > 1000, "{path}");
        }

        for path in ["/fonts/OFL-DM-Sans.txt", "/fonts/OFL-DM-Mono.txt"] {
            let (status, _, license) = http_body(ui, path).await;
            assert_eq!(status, 200, "{path}");
            assert!(
                String::from_utf8_lossy(&license).contains("SIL OPEN FONT LICENSE"),
                "{path}"
            );
        }

        // REST remains available; existing WebSocket upgrade tests cover the
        // same-origin `/ws` path allowed by `connect-src 'self' ws: wss:`.
        let (status, _, health) = http_body(ui, "/api/health?type=live").await;
        assert_eq!(status, 200);
        assert!(String::from_utf8_lossy(&health).contains("healthy"));
    }
}
