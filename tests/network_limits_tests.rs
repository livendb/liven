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

    async fn start(port: u16) -> tempfile::TempDir {
        start_with(port, "auth_key", false).await
    }

    async fn start_with(port: u16, mode: &str, ui: bool) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let config = config_with(dir.path(), port, mode);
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

    /// Raw HTTP/1.1 request; returns (status, lowercase headers).
    async fn http(port: u16, path: &str, headers: &[(&str, &str)]) -> (u16, Vec<(String, String)>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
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
        stream.write_all(req.as_bytes()).await.unwrap();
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
        assert!(
            header(&headers, "content-security-policy")
                .is_some_and(|v| v.contains("frame-ancestors 'none'"))
        );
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
}
