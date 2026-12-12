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

    fn config(dir: &std::path::Path, port: u16) -> AppConfig {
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
                mode: "auth_key".to_string(),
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
        let dir = tempfile::tempdir().unwrap();
        let config = config(dir.path(), port);
        let engine = Arc::new(StorageEngine::new(dir.path(), 1024 * 1024).unwrap());
        let record = AuthKeyRecord {
            key_id: "default-admin".to_string(),
            role: "admin".to_string(),
            auth_key: liven::security::hex_encode(blake3::hash(ADMIN_KEY.as_bytes()).as_bytes()),
            status: "active".to_string(),
            allowed_tags: Vec::new(),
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
            let _ = run_server(engine, config, false).await;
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
}
