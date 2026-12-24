//! Per-stream access control: rule matching, capability enforcement across
//! streams, memory commands, admin bypass and transport-level error parity.

use liven::error::LivenError;
use liven::executor::{
    authorize_query, authorize_query_str, authorize_stream, execute_query_for_access,
};
use liven::security::{
    AccessPolicy, CAP_DELETE, CAP_INSERT, CAP_NONE, CAP_READ, CAP_ROOT, StreamRule,
    normalize_stream_rules, normalize_stream_rules_for_role,
};
use liven::types::{PipelineStage, Query};

fn rule(stream: &str, capabilities: &[&str]) -> StreamRule {
    StreamRule {
        stream: stream.to_string(),
        capabilities: capabilities.iter().map(|s| s.to_string()).collect(),
    }
}

fn normalized(rules: &[StreamRule]) -> Vec<StreamRule> {
    normalize_stream_rules(rules).expect("valid rules")
}

fn policy_with(rules: &[StreamRule]) -> AccessPolicy {
    AccessPolicy::new(CAP_READ | CAP_INSERT | CAP_DELETE, normalized(rules))
}

fn read_query(stream: &str) -> Query {
    Query::Pipeline(vec![PipelineStage::From {
        stream_name: stream.to_string(),
    }])
}

fn cursor_query(stream: &str, page_size: usize) -> Query {
    Query::Pipeline(vec![
        PipelineStage::From {
            stream_name: stream.to_string(),
        },
        PipelineStage::PageCursor {
            cursor: String::new(),
            page_size,
        },
    ])
}

fn insert_query(stream: &str) -> Query {
    Query::Insert {
        stream_name: stream.to_string(),
        key: "k".to_string(),
        value: serde_json::json!({"v": 1}),
    }
}

fn delete_query(stream: &str) -> Query {
    Query::DeleteKey {
        stream_name: stream.to_string(),
        key: "k".to_string(),
    }
}

fn denial(err: &LivenError) -> &'static str {
    match err {
        LivenError::PermissionDenied { .. } => "permission_denied",
        LivenError::InsufficientCapabilities => "insufficient_capabilities",
        _ => "other",
    }
}

#[test]
fn exact_and_prefix_rules_union_capabilities_and_deny_others() {
    let policy = policy_with(&[
        rule("memories", &["read"]),
        rule("memories-*", &["read", "insert"]),
        rule("memories-1", &["delete"]),
    ]);

    // Exact rule: read only.
    assert!(authorize_query(&read_query("memories"), &policy).is_ok());
    assert!(authorize_query(&insert_query("memories"), &policy).is_err());
    assert!(authorize_query(&delete_query("memories"), &policy).is_err());

    // Prefix rule: read + insert, no delete.
    assert!(authorize_query(&read_query("memories-2"), &policy).is_ok());
    assert!(authorize_query(&insert_query("memories-2"), &policy).is_ok());
    assert!(authorize_query(&delete_query("memories-2"), &policy).is_err());

    // Union of prefix + exact for memories-1: read, insert and delete.
    assert!(authorize_query(&read_query("memories-1"), &policy).is_ok());
    assert!(authorize_query(&insert_query("memories-1"), &policy).is_ok());
    assert!(authorize_query(&delete_query("memories-1"), &policy).is_ok());

    // Unmatched stream is denied for every capability.
    for q in [
        read_query("secret"),
        insert_query("secret"),
        delete_query("secret"),
    ] {
        let err = authorize_query(&q, &policy).expect_err("must be denied");
        assert_eq!(denial(&err), "permission_denied");
        assert_eq!(err.to_string(), "permission denied for stream `secret`");
    }
}

#[test]
fn rules_never_widen_role_capabilities() {
    // read-only role with a rule asking for insert/delete: effective is read only.
    let ro_rules = normalized(&[rule("memories-*", &["read", "insert", "delete"])]);
    let ro = AccessPolicy::from_role("read-only", &ro_rules);
    assert!(authorize_query(&read_query("memories-1"), &ro).is_ok());
    let err = authorize_query(&insert_query("memories-1"), &ro).unwrap_err();
    assert_eq!(denial(&err), "permission_denied");
    let err = authorize_query(&delete_query("memories-1"), &ro).unwrap_err();
    assert_eq!(denial(&err), "permission_denied");
    let err = normalize_stream_rules_for_role("read-only", &ro_rules).unwrap_err();
    assert!(err.contains("does not have"), "{err}");

    // write role (read+insert) with a read-only rule on orders: read only orders.
    let write_rules = normalized(&[rule("orders", &["read"])]);
    let write = AccessPolicy::from_role("write", &write_rules);
    assert!(authorize_query(&read_query("orders"), &write).is_ok());
    let err = authorize_query(&insert_query("orders"), &write).unwrap_err();
    assert_eq!(denial(&err), "permission_denied");
    assert!(authorize_query(&read_query("other"), &write).is_err());

    // A rule may only list capabilities the role has.
    assert!(
        normalize_stream_rules_for_role(
            "write",
            &normalized(&[rule("orders", &["read", "insert"])])
        )
        .is_ok()
    );
    assert!(
        normalize_stream_rules_for_role("write", &normalized(&[rule("orders", &["delete"])]))
            .is_err()
    );
    assert!(normalize_stream_rules_for_role("admin", &ro_rules).is_ok());
}

#[test]
fn stream_list_is_filtered_by_read_access() {
    let dir = tempfile::tempdir().unwrap();
    let engine = liven::storage::StorageOptions::new(dir.path())
        .max_index_ram_bytes(64 * 1024 * 1024)
        .open()
        .unwrap();
    for stream in ["memories-1", "memories-2", "orders", "secret"] {
        engine
            .append(
                stream,
                "k",
                liven::types::DataValue::String("v".into()),
                false,
            )
            .unwrap();
    }

    let names = |records: Vec<liven::types::Record>| {
        let mut names: Vec<String> = records
            .into_iter()
            .map(|r| match r.value {
                liven::types::DataValue::String(s) => s,
                _ => r.key.to_string(),
            })
            .collect();
        names.sort();
        names
    };

    // memories-* is readable; orders only has insert; secret has no rule.
    let restricted = AccessPolicy::from_role(
        "write-delete",
        &normalized(&[
            rule("memories-*", &["read", "insert"]),
            rule("orders", &["insert"]),
        ]),
    );
    let restricted_list =
        execute_query_for_access(&engine, &Query::ListStreams, &restricted).unwrap();
    assert_eq!(names(restricted_list), vec!["memories-1", "memories-2"]);

    // No rules: read-only role sees everything as before.
    let no_rules = AccessPolicy::from_role("read-only", &[]);
    let all = execute_query_for_access(&engine, &Query::ListStreams, &no_rules).unwrap();
    assert_eq!(
        names(all),
        vec!["memories-1", "memories-2", "orders", "secret"]
    );

    // Admin sees everything even with restrictive rules.
    let admin = AccessPolicy::from_role("admin", &normalized(&[rule("memories-*", &["read"])]));
    let all_admin = execute_query_for_access(&engine, &Query::ListStreams, &admin).unwrap();
    assert_eq!(
        names(all_admin),
        vec!["memories-1", "memories-2", "orders", "secret"]
    );
}

#[test]
fn key_without_rules_behaves_as_before() {
    // read-only: read allowed on any stream, insert/delete denied globally.
    let read_only = AccessPolicy::from_caps(CAP_READ);
    assert!(authorize_query(&read_query("anything"), &read_only).is_ok());
    let err = authorize_query(&insert_query("anything"), &read_only).unwrap_err();
    assert_eq!(denial(&err), "insufficient_capabilities");

    // write: read+insert allowed anywhere, delete denied.
    let write = AccessPolicy::from_caps(CAP_READ | CAP_INSERT);
    assert!(authorize_query(&insert_query("anything"), &write).is_ok());
    assert!(authorize_query(&delete_query("anything"), &write).is_err());

    // write-delete: delete allowed anywhere.
    let write_delete = AccessPolicy::from_caps(CAP_READ | CAP_INSERT | CAP_DELETE);
    assert!(authorize_query(&delete_query("anything"), &write_delete).is_ok());

    // CAP_NONE can do nothing.
    let none = AccessPolicy::from_caps(CAP_NONE);
    assert!(authorize_query(&read_query("anything"), &none).is_err());
}

#[test]
fn multi_stream_queries_require_access_to_every_stream() {
    let read_policy = policy_with(&[rule("orders-*", &["read"])]);
    let allowed = Query::Pipeline(vec![
        PipelineStage::From {
            stream_name: "orders-1".into(),
        },
        PipelineStage::Enrich {
            source_stream: "orders-2".into(),
            join_key: "id".into(),
        },
    ]);
    assert!(authorize_query(&allowed, &read_policy).is_ok());

    let enrich = Query::Pipeline(vec![
        PipelineStage::From {
            stream_name: "orders-1".into(),
        },
        PipelineStage::Enrich {
            source_stream: "customers".into(),
            join_key: "id".into(),
        },
    ]);
    let err = authorize_query(&enrich, &read_policy).unwrap_err();
    assert_eq!(err.to_string(), "permission denied for stream `customers`");

    let correlate = Query::Pipeline(vec![
        PipelineStage::From {
            stream_name: "orders-1".into(),
        },
        PipelineStage::Correlate {
            source_stream: "customers".into(),
            join_key: "id".into(),
            within_ms: 1000,
        },
    ]);
    let err = authorize_query(&correlate, &read_policy).unwrap_err();
    assert_eq!(err.to_string(), "permission denied for stream `customers`");

    let chain = Query::Pipeline(vec![
        PipelineStage::From {
            stream_name: "orders-1".into(),
        },
        PipelineStage::Chain {
            target_stream: "customers".into(),
            join_key: "id".into(),
        },
    ]);
    let err = authorize_query(&chain, &read_policy).unwrap_err();
    assert_eq!(err.to_string(), "permission denied for stream `customers`");

    // Sequence keeps the base stream's read requirement.
    let sequence_ok = Query::Pipeline(vec![
        PipelineStage::From {
            stream_name: "orders-1".into(),
        },
        PipelineStage::Sequence {
            steps: Vec::new(),
            within_ms: 100,
        },
    ]);
    assert!(authorize_query(&sequence_ok, &read_policy).is_ok());
    let sequence_denied = Query::Pipeline(vec![
        PipelineStage::From {
            stream_name: "customers".into(),
        },
        PipelineStage::Sequence {
            steps: Vec::new(),
            within_ms: 100,
        },
    ]);
    let err = authorize_query(&sequence_denied, &read_policy).unwrap_err();
    assert_eq!(err.to_string(), "permission denied for stream `customers`");

    // Pipeline update/delete also require the write/delete capability on every
    // stream the pipeline touches.
    let update_policy = policy_with(&[rule("orders-*", &["insert"])]);
    let update = Query::PipelineUpdate {
        pipeline: vec![
            PipelineStage::From {
                stream_name: "orders-1".into(),
            },
            PipelineStage::Enrich {
                source_stream: "customers".into(),
                join_key: "id".into(),
            },
        ],
        update_value: serde_json::json!({"x": 1}),
    };
    let err = authorize_query(&update, &update_policy).unwrap_err();
    assert_eq!(err.to_string(), "permission denied for stream `customers`");

    let delete_policy = policy_with(&[rule("orders-*", &["delete"])]);
    let delete = Query::PipelineDelete {
        pipeline: vec![
            PipelineStage::From {
                stream_name: "orders-1".into(),
            },
            PipelineStage::Chain {
                target_stream: "customers".into(),
                join_key: "id".into(),
            },
        ],
    };
    let err = authorize_query(&delete, &delete_policy).unwrap_err();
    assert_eq!(err.to_string(), "permission denied for stream `customers`");
}

#[test]
fn memory_commands_and_history_respect_rules() {
    let policy = policy_with(&[rule("memories-*", &["read", "insert", "delete"])]);

    // Remember requires insert on the target memory stream.
    let remember_ok = Query::Remember {
        stream_name: "memories-1".into(),
        value: serde_json::json!({"text": "t", "embedding": [0.1, 0.2]}),
    };
    assert!(authorize_query(&remember_ok, &policy).is_ok());
    let remember_denied = Query::Remember {
        stream_name: "other".into(),
        value: serde_json::json!({"text": "t", "embedding": [0.1, 0.2]}),
    };
    let err = authorize_query(&remember_denied, &policy).unwrap_err();
    assert_eq!(err.to_string(), "permission denied for stream `other`");

    // Forget requires delete on the memory stream.
    let forget_ok = Query::Forget {
        stream_name: "memories-1".into(),
        key: "m1".into(),
    };
    assert!(authorize_query(&forget_ok, &policy).is_ok());
    let forget_denied = Query::Forget {
        stream_name: "other".into(),
        key: "m1".into(),
    };
    let err = authorize_query(&forget_denied, &policy).unwrap_err();
    assert_eq!(err.to_string(), "permission denied for stream `other`");

    // Recall and history require read on the stream.
    let recall_ok = Query::Pipeline(vec![
        PipelineStage::From {
            stream_name: "memories-1".into(),
        },
        PipelineStage::Recall {
            query: vec![0.1, 0.2],
            k: 3,
        },
    ]);
    assert!(authorize_query(&recall_ok, &policy).is_ok());
    let recall_denied = Query::Pipeline(vec![
        PipelineStage::From {
            stream_name: "other".into(),
        },
        PipelineStage::Recall {
            query: vec![0.1, 0.2],
            k: 3,
        },
    ]);
    let err = authorize_query(&recall_denied, &policy).unwrap_err();
    assert_eq!(err.to_string(), "permission denied for stream `other`");

    let history_ok = Query::Pipeline(vec![
        PipelineStage::From {
            stream_name: "memories-1".into(),
        },
        PipelineStage::History,
    ]);
    assert!(authorize_query(&history_ok, &policy).is_ok());
    let history_denied = Query::Pipeline(vec![
        PipelineStage::From {
            stream_name: "other".into(),
        },
        PipelineStage::History,
    ]);
    let err = authorize_query(&history_denied, &policy).unwrap_err();
    assert_eq!(err.to_string(), "permission denied for stream `other`");
}

#[test]
fn admin_key_is_unaffected_by_rules() {
    let admin = AccessPolicy::from_role("admin", &[rule("memories-*", &["read"])]);
    assert!(admin.is_admin());
    for q in [
        read_query("secret"),
        insert_query("secret"),
        delete_query("secret"),
        Query::Drop {
            stream_name: "secret".into(),
        },
    ] {
        assert!(authorize_query(&q, &admin).is_ok());
    }
    assert_eq!(admin.effective_for_stream("secret"), CAP_ROOT);
}

#[test]
fn stream_rule_validation_accepts_only_exact_or_trailing_wildcard() {
    assert!(normalize_stream_rules(&[rule("memories", &["read"])]).is_ok());
    assert!(normalize_stream_rules(&[rule("memories-*", &["read", "insert"])]).is_ok());
    assert!(normalize_stream_rules(&[rule("*", &["read"])]).is_ok());
    assert!(normalize_stream_rules(&[rule("mem*", &["read"])]).is_ok());
    assert!(normalize_stream_rules(&[rule("  memories-* ", &[" READ ", "Delete"])]).is_ok());

    for bad in ["", "m*em", "a*b", "**", "*a"] {
        assert!(
            normalize_stream_rules(&[rule(bad, &["read"])]).is_err(),
            "pattern {bad:?} must be rejected"
        );
    }
    assert!(normalize_stream_rules(&[rule("s", &["admin"])]).is_err());
    assert!(normalize_stream_rules(&[rule("s", &["write"])]).is_err());
}

#[test]
fn tail_queries_respect_rules() {
    let prefix_policy = policy_with(&[rule("memories-*", &["read"])]);
    assert!(authorize_query_str(r#"tail("memories-1")"#, &prefix_policy).is_ok());
    let err = authorize_query_str(r#"tail("secret")"#, &prefix_policy).unwrap_err();
    assert_eq!(err.to_string(), "permission denied for stream `secret`");
    let err = authorize_query_str(r#"tail("*")"#, &prefix_policy).unwrap_err();
    assert_eq!(err.to_string(), "permission denied for stream `*`");

    let all_policy = policy_with(&[rule("*", &["read"])]);
    assert!(authorize_query_str(r#"tail("*")"#, &all_policy).is_ok());
    assert!(authorize_query_str(r#"tail("anything")"#, &all_policy).is_ok());
}

#[test]
fn auth_system_stream_is_admin_only() {
    let read_only = AccessPolicy::from_role("read-only", &[]);
    let write = AccessPolicy::from_role("write", &[]);
    let write_delete = AccessPolicy::from_role("write-delete", &[]);
    let wildcard = AccessPolicy::from_role(
        "write-delete",
        &normalized(&[rule("*", &["read", "insert", "delete"])]),
    );
    let explicit = policy_with(&[rule("auth_keys", &["read", "insert", "delete"])]);

    let queries = |stream: &str| -> Vec<Query> {
        vec![
            read_query(stream),
            cursor_query(stream, 10),
            insert_query(stream),
            Query::InsertBatch {
                stream_name: stream.to_string(),
                batch: vec![("k".to_string(), serde_json::json!({"v": 1}))],
            },
            Query::Upsert {
                stream_name: stream.to_string(),
                key: "k".to_string(),
                value: serde_json::json!({"v": 1}),
            },
            Query::UpsertBatch {
                stream_name: stream.to_string(),
                batch: vec![("k".to_string(), serde_json::json!({"v": 1}))],
            },
            Query::Update {
                stream_name: stream.to_string(),
                key: "k".to_string(),
                value: serde_json::json!({"v": 1}),
            },
            delete_query(stream),
            Query::Empty {
                stream_name: stream.to_string(),
            },
            Query::Forget {
                stream_name: stream.to_string(),
                key: "k".to_string(),
            },
            Query::Remember {
                stream_name: stream.to_string(),
                value: serde_json::json!({"text": "t", "embedding": [0.1, 0.2]}),
            },
        ]
    };

    for policy in [&read_only, &write, &write_delete, &wildcard, &explicit] {
        for q in queries("auth_keys") {
            let err = authorize_query(&q, policy)
                .expect_err("non-admin must be denied the auth system stream");
            assert_eq!(denial(&err), "permission_denied", "query: {q:?}");
        }
        assert!(authorize_query_str(r#"tail("auth_keys")"#, policy).is_err());
        for cap in [CAP_READ, CAP_INSERT, CAP_DELETE] {
            let err = authorize_stream("auth_keys", cap, policy)
                .expect_err("ingest authorization must deny auth_keys");
            assert_eq!(denial(&err), "permission_denied");
            assert!(!policy.allows_stream("auth_keys", cap));
        }
        assert_eq!(policy.effective_for_stream("auth_keys"), 0);
    }

    // Other streams keep their normal behaviour.
    assert!(authorize_query(&read_query("visible"), &write_delete).is_ok());

    // Administrators retain full access.
    let admin = AccessPolicy::from_role("admin", &[]);
    for q in queries("auth_keys") {
        assert!(authorize_query(&q, &admin).is_ok(), "admin denied: {q:?}");
    }
    assert!(authorize_query_str(r#"tail("auth_keys")"#, &admin).is_ok());
    assert!(admin.allows_stream("auth_keys", CAP_READ));
}

#[test]
fn auth_stream_is_hidden_from_listing_and_whole_database_scans() {
    let dir = tempfile::tempdir().unwrap();
    let engine = liven::storage::StorageOptions::new(dir.path())
        .max_index_ram_bytes(64 * 1024 * 1024)
        .open()
        .unwrap();
    engine
        .append(
            "auth_keys",
            "default-admin",
            liven::types::DataValue::String(r#"{"role":"admin"}"#.into()),
            false,
        )
        .unwrap();
    engine
        .append(
            "visible",
            "v1",
            liven::types::DataValue::String("v".into()),
            false,
        )
        .unwrap();
    engine
        .append(
            "visible",
            "v2",
            liven::types::DataValue::String("v".into()),
            false,
        )
        .unwrap();

    let read_only = AccessPolicy::from_role("read-only", &[]);
    let wildcard = AccessPolicy::from_role("read-only", &normalized(&[rule("*", &["read"])]));
    let admin = AccessPolicy::from_role("admin", &[]);

    let stream_names = |policy: &AccessPolicy| -> Vec<String> {
        let mut names: Vec<String> = execute_query_for_access(&engine, &Query::ListStreams, policy)
            .unwrap()
            .into_iter()
            .map(|r| match r.value {
                liven::types::DataValue::String(s) => s,
                _ => r.key.to_string(),
            })
            .collect();
        names.sort();
        names
    };

    for policy in [&read_only, &wildcard] {
        assert_eq!(stream_names(policy), vec!["visible"]);

        // Explicit access is denied, including through cursor pagination.
        assert!(execute_query_for_access(&engine, &read_query("auth_keys"), policy).is_err());
        assert!(execute_query_for_access(&engine, &cursor_query("auth_keys", 10), policy).is_err());

        // Read-only clients can paginate non-protected streams.
        assert_eq!(
            execute_query_for_access(&engine, &cursor_query("visible", 10), policy)
                .unwrap()
                .len(),
            2
        );

        // Whole-database scans and aggregations exclude the protected stream.
        let rows = execute_query_for_access(&engine, &Query::Pipeline(vec![]), policy).unwrap();
        assert!(rows.iter().all(|r| r.stream_name != "auth_keys"));
        assert_eq!(rows.len(), 2);
        let counted = execute_query_for_access(
            &engine,
            &Query::Pipeline(vec![PipelineStage::Count]),
            policy,
        )
        .unwrap();
        assert_eq!(counted.len(), 1);
        assert_eq!(counted[0].value, liven::types::DataValue::UInt(2));
    }

    assert_eq!(stream_names(&admin), vec!["auth_keys", "visible"]);
    assert_eq!(
        execute_query_for_access(&engine, &cursor_query("auth_keys", 10), &admin)
            .unwrap()
            .len(),
        1
    );
    let all = execute_query_for_access(&engine, &Query::Pipeline(vec![]), &admin).unwrap();
    assert_eq!(all.len(), 3);
    let counted = execute_query_for_access(
        &engine,
        &Query::Pipeline(vec![PipelineStage::Count]),
        &admin,
    )
    .unwrap();
    assert_eq!(counted[0].value, liven::types::DataValue::UInt(3));
}

#[cfg(feature = "server")]
mod server_tests {
    use super::*;
    use futures_util::StreamExt;
    use liven::client::LivenClient;
    use liven::config::{
        AppConfig, AuthKeyConfig, LimitsConfig, SecurityConfig, ServerConfig, StorageConfig,
    };
    use liven::server::{AuthKeyRecord, run_server};
    use liven::storage::StorageEngine;
    use liven::types::DataValue;
    use std::fs;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    const ADMIN_KEY: &str = "admin-key-for-access-control-tests-0123456789abcdef";
    const AGENT_KEY: &str = "agent-key-for-access-control-tests-fedcba9876543210";
    const UNRESTRICTED_KEY: &str = "unrestricted-key-access-control-tests-1234567890";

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

    fn key_record(
        key_id: &str,
        role: &str,
        raw_key: &str,
        rules: Vec<StreamRule>,
    ) -> AuthKeyRecord {
        let hash = blake3::hash(raw_key.as_bytes());
        AuthKeyRecord {
            key_id: key_id.to_string(),
            role: role.to_string(),
            auth_key: liven::security::hex_encode(hash.as_bytes()),
            status: "active".to_string(),
            allowed_tags: Vec::new(),
            stream_rules: rules,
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
            .unwrap();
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

    async fn ws_upgrade(ui_port: u16, session: &str) -> (String, TcpStream) {
        let mut stream = TcpStream::connect(format!("127.0.0.1:{ui_port}"))
            .await
            .unwrap();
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
        (head, stream)
    }

    async fn ws_connect(ui_port: u16, session: &str) -> TcpStream {
        let (head, stream) = ws_upgrade(ui_port, session).await;
        assert!(
            head.starts_with("HTTP/1.1 101"),
            "websocket handshake failed: {head}"
        );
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

    #[test]
    fn legacy_key_record_without_stream_rules_loads() {
        let json = r#"{"key_id":"old","role":"read-only","auth_key":"abc","status":"active"}"#;
        let rec: AuthKeyRecord = serde_json::from_str(json).expect("legacy record");
        assert!(rec.stream_rules.is_empty());
        assert!(rec.allowed_tags.is_empty());
    }

    #[tokio::test]
    async fn transports_agree_on_stream_denial_and_revocation_closes_listeners() {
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
        let admin_rec = key_record("admin", "admin", ADMIN_KEY, Vec::new());
        let agent_rules = normalized(&[rule("memories-*", &["read", "insert", "delete"])]);
        let agent_rec = key_record("agent", "write-delete", AGENT_KEY, agent_rules);
        for rec in [&admin_rec, &agent_rec] {
            engine
                .append(
                    "auth_keys",
                    &rec.key_id,
                    DataValue::String(serde_json::to_string(rec).unwrap()),
                    false,
                )
                .unwrap();
        }
        for stream in ["memories-1", "other-1", "secret"] {
            engine
                .append(stream, "seed", DataValue::String("seed".into()), false)
                .unwrap();
        }

        let engine_clone = engine.clone();
        let config_clone = config.clone();
        tokio::spawn(async move {
            let _ = run_server(engine_clone, config_clone, true).await;
        });
        // Wait for both listeners.
        for port in [db_port, ui_port] {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            while tokio::time::Instant::now() < deadline {
                if TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }

        let agent_session = login(ui_port, AGENT_KEY).await;
        let admin_session = login(ui_port, ADMIN_KEY).await;

        // 1. REST denial carries the structured code and message.
        let (status, headers, body) = send_http(
            ui_port,
            "POST",
            "/api/query",
            vec![
                ("cookie".into(), format!("liven_session={agent_session}")),
                ("content-type".into(), "application/json".into()),
            ],
            Some(r#"{"query":"from(\"secret\")"}"#),
        )
        .await;
        assert_eq!(status, 403, "REST denial status: body={body}");
        assert!(
            headers
                .iter()
                .any(|(k, v)| k == "x-liven-error-code" && v == "permission_denied"),
            "missing permission_denied header: {headers:?}"
        );
        assert_eq!(body, "permission denied for stream `secret`");

        // Allowed REST read still works.
        let (status, _, body) = send_http(
            ui_port,
            "POST",
            "/api/query",
            vec![
                ("cookie".into(), format!("liven_session={agent_session}")),
                ("content-type".into(), "application/json".into()),
            ],
            Some(r#"{"query":"from(\"memories-1\")"}"#),
        )
        .await;
        assert_eq!(status, 200, "allowed REST query failed: {body}");

        // 2. Native wire denial uses the same code and message.
        let addr = format!("127.0.0.1:{db_port}?auth_key={AGENT_KEY}");
        let mut native = LivenClient::connect_with_auth_mode(&addr, "agent", "auth_key")
            .await
            .expect("native connect");
        let native_err = native
            .query(r#"from("secret")"#)
            .await
            .expect_err("native denial");
        let native_msg = native_err.to_string();
        assert!(native_msg.contains("permission_denied"), "{native_msg}");
        assert!(
            native_msg.contains("permission denied for stream `secret`"),
            "{native_msg}"
        );

        // No dashboard feed without a session. Both authorized roles receive
        // the same server-wide schema, without changing their query permissions.
        let (head, _) = ws_upgrade(ui_port, "").await;
        assert!(head.starts_with("HTTP/1.1 401"));
        let (mut ws, mut admin_ws) = tokio::join!(
            ws_connect(ui_port, &agent_session),
            ws_connect(ui_port, &admin_session)
        );
        for socket in [&mut ws, &mut admin_ws] {
            let text = tokio::time::timeout(Duration::from_secs(3), ws_read_text(socket))
                .await
                .unwrap()
                .unwrap();
            let sample: serde_json::Value = serde_json::from_str(&text).unwrap();
            assert_eq!(sample["type"], "metrics");
            assert_eq!(sample.as_object().unwrap().len(), 9);
            for field in [
                "ram_usage",
                "disk_size",
                "segments",
                "sequence_id",
                "reads",
                "writes",
                "key_count",
                "total_streams",
            ] {
                assert!(sample[field].is_u64(), "{field}");
            }
        }
        drop(admin_ws);

        // 3. WebSocket denial uses the same code and message.
        ws_send_text(&mut ws, r#"{"type":"query","query":"from(\"secret\")"}"#).await;
        let error_json = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let text = ws_read_text(&mut ws).await?;
                let val: serde_json::Value = serde_json::from_str(&text).ok()?;
                if val["type"] == "error" {
                    return Some(val);
                }
            }
        })
        .await
        .expect("websocket response timeout")
        .expect("websocket closed before error");
        assert_eq!(error_json["code"], "permission_denied");
        assert_eq!(
            error_json["message"],
            "permission denied for stream `secret`"
        );

        // 4. Admin is unaffected and can manage keys with stream rules.
        let (status, _, body) = send_http(
            ui_port,
            "POST",
            "/api/query",
            vec![
                ("cookie".into(), format!("liven_session={admin_session}")),
                ("content-type".into(), "application/json".into()),
            ],
            Some(r#"{"query":"from(\"secret\")"}"#),
        )
        .await;
        assert_eq!(status, 200, "admin query failed: {body}");

        let create_body = serde_json::json!({
            "key_id": "created-agent",
            "role": "write",
            "stream_rules": [{"stream": "memories-*", "capabilities": ["read", "insert"]}]
        })
        .to_string();
        let (status, _, body) = send_http(
            ui_port,
            "POST",
            "/api/system/auth/keys",
            vec![
                ("cookie".into(), format!("liven_session={admin_session}")),
                ("content-type".into(), "application/json".into()),
            ],
            Some(&create_body),
        )
        .await;
        assert_eq!(status, 200, "create key failed: {body}");
        let created: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(created["stream_rules"][0]["stream"], "memories-*");
        let created_raw = created["raw_key"].as_str().unwrap();

        // Generating an existing key ID must fail without overwriting the record.
        let duplicate_body = serde_json::json!({
            "key_id": "created-agent",
            "role": "admin",
            "stream_rules": []
        })
        .to_string();
        let (status, _, body) = send_http(
            ui_port,
            "POST",
            "/api/system/auth/keys",
            vec![
                ("cookie".into(), format!("liven_session={admin_session}")),
                ("content-type".into(), "application/json".into()),
            ],
            Some(&duplicate_body),
        )
        .await;
        assert_eq!(status, 400, "duplicate key must be rejected: {body}");
        assert!(body.contains("already exists"), "unexpected body: {body}");

        let (status, _, body) = send_http(
            ui_port,
            "GET",
            "/api/system/auth/keys",
            vec![("cookie".into(), format!("liven_session={admin_session}"))],
            None,
        )
        .await;
        assert_eq!(status, 200);
        let keys: serde_json::Value = serde_json::from_str(&body).unwrap();
        let created_key = keys
            .as_array()
            .unwrap()
            .iter()
            .find(|record| record["key_id"] == "created-agent")
            .expect("created key listed");
        assert_eq!(created_key["role"], "write");
        assert_eq!(created_key["status"], "active");
        assert_eq!(created_key["stream_rules"][0]["stream"], "memories-*");

        // A rule cannot grant a capability the role lacks.
        let bad_create = serde_json::json!({
            "key_id": "bad-rule-key",
            "role": "read-only",
            "stream_rules": [{"stream": "memories-*", "capabilities": ["read", "insert"]}]
        })
        .to_string();
        let (status, _, body) = send_http(
            ui_port,
            "POST",
            "/api/system/auth/keys",
            vec![
                ("cookie".into(), format!("liven_session={admin_session}")),
                ("content-type".into(), "application/json".into()),
            ],
            Some(&bad_create),
        )
        .await;
        assert_eq!(status, 400, "widening rule must be rejected: {body}");
        assert!(body.contains("does not have"), "unexpected body: {body}");

        // Downgrading a role so an existing rule exceeds the new role is rejected too.
        let downgrade_body = serde_json::json!({
            "key_id": "created-agent",
            "role": "read-only"
        })
        .to_string();
        let (status, _, body) = send_http(
            ui_port,
            "POST",
            "/api/system/auth/keys/role",
            vec![
                ("cookie".into(), format!("liven_session={admin_session}")),
                ("content-type".into(), "application/json".into()),
            ],
            Some(&downgrade_body),
        )
        .await;
        assert_eq!(status, 400, "downgrade exceeding rules must fail: {body}");

        let created_addr = format!("127.0.0.1:{db_port}?auth_key={created_raw}");
        let mut created_client =
            LivenClient::connect_with_auth_mode(&created_addr, "created", "auth_key")
                .await
                .expect("created client connect");
        assert!(created_client.query(r#"from("memories-1")"#).await.is_ok());
        assert!(created_client.query(r#"from("secret")"#).await.is_err());

        // 5. Live subscription is closed when the key's stream rules change.
        let listen_addr = format!("127.0.0.1:{db_port}?auth_key={AGENT_KEY}");
        let listener_client =
            LivenClient::connect_with_auth_mode(&listen_addr, "agent", "auth_key")
                .await
                .expect("listen connect");
        let mut live = listener_client.listen("memories-1").await.expect("listen");
        tokio::time::sleep(Duration::from_millis(150)).await;
        engine
            .append("memories-1", "m0", DataValue::String("hello".into()), false)
            .unwrap();
        let first = tokio::time::timeout(Duration::from_secs(3), live.next())
            .await
            .expect("live record timeout")
            .expect("stream ended")
            .expect("live record error");
        assert_eq!(first.stream_name, "memories-1");

        // Also open a WebSocket session to verify it is closed on rule change.
        let mut ws2 = ws_connect(ui_port, &agent_session).await;
        tokio::time::sleep(Duration::from_millis(150)).await;

        let update_body = serde_json::json!({
            "key_id": "agent",
            "role": "write-delete",
            "stream_rules": [{"stream": "other-*", "capabilities": ["read"]}]
        })
        .to_string();
        let (status, _, body) = send_http(
            ui_port,
            "POST",
            "/api/system/auth/keys/role",
            vec![
                ("cookie".into(), format!("liven_session={admin_session}")),
                ("content-type".into(), "application/json".into()),
            ],
            Some(&update_body),
        )
        .await;
        assert_eq!(status, 200, "update rules failed: {body}");

        let live_closed = tokio::time::timeout(Duration::from_secs(3), live.next()).await;
        match live_closed {
            Ok(None) => {}
            Ok(Some(Err(_))) => {}
            Ok(Some(Ok(rec))) => panic!("subscription kept delivering after revoke: {rec:?}"),
            Err(_) => panic!("live subscription was not closed after rules changed"),
        }

        let ws_closed = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if ws_read_text(&mut ws2).await.is_none() {
                    return true;
                }
            }
        })
        .await;
        assert_eq!(ws_closed.ok(), Some(true), "websocket was not closed");

        // The updated rules deny memories-1 and allow other-1.
        let reconnect = LivenClient::connect_with_auth_mode(&listen_addr, "agent", "auth_key")
            .await
            .expect("reconnect");
        let mut reconnect = reconnect;
        let err = reconnect
            .query(r#"from("memories-1")"#)
            .await
            .expect_err("old stream must be denied after rule update");
        assert!(
            err.to_string()
                .contains("permission denied for stream `memories-1`"),
            "{err}"
        );
        assert!(reconnect.query(r#"from("other-1")"#).await.is_ok());

        // Evicted agent session is rejected by REST.
        let (status, _, _) = send_http(
            ui_port,
            "POST",
            "/api/query",
            vec![
                ("cookie".into(), format!("liven_session={agent_session}")),
                ("content-type".into(), "application/json".into()),
            ],
            Some(r#"{"query":"from(\"other-1\")"}"#),
        )
        .await;
        assert!(
            status == 401 || status == 403,
            "stale session should be rejected, got {status}"
        );

        let _ = fs::remove_dir_all(dir.path());
    }

    fn record_keys(records: &[serde_json::Value]) -> Vec<String> {
        let mut keys: Vec<String> = records
            .iter()
            .map(|r| r["key"].as_str().unwrap_or_default().to_string())
            .collect();
        keys.sort();
        keys
    }

    async fn ws_list_streams(ui_port: u16, session: &str) -> Vec<String> {
        let mut ws = ws_connect(ui_port, session).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        ws_send_text(&mut ws, r#"{"type":"query","query":"streams()"}"#).await;
        // A follow-up query that fails in the task marks the end of the list.
        ws_send_text(&mut ws, r#"{"type":"query","query":"status()"}"#).await;
        let mut keys = Vec::new();
        let result = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let Some(text) = ws_read_text(&mut ws).await else {
                    break;
                };
                let Ok(val) = serde_json::from_str::<serde_json::Value>(&text) else {
                    continue;
                };
                match val["type"].as_str() {
                    Some("query_result") => {
                        if let Some(key) = val["data"]["key"].as_str() {
                            keys.push(key.to_string());
                        }
                    }
                    Some("error") => break,
                    _ => {}
                }
            }
        })
        .await;
        result.expect("websocket list timeout");
        keys.sort();
        keys
    }

    #[tokio::test]
    async fn stream_lists_are_filtered_on_rest_native_and_websocket() {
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
        let admin_rec = key_record("admin", "admin", ADMIN_KEY, Vec::new());
        let agent_rec = key_record(
            "agent",
            "write-delete",
            AGENT_KEY,
            normalized(&[rule("memories-*", &["read", "insert", "delete"])]),
        );
        let unrestricted_rec =
            key_record("unrestricted", "write-delete", UNRESTRICTED_KEY, Vec::new());
        for rec in [&admin_rec, &agent_rec, &unrestricted_rec] {
            engine
                .append(
                    "auth_keys",
                    &rec.key_id,
                    DataValue::String(serde_json::to_string(rec).unwrap()),
                    false,
                )
                .unwrap();
        }
        for stream in ["memories-1", "memories-2", "other-1", "secret"] {
            engine
                .append(stream, "seed", DataValue::String("v".into()), false)
                .unwrap();
        }

        let engine_clone = engine.clone();
        let config_clone = config.clone();
        tokio::spawn(async move {
            let _ = run_server(engine_clone, config_clone, true).await;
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

        let admin_session = login(ui_port, ADMIN_KEY).await;
        let agent_session = login(ui_port, AGENT_KEY).await;
        let unrestricted_session = login(ui_port, UNRESTRICTED_KEY).await;
        let all_streams = ["auth_keys", "memories-1", "memories-2", "other-1", "secret"];
        let non_admin_streams = ["memories-1", "memories-2", "other-1", "secret"];
        let restricted_streams = ["memories-1", "memories-2"];

        for (session, expected) in [
            (&agent_session, &restricted_streams[..]),
            (&unrestricted_session, &non_admin_streams[..]),
            (&admin_session, &all_streams[..]),
        ] {
            // REST /api/streams
            let (status, _, body) = send_http(
                ui_port,
                "GET",
                "/api/streams",
                vec![("cookie".into(), format!("liven_session={session}"))],
                None,
            )
            .await;
            assert_eq!(status, 200, "GET /api/streams failed: {body}");
            let mut rest_streams: Vec<String> = serde_json::from_str(&body).unwrap();
            rest_streams.sort();
            assert_eq!(rest_streams, expected);

            // REST /api/query streams()
            let (status, _, body) = send_http(
                ui_port,
                "POST",
                "/api/query",
                vec![
                    ("cookie".into(), format!("liven_session={session}")),
                    ("content-type".into(), "application/json".into()),
                ],
                Some(r#"{"query":"streams()"}"#),
            )
            .await;
            assert_eq!(status, 200, "REST streams() failed: {body}");
            let records: Vec<serde_json::Value> = serde_json::from_str(&body).unwrap();
            assert_eq!(record_keys(&records), expected);

            // WebSocket streams()
            let ws_streams = ws_list_streams(ui_port, session).await;
            assert_eq!(ws_streams, expected);
        }

        // Native TCP streams()
        for (raw_key, expected) in [
            (AGENT_KEY, &restricted_streams[..]),
            (UNRESTRICTED_KEY, &non_admin_streams[..]),
            (ADMIN_KEY, &all_streams[..]),
        ] {
            let addr = format!("127.0.0.1:{db_port}?auth_key={raw_key}");
            let mut client = LivenClient::connect_with_auth_mode(&addr, "list-test", "auth_key")
                .await
                .expect("native connect");
            let records = client.query("streams()").await.expect("native streams()");
            let mut names: Vec<String> = records
                .into_iter()
                .map(|r| match r.value {
                    DataValue::String(s) => s,
                    _ => r.key.to_string(),
                })
                .collect();
            names.sort();
            assert_eq!(names, expected);
        }

        let _ = fs::remove_dir_all(dir.path());
    }

    #[tokio::test]
    async fn auth_system_stream_is_protected_across_surfaces() {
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
        let admin_rec = key_record("admin", "admin", ADMIN_KEY, Vec::new());
        let operator_rec = key_record("operator", "write-delete", UNRESTRICTED_KEY, Vec::new());
        for rec in [&admin_rec, &operator_rec] {
            engine
                .append(
                    "auth_keys",
                    &rec.key_id,
                    DataValue::String(serde_json::to_string(rec).unwrap()),
                    false,
                )
                .unwrap();
        }
        engine
            .append("visible", "seed", DataValue::String("v".into()), false)
            .unwrap();

        let engine_clone = engine.clone();
        let config_clone = config.clone();
        tokio::spawn(async move {
            let _ = run_server(engine_clone, config_clone, true).await;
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

        let admin_session = login(ui_port, ADMIN_KEY).await;
        let operator_session = login(ui_port, UNRESTRICTED_KEY).await;

        let query_headers = |session: &str| {
            vec![
                ("cookie".to_string(), format!("liven_session={session}")),
                ("content-type".to_string(), "application/json".to_string()),
            ]
        };

        let denied_queries = [
            r#"from("auth_keys")"#.to_string(),
            r#"from("auth_keys").insert("evil", {"key_id":"evil","role":"admin","auth_key":"00","status":"active","stream_rules":[]})"#.to_string(),
            r#"from("auth_keys").insert([["evil2", {"key_id":"evil2","role":"admin"}]])"#.to_string(),
            r#"from("auth_keys").upsert("evil3", {"key_id":"evil3","role":"admin"})"#.to_string(),
            r#"from("auth_keys").update("operator", {"role":"admin"})"#.to_string(),
            r#"from("auth_keys").delete("admin")"#.to_string(),
            r#"from("auth_keys").empty()"#.to_string(),
            r#"tail("auth_keys")"#.to_string(),
        ];
        for q in &denied_queries {
            let body = serde_json::json!({ "query": q }).to_string();
            let (status, headers, resp_body) = send_http(
                ui_port,
                "POST",
                "/api/query",
                query_headers(&operator_session),
                Some(&body),
            )
            .await;
            assert_eq!(
                status, 403,
                "non-admin query must be denied: {q}; body={resp_body}"
            );
            assert!(
                headers
                    .iter()
                    .any(|(k, v)| k == "x-liven-error-code" && v == "permission_denied"),
                "{q}: missing permission_denied header: {headers:?}"
            );
        }

        // REST ingestion cannot write authentication records.
        let ingest_body = r#"[{"stream":"auth_keys","key":"evil","value":{"key_id":"evil","role":"admin","auth_key":"deadbeef","status":"active","stream_rules":[]}}]"#.to_string();
        let (status, headers, body) = send_http(
            ui_port,
            "POST",
            "/api/ingest",
            query_headers(&operator_session),
            Some(&ingest_body),
        )
        .await;
        assert_eq!(status, 403, "non-admin ingest must be denied: {body}");
        assert!(
            headers
                .iter()
                .any(|(k, v)| k == "x-liven-error-code" && v == "permission_denied"),
            "missing permission_denied header: {headers:?}"
        );
        assert!(engine.get("auth_keys", "evil").unwrap().is_none());
        assert!(engine.get("auth_keys", "admin").unwrap().is_some());
        assert!(engine.get("auth_keys", "operator").unwrap().is_some());

        // A wildcard/whole-database query must not return protected records.
        let history_body = serde_json::json!({ "query": "history()" }).to_string();
        let (status, _, body) = send_http(
            ui_port,
            "POST",
            "/api/query",
            query_headers(&operator_session),
            Some(&history_body),
        )
        .await;
        assert_eq!(status, 200, "wildcard query failed: {body}");
        let records: Vec<serde_json::Value> = serde_json::from_str(&body).unwrap();
        assert!(
            records.iter().all(|r| r["stream_name"] != "auth_keys"),
            "wildcard query exposed auth records: {body}"
        );
        assert!(
            records.iter().any(|r| r["stream_name"] == "visible"),
            "wildcard query lost allowed records: {body}"
        );

        // Admin query and key-management API remain functional.
        let admin_read = serde_json::json!({ "query": r#"from("auth_keys")"# }).to_string();
        let (status, _, body) = send_http(
            ui_port,
            "POST",
            "/api/query",
            query_headers(&admin_session),
            Some(&admin_read),
        )
        .await;
        assert_eq!(status, 200, "admin auth_keys read failed: {body}");
        let admin_records: Vec<serde_json::Value> = serde_json::from_str(&body).unwrap();
        assert!(
            admin_records.iter().any(|r| r["key"] == "admin"),
            "admin cannot read auth records: {body}"
        );
        let create_body = serde_json::json!({
            "key_id": "created-by-admin",
            "role": "read-only"
        })
        .to_string();
        let (status, _, body) = send_http(
            ui_port,
            "POST",
            "/api/system/auth/keys",
            query_headers(&admin_session),
            Some(&create_body),
        )
        .await;
        assert_eq!(status, 200, "admin key creation failed: {body}");

        // Native protocol: denial and filtered stream listing.
        let addr = format!("127.0.0.1:{db_port}?auth_key={UNRESTRICTED_KEY}");
        let mut native = LivenClient::connect_with_auth_mode(&addr, "operator", "auth_key")
            .await
            .expect("native connect");
        for q in [
            r#"from("auth_keys")"#,
            r#"from("auth_keys").insert("evil4", {"role":"admin"})"#,
            r#"from("auth_keys").delete("admin")"#,
            r#"tail("auth_keys")"#,
        ] {
            let err = native
                .query(q)
                .await
                .expect_err("native must deny auth stream");
            assert!(err.to_string().contains("permission_denied"), "{q}: {err}");
        }
        let streams: Vec<String> = native
            .query("streams()")
            .await
            .unwrap()
            .into_iter()
            .map(|r| match r.value {
                DataValue::String(s) => s,
                _ => r.key.to_string(),
            })
            .collect();
        assert!(!streams.contains(&"auth_keys".to_string()), "{streams:?}");
        assert!(streams.contains(&"visible".to_string()), "{streams:?}");

        // WebSocket: denial and filtered stream listing.
        let mut ws = ws_connect(ui_port, &operator_session).await;
        ws_send_text(&mut ws, r#"{"type":"query","query":"from(\"auth_keys\")"}"#).await;
        let error_json = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let text = ws_read_text(&mut ws).await?;
                let val: serde_json::Value = serde_json::from_str(&text).ok()?;
                if val["type"] == "error" {
                    return Some(val);
                }
            }
        })
        .await
        .expect("websocket response timeout")
        .expect("websocket closed before error");
        assert_eq!(error_json["code"], "permission_denied");
        let ws_streams = ws_list_streams(ui_port, &operator_session).await;
        assert!(
            !ws_streams.contains(&"auth_keys".to_string()),
            "{ws_streams:?}"
        );
        assert!(
            ws_streams.contains(&"visible".to_string()),
            "{ws_streams:?}"
        );

        let _ = fs::remove_dir_all(dir.path());
    }

    #[tokio::test]
    async fn websocket_tail_filters_auth_records_and_stops_after_role_downgrade() {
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
        let admin_rec = key_record("admin", "admin", ADMIN_KEY, Vec::new());
        let operator_rec = key_record("operator", "write-delete", UNRESTRICTED_KEY, Vec::new());
        for rec in [&admin_rec, &operator_rec] {
            engine
                .append(
                    "auth_keys",
                    &rec.key_id,
                    DataValue::String(serde_json::to_string(rec).unwrap()),
                    false,
                )
                .unwrap();
        }
        engine
            .append("visible", "seed", DataValue::String("v".into()), false)
            .unwrap();

        let engine_clone = engine.clone();
        let config_clone = config.clone();
        tokio::spawn(async move {
            let _ = run_server(engine_clone, config_clone, true).await;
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
        let admin_session = login(ui_port, ADMIN_KEY).await;
        let operator_session = login(ui_port, UNRESTRICTED_KEY).await;

        // Non-admin wildcard tail must not receive auth_keys records.
        let mut operator_ws = ws_connect(ui_port, &operator_session).await;
        ws_send_text(
            &mut operator_ws,
            r#"{"type":"query","query":"tail(\"*\")"}"#,
        )
        .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        engine
            .append(
                "auth_keys",
                "evil-auth",
                DataValue::String("secret".into()),
                false,
            )
            .unwrap();
        engine
            .append("visible", "live", DataValue::String("ok".into()), false)
            .unwrap();
        let operator_seen = tokio::time::timeout(Duration::from_secs(3), async {
            let mut seen = Vec::new();
            loop {
                let Some(text) = ws_read_text(&mut operator_ws).await else {
                    return seen;
                };
                let Ok(val) = serde_json::from_str::<serde_json::Value>(&text) else {
                    continue;
                };
                if val["type"] == "query_result" {
                    seen.push(val["data"]["key"].as_str().unwrap_or_default().to_string());
                    if seen.iter().any(|k| k == "live") {
                        return seen;
                    }
                }
            }
        })
        .await
        .expect("operator tail timed out");
        assert!(
            operator_seen.iter().any(|k| k == "live"),
            "operator missed allowed live record: {operator_seen:?}"
        );
        assert!(
            !operator_seen.iter().any(|k| k == "evil-auth"),
            "non-admin tail received auth record: {operator_seen:?}"
        );

        // Admin still receives auth records while admin.
        let mut admin_ws = ws_connect(ui_port, &admin_session).await;
        ws_send_text(&mut admin_ws, r#"{"type":"query","query":"tail(\"*\")"}"#).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        engine
            .append(
                "auth_keys",
                "admin-live",
                DataValue::String("x".into()),
                false,
            )
            .unwrap();
        let admin_saw_live = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let Some(text) = ws_read_text(&mut admin_ws).await else {
                    return false;
                };
                let Ok(val) = serde_json::from_str::<serde_json::Value>(&text) else {
                    continue;
                };
                if val["type"] == "query_result" && val["data"]["key"] == "admin-live" {
                    return true;
                }
            }
        })
        .await
        .expect("admin tail timed out");
        assert!(admin_saw_live, "admin did not receive auth record");

        // Downgrade the admin key; the active subscription must stop, and a
        // later auth record must not reach the downgraded connection.
        let downgraded = AuthKeyRecord {
            role: "read-only".to_string(),
            ..admin_rec.clone()
        };
        engine
            .append(
                "auth_keys",
                "admin",
                DataValue::String(serde_json::to_string(&downgraded).unwrap()),
                false,
            )
            .unwrap();
        tokio::time::sleep(Duration::from_millis(900)).await;
        engine
            .append(
                "auth_keys",
                "after-downgrade",
                DataValue::String("x".into()),
                false,
            )
            .unwrap();
        let leaked = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let Some(text) = ws_read_text(&mut admin_ws).await else {
                    return false;
                };
                let Ok(val) = serde_json::from_str::<serde_json::Value>(&text) else {
                    continue;
                };
                if val["type"] == "query_result" && val["data"]["key"] == "after-downgrade" {
                    return true;
                }
            }
        })
        .await
        .unwrap_or(false);
        assert!(!leaked, "downgraded connection kept receiving auth records");

        let _ = fs::remove_dir_all(dir.path());
    }

    #[tokio::test]
    async fn backup_restore_endpoint_is_admin_only_and_creates_new_directory() {
        let dir = tempfile::tempdir().unwrap();
        let backups = tempfile::tempdir().unwrap();
        let out = tempfile::tempdir().unwrap();
        let db_port = free_port();
        let ui_port = loop {
            let p = free_port();
            if p != db_port {
                break p;
            }
        };
        let config = config_for(dir.path(), db_port, ui_port);
        let engine = Arc::new(
            liven::storage::StorageOptions::new(dir.path())
                .segment_size(1024 * 1024)
                .backup_root(backups.path())
                .open()
                .unwrap(),
        );
        let admin_rec = key_record("admin", "admin", ADMIN_KEY, Vec::new());
        let agent_rec = key_record("agent", "read-only", AGENT_KEY, Vec::new());
        for rec in [&admin_rec, &agent_rec] {
            engine
                .append(
                    "auth_keys",
                    &rec.key_id,
                    DataValue::String(serde_json::to_string(rec).unwrap()),
                    false,
                )
                .unwrap();
        }
        engine
            .append("events", "seed", DataValue::String("value".into()), false)
            .unwrap();
        let backup = engine.backup_named("nightly").unwrap();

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

        let admin_session = login(ui_port, ADMIN_KEY).await;
        let agent_session = login(ui_port, AGENT_KEY).await;
        let dest = out.path().join("restored-db");
        let body = serde_json::json!({
            "name": "nightly",
            "backup_id": backup.backup_id,
            "target": dest.to_string_lossy(),
        })
        .to_string();

        let (status, _, response) = send_http(
            ui_port,
            "POST",
            "/api/system/backups/restore",
            vec![
                ("cookie".into(), format!("liven_session={agent_session}")),
                ("content-type".into(), "application/json".into()),
            ],
            Some(&body),
        )
        .await;
        assert_eq!(status, 403, "non-admin restore must be denied: {response}");
        assert!(!dest.exists());

        let (status, _, response) = send_http(
            ui_port,
            "POST",
            "/api/system/backups/restore",
            vec![
                ("cookie".into(), format!("liven_session={admin_session}")),
                ("content-type".into(), "application/json".into()),
            ],
            Some(&body),
        )
        .await;
        assert_eq!(status, 200, "admin restore failed: {response}");
        let report: serde_json::Value = serde_json::from_str(&response).unwrap();
        assert_eq!(report["backup_id"], backup.backup_id);
        assert_eq!(report["cut_seq"], backup.cut_seq);
        assert!(dest.is_dir(), "restored directory should exist");
        let restored = StorageEngine::new(&dest, 1024 * 1024).unwrap();
        assert!(restored.get("events", "seed").unwrap().is_some());

        // Restoring over an existing destination is refused.
        let (status, _, response) = send_http(
            ui_port,
            "POST",
            "/api/system/backups/restore",
            vec![
                ("cookie".into(), format!("liven_session={admin_session}")),
                ("content-type".into(), "application/json".into()),
            ],
            Some(&body),
        )
        .await;
        assert_eq!(status, 400, "existing destination must fail: {response}");
    }
}
