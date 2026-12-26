#![cfg(feature = "full")]

use liven::config::{AppConfig, AuthKeyConfig};
use liven::executor::execute_query;
use liven::parser::parse_query;
use liven::server::{AuthKeyRecord, run_server};
use liven::storage::StorageEngine;
use liven::types::DataValue;
use serde_json::{Value, json};
use std::{net::TcpListener, process::Stdio, sync::Arc, time::Duration};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::TcpStream;
use tokio::process::{Child, ChildStdout, Command};
use tokio::time::{sleep, timeout};

const KEY: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const READER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const WAIT: Duration = Duration::from_secs(10);

#[tokio::test]
async fn requires_explicit_local_connection_and_secret() {
    for (address, key) in [
        (None, Some(KEY)),
        (Some("127.0.0.1:43121"), None),
        (Some("192.0.2.1:43121"), Some(KEY)),
    ] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_liven"));
        command
            .arg("mcp")
            .env_remove("LIVEN_MCP_KEY")
            .env_remove("LIVEN_MCP_ADDR");
        if let Some(address) = address {
            command.env("LIVEN_MCP_ADDR", address);
        }
        if let Some(key) = key {
            command.env("LIVEN_MCP_KEY", key);
        }
        let output = command.output().await.unwrap();
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains("LIVEN_MCP_") && !error.contains(KEY));
    }
}

fn port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct Server {
    task: tokio::task::JoinHandle<()>,
    _dir: tempfile::TempDir,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn server(port: u16, marker: &str) -> Server {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), 1 << 20).unwrap());
    let mut cfg = AppConfig::from_embedded(dir.path().to_str().unwrap(), 32, 16, 16, 64, 4096);
    cfg.server.environment = "test".into();
    cfg.server.host = "127.0.0.1".into();
    cfg.server.db_port = port;
    cfg.server.webui_port = 0;
    cfg.security.mode = "auth_key".into();
    cfg.security.encryption.mode = "off".into();
    cfg.security.auth_key = Some(AuthKeyConfig {
        system_stream: "auth_keys".into(),
        allow_local_auto_generation: false,
    });
    cfg.security.master_key = Some(KEY.into());
    for (id, role, raw) in [("admin", "admin", KEY), ("reader", "read-only", READER)] {
        let record = AuthKeyRecord {
            key_id: id.into(),
            role: role.into(),
            status: "active".into(),
            auth_key: blake3::hash(raw.as_bytes()).to_hex().to_string(),
            allowed_tags: vec![],
            stream_rules: if raw == READER {
                vec![liven::security::StreamRule {
                    stream: "events".into(),
                    capabilities: vec!["read".into()],
                }]
            } else {
                vec![]
            },
        };
        let value = DataValue::String(serde_json::to_string(&record).unwrap());
        engine.append("auth_keys", id, value, false).unwrap();
    }
    engine
        .append("events", "one", DataValue::String(marker.into()), false)
        .unwrap();
    let tenant = engine.namespace(&["tenant"]);
    for stream in ["events", "hidden_stream"] {
        tenant
            .insert(stream, "one", DataValue::String("hidden_value".into()))
            .unwrap();
    }
    for seed in [
        r#"from("memories").remember({"id":"m1","text":"window seat","embedding":[1,0,0],"metadata":{"user":"alice"}})"#,
        r#"from("memories").remember({"id":"m2","text":"aisle seat","embedding":[0,1,0],"metadata":{"user":"bob"}})"#,
    ] {
        execute_query(&engine, &parse_query(seed).unwrap()).unwrap();
    }
    let task = tokio::spawn(async move {
        run_server(engine, cfg, true).await.unwrap();
    });
    let server = Server { task, _dir: dir };
    timeout(WAIT, async {
        while TcpStream::connect(("127.0.0.1", port)).await.is_err() {
            assert!(!server.task.is_finished(), "server exited during startup");
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("server startup timed out");
    server
}

struct Mcp {
    child: Child,
    lines: Lines<BufReader<ChildStdout>>,
    id: u64,
}

impl Mcp {
    async fn start(port: u16, key: &str) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_liven"))
            .arg("mcp")
            .env("LIVEN_MCP_ADDR", format!("127.0.0.1:{port}"))
            .env("LIVEN_MCP_KEY", key)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut mcp = Self {
            child,
            lines,
            id: 0,
        };
        let init = mcp
            .rpc(
                "initialize",
                json!({
                    "protocolVersion":"2024-11-05", "capabilities":{},
                    "clientInfo":{"name":"integration-test","version":"1"}
                }),
            )
            .await;
        assert!(
            init["result"]["capabilities"]["tools"].is_object(),
            "{init}"
        );
        mcp.send(r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#)
            .await;
        mcp
    }

    async fn send(&mut self, line: &str) {
        let stdin = self.child.stdin.as_mut().unwrap();
        stdin
            .write_all(format!("{line}\n").as_bytes())
            .await
            .unwrap();
    }

    async fn recv(&mut self) -> Value {
        let line = timeout(WAIT, self.lines.next_line())
            .await
            .expect("MCP timeout")
            .unwrap()
            .expect("MCP closed stdout");
        let reply: Value = serde_json::from_str(&line).expect("expected JSON line");
        assert_eq!(reply["jsonrpc"], "2.0");
        reply
    }

    async fn rpc(&mut self, method: &str, params: Value) -> Value {
        self.id += 1;
        let request = json!({"jsonrpc":"2.0","id":self.id,"method":method,"params":params});
        self.send(&request.to_string()).await;
        let reply = self.recv().await;
        assert_eq!(reply["id"], self.id, "{reply}");
        reply
    }

    async fn call(&mut self, name: &str, args: Value) -> Value {
        self.rpc("tools/call", json!({"name":name,"arguments":args}))
            .await
    }

    async fn success(&mut self, name: &str, args: Value) -> String {
        let reply = self.call(name, args).await;
        let result = &reply["result"];
        assert!(
            reply.get("error").is_none() && result["isError"] != true,
            "{name}: {reply}"
        );
        let content = &result["content"];
        assert!(
            content.as_array().is_some_and(|a| !a.is_empty()),
            "{name}: {reply}"
        );
        content.to_string()
    }

    async fn failure(&mut self, name: &str, args: Value) {
        let reply = self.call(name, args).await;
        assert!(
            reply["error"].is_object() || reply["result"]["isError"] == true,
            "{name}: {reply}"
        );
    }
}

#[tokio::test]
async fn discovery_offline_and_retry_on_same_process() {
    let p = port();
    let mut mcp = Mcp::start(p, KEY).await;
    let reply = mcp.rpc("tools/list", json!({})).await;
    let tools = reply["result"]["tools"].as_array().unwrap();
    for name in [
        "list_streams",
        "health",
        "query",
        "get_record",
        "history",
        "recall",
    ] {
        let tool = tools
            .iter()
            .find(|t| t["name"] == name)
            .unwrap_or_else(|| panic!("missing {name}"));
        let schema = &tool["inputSchema"];
        assert_eq!(schema["type"], "object");
        if name == "recall" {
            assert!(schema["properties"]["predicate"].is_object());
            assert!(
                !schema["required"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|field| field == "predicate")
            );
        }
    }
    mcp.failure("health", json!({})).await;
    let _server = server(p, "online").await;
    mcp.success("health", json!({})).await;
}

#[tokio::test]
async fn authenticated_reads_stay_in_default_namespace() {
    let p = port();
    let _server = server(p, "visible_value").await;
    let mut mcp = Mcp::start(p, KEY).await;
    for (name, args, expected) in [
        ("list_streams", json!({}), "events"),
        (
            "query",
            json!({"query":r#"from("events") | limit(10)"#}),
            "visible_value",
        ),
        (
            "get_record",
            json!({"stream":"events","key":"one"}),
            "visible_value",
        ),
        (
            "history",
            json!({"stream":"events","limit":10}),
            "visible_value",
        ),
        (
            "recall",
            json!({"stream":"memories","vector":[1,0,0],"limit":1}),
            "window seat",
        ),
    ] {
        let output = mcp.success(name, args).await;
        assert!(
            output.contains(expected) && !output.contains("hidden_"),
            "{name}: {output}"
        );
    }
}

#[tokio::test]
async fn filtered_recall_respects_predicate_pipeline_boundary_and_stream_acl() {
    let p = port();
    let _server = server(p, "allowed").await;
    let mut admin = Mcp::start(p, KEY).await;
    let mut reader = Mcp::start(p, READER).await;
    for (name, args) in [
        (
            "recall",
            json!({"stream":"memories","vector":[1,0,0],"limit":1,
                   "predicate":r#"metadata.user == "bob""#}),
        ),
        (
            "query",
            json!({"query":r#"from("memories") | recall([1,0,0], 1, metadata.user == "bob")"#}),
        ),
    ] {
        let output = admin.success(name, args.clone()).await;
        assert!(
            output.contains("aisle seat") && !output.contains("window seat"),
            "{output}"
        );
        reader.failure(name, args).await;
    }

    // The generic tool may intentionally use another read-only stage;
    // the dedicated recall tool must reject it when smuggled into the predicate.
    let output = admin
        .success(
            "query",
            json!({"query":r#"from("memories") | recall([1,0,0], 1, metadata.user == "bob") | limit(1)"#}),
        )
        .await;
    assert!(output.contains("aisle seat"), "{output}");
    admin
        .failure(
            "recall",
            json!({"stream":"memories","vector":[1,0,0],"limit":1,
                   "predicate":r#"metadata.user == "bob") | limit(1"#}),
        )
        .await;
}

#[tokio::test]
async fn invalid_key_and_reader_restrictions() {
    let p = port();
    let _server = server(p, "allowed").await;
    let read = json!({"stream":"events","key":"one"});
    Mcp::start(p, &"c".repeat(64))
        .await
        .failure("get_record", read.clone())
        .await;
    let mut reader = Mcp::start(p, READER).await;
    assert!(reader.success("get_record", read).await.contains("allowed"));
    let streams = reader.success("list_streams", json!({})).await;
    assert!(
        streams.contains("events")
            && !streams.contains("auth_keys")
            && !streams.contains("memories")
    );
    reader
        .failure("get_record", json!({"stream":"memories","key":"m1"}))
        .await;
    reader
        .failure("query", json!({"query":r#"from("events").delete("one")"#}))
        .await;
    reader
        .failure("query", json!({"query":r#"from("auth_keys")"#}))
        .await;
    reader
        .failure("get_record", json!({"stream":"auth_keys","key":"admin"}))
        .await;
    reader
        .failure("history", json!({"stream":"auth_keys","limit":1}))
        .await;
}

#[tokio::test]
async fn independent_instances() {
    let a = port();
    let _first = server(a, "first_value").await;
    let b = port();
    let _second = server(b, "second_value").await;
    let mut first = Mcp::start(a, KEY).await;
    let mut second = Mcp::start(b, KEY).await;
    for (mcp, own, other) in [
        (&mut first, "first_value", "second_value"),
        (&mut second, "second_value", "first_value"),
    ] {
        let output = mcp
            .success("get_record", json!({"stream":"events","key":"one"}))
            .await;
        assert!(output.contains(own) && !output.contains(other), "{output}");
    }
}

#[tokio::test]
async fn cancellation_closes_pending_query_and_oversized_frames_fail_closed() {
    use futures_util::{SinkExt, StreamExt};
    use liven::codec::{LivenCodec, LivenFrame};
    use tokio_util::codec::Framed;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut mcp = Mcp::start(listener.local_addr().unwrap().port(), KEY).await;
    timeout(WAIT, async {
        for id in 2..=4 {
            let request = json!({"jsonrpc":"2.0","id":id,"method":"tools/call","params":{"name":"health","arguments":{}}});
            mcp.send(&request.to_string()).await;
            let mut probe = Framed::new(listener.accept().await.unwrap().0, LivenCodec::new(false));
            assert!(matches!(probe.next().await, Some(Ok(LivenFrame::Query(_)))));
            if id == 2 {
                // A server accepting unauthenticated reads must never receive the key.
                probe.send(LivenFrame::Records(vec![])).await.unwrap();
            } else {
                probe.send(LivenFrame::Err("auth_required: login".into())).await.unwrap();
                let mut socket = Framed::new(listener.accept().await.unwrap().0, LivenCodec::new(false));
                assert!(matches!(socket.next().await, Some(Ok(LivenFrame::Connect { .. }))));
                socket.send(LivenFrame::Ok).await.unwrap();
                assert!(matches!(socket.next().await, Some(Ok(LivenFrame::Query(_)))));
                if id == 4 {
                    mcp.send(r#"{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":4}}"#).await;
                    assert!(socket.next().await.is_none());
                    break;
                }
                // Declare 1 MiB + 1 without sending the body. Rejection must be immediate.
                socket.get_mut().write_all(&[1,0,16,0,1]).await.unwrap();
                assert!(socket.next().await.is_none());
            }
            let reply = mcp.recv().await;
            assert_eq!(reply["id"], id);
            assert_eq!(reply["result"]["isError"], true);
            assert!(!reply.to_string().contains(KEY));
        }
    }).await.unwrap();
}

#[tokio::test]
async fn malformed_requests_do_not_break_stdio() {
    let p = port();
    let _server = server(p, "ready").await;
    let mut mcp = Mcp::start(p, KEY).await;
    mcp.send("{broken").await;
    // rmcp ignores unparsable lines without a request ID.
    mcp.success("health", json!({})).await;
    mcp.failure("query", json!({"query":"x".repeat(70_000)}))
        .await;
    mcp.failure("unknown", json!({})).await;
    mcp.failure("get_record", json!({"stream":"events"})).await;
    mcp.failure(
        "recall",
        json!({"stream":"memories","vector":"bad","limit":1}),
    )
    .await;
    mcp.success("health", json!({})).await;
}
