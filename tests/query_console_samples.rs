//! Sample data covering every Query Console / Query Guide use case.
//!
//! Sample data covers every query command in `ui/src/constants/queryGuide.ts`,
//! including the vector guide (`vector_filter`, `vector_search`, native
//! vectors and document embeddings), memory commands, live pipelines and
//! relationship queries.
//!
//! `populates_query_console_sample_data` pushes the same sample data into the
//! running server when one is listening on `127.0.0.1:43120` (so the dashboard
//! shows it immediately), or writes it into `LIVEN_DATA_DIR` / `./data` when
//! the server is stopped.

use liven::executor::execute_query;
use liven::parser::parse_query;
use liven::storage::{StorageEngine, StorageOptions};
use liven::types::{DataValue, Record, json_to_datavalue};

fn run(engine: &StorageEngine, query: &str) -> Vec<Record> {
    let parsed = parse_query(query).unwrap_or_else(|e| panic!("parse `{query}`: {e}"));
    execute_query(engine, &parsed).unwrap_or_else(|e| panic!("execute `{query}`: {e}"))
}

/// Destination for the sample data: an isolated engine in tests, or the live
/// server's HTTP API when the dashboard is running.
trait SampleSink {
    fn append_json(&mut self, stream: &str, key: &str, value: serde_json::Value);
    fn append_vector(&mut self, stream: &str, key: &str, vector: Vec<i8>);
    fn query(&mut self, query: &str);
    fn flush(&mut self);
}

struct EngineSink<'a> {
    engine: &'a StorageEngine,
}

impl SampleSink for EngineSink<'_> {
    fn append_json(&mut self, stream: &str, key: &str, value: serde_json::Value) {
        self.engine
            .append(stream, key, json_to_datavalue(value), false)
            .unwrap_or_else(|e| panic!("append {stream}/{key}: {e}"));
    }

    fn append_vector(&mut self, stream: &str, key: &str, vector: Vec<i8>) {
        self.engine
            .append(stream, key, DataValue::Vector(vector), false)
            .unwrap_or_else(|e| panic!("append {stream}/{key}: {e}"));
    }

    fn query(&mut self, query: &str) {
        let _ = run(self.engine, query);
    }

    fn flush(&mut self) {}
}

fn append_json(engine: &mut dyn SampleSink, stream: &str, key: &str, value: serde_json::Value) {
    engine.append_json(stream, key, value);
}

fn http_post_json(
    addr: &str,
    path: &str,
    session: Option<&str>,
    json_payload: &str,
) -> Result<String, String> {
    use std::io::{Read, Write};
    use std::net::TcpStream;
    use std::time::Duration;

    let mut stream = TcpStream::connect(addr).map_err(|e| format!("connection failed: {e}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .map_err(|e| e.to_string())?;
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
        .map_err(|e| e.to_string())?;

    let cookie = session
        .map(|value| format!("Cookie: liven_session={value}\r\n"))
        .unwrap_or_default();
    let request = format!(
        "POST {path} HTTP/1.1\r\n\
         Host: {addr}\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\
         {cookie}\r\n\
         {json_payload}",
        json_payload.len()
    );

    stream
        .write_all(request.as_bytes())
        .map_err(|e| format!("write failed: {e}"))?;
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .map_err(|e| format!("read failed: {e}"))?;
    Ok(response)
}

fn post_http_json(
    addr: &str,
    path: &str,
    session: Option<&str>,
    json_payload: &str,
) -> Result<(), String> {
    let response = http_post_json(addr, path, session, json_payload)?;
    let status_line = response.lines().next().unwrap_or("");
    if status_line.contains(" 200") {
        Ok(())
    } else {
        Err(format!("server returned: {response}"))
    }
}

fn login_session(addr: &str, key: &str) -> Result<String, String> {
    let payload = serde_json::json!({ "token": key }).to_string();
    let response = http_post_json(addr, "/api/system/auth/login", None, &payload)?;
    if !response.lines().next().unwrap_or("").contains(" 200") {
        return Err(format!("login rejected: {response}"));
    }
    for line in response.lines() {
        let Some(rest) = line
            .strip_prefix("set-cookie: ")
            .or_else(|| line.strip_prefix("Set-Cookie: "))
        else {
            continue;
        };
        if let Some(value) = rest
            .split(';')
            .next()
            .and_then(|c| c.trim().strip_prefix("liven_session="))
        {
            return Ok(value.to_string());
        }
    }
    Err("login succeeded but no liven_session cookie was returned".to_string())
}

fn admin_key(data_dir: &std::path::Path) -> Option<String> {
    if let Ok(key) = std::env::var("LIVEN_SECURITY_MASTER_KEY") {
        let key = key.trim().to_string();
        if !key.is_empty() {
            return Some(key);
        }
    }
    for candidate in [
        data_dir.join("liven.key"),
        std::path::PathBuf::from("./liven.key"),
    ] {
        if let Ok(content) = std::fs::read_to_string(&candidate) {
            let key = content.trim().to_string();
            if !key.is_empty() {
                return Some(key);
            }
        }
    }
    None
}

fn live_http_addr() -> Option<String> {
    use std::net::{TcpStream, ToSocketAddrs};
    use std::time::Duration;

    let addr = "127.0.0.1:43120";
    let mut addrs = addr.to_socket_addrs().ok()?;
    let sock = addrs.next()?;
    if TcpStream::connect_timeout(&sock, Duration::from_millis(300)).is_ok() {
        Some(addr.to_string())
    } else {
        None
    }
}

struct HttpSink {
    addr: String,
    session: Option<String>,
    batch: Vec<serde_json::Value>,
}

impl HttpSink {
    fn new(addr: String, session: Option<String>) -> Self {
        Self {
            addr,
            session,
            batch: Vec::new(),
        }
    }

    fn flush_batch(&mut self) {
        if self.batch.is_empty() {
            return;
        }
        let payload = serde_json::to_string(&self.batch).expect("serialize ingest batch");
        post_http_json(&self.addr, "/api/ingest", self.session.as_deref(), &payload)
            .unwrap_or_else(|e| panic!("push sample batch to live server: {e}"));
        self.batch.clear();
    }
}

impl SampleSink for HttpSink {
    fn append_json(&mut self, stream: &str, key: &str, value: serde_json::Value) {
        self.batch.push(serde_json::json!({
            "stream": stream,
            "key": key,
            "value": value,
        }));
    }

    fn append_vector(&mut self, stream: &str, key: &str, vector: Vec<i8>) {
        self.append_json(stream, key, serde_json::json!({ "$vec": vector }));
    }

    fn query(&mut self, query: &str) {
        self.flush_batch();
        let payload = serde_json::json!({ "query": query }).to_string();
        post_http_json(&self.addr, "/api/query", self.session.as_deref(), &payload)
            .unwrap_or_else(|e| panic!("run `{query}` against live server: {e}"));
    }

    fn flush(&mut self) {
        self.flush_batch();
    }
}

fn data_value_json(value: &DataValue) -> serde_json::Value {
    match value {
        DataValue::Null => serde_json::Value::Null,
        DataValue::Bool(b) => serde_json::json!(b),
        DataValue::Int(i) => serde_json::json!(i),
        DataValue::UInt(u) => serde_json::json!(u),
        DataValue::Float(f) => serde_json::json!(f.into_inner()),
        DataValue::String(s) => serde_json::from_str(s).unwrap_or_else(|_| serde_json::json!(s)),
        DataValue::Array(items) => {
            serde_json::Value::Array(items.iter().map(data_value_json).collect())
        }
        DataValue::Object(map) => serde_json::Value::Object(
            map.iter()
                .map(|(k, v)| (k.clone(), data_value_json(v)))
                .collect(),
        ),
        DataValue::Vector(vector) => serde_json::json!(vector),
        DataValue::Binary(bytes) => serde_json::json!(bytes),
    }
}

fn value_json(record: &Record) -> serde_json::Value {
    data_value_json(&record.value)
}

fn open_sample_db() -> (tempfile::TempDir, tempfile::TempDir, StorageEngine) {
    let data = tempfile::Builder::new()
        .prefix("liven_query_console_data_")
        .tempdir()
        .expect("data tempdir");
    let backups = tempfile::Builder::new()
        .prefix("liven_query_console_backups_")
        .tempdir()
        .expect("backup tempdir");
    let engine = StorageOptions::new(data.path())
        .segment_size(1024 * 1024)
        .backup_root(backups.path())
        .open()
        .expect("open sample database");
    let mut sink = EngineSink { engine: &engine };
    seed_query_console_samples(&mut sink);
    sink.flush();
    (data, backups, engine)
}

/// Seeds records for every sample query in the Query Console guide.
fn seed_query_console_samples(engine: &mut dyn SampleSink) {
    // users — get, in-filter, map, not/status, startsWith key, count, page(2, 50),
    // updates and deletes. 120 records so page(2, 50) has a full second page.
    for i in 1..=120usize {
        let key = format!("user_{i:03}");
        let status = match i % 10 {
            0 => "inactive",
            1 => "deleted",
            _ => "active",
        };
        let tier = ["free", "silver", "gold", "platinum"][i % 4];
        append_json(
            engine,
            "users",
            &key,
            serde_json::json!({
                "user_id": key,
                "name": format!("User {i}"),
                "full_name": format!("User {i}"),
                "email": format!("user{i}@example.com"),
                "status": status,
                "tier": tier,
            }),
        );
    }

    // logs — limit, contains, chained filters, window aggregation, update/empty.
    for i in 0..12usize {
        let status = match i % 4 {
            0 => "error",
            1 => "warn",
            _ => "info",
        };
        let message = if i % 3 == 0 {
            format!("error: upstream request {i} failed")
        } else {
            format!("connection event {i} handled")
        };
        append_json(
            engine,
            "logs",
            &format!("log_{i:03}"),
            serde_json::json!({
                "status": status,
                "level": status,
                "message": message,
                "latency_ms": 10 + (i * 7) % 90,
                "timestamp": 1_700_000_000_000i64 + (i as i64 * 1_000),
            }),
        );
    }

    // customers — enrich target for orders via customer_id (key == customer_id).
    for i in 1..=25usize {
        let key = format!("cust_{i:03}");
        let tier = ["free", "silver", "gold", "platinum"][i % 4];
        let country = ["US", "UK", "CA", "DE", "JP", "AU"][i % 6];
        append_json(
            engine,
            "customers",
            &key,
            serde_json::json!({
                "customer_id": key,
                "full_name": format!("Customer {i}"),
                "email": format!("cust{i}@example.com"),
                "tier": tier,
                "country": country,
                "lifetime_value": (i as f64 * 15.7).round() / 10.0,
                "signup_ts": 2_000 + i * 500,
            }),
        );
    }

    // orders — amount/status/timestamp filters, between, group, sort, update,
    // enrich(customers), and chain(orders -> shipments -> deliveries).
    for i in 1..=30usize {
        let key = format!("order_{i:03}");
        let amount = ((i as f64 * 37.7) % 490.0 + 10.0).round() / 1.0;
        let status = match i % 3 {
            0 => "completed",
            1 => "pending",
            _ => "failed",
        };
        let customer = format!("cust_{:03}", ((i - 1) % 25) + 1);
        append_json(
            engine,
            "orders",
            &key,
            serde_json::json!({
                "order_id": key,
                "user_id": format!("user_{:03}", ((i - 1) % 20) + 1),
                "customer_id": customer,
                "amount": amount,
                "total": amount,
                "currency": "USD",
                "items": (i % 5) + 1,
                "status": status,
                "timestamp": 1_700_000_000_000i64 + (i as i64 * 1_000),
            }),
        );

        let shipment_id = format!("ship_{i:03}");
        let carrier = ["FedEx", "UPS", "USPS", "DHL"][i % 4];
        append_json(
            engine,
            "shipments",
            &key, // keyed by order_id so chain("shipments", "order_id") matches
            serde_json::json!({
                "shipment_id": shipment_id,
                "order_id": key,
                "carrier": carrier,
                "status": if i <= 20 { "delivered" } else { "in_transit" },
                "timestamp": 1_700_000_000_000i64 + (i as i64 * 1_000) + 5_000,
            }),
        );
        append_json(
            engine,
            "deliveries",
            &shipment_id, // keyed by shipment_id so the second chain hop matches
            serde_json::json!({
                "delivery_id": format!("del_{i:03}"),
                "shipment_id": shipment_id,
                "signed_by": format!("Customer {i}"),
                "status": "delivered",
                "timestamp": 1_700_000_000_000i64 + (i as i64 * 1_000) + 15_000,
            }),
        );
    }

    // files — endsWith(".log").
    for i in 1..=8usize {
        let ext = if i % 2 == 0 { ".log" } else { ".txt" };
        append_json(
            engine,
            "files",
            &format!("file_{i:03}"),
            serde_json::json!({
                "name": format!("service-{i}{ext}"),
                "size_bytes": i * 1024,
            }),
        );
    }

    // events — distinct(type), page(cursor(...)), timestamp filter, insert/delete.
    // Keys sort after the cursor sample value.
    for i in 0..60usize {
        let event_type = ["click", "pageview", "purchase"][i % 3];
        append_json(
            engine,
            "events",
            &format!("2026-05-30T12:00:{i:02}Z"),
            serde_json::json!({
                "type": event_type,
                "user_id": format!("user_{:03}", (i % 120) + 1),
                "timestamp": 1_717_068_000_000i64 + (i as i64 * 1_000),
            }),
        );
    }

    // sensors — timestamp between sample (queries execute even when the old
    // 2023 window has no rows).
    for i in 1..=6usize {
        append_json(
            engine,
            "sensors",
            &format!("sensor_{i:03}"),
            serde_json::json!({
                "device_id": format!("device_{i}"),
                "temperature_c": 20.0 + i as f64,
                "humidity_pct": 40.0 + (i as f64 * 3.0),
                "status": "normal",
                "timestamp": 1_717_068_000_000i64 + (i as i64 * 1_000),
            }),
        );
    }

    // embeddings — native int8 vector records for vector_filter / vector listen.
    let embeddings: [(&str, Vec<i8>); 5] = [
        ("doc_001", vec![10, -20, 30]),
        ("doc_002", vec![12, -45, 98]),
        ("doc_003", vec![1, 2, 3]),
        ("doc_004", vec![2, 4, 6]),
        ("doc_005", vec![-12, 45, -98]),
    ];
    for (key, vector) in embeddings {
        engine.append_vector("embeddings", key, vector);
    }

    // documents — structured text + int8 embedding payload for vector_filter
    // and vector_search on a nested field.
    let documents: [(&str, &str, [i64; 3]); 5] = [
        ("doc_001", "Hello LIVEN", [12, -45, 98]),
        ("doc_002", "Vector search guide", [10, -20, 30]),
        ("doc_003", "Small embedding", [1, 2, 3]),
        ("doc_004", "Similar small embedding", [2, 4, 6]),
        ("doc_005", "Opposite embedding", [-12, 45, -98]),
    ];
    for (key, text, embedding) in documents {
        append_json(
            engine,
            "documents",
            key,
            serde_json::json!({
                "text": text,
                "embedding": embedding,
            }),
        );
    }

    // transactions / logins — correlate by shared user_id within the time window.
    for i in 1..=12usize {
        let user_id = format!("user_{:03}", (i % 6) + 1);
        let amount = if i == 1 {
            1_500.0
        } else if i % 2 == 0 {
            250.0
        } else {
            45.0
        };
        let merchant = ["Amazon", "Netflix", "Apple", "Uber"][i % 4];
        append_json(
            engine,
            "transactions",
            &format!("tx_{i:03}"),
            serde_json::json!({
                "transaction_id": format!("tx_{i:03}"),
                "user_id": user_id,
                "amount": amount,
                "currency": "USD",
                "merchant": merchant,
                "status": if i % 5 == 0 { "pending" } else { "completed" },
                "timestamp": 1_700_000_000_000i64 + (i as i64 * 1_000),
            }),
        );
        let device = ["iPhone 15", "MacBook Pro", "Pixel 9"][i % 3];
        append_json(
            engine,
            "logins",
            &format!("login_{i:03}"),
            serde_json::json!({
                "login_id": format!("login_{i:03}"),
                "user_id": user_id,
                "ip": format!("10.0.0.{i}"),
                "device": device,
                "status": if i % 7 == 0 { "failed" } else { "success" },
                "timestamp": 1_700_000_000_000i64 + (i as i64 * 1_000) + 200,
            }),
        );
    }

    // telemetry — sequence(cpu_spike -> memory_leak) within 30s.
    for batch in 0..5usize {
        let device = format!("server_{:02}", batch + 1);
        append_json(
            engine,
            "telemetry",
            &format!("tel_{batch}_spike"),
            serde_json::json!({
                "device_id": device,
                "event": "cpu_spike",
                "cpu_pct": 97.0,
                "mem_pct": 72.0,
            }),
        );
        append_json(
            engine,
            "telemetry",
            &format!("tel_{batch}_leak"),
            serde_json::json!({
                "device_id": device,
                "event": "memory_leak",
                "cpu_pct": 65.0,
                "mem_pct": 94.0,
            }),
        );
    }

    // auth — sequence of three login_fail within 60s.
    for batch in 0..5usize {
        let user_id = format!("user_{:03}", batch + 1);
        for step in 1..=3 {
            append_json(
                engine,
                "auth",
                &format!("auth_{batch}_fail{step}"),
                serde_json::json!({
                    "user_id": user_id,
                    "action": "login_fail",
                    "reason": "wrong_password",
                    "ip": format!("10.0.1.{}", batch + 10),
                }),
            );
        }
        append_json(
            engine,
            "auth",
            &format!("auth_{batch}_success"),
            serde_json::json!({
                "user_id": user_id,
                "action": "login_success",
                "ip": format!("10.0.1.{}", batch + 10),
            }),
        );
    }

    // prompts -> responses -> memory — single-hop and multi-hop chain samples.
    for i in 1..=10usize {
        let prompt_key = format!("prompt_{i:03}");
        let response_id = format!("response_{i:03}");
        let response_key = prompt_key.clone(); // key = prompt_id for chain hop 1
        append_json(
            engine,
            "prompts",
            &prompt_key,
            serde_json::json!({
                "prompt_id": prompt_key,
                "user_id": format!("user_{:03}", ((i - 1) % 20) + 1),
                "text": format!("Sample prompt {i}"),
                "tokens": 50 + i * 13,
                "timestamp": 1_700_000_000_000i64 + (i as i64 * 1_000),
            }),
        );
        let model = ["gpt-4o", "claude-3.5-sonnet", "gemini-2.0-pro"][i % 3];
        append_json(
            engine,
            "responses",
            &response_key,
            serde_json::json!({
                "response_id": response_id,
                "prompt_id": prompt_key,
                "model": model,
                "text": format!("Response to prompt {i}"),
                "tokens": 100 + i * 17,
                "latency_ms": 200 + i * 11,
            }),
        );
        append_json(
            engine,
            "memory",
            &response_id, // key = response_id for chain hop 2
            serde_json::json!({
                "memory_id": format!("memory_{i:03}"),
                "response_id": response_id,
                "summary": format!("Embedding summary for prompt {i}"),
                "vector_dim": 768,
                "ttl_days": 30,
            }),
        );
    }

    // products — computed update sample selects price < 10.
    for (i, price) in [5.99, 45.0, 9.99, 15.5, 7.25, 22.0].into_iter().enumerate() {
        append_json(
            engine,
            "products",
            &format!("prod_{:03}", 101 + i),
            serde_json::json!({
                "name": format!("product-{}", 101 + i),
                "price": price,
            }),
        );
    }

    // inventory — bulk upsert sample.
    for (key, qty) in [("SKU-001", 100), ("SKU-002", 40)] {
        append_json(engine, "inventory", key, serde_json::json!({ "qty": qty }));
    }

    // old_metrics_2025 — drop sample.
    for i in 1..=3usize {
        append_json(
            engine,
            "old_metrics_2025",
            &format!("metric_{i}"),
            serde_json::json!({ "cpu": 10 + i, "disk": 40 + i }),
        );
    }

    // memories — remember/recall/recall+filter/history/forget samples. All
    // embeddings share 3 dimensions; m1 and m2 belong to metadata.user u_123.
    let memories = [
        ("m1", "prefers email", [0.12, -0.4, 0.33], "u_123"),
        (
            "m2",
            "prefers weekly summaries",
            [0.11, -0.39, 0.34],
            "u_123",
        ),
        ("m3", "likes dark mode", [0.13, -0.41, 0.32], "u_999"),
        ("m4", "timezone UTC", [0.10, -0.38, 0.35], "u_999"),
        ("m5", "uses Rust", [0.09, -0.37, 0.36], "u_999"),
        ("m6", "owns a cat", [0.08, -0.36, 0.37], "u_999"),
    ];
    for (id, text, embedding, user) in memories {
        engine.query(&format!(
            r#"from("memories").remember({{"id": "{id}", "text": "{text}", "embedding": [{}, {}, {}], "metadata": {{"user": "{user}"}}}})"#,
            embedding[0], embedding[1], embedding[2]
        ));
    }
    // One forgotten memory so history() also has a tombstone version.
    engine.query(
        r#"from("memories").remember({"id": "m_gone", "text": "temporary memory", "embedding": [0.12, -0.4, 0.33], "metadata": {"user": "u_123"}})"#,
    );
    engine.query(r#"from("memories").forget("m_gone")"#);
}

#[test]
fn creates_sample_data_for_all_query_console_use_cases() {
    let (_data, backups, engine) = open_sample_db();

    let streams = engine.list_streams();
    for expected in [
        "users",
        "logs",
        "orders",
        "customers",
        "shipments",
        "deliveries",
        "files",
        "events",
        "sensors",
        "embeddings",
        "documents",
        "transactions",
        "logins",
        "telemetry",
        "auth",
        "prompts",
        "responses",
        "memory",
        "products",
        "inventory",
        "old_metrics_2025",
        "memories",
    ] {
        assert!(
            streams.contains(&expected.to_string()),
            "sample stream `{expected}` missing from {streams:?}"
        );
    }

    // Fetch / read samples from the Query Console guide.
    let get = run(&engine, r#"from("users") | get("user_102")"#);
    assert_eq!(get.len(), 1);
    assert_eq!(value_json(&get[0])["name"], "User 102");

    let multi = run(
        &engine,
        r#"from("users") | filter(key in ["user_102", "user_103", "user_104"])"#,
    );
    assert_eq!(multi.len(), 3);

    assert_eq!(run(&engine, r#"from("users")"#).len(), 120);
    assert_eq!(run(&engine, r#"from("logs") | limit(100)"#).len(), 12);
    assert!(!run(&engine, r#"from("orders") | filter(amount > 100)"#).is_empty());
    assert!(
        !run(
            &engine,
            r#"from("embeddings") | vector_filter(value, [10, -20, 30], 0.85)"#
        )
        .is_empty()
    );
    assert!(
        !run(
            &engine,
            r#"from("logs") | filter(message contains "error")"#
        )
        .is_empty()
    );
    assert!(!run(&engine, r#"from("files") | filter(name endsWith ".log")"#).is_empty());
    assert!(
        !run(
            &engine,
            r#"from("orders") | filter(amount between [100, 500])"#
        )
        .is_empty()
    );
    assert!(
        !run(
            &engine,
            r#"from("users") | filter(not status == "inactive")"#
        )
        .is_empty()
    );
    assert_eq!(
        run(&engine, r#"from("users") | filter(key startsWith "user_")"#).len(),
        120
    );
    assert!(
        !run(
            &engine,
            r#"from("logs") | filter(status == "error") | filter(timestamp > 1700000000)"#
        )
        .is_empty()
    );
    assert!(
        !run(
            &engine,
            r#"from("orders") | filter(amount > 100 and status == "completed")"#
        )
        .is_empty()
    );

    let mapped = run(&engine, r#"from("users") | map(name, email, status)"#);
    assert_eq!(mapped.len(), 120);
    let first_mapped = value_json(&mapped[0]);
    assert!(first_mapped.get("name").is_some());
    assert!(first_mapped.get("email").is_some());
    assert!(first_mapped.get("status").is_some());

    assert_eq!(
        run(&engine, r#"from("events") | distinct(type)"#).len(),
        3,
        "events have click, pageview and purchase types"
    );
    let counted = run(&engine, r#"from("users") | count()"#);
    assert_eq!(counted.len(), 1);
    assert_eq!(value_json(&counted[0]), serde_json::json!(120));

    assert_eq!(
        run(
            &engine,
            r#"from("orders") | group(status, count(), sum(amount))"#
        )
        .len(),
        3
    );
    assert_eq!(
        run(&engine, r#"from("orders") | sort(timestamp, desc)"#).len(),
        30
    );
    assert_eq!(
        run(&engine, r#"from("users") | page(2, 50)"#).len(),
        50,
        "120 users provide a full second page"
    );
    assert_eq!(
        run(
            &engine,
            r#"from("events") | page(cursor("2026-05-30T11:42:00Z"), 50)"#
        )
        .len(),
        50,
        "event keys sort after the cursor"
    );
    assert_eq!(
        run(
            &engine,
            r#"from("orders") | enrich("customers", "customer_id")"#
        )
        .len(),
        30
    );
    let windowed = run(&engine, r#"from("logs") | window(10000, average)"#);
    assert!(!windowed.is_empty(), "log samples produce a window");

    // streams / status / explain / subscription samples.
    let streams_result = run(&engine, "streams()");
    assert!(streams_result.iter().any(|r| r.key.as_str() == "users"));
    let status = run(&engine, "status()");
    assert_eq!(status.len(), 1);
    assert!(value_json(&status[0]).get("active_connections").is_some());

    for plan_query in [
        r#"explain("from(orders) | filter(amount > 100)")"#,
        r#"explain("from(users).insert(k1, {name: test})")"#,
        r#"explain("streams()")"#,
        r#"explain("status()")"#,
        r#"explain("from(events) | filter(timestamp > 1700000000000)")"#,
    ] {
        let plan = run(&engine, plan_query);
        assert_eq!(plan.len(), 1, "{plan_query}");
        let plan_json = value_json(&plan[0]);
        assert!(plan_json["total_steps"].as_u64().is_some(), "{plan_json}");
        assert!(plan_json["steps"].is_array(), "{plan_json}");
    }

    assert_eq!(
        run(&engine, r#"from("orders").listen()"#).len(),
        30,
        "unfiltered listen returns the historical snapshot"
    );
    assert!(
        !run(
            &engine,
            r#"from("orders") | filter(amount > 100) .listen()"#
        )
        .is_empty()
    );
    assert!(
        !run(
            &engine,
            r#"from("orders") | filter(amount > 100) | map(amount) .listen()"#
        )
        .is_empty()
    );

    // Timestamp samples.
    assert!(
        !run(
            &engine,
            r#"from("events") | filter(timestamp > 1700000000000)"#
        )
        .is_empty()
    );
    assert!(
        !run(
            &engine,
            r#"from("sensors") | filter(timestamp between [1600000000000, 2000000000000])"#
        )
        .is_empty(),
        "sensor samples fall inside the guide's timestamp window"
    );

    // Vector guide: filter and top-k search on native and structured vectors.
    let vector_filtered = run(
        &engine,
        r#"from("embeddings") | vector_filter(value, [10, -20, 30], 0.85)"#,
    );
    assert!(!vector_filtered.is_empty());
    let vector_top = run(
        &engine,
        r#"from("embeddings") | vector_search(value, [10, -20, 30], 3)"#,
    );
    assert_eq!(vector_top.len(), 3);
    assert!(value_json(&vector_top[0]).get("_score").is_some());
    assert!(
        !run(
            &engine,
            r#"from("documents") | vector_filter(embedding, [12, -45, 98], 0.85)"#
        )
        .is_empty()
    );
    let doc_top = run(
        &engine,
        r#"from("documents") | vector_search(embedding, [12, -45, 98], 3)"#,
    );
    assert_eq!(doc_top.len(), 3);
    assert!(value_json(&doc_top[0]).get("_score").is_some());

    // Read helpers: export and the internal trash-marker stage.
    assert_eq!(
        run(&engine, r#"from("events") | limit(100) | export(jsonl)"#).len(),
        60
    );
    assert!(run(&engine, r#"from("users") | trash()"#).is_empty());

    // Relationship samples: correlate, sequence, chain, enrich.
    assert!(
        !run(
            &engine,
            r#"from("transactions") | correlate("logins", "user_id", within: 60000)"#
        )
        .is_empty()
    );
    assert!(
        !run(
            &engine,
            r#"from("transactions") | filter(amount > 1000) | correlate("logins", "user_id", within: 300000)"#
        )
        .is_empty()
    );
    assert!(
        !run(
            &engine,
            r#"from("telemetry") | sequence(event == "cpu_spike", then: event == "memory_leak", within: 30000)"#
        )
        .is_empty()
    );
    assert!(
        !run(
            &engine,
            r#"from("auth") | sequence(action == "login_fail", then: action == "login_fail", then: action == "login_fail", within: 60000)"#
        )
        .is_empty()
    );
    assert_eq!(
        run(
            &engine,
            r#"from("prompts") | chain("responses", "prompt_id")"#
        )
        .len(),
        10
    );
    assert_eq!(
        run(
            &engine,
            r#"from("prompts") | chain("responses", "prompt_id") | chain("memory", "response_id")"#
        )
        .len(),
        10
    );
    assert_eq!(
        run(
            &engine,
            r#"from("orders") | chain("shipments", "order_id") | chain("deliveries", "shipment_id")"#
        )
        .len(),
        30
    );

    // Memory samples: browse, recall, recall+filter, history.
    assert_eq!(run(&engine, r#"from("memories") | limit(50)"#).len(), 6);
    assert_eq!(
        run(
            &engine,
            r#"from("memories") | recall([0.12, -0.4, 0.33], 5)"#
        )
        .len(),
        5
    );
    let recalled_user = run(
        &engine,
        r#"from("memories") | recall([0.12, -0.4, 0.33], 20) | filter(metadata.user == "u_123") | limit(5)"#,
    );
    assert_eq!(recalled_user.len(), 2, "m1 and m2 belong to u_123");
    assert_eq!(
        run(
            &engine,
            r#"from("memories") | history() | filter(key == "m1")"#
        )
        .len(),
        1
    );
    assert_eq!(
        run(
            &engine,
            r#"from("memories") | history() | filter(key == "m_gone")"#
        )
        .len(),
        2,
        "remember + forget tombstone versions"
    );

    // Admin sample: online backup exists and writes under the configured root.
    let backup = run(&engine, r#"backup("nightly")"#);
    assert_eq!(backup.len(), 1);
    let report = value_json(&backup[0]);
    assert!(report["backup_id"].is_string(), "{report}");
    assert!(
        std::path::Path::new(report["target"].as_str().unwrap()).exists(),
        "backup target should exist"
    );
    assert!(
        backups.path().join("nightly").exists(),
        "backup should live under backup.root/nightly"
    );
}

#[test]
fn mutation_samples_have_sample_data_to_operate_on() {
    let (_data, _backups, engine) = open_sample_db();

    // Upsert (single and bulk).
    assert_eq!(
        run(
            &engine,
            r#"from("users").upsert("user_102", { name: "Alice", status: "active", updated: true })"#
        )
        .len(),
        1
    );
    assert_eq!(
        run(
            &engine,
            r#"from("inventory").upsert([["SKU-001", { qty: 150 }], ["SKU-002", { qty: 85 }]])"#
        )
        .len(),
        2
    );

    // Update by key and by pipeline (literal timestamp; now() is not parsed).
    run(
        &engine,
        r#"from("users").update("user_102", { status: "active", lastLogin: 1717068000 })"#,
    );
    run(
        &engine,
        r#"from("users") | filter(key in ["user_102", "user_103"]) .update({ status: "inactive" })"#,
    );
    run(
        &engine,
        r#"from("orders") | filter(status == "pending") .update({ status: "processing" })"#,
    );
    run(
        &engine,
        r#"from("products") | filter(price < 10) .update({ price: 11, updatedAt: 1717068000 })"#,
    );

    // Delete by key and pipeline.
    let deleted = run(&engine, r#"from("users").delete("user_102")"#);
    assert_eq!(value_json(&deleted[0])["affected_rows"], 1);
    let pipeline_deleted = run(
        &engine,
        r#"from("users") | filter(status == "inactive") .delete()"#,
    );
    assert!(
        value_json(&pipeline_deleted[0])["affected_rows"]
            .as_u64()
            .unwrap_or(0)
            >= 1
    );

    // Insert single, batch, vector and document records.
    run(
        &engine,
        r#"from("users").insert("user_121", { name: "Alice", email: "alice@example.com", status: "active" })"#,
    );
    assert_eq!(run(&engine, r#"from("users") | get("user_121")"#).len(), 1);
    run(
        &engine,
        r#"from("users").insert([["user_122", { name: "Bob" }], ["user_123", { name: "Cara" }]])"#,
    );
    run(
        &engine,
        r#"from("users").insert("user_102", { name: "Alice", email: "alice@example.com" })"#,
    );
    run(&engine, r#"from("users").delete("user_103")"#);
    run(&engine, r#"from("users").delete("user_104")"#);
    run(
        &engine,
        r#"from("users").insert([["user_103", { name: "Bob" }], ["user_104", { name: "Charlie" }]])"#,
    );
    run(
        &engine,
        r#"from("events").insert("click:cta_btn:1717068000", { userId: "user_102", duration_ms: 12 })"#,
    );
    run(
        &engine,
        r#"from("embeddings").insert("doc_101", vec([12, -45, 98, -128, 127]))"#,
    );
    let inserted_vector = engine.get("embeddings", "doc_101").unwrap().unwrap();
    assert!(matches!(inserted_vector.value, DataValue::Vector(_)));
    run(
        &engine,
        r#"from("embeddings").insert("doc_006", vec([8, -16, 24]))"#,
    );
    run(
        &engine,
        r#"from("documents").insert("doc_102", { text: "Hello LIVEN", embedding: [12, -45, 98] })"#,
    );
    run(
        &engine,
        r#"from("documents").insert("doc_006", { text: "Hello LIVEN", embedding: [12, -45, 98] })"#,
    );

    // Empty keeps the stream; drop removes it.
    run(&engine, r#"from("logs").empty()"#);
    assert!(run(&engine, r#"from("logs")"#).is_empty());
    assert!(engine.list_streams().contains(&"logs".to_string()));
    run(&engine, r#"drop("old_metrics_2025")"#);
    assert!(
        !engine
            .list_streams()
            .contains(&"old_metrics_2025".to_string())
    );

    // Memory remember/forget samples.
    assert_eq!(
        run(
            &engine,
            r#"from("memories").remember({"id": "m_new", "text": "prefers email", "embedding": [0.12, -0.4, 0.33], "metadata": {"user": "u_123"}})"#
        )
        .len(),
        1
    );
    let forgotten = run(&engine, r#"from("memories").forget("m1")"#);
    assert_eq!(value_json(&forgotten[0])["forgotten"], true);
}

#[cfg(feature = "crypto")]
#[test]
fn encrypted_sample_data_supports_tenant_admin_queries() {
    use liven::cipher::EncryptionMode;
    use liven::crypto::{MasterKey, MasterKeyConfig, open};
    use std::sync::Arc;

    let root = tempfile::tempdir().expect("root tempdir");
    let data = root.path().join("data");
    let key_path = root.path().join("master.key");
    let backups = root.path().join("backups");
    std::fs::create_dir_all(&data).expect("data dir");
    MasterKey::generate()
        .save(&key_path)
        .expect("save master key");
    let cipher = Arc::new(
        open(
            &data,
            &MasterKeyConfig {
                path: Some(key_path),
                ..Default::default()
            },
        )
        .expect("open cipher"),
    );
    let engine = StorageOptions::new(&data)
        .format_version(2)
        .segment_size(1024 * 1024)
        .encryption_mode(EncryptionMode::On)
        .cipher(cipher)
        .backup_root(&backups)
        .open()
        .expect("open encrypted sample database");

    // Seed two tenants plus the shared sample data.
    run(
        &engine,
        r#"from("memories").remember({"id": "tenant_memory", "text": "tenant fact", "embedding": [0.12, -0.4, 0.33]})"#,
    );
    engine
        .namespace(&["acme"])
        .insert(
            "notes",
            "n1",
            json_to_datavalue(serde_json::json!({ "tenant": "acme" })),
        )
        .expect("insert acme note");
    engine
        .namespace(&["globex"])
        .insert(
            "notes",
            "n1",
            json_to_datavalue(serde_json::json!({ "tenant": "globex" })),
        )
        .expect("insert globex note");

    let rotated = run(&engine, r#"rotate_tenant_key("acme")"#);
    assert_eq!(value_json(&rotated[0])["tenant"], "acme");
    assert!(value_json(&rotated[0])["key_index"].as_u64().is_some());

    engine
        .namespace(&["acme"])
        .insert(
            "notes",
            "n2",
            json_to_datavalue(serde_json::json!({ "tenant": "acme", "after": true })),
        )
        .expect("insert after rotation");
    assert!(engine.namespace(&["acme"]).contains_key("notes", "n1"));

    let shredded = run(&engine, r#"shred_tenant("acme")"#);
    assert_eq!(value_json(&shredded[0])["tenant"], "acme");
    assert_eq!(value_json(&shredded[0])["shredded"], true);
    assert!(!engine.namespace(&["acme"]).contains_key("notes", "n1"));
    assert!(engine.namespace(&["globex"]).contains_key("notes", "n1"));

    let backup = run(&engine, r#"backup("nightly")"#);
    assert!(value_json(&backup[0])["backup_id"].is_string());
}

#[test]
fn populates_query_console_sample_data() {
    let data_dir = std::env::var("LIVEN_DATA_DIR").unwrap_or_else(|_| "./data".to_string());

    if let Some(addr) = live_http_addr() {
        // Push through the live server's HTTP API so the Web UI sees the data
        // immediately and the running in-memory index / memory index are updated.
        let session =
            admin_key(std::path::Path::new(&data_dir)).and_then(|key| {
                match login_session(&addr, &key) {
                    Ok(session) => Some(session),
                    Err(e) => {
                        eprintln!("admin login failed ({e}); trying without a session");
                        None
                    }
                }
            });
        let mut sink = HttpSink::new(addr, session);
        seed_query_console_samples(&mut sink);
        sink.flush();
        println!("Pushed Query Console sample data to the running Liven server.");
        return;
    }

    match StorageOptions::new(&data_dir)
        .segment_size(10 * 1024 * 1024)
        .open()
    {
        Ok(engine) => {
            let mut sink = EngineSink { engine: &engine };
            seed_query_console_samples(&mut sink);
            sink.flush();
            println!("Wrote Query Console sample data to {data_dir}.");
        }
        Err(e) => {
            eprintln!(
                "No Liven server listening on 127.0.0.1:43120 and `{data_dir}` could not be opened ({e}). Start `liven start` and rerun this test to populate the live instance."
            );
        }
    }
}
