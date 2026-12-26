//! Authentication handshake and TLS/mTLS overhead benchmark.
//!
//! Encryption and integrity have dedicated benchmarks (`crypto_bench`,
//! `integrity_bench`); this binary covers the transport/security handshake and
//! request overhead:
//!   * native TCP connection with no auth vs auth_key handshake
//!   * rejected invalid auth keys
//!   * ZTNA production mTLS handshake (rustls) vs plaintext connection
//!   * authenticated read/write request latency over plaintext, auth_key and mTLS
//!
//! Usage:
//!   cargo bench --features full --bench security_bench -- \
//!     --handshakes 30 --reads 2000 --writes 200

#[path = "common/mod.rs"]
mod common;

use common::*;
use serde::Serialize;
use std::time::{Duration, Instant};

const BENCH_AUTH_KEY: &str = "liven-bench-security-key-0123456789abcdef0123456789abcdef";
const AUTH_STREAM: &str = "security_data";

struct Args {
    handshakes: usize,
    reads: usize,
    writes: usize,
    records: usize,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            handshakes: 30,
            reads: 2_000,
            writes: 200,
            records: 5_000,
        }
    }
}

fn parse_args() -> Args {
    let mut a = Args::default();
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        let mut val = || it.next();
        match arg.as_str() {
            "--handshakes" => {
                a.handshakes = val()
                    .and_then(|v| v.parse().ok())
                    .expect("valid --handshakes")
            }
            "--reads" => a.reads = val().and_then(|v| v.parse().ok()).expect("valid --reads"),
            "--writes" => a.writes = val().and_then(|v| v.parse().ok()).expect("valid --writes"),
            "--records" => a.records = val().and_then(|v| v.parse().ok()).expect("valid --records"),
            "--bench" => {}
            "--help" | "-h" => {
                println!(
                    "security_bench [--handshakes 30] [--reads 2000] [--writes 200] [--records 5000]"
                );
                std::process::exit(0);
            }
            other => {
                eprintln!("unknown argument '{other}'");
                std::process::exit(2);
            }
        }
    }
    a
}

#[derive(Serialize)]
struct HandshakeResult {
    scenario: String,
    mode: String,
    attempts: usize,
    success: usize,
    rejected: usize,
    invalid_auth_rejected: usize,
    latency: Lat,
    connections_per_s: f64,
    rss_before_bytes: u64,
    rss_after_bytes: u64,
    peak_rss_bytes: u64,
    cpu_utilization_pct: f64,
}

#[derive(Serialize)]
struct RequestResult {
    scenario: String,
    mode: String,
    reads: usize,
    writes: usize,
    read_latency: Lat,
    write_latency: Lat,
    read_ops_per_s: f64,
    write_ops_per_s: f64,
    read_elapsed_s: f64,
    write_elapsed_s: f64,
    mismatches: u64,
    errors: u64,
    cpu_utilization_pct: f64,
    rss_before_bytes: u64,
    rss_after_bytes: u64,
    peak_rss_bytes: u64,
    disk_bytes: u64,
}

#[cfg(all(feature = "server", feature = "tls"))]
mod imp {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use liven::client::LivenClient;
    use liven::codec::{LivenCodec, LivenFrame};
    use liven::config::{
        AppConfig, AuthKeyConfig, LimitsConfig, SecurityConfig, ServerConfig, StorageConfig,
        ZtnaConfig,
    };
    use liven::server::{AuthKeyRecord, run_server};
    use liven::storage::{StorageEngine, StorageOptions};
    use liven::types::DataValue;
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    use std::fs;
    use std::path::Path;
    use std::sync::Arc;
    use tokio::net::TcpStream;
    use tokio_util::codec::Framed;

    fn free_port() -> u16 {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind port");
        listener.local_addr().expect("local addr").port()
    }

    fn wait_port(port: u16) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        panic!("server on port {port} did not become reachable");
    }

    fn preload(engine: &StorageEngine, records: usize) {
        const BATCH: usize = 1_000;
        let mut start = 0;
        while start < records {
            let end = (start + BATCH).min(records);
            let batch: Vec<(String, String, DataValue)> = (start..end)
                .map(|i| {
                    (
                        AUTH_STREAM.to_string(),
                        format!("key{i}"),
                        DataValue::String(format!("value-{i}")),
                    )
                })
                .collect();
            assert_eq!(
                engine
                    .append_batch(batch)
                    .expect("preload security data")
                    .len(),
                end - start
            );
            start = end;
        }
    }

    fn engine_for(dir: &Path, records: usize) -> Arc<StorageEngine> {
        let engine = StorageOptions::new(dir)
            .segment_size(64 * 1024 * 1024)
            .max_index_ram_bytes(4 * 1024 * 1024 * 1024)
            .max_fds(256)
            .max_streams_per_namespace(64)
            .snapshot_interval_secs(0)
            .open()
            .expect("open security fixture");
        preload(&engine, records);
        Arc::new(engine)
    }

    fn base_config(dir: &Path, port: u16, security: SecurityConfig, env: &str) -> AppConfig {
        AppConfig {
            version: env!("CARGO_PKG_VERSION").to_string(),
            server: ServerConfig {
                environment: env.to_string(),
                host: "127.0.0.1".to_string(),
                db_port: port,
                webui_port: 0,
                max_connections: 10_000,
                broadcast_capacity: 4_096,
                max_frame_mb: 64,
                auth_timeout_secs: 10,
                idle_timeout_secs: 0,
                max_pending_connections: 256,
                allow_insecure_transport: false,
                allow_insecure_webui: false,
                cors_allowed_origins: Vec::new(),
            },
            storage: StorageConfig {
                data_directory: dir.to_string_lossy().into_owned(),
                max_segment_size_mb: 64,
                sync_mode: "always".to_string(),
                format_version: 2,
                snapshot_interval_secs: 0,
            },
            limits: LimitsConfig {
                max_concurrent_streams: 64,
                max_streams_per_namespace: 0,
                max_key_bytes: 1024,
                max_namespace_component_bytes: 256,
                max_namespace_index_ram_mb: None,
                max_open_file_descriptors: 256,
                max_index_ram_mb: 4096,
                max_segment_size_mb: 64,
                max_scan_results: 100_000,
                index_high_water_percent: 90,
                scan_threads: 0,
            },
            security,
            retention: Default::default(),
            integrity: Default::default(),
            backup: Default::default(),
        }
    }

    fn spawn_server(
        engine: Arc<StorageEngine>,
        config: AppConfig,
        _port: u16,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let _ = run_server(engine, config, false).await;
        })
    }

    fn security_config(auth: bool) -> SecurityConfig {
        if auth {
            SecurityConfig {
                mode: "auth_key".to_string(),
                auth_key: Some(AuthKeyConfig {
                    system_stream: "auth_keys".to_string(),
                    allow_local_auto_generation: false,
                }),
                master_key: Some(BENCH_AUTH_KEY.to_string()),
                encryption: Default::default(),
                ztna: None,
            }
        } else {
            SecurityConfig {
                mode: "none".to_string(),
                auth_key: None,
                master_key: None,
                encryption: Default::default(),
                ztna: None,
            }
        }
    }

    async fn handshake_bench_async(scenario: &str, auth: bool, attempts: usize) -> HandshakeResult {
        let dir = tempfile::Builder::new()
            .prefix("liven_sec_")
            .tempdir()
            .expect("tempdir");
        let data_dir = dir.path().join("data");
        fs::create_dir_all(&data_dir).unwrap();
        let port = free_port();
        let engine = engine_for(&data_dir, 10);
        let config = base_config(&data_dir, port, security_config(auth), "development");
        let _server = spawn_server(engine, config, port);
        wait_port(port);
        let addr = format!("127.0.0.1:{port}");
        let (mode, token) = if auth {
            ("auth_key", BENCH_AUTH_KEY)
        } else {
            ("none", "bench")
        };

        let rss_before = rss_bytes();
        let cpu_start = cpu_time_ns();
        let started = Instant::now();
        let mut lat = Vec::with_capacity(attempts);
        let mut success = 0usize;
        let mut rejected = 0usize;
        for _ in 0..attempts {
            let t0 = Instant::now();
            match LivenClient::connect_with_auth_mode(&addr, token, mode).await {
                Ok(client) => {
                    lat.push(t0.elapsed().as_nanos() as u64);
                    success += 1;
                    drop(client);
                }
                Err(_) => {
                    lat.push(t0.elapsed().as_nanos() as u64);
                    rejected += 1;
                }
            }
        }
        let elapsed = started.elapsed();

        // Verify invalid credentials are rejected in auth_key mode.
        let mut negative_rejected = 0usize;
        if auth {
            for _ in 0..5 {
                if LivenClient::connect_with_auth_mode(
                    &addr,
                    "invalid-security-bench-key",
                    "auth_key",
                )
                .await
                .is_err()
                {
                    negative_rejected += 1;
                }
            }
        }
        let cpu_end = cpu_time_ns();
        HandshakeResult {
            scenario: scenario.to_string(),
            mode: mode.to_string(),
            attempts,
            success,
            rejected,
            invalid_auth_rejected: negative_rejected,
            latency: lat_from_values(&lat),
            connections_per_s: success as f64 / elapsed.as_secs_f64().max(1e-9),
            rss_before_bytes: rss_before,
            rss_after_bytes: rss_bytes(),
            peak_rss_bytes: peak_rss_bytes(),
            cpu_utilization_pct: cpu_utilization(cpu_start, cpu_end, elapsed.as_secs_f64()),
        }
    }

    async fn request_plaintext_async(scenario: &str, auth: bool, args: &Args) -> RequestResult {
        let dir = tempfile::Builder::new()
            .prefix("liven_sec_req_")
            .tempdir()
            .expect("tempdir");
        let data_dir = dir.path().join("data");
        fs::create_dir_all(&data_dir).unwrap();
        let port = free_port();
        let engine = engine_for(&data_dir, args.records);
        let config = base_config(&data_dir, port, security_config(auth), "development");
        let _server = spawn_server(engine.clone(), config, port);
        wait_port(port);
        let addr = format!("127.0.0.1:{port}");
        let (mode, token) = if auth {
            ("auth_key", BENCH_AUTH_KEY)
        } else {
            ("none", "bench")
        };
        let mut client = LivenClient::connect_with_auth_mode(&addr, token, mode)
            .await
            .expect("connect request client");
        let mut rng = StdRng::seed_from_u64(42);

        let rss_before = rss_bytes();
        let cpu_start = cpu_time_ns();
        let mut read_lat = Vec::with_capacity(args.reads);
        let mut write_lat = Vec::with_capacity(args.writes);
        let mut mismatches = 0u64;
        let mut errors = 0u64;

        let read_started = Instant::now();
        for _ in 0..args.reads {
            let idx = rng.gen_range(0..args.records);
            let key = format!("key{idx}");
            let t0 = Instant::now();
            match client.get(AUTH_STREAM, &key).await {
                Ok(recs) => {
                    read_lat.push(t0.elapsed().as_nanos() as u64);
                    if recs.len() != 1
                        || !matches!(&recs[0].value, DataValue::String(s) if s == &format!("value-{idx}"))
                    {
                        mismatches += 1;
                    }
                }
                Err(_) => {
                    read_lat.push(t0.elapsed().as_nanos() as u64);
                    errors += 1;
                }
            }
        }
        let read_elapsed = read_started.elapsed();

        let write_started = Instant::now();
        for i in 0..args.writes {
            let key = format!("w{i}");
            let value = format!("written-{i}");
            let t0 = Instant::now();
            let res = client
                .insert(AUTH_STREAM, &key, serde_json::Value::String(value.clone()))
                .await;
            write_lat.push(t0.elapsed().as_nanos() as u64);
            if res.is_err() {
                errors += 1;
            }
        }
        let write_elapsed = write_started.elapsed();
        let cpu_end = cpu_time_ns();
        let elapsed_total = read_elapsed.as_secs_f64() + write_elapsed.as_secs_f64();
        let (_, seg_bytes) = disk_stats(&data_dir);
        RequestResult {
            scenario: scenario.to_string(),
            mode: mode.to_string(),
            reads: args.reads,
            writes: args.writes,
            read_latency: lat_from_values(&read_lat),
            write_latency: lat_from_values(&write_lat),
            read_ops_per_s: args.reads as f64 / read_elapsed.as_secs_f64().max(1e-9),
            write_ops_per_s: args.writes as f64 / write_elapsed.as_secs_f64().max(1e-9),
            read_elapsed_s: read_elapsed.as_secs_f64(),
            write_elapsed_s: write_elapsed.as_secs_f64(),
            mismatches,
            errors,
            cpu_utilization_pct: cpu_utilization(cpu_start, cpu_end, elapsed_total),
            rss_before_bytes: rss_before,
            rss_after_bytes: rss_bytes(),
            peak_rss_bytes: peak_rss_bytes(),
            disk_bytes: seg_bytes,
        }
    }

    fn generate_test_certs(dir: &Path) {
        let ca_conf_path = dir.join("ca.conf");
        fs::write(
            &ca_conf_path,
            r#"[ req ]
distinguished_name = req_distinguished_name
x509_extensions = v3_ca
prompt = no

[ req_distinguished_name ]
CN = LivenBenchCA

[ v3_ca ]
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid:always,issuer
basicConstraints = critical, CA:true
keyUsage = critical, digitalSignature, cRLSign, keyCertSign
"#,
        )
        .unwrap();
        let run = |args: &[&str]| {
            let status = std::process::Command::new("openssl")
                .args(args)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status()
                .expect("execute openssl");
            assert!(status.success(), "openssl failed: {args:?}");
        };
        let ca_key = dir.join("ca.key");
        let ca_crt = dir.join("ca.crt");
        run(&[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            ca_key.to_str().unwrap(),
            "-out",
            ca_crt.to_str().unwrap(),
            "-days",
            "365",
            "-config",
            ca_conf_path.to_str().unwrap(),
        ]);
        for (name, cn, ext) in [
            (
                "server",
                "127.0.0.1",
                "[ v3_req ]\nbasicConstraints = CA:FALSE\nkeyUsage = critical, digitalSignature, keyEncipherment\nextendedKeyUsage = serverAuth\nsubjectAltName = DNS:127.0.0.1,IP:127.0.0.1\n",
            ),
            (
                "client",
                "alice",
                "[ v3_req ]\nbasicConstraints = CA:FALSE\nkeyUsage = critical, digitalSignature, keyEncipherment\nextendedKeyUsage = clientAuth\n",
            ),
        ] {
            let key = dir.join(format!("{name}.key"));
            let csr = dir.join(format!("{name}.csr"));
            let crt = dir.join(format!("{name}.crt"));
            let extf = dir.join(format!("{name}_ext.conf"));
            fs::write(&extf, ext).unwrap();
            run(&["genrsa", "-out", key.to_str().unwrap(), "2048"]);
            run(&[
                "req",
                "-new",
                "-key",
                key.to_str().unwrap(),
                "-out",
                csr.to_str().unwrap(),
                "-subj",
                &format!("/CN={cn}"),
            ]);
            run(&[
                "x509",
                "-req",
                "-in",
                csr.to_str().unwrap(),
                "-CA",
                ca_crt.to_str().unwrap(),
                "-CAkey",
                ca_key.to_str().unwrap(),
                "-CAcreateserial",
                "-out",
                crt.to_str().unwrap(),
                "-days",
                "365",
                "-extfile",
                extf.to_str().unwrap(),
                "-extensions",
                "v3_req",
            ]);
        }
    }

    fn tls_client_config(cert_dir: &Path) -> tokio_rustls::rustls::ClientConfig {
        let certs = {
            let f = fs::File::open(cert_dir.join("client.crt")).unwrap();
            let mut r = std::io::BufReader::new(f);
            rustls_pemfile::certs(&mut r)
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        let key = {
            let f = fs::File::open(cert_dir.join("client.key")).unwrap();
            let mut r = std::io::BufReader::new(f);
            rustls_pemfile::private_key(&mut r).unwrap().unwrap()
        };
        let ca_certs = {
            let f = fs::File::open(cert_dir.join("ca.crt")).unwrap();
            let mut r = std::io::BufReader::new(f);
            rustls_pemfile::certs(&mut r)
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        let mut roots = tokio_rustls::rustls::RootCertStore::empty();
        for ca in ca_certs {
            roots.add(ca).unwrap();
        }
        tokio_rustls::rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_client_auth_cert(certs, key)
            .unwrap()
    }

    async fn tls_connect(
        addr: &str,
        connector: &tokio_rustls::TlsConnector,
    ) -> std::io::Result<tokio_rustls::client::TlsStream<TcpStream>> {
        let tcp = TcpStream::connect(addr).await?;
        tcp.set_nodelay(true)?;
        let server_name = tokio_rustls::rustls::pki_types::ServerName::try_from("127.0.0.1")
            .unwrap()
            .to_owned();
        connector.connect(server_name, tcp).await
    }

    fn start_tls_server(
        dir: &tempfile::TempDir,
        cert_dir: &Path,
        args: &Args,
    ) -> (u16, Arc<StorageEngine>) {
        let data_dir = dir.path().join("data");
        fs::create_dir_all(&data_dir).unwrap();
        let engine = engine_for(&data_dir, args.records);
        // ZTNA identity cache resolves the client certificate CN against an
        // active record in the auth_keys stream.
        let rec = AuthKeyRecord {
            key_id: "alice".to_string(),
            role: "admin".to_string(),
            auth_key: "btls-cert".to_string(),
            status: "active".to_string(),
            allowed_tags: Vec::new(),
            stream_rules: Vec::new(),
        };
        engine
            .append(
                "auth_keys",
                "alice",
                DataValue::String(serde_json::to_string(&rec).unwrap()),
                false,
            )
            .expect("write ztna identity");
        let port = free_port();
        let config = base_config(
            &data_dir,
            port,
            SecurityConfig {
                mode: "none".to_string(),
                auth_key: None,
                master_key: None,
                encryption: Default::default(),
                ztna: Some(ZtnaConfig {
                    enabled: true,
                    cert_path: Some(cert_dir.join("server.crt").to_string_lossy().into_owned()),
                    key_path: Some(cert_dir.join("server.key").to_string_lossy().into_owned()),
                    client_ca_path: Some(cert_dir.join("ca.crt").to_string_lossy().into_owned()),
                }),
            },
            "production",
        );
        let _server = spawn_server(engine.clone(), config, port);
        wait_port(port);
        (port, engine)
    }

    async fn tls_suite_async(args: &Args) -> (HandshakeResult, RequestResult) {
        let dir = tempfile::Builder::new()
            .prefix("liven_sec_tls_suite_")
            .tempdir()
            .expect("tempdir");
        let cert_dir = dir.path().join("certs");
        fs::create_dir_all(&cert_dir).unwrap();
        generate_test_certs(&cert_dir);
        let (port, _engine) = start_tls_server(&dir, &cert_dir, args);
        let addr = format!("127.0.0.1:{port}");
        let connector = tokio_rustls::TlsConnector::from(Arc::new(tls_client_config(&cert_dir)));

        let rss_before = rss_bytes();
        let cpu_start = cpu_time_ns();
        let started = Instant::now();
        let mut lat = Vec::with_capacity(args.handshakes);
        let mut success = 0usize;
        let mut rejected = 0usize;
        for _ in 0..args.handshakes {
            let t0 = Instant::now();
            match tls_connect(&addr, &connector).await {
                Ok(stream) => {
                    lat.push(t0.elapsed().as_nanos() as u64);
                    success += 1;
                    drop(stream);
                }
                Err(_) => {
                    lat.push(t0.elapsed().as_nanos() as u64);
                    rejected += 1;
                }
            }
        }
        let hs_elapsed = started.elapsed();
        let hs_cpu_end = cpu_time_ns();
        let handshake = HandshakeResult {
            scenario: "handshake_mtls".to_string(),
            mode: "tls_mtls".to_string(),
            attempts: args.handshakes,
            success,
            rejected,
            invalid_auth_rejected: 0,
            latency: lat_from_values(&lat),
            connections_per_s: success as f64 / hs_elapsed.as_secs_f64().max(1e-9),
            rss_before_bytes: rss_before,
            rss_after_bytes: rss_bytes(),
            peak_rss_bytes: peak_rss_bytes(),
            cpu_utilization_pct: cpu_utilization(cpu_start, hs_cpu_end, hs_elapsed.as_secs_f64()),
        };

        // Persistent mTLS connection request measurements.
        let tls_stream = tls_connect(&addr, &connector)
            .await
            .expect("connect mtls request session");
        let mut framed = Framed::new(tls_stream, LivenCodec::new(true));
        let mut rng = StdRng::seed_from_u64(42);
        let rss_before_req = rss_bytes();
        let cpu_start_req = cpu_time_ns();
        let mut read_lat = Vec::with_capacity(args.reads);
        let mut write_lat = Vec::with_capacity(args.writes);
        let mut mismatches = 0u64;
        let mut errors = 0u64;
        let read_started = Instant::now();
        for _ in 0..args.reads {
            let idx = rng.gen_range(0..args.records);
            let query = format!(r#"from("{AUTH_STREAM}") | get("key{idx}")"#);
            let t0 = Instant::now();
            if framed.send(LivenFrame::Query(query)).await.is_err() {
                errors += 1;
                continue;
            }
            match framed.next().await {
                Some(Ok(LivenFrame::Records(recs))) => {
                    read_lat.push(t0.elapsed().as_nanos() as u64);
                    if recs.len() != 1
                        || !matches!(&recs[0].value, DataValue::String(s) if s == &format!("value-{idx}"))
                    {
                        mismatches += 1;
                    }
                }
                Some(Ok(LivenFrame::Err(_))) | Some(Err(_)) | None => {
                    errors += 1;
                    break;
                }
                Some(Ok(_)) => {
                    errors += 1;
                    break;
                }
            }
        }
        let read_elapsed = read_started.elapsed();
        let write_started = Instant::now();
        for i in 0..args.writes {
            let key = format!("w{i}");
            let value = format!("written-{i}");
            let query = format!(
                r#"from("{AUTH_STREAM}").insert("{key}", {})"#,
                serde_json::to_string(&value).unwrap()
            );
            let t0 = Instant::now();
            if framed.send(LivenFrame::Query(query)).await.is_err() {
                errors += 1;
                continue;
            }
            match framed.next().await {
                Some(Ok(LivenFrame::Records(_))) => {
                    write_lat.push(t0.elapsed().as_nanos() as u64);
                }
                _ => {
                    errors += 1;
                    break;
                }
            }
        }
        let write_elapsed = write_started.elapsed();
        let cpu_end_req = cpu_time_ns();
        let elapsed_req = read_elapsed.as_secs_f64() + write_elapsed.as_secs_f64();
        let (_, seg_bytes) = disk_stats(&dir.path().join("data"));
        let request = RequestResult {
            scenario: "request".to_string(),
            mode: "tls_mtls".to_string(),
            reads: args.reads,
            writes: args.writes,
            read_latency: lat_from_values(&read_lat),
            write_latency: lat_from_values(&write_lat),
            read_ops_per_s: args.reads as f64 / read_elapsed.as_secs_f64().max(1e-9),
            write_ops_per_s: args.writes as f64 / write_elapsed.as_secs_f64().max(1e-9),
            read_elapsed_s: read_elapsed.as_secs_f64(),
            write_elapsed_s: write_elapsed.as_secs_f64(),
            mismatches,
            errors,
            cpu_utilization_pct: cpu_utilization(cpu_start_req, cpu_end_req, elapsed_req),
            rss_before_bytes: rss_before_req,
            rss_after_bytes: rss_bytes(),
            peak_rss_bytes: peak_rss_bytes(),
            disk_bytes: seg_bytes,
        };
        (handshake, request)
    }

    pub fn run(args: &Args) {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(
                std::thread::available_parallelism()
                    .map(|n| n.get())
                    .unwrap_or(4)
                    .clamp(2, 8),
            )
            .enable_all()
            .build()
            .expect("runtime");
        let mut failed = false;

        for (scenario, auth) in [("handshake_none", false), ("handshake_auth_key", true)] {
            let r = rt.block_on(handshake_bench_async(scenario, auth, args.handshakes));
            println!(
                "{}: attempts={} success={} rejected={} p50={} p95={} p99={} conn/s={:.0} cpu={:.1}%",
                r.scenario,
                r.attempts,
                r.success,
                r.rejected,
                fmt_ns(r.latency.p50_ns),
                fmt_ns(r.latency.p95_ns),
                fmt_ns(r.latency.p99_ns),
                r.connections_per_s,
                r.cpu_utilization_pct
            );
            println!("JSON {}", serde_json::to_string(&r).unwrap());
            failed |= r.success != r.attempts;
        }

        for (scenario, auth) in [("request_plaintext", false), ("request_auth_key", true)] {
            let r = rt.block_on(request_plaintext_async(scenario, auth, args));
            println!(
                "{}: reads={} read_p50={} read_p99={} read/s={:.0}; writes={} write_p50={} write_p99={} write/s={:.0} mismatches={} errors={}",
                r.scenario,
                r.reads,
                fmt_ns(r.read_latency.p50_ns),
                fmt_ns(r.read_latency.p99_ns),
                r.read_ops_per_s,
                r.writes,
                fmt_ns(r.write_latency.p50_ns),
                fmt_ns(r.write_latency.p99_ns),
                r.write_ops_per_s,
                r.mismatches,
                r.errors
            );
            println!("JSON {}", serde_json::to_string(&r).unwrap());
            failed |= r.mismatches > 0 || r.errors > 0;
        }

        let (hs, req) = rt.block_on(tls_suite_async(args));
        println!(
            "{}: attempts={} success={} rejected={} p50={} p95={} p99={} conn/s={:.0}",
            hs.scenario,
            hs.attempts,
            hs.success,
            hs.rejected,
            fmt_ns(hs.latency.p50_ns),
            fmt_ns(hs.latency.p95_ns),
            fmt_ns(hs.latency.p99_ns),
            hs.connections_per_s
        );
        println!("JSON {}", serde_json::to_string(&hs).unwrap());
        println!(
            "{}: reads={} read_p50={} read_p95={} read_p99={} read/s={:.0}; writes={} write_p50={} write_p95={} write_p99={} write/s={:.0} mismatches={} errors={}",
            req.scenario,
            req.reads,
            fmt_ns(req.read_latency.p50_ns),
            fmt_ns(req.read_latency.p95_ns),
            fmt_ns(req.read_latency.p99_ns),
            req.read_ops_per_s,
            req.writes,
            fmt_ns(req.write_latency.p50_ns),
            fmt_ns(req.write_latency.p95_ns),
            fmt_ns(req.write_latency.p99_ns),
            req.write_ops_per_s,
            req.mismatches,
            req.errors
        );
        println!("JSON {}", serde_json::to_string(&req).unwrap());
        failed |= hs.success != hs.attempts || req.mismatches > 0 || req.errors > 0;

        if failed {
            eprintln!("FAIL: security benchmark verification failures detected");
            std::process::exit(1);
        }
    }
}

fn main() {
    let args = parse_args();
    println!(
        "security_bench: version={} commit={}{} rustc=\"{}\" cpu=\"{}\" cores={} ram_mb={} os=\"{}\" arch={} command=\"{}\"",
        env!("CARGO_PKG_VERSION"),
        git_commit(),
        if git_dirty() { " (dirty)" } else { "" },
        rustc_version(),
        cpu_model(),
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(0),
        total_ram_mb(),
        os_version(),
        std::env::consts::ARCH,
        std::env::args().collect::<Vec<_>>().join(" ")
    );
    #[cfg(all(feature = "server", feature = "tls"))]
    imp::run(&args);
    #[cfg(not(all(feature = "server", feature = "tls")))]
    eprintln!("security_bench requires --features server,tls (or full)");
}
