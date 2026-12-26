//! Encryption-cost benchmarks that the fsync-bound write bench cannot see.
//!
//! Run with `cargo bench --bench crypto_bench --all-features`.
//!
//! * `encode_payload` — payload framing ± encryption at 64 B / 1 KiB / 16 KiB.
//! * `decode_frame` — metadata parse + AEAD decrypt + value decode.
//! * `read_path` — live-stream scan and vector search over 100k records,
//!   plaintext vs encrypted (data written with `sync_mode("off")`).

#[cfg(all(feature = "crypto", feature = "test-hooks"))]
mod imp {
    use criterion::{BenchmarkId, Criterion, black_box};
    use liven::cipher::{Cipher, EncryptionMode};
    use liven::crypto::{MasterKey, MasterKeyConfig, OpenedCrypto, open};
    use liven::executor::execute_query;
    use liven::parser::parse_query;
    use liven::storage::{StorageEngine, StorageOptions};
    use liven::types::DataValue;
    use std::sync::Arc;
    use std::time::Duration;

    const RECORDS: usize = 100_000;

    struct Ctx {
        _root: tempfile::TempDir,
        crypto: OpenedCrypto,
    }

    fn ctx() -> Ctx {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");
        let key = root.path().join("master.key");
        std::fs::create_dir_all(&data).unwrap();
        MasterKey::generate().save(&key).unwrap();
        let crypto = open(
            &data,
            &MasterKeyConfig {
                path: Some(key),
                ..Default::default()
            },
        )
        .unwrap();
        Ctx {
            _root: root,
            crypto,
        }
    }

    fn bench_encode(c: &mut Criterion) {
        let ctx = ctx();
        let ns = vec!["acme".to_string()];
        let mut group = c.benchmark_group("encode_payload");
        for size in [64usize, 1024, 16 * 1024] {
            let value = DataValue::String("x".repeat(size));
            for (label, encrypt) in [("plaintext", false), ("encrypted", true)] {
                let cipher: Option<&dyn Cipher> = if encrypt { Some(&ctx.crypto) } else { None };
                group.bench_with_input(BenchmarkId::new(label, size), &value, |b, value| {
                    b.iter(|| {
                        let out = liven::storage::bench_encode_payload_for_frame(
                            &ns,
                            "s",
                            "k",
                            black_box(value),
                            true,
                            cipher,
                            encrypt,
                            false,
                            7,
                            1_700_000_000_000,
                        )
                        .unwrap();
                        black_box(out);
                    });
                });
            }
        }
        group.finish();
    }

    fn bench_decode(c: &mut Criterion) {
        let ctx = ctx();
        let ns = vec!["acme".to_string()];
        let cipher: &dyn Cipher = &ctx.crypto;
        let mut group = c.benchmark_group("decode_frame");
        for size in [64usize, 1024, 16 * 1024] {
            let value = DataValue::String("x".repeat(size));
            let type_tag = value.type_tag();
            for (label, encrypt) in [("plaintext", false), ("encrypted", true)] {
                let (flags, payload) = liven::storage::bench_encode_payload_for_frame(
                    &ns,
                    "s",
                    "k",
                    &value,
                    true,
                    if encrypt { Some(cipher) } else { None },
                    encrypt,
                    false,
                    7,
                    1_700_000_000_000,
                )
                .unwrap();
                group.bench_with_input(BenchmarkId::new(label, size), &payload, |b, payload| {
                    b.iter(|| {
                        let rec = liven::storage::bench_decode_frame_payload(
                            if encrypt { Some(cipher) } else { None },
                            black_box(payload),
                            7,
                            1_700_000_000_000,
                            type_tag,
                            flags,
                        )
                        .unwrap();
                        black_box(rec);
                    });
                });
            }
        }
        group.finish();
    }

    fn build_db(encrypt: bool) -> (tempfile::TempDir, StorageEngine) {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");
        std::fs::create_dir_all(&data).unwrap();
        let key = root.path().join("master.key");
        MasterKey::generate().save(&key).unwrap();

        let mut options = StorageOptions::new(&data)
            .format_version(2)
            .segment_size(256 * 1024 * 1024)
            .max_index_ram_bytes(2 * 1024 * 1024 * 1024)
            .max_fds(256)
            .sync_mode("off");
        if encrypt {
            let crypto = open(
                &data,
                &MasterKeyConfig {
                    path: Some(key),
                    ..Default::default()
                },
            )
            .unwrap();
            options = options
                .encryption_mode(EncryptionMode::On)
                .cipher(Arc::new(crypto));
        }
        let mut engine = options.open().unwrap();
        engine.set_max_scan_results(RECORDS * 2);
        for i in 0..RECORDS {
            let vector = DataValue::Vector(vec![(i % 7) as i8, (i % 13) as i8, 2, 3, 4, 5, 6, 7]);
            engine
                .append("emb", &format!("k{i}"), vector, false)
                .unwrap();
        }
        (root, engine)
    }

    fn bench_reads(c: &mut Criterion) {
        let (_plain_root, plain) = build_db(false);
        let (_enc_root, encrypted) = build_db(true);
        let query =
            parse_query(r#"from("emb") | vector_search(value, vec([1, 1, 2, 3, 4, 5, 6, 7]), 10)"#)
                .unwrap();
        // Key-equality filters are pushed down to the primary index, so this is a
        // point lookup rather than a stream scan.
        let point_query = parse_query(r#"from("emb") | filter(key == "k42")"#).unwrap();
        let keys: Vec<String> = (0..1_000)
            .map(|i| format!("k{}", (i * 97) % RECORDS))
            .collect();

        let mut group = c.benchmark_group("read_path");
        group.sample_size(10);
        group.measurement_time(Duration::from_secs(10));

        for (label, engine) in [("plaintext", &plain), ("encrypted", &encrypted)] {
            group.bench_function(BenchmarkId::new("scan_live_stream", label), |b| {
                b.iter(|| black_box(engine.scan_live_stream("emb", RECORDS).unwrap()));
            });
            group.bench_function(BenchmarkId::new("vector_search", label), |b| {
                b.iter(|| black_box(execute_query(engine, &query).unwrap()));
            });
            group.bench_function(BenchmarkId::new("filtered_point_query", label), |b| {
                b.iter(|| black_box(execute_query(engine, &point_query).unwrap()));
            });

            let mut idx = 0usize;
            group.bench_function(BenchmarkId::new("point_lookup", label), |b| {
                b.iter(|| {
                    let key = &keys[idx % keys.len()];
                    idx += 1;
                    black_box(engine.get("emb", key).unwrap())
                });
            });
        }
        group.finish();
    }

    pub fn run() {
        let mut c = Criterion::default().configure_from_args();
        bench_encode(&mut c);
        bench_decode(&mut c);
        bench_reads(&mut c);
        c.final_summary();
    }
}

fn main() {
    #[cfg(all(feature = "crypto", feature = "test-hooks"))]
    imp::run();
    #[cfg(not(all(feature = "crypto", feature = "test-hooks")))]
    eprintln!("crypto_bench requires --all-features (crypto + test-hooks)");
}
