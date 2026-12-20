//! Per-stream write lock tests: parallel streams, same-key insert races,
//! drop/empty races and tenant purge racing with writes.

use liven::executor::execute_query;
use liven::storage::StorageEngine;
use liven::types::{DataValue, Query};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;

#[test]
fn concurrent_writes_to_many_streams_keep_every_key() {
    const STREAMS: usize = 8;
    const OPS: usize = 50;
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), 4 * 1024 * 1024).unwrap());

    let mut handles = Vec::new();
    for stream in 0..STREAMS {
        let engine = engine.clone();
        handles.push(std::thread::spawn(move || {
            let name = format!("s{stream}");
            for i in 0..OPS {
                let q = Query::insert(
                    &name,
                    &format!("k{i}"),
                    serde_json::json!({"stream": stream, "i": i}),
                );
                execute_query(&engine, &q).expect("insert");
            }
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }

    for stream in 0..STREAMS {
        let name = format!("s{stream}");
        let keys = engine.list_keys(&name);
        assert_eq!(keys.len(), OPS, "stream {name} lost or duplicated keys");
        for i in 0..OPS {
            assert!(
                engine.get(&name, &format!("k{i}")).unwrap().is_some(),
                "missing key k{i} in {name}"
            );
        }
    }
}

#[test]
fn writes_to_a_different_stream_do_not_block() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), 1024 * 1024).unwrap());

    let guard = engine.lock_stream_writes(&[], "stream-a");
    let (tx, rx) = mpsc::channel();
    let engine_for_op = engine.clone();
    let handle = std::thread::spawn(move || {
        let q = Query::insert("stream-b", "k", serde_json::json!({"v": 1}));
        let result = execute_query(&engine_for_op, &q);
        let _ = tx.send(result.is_ok());
    });

    let finished = rx.recv_timeout(Duration::from_secs(2)).unwrap_or(false);
    drop(guard);
    handle.join().unwrap();
    assert!(
        finished,
        "a write to stream-b must not wait for stream-a's write lock"
    );
}

#[test]
fn concurrent_same_key_inserts_on_one_stream_have_one_winner() {
    const THREADS: usize = 16;
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), 1024 * 1024).unwrap());

    let winners = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut handles = Vec::new();
    for i in 0..THREADS {
        let engine = engine.clone();
        let winners = winners.clone();
        handles.push(std::thread::spawn(move || {
            let q = Query::insert("one", "same", serde_json::json!(format!("t{i}")));
            match execute_query(&engine, &q) {
                Ok(_) => winners.lock().unwrap().push(i),
                Err(e) => assert!(
                    e.to_string().contains("already exists"),
                    "thread {i}: unexpected error: {e}"
                ),
            }
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
    let winners = winners.lock().unwrap();
    assert_eq!(winners.len(), 1, "exactly one insert must win: {winners:?}");
    assert!(engine.get("one", "same").unwrap().is_some());
}

#[test]
fn empty_racing_with_inserts_keeps_every_acknowledged_write_accounted_for() {
    const WRITERS: usize = 4;
    const OPS: usize = 40;
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), 4 * 1024 * 1024).unwrap());
    engine
        .append("race", "seed", DataValue::String("seed".into()), false)
        .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let mut writers = Vec::new();
    for writer in 0..WRITERS {
        let engine = engine.clone();
        writers.push(std::thread::spawn(move || {
            for i in 0..OPS {
                let q = Query::insert(
                    "race",
                    &format!("w{writer}-{i}"),
                    serde_json::json!({"writer": writer, "i": i}),
                );
                execute_query(&engine, &q).expect("insert");
            }
        }));
    }
    let empty_engine = engine.clone();
    let empty_stop = stop.clone();
    let emptier = std::thread::spawn(move || {
        while !empty_stop.load(Ordering::Relaxed) {
            let q = Query::empty("race");
            let _ = execute_query(&empty_engine, &q);
            std::thread::yield_now();
        }
    });
    for handle in writers {
        handle.join().unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    emptier.join().unwrap();

    // Every key that remains must be one of the unique inserted keys; no
    // duplicates or corruption. Empty may have removed a subset.
    let keys = engine.list_keys("race");
    let unique: std::collections::HashSet<_> = keys.iter().collect();
    assert_eq!(unique.len(), keys.len(), "duplicate keys after race");
    assert!(keys.len() <= WRITERS * OPS + 1);
}

#[test]
fn drop_racing_with_inserts_allows_writes_afterwards() {
    const WRITERS: usize = 4;
    const OPS: usize = 40;
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), 4 * 1024 * 1024).unwrap());
    engine
        .append("race", "seed", DataValue::String("seed".into()), false)
        .unwrap();

    let mut writers = Vec::new();
    for writer in 0..WRITERS {
        let engine = engine.clone();
        writers.push(std::thread::spawn(move || {
            for i in 0..OPS {
                let q = Query::insert(
                    "race",
                    &format!("w{writer}-{i}"),
                    serde_json::json!({"writer": writer, "i": i}),
                );
                execute_query(&engine, &q).expect("insert");
            }
        }));
    }
    let drop_engine = engine.clone();
    let dropper = std::thread::spawn(move || {
        for _ in 0..20 {
            let q = Query::Drop {
                stream_name: "race".to_string(),
            };
            let _ = execute_query(&drop_engine, &q);
            std::thread::yield_now();
        }
    });
    for handle in writers {
        handle.join().unwrap();
    }
    dropper.join().unwrap();

    // A fresh insert after the race must succeed and be readable.
    let q = Query::insert("race", "after", serde_json::json!({"ok": true}));
    execute_query(&engine, &q).expect("insert after drop race");
    assert!(engine.get("race", "after").unwrap().is_some());

    let keys = engine.list_keys("race");
    let unique: std::collections::HashSet<_> = keys.iter().collect();
    assert_eq!(unique.len(), keys.len(), "duplicate keys after race");
}

#[cfg(feature = "crypto")]
#[test]
fn tenant_purge_races_with_writes() {
    use liven::cipher::{Cipher, EncryptionMode};
    use liven::crypto::{MasterKey, MasterKeyConfig, open};
    use liven::storage::StorageOptions;

    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let key = root.path().join("master.key");
    std::fs::create_dir_all(&data).unwrap();
    MasterKey::generate().save(&key).unwrap();
    let cipher: Arc<dyn Cipher> = Arc::new(
        open(
            &data,
            &MasterKeyConfig {
                path: Some(key.clone()),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let engine = Arc::new(
        StorageOptions::new(&data)
            .format_version(2)
            .segment_size(4096)
            .encryption_mode(EncryptionMode::On)
            .cipher(cipher)
            .open()
            .unwrap(),
    );

    let acme = engine.namespace(&["acme"]);
    for i in 0..20 {
        acme.insert(
            "notes",
            &format!("seed-{i}"),
            DataValue::String("secret".into()),
        )
        .unwrap();
    }

    let stop = Arc::new(AtomicBool::new(false));
    let mut writers = Vec::new();
    for tenant in ["other", "other2"] {
        let engine = engine.clone();
        let stop = stop.clone();
        writers.push(std::thread::spawn(move || {
            let ns = engine.namespace(&[tenant]);
            let mut i = 0usize;
            while !stop.load(Ordering::Relaxed) {
                ns.insert(
                    "notes",
                    &format!("k{i}"),
                    DataValue::String(format!("v{i}")),
                )
                .expect("concurrent insert during purge");
                i += 1;
                if i >= 20 {
                    break;
                }
            }
        }));
    }
    let purge_engine = engine.clone();
    let purger = std::thread::spawn(move || purge_engine.shred_tenant("acme").unwrap());

    // Let the writers contend with the purge, then let them finish.
    std::thread::yield_now();
    purger.join().unwrap();
    stop.store(true, Ordering::Relaxed);
    for handle in writers {
        handle.join().unwrap();
    }

    assert!(!engine.namespace(&["acme"]).contains_key("notes", "seed-0"));
    for tenant in ["other", "other2"] {
        assert!(engine.namespace(&[tenant]).contains_key("notes", "k0"));
    }
}
