#![cfg(feature = "server")]
//! Authentication lookup correctness, index synchronization and scaling.

use liven::client::LivenClient;
use liven::codec::LivenFrame;
use liven::config::{
    AppConfig, AuthKeyConfig, LimitsConfig, SecurityConfig, ServerConfig, StorageConfig,
};
use liven::server::{AuthKeyRecord, lookup_auth_record_for_key_id, lookup_key_by_hash, run_server};
use liven::storage::{StorageEngine, StorageOptions, auth_lookup_probe, reset_auth_lookup_probe};
use liven::types::DataValue;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const ADMIN_KEY: &str = "admin-key-for-auth-lookup-tests-0123456789abcdef0123456789";

fn raw_key(i: usize) -> String {
    format!("auth-lookup-test-raw-key-{i:06}-0123456789abcdef")
}

fn hash_hex(raw: &str) -> String {
    liven::security::hex_encode(blake3::hash(raw.as_bytes()).as_bytes())
}

fn key_record(key_id: &str, role: &str, raw: &str) -> AuthKeyRecord {
    AuthKeyRecord {
        key_id: key_id.to_string(),
        role: role.to_string(),
        auth_key: hash_hex(raw),
        status: "active".to_string(),
        allowed_tags: Vec::new(),
        stream_rules: Vec::new(),
    }
}

fn append_key(engine: &StorageEngine, key_id: &str, role: &str, raw: &str) {
    let rec = key_record(key_id, role, raw);
    engine
        .append(
            "auth_keys",
            key_id,
            DataValue::String(serde_json::to_string(&rec).unwrap()),
            false,
        )
        .unwrap();
}

#[test]
fn storage_auth_lookup_is_indexed_and_syncs_with_mutations() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageOptions::new(dir.path())
        .max_index_ram_bytes(64 * 1024 * 1024)
        .open()
        .unwrap();

    let raw1 = raw_key(1);
    let raw2 = raw_key(2);
    append_key(&engine, "key-1", "admin", &raw1);
    append_key(&engine, "key-2", "read-only", &raw2);

    reset_auth_lookup_probe();
    let found = lookup_key_by_hash(&engine, &hash_hex(&raw1)).expect("hash hit");
    assert_eq!(found.key_id, "key-1");
    assert_eq!(
        auth_lookup_probe(),
        (0, 1),
        "lookup must not list auth_keys"
    );

    reset_auth_lookup_probe();
    assert!(lookup_key_by_hash(&engine, &"f".repeat(64)).is_none());
    assert_eq!(
        auth_lookup_probe(),
        (0, 0),
        "unknown hash must not scan or fetch auth records"
    );

    reset_auth_lookup_probe();
    let by_id = lookup_auth_record_for_key_id(&engine, "key-2").expect("key_id hit");
    assert_eq!(by_id.auth_key, hash_hex(&raw2));
    assert_eq!(auth_lookup_probe(), (0, 1));

    reset_auth_lookup_probe();
    assert!(lookup_auth_record_for_key_id(&engine, "missing-id").is_none());
    assert_eq!(auth_lookup_probe(), (0, 0));

    // A record stored under a storage key that differs from its JSON key_id
    // remains reachable by both indexed lookups.
    let raw_alias = raw_key(3);
    let alias = key_record("field-id", "read-only", &raw_alias);
    engine
        .append(
            "auth_keys",
            "storage-alias",
            DataValue::String(serde_json::to_string(&alias).unwrap()),
            false,
        )
        .unwrap();
    assert_eq!(
        lookup_key_by_hash(&engine, &hash_hex(&raw_alias))
            .unwrap()
            .key_id,
        "field-id"
    );
    assert_eq!(
        lookup_auth_record_for_key_id(&engine, "field-id")
            .unwrap()
            .auth_key,
        hash_hex(&raw_alias)
    );

    // Credential rotation (replace with a new hash) removes the old hash.
    let raw1_new = raw_key(11);
    let rotated = key_record("key-1", "write-delete", &raw1_new);
    engine
        .replace(
            "auth_keys",
            "key-1",
            DataValue::String(serde_json::to_string(&rotated).unwrap()),
        )
        .unwrap();
    assert!(lookup_key_by_hash(&engine, &hash_hex(&raw1)).is_none());
    let hit = lookup_key_by_hash(&engine, &hash_hex(&raw1_new)).expect("rotated hash");
    assert_eq!(hit.role, "write-delete");
    assert_eq!(
        lookup_auth_record_for_key_id(&engine, "key-1")
            .unwrap()
            .auth_key,
        hash_hex(&raw1_new)
    );

    // Revoked records remain visible by hash (for auth_revoked errors) but are
    // rejected by key-id lookup.
    let mut revoked = key_record("key-2", "read-only", &raw2);
    revoked.status = "revoked".to_string();
    engine
        .append(
            "auth_keys",
            "key-2",
            DataValue::String(serde_json::to_string(&revoked).unwrap()),
            false,
        )
        .unwrap();
    assert_eq!(
        lookup_key_by_hash(&engine, &hash_hex(&raw2))
            .unwrap()
            .status,
        "revoked"
    );
    assert!(lookup_auth_record_for_key_id(&engine, "key-2").is_none());

    // Tombstone deletion removes both lookup entries.
    engine
        .append("auth_keys", "key-2", DataValue::Null, true)
        .unwrap();
    reset_auth_lookup_probe();
    assert!(lookup_key_by_hash(&engine, &hash_hex(&raw2)).is_none());
    assert_eq!(auth_lookup_probe(), (0, 0));
    assert!(lookup_auth_record_for_key_id(&engine, "key-2").is_none());

    // Malformed overwrite fails closed and clears the previous mapping.
    engine
        .append(
            "auth_keys",
            "key-1",
            DataValue::String("not-json".to_string()),
            false,
        )
        .unwrap();
    assert!(lookup_key_by_hash(&engine, &hash_hex(&raw1_new)).is_none());
    assert!(lookup_auth_record_for_key_id(&engine, "key-1").is_none());
    // Restoring a valid record makes it authenticable again.
    append_key(&engine, "key-1", "admin", &raw1_new);
    assert_eq!(
        lookup_key_by_hash(&engine, &hash_hex(&raw1_new))
            .unwrap()
            .role,
        "admin"
    );

    // Batch creation and batch deletion keep the index in sync.
    let raw_b1 = raw_key(21);
    let raw_b2 = raw_key(22);
    let batch = vec![
        (
            "auth_keys".to_string(),
            "batch-1".to_string(),
            DataValue::String(
                serde_json::to_string(&key_record("batch-1", "write", &raw_b1)).unwrap(),
            ),
        ),
        (
            "auth_keys".to_string(),
            "batch-2".to_string(),
            DataValue::String(
                serde_json::to_string(&key_record("batch-2", "write", &raw_b2)).unwrap(),
            ),
        ),
    ];
    engine.append_batch(batch).unwrap();
    assert!(lookup_key_by_hash(&engine, &hash_hex(&raw_b1)).is_some());
    assert!(lookup_key_by_hash(&engine, &hash_hex(&raw_b2)).is_some());
    engine
        .append_tombstone_batch("auth_keys", &["batch-1".to_string(), "batch-2".to_string()])
        .unwrap();
    assert!(lookup_key_by_hash(&engine, &hash_hex(&raw_b1)).is_none());
    assert!(lookup_key_by_hash(&engine, &hash_hex(&raw_b2)).is_none());

    // Reopening rebuilds the derived index from recovered live records.
    drop(engine);
    let reopened = StorageOptions::new(dir.path())
        .max_index_ram_bytes(64 * 1024 * 1024)
        .open()
        .unwrap();
    reset_auth_lookup_probe();
    let hit = lookup_key_by_hash(&reopened, &hash_hex(&raw1_new)).expect("after reopen");
    assert_eq!(hit.key_id, "key-1");
    assert_eq!(auth_lookup_probe(), (0, 1));
    assert!(lookup_key_by_hash(&reopened, &hash_hex(&raw2)).is_none());
    assert!(
        lookup_auth_record_for_key_id(&reopened, "field-id").is_some(),
        "alias record should survive reopen"
    );
}

#[test]
fn large_auth_collection_lookup_work_is_independent_of_position() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageOptions::new(dir.path())
        .max_index_ram_bytes(128 * 1024 * 1024)
        .open()
        .unwrap();

    let n = 2000usize;
    let mut raw_keys = Vec::with_capacity(n);
    let mut batch = Vec::with_capacity(500);
    for i in 0..n {
        let raw = raw_key(i);
        let key_id = format!("bulk-{i:05}");
        let rec = key_record(&key_id, if i == 0 { "admin" } else { "read-only" }, &raw);
        raw_keys.push(raw);
        batch.push((
            "auth_keys".to_string(),
            key_id,
            DataValue::String(serde_json::to_string(&rec).unwrap()),
        ));
        if batch.len() == 500 {
            engine.append_batch(std::mem::take(&mut batch)).unwrap();
        }
    }
    if !batch.is_empty() {
        engine.append_batch(batch).unwrap();
    }

    for (label, idx) in [("first", 0), ("middle", n / 2), ("last", n - 1)] {
        reset_auth_lookup_probe();
        let rec = lookup_key_by_hash(&engine, &hash_hex(&raw_keys[idx]))
            .unwrap_or_else(|| panic!("{label} hash lookup failed"));
        assert_eq!(rec.key_id, format!("bulk-{idx:05}"));
        assert_eq!(
            auth_lookup_probe(),
            (0, 1),
            "{label} lookup must do one record fetch and no list_keys scan"
        );

        reset_auth_lookup_probe();
        let rec = lookup_auth_record_for_key_id(&engine, &format!("bulk-{idx:05}"))
            .unwrap_or_else(|| panic!("{label} key_id lookup failed"));
        assert_eq!(rec.key_id, format!("bulk-{idx:05}"));
        assert_eq!(
            auth_lookup_probe(),
            (0, 1),
            "{label} key_id lookup must do one record fetch and no list_keys scan"
        );
    }

    reset_auth_lookup_probe();
    assert!(lookup_key_by_hash(&engine, &"0".repeat(64)).is_none());
    assert_eq!(auth_lookup_probe(), (0, 0));
    reset_auth_lookup_probe();
    assert!(lookup_auth_record_for_key_id(&engine, "bulk-missing").is_none());
    assert_eq!(auth_lookup_probe(), (0, 0));
}

#[test]
fn failed_auth_key_write_does_not_publish_index_entry() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageOptions::new(dir.path())
        .max_index_ram_bytes(2000)
        .open()
        .unwrap();

    let mut accepted = Vec::new();
    let mut rejected_key = None;
    let mut charge_before_reject = 0u64;
    for i in 0..100 {
        let raw = raw_key(i);
        let key_id = format!("fit-{i:03}");
        let rec = key_record(&key_id, "read-only", &raw);
        let charge_before = engine.auth_index_charged_bytes();
        match engine.append(
            "auth_keys",
            &key_id,
            DataValue::String(serde_json::to_string(&rec).unwrap()),
            false,
        ) {
            Ok(_) => {
                assert!(engine.auth_index_charged_bytes() > charge_before);
                accepted.push(raw);
            }
            Err(_) => {
                rejected_key = Some((key_id, raw));
                charge_before_reject = charge_before;
                break;
            }
        }
    }
    let (rejected_id, rejected_raw) = rejected_key.expect("index budget must reject a write");
    assert!(!accepted.is_empty());
    assert_eq!(
        engine.auth_index_charged_bytes(),
        charge_before_reject,
        "rejected write must not charge the index"
    );
    assert!(engine.get("auth_keys", &rejected_id).unwrap().is_none());
    assert!(!engine.list_keys("auth_keys").contains(&rejected_id));
    assert!(lookup_key_by_hash(&engine, &hash_hex(&rejected_raw)).is_none());
    assert!(lookup_auth_record_for_key_id(&engine, &rejected_id).is_none());
    assert!(lookup_key_by_hash(&engine, &hash_hex(&accepted[0])).is_some());
}

#[test]
fn rejected_auth_batch_persists_nothing_and_keeps_charge() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageOptions::new(dir.path())
        .max_index_ram_bytes(2000)
        .open()
        .unwrap();
    let batch: Vec<(String, String, DataValue)> = (0..100)
        .map(|i| {
            let key_id = format!("reject-{i:03}");
            (
                "auth_keys".to_string(),
                key_id.clone(),
                DataValue::String(duplicate_json(
                    &key_id,
                    "read-only",
                    &raw_key(1200 + i),
                    "active",
                )),
            )
        })
        .collect();
    assert!(
        engine.append_batch(batch).is_err(),
        "batch must be rejected atomically when the auth index does not fit"
    );
    assert_eq!(engine.auth_index_charged_bytes(), 0);
    assert!(engine.list_keys("auth_keys").is_empty());
    assert!(lookup_key_by_hash(&engine, &hash_hex(&raw_key(1200))).is_none());
    assert!(lookup_auth_record_for_key_id(&engine, "reject-000").is_none());
}

#[test]
fn auth_lookup_survives_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageOptions::new(dir.path())
        .segment_size(1024)
        .max_index_ram_bytes(64 * 1024 * 1024)
        .open()
        .unwrap();

    let raw_auth = raw_key(99);
    append_key(&engine, "compact-auth", "admin", &raw_auth);
    // Force multiple segments so the auth record can be relocated by compaction.
    for i in 0..30 {
        engine
            .append(
                "filler",
                &format!("f{i}"),
                DataValue::String("x".repeat(400)),
                false,
            )
            .unwrap();
    }
    assert!(
        engine.metrics().unwrap().2 >= 2,
        "multiple segments required"
    );
    engine.compact().unwrap();
    assert_eq!(
        lookup_key_by_hash(&engine, &hash_hex(&raw_auth))
            .expect("auth lookup after compaction")
            .key_id,
        "compact-auth"
    );
    assert!(
        lookup_auth_record_for_key_id(&engine, "compact-auth")
            .expect("key_id lookup after compaction")
            .auth_key
            == hash_hex(&raw_auth)
    );

    drop(engine);
    let reopened = StorageOptions::new(dir.path())
        .segment_size(1024)
        .max_index_ram_bytes(64 * 1024 * 1024)
        .open()
        .unwrap();
    assert!(lookup_key_by_hash(&reopened, &hash_hex(&raw_auth)).is_some());
}

#[test]
fn concurrent_auth_lookups_observe_revocation_and_rotation_boundary() {
    use std::sync::{
        Arc as StdArc, Barrier,
        atomic::{AtomicBool, Ordering},
    };

    let dir = tempfile::tempdir().unwrap();
    let engine = StdArc::new(
        StorageOptions::new(dir.path())
            .max_index_ram_bytes(64 * 1024 * 1024)
            .open()
            .unwrap(),
    );
    let raw_v1 = raw_key(301);
    let raw_v2 = raw_key(302);
    append_key(&engine, "concurrent", "admin", &raw_v1);
    let v1_hash = hash_hex(&raw_v1);
    let v2_hash = hash_hex(&raw_v2);

    let barrier = StdArc::new(Barrier::new(3));
    let rotated = StdArc::new(AtomicBool::new(false));
    let mut readers = Vec::new();
    for _ in 0..2 {
        let engine = engine.clone();
        let barrier = barrier.clone();
        let rotated = rotated.clone();
        let v1_hash = v1_hash.clone();
        let v2_hash = v2_hash.clone();
        readers.push(std::thread::spawn(move || {
            barrier.wait();
            let mut in_flight_ok = 0usize;
            while !rotated.load(Ordering::Acquire) {
                if lookup_key_by_hash(&engine, &v1_hash).is_some() {
                    in_flight_ok += 1;
                }
            }
            // After the rotation returns, subsequent lookups must see only the
            // new credential and reject the old one.
            assert!(lookup_key_by_hash(&engine, &v1_hash).is_none());
            assert!(lookup_key_by_hash(&engine, &v2_hash).is_some());
            in_flight_ok
        }));
    }
    barrier.wait();
    let rotated_rec = key_record("concurrent", "read-only", &raw_v2);
    engine
        .replace(
            "auth_keys",
            "concurrent",
            DataValue::String(serde_json::to_string(&rotated_rec).unwrap()),
        )
        .unwrap();
    rotated.store(true, Ordering::Release);
    for reader in readers {
        let _ = reader.join().unwrap();
    }
    assert!(lookup_key_by_hash(&engine, &v1_hash).is_none());
    assert_eq!(
        lookup_key_by_hash(&engine, &v2_hash).unwrap().role,
        "read-only"
    );

    // Concurrent revocation: subsequent lookups after revoke returns reject.
    let revoked_rec = AuthKeyRecord {
        status: "revoked".to_string(),
        ..rotated_rec
    };
    engine
        .replace(
            "auth_keys",
            "concurrent",
            DataValue::String(serde_json::to_string(&revoked_rec).unwrap()),
        )
        .unwrap();
    assert_eq!(
        lookup_key_by_hash(&engine, &v2_hash).unwrap().status,
        "revoked"
    );
    assert!(lookup_auth_record_for_key_id(&engine, "concurrent").is_none());
}

fn duplicate_json(key_id: &str, role: &str, raw: &str, status: &str) -> String {
    let mut rec = key_record(key_id, role, raw);
    rec.status = status.to_string();
    serde_json::to_string(&rec).unwrap()
}

#[test]
fn duplicate_auth_mappings_preserve_candidate_order_and_fail_closed() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageOptions::new(dir.path())
        .max_index_ram_bytes(64 * 1024 * 1024)
        .open()
        .unwrap();

    let raw = raw_key(501);
    let hash = hash_hex(&raw);
    // Two records share one credential hash. The lexicographically first
    // storage key (`a`) is revoked; the length-prefixed index encoding must
    // preserve the same ordering as the old list_keys scan.
    engine
        .append(
            "auth_keys",
            "a",
            DataValue::String(duplicate_json("field-a", "admin", &raw, "revoked")),
            false,
        )
        .unwrap();
    engine
        .append(
            "auth_keys",
            "aa-longer-key",
            DataValue::String(duplicate_json("field-aa", "admin", &raw, "active")),
            false,
        )
        .unwrap();

    let first = lookup_key_by_hash(&engine, &hash).expect("first candidate");
    assert_eq!(first.key_id, "field-a");
    assert_eq!(first.status, "revoked");
    assert!(lookup_auth_record_for_key_id(&engine, "field-a").is_none());
    assert_eq!(
        lookup_auth_record_for_key_id(&engine, "field-aa")
            .expect("second key_id")
            .key_id,
        "field-aa"
    );

    // A malformed replacement of the first candidate removes only that
    // candidate's mapping; the second active record remains reachable.
    engine
        .append(
            "auth_keys",
            "a",
            DataValue::String("not-json".to_string()),
            false,
        )
        .unwrap();
    let fallback = lookup_key_by_hash(&engine, &hash).expect("remaining candidate");
    assert_eq!(fallback.key_id, "field-aa");
    assert_eq!(fallback.status, "active");

    // Deleting that candidate leaves nothing to authenticate.
    engine
        .append("auth_keys", "aa-longer-key", DataValue::Null, true)
        .unwrap();
    assert!(lookup_key_by_hash(&engine, &hash).is_none());

    // Duplicate key_id fields across different storage keys follow the same
    // first-candidate ordering and fail closed when the first is revoked.
    let raw_id = raw_key(502);
    let id_hash = hash_hex(&raw_id);
    engine
        .append(
            "auth_keys",
            "b",
            DataValue::String(duplicate_json("shared-id", "admin", &raw_id, "active")),
            false,
        )
        .unwrap();
    engine
        .append(
            "auth_keys",
            "bb-longer-key",
            DataValue::String(duplicate_json("shared-id", "admin", &raw_id, "revoked")),
            false,
        )
        .unwrap();
    assert_eq!(
        lookup_auth_record_for_key_id(&engine, "shared-id")
            .expect("first key_id candidate")
            .status,
        "active"
    );
    assert!(lookup_key_by_hash(&engine, &id_hash).is_some());

    // Deleting the first candidate exposes the revoked second record, which
    // must not authenticate.
    engine
        .append("auth_keys", "b", DataValue::Null, true)
        .unwrap();
    assert!(lookup_auth_record_for_key_id(&engine, "shared-id").is_none());
    assert_eq!(
        lookup_key_by_hash(&engine, &id_hash).unwrap().status,
        "revoked"
    );

    // Reopening rebuilds the index with identical duplicate ordering.
    engine
        .append(
            "auth_keys",
            "c",
            DataValue::String(duplicate_json("field-c", "admin", &raw_key(503), "active")),
            false,
        )
        .unwrap();
    let raw_reopen = raw_key(504);
    let reopen_hash = hash_hex(&raw_reopen);
    engine
        .append(
            "auth_keys",
            "d",
            DataValue::String(duplicate_json("field-d", "admin", &raw_reopen, "active")),
            false,
        )
        .unwrap();
    engine
        .append(
            "auth_keys",
            "dd-longer",
            DataValue::String(duplicate_json("field-dd", "admin", &raw_reopen, "revoked")),
            false,
        )
        .unwrap();
    drop(engine);
    let reopened = StorageOptions::new(dir.path())
        .max_index_ram_bytes(64 * 1024 * 1024)
        .open()
        .unwrap();
    assert_eq!(
        lookup_key_by_hash(&reopened, &reopen_hash)
            .expect("first candidate after reopen")
            .key_id,
        "field-d"
    );
}

#[test]
fn auth_index_charge_accounts_mutations_and_batches() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageOptions::new(dir.path())
        .max_index_ram_bytes(64 * 1024 * 1024)
        .open()
        .unwrap();
    assert_eq!(engine.auth_index_charged_bytes(), 0);

    let raw1 = raw_key(601);
    append_key(&engine, "k-1", "admin", &raw1);
    let first = engine.auth_index_charged_bytes();
    assert!(first > 0, "insert must charge the auth lookup index");

    // Re-appending identical fields must not change the charge.
    append_key(&engine, "k-1", "admin", &raw1);
    assert_eq!(engine.auth_index_charged_bytes(), first);

    // Duplicate hash adds a candidate reference and its record mapping;
    // removing it releases exactly that extra charge.
    append_key(&engine, "k-2", "read-only", &raw1);
    let duplicate = engine.auth_index_charged_bytes();
    assert!(duplicate > first);
    engine
        .append("auth_keys", "k-2", DataValue::Null, true)
        .unwrap();
    assert_eq!(engine.auth_index_charged_bytes(), first);

    // Credential rotation replaces the hash mapping and key-id mapping.
    let rotated_raw = raw_key(603);
    engine
        .replace(
            "auth_keys",
            "k-1",
            DataValue::String(duplicate_json("k-1", "read-only", &rotated_raw, "active")),
        )
        .unwrap();
    let rotated = engine.auth_index_charged_bytes();
    assert!(rotated > 0);
    assert!(lookup_key_by_hash(&engine, &hash_hex(&raw1)).is_none());
    assert!(lookup_key_by_hash(&engine, &hash_hex(&rotated_raw)).is_some());

    // Tombstone deletion releases the full record charge.
    engine
        .append("auth_keys", "k-1", DataValue::Null, true)
        .unwrap();
    assert_eq!(engine.auth_index_charged_bytes(), 0);

    // A batch with duplicate hash and key_id fields must charge exactly as
    // the same records appended sequentially.
    let dir_seq = tempfile::tempdir().unwrap();
    let seq = StorageOptions::new(dir_seq.path())
        .max_index_ram_bytes(64 * 1024 * 1024)
        .open()
        .unwrap();
    let dir_batch = tempfile::tempdir().unwrap();
    let batched = StorageOptions::new(dir_batch.path())
        .max_index_ram_bytes(64 * 1024 * 1024)
        .open()
        .unwrap();
    let b_raw1 = raw_key(611);
    let b_raw2 = raw_key(612);
    let records = vec![
        (
            "alpha".to_string(),
            duplicate_json("alpha", "admin", &b_raw1, "active"),
        ),
        (
            "alpha-longer".to_string(),
            duplicate_json("shared", "admin", &b_raw1, "active"),
        ),
        (
            "beta".to_string(),
            duplicate_json("shared", "read-only", &b_raw2, "active"),
        ),
    ];
    for (key, json) in &records {
        seq.append("auth_keys", key, DataValue::String(json.clone()), false)
            .unwrap();
    }
    batched
        .append_batch(
            records
                .iter()
                .map(|(k, j)| {
                    (
                        "auth_keys".to_string(),
                        k.clone(),
                        DataValue::String(j.clone()),
                    )
                })
                .collect(),
        )
        .unwrap();
    assert_eq!(
        batched.auth_index_charged_bytes(),
        seq.auth_index_charged_bytes(),
        "batch projection must match sequential application"
    );
    assert_eq!(
        lookup_key_by_hash(&batched, &hash_hex(&b_raw1))
            .unwrap()
            .key_id,
        lookup_key_by_hash(&seq, &hash_hex(&b_raw1)).unwrap().key_id
    );
    assert_eq!(
        lookup_auth_record_for_key_id(&batched, "shared")
            .unwrap()
            .auth_key,
        lookup_auth_record_for_key_id(&seq, "shared")
            .unwrap()
            .auth_key
    );

    // Duplicate keys in one batch are last-writer-wins for both charge and
    // lookup, matching sequential overwrites.
    let dir_dup_seq = tempfile::tempdir().unwrap();
    let dup_seq = StorageOptions::new(dir_dup_seq.path())
        .max_index_ram_bytes(64 * 1024 * 1024)
        .open()
        .unwrap();
    let dir_dup_batch = tempfile::tempdir().unwrap();
    let dup_batch = StorageOptions::new(dir_dup_batch.path())
        .max_index_ram_bytes(64 * 1024 * 1024)
        .open()
        .unwrap();
    let dup_old = raw_key(621);
    let dup_new = raw_key(622);
    dup_seq
        .append(
            "auth_keys",
            "dup",
            DataValue::String(duplicate_json("dup", "admin", &dup_old, "active")),
            false,
        )
        .unwrap();
    dup_seq
        .append(
            "auth_keys",
            "dup",
            DataValue::String(duplicate_json("dup", "read-only", &dup_new, "active")),
            false,
        )
        .unwrap();
    dup_batch
        .append_batch(vec![
            (
                "auth_keys".to_string(),
                "dup".to_string(),
                DataValue::String(duplicate_json("dup", "admin", &dup_old, "active")),
            ),
            (
                "auth_keys".to_string(),
                "dup".to_string(),
                DataValue::String(duplicate_json("dup", "read-only", &dup_new, "active")),
            ),
        ])
        .unwrap();
    assert_eq!(
        dup_batch.auth_index_charged_bytes(),
        dup_seq.auth_index_charged_bytes()
    );
    assert!(lookup_key_by_hash(&dup_batch, &hash_hex(&dup_old)).is_none());
    assert_eq!(
        lookup_key_by_hash(&dup_batch, &hash_hex(&dup_new))
            .unwrap()
            .role,
        "read-only"
    );
}

#[test]
fn auth_index_charge_released_by_drop_and_retention() {
    // Drop stream clears the derived index and releases its charge.
    let drop_dir = tempfile::tempdir().unwrap();
    let drop_engine = StorageOptions::new(drop_dir.path())
        .max_index_ram_bytes(64 * 1024 * 1024)
        .open()
        .unwrap();
    append_key(&drop_engine, "drop-1", "admin", &raw_key(701));
    append_key(&drop_engine, "drop-2", "read-only", &raw_key(702));
    assert!(drop_engine.auth_index_charged_bytes() > 0);
    liven::executor::execute_query(
        &drop_engine,
        &liven::types::Query::Drop {
            stream_name: "auth_keys".to_string(),
        },
    )
    .unwrap();
    assert_eq!(drop_engine.auth_index_charged_bytes(), 0);
    assert!(lookup_key_by_hash(&drop_engine, &hash_hex(&raw_key(701))).is_none());
    assert!(lookup_auth_record_for_key_id(&drop_engine, "drop-2").is_none());

    // Retention expiry of the sealed segment releases the auth index charge.
    let ret_dir = tempfile::tempdir().unwrap();
    let ret_engine = StorageOptions::new(ret_dir.path())
        .segment_size(1024)
        .max_index_ram_bytes(64 * 1024 * 1024)
        .open()
        .unwrap();
    let ret_raw = raw_key(711);
    append_key(&ret_engine, "ret-1", "admin", &ret_raw);
    for i in 0..30 {
        ret_engine
            .append(
                "filler",
                &format!("f{i}"),
                DataValue::String("x".repeat(400)),
                false,
            )
            .unwrap();
    }
    assert!(
        ret_engine.metrics().unwrap().2 >= 2,
        "multiple segments required"
    );
    assert!(ret_engine.auth_index_charged_bytes() > 0);
    ret_engine.set_default_retention(1);
    std::thread::sleep(Duration::from_millis(20));
    let report = ret_engine.enforce_retention().unwrap();
    assert!(report.deleted_segments >= 1);
    assert_eq!(ret_engine.auth_index_charged_bytes(), 0);
    assert!(lookup_key_by_hash(&ret_engine, &hash_hex(&ret_raw)).is_none());
    assert!(lookup_auth_record_for_key_id(&ret_engine, "ret-1").is_none());
}

#[test]
fn auth_lookup_rebuilds_after_snapshot_and_memory_budget_reopen() {
    use liven::storage::RecoveryMode;
    use std::sync::atomic::Ordering;

    let dir = tempfile::tempdir().unwrap();
    let mut raw_keys = Vec::new();
    let expected_charge;
    {
        let engine = StorageOptions::new(dir.path())
            .max_index_ram_bytes(64 * 1024 * 1024)
            .open()
            .unwrap();
        for i in 0..25 {
            let raw = raw_key(800 + i);
            append_key(&engine, &format!("snap-{i:03}"), "admin", &raw);
            raw_keys.push(raw);
        }
        engine.write_snapshot().unwrap().expect("snapshot");
        // Records after the snapshot cut are replayed from the log tail.
        for i in 25..50 {
            let raw = raw_key(800 + i);
            append_key(&engine, &format!("snap-{i:03}"), "read-only", &raw);
            raw_keys.push(raw);
        }
        expected_charge = engine.auth_index_charged_bytes();
        assert!(expected_charge > 0);
    }

    let reopened = StorageOptions::new(dir.path())
        .max_index_ram_bytes(64 * 1024 * 1024)
        .open()
        .unwrap();
    assert!(reopened.loaded_snapshot_watermark().is_some());
    assert_eq!(reopened.auth_index_charged_bytes(), expected_charge);
    reset_auth_lookup_probe();
    assert_eq!(
        lookup_key_by_hash(&reopened, &hash_hex(&raw_keys[0]))
            .expect("snapshot record")
            .key_id,
        "snap-000"
    );
    assert_eq!(auth_lookup_probe(), (0, 1));
    reset_auth_lookup_probe();
    assert_eq!(
        lookup_key_by_hash(&reopened, &hash_hex(&raw_keys[49]))
            .expect("tail record")
            .key_id,
        "snap-049"
    );
    assert_eq!(auth_lookup_probe(), (0, 1));
    assert_eq!(
        lookup_auth_record_for_key_id(&reopened, "snap-025")
            .expect("alias field lookup")
            .role,
        "read-only"
    );

    // Reopening with a tight budget: Default loads existing records (and
    // rejects new growth), while Strict refuses to open.
    let total = reopened.index_ram_bytes.load(Ordering::SeqCst);
    let auth_charge = reopened.auth_index_charged_bytes();
    assert!(total > auth_charge);
    drop(reopened);
    let tight = total - auth_charge / 2;
    assert!(tight < total && tight > total - auth_charge);

    let default_opened = StorageOptions::new(dir.path())
        .max_index_ram_bytes(tight)
        .open()
        .unwrap();
    assert_eq!(default_opened.auth_index_charged_bytes(), auth_charge);
    assert!(lookup_key_by_hash(&default_opened, &hash_hex(&raw_keys[0])).is_some());
    let rejected = default_opened.append(
        "auth_keys",
        "over-budget",
        DataValue::String(duplicate_json(
            "over-budget",
            "admin",
            &raw_key(999),
            "active",
        )),
        false,
    );
    assert!(rejected.is_err(), "growth past the budget must be rejected");
    assert!(lookup_key_by_hash(&default_opened, &hash_hex(&raw_key(999))).is_none());
    assert!(lookup_key_by_hash(&default_opened, &hash_hex(&raw_keys[0])).is_some());
    drop(default_opened);

    let strict_err = StorageOptions::new(dir.path())
        .recovery_mode(RecoveryMode::Strict)
        .max_index_ram_bytes(tight)
        .open()
        .err()
        .expect("strict recovery must refuse an over-budget auth index");
    assert!(
        matches!(
            strict_err,
            liven::error::LivenError::IndexRamLimitExceeded { .. }
        ),
        "unexpected strict reopen error: {strict_err}"
    );
}

#[test]
fn unreadable_selected_auth_candidate_fails_closed_without_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageOptions::new(dir.path())
        .segment_size(1024)
        .max_index_ram_bytes(64 * 1024 * 1024)
        .open()
        .unwrap();

    let raw = raw_key(901);
    let hash = hash_hex(&raw);
    engine
        .append(
            "auth_keys",
            "a",
            DataValue::String(duplicate_json("field-first", "admin", &raw, "active")),
            false,
        )
        .unwrap();
    for i in 0..30 {
        engine
            .append(
                "filler",
                &format!("f{i}"),
                DataValue::String("x".repeat(400)),
                false,
            )
            .unwrap();
    }
    assert!(engine.metrics().unwrap().2 >= 2);
    engine
        .append(
            "auth_keys",
            "bb-longer",
            DataValue::String(duplicate_json("field-second", "admin", &raw, "active")),
            false,
        )
        .unwrap();

    // Locate and corrupt the segment holding the first (selected) candidate.
    let mut corrupted = false;
    for entry in std::fs::read_dir(dir.path()).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().and_then(|s| s.to_str()) != Some("liven") {
            continue;
        }
        let bytes = std::fs::read(&path).unwrap();
        if bytes
            .windows("field-first".len())
            .any(|w| w == b"field-first")
        {
            std::fs::write(&path, vec![0xFFu8; bytes.len()]).unwrap();
            corrupted = true;
            break;
        }
    }
    assert!(corrupted, "expected segment containing first auth record");

    reset_auth_lookup_probe();
    assert!(
        lookup_key_by_hash(&engine, &hash).is_none(),
        "unreadable selected candidate must fail closed"
    );
    assert_eq!(
        auth_lookup_probe(),
        (0, 1),
        "lookup must not fall back to another duplicate candidate"
    );

    // The duplicate in a different segment remains independently readable.
    reset_auth_lookup_probe();
    assert_eq!(
        lookup_auth_record_for_key_id(&engine, "field-second")
            .expect("second candidate still readable")
            .key_id,
        "field-second"
    );
    assert_eq!(auth_lookup_probe(), (0, 1));
}

#[cfg(feature = "crypto")]
#[test]
fn auth_lookup_survives_encrypted_reopen_and_snapshot() {
    use liven::cipher::EncryptionMode;
    use liven::crypto::{MasterKey, MasterKeyConfig, open};

    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let key = root.path().join("master.key");
    std::fs::create_dir_all(&data).unwrap();
    MasterKey::generate().save(&key).unwrap();
    let encrypted_options = || {
        let cipher = open(
            &data,
            &MasterKeyConfig {
                path: Some(key.clone()),
                ..Default::default()
            },
        )
        .unwrap();
        StorageOptions::new(&data)
            .format_version(2)
            .encryption_mode(EncryptionMode::On)
            .max_index_ram_bytes(64 * 1024 * 1024)
            .cipher(Arc::new(cipher))
    };

    let raw1 = raw_key(1001);
    let raw2 = raw_key(1002);
    {
        let engine = encrypted_options().open().unwrap();
        append_key(&engine, "enc-1", "admin", &raw1);
        append_key(&engine, "enc-2", "read-only", &raw2);
        assert_eq!(
            lookup_key_by_hash(&engine, &hash_hex(&raw1))
                .unwrap()
                .key_id,
            "enc-1"
        );
        engine.write_snapshot().unwrap().expect("snapshot");
        // Rotate after snapshot: the tail replay must rebuild the new hash.
        let raw1_rotated = raw_key(1003);
        engine
            .replace(
                "auth_keys",
                "enc-1",
                DataValue::String(duplicate_json("enc-1", "admin", &raw1_rotated, "active")),
            )
            .unwrap();
        raw_keys_checked(&engine, &raw1_rotated, &raw1, &raw2);
    }
    let reopened = encrypted_options().open().unwrap();
    assert!(reopened.loaded_snapshot_watermark().is_some());
    assert_eq!(
        lookup_key_by_hash(&reopened, &hash_hex(&raw_key(1003)))
            .expect("rotated record after encrypted reopen")
            .key_id,
        "enc-1"
    );
    raw_keys_checked(&reopened, &raw_key(1003), &raw1, &raw2);
    // Mutations after encrypted recovery still update both lookups.
    reopened
        .replace(
            "auth_keys",
            "enc-1",
            DataValue::String(duplicate_json("enc-1", "write", &raw_key(1004), "active")),
        )
        .unwrap();
    raw_keys_checked(&reopened, &raw_key(1004), &raw_key(1003), &raw2);
}

#[cfg(feature = "crypto")]
fn raw_keys_checked(engine: &StorageEngine, current_raw: &str, stale_raw: &str, other_raw: &str) {
    assert_eq!(
        lookup_key_by_hash(engine, &hash_hex(current_raw))
            .expect("current hash")
            .key_id,
        "enc-1"
    );
    assert!(lookup_key_by_hash(engine, &hash_hex(stale_raw)).is_none());
    assert_eq!(
        lookup_key_by_hash(engine, &hash_hex(other_raw))
            .expect("other hash")
            .key_id,
        "enc-2"
    );
    assert!(lookup_auth_record_for_key_id(engine, "enc-2").is_some());
}

// ── Server transport integration ───────────────────────────────────────────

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
            max_segment_size_mb: 64,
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
            max_index_ram_mb: 256,
            max_segment_size_mb: 64,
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

async fn wait_for<F>(timeout: Duration, mut pred: F) -> bool
where
    F: FnMut() -> bool,
{
    let deadline = Instant::now() + timeout;
    loop {
        if pred() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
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
    if let Some(body) = body {
        req.push_str(body);
    }
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    let resp = String::from_utf8(response).unwrap();
    let (head, body) = resp.split_once("\r\n\r\n").unwrap_or((&resp, ""));
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .unwrap_or(0);
    let mut parsed = Vec::new();
    for line in head.lines().skip(1) {
        if let Some((k, v)) = line.split_once(':') {
            parsed.push((k.trim().to_ascii_lowercase(), v.trim().to_string()));
        }
    }
    (status, parsed, body.to_string())
}

async fn login(ui_port: u16, raw_key: &str) -> (u16, Option<String>) {
    let body = serde_json::json!({ "token": raw_key }).to_string();
    let (status, headers, _) = send_http(
        ui_port,
        "POST",
        "/api/system/auth/login",
        vec![("content-type".to_string(), "application/json".to_string())],
        Some(&body),
    )
    .await;
    let session = headers.into_iter().find_map(|(k, v)| {
        if k == "set-cookie" {
            v.strip_prefix("liven_session=")
                .and_then(|s| s.split(';').next())
                .map(str::to_string)
        } else {
            None
        }
    });
    (status, session)
}

async fn ws_connect(ui_port: u16, session: &str) -> TcpStream {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{ui_port}"))
        .await
        .unwrap();
    let req = format!(
        "GET /ws HTTP/1.1\r\nHost: 127.0.0.1:{ui_port}\r\n\
         Upgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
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
    assert!(
        String::from_utf8_lossy(&buf).starts_with("HTTP/1.1 101"),
        "websocket handshake failed"
    );
    stream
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

async fn ws_roundtrip(stream: &mut TcpStream) -> bool {
    let payload = br#"{"type":"ping"}"#;
    let mask = [0x12u8, 0x34, 0x56, 0x78];
    let mut frame = vec![0x81u8, 0x80 | payload.len() as u8];
    frame.extend_from_slice(&mask);
    for (i, b) in payload.iter().enumerate() {
        frame.push(b ^ mask[i % 4]);
    }
    if stream.write_all(&frame).await.is_err() {
        return false;
    }
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match ws_read_text(stream).await {
                Some(text) if text.contains("pong") => return true,
                Some(_) => continue,
                None => return false,
            }
        }
    })
    .await
    .unwrap_or(false)
}

async fn ws_closes(stream: &mut TcpStream, timeout: Duration) -> bool {
    tokio::time::timeout(timeout, async {
        loop {
            match ws_read_text(stream).await {
                Some(_) => continue,
                None => return true,
            }
        }
    })
    .await
    .unwrap_or(false)
}

#[tokio::test]
async fn server_transports_share_indexed_auth_lookup_and_revocation() {
    let dir = tempfile::tempdir().unwrap();
    let db_port = free_port();
    let ui_port = loop {
        let p = free_port();
        if p != db_port {
            break p;
        }
    };
    let config = config_for(dir.path(), db_port, ui_port);
    let engine = Arc::new(StorageEngine::new(dir.path(), 4 * 1024 * 1024).unwrap());

    append_key(&engine, "admin", "admin", ADMIN_KEY);
    let n = 1000usize;
    let mut batch = Vec::new();
    for i in 0..n {
        let rec = key_record(
            &format!("bulk-{i:04}"),
            if i == n - 1 {
                "write-delete"
            } else {
                "read-only"
            },
            &raw_key(i),
        );
        batch.push((
            "auth_keys".to_string(),
            format!("bulk-{i:04}"),
            DataValue::String(serde_json::to_string(&rec).unwrap()),
        ));
    }
    engine.append_batch(batch).unwrap();

    let engine_clone = engine.clone();
    tokio::spawn(async move {
        let _ = run_server(engine_clone, config, true).await;
    });
    for port in [db_port, ui_port] {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    // Native + REST + WebSocket auth all resolve keys at the end of a large
    // collection (the worst case for the old full-stream scan).
    let last_raw = raw_key(n - 1);
    let last_client = LivenClient::connect_with_auth_mode(
        &format!("127.0.0.1:{db_port}?auth_key={last_raw}"),
        "bench",
        "auth_key",
    )
    .await;
    assert!(
        last_client.is_ok(),
        "native auth failed: {:?}",
        last_client.err()
    );
    let (status, session) = login(ui_port, &last_raw).await;
    assert_eq!(status, 200);
    let session = session.expect("session cookie");
    let mut ws_a = ws_connect(ui_port, &session).await;
    let mut ws_b = ws_connect(ui_port, &session).await;
    assert!(ws_roundtrip(&mut ws_a).await);
    assert!(ws_roundtrip(&mut ws_b).await);
    drop(ws_a);
    assert!(
        ws_roundtrip(&mut ws_b).await,
        "second tab must remain valid"
    );

    // Invalid credentials fail closed on all transports.
    let bad = LivenClient::connect_with_auth_mode(
        &format!("127.0.0.1:{db_port}?auth_key=invalid-credential"),
        "bad",
        "auth_key",
    )
    .await;
    assert!(bad.is_err());
    let (status, _) = login(ui_port, "invalid-credential").await;
    assert_eq!(status, 401);

    let (admin_status, admin_session) = login(ui_port, ADMIN_KEY).await;
    assert_eq!(admin_status, 200);
    let admin_session = admin_session.expect("admin session");
    let admin_headers = vec![
        (
            "cookie".to_string(),
            format!("liven_session={admin_session}"),
        ),
        ("content-type".to_string(), "application/json".to_string()),
    ];

    // Admin API key creation is visible immediately to native and REST auth.
    let create_body = serde_json::json!({
        "key_id": "api-created",
        "role": "read-only"
    })
    .to_string();
    let (status, _, body) = send_http(
        ui_port,
        "POST",
        "/api/system/auth/keys",
        admin_headers.clone(),
        Some(&create_body),
    )
    .await;
    assert_eq!(status, 200, "create key failed: {body}");
    let created: serde_json::Value = serde_json::from_str(&body).unwrap();
    let created_raw = created["raw_key"].as_str().unwrap();
    assert!(
        LivenClient::connect_with_auth_mode(
            &format!("127.0.0.1:{db_port}?auth_key={created_raw}"),
            "created",
            "auth_key",
        )
        .await
        .is_ok()
    );
    assert_eq!(login(ui_port, created_raw).await.0, 200);

    // Generic admin insert with a storage key that differs from key_id works
    // through the indexed lookup for both hash and key_id paths.
    let alias_raw = "alias-raw-credential-for-auth-lookup-tests-0123456789";
    let alias_query = serde_json::json!({
        "query": format!(
            r#"from("auth_keys").insert("alias-storage", {{"key_id":"alias-id","role":"read-only","auth_key":"{}","status":"active","stream_rules":[]}})"#,
            hash_hex(alias_raw)
        )
    })
    .to_string();
    let (status, _, body) = send_http(
        ui_port,
        "POST",
        "/api/query",
        admin_headers.clone(),
        Some(&alias_query),
    )
    .await;
    assert_eq!(status, 200, "admin auth_keys insert failed: {body}");
    assert!(
        LivenClient::connect_with_auth_mode(
            &format!("127.0.0.1:{db_port}?auth_key={alias_raw}"),
            "alias",
            "auth_key",
        )
        .await
        .is_ok()
    );
    let (status, alias_session) = login(ui_port, alias_raw).await;
    assert_eq!(status, 200);
    let alias_session = alias_session.expect("alias session");
    let (status, _, _) = send_http(
        ui_port,
        "POST",
        "/api/query",
        vec![
            (
                "cookie".to_string(),
                format!("liven_session={alias_session}"),
            ),
            ("content-type".to_string(), "application/json".to_string()),
        ],
        Some(&serde_json::json!({ "query": "status()" }).to_string()),
    )
    .await;
    assert_eq!(
        status, 200,
        "session validation must resolve mismatched storage key by key_id"
    );

    // Rotating the hash via generic admin update removes the old credential.
    let alias_raw2 = "alias-raw-credential-rotated-for-auth-lookup-tests-987654321";
    let rotate_query = serde_json::json!({
        "query": format!(
            r#"from("auth_keys").upsert("alias-storage", {{"key_id":"alias-id","role":"read-only","auth_key":"{}","status":"active","stream_rules":[]}})"#,
            hash_hex(alias_raw2)
        )
    })
    .to_string();
    let (status, _, body) = send_http(
        ui_port,
        "POST",
        "/api/query",
        admin_headers.clone(),
        Some(&rotate_query),
    )
    .await;
    assert_eq!(status, 200, "admin rotation failed: {body}");
    assert!(
        LivenClient::connect_with_auth_mode(
            &format!("127.0.0.1:{db_port}?auth_key={alias_raw}"),
            "old",
            "auth_key",
        )
        .await
        .is_err(),
        "old rotated credential must be rejected"
    );
    assert!(
        LivenClient::connect_with_auth_mode(
            &format!("127.0.0.1:{db_port}?auth_key={alias_raw2}"),
            "new",
            "auth_key",
        )
        .await
        .is_ok()
    );

    // Deleting the record through the generic query path removes both entries.
    let delete_query = serde_json::json!({
        "query": r#"from("auth_keys").delete("alias-storage")"#
    })
    .to_string();
    let (status, _, body) = send_http(
        ui_port,
        "POST",
        "/api/query",
        admin_headers.clone(),
        Some(&delete_query),
    )
    .await;
    assert_eq!(status, 200, "admin delete failed: {body}");
    assert!(
        LivenClient::connect_with_auth_mode(
            &format!("127.0.0.1:{db_port}?auth_key={alias_raw2}"),
            "deleted",
            "auth_key",
        )
        .await
        .is_err()
    );
    assert_eq!(login(ui_port, alias_raw2).await.0, 401);
    let (status, _, _) = send_http(
        ui_port,
        "POST",
        "/api/query",
        vec![
            (
                "cookie".to_string(),
                format!("liven_session={alias_session}"),
            ),
            ("content-type".to_string(), "application/json".to_string()),
        ],
        Some(&serde_json::json!({ "query": "status()" }).to_string()),
    )
    .await;
    assert_eq!(status, 401, "deleted key session must be rejected");

    // Non-admin sessions still cannot read the protected auth stream.
    let (status, _, _) = send_http(
        ui_port,
        "POST",
        "/api/query",
        admin_headers_for(&session),
        Some(&serde_json::json!({ "query": r#"from("auth_keys")"# }).to_string()),
    )
    .await;
    assert_eq!(status, 403);

    // Revocation via admin API rejects subsequent auth and terminates the
    // active WebSocket session (background checker indexed lookup path).
    let revoke = serde_json::json!({ "key_id": format!("bulk-{:04}", n - 1) }).to_string();
    let (status, _, body) = send_http(
        ui_port,
        "POST",
        "/api/system/auth/keys/revoke",
        admin_headers.clone(),
        Some(&revoke),
    )
    .await;
    assert_eq!(status, 200, "revoke failed: {body}");
    assert!(
        LivenClient::connect_with_auth_mode(
            &format!("127.0.0.1:{db_port}?auth_key={last_raw}"),
            "revoked",
            "auth_key",
        )
        .await
        .is_err()
    );
    assert_eq!(login(ui_port, &last_raw).await.0, 401);
    assert!(
        ws_closes(&mut ws_b, Duration::from_secs(3)).await,
        "revoked session's WebSocket stayed open"
    );

    // Active native subscription is also terminated after revocation.
    let mut sub = LivenClient::connect_with_auth_mode(
        &format!("127.0.0.1:{db_port}?auth_key={}", raw_key(0)),
        "sub",
        "auth_key",
    )
    .await
    .expect("subscriber connect");
    sub.query("status()").await.unwrap();
    let mut framed = sub.into_inner();
    use futures_util::SinkExt;
    framed
        .send(LivenFrame::Query("tail(\"events\")".to_string()))
        .await
        .unwrap();
    assert!(
        wait_for(Duration::from_secs(3), || {
            engine.broadcast_subscriber_count() == 1
        })
        .await
    );
    let revoke0 = serde_json::json!({ "key_id": "bulk-0000" }).to_string();
    let (status, _, body) = send_http(
        ui_port,
        "POST",
        "/api/system/auth/keys/revoke",
        admin_headers,
        Some(&revoke0),
    )
    .await;
    assert_eq!(status, 200, "revoke subscriber key failed: {body}");
    let closed_sub = tokio::time::timeout(Duration::from_secs(3), async {
        use futures_util::StreamExt;
        loop {
            match framed.next().await {
                None | Some(Err(_)) => return true,
                Some(Ok(_)) => continue,
            }
        }
    })
    .await;
    assert_eq!(
        closed_sub.ok(),
        Some(true),
        "active native subscription stayed open after revocation"
    );
    assert!(
        wait_for(Duration::from_secs(3), || {
            engine.broadcast_subscriber_count() == 0
        })
        .await
    );
    let _ = &engine;
    let _ = dir;
}

fn admin_headers_for(session: &str) -> Vec<(String, String)> {
    vec![
        ("cookie".to_string(), format!("liven_session={session}")),
        ("content-type".to_string(), "application/json".to_string()),
    ]
}
