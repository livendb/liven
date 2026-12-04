use liven::error::LivenError;
use liven::integrity::{IntegrityLevel, IntegrityOptions, IntegrityStatus, init_signing_key};
use liven::storage::{StorageEngine, StorageOptions};
use liven::types::DataValue;
use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tempfile::TempDir;

fn opts(dir: &Path) -> StorageOptions {
    StorageOptions::new(dir)
        .segment_size(512)
        .max_index_ram_bytes(64 * 1024 * 1024)
        .max_fds(32)
        .integrity(IntegrityOptions {
            enabled: true,
            level: IntegrityLevel::Corruption,
            anchor_interval: 1,
            external_anchor_path: None,
            require_external_anchor: false,
            signing_key_path: None,
            signing_key_env: None,
            vault_signing: None,
            bootstrap: true,
            verify_on_open: true,
            warn_only_read_only: true,
        })
}

fn no_integrity(dir: &Path) -> StorageOptions {
    StorageOptions::new(dir)
        .segment_size(512)
        .max_index_ram_bytes(64 * 1024 * 1024)
        .max_fds(32)
        .integrity(IntegrityOptions {
            enabled: false,
            ..IntegrityOptions::default()
        })
}

fn append_many(engine: &StorageEngine, prefix: &str, count: usize) {
    for i in 0..count {
        engine
            .append(
                "events",
                &format!("{prefix}-{i}"),
                DataValue::String(format!("value-{i}-{}", "x".repeat(100))),
                false,
            )
            .unwrap();
    }
}

fn manifest_events(dir: &Path) -> Vec<Value> {
    let text = fs::read_to_string(dir.join("integrity.log")).unwrap();
    text.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str::<Value>(line).unwrap()["event"].clone())
        .collect()
}

fn first_sealed_segment(dir: &Path) -> Option<u64> {
    manifest_events(dir).into_iter().find_map(|event| {
        if event["type"] == "segment_sealed" {
            event["segment_id"].as_u64()
        } else {
            None
        }
    })
}

fn segment_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:020}.liven"))
}

fn wait_ready(engine: &StorageEngine) {
    for _ in 0..200 {
        if engine.integrity_status() == IntegrityStatus::Ready {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!(
        "integrity did not become ready: {:?}",
        engine.integrity_status()
    );
}

#[test]
fn new_database_seals_segments_and_reopens_cleanly() {
    let dir = TempDir::new().unwrap();
    {
        let engine = opts(dir.path()).open().unwrap();
        assert_eq!(engine.integrity_status(), IntegrityStatus::Ready);
        append_many(&engine, "a", 12);
        let sealed = first_sealed_segment(dir.path());
        assert!(sealed.is_some(), "expected at least one sealed segment");
        let id = sealed.unwrap();
        let path = segment_path(dir.path(), id);
        assert!(path.exists());
        let events = manifest_events(dir.path());
        let sealed_event = events
            .iter()
            .find(|e| e["type"] == "segment_sealed" && e["segment_id"] == id)
            .unwrap();
        let expected = blake3::hash(&fs::read(&path).unwrap());
        assert_eq!(
            sealed_event["content_hash"].as_str().unwrap(),
            expected.to_hex().as_str()
        );
    }

    let engine = opts(dir.path()).open().unwrap();
    assert_eq!(engine.integrity_status(), IntegrityStatus::Ready);
    assert!(engine.get("events", "a-0").unwrap().is_some());
}

#[test]
fn tampered_sealed_segment_fails_closed() {
    let dir = TempDir::new().unwrap();
    {
        let engine = opts(dir.path()).open().unwrap();
        append_many(&engine, "tamper", 12);
    }
    let id = first_sealed_segment(dir.path()).expect("sealed segment");
    let path = segment_path(dir.path(), id);
    // Append a trailing byte rather than corrupting a frame: recovery treats an
    // inactive trailing byte as harmless, so the integrity hash/length check is
    // the layer that must reject the change.
    use std::io::Write;
    let mut file = fs::OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(&[0xAA]).unwrap();
    file.sync_all().unwrap();

    match opts(dir.path()).open() {
        Err(LivenError::Integrity(_)) => {}
        other => panic!("expected integrity failure, got {:?}", other.err()),
    }
}

#[test]
fn deleted_sealed_segment_fails_closed() {
    let dir = TempDir::new().unwrap();
    {
        let engine = opts(dir.path()).open().unwrap();
        append_many(&engine, "delete", 12);
    }
    let id = first_sealed_segment(dir.path()).expect("sealed segment");
    fs::remove_file(segment_path(dir.path(), id)).unwrap();

    match opts(dir.path()).open() {
        Err(LivenError::Integrity(_)) => {}
        other => panic!("expected integrity failure, got {:?}", other.err()),
    }
}

#[test]
fn edited_manifest_line_fails_closed() {
    let dir = TempDir::new().unwrap();
    {
        let engine = opts(dir.path()).open().unwrap();
        append_many(&engine, "manifest", 12);
    }
    let path = dir.path().join("integrity.log");
    let text = fs::read_to_string(&path).unwrap();
    let mut lines: Vec<Value> = text
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let line = lines
        .iter_mut()
        .find(|line| line["event"]["type"] == "segment_sealed")
        .expect("segment sealed event");
    line["event"]["reason"] = Value::from("tampered");
    let rewritten = lines
        .iter()
        .map(|line| serde_json::to_string(line).unwrap())
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    fs::write(&path, rewritten).unwrap();

    match opts(dir.path()).open() {
        Err(LivenError::Integrity(_)) => {}
        other => panic!("expected integrity failure, got {:?}", other.err()),
    }
}

#[test]
fn existing_directory_bootstraps_in_background() {
    let dir = TempDir::new().unwrap();
    {
        let engine = no_integrity(dir.path()).open().unwrap();
        append_many(&engine, "boot", 12);
    }
    assert!(!dir.path().join("integrity.log").exists());

    let engine = opts(dir.path()).open().unwrap();
    wait_ready(&engine);
    let id = first_sealed_segment(dir.path()).expect("bootstrap sealed segment");
    assert!(
        manifest_events(dir.path())
            .iter()
            .any(|e| e["type"] == "segment_sealed" && e["segment_id"] == id)
    );
    drop(engine);

    let reopened = opts(dir.path()).open().unwrap();
    assert_eq!(reopened.integrity_status(), IntegrityStatus::Ready);
}

#[test]
fn signed_anchors_verify_and_reject_a_wrong_key() {
    let dir = TempDir::new().unwrap();
    let key_dir = TempDir::new().unwrap();
    let key_path = key_dir.path().join("integrity.key");
    let public_path = key_dir.path().join("integrity.pub");
    init_signing_key(&key_path, Some(&public_path)).unwrap();

    let external = key_dir.path().join("latest.anchor");
    let signed_options = |signing: &Path| {
        StorageOptions::new(dir.path())
            .segment_size(512)
            .max_index_ram_bytes(64 * 1024 * 1024)
            .max_fds(32)
            .integrity(IntegrityOptions {
                enabled: true,
                level: IntegrityLevel::TamperEvidence,
                anchor_interval: 1,
                external_anchor_path: Some(external.clone()),
                require_external_anchor: true,
                signing_key_path: Some(signing.to_path_buf()),
                signing_key_env: None,
                vault_signing: None,
                bootstrap: true,
                verify_on_open: true,
                warn_only_read_only: true,
            })
    };

    {
        let engine = signed_options(&key_path).open().unwrap();
        append_many(&engine, "signed", 8);
    }

    // Reopen with the same key: every anchor verifies.
    let engine = signed_options(&key_path).open().unwrap();
    assert_eq!(engine.integrity_status(), IntegrityStatus::Ready);
    drop(engine);

    // A different signing key must fail closed.
    let other_key = key_dir.path().join("other.key");
    init_signing_key(&other_key, None).unwrap();
    match signed_options(&other_key).open() {
        Err(LivenError::Integrity(_)) => {}
        other => panic!("expected integrity failure, got {:?}", other.err()),
    }
}

#[test]
fn external_anchor_rollback_fails_closed() {
    let dir = TempDir::new().unwrap();
    let external_dir = TempDir::new().unwrap();
    let external = external_dir.path().join("latest.anchor");
    let options = || {
        StorageOptions::new(dir.path())
            .segment_size(512)
            .max_index_ram_bytes(64 * 1024 * 1024)
            .max_fds(32)
            .integrity(IntegrityOptions {
                enabled: true,
                level: IntegrityLevel::Corruption,
                anchor_interval: 1,
                external_anchor_path: Some(external.clone()),
                require_external_anchor: true,
                signing_key_path: None,
                signing_key_env: None,
                vault_signing: None,
                bootstrap: true,
                verify_on_open: true,
                warn_only_read_only: true,
            })
    };
    {
        let engine = options().open().unwrap();
        append_many(&engine, "rollback", 6);
    }

    // Forge a newer external anchor. Verification must reject the rollback
    // before trying to interpret the (invalid) signature/head.
    let text = fs::read_to_string(&external).unwrap();
    let mut value: Value = serde_json::from_str(&text).unwrap();
    value["anchor_seq"] = Value::from(value["anchor_seq"].as_u64().unwrap() + 1);
    fs::write(&external, serde_json::to_vec(&value).unwrap()).unwrap();

    match options().open() {
        Err(LivenError::Integrity(_)) => {}
        other => panic!("expected rollback failure, got {:?}", other.err()),
    }
}

#[test]
fn external_anchor_is_mandatory_when_required() {
    let dir = TempDir::new().unwrap();
    let external_dir = TempDir::new().unwrap();
    let external = external_dir.path().join("latest.anchor");
    let options = |required: bool| {
        StorageOptions::new(dir.path())
            .segment_size(512)
            .max_index_ram_bytes(64 * 1024 * 1024)
            .integrity(IntegrityOptions {
                enabled: true,
                level: IntegrityLevel::Corruption,
                anchor_interval: 1,
                external_anchor_path: Some(external.clone()),
                require_external_anchor: required,
                signing_key_path: None,
                signing_key_env: None,
                vault_signing: None,
                bootstrap: true,
                verify_on_open: true,
                warn_only_read_only: true,
            })
    };
    {
        let engine = options(false).open().unwrap();
        append_many(&engine, "mandatory", 4);
    }
    fs::remove_file(&external).unwrap();
    match options(true).open() {
        Err(LivenError::Integrity(_)) => {}
        other => panic!(
            "expected missing external anchor failure, got {:?}",
            other.err()
        ),
    }
}

#[test]
fn compaction_records_output_and_deleted_inputs() {
    let dir = TempDir::new().unwrap();
    {
        let engine = opts(dir.path()).open().unwrap();
        append_many(&engine, "compact", 20);
        engine.compact().unwrap();
        let events = manifest_events(dir.path());
        assert!(events.iter().any(|e| e["type"] == "compacted"));
        assert!(
            events
                .iter()
                .any(|e| { e["type"] == "segment_sealed" && e["reason"] == "compaction" })
        );
    }
    let engine = opts(dir.path()).open().unwrap();
    assert_eq!(engine.integrity_status(), IntegrityStatus::Ready);
}

#[test]
fn retention_records_deleted_segments() {
    let dir = TempDir::new().unwrap();
    {
        let engine = opts(dir.path()).open().unwrap();
        append_many(&engine, "retain", 16);
        std::thread::sleep(Duration::from_millis(20));
        engine.set_default_retention(1);
        let report = engine.enforce_retention().unwrap();
        assert!(report.deleted_segments > 0, "expected retention deletion");
        assert!(
            manifest_events(dir.path())
                .iter()
                .any(|e| e["type"] == "retention_deleted")
        );
    }
    let engine = opts(dir.path()).open().unwrap();
    assert_eq!(engine.integrity_status(), IntegrityStatus::Ready);
}

#[test]
fn segment_format_remains_v2_without_footer() {
    let dir = TempDir::new().unwrap();
    let engine = opts(dir.path()).open().unwrap();
    append_many(&engine, "format", 4);
    let id = engine.active_segment_id();
    let mut file = fs::File::open(segment_path(dir.path(), id)).unwrap();
    let mut magic = [0u8; 8];
    use std::io::Read;
    file.read_exact(&mut magic).unwrap();
    assert_eq!(magic, liven::storage::SEGMENT_MAGIC);
    assert_eq!(liven::storage::SEGMENT_VERSION, 2);
}
