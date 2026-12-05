use liven::error::LivenError;
use liven::integrity::{
    IntegrityLevel, IntegrityOptions, IntegrityStatus, VerifyOnOpen, init_signing_key,
};
use liven::storage::{StorageEngine, StorageOptions};
use liven::types::DataValue;
use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tempfile::TempDir;

fn opts_with_verify(dir: &Path, verify: VerifyOnOpen) -> StorageOptions {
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
            verify_on_open: verify,
            scrub: true,
            warn_only_read_only: true,
        })
}

fn opts(dir: &Path) -> StorageOptions {
    opts_with_verify(dir, VerifyOnOpen::Cheap)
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

fn first_sealed_with_frames(dir: &Path) -> Option<(u64, u64)> {
    manifest_events(dir).into_iter().find_map(|event| {
        if event["type"] == "segment_sealed" && event["frame_count"].as_u64().unwrap_or(0) > 0 {
            Some((event["segment_id"].as_u64()?, event["first_seq"].as_u64()?))
        } else {
            None
        }
    })
}

fn segment_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:020}.liven"))
}

/// Change a frame's timestamp in a sealed v2 segment. The frame CRC covers only
/// the payload, so recovery still parses the frame; only the content hash differs.
fn tamper_sealed_timestamp(dir: &Path, segment_id: u64) {
    let path = segment_path(dir, segment_id);
    let mut bytes = fs::read(&path).unwrap();
    assert!(bytes.len() > 64 + 8);
    bytes[64 + 8] ^= 0x01;
    fs::write(&path, bytes).unwrap();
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
                verify_on_open: VerifyOnOpen::Cheap,
                scrub: true,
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
                verify_on_open: VerifyOnOpen::Cheap,
                scrub: true,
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
                verify_on_open: VerifyOnOpen::Cheap,
                scrub: true,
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
fn background_scrub_detects_mismatch_and_fails_closed() {
    let dir = TempDir::new().unwrap();
    {
        let engine = opts(dir.path()).open().unwrap();
        append_many(&engine, "scrub", 12);
    }
    let (id, first_seq) = first_sealed_with_frames(dir.path()).expect("sealed frame");
    tamper_sealed_timestamp(dir.path(), id);

    let engine = opts(dir.path()).open().unwrap();
    for _ in 0..200 {
        if matches!(engine.integrity_status(), IntegrityStatus::Degraded(_)) {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        matches!(engine.integrity_status(), IntegrityStatus::Degraded(_)),
        "scrub did not report the mismatch: {:?}",
        engine.integrity_status()
    );
    let key = format!("scrub-{}", first_seq.saturating_sub(1));
    match engine.get("events", &key) {
        Err(LivenError::Integrity(_)) => {}
        other => panic!("expected fail-closed read, got {other:?}"),
    }
    match engine.scan_live_stream("events", 100) {
        Err(LivenError::Integrity(_)) => {}
        other => panic!("expected fail-closed scan, got {other:?}"),
    }
}

#[test]
fn full_verify_fails_synchronously_on_content_mismatch() {
    let dir = TempDir::new().unwrap();
    {
        let engine = opts(dir.path()).open().unwrap();
        append_many(&engine, "full", 12);
    }
    let (id, _) = first_sealed_with_frames(dir.path()).expect("sealed frame");
    tamper_sealed_timestamp(dir.path(), id);
    match opts_with_verify(dir.path(), VerifyOnOpen::Full).open() {
        Err(LivenError::Integrity(_)) => {}
        other => panic!("expected full verification failure, got {:?}", other.err()),
    }
}

fn corruption_integrity_options() -> IntegrityOptions {
    IntegrityOptions {
        enabled: true,
        level: IntegrityLevel::Corruption,
        anchor_interval: 100,
        external_anchor_path: None,
        require_external_anchor: false,
        signing_key_path: None,
        signing_key_env: None,
        vault_signing: None,
        bootstrap: true,
        verify_on_open: VerifyOnOpen::Cheap,
        scrub: true,
        warn_only_read_only: true,
    }
}

#[test]
fn repair_appends_rebaseline_event_with_old_and_new_hashes() {
    let dir = TempDir::new().unwrap();
    {
        let engine = opts(dir.path()).open().unwrap();
        append_many(&engine, "repair", 12);
    }
    let (id, _) = first_sealed_with_frames(dir.path()).expect("sealed frame");
    let path = segment_path(dir.path(), id);
    let len = fs::metadata(&path).unwrap().len();
    fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(len - 5)
        .unwrap();

    StorageEngine::repair_with_cipher_and_integrity(
        dir.path(),
        512,
        liven::storage::RecoveryMode::Repair,
        None,
        false,
        corruption_integrity_options(),
    )
    .unwrap();

    let event = manifest_events(dir.path())
        .into_iter()
        .find(|e| e["type"] == "repair_rebaseline")
        .expect("repair_rebaseline event");
    assert_eq!(event["segment_id"].as_u64(), Some(id));
    assert_ne!(event["old_content_hash"], event["new_content_hash"]);
    assert_eq!(event["old_content_hash"].as_str().map(str::len), Some(64));
    drop(StorageEngine::new(dir.path(), 512).unwrap());
}

#[test]
fn tamper_repair_without_signing_key_refuses() {
    let dir = TempDir::new().unwrap();
    let key_dir = TempDir::new().unwrap();
    let key_path = key_dir.path().join("integrity.key");
    init_signing_key(&key_path, None).unwrap();
    let external = key_dir.path().join("latest.anchor");
    let tamper_options = |key: Option<&Path>| IntegrityOptions {
        enabled: true,
        level: IntegrityLevel::TamperEvidence,
        anchor_interval: 100,
        external_anchor_path: Some(external.clone()),
        require_external_anchor: true,
        signing_key_path: key.map(Path::to_path_buf),
        signing_key_env: None,
        vault_signing: None,
        bootstrap: true,
        verify_on_open: VerifyOnOpen::Cheap,
        scrub: true,
        warn_only_read_only: true,
    };
    {
        let engine = StorageOptions::new(dir.path())
            .segment_size(512)
            .max_index_ram_bytes(64 * 1024 * 1024)
            .integrity(tamper_options(Some(&key_path)))
            .open()
            .unwrap();
        append_many(&engine, "signedrepair", 4);
    }
    let err = StorageEngine::repair_with_cipher_and_integrity(
        dir.path(),
        512,
        liven::storage::RecoveryMode::Repair,
        None,
        false,
        tamper_options(None),
    )
    .unwrap_err();
    assert!(err.to_string().contains("signing"), "{err}");
}

#[test]
fn seal_and_shutdown_write_anchors() {
    let dir = TempDir::new().unwrap();
    let anchor_dir = TempDir::new().unwrap();
    let external = anchor_dir.path().join("latest.anchor");
    {
        let engine = StorageOptions::new(dir.path())
            .segment_size(512)
            .max_index_ram_bytes(64 * 1024 * 1024)
            .integrity(IntegrityOptions {
                anchor_interval: 10_000,
                external_anchor_path: Some(external.clone()),
                ..corruption_integrity_options()
            })
            .open()
            .unwrap();
        append_many(&engine, "anchor", 12);
    }
    let events = manifest_events(dir.path());
    let last_seq = serde_json::from_str::<Value>(
        fs::read_to_string(dir.path().join("integrity.log"))
            .unwrap()
            .lines()
            .rfind(|l| !l.trim().is_empty())
            .unwrap(),
    )
    .unwrap()["seq"]
        .as_u64()
        .unwrap();
    let external_anchor: Value = serde_json::from_slice(&fs::read(&external).unwrap()).unwrap();
    assert_eq!(external_anchor["anchor_seq"].as_u64(), Some(last_seq));
    assert!(
        events.iter().any(|e| e["type"] == "segment_sealed"),
        "expected a sealed segment"
    );
}

struct BootstrapDelayGuard;

impl Drop for BootstrapDelayGuard {
    fn drop(&mut self) {
        unsafe {
            std::env::remove_var("LIVEN_TEST_BOOTSTRAP_DELAY_MS");
        }
    }
}

#[test]
fn compaction_and_retention_run_during_background_bootstrap() {
    let dir = TempDir::new().unwrap();
    {
        let engine = no_integrity(dir.path()).open().unwrap();
        append_many(&engine, "bootrace", 24);
    }
    unsafe {
        std::env::set_var("LIVEN_TEST_BOOTSTRAP_DELAY_MS", "25");
    }
    let _guard = BootstrapDelayGuard;
    let engine = opts(dir.path()).open().unwrap();
    assert_eq!(engine.integrity_status(), IntegrityStatus::Bootstrapping);
    engine.compact().unwrap();
    std::thread::sleep(Duration::from_millis(5));
    engine.set_default_retention(1);
    engine.enforce_retention().unwrap();
    wait_ready(&engine);
    drop(engine);

    let reopened = opts(dir.path()).open().unwrap();
    assert_eq!(reopened.integrity_status(), IntegrityStatus::Ready);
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
