//! Sealed-segment footer tests (Phase 2, increment 3a).
#![cfg(all(feature = "crypto", feature = "test-hooks", feature = "integrity"))]

use liven::cipher::EncryptionMode;
use liven::crypto::{MasterKey, MasterKeyConfig, open};
use liven::integrity::{IntegrityLevel, IntegrityOptions, VerifyOnOpen, init_signing_key};
use liven::storage::{RecoveryMode, StorageEngine, StorageOptions};
use liven::types::DataValue;
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

const STREAM: &str = "s";
const TRAILER: &[u8; 4] = b"LFTR";
const FOOTER_MAGIC: &[u8; 8] = b"LIVFOOT1";

fn options(dir: &Path, key: &Path, segment_size: u64, metadata: bool) -> StorageOptions {
    let cipher = open(
        dir,
        &MasterKeyConfig {
            path: Some(key.to_path_buf()),
            ..Default::default()
        },
    )
    .unwrap();
    let options = StorageOptions::new(dir)
        .format_version(2)
        .segment_size(segment_size)
        .encryption_mode(EncryptionMode::On)
        .cipher(Arc::new(cipher));
    if metadata {
        options.encrypt_metadata(true)
    } else {
        options
    }
}

fn open_meta(dir: &Path, key: &Path, segment_size: u64) -> StorageEngine {
    options(dir, key, segment_size, true)
        .open()
        .expect("open metadata-encrypted database")
}

fn tamper_options(anchor: &Path, signing: Option<&Path>) -> IntegrityOptions {
    IntegrityOptions {
        enabled: true,
        level: IntegrityLevel::TamperEvidence,
        anchor_interval: 100,
        external_anchor_path: Some(anchor.to_path_buf()),
        require_external_anchor: true,
        signing_key_path: signing.map(Path::to_path_buf),
        signing_key_env: None,
        vault_signing: None,
        bootstrap: true,
        verify_on_open: VerifyOnOpen::Cheap,
        scrub: true,
        warn_only_read_only: true,
    }
}

fn open_meta_tamper(
    dir: &Path,
    key: &Path,
    signing: Option<&Path>,
    anchor: &Path,
    segment_size: u64,
) -> Result<StorageEngine, liven::error::LivenError> {
    options(dir, key, segment_size, true)
        .integrity(tamper_options(anchor, signing))
        .open()
}

fn segment_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("liven"))
        .collect();
    files.sort();
    files
}

fn header_version(path: &Path) -> u16 {
    let bytes = fs::read(path).unwrap();
    u16::from_be_bytes([bytes[8], bytes[9]])
}

fn has_footer(path: &Path) -> bool {
    let bytes = fs::read(path).unwrap();
    bytes.len() >= 8 && &bytes[bytes.len() - 4..] == TRAILER
}

fn frame_end(bytes: &[u8]) -> usize {
    if bytes.len() >= 8 && &bytes[bytes.len() - 4..] == TRAILER {
        let total = u32::from_be_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap())
            as usize;
        bytes.len() - total
    } else {
        bytes.len()
    }
}

/// Map sequence id -> raw frame bytes (header + payload), stopping at the footer.
fn frame_map(path: &Path) -> HashMap<u64, Vec<u8>> {
    let bytes = fs::read(path).unwrap();
    let end = frame_end(&bytes);
    let mut offset = if bytes.len() >= 10 && &bytes[..8] == b"LIVENv2\0" {
        64
    } else {
        0
    };
    let mut map = HashMap::new();
    while offset + 26 <= end {
        let seq = u64::from_be_bytes(bytes[offset..offset + 8].try_into().unwrap());
        let payload_len =
            u32::from_be_bytes(bytes[offset + 18..offset + 22].try_into().unwrap()) as usize;
        let frame_end = offset + 26 + payload_len;
        if frame_end > end {
            break;
        }
        map.insert(seq, bytes[offset..frame_end].to_vec());
        offset = frame_end;
    }
    map
}

fn write_keys(engine: &StorageEngine, prefix: &str, count: usize) {
    for i in 0..count {
        engine
            .append(
                STREAM,
                &format!("{prefix}{i}"),
                DataValue::String("x".repeat(80)),
                false,
            )
            .unwrap();
    }
}

const COMPACTION_BASE: u64 = u64::MAX / 2;

fn compacted_segment_files(dir: &Path) -> Vec<PathBuf> {
    segment_files(dir)
        .into_iter()
        .filter(|p| {
            p.file_stem()
                .and_then(|s| s.to_str())
                .and_then(|s| s.parse::<u64>().ok())
                .is_some_and(|id| id >= COMPACTION_BASE)
        })
        .collect()
}

fn compaction_temp_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(".liven.compaction-tmp"))
        })
        .collect();
    files.sort();
    files
}

fn v3_compaction_fixture() -> (tempfile::TempDir, PathBuf, PathBuf) {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    fs::create_dir_all(&data).unwrap();
    let key = root.path().join("master.key");
    MasterKey::generate().save(&key).unwrap();
    {
        let engine = open_meta(&data, &key, 512);
        write_keys(&engine, "k", 20);
        engine
            .append(STREAM, "k3", DataValue::String("rewritten".into()), false)
            .unwrap();
        engine.append(STREAM, "k5", DataValue::Null, true).unwrap();
    }
    (root, data, key)
}

fn verify_compaction_records(engine: &StorageEngine) {
    for i in 0..20 {
        let key = format!("k{i}");
        let got = engine.get(STREAM, &key).unwrap();
        if i == 5 {
            assert!(
                got.is_none(),
                "deleted key {key} resurrected after compaction"
            );
        } else {
            let expected = if i == 3 {
                "rewritten".to_string()
            } else {
                "x".repeat(80)
            };
            assert_eq!(
                got.unwrap_or_else(|| panic!("key {key} lost after compaction"))
                    .value,
                DataValue::String(expected),
                "key {key} changed after compaction"
            );
        }
    }
}

#[test]
fn metadata_segments_are_v3_with_a_footer() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    fs::create_dir_all(&data).unwrap();
    let key = root.path().join("master.key");
    MasterKey::generate().save(&key).unwrap();

    {
        let engine = open_meta(&data, &key, 512);
        write_keys(&engine, "k", 24);
    }

    let segments = segment_files(&data);
    assert!(segments.len() >= 2, "expected a sealed segment");
    let sealed = &segments[0];
    assert_eq!(header_version(sealed), 3, "sealed segment header is not v3");
    assert!(has_footer(sealed), "sealed metadata segment has no footer");

    let engine = open_meta(&data, &key, 512);
    for i in 0..24 {
        assert!(
            engine.get(STREAM, &format!("k{i}")).unwrap().is_some(),
            "k{i} lost after reopen"
        );
    }
}

#[test]
fn encryption_without_metadata_has_no_footer() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    fs::create_dir_all(&data).unwrap();
    let key = root.path().join("master.key");
    MasterKey::generate().save(&key).unwrap();

    {
        let engine = options(&data, &key, 512, false).open().unwrap();
        write_keys(&engine, "k", 24);
    }

    let segments = segment_files(&data);
    assert!(segments.len() >= 2);
    let sealed = &segments[0];
    assert_eq!(header_version(sealed), 2);
    assert!(
        !has_footer(sealed),
        "cleartext metadata must not write a footer"
    );
}

#[test]
fn active_v3_without_footer_is_appended_on_reopen() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    fs::create_dir_all(&data).unwrap();
    let key = root.path().join("master.key");
    MasterKey::generate().save(&key).unwrap();

    {
        let engine = open_meta(&data, &key, 16 * 1024 * 1024);
        write_keys(&engine, "a", 4);
    }
    let engine = open_meta(&data, &key, 16 * 1024 * 1024);
    for i in 0..4 {
        assert!(engine.get(STREAM, &format!("a{i}")).unwrap().is_some());
    }
    // The segment is still the active one; appending must produce a valid footer
    // at seal. Force a rollover by writing enough for a tiny segment would need
    // a reopen, so just append and re-seal via a fresh engine with a small size.
    write_keys(&engine, "b", 4);
    assert!(engine.get(STREAM, "b3").unwrap().is_some());
    drop(engine);

    let engine = open_meta(&data, &key, 16 * 1024 * 1024);
    for i in 0..4 {
        assert!(engine.get(STREAM, &format!("a{i}")).unwrap().is_some());
        assert!(engine.get(STREAM, &format!("b{i}")).unwrap().is_some());
    }
}

#[test]
fn partial_footer_is_truncated_and_never_parsed_as_frames() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    fs::create_dir_all(&data).unwrap();
    let key = root.path().join("master.key");
    MasterKey::generate().save(&key).unwrap();

    {
        let engine = open_meta(&data, &key, 16 * 1024 * 1024);
        write_keys(&engine, "k", 6);
    }
    let active = segment_files(&data).pop().unwrap();
    let frame_end = fs::metadata(&active).unwrap().len();

    // Simulate a crash during the footer write: a prefix of the footer sits at
    // the frame boundary.
    let mut bytes = fs::read(&active).unwrap();
    let mut partial = Vec::from(&FOOTER_MAGIC[..]);
    partial.extend_from_slice(&[0u8; 32]);
    bytes.extend_from_slice(&partial);
    fs::write(&active, bytes).unwrap();

    let engine = open_meta(&data, &key, 16 * 1024 * 1024);
    for i in 0..6 {
        assert!(
            engine.get(STREAM, &format!("k{i}")).unwrap().is_some(),
            "k{i} lost while truncating a partial footer"
        );
    }
    assert_eq!(
        fs::metadata(&active).unwrap().len(),
        frame_end,
        "partial footer bytes were not truncated"
    );
    // No spurious frame carrying the footer magic as a sequence id.
    let history = engine.scan_history_all(100).unwrap();
    let magic_seq = u64::from_be_bytes(*FOOTER_MAGIC);
    assert!(history.iter().all(|r| r.sequence_id != magic_seq));
}

#[test]
fn sealed_v3_without_footer_fails_closed() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    fs::create_dir_all(&data).unwrap();
    let key = root.path().join("master.key");
    MasterKey::generate().save(&key).unwrap();

    {
        let engine = open_meta(&data, &key, 512);
        write_keys(&engine, "k", 24);
    }
    let segments = segment_files(&data);
    assert!(segments.len() >= 2);
    let sealed = &segments[0];
    assert!(has_footer(sealed));

    // Remove the trailer magic from a sealed (non-newest) segment.
    let mut bytes = fs::read(sealed).unwrap();
    let len = bytes.len();
    bytes[len - 4..].copy_from_slice(&[0u8; 4]);
    fs::write(sealed, bytes).unwrap();

    let err = match options(&data, &key, 512, true).open() {
        Ok(_) => panic!("a sealed v3 segment without a footer must fail closed"),
        Err(e) => e,
    };
    assert!(err.to_string().contains("has no footer"), "{err}");
}

#[test]
fn v3_compaction_publishes_complete_segment_and_reopens() {
    let (_root, data, key) = v3_compaction_fixture();
    {
        let engine = open_meta(&data, &key, 512);
        engine.compact().unwrap();
        assert!(
            compaction_temp_files(&data).is_empty(),
            "compaction left its temp file behind"
        );
        let outputs = compacted_segment_files(&data);
        assert_eq!(
            outputs.len(),
            1,
            "expected one published compaction segment"
        );
        assert_eq!(header_version(&outputs[0]), 3);
        assert!(
            has_footer(&outputs[0]),
            "compaction output is missing its V3 footer"
        );
    }

    let engine = open_meta(&data, &key, 512);
    verify_compaction_records(&engine);
    engine
        .append(STREAM, "after", DataValue::String("ok".into()), false)
        .unwrap();
    drop(engine);

    let engine = open_meta(&data, &key, 512);
    verify_compaction_records(&engine);
    assert_eq!(
        engine.get(STREAM, "after").unwrap().unwrap().value,
        DataValue::String("ok".into())
    );
}

#[test]
fn abandoned_incomplete_compaction_temp_does_not_block_recovery_or_retry() {
    let (_root, data, key) = v3_compaction_fixture();
    let sample = fs::read(segment_files(&data).first().unwrap()).unwrap();
    let tmp = data.join(format!("{:020}.liven.compaction-tmp", COMPACTION_BASE));
    fs::write(&tmp, &sample[..sample.len().min(64)]).unwrap();

    let engine = open_meta(&data, &key, 512);
    verify_compaction_records(&engine);
    drop(engine);

    // The next compaction reuses the ID from the abandoned temp file; the stale
    // temp must not prevent publication.
    {
        let engine = open_meta(&data, &key, 512);
        engine.compact().unwrap();
    }
    assert!(compaction_temp_files(&data).is_empty());
    let outputs = compacted_segment_files(&data);
    assert_eq!(outputs.len(), 1);
    assert!(has_footer(&outputs[0]));

    let engine = open_meta(&data, &key, 512);
    verify_compaction_records(&engine);
}

fn footer_compaction_crash_child() {
    let Ok(dir) = std::env::var("FOOTER_DIR") else {
        return;
    };
    let key = std::env::var("FOOTER_KEY").expect("FOOTER_KEY");
    let engine = open_meta(Path::new(&dir), Path::new(&key), 512);
    engine.compact().unwrap();
}

#[test]
fn footer_compaction_crash_child_entrypoint() {
    footer_compaction_crash_child();
}

fn spawn_footer_compaction_child(dir: &Path, key: &Path, point: &str) -> std::process::ExitStatus {
    let exe = std::env::current_exe().unwrap();
    Command::new(exe)
        .arg("--exact")
        .arg("footer_compaction_crash_child_entrypoint")
        .arg("--nocapture")
        .env("FOOTER_DIR", dir)
        .env("FOOTER_KEY", key)
        .env("LIVEN_TEST_CRASH_POINT", point)
        .output()
        .expect("spawn footer compaction crash child")
        .status
}

#[test]
fn interrupted_v3_compaction_before_publication_preserves_originals() {
    for point in [
        "after_create",
        "after_write",
        "after_footer",
        "after_sync_data",
    ] {
        let (_root, data, key) = v3_compaction_fixture();
        let originals = segment_files(&data);
        let status = spawn_footer_compaction_child(&data, &key, point);
        assert!(!status.success(), "crash point {point} was not reached");
        assert!(
            compacted_segment_files(&data).is_empty(),
            "{point}: compaction output was published before it was complete"
        );
        assert!(
            !compaction_temp_files(&data).is_empty(),
            "{point}: expected an abandoned compaction temp file"
        );
        assert_eq!(
            segment_files(&data),
            originals,
            "{point}: source segments changed before publication"
        );

        let engine = open_meta(&data, &key, 512);
        verify_compaction_records(&engine);
        drop(engine);

        // The abandoned temp file must not prevent the next compaction.
        {
            let engine = open_meta(&data, &key, 512);
            engine.compact().unwrap();
        }
        assert!(
            compaction_temp_files(&data).is_empty(),
            "{point}: stale temp file survived retry"
        );
        let engine = open_meta(&data, &key, 512);
        verify_compaction_records(&engine);
    }
}

#[test]
fn corrupted_uncommitted_v3_compaction_output_fails_closed() {
    let (_root, data, key) = v3_compaction_fixture();
    let status = spawn_footer_compaction_child(&data, &key, "after_sync_dir");
    assert!(!status.success(), "crash point was not reached");
    let output = compacted_segment_files(&data)
        .pop()
        .expect("published compaction output");
    let mut bytes = fs::read(&output).unwrap();
    let footer_start = frame_end(&bytes);
    assert!(footer_start > 64 + 26);
    bytes[64 + 26] ^= 0xff;
    fs::write(&output, bytes).unwrap();

    let err = match options(&data, &key, 512, true).open() {
        Ok(_) => panic!("a corrupted uncommitted compaction output must fail closed"),
        Err(e) => e,
    };
    assert!(
        err.to_string().contains("frames hash mismatch"),
        "expected frames hash failure, got: {err}"
    );
}

fn two_compaction_fixture() -> (tempfile::TempDir, PathBuf, PathBuf) {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    fs::create_dir_all(&data).unwrap();
    let key = root.path().join("master.key");
    MasterKey::generate().save(&key).unwrap();
    {
        let engine = open_meta(&data, &key, 512);
        write_keys(&engine, "k", 8);
        engine
            .append(STREAM, "gone", DataValue::String("live".into()), false)
            .unwrap();
        engine.compact().unwrap();
        engine
            .append(STREAM, "k0", DataValue::String("newer".into()), false)
            .unwrap();
        engine
            .append(STREAM, "gone", DataValue::Null, true)
            .unwrap();
        // Roll the segment holding the tombstone and newer k0 so compaction #2
        // treats it as an inactive source.
        for i in 0..8 {
            engine
                .append(
                    STREAM,
                    &format!("pad{i}"),
                    DataValue::String("p".repeat(80)),
                    false,
                )
                .unwrap();
        }
    }
    (root, data, key)
}

#[test]
fn leftover_manifest_deleted_sources_cannot_resurrect_deleted_records() {
    let (_root, data, key) = two_compaction_fixture();
    let status = spawn_footer_compaction_child(&data, &key, "after_first_unlink");
    assert!(!status.success(), "crash point was not reached");

    let engine = open_meta(&data, &key, 512);
    assert!(
        engine.get(STREAM, "gone").unwrap().is_none(),
        "deleted record resurrected from a leftover source segment"
    );
    assert_eq!(
        engine.get(STREAM, "k0").unwrap().unwrap().value,
        DataValue::String("newer".into()),
        "newer record overwritten by a leftover source segment"
    );
    for i in 1..8 {
        assert_eq!(
            engine
                .get(STREAM, &format!("k{i}"))
                .unwrap()
                .unwrap_or_else(|| panic!("k{i} lost"))
                .value,
            DataValue::String("x".repeat(80))
        );
    }
}

#[test]
fn recovery_after_v3_compaction_publication_before_source_removal() {
    for point in [
        "after_sync_dir",
        "after_segment_sealed",
        "after_pointer_swap",
        "before_unlink",
        "after_first_unlink",
        "after_unlinks",
    ] {
        let (_root, data, key) = v3_compaction_fixture();
        let status = spawn_footer_compaction_child(&data, &key, point);
        assert!(!status.success(), "crash point {point} was not reached");
        let outputs = compacted_segment_files(&data);
        assert_eq!(outputs.len(), 1, "{point}: published output missing");
        assert_eq!(header_version(&outputs[0]), 3);
        assert!(
            has_footer(&outputs[0]),
            "{point}: published output is missing its footer"
        );
        assert!(
            compaction_temp_files(&data).is_empty(),
            "{point}: published output left a temp file"
        );

        if matches!(
            point,
            "after_sync_dir" | "after_segment_sealed" | "after_pointer_swap" | "before_unlink"
        ) {
            let remaining = segment_files(&data)
                .into_iter()
                .filter(|p| !outputs.contains(p))
                .count();
            assert!(
                remaining > 0,
                "{point}: source segments were removed before publication completed"
            );
        }

        let engine = open_meta(&data, &key, 512);
        verify_compaction_records(&engine);
        engine
            .append(STREAM, "after", DataValue::String("ok".into()), false)
            .unwrap();
        drop(engine);

        let engine = open_meta(&data, &key, 512);
        verify_compaction_records(&engine);
        assert!(
            engine.get(STREAM, "after").unwrap().is_some(),
            "{point}: write after recovery was lost"
        );
    }
}

#[test]
fn compaction_copies_footer_entries_and_frame_bytes() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    fs::create_dir_all(&data).unwrap();
    let key = root.path().join("master.key");
    MasterKey::generate().save(&key).unwrap();

    {
        let engine = open_meta(&data, &key, 512);
        write_keys(&engine, "k", 20);
        // Overwrite one key so compaction drops its older copy.
        engine
            .append(STREAM, "k3", DataValue::String("rewritten".into()), false)
            .unwrap();
    }

    let mut before: HashMap<u64, Vec<u8>> = HashMap::new();
    for path in segment_files(&data) {
        before.extend(frame_map(&path));
    }

    {
        let engine = open_meta(&data, &key, 512);
        engine.compact().unwrap();
    }

    let output = segment_files(&data)
        .into_iter()
        .find(|p| {
            p.file_stem()
                .and_then(|s| s.to_str())
                .and_then(|s| s.parse::<u64>().ok())
                .is_some_and(|id| id >= u64::MAX / 2)
        })
        .expect("compaction output segment");
    assert_eq!(header_version(&output), 3);
    assert!(has_footer(&output));

    let after = frame_map(&output);
    assert!(!after.is_empty());
    for (seq, bytes) in &after {
        assert_eq!(
            before.get(seq),
            Some(bytes),
            "frame {seq} changed during compaction"
        );
    }

    let engine = open_meta(&data, &key, 16 * 1024 * 1024);
    for i in 0..20 {
        assert!(
            engine.get(STREAM, &format!("k{i}")).unwrap().is_some(),
            "k{i} lost after compaction"
        );
    }
    assert_eq!(
        engine.get(STREAM, "k3").unwrap().unwrap().value,
        DataValue::String("rewritten".into())
    );
}

#[test]
fn repair_rewrites_footer_for_surviving_frames_and_rebaselines() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    fs::create_dir_all(&data).unwrap();
    let key = root.path().join("master.key");
    MasterKey::generate().save(&key).unwrap();

    {
        let engine = open_meta(&data, &key, 256);
        write_keys(&engine, "k", 30);
    }
    let first = segment_files(&data).into_iter().next().unwrap();
    let segment_id: u64 = first
        .file_stem()
        .and_then(|s| s.to_str())
        .and_then(|s| s.parse().ok())
        .unwrap();
    assert!(has_footer(&first));

    // Corrupt a payload byte of the last frame before the footer.
    let mut bytes = fs::read(&first).unwrap();
    let end = frame_end(&bytes);
    let mut off = 64;
    let mut last = 64;
    while off + 26 <= end {
        let payload_len =
            u32::from_be_bytes(bytes[off + 18..off + 22].try_into().unwrap()) as usize;
        if off + 26 + payload_len > end {
            break;
        }
        last = off;
        off += 26 + payload_len;
    }
    let payload_len = u32::from_be_bytes(bytes[last + 18..last + 22].try_into().unwrap()) as usize;
    assert!(payload_len > 0);
    bytes[last + 26 + payload_len / 2] ^= 0xff;
    fs::write(&first, &bytes).unwrap();

    let cipher = open(
        &data,
        &MasterKeyConfig {
            path: Some(key.clone()),
            ..Default::default()
        },
    )
    .unwrap();
    let report = StorageEngine::repair_with_cipher(
        &data,
        256,
        RecoveryMode::Repair,
        Some(Arc::new(cipher)),
        false,
    )
    .expect("repair should use the footer token");
    assert!(report.stale_risk_frames.is_empty());

    // The truncated sealed segment must still carry a valid footer.
    assert!(
        has_footer(&first),
        "repair did not rewrite the footer for surviving frames"
    );
    let manifest = fs::read_to_string(data.join("integrity.log")).unwrap();
    assert!(
        manifest.contains("\"repair_rebaseline\""),
        "repair did not record a rebaseline event"
    );
    assert!(manifest.contains(&format!("\"segment_id\":{segment_id}")));

    let engine = open_meta(&data, &key, 256);
    let mut present = 0;
    for i in 0..30 {
        if engine.get(STREAM, &format!("k{i}")).unwrap().is_some() {
            present += 1;
        }
    }
    assert!(present >= 29, "too many keys lost after repair: {present}");
}

fn footer_entry_count(path: &Path) -> u64 {
    let bytes = fs::read(path).unwrap();
    if !has_footer(path) {
        return 0;
    }
    let start = frame_end(&bytes);
    // Body: magic[8] version[2] flags[2] token_len[1] reserved[3] segment[8]
    // frame_count[8] frames_hash[32] entry_count[8].
    u64::from_be_bytes(bytes[start + 64..start + 72].try_into().unwrap())
}

#[test]
fn salvage_output_carries_footer_tokens() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    fs::create_dir_all(&data).unwrap();
    let key = root.path().join("master.key");
    MasterKey::generate().save(&key).unwrap();

    {
        let engine = open_meta(&data, &key, 512);
        write_keys(&engine, "k", 16);
    }
    let first = segment_files(&data).into_iter().next().unwrap();
    assert!(has_footer(&first));

    // Corrupt the first frame's payload: the valid frames after it are stranded
    // and must be salvaged into a new segment.
    let mut bytes = fs::read(&first).unwrap();
    let payload_len = u32::from_be_bytes(bytes[82..86].try_into().unwrap()) as usize;
    bytes[64 + 26 + payload_len / 2] ^= 0xff;
    fs::write(&first, &bytes).unwrap();

    let cipher = open(
        &data,
        &MasterKeyConfig {
            path: Some(key.clone()),
            ..Default::default()
        },
    )
    .unwrap();
    let report = StorageEngine::repair_with_options(
        &data,
        512,
        liven::storage::RepairOptions {
            recovery_mode: RecoveryMode::Repair,
            cipher: Some(Arc::new(cipher)),
            accept_stale_risk: false,
            encrypt_metadata: true,
            integrity: liven::integrity::IntegrityOptions::default(),
        },
    )
    .expect("repair should salvage the stranded frames");
    assert!(
        !report.salvage_segments.is_empty(),
        "expected a salvage segment"
    );
    assert!(report.salvaged_frames > 0);

    let mut total_entries = 0u64;
    for (_, path) in &report.salvage_segments {
        assert_eq!(header_version(path), 3, "salvage output must be v3");
        assert!(has_footer(path), "salvage output must carry a footer");
        total_entries += footer_entry_count(path);
    }
    assert_eq!(
        total_entries as usize, report.salvaged_frames,
        "salvage footer must cover the salvaged frames"
    );
}

fn footer_tamper_child() {
    let Ok(dir) = std::env::var("FOOTER_DIR") else {
        return;
    };
    let key = std::env::var("FOOTER_KEY").expect("FOOTER_KEY");
    let signing = std::env::var("FOOTER_SIGNING").expect("FOOTER_SIGNING");
    let anchor = std::env::var("FOOTER_ANCHOR").expect("FOOTER_ANCHOR");
    let engine = open_meta_tamper(
        Path::new(&dir),
        Path::new(&key),
        Some(Path::new(&signing)),
        Path::new(&anchor),
        512,
    )
    .expect("open tamper-level encrypted database");
    engine
        .append(STREAM, "before", DataValue::String("v".into()), false)
        .unwrap();
    write_keys(&engine, "pad", 40);
}

#[test]
fn footer_tamper_child_entrypoint() {
    footer_tamper_child();
}

fn spawn_footer_tamper_child(
    dir: &Path,
    key: &Path,
    signing: &Path,
    anchor: &Path,
    point: &str,
) -> std::process::ExitStatus {
    let exe = std::env::current_exe().unwrap();
    Command::new(exe)
        .arg("--exact")
        .arg("footer_tamper_child_entrypoint")
        .arg("--nocapture")
        .env("FOOTER_DIR", dir)
        .env("FOOTER_KEY", key)
        .env("FOOTER_SIGNING", signing)
        .env("FOOTER_ANCHOR", anchor)
        .env("LIVEN_TEST_CRASH_POINT", point)
        .output()
        .expect("spawn tamper footer crash child")
        .status
}

fn tamper_fixture() -> (tempfile::TempDir, PathBuf, PathBuf, PathBuf, PathBuf) {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    fs::create_dir_all(&data).unwrap();
    let master = root.path().join("master.key");
    MasterKey::generate().save(&master).unwrap();
    let signing = root.path().join("integrity.key");
    init_signing_key(&signing, None).unwrap();
    let anchor = root.path().join("latest.anchor");
    (root, data, master, signing, anchor)
}

#[test]
fn tamper_recovery_seal_completes_and_is_signed() {
    let (_root, data, master, signing, anchor) = tamper_fixture();
    let status =
        spawn_footer_tamper_child(&data, &master, &signing, &anchor, "rollover_after_footer");
    assert!(!status.success(), "crash point not reached");

    // Reopening with the signing key completes the seal and verifies the anchor
    // signature chain.
    let engine = open_meta_tamper(&data, &master, Some(&signing), &anchor, 512)
        .expect("recovery_seal must succeed with the signing key");
    assert!(engine.get(STREAM, "before").unwrap().is_some());
    drop(engine);

    let manifest = fs::read_to_string(data.join("integrity.log")).unwrap();
    assert!(
        manifest.contains("\"recovery_seal\""),
        "recovery_seal event missing: {manifest}"
    );
    let anchor_json: serde_json::Value =
        serde_json::from_slice(&fs::read(&anchor).unwrap()).unwrap();
    assert!(
        anchor_json["signature"]
            .as_str()
            .is_some_and(|s| !s.is_empty()),
        "external anchor is not signed: {anchor_json}"
    );
}

#[test]
fn tamper_recovery_seal_without_signing_key_fails_closed() {
    let (_root, data, master, signing, anchor) = tamper_fixture();
    let status =
        spawn_footer_tamper_child(&data, &master, &signing, &anchor, "rollover_after_footer");
    assert!(!status.success(), "crash point not reached");

    let err = match open_meta_tamper(&data, &master, None, &anchor, 512) {
        Ok(_) => panic!("tamper-level recovery_seal must fail without the signing key"),
        Err(e) => e,
    };
    let message = err.to_string().to_lowercase();
    assert!(
        message.contains("sign"),
        "error must explain the missing signing key: {err}"
    );
}

#[test]
fn footer_gap_for_a_live_key_fails_closed_on_open_and_repair() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    fs::create_dir_all(&data).unwrap();
    let key = root.path().join("master.key");
    MasterKey::generate().save(&key).unwrap();

    {
        let engine = open_meta(&data, &key, 512);
        write_keys(&engine, "k", 16);
    }
    let first = segment_files(&data).into_iter().next().unwrap();
    assert!(has_footer(&first));

    // Drop the last footer entry without dropping its frame: a genuine gap.
    let bytes = fs::read(&first).unwrap();
    let start = frame_end(&bytes);
    let body_end = bytes.len() - 8;
    let body = &bytes[start..body_end];
    let entry_count = u64::from_be_bytes(body[64..72].try_into().unwrap()) as usize;
    assert!(entry_count > 0);
    let mut new_body = Vec::new();
    new_body.extend_from_slice(&body[..64]);
    new_body.extend_from_slice(&((entry_count as u64 - 1).to_be_bytes()));
    new_body.extend_from_slice(&body[72..72 + (entry_count - 1) * 28]);
    let crc = crc32fast::hash(&new_body);
    new_body.extend_from_slice(&crc.to_be_bytes());
    let total = new_body.len() + 8;
    let mut out = bytes[..start].to_vec();
    out.extend_from_slice(&new_body);
    out.extend_from_slice(&(total as u32).to_be_bytes());
    out.extend_from_slice(TRAILER);
    fs::write(&first, &out).unwrap();

    let err = match options(&data, &key, 512, true).open() {
        Ok(_) => panic!("a footer gap for a live key must fail closed on open"),
        Err(e) => e,
    };
    assert!(
        err.to_string().contains("missing an entry"),
        "open error must name the gap: {err}"
    );

    let cipher = open(
        &data,
        &MasterKeyConfig {
            path: Some(key.clone()),
            ..Default::default()
        },
    )
    .unwrap();
    let err = StorageEngine::repair_with_options(
        &data,
        512,
        liven::storage::RepairOptions {
            recovery_mode: RecoveryMode::Repair,
            cipher: Some(Arc::new(cipher)),
            accept_stale_risk: false,
            encrypt_metadata: true,
            integrity: liven::integrity::IntegrityOptions::default(),
        },
    )
    .expect_err("repair must report the footer gap");
    assert!(
        err.to_string().contains("missing an entry"),
        "repair error must name the gap: {err}"
    );
}

fn footer_crash_child() {
    let Ok(dir) = std::env::var("FOOTER_DIR") else {
        return;
    };
    let key = std::env::var("FOOTER_KEY").expect("FOOTER_KEY");
    let engine = open_meta(Path::new(&dir), Path::new(&key), 512);
    engine
        .append(STREAM, "before", DataValue::String("v".into()), false)
        .unwrap();
    write_keys(&engine, "pad", 40);
}

#[test]
fn footer_crash_child_entrypoint() {
    footer_crash_child();
}

fn spawn_footer_child(dir: &Path, key: &Path, point: &str) -> std::process::ExitStatus {
    let exe = std::env::current_exe().unwrap();
    Command::new(exe)
        .arg("--exact")
        .arg("footer_crash_child_entrypoint")
        .arg("--nocapture")
        .env("FOOTER_DIR", dir)
        .env("FOOTER_KEY", key)
        .env("LIVEN_TEST_CRASH_POINT", point)
        .output()
        .expect("spawn footer crash child")
        .status
}

#[test]
fn recovery_completes_a_fsynced_footer_without_manifest_seal() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    fs::create_dir_all(&data).unwrap();
    let key = root.path().join("master.key");
    MasterKey::generate().save(&key).unwrap();

    let status = spawn_footer_child(&data, &key, "rollover_after_footer");
    assert!(!status.success(), "crash point not reached");

    let engine = open_meta(&data, &key, 512);
    assert!(
        engine.get(STREAM, "before").unwrap().is_some(),
        "acknowledged write lost while completing a seal"
    );
    let manifest = fs::read_to_string(data.join("integrity.log")).unwrap();
    assert!(
        manifest.contains("\"recovery_seal\""),
        "recovery did not record the completed seal: {manifest}"
    );
}

#[test]
fn seal_without_new_active_creates_one_above_existing_files() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    fs::create_dir_all(&data).unwrap();
    let key = root.path().join("master.key");
    MasterKey::generate().save(&key).unwrap();

    let status = spawn_footer_child(&data, &key, "rollover_after_seal");
    assert!(!status.success(), "crash point not reached");

    let engine = open_meta(&data, &key, 512);
    assert!(engine.get(STREAM, "before").unwrap().is_some());
    // Write into the freshly created active segment, then reopen: the id must
    // not collide with an existing file.
    write_keys(&engine, "after", 4);
    drop(engine);

    let engine = open_meta(&data, &key, 512);
    for i in 0..4 {
        assert!(
            engine.get(STREAM, &format!("after{i}")).unwrap().is_some(),
            "after{i} lost after id re-seeding"
        );
    }
}
