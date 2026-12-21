//! Phase 0, step 6:
//!
//! (a) When a key's newest frame sits in a truncated tail and an older version
//!     exists earlier, the key must be dropped and reported — never resurrect a
//!     stale value or a deleted key.
//! (b) `Default` recovery must fail closed for mid-file corruption in an
//!     inactive segment. Only `Repair` may truncate/salvage it.

use liven::storage::{RecoveryMode, StorageEngine};
use liven::types::DataValue;
use std::path::{Path, PathBuf};

const SEG: u64 = 512;

fn segment_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("liven"))
        .collect();
    files.sort();
    files
}

/// v2 segments start with the 64-byte magic header; v1 is headerless.
fn frame_start(data: &[u8]) -> usize {
    if data.len() >= 64 && &data[..8] == b"LIVENv2\0" {
        64
    } else {
        0
    }
}

/// Returns `(offset, payload_len, key)` for every complete frame.
fn frames(path: &Path) -> Vec<(u64, u32, String)> {
    let data = std::fs::read(path).unwrap();
    let mut out = Vec::new();
    let mut off = frame_start(&data);
    while off + 26 <= data.len() {
        let len = u32::from_be_bytes([
            data[off + 18],
            data[off + 19],
            data[off + 20],
            data[off + 21],
        ]);
        let payload = off + 26;
        if payload + len as usize > data.len() {
            break;
        }
        let stream_len = u16::from_be_bytes([data[payload], data[payload + 1]]) as usize;
        let key_len_off = payload + 2 + stream_len;
        if key_len_off + 2 > data.len() {
            break;
        }
        let key_len = u16::from_be_bytes([data[key_len_off], data[key_len_off + 1]]) as usize;
        let key_off = key_len_off + 2;
        if key_off + key_len > data.len() {
            break;
        }
        let key = String::from_utf8_lossy(&data[key_off..key_off + key_len]).to_string();
        out.push((off as u64, len, key));
        off = payload + len as usize;
    }
    out
}

fn corrupt_crc(path: &Path, offset: u64) {
    let mut data = std::fs::read(path).unwrap();
    data[offset as usize + 22] ^= 0xFF;
    std::fs::write(path, &data).unwrap();
}

/// Highest-id segment containing `key`, with the offset of its last frame.
fn last_frame_for(dir: &Path, key: &str) -> Option<(PathBuf, u64)> {
    let mut found = None;
    for path in segment_files(dir) {
        for (off, _, k) in frames(&path) {
            if k == key {
                found = Some((path.clone(), off));
            }
        }
    }
    found
}

fn pad(engine: &StorageEngine, n: usize) {
    for i in 0..n {
        engine
            .append(
                "s",
                &format!("p{i}"),
                DataValue::String("p".to_string()),
                false,
            )
            .unwrap();
    }
}

#[test]
fn default_mode_fails_closed_for_inactive_mid_file_crc() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = StorageEngine::new(dir.path(), SEG).unwrap();
        for i in 0..6 {
            engine
                .append(
                    "s",
                    &format!("k{i}"),
                    DataValue::String(format!("v{i}")),
                    false,
                )
                .unwrap();
        }
        pad(&engine, 40);
    }

    // A clean close writes a snapshot, which makes open deliberately cheap and
    // defers sealed-segment corruption to read (see snapshot_tests). This test
    // covers the full-scan path, so remove the snapshot first.
    let _ = std::fs::remove_dir_all(dir.path().join("snapshots"));

    // Corrupt the final frame of the lowest-id (inactive) segment. There is
    // nothing valid after it, so this is exactly the mid-file case that must
    // not be truncated without --repair.
    let target = segment_files(dir.path()).first().unwrap().clone();
    let target_frames = frames(&target);
    assert!(!target_frames.is_empty());
    let (off, _, _) = *target_frames.last().unwrap();
    corrupt_crc(&target, off);

    let err = StorageEngine::new(dir.path(), SEG)
        .err()
        .expect("default mode must refuse to truncate an inactive segment");
    assert!(
        err.to_string().contains("repair"),
        "error should point at --repair, got: {err}"
    );
}

#[test]
fn repair_truncates_inactive_tail_and_keeps_readable_prefix() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = StorageEngine::new(dir.path(), SEG).unwrap();
        for i in 0..6 {
            engine
                .append(
                    "s",
                    &format!("k{i}"),
                    DataValue::String(format!("v{i}")),
                    false,
                )
                .unwrap();
        }
        pad(&engine, 40);
    }

    let target = segment_files(dir.path()).first().unwrap().clone();
    let target_frames = frames(&target);
    assert!(
        target_frames.len() >= 2,
        "need a readable prefix plus a corrupt tail"
    );
    let (off, _, dropped_key) = target_frames.last().unwrap();
    let off = *off;
    let dropped_key = dropped_key.clone();
    corrupt_crc(&target, off);

    let engine =
        StorageEngine::new_with_recovery_mode(dir.path(), SEG, RecoveryMode::Repair).unwrap();
    let report = engine.recovery_report.as_ref().unwrap();
    let target_id: u64 = target
        .file_stem()
        .and_then(|s| s.to_str())
        .and_then(|s| s.parse().ok())
        .unwrap();

    assert!(report.had_issues);
    assert!(
        report
            .truncated_segments
            .iter()
            .any(|(id, _, _)| *id == target_id),
        "segment {target_id} should be truncated: {report:?}"
    );
    assert!(
        report
            .dropped_keys
            .iter()
            .any(|(label, _, _)| label == &format!("s:{dropped_key}")),
        "the truncated key must be reported: {report:?}"
    );

    // Every key before the corrupt frame survives.
    for (_, _, key) in &target_frames[..target_frames.len() - 1] {
        assert!(
            engine.get("s", key).unwrap().is_some(),
            "{key} (readable prefix) was dropped"
        );
    }
    // The corrupt key is gone, not silently left behind.
    assert!(engine.get("s", &dropped_key).unwrap().is_none());
}

#[test]
fn repair_drops_older_value_when_newest_frame_is_truncated() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = StorageEngine::new(dir.path(), SEG).unwrap();
        // v1 lands in an early segment.
        engine
            .append("s", "k", DataValue::String("v1".to_string()), false)
            .unwrap();
        pad(&engine, 40);
        // v2 lands in a later, now-inactive segment.
        engine
            .append("s", "k", DataValue::String("v2".to_string()), false)
            .unwrap();
        pad(&engine, 40);
    }

    let (path, off) = last_frame_for(dir.path(), "k").expect("k frame");
    corrupt_crc(&path, off);

    let engine =
        StorageEngine::new_with_recovery_mode(dir.path(), SEG, RecoveryMode::Repair).unwrap();
    let report = engine.recovery_report.as_ref().unwrap();

    assert!(
        report
            .dropped_keys
            .iter()
            .any(|(label, _, _)| label == "s:k"),
        "k must be reported as dropped: {report:?}"
    );
    assert!(
        engine.get("s", "k").unwrap().is_none(),
        "older value v1 must not be resurrected"
    );
}

#[test]
fn repair_does_not_resurrect_deleted_key() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = StorageEngine::new(dir.path(), SEG).unwrap();
        engine
            .append("s", "k", DataValue::String("v1".to_string()), false)
            .unwrap();
        pad(&engine, 40);
        // Tombstone lands in a later, now-inactive segment.
        engine.append("s", "k", DataValue::Null, true).unwrap();
        pad(&engine, 40);
    }

    let (path, off) = last_frame_for(dir.path(), "k").expect("tombstone frame");
    corrupt_crc(&path, off);

    let engine =
        StorageEngine::new_with_recovery_mode(dir.path(), SEG, RecoveryMode::Repair).unwrap();
    let report = engine.recovery_report.as_ref().unwrap();
    assert!(
        report
            .dropped_keys
            .iter()
            .any(|(label, _, _)| label == "s:k"),
        "the deleted key must be reported as dropped: {report:?}"
    );
    assert!(
        engine.get("s", "k").unwrap().is_none(),
        "a deleted key must not be resurrected from its older value"
    );
}
