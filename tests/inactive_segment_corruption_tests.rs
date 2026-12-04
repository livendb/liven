//! Phase 0, step 6: a CRC failure in an *inactive* segment must not remove
//! keys from the readable prefix of that segment. Recovery truncates the
//! unreadable tail (after a torn-region backup) and reports it, instead of the
//! old behaviour where `process_deferred_tears` deleted every key pointing into
//! the segment.

use liven::storage::StorageEngine;
use liven::types::DataValue;
use std::path::{Path, PathBuf};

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

/// Returns `(offset, payload_len, key)` for every complete frame in `path`.
fn frames(path: &Path) -> Vec<(u64, u32, String)> {
    let data = std::fs::read(path).unwrap();
    let mut out = Vec::new();
    let mut off = 0usize;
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

        // Payload layout: u16 stream_len | stream | u16 key_len | key | value.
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

#[test]
fn inactive_segment_crc_failure_keeps_readable_prefix() {
    let dir = tempfile::tempdir().unwrap();

    {
        let engine = StorageEngine::new(dir.path(), 120).unwrap();
        for i in 0..10 {
            engine
                .append(
                    "s",
                    &format!("k{i}"),
                    DataValue::String(format!("v{i}")),
                    false,
                )
                .unwrap();
        }
    }

    let files = segment_files(dir.path());
    assert!(
        files.len() >= 3,
        "need several segments, got {}",
        files.len()
    );

    // The lowest-id segment is inactive (the highest-id segment is the active
    // write target). Corrupt the CRC of its final frame; there is nothing after
    // it, so recovery must truncate rather than fail closed.
    let target = files.first().unwrap().clone();
    let frames = frames(&target);
    assert!(
        frames.len() >= 2,
        "need a readable prefix plus a corrupt tail frame, got {}",
        frames.len()
    );
    let (last_off, _, _) = *frames.last().unwrap();

    let mut data = std::fs::read(&target).unwrap();
    data[last_off as usize + 22] ^= 0xFF;
    std::fs::write(&target, &data).unwrap();

    let engine = StorageEngine::new(dir.path(), 120).unwrap();
    let report = engine.recovery_report.as_ref().unwrap();
    let target_id: u64 = target
        .file_stem()
        .and_then(|s| s.to_str())
        .and_then(|s| s.parse().ok())
        .expect("segment file stem is a u64");

    assert!(report.had_issues, "corruption must be reported");
    assert!(
        report
            .truncated_segments
            .iter()
            .any(|(id, _, _)| *id == target_id),
        "inactive segment {target_id} should be truncated, got {report:?}"
    );

    // Keys written before the corrupt frame must survive: this is the
    // regression the old `SkipRemainder` + key-removal path broke.
    for (_, _, key) in &frames[..frames.len() - 1] {
        assert!(
            engine.get("s", key).unwrap().is_some(),
            "{key} (readable prefix) was dropped"
        );
    }
    // The active segment is untouched.
    assert!(
        engine.get("s", "k9").unwrap().is_some(),
        "k9 (active segment) was dropped"
    );
}
