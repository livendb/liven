use liven::integrity::{IntegrityLevel, IntegrityOptions, VerifyOnOpen};
use liven::storage::StorageOptions;
use liven::types::DataValue;
use std::fs;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

fn options(dir: &Path) -> StorageOptions {
    StorageOptions::new(dir)
        .segment_size(512)
        .max_index_ram_bytes(64 * 1024 * 1024)
        .max_fds(32)
        .integrity(IntegrityOptions {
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
        })
}

fn append_many(engine: &liven::storage::StorageEngine, prefix: &str, count: usize) {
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

fn snapshot_files(dir: &Path) -> Vec<PathBuf> {
    let snapshots = dir.join("snapshots");
    let Ok(entries) = fs::read_dir(snapshots) else {
        return Vec::new();
    };
    entries
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("snap"))
        .collect()
}

#[test]
fn snapshot_covers_cut_and_replays_tail() {
    let dir = TempDir::new().unwrap();
    {
        let engine = options(dir.path()).open().unwrap();
        append_many(&engine, "before", 12);
        let path = engine.write_snapshot().unwrap().expect("snapshot");
        assert!(path.exists());
        append_many(&engine, "after", 4);
    }

    assert!(!snapshot_files(dir.path()).is_empty());
    let engine = options(dir.path()).open().unwrap();
    assert!(engine.loaded_snapshot_watermark().is_some());
    for i in 0..12 {
        assert!(
            engine
                .get("events", &format!("before-{i}"))
                .unwrap()
                .is_some()
        );
    }
    for i in 0..4 {
        assert!(
            engine
                .get("events", &format!("after-{i}"))
                .unwrap()
                .is_some()
        );
    }
    assert!(
        fs::read_to_string(dir.path().join("integrity.log"))
            .unwrap()
            .contains("\"snapshot\""),
        "snapshot should be recorded in the integrity manifest"
    );
}

#[test]
fn corrupt_snapshot_is_discarded_and_full_replay_still_opens() {
    let dir = TempDir::new().unwrap();
    {
        let engine = options(dir.path()).open().unwrap();
        append_many(&engine, "corrupt", 12);
        engine.write_snapshot().unwrap().expect("snapshot");
    }
    let files = snapshot_files(dir.path());
    assert!(!files.is_empty());
    for path in files {
        let mut bytes = fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0x01;
        fs::write(&path, bytes).unwrap();
    }

    let engine = options(dir.path()).open().unwrap();
    assert!(engine.loaded_snapshot_watermark().is_none());
    for i in 0..12 {
        assert!(
            engine
                .get("events", &format!("corrupt-{i}"))
                .unwrap()
                .is_some()
        );
    }
}

#[test]
fn compaction_writes_a_fresh_snapshot() {
    let dir = TempDir::new().unwrap();
    {
        let engine = options(dir.path()).open().unwrap();
        append_many(&engine, "compact", 20);
        engine.compact().unwrap();
        assert!(!snapshot_files(dir.path()).is_empty());
    }
    let engine = options(dir.path()).open().unwrap();
    assert!(engine.loaded_snapshot_watermark().is_some());
    for i in 0..20 {
        assert!(
            engine
                .get("events", &format!("compact-{i}"))
                .unwrap()
                .is_some()
        );
    }
}

#[test]
fn snapshot_after_retention_still_opens() {
    let dir = TempDir::new().unwrap();
    {
        let engine = options(dir.path()).open().unwrap();
        append_many(&engine, "retain", 16);
        std::thread::sleep(std::time::Duration::from_millis(20));
        engine.set_default_retention(1);
        engine.enforce_retention().unwrap();
        engine.write_snapshot().unwrap();
    }
    let engine = options(dir.path()).open().unwrap();
    assert_eq!(
        engine.integrity_status(),
        liven::integrity::IntegrityStatus::Ready
    );
}

#[test]
fn snapshot_then_post_cut_rollover_recovers_every_key() {
    // The snapshot's cut excludes the active segment's later frames. Those
    // frames can end up in a sealed segment (rollover) and must still be
    // replayed.
    let dir = TempDir::new().unwrap();
    {
        let engine = options(dir.path()).open().unwrap();
        append_many(&engine, "pre", 8);
        engine.write_snapshot().unwrap().expect("snapshot");
        append_many(&engine, "post", 40);
    }
    let engine = options(dir.path()).open().unwrap();
    assert!(
        engine.loaded_snapshot_watermark().is_some(),
        "the snapshot must survive its active segment growing and sealing"
    );
    for i in 0..8 {
        assert!(
            engine.get("events", &format!("pre-{i}")).unwrap().is_some(),
            "pre-cut key pre-{i} lost"
        );
    }
    for i in 0..40 {
        assert!(
            engine
                .get("events", &format!("post-{i}"))
                .unwrap()
                .is_some(),
            "post-cut key post-{i} lost"
        );
    }
}

#[test]
fn stale_snapshot_after_compaction_is_discarded_and_full_replay_opens() {
    let dir = TempDir::new().unwrap();
    {
        let engine = options(dir.path()).open().unwrap();
        append_many(&engine, "old", 24);
        engine.write_snapshot().unwrap().expect("snapshot A");
        append_many(&engine, "new", 24);
        engine.compact().unwrap();
    }

    // Simulate a crash after compaction deleted its inputs but before its fresh
    // snapshot was written: keep only the pre-compaction snapshot. It now
    // references deleted segments and must be discarded, falling back to a
    // full replay.
    let mut parsed: Vec<(u64, PathBuf)> = snapshot_files(dir.path())
        .into_iter()
        .filter_map(|p| {
            let bytes = fs::read(&p).ok()?;
            if bytes.len() < 20 {
                return None;
            }
            Some((u64::from_be_bytes(bytes[12..20].try_into().ok()?), p))
        })
        .collect();
    parsed.sort_by_key(|(watermark, _)| *watermark);
    assert!(
        parsed.len() >= 2,
        "expected a pre- and post-compaction snapshot"
    );
    for (_, path) in parsed.iter().skip(1) {
        fs::remove_file(path).unwrap();
    }
    assert!(
        parsed[0].1.exists(),
        "the stale snapshot must remain on disk"
    );

    let engine = options(dir.path()).open().unwrap();
    assert!(
        engine.loaded_snapshot_watermark().is_none(),
        "a snapshot referencing deleted segments must be discarded"
    );
    for i in 0..24 {
        assert!(
            engine.get("events", &format!("old-{i}")).unwrap().is_some(),
            "old-{i} lost during full replay"
        );
        assert!(
            engine.get("events", &format!("new-{i}")).unwrap().is_some(),
            "new-{i} lost during full replay"
        );
    }
}

/// A snapshot lets recovery skip replaying the sealed prefix. Corruption that
/// appears in a sealed segment after the snapshot was taken is therefore not
/// seen at open (the open is deliberately cheap), but any read that lands on
/// the bad frame must still fail closed instead of returning bad data.
#[test]
fn snapshot_open_defers_sealed_corruption_to_read() {
    let dir = TempDir::new().unwrap();
    {
        let engine = options(dir.path()).open().unwrap();
        engine
            .append(
                "events",
                "corrupt-me",
                DataValue::String("x".repeat(100)),
                false,
            )
            .unwrap();
        append_many(&engine, "pad", 12);
        engine.write_snapshot().unwrap().expect("snapshot");
    }

    let mut segments: Vec<PathBuf> = fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("liven"))
        .collect();
    segments.sort();
    let first = &segments[0];
    let mut data = fs::read(first).unwrap();
    let start = if data.len() >= 64 && &data[..8] == b"LIVENv2\0" {
        64
    } else {
        0
    };
    // Flip a byte of the first frame's crc32 field.
    data[start + 22] ^= 0xFF;
    fs::write(first, data).unwrap();

    let engine = options(dir.path()).open().unwrap();
    assert!(
        engine.loaded_snapshot_watermark().is_some(),
        "the snapshot should load despite corruption in a sealed segment"
    );
    assert!(
        engine.get("events", "corrupt-me").is_err(),
        "reading a corrupted sealed frame must fail closed"
    );
}
