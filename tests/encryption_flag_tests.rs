//! 0.2.0 must reject frames that carry the encrypted-payload flag (0x08)
//! explicitly, instead of attempting to parse them.

use liven::error::LivenError;
use liven::storage::{SEGMENT_MAGIC, StorageEngine, StorageOptions};
use liven::types::DataValue;
use std::fs;
use std::path::{Path, PathBuf};

fn only_segment(dir: &Path) -> PathBuf {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("liven"))
        .collect();
    files.sort();
    assert_eq!(files.len(), 1, "expected exactly one segment");
    files.pop().unwrap()
}

/// Mark the first frame's encrypted flag (`0x08`) in place. The frame CRC covers
/// only the payload, so flipping a header flag leaves the CRC valid.
fn set_encrypted_flag(seg: &Path) {
    let mut data = fs::read(seg).unwrap();
    assert_eq!(&data[..8], &SEGMENT_MAGIC, "expected a v2 segment");
    let frame_flags_byte = 64 + 17; // 64-byte v2 header + 17-byte frame offset
    data[frame_flags_byte] |= 0x08;
    fs::write(seg, &data).unwrap();
}

#[test]
fn encrypted_flag_is_rejected_on_live_read_and_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageOptions::new(dir.path())
        .segment_size(1 << 20)
        .open()
        .unwrap();
    engine
        .append("s", "k", DataValue::String("v".into()), false)
        .unwrap();
    set_encrypted_flag(&only_segment(dir.path()));

    // Live read path: decode_frame_payload must reject, not parse.
    let err = engine.get("s", "k").unwrap_err();
    assert!(
        matches!(err, LivenError::EncryptedPayloadUnsupported { .. }),
        "get must reject an encrypted frame, got {err:?}"
    );
    drop(engine);

    // Recovery: must fail closed with the same actionable error.
    let err = StorageEngine::new(dir.path(), 1 << 20)
        .err()
        .expect("recovery must refuse an encrypted payload");
    assert!(
        matches!(err, LivenError::EncryptedPayloadUnsupported { .. }),
        "recovery must reject an encrypted frame, got {err:?}"
    );
    assert!(
        err.to_string().contains("encrypted") && err.to_string().contains("key"),
        "error should explain it needs a newer Liven and the key: {err}"
    );
}
