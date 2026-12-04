//! Compaction must copy frames verbatim (header + payload), verify CRCs, and
//! refuse frames the target format cannot represent.

use liven::storage::StorageOptions;
use liven::types::{DataValue, LogPointer};
use std::path::Path;

fn raw_frame(dir: &Path, ptr: &LogPointer) -> Vec<u8> {
    let path = dir.join(format!("{:020}.liven", ptr.segment_id));
    let data = std::fs::read(&path).unwrap();
    let off = ptr.file_offset as usize;
    let payload_len = u32::from_be_bytes([
        data[off + 18],
        data[off + 19],
        data[off + 20],
        data[off + 21],
    ]) as usize;
    data[off..off + 26 + payload_len].to_vec()
}

#[test]
fn compaction_preserves_frames_byte_for_byte() {
    let dir = tempfile::tempdir().unwrap();
    let e = StorageOptions::new(dir.path())
        .segment_size(220)
        .open()
        .unwrap();
    for i in 0..10 {
        e.append(
            "s",
            &format!("k{i}"),
            DataValue::String(format!("v{i}")),
            false,
        )
        .unwrap();
    }
    // Supersede one key and delete another so compaction drops dead frames.
    e.append("s", "k0", DataValue::String("v0b".into()), false)
        .unwrap();
    e.append("s", "k1", DataValue::Null, true).unwrap();
    for i in 10..16 {
        e.append(
            "s",
            &format!("k{i}"),
            DataValue::String(format!("v{i}")),
            false,
        )
        .unwrap();
    }

    let keys = e.list_keys("s");
    let before: Vec<(String, Vec<u8>)> = keys
        .iter()
        .filter_map(|k| {
            e.pointer("s", k)
                .map(|p| (k.clone(), raw_frame(dir.path(), &p)))
        })
        .collect();
    assert!(!before.is_empty());

    e.compact().unwrap();

    for (key, bytes) in before {
        let ptr = e.pointer("s", &key).expect("live key after compaction");
        assert_eq!(
            raw_frame(dir.path(), &ptr),
            bytes,
            "frame for '{key}' must be byte-for-byte identical after compaction"
        );
    }
}

#[test]
fn compaction_refuses_v2_frames_into_v1_target() {
    let dir = tempfile::tempdir().unwrap();
    {
        let e = StorageOptions::new(dir.path())
            .segment_size(220)
            .format_version(2)
            .open()
            .unwrap();
        for i in 0..12 {
            e.append(
                "s",
                &format!("k{i}"),
                DataValue::String(format!("v{i}")),
                false,
            )
            .unwrap();
        }
    }

    // Reopen as a v1 writer: compaction must refuse to copy 0x10 frames.
    let e = StorageOptions::new(dir.path())
        .segment_size(220)
        .format_version(1)
        .open()
        .unwrap();
    let err = e.compact().unwrap_err();
    assert!(
        err.to_string().contains("format_version = 1"),
        "expected a format-guard error, got {err}"
    );
    // Sources were kept, so reads still work.
    assert!(e.get("s", "k0").unwrap().is_some());
}

#[test]
fn compaction_aborts_on_crc_mismatch() {
    let dir = tempfile::tempdir().unwrap();
    let e = StorageOptions::new(dir.path())
        .segment_size(220)
        .open()
        .unwrap();
    for i in 0..12 {
        e.append(
            "s",
            &format!("k{i}"),
            DataValue::String(format!("v{i}")),
            false,
        )
        .unwrap();
    }

    let active = e.active_segment_id();
    let keys = e.list_keys("s");
    let (bad_key, bad_ptr) = keys
        .iter()
        .find_map(|k| {
            let p = e.pointer("s", k)?;
            (p.segment_id != active).then(|| (k.clone(), p))
        })
        .expect("need a live key in an inactive segment");

    // Flip one payload byte: the CRC no longer matches.
    let seg = dir.path().join(format!("{:020}.liven", bad_ptr.segment_id));
    let mut data = std::fs::read(&seg).unwrap();
    data[bad_ptr.file_offset as usize + 26] ^= 0xff;
    std::fs::write(&seg, &data).unwrap();

    let err = e.compact().unwrap_err();
    assert!(
        err.to_string().to_lowercase().contains("crc"),
        "expected a CRC abort, got {err}"
    );

    // A different key still reads (old segments kept).
    let other = keys.iter().find(|k| **k != bad_key).unwrap();
    assert!(e.get("s", other).unwrap().is_some());
}
