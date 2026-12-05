//! Engine-level at-rest encryption tests (Phase 1, feature `crypto`).
#![cfg(feature = "crypto")]

use liven::cipher::EncryptionMode;
use liven::crypto::{MasterKey, MasterKeyConfig, OpenedCrypto, open};
use liven::error::LivenError;
use liven::executor::execute_query;
use liven::parser::parse_query;
use liven::storage::{SEGMENT_MAGIC, StorageEngine, StorageOptions};
use liven::types::{DataValue, Record};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn make_key(path: &Path) {
    MasterKey::generate().save(path).unwrap();
}

fn open_crypto(data: &Path, key: &Path) -> OpenedCrypto {
    open(
        data,
        &MasterKeyConfig {
            path: Some(key.to_path_buf()),
            ..Default::default()
        },
    )
    .unwrap()
}

fn encrypted_options(data: &Path, key: &Path, mode: EncryptionMode) -> StorageOptions {
    let cipher = open_crypto(data, key);
    StorageOptions::new(data)
        .format_version(2)
        .encryption_mode(mode)
        .cipher(Arc::new(cipher))
}

fn encrypted_metadata_options(data: &Path, key: &Path, mode: EncryptionMode) -> StorageOptions {
    encrypted_options(data, key, mode).encrypt_metadata(true)
}

fn setup() -> (tempfile::TempDir, PathBuf, PathBuf) {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let key = root.path().join("master.key");
    fs::create_dir_all(&data).unwrap();
    make_key(&key);
    (root, data, key)
}

fn string_of(rec: &Record) -> String {
    match &rec.value {
        DataValue::String(s) => s.clone(),
        other => panic!("expected a string value, got {other:?}"),
    }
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

fn all_segment_bytes(dir: &Path) -> Vec<u8> {
    let mut out = Vec::new();
    for path in segment_files(dir) {
        out.extend_from_slice(&fs::read(path).unwrap());
    }
    out
}

fn frame_flags(dir: &Path) -> Vec<u8> {
    let mut flags = Vec::new();
    for path in segment_files(dir) {
        let bytes = fs::read(path).unwrap();
        let mut off = if bytes.starts_with(&SEGMENT_MAGIC) {
            64
        } else {
            0
        };
        while off + 26 <= bytes.len() {
            let payload_len = u32::from_be_bytes([
                bytes[off + 18],
                bytes[off + 19],
                bytes[off + 20],
                bytes[off + 21],
            ]) as usize;
            flags.push(bytes[off + 17]);
            let frame_len = 26 + payload_len;
            if off + frame_len > bytes.len() {
                break;
            }
            off += frame_len;
        }
    }
    flags
}

#[test]
fn encrypted_roundtrip_and_at_rest_ciphertext() {
    let (_root, data, key) = setup();
    let value = "super-secret-value-42";

    let engine = encrypted_options(&data, &key, EncryptionMode::On)
        .open()
        .unwrap();
    engine
        .append("secrets", "k", DataValue::String(value.into()), false)
        .unwrap();
    assert_eq!(
        string_of(&engine.get("secrets", "k").unwrap().unwrap()),
        value
    );
    drop(engine);

    // The value must not appear in cleartext, but the metadata (stream name)
    // stays readable by design.
    let bytes = all_segment_bytes(&data);
    assert!(
        !bytes.windows(value.len()).any(|w| w == value.as_bytes()),
        "plaintext value found on disk"
    );
    assert!(
        bytes.windows(b"secrets".len()).any(|w| w == b"secrets"),
        "cleartext metadata should remain readable"
    );
    assert!(
        frame_flags(&data).iter().any(|f| f & 0x08 != 0),
        "expected at least one encrypted frame"
    );

    // Reopen with the key: identical ciphertext must decrypt.
    let engine = encrypted_options(&data, &key, EncryptionMode::On)
        .open()
        .unwrap();
    assert_eq!(
        string_of(&engine.get("secrets", "k").unwrap().unwrap()),
        value
    );
}

#[test]
fn off_mode_still_decrypts_existing_frames() {
    let (_root, data, key) = setup();
    {
        let engine = encrypted_options(&data, &key, EncryptionMode::On)
            .open()
            .unwrap();
        engine
            .append("s", "k", DataValue::String("w".into()), false)
            .unwrap();
    }

    // `Off` never encrypts new writes, but must still read what is encrypted.
    let engine = encrypted_options(&data, &key, EncryptionMode::Off)
        .open()
        .unwrap();
    assert_eq!(string_of(&engine.get("s", "k").unwrap().unwrap()), "w");

    // A new write in `Off` mode is plaintext.
    engine
        .append(
            "s",
            "plain",
            DataValue::String("PLAINTEXT-MARKER".into()),
            false,
        )
        .unwrap();
    drop(engine);
    let bytes = all_segment_bytes(&data);
    assert!(
        bytes
            .windows(b"PLAINTEXT-MARKER".len())
            .any(|w| w == b"PLAINTEXT-MARKER"),
        "off-mode writes should remain plaintext"
    );
}

#[test]
fn required_without_cipher_refuses_startup() {
    let (_root, data, _key) = setup();
    let err = match StorageOptions::new(&data)
        .format_version(2)
        .encryption_mode(EncryptionMode::Required)
        .open()
    {
        Ok(_) => panic!("required mode without a cipher must refuse startup"),
        Err(e) => e,
    };
    assert!(
        matches!(err, LivenError::Config(ref m) if m.contains("cipher")),
        "expected a cipher-required config error, got {err:?}"
    );
}

#[test]
fn encryption_cannot_be_enabled_on_format_v1() {
    let (_root, data, key) = setup();
    let cipher = open_crypto(&data, &key);
    let err = match StorageOptions::new(&data)
        .format_version(1)
        .encryption_mode(EncryptionMode::On)
        .cipher(Arc::new(cipher))
        .open()
    {
        Ok(_) => panic!("encryption on format v1 must refuse startup"),
        Err(e) => e,
    };
    assert!(
        matches!(err, LivenError::Config(ref m) if m.contains("format_version = 1")),
        "expected a format-version config error, got {err:?}"
    );
}

#[test]
fn required_reports_remaining_plaintext_frames() {
    let (_root, data, key) = setup();
    {
        // Plaintext database (encryption off, no cipher).
        let engine = StorageOptions::new(&data).format_version(2).open().unwrap();
        engine
            .append("s", "old", DataValue::String("legacy".into()), false)
            .unwrap();
    }

    let engine = encrypted_options(&data, &key, EncryptionMode::Required)
        .open()
        .unwrap();
    let report = engine.recovery_report().expect("recovery report");
    assert!(
        report.plaintext_frames >= 1,
        "required mode should report plaintext frames, got {}",
        report.plaintext_frames
    );
    // Plaintext frames are still readable until rewritten.
    assert_eq!(
        string_of(&engine.get("s", "old").unwrap().unwrap()),
        "legacy"
    );
}

#[test]
fn missing_key_fails_closed_and_loses_no_data() {
    let (_root, data, key) = setup();
    {
        let engine = encrypted_options(&data, &key, EncryptionMode::On)
            .open()
            .unwrap();
        engine
            .append("s", "k", DataValue::String("durable".into()), false)
            .unwrap();
    }

    // No cipher: recovery must not pretend the ciphertext is readable.
    let err = match StorageOptions::new(&data).format_version(2).open() {
        Ok(_) => panic!("opening without a key must fail closed"),
        Err(e) => e,
    };
    assert!(
        matches!(err, LivenError::EncryptedPayloadUnsupported { .. }),
        "expected encrypted-payload error, got {err:?}"
    );

    // With the right key the data is still there.
    let engine = encrypted_options(&data, &key, EncryptionMode::On)
        .open()
        .unwrap();
    assert_eq!(
        string_of(&engine.get("s", "k").unwrap().unwrap()),
        "durable"
    );
}

#[test]
fn shredded_tenant_bytes_are_purged_after_compaction() {
    let (_root, data, key) = setup();
    let engine = StorageOptions::new(&data)
        .format_version(2)
        .segment_size(256)
        .encryption_mode(EncryptionMode::On)
        .cipher(Arc::new(open_crypto(&data, &key)))
        .open()
        .unwrap();

    // Write the other tenant first, then acme, so acme's newest frames live in
    // the *active* segment at shred time. The purge must roll it over.
    let other = engine.namespace(&["other"]);
    for i in 0..200 {
        other
            .insert(
                "notes",
                &format!("k{i}"),
                DataValue::String(format!("value-{i}")),
            )
            .unwrap();
    }
    let acme = engine.namespace(&["acme"]);
    for i in 0..20 {
        acme.insert(
            "notes",
            &format!("secret-key-{i}"),
            DataValue::String(format!("secret-value-{i}")),
        )
        .unwrap();
    }

    assert!(
        engine
            .namespace(&["acme"])
            .contains_key("notes", "secret-key-0")
    );
    engine.shred_tenant("acme").unwrap();
    assert!(
        !engine
            .namespace(&["acme"])
            .contains_key("notes", "secret-key-0")
    );

    drop(engine);
    let bytes = all_segment_bytes(&data);
    assert!(
        !bytes.windows(b"acme".len()).any(|w| w == b"acme"),
        "shredded tenant namespace still present on disk"
    );
    assert!(
        !bytes
            .windows(b"secret-key-0".len())
            .any(|w| w == b"secret-key-0"),
        "shredded tenant key still present on disk"
    );
}

#[test]
fn compact_salvage_reopen_reads_encrypted_frames() {
    let (_root, data, key) = setup();
    {
        let engine = StorageOptions::new(&data)
            .format_version(2)
            .segment_size(512)
            .encryption_mode(EncryptionMode::On)
            .cipher(Arc::new(open_crypto(&data, &key)))
            .open()
            .unwrap();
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
        engine.compact().unwrap();
    }

    // Find the compacted segment and corrupt the first frame's payload so
    // recovery has valid frames stranded behind a bad one. Compaction IDs sit
    // in a reserved high range, so they sort last by zero-padded filename.
    let compacted = segment_files(&data).pop().unwrap();
    let mut bytes = fs::read(&compacted).unwrap();
    let frame_start = if bytes.starts_with(&SEGMENT_MAGIC) {
        64
    } else {
        0
    };
    let payload_len = u32::from_be_bytes([
        bytes[frame_start + 18],
        bytes[frame_start + 19],
        bytes[frame_start + 20],
        bytes[frame_start + 21],
    ]) as usize;
    assert!(payload_len > 0);
    let corrupt_at = frame_start + 26 + payload_len / 2;
    bytes[corrupt_at] ^= 0xff;
    fs::write(&compacted, &bytes).unwrap();

    let report = StorageEngine::repair_with_cipher(
        &data,
        512,
        liven::storage::RecoveryMode::Repair,
        Some(Arc::new(open_crypto(&data, &key))),
        false,
    )
    .unwrap();
    assert!(
        !report.repair_backups.is_empty() || report.salvaged_frames > 0,
        "repair should have made a backup or salvaged frames: {report:?}"
    );

    let engine = encrypted_options(&data, &key, EncryptionMode::On)
        .open()
        .unwrap();
    // At least the later frames must survive the corrupt-then-salvage cycle.
    assert!(
        engine.get("s", "k9").unwrap().is_some(),
        "encrypted frame lost across compact→salvage→reopen"
    );
}

#[test]
fn repair_with_cipher_handles_a_torn_encrypted_tail() {
    let (_root, data, key) = setup();
    {
        let engine = StorageOptions::new(&data)
            .format_version(2)
            .segment_size(1024 * 1024)
            .encryption_mode(EncryptionMode::On)
            .cipher(Arc::new(open_crypto(&data, &key)))
            .open()
            .unwrap();
        for i in 0..5 {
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

    // Tear the final frame's payload.
    let path = segment_files(&data).pop().unwrap();
    let len = fs::metadata(&path).unwrap().len();
    let f = fs::OpenOptions::new().write(true).open(&path).unwrap();
    f.set_len(len - 5).unwrap();
    f.sync_all().unwrap();
    drop(f);

    let report = StorageEngine::repair_with_cipher(
        &data,
        1024 * 1024,
        liven::storage::RecoveryMode::Repair,
        Some(Arc::new(open_crypto(&data, &key))),
        false,
    )
    .unwrap();
    assert!(
        !report.torn_backups.is_empty() && report.had_issues,
        "repair should back up and report the torn segment: {report:?}"
    );

    let engine = encrypted_options(&data, &key, EncryptionMode::On)
        .open()
        .unwrap();
    assert_eq!(string_of(&engine.get("s", "k0").unwrap().unwrap()), "v0");
}

#[test]
fn encrypted_metadata_hides_stream_key_and_namespace() {
    let (_root, data, key) = setup();
    let engine = encrypted_metadata_options(&data, &key, EncryptionMode::On)
        .open()
        .unwrap();
    engine
        .namespace(&["acme"])
        .insert(
            "secret-stream",
            "secret-key",
            DataValue::String("secret-value".into()),
        )
        .unwrap();
    assert!(
        engine
            .namespace(&["acme"])
            .contains_key("secret-stream", "secret-key")
    );
    drop(engine);

    let bytes = all_segment_bytes(&data);
    for needle in [
        b"acme".as_slice(),
        b"secret-stream".as_slice(),
        b"secret-key".as_slice(),
        b"secret-value".as_slice(),
    ] {
        assert!(
            !bytes.windows(needle.len()).any(|w| w == needle),
            "metadata/value leaked to disk: {}",
            String::from_utf8_lossy(needle)
        );
    }
    assert!(
        frame_flags(&data).iter().any(|f| f & 0x20 != 0),
        "expected a metadata-encrypted frame"
    );

    // Keyless open fails closed.
    let err = match StorageOptions::new(&data).format_version(2).open() {
        Ok(_) => panic!("opened metadata-encrypted data without a key"),
        Err(e) => e,
    };
    assert!(matches!(
        err,
        LivenError::EncryptedPayloadUnsupported { .. }
    ));

    // With the key, recovery decrypts metadata and indexes the record.
    let engine = encrypted_metadata_options(&data, &key, EncryptionMode::On)
        .open()
        .unwrap();
    assert!(
        engine
            .namespace(&["acme"])
            .contains_key("secret-stream", "secret-key")
    );
    assert_eq!(
        string_of(
            &engine
                .namespace(&["acme"])
                .get("secret-stream", "secret-key")
                .unwrap()
                .unwrap()
        ),
        "secret-value"
    );
}

#[test]
fn encrypted_metadata_reads_mixed_with_plaintext_segments() {
    let (_root, data, key) = setup();
    {
        let engine = StorageOptions::new(&data).format_version(2).open().unwrap();
        engine
            .append(
                "plain-stream",
                "k0",
                DataValue::String("plain".into()),
                false,
            )
            .unwrap();
    }
    {
        let engine = encrypted_metadata_options(&data, &key, EncryptionMode::On)
            .open()
            .unwrap();
        engine
            .append(
                "hidden-stream",
                "k1",
                DataValue::String("hidden".into()),
                false,
            )
            .unwrap();
    }

    let engine = encrypted_metadata_options(&data, &key, EncryptionMode::On)
        .open()
        .unwrap();
    assert_eq!(
        string_of(&engine.get("plain-stream", "k0").unwrap().unwrap()),
        "plain"
    );
    assert_eq!(
        string_of(&engine.get("hidden-stream", "k1").unwrap().unwrap()),
        "hidden"
    );
}

#[test]
fn shredded_tenant_with_encrypted_metadata_is_purged() {
    let (_root, data, key) = setup();
    let engine = encrypted_metadata_options(&data, &key, EncryptionMode::On)
        .segment_size(256)
        .open()
        .unwrap();
    for i in 0..200 {
        engine
            .namespace(&["other"])
            .insert(
                "notes",
                &format!("k{i}"),
                DataValue::String(format!("v{i}")),
            )
            .unwrap();
    }
    for i in 0..20 {
        engine
            .namespace(&["acme"])
            .insert(
                "notes",
                &format!("secret-key-{i}"),
                DataValue::String(format!("secret-value-{i}")),
            )
            .unwrap();
    }
    engine.shred_tenant("acme").unwrap();
    drop(engine);

    let bytes = all_segment_bytes(&data);
    assert!(!bytes.windows(b"acme".len()).any(|w| w == b"acme"));
    assert!(
        !bytes
            .windows(b"secret-key-0".len())
            .any(|w| w == b"secret-key-0")
    );
}

#[test]
fn repair_identifies_encrypted_metadata_via_footer_without_opt_in() {
    let (_root, data, key) = setup();
    {
        let engine = encrypted_metadata_options(&data, &key, EncryptionMode::On)
            .segment_size(256)
            .open()
            .unwrap();
        for i in 0..200 {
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

    // Corrupt the last frame of the first (inactive) segment.
    let first = segment_files(&data).into_iter().next().unwrap();
    let mut bytes = fs::read(&first).unwrap();
    let mut off = if bytes.starts_with(&SEGMENT_MAGIC) {
        64
    } else {
        0
    };
    // A sealed v3 segment ends with a footer; stop the frame scan before it.
    let frame_end = if bytes.len() >= 8 && &bytes[bytes.len() - 4..] == b"LFTR" {
        let total = u32::from_be_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap())
            as usize;
        bytes.len() - total
    } else {
        bytes.len()
    };
    let mut last = off;
    while off + 26 <= frame_end {
        let payload_len = u32::from_be_bytes([
            bytes[off + 18],
            bytes[off + 19],
            bytes[off + 20],
            bytes[off + 21],
        ]) as usize;
        if off + 26 + payload_len > frame_end {
            break;
        }
        last = off;
        off += 26 + payload_len;
    }
    let payload_len = u32::from_be_bytes([
        bytes[last + 18],
        bytes[last + 19],
        bytes[last + 20],
        bytes[last + 21],
    ]) as usize;
    assert!(payload_len > 0);
    bytes[last + 26 + payload_len / 2] ^= 0xff;
    fs::write(&first, &bytes).unwrap();

    // The v3 footer identifies the corrupted frame's key with the DEK at the
    // entry's key index, so repair no longer needs the stale-risk opt-in.
    let report = StorageEngine::repair_with_cipher(
        &data,
        256,
        liven::storage::RecoveryMode::Repair,
        Some(Arc::new(open_crypto(&data, &key))),
        false,
    )
    .expect("repair should use the footer token instead of requiring opt-in");
    assert!(
        report.stale_risk_frames.is_empty(),
        "footer-identified keys carry no stale risk"
    );

    let engine = encrypted_metadata_options(&data, &key, EncryptionMode::On)
        .segment_size(256)
        .open()
        .unwrap();
    let mut present = 0;
    for i in 0..200 {
        if engine.get("s", &format!("k{i}")).unwrap().is_some() {
            present += 1;
        }
    }
    assert!(present >= 199, "too many keys lost after repair: {present}");
}

#[test]
fn embedded_api_honours_encryption_config() {
    let (_root, data, key) = setup();
    let cfg = liven::embed::LivenConfig {
        encryption_mode: EncryptionMode::On,
        encryption_master_key_path: Some(key.clone()),
        ..Default::default()
    };
    let db = liven::Liven::open_with_config(&data, cfg).unwrap();
    db.insert("s", "k", serde_json::json!({"v": 1})).unwrap();
    assert!(!db.get("s", "k").unwrap().is_empty());
    drop(db);

    let cfg = liven::embed::LivenConfig {
        encryption_mode: EncryptionMode::On,
        encryption_master_key_path: Some(key),
        ..Default::default()
    };
    let db = liven::Liven::open_with_config(&data, cfg).unwrap();
    assert!(!db.get("s", "k").unwrap().is_empty());
}

#[test]
fn vector_search_works_over_encrypted_data() {
    let (_root, data, key) = setup();
    let engine = encrypted_options(&data, &key, EncryptionMode::On)
        .open()
        .unwrap();
    engine
        .append("emb", "v1", DataValue::Vector(vec![10, 0, 0]), false)
        .unwrap();
    engine
        .append("emb", "v2", DataValue::Vector(vec![0, 10, 0]), false)
        .unwrap();

    let query = parse_query(r#"from("emb") | vector_search(value, vec([10, 0, 0]), 1)"#).unwrap();
    let hits = execute_query(&engine, &query).unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].key.to_string(), "v1");
}
