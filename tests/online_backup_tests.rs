//! Online backup via the `backup("<name>")` query.
//!
//! Covered: parsing and DSL round trip; administrators only on every server
//! surface (one shared capability check); disabled unless a backup root is
//! configured; names can never choose where the server writes; a root that
//! overlaps the data directory is refused; a query backup is restorable.

use liven::backup::list_backups;
use liven::executor::execute_query;
use liven::parser::parse_query;
use liven::restore::{RestoreOptions, restore_backup};
use liven::security::{CAP_DELETE, CAP_INSERT, CAP_READ, CAP_ROOT};
use liven::storage::{StorageEngine, StorageOptions};
use liven::types::{DataValue, Query};

fn engine_with_root(dir: &std::path::Path, root: &std::path::Path) -> StorageEngine {
    let engine = StorageOptions::new(dir)
        .segment_size(240)
        .backup_root(root)
        .open()
        .unwrap();
    for i in 0..10 {
        engine
            .append(
                "events",
                &format!("k{i}"),
                DataValue::String(format!("v{i}")),
                false,
            )
            .unwrap();
    }
    engine
}

#[test]
fn backup_query_parses_and_round_trips() {
    // Same string forms as `drop(...)`: a double-quoted string or a bare name.
    for text in [
        r#"backup("nightly")"#,
        r#"backup( "nightly" )"#,
        "backup(nightly)",
    ] {
        match parse_query(text).unwrap() {
            Query::Backup { name } => assert_eq!(name, "nightly"),
            other => panic!("{text}: parsed as {other:?}"),
        }
    }
    let q = Query::Backup {
        name: "a-b_c.1".to_string(),
    };
    assert_eq!(parse_query(&q.to_dsl_string()).unwrap(), q);
    assert!(!matches!(
        parse_query(r#"backup("x") extra"#),
        Ok(Query::Backup { .. })
    ));
}

#[cfg(feature = "server")]
#[test]
fn backup_query_requires_admin() {
    use liven::server::check_query_capabilities;
    let q = r#"backup("nightly")"#;
    assert!(check_query_capabilities(q, CAP_ROOT));
    for caps in [
        CAP_READ,
        CAP_READ | CAP_INSERT,
        CAP_READ | CAP_INSERT | CAP_DELETE,
    ] {
        assert!(!check_query_capabilities(q, caps), "caps {caps:#x}");
    }
}

#[cfg(not(feature = "server"))]
#[test]
fn backup_query_requires_admin() {
    // The capability check lives in the server module.
    let _ = (CAP_READ, CAP_INSERT, CAP_DELETE, CAP_ROOT);
}

#[test]
fn online_backup_is_disabled_without_a_root() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageEngine::new(dir.path(), 240).unwrap();
    let err = execute_query(&engine, &parse_query(r#"backup("nightly")"#).unwrap()).unwrap_err();
    assert!(format!("{err}").contains("disabled"), "{err}");
}

#[test]
fn backup_names_cannot_choose_the_location() {
    let dir = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let engine = engine_with_root(dir.path(), root.path());
    let escape = outside.path().join("pwned");
    for bad in [
        "",
        ".",
        "..",
        ".hidden",
        "../x",
        "a/b",
        "a\\b",
        escape.to_str().unwrap(),
        "name with space",
        &"x".repeat(129),
    ] {
        let err = engine.backup_named(bad).unwrap_err();
        assert!(
            format!("{err}").contains("invalid backup name"),
            "{bad:?}: {err}"
        );
    }
    assert!(!escape.exists());
    assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
}

#[test]
fn a_root_overlapping_the_data_directory_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let inside = dir.path().join("backups");
    let engine = engine_with_root(dir.path(), &inside);
    let err = engine.backup_named("nightly").unwrap_err();
    assert!(format!("{err}").contains("overlaps"), "{err}");

    let parent_root = dir.path().parent().unwrap().to_path_buf();
    let engine2 = {
        drop(engine);
        StorageOptions::new(dir.path())
            .segment_size(240)
            .backup_root(&parent_root)
            .open()
            .unwrap()
    };
    let err = engine2.backup_named("nightly").unwrap_err();
    assert!(format!("{err}").contains("overlaps"), "{err}");
}

#[test]
fn list_backups_reports_saved_backups_newest_first() {
    let dir = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let engine = engine_with_root(dir.path(), root.path());
    assert!(list_backups(root.path()).unwrap().is_empty());

    let first = engine.backup_named("nightly").unwrap();
    std::thread::sleep(std::time::Duration::from_millis(10));
    let second = engine.backup_named("weekly").unwrap();

    let entries = list_backups(root.path()).unwrap();
    assert_eq!(entries.len(), 2);
    assert!(entries[0].created_ms >= entries[1].created_ms);
    let nightly = entries
        .iter()
        .find(|entry| entry.backup_id == first.backup_id)
        .expect("nightly backup listed");
    assert_eq!(nightly.name, "nightly");
    assert_eq!(nightly.cut_seq, first.cut_seq);
    assert_eq!(nightly.sealed_segments, first.sealed_segments);
    assert!(std::path::Path::new(&nightly.manifest).is_file());

    let weekly = entries
        .iter()
        .find(|entry| entry.backup_id == second.backup_id)
        .expect("weekly backup listed");
    assert_eq!(weekly.name, "weekly");
}

#[test]
fn backup_query_writes_a_restorable_backup_under_the_root() {
    let dir = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let out = tempfile::tempdir().unwrap();
    let engine = engine_with_root(dir.path(), root.path());

    let records = execute_query(&engine, &parse_query(r#"backup("nightly")"#).unwrap()).unwrap();
    assert_eq!(records.len(), 1);
    let DataValue::String(json) = &records[0].value else {
        panic!("unexpected value");
    };
    let report: serde_json::Value = serde_json::from_str(json).unwrap();
    let manifest = std::path::PathBuf::from(report["manifest"].as_str().unwrap());
    assert!(
        manifest.starts_with(root.path().join("nightly")),
        "{manifest:?}"
    );

    let dest = out.path().join("db");
    restore_backup(&manifest, &dest, &RestoreOptions::default()).unwrap();
    let restored = StorageEngine::new(&dest, 240).unwrap();
    for i in 0..10 {
        assert!(restored.get("events", &format!("k{i}")).unwrap().is_some());
    }
}
