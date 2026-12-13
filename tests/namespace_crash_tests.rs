//! Step 2d-2: crash-consistency for namespaced data.
//!
//! Re-executes this test binary as a child with `LIVEN_TEST_CRASH_POINT` set so
//! compaction aborts at a durable step; the parent then reopens and verifies
//! that no tenant lost a live record.
#![cfg(feature = "test-hooks")]

use liven::storage::StorageOptions;
use liven::types::DataValue;
use std::path::{Path, PathBuf};
use std::process::Command;

const SEG: u64 = 160;

fn open(dir: &Path) -> liven::storage::StorageEngine {
    StorageOptions::new(dir)
        .segment_size(SEG)
        .max_streams_per_namespace(1024)
        .open()
        .unwrap()
}

fn setup(dir: &Path) {
    let e = open(dir);
    let a = e.namespace(&["acme"]);
    let b = e.namespace(&["globex"]);
    for i in 0..8 {
        a.upsert("s", &format!("k{i}"), DataValue::String(format!("a{i}")))
            .unwrap();
        b.upsert("s", &format!("k{i}"), DataValue::String(format!("b{i}")))
            .unwrap();
    }
}

fn verify(dir: &Path) {
    let e = open(dir);
    let a = e.namespace(&["acme"]);
    let b = e.namespace(&["globex"]);
    for i in 0..8 {
        assert_eq!(
            a.get("s", &format!("k{i}")).unwrap().unwrap().value,
            DataValue::String(format!("a{i}")),
            "acme k{i} lost after a crash during namespaced compaction"
        );
        assert_eq!(
            b.get("s", &format!("k{i}")).unwrap().unwrap().value,
            DataValue::String(format!("b{i}")),
            "globex k{i} lost after a crash during namespaced compaction"
        );
    }
}

#[test]
fn crash_child_namespaced_compaction() {
    let Some(dir) = std::env::var_os("LIVEN_CRASH_DIR") else {
        return;
    };
    let e = open(&PathBuf::from(dir));
    e.compact().unwrap();
    std::process::exit(0);
}

#[test]
fn namespaced_compaction_is_crash_consistent() {
    let points = [
        "after_create",
        "after_write",
        "after_sync_data",
        "after_sync_dir",
        "after_pointer_swap",
        "before_unlink",
        "after_first_unlink",
        "after_unlinks",
        "after_final_sync",
    ];
    let exe = std::env::current_exe().expect("current test binary");
    for point in points {
        let dir = tempfile::tempdir().unwrap();
        setup(dir.path());
        let status = Command::new(&exe)
            .arg("--exact")
            .arg("crash_child_namespaced_compaction")
            .env("LIVEN_CRASH_DIR", dir.path())
            .env("LIVEN_TEST_CRASH_POINT", point)
            .status()
            .expect("spawn crash child");
        assert!(
            !status.success(),
            "crash point '{point}' was not reached (child exited successfully)"
        );
        verify(dir.path());
    }
}
