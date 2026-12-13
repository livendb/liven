use liven::error::LivenError;
use liven::storage::StorageOptions;
use tempfile::TempDir;

#[test]
fn second_open_of_the_same_directory_is_refused() {
    let dir = TempDir::new().unwrap();
    let first = StorageOptions::new(dir.path()).open().unwrap();

    match StorageOptions::new(dir.path()).open() {
        Err(LivenError::Config(msg)) => assert!(msg.contains("already in use"), "{msg}"),
        other => panic!("expected a lock error, got {:?}", other.err()),
    }

    drop(first);
    StorageOptions::new(dir.path())
        .open()
        .expect("directory must open again once the first engine is dropped");
}
