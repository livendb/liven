use liven::Liven;
use liven::memory::NewMemory;
use serde_json::json;

#[test]
fn dropped_stream_stays_dropped_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Liven::open(dir.path()).unwrap();
        db.insert("s", "k1", json!({"v": 1})).unwrap();
        db.insert("s", "k2", json!({"v": 2})).unwrap();
        assert!(db.engine().list_streams().contains(&"s".to_string()));

        db.query(r#"drop("s")"#).unwrap();
        assert!(!db.engine().list_streams().contains(&"s".to_string()));
        assert!(db.engine().list_keys("s").is_empty());

        // An emptied stream must still be listed after restart.
        db.insert("emptied", "only", json!({"v": 1})).unwrap();
        db.query(r#"from("emptied").empty()"#).unwrap();
    }

    let db = Liven::open(dir.path()).unwrap();
    let streams = db.engine().list_streams();
    assert!(
        !streams.contains(&"s".to_string()),
        "dropped stream was resurrected: {streams:?}"
    );
    assert!(streams.contains(&"emptied".to_string()));
    assert!(db.engine().list_keys("s").is_empty());

    // Old frames still exist for history if the stream is re-created.
    db.insert("s", "k3", json!({"v": 3})).unwrap();
    let history = db.query(r#"from("s") | history()"#).unwrap();
    assert!(
        history
            .iter()
            .any(|r| r.key.as_str() == "k1" && r.flags & 0x02 == 0),
        "history must keep pre-drop versions"
    );
}

#[test]
fn dropping_a_memory_stream_clears_the_index_and_allows_re_remember() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Liven::open(dir.path()).unwrap();
        let mem = db.memory(&[]);
        mem.remember(NewMemory::new("hello", vec![1.0, 0.0]))
            .unwrap();
        assert_eq!(mem.len().unwrap(), 1);

        db.query(r#"drop("memories")"#).unwrap();
        assert_eq!(mem.len().unwrap(), 0, "len() must be 0 before any recall");
        assert!(mem.recall(&[1.0, 0.0], 5).unwrap().is_empty());
        assert!(!db.engine().list_streams().contains(&"memories".to_string()));

        let id = mem
            .remember(NewMemory::new("world", vec![1.0, 0.0]))
            .unwrap();
        let hits = mem.recall(&[1.0, 0.0], 5).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].memory.id, id);
        assert_eq!(mem.len().unwrap(), 1);

        db.query(r#"drop("memories")"#).unwrap();
    }
    let db = Liven::open(dir.path()).unwrap();
    assert!(!db.engine().list_streams().contains(&"memories".to_string()));
    assert_eq!(db.memory(&[]).len().unwrap(), 0);
}
