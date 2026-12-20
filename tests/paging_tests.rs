use liven::Liven;
use serde_json::json;

fn keys(db: &Liven, query: &str) -> Vec<String> {
    db.query(query)
        .unwrap()
        .into_iter()
        .map(|r| r.key.to_string())
        .collect()
}

#[test]
fn cursor_paging_is_key_ordered() {
    let dir = tempfile::tempdir().unwrap();
    let db = Liven::open(dir.path()).unwrap();
    for (key, x) in [("k3", 3), ("k1", 1), ("k4", 4), ("k2", 2)] {
        db.insert("s", key, json!({"x": x})).unwrap();
    }

    assert_eq!(
        keys(&db, r#"from("s") | page(cursor(""), 2)"#),
        vec!["k1", "k2"]
    );
    assert_eq!(
        keys(&db, r#"from("s") | page(cursor("k2"), 2)"#),
        vec!["k3", "k4"]
    );
    assert_eq!(
        keys(&db, r#"from("s") | page(cursor("k4"), 2)"#),
        Vec::<String>::new()
    );
    assert_eq!(
        keys(&db, r#"from("s") | page(cursor("k1a"), 2)"#),
        vec!["k2", "k3"]
    );
    assert_eq!(
        keys(&db, r#"from("s") | page(cursor("z"), 2)"#),
        Vec::<String>::new()
    );

    // General path (a stage before PageCursor) is also key-ordered.
    assert_eq!(
        keys(&db, r#"from("s") | filter(x >= 0) | page(cursor("k1"), 2)"#),
        vec!["k2", "k3"]
    );
    assert_eq!(
        keys(&db, r#"from("s") | filter(x >= 0) | page(cursor(""), 2)"#),
        vec!["k1", "k2"]
    );
}

#[test]
fn cursor_paging_on_an_empty_stream() {
    let dir = tempfile::tempdir().unwrap();
    let db = Liven::open(dir.path()).unwrap();
    db.insert("empty", "only", json!({"x": 1})).unwrap();
    db.delete("empty", "only").unwrap();

    assert!(keys(&db, r#"from("empty") | page(cursor(""), 2)"#).is_empty());
}
