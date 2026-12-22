//! Agent memory: remember, recall, forget, expiry, history and time travel.

use liven::Liven;
use liven::memory::NewMemory;
use serde_json::json;

/// Tiny deterministic "embeddings": one hot-ish vector per topic plus noise,
/// so related texts are close and unrelated ones far apart.
fn embed(topic: usize, noise: u64) -> Vec<f32> {
    let mut v = vec![0.0f32; 32];
    v[topic % 32] = 1.0;
    let mut s = noise
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    for x in v.iter_mut() {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        *x += ((s % 1000) as f32 / 1000.0 - 0.5) * 0.1;
    }
    v
}

fn db() -> (Liven, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Liven::open(dir.path()).unwrap(), dir)
}

#[test]
fn recall_returns_the_closest_memories_first() {
    let (db, _dir) = db();
    let mem = db.memory(&["acme", "agent-1"]);
    let seat = mem
        .remember(NewMemory::new("Prefers a window seat", embed(3, 1)))
        .unwrap();
    mem.remember(NewMemory::new("Vegetarian, no peanuts", embed(9, 2)))
        .unwrap();
    mem.remember(NewMemory::new("Lives in Lagos", embed(17, 3)))
        .unwrap();

    let hits = mem.recall(&embed(3, 99), 2).unwrap();
    assert_eq!(hits.len(), 2);
    assert_eq!(hits[0].memory.id, seat);
    assert_eq!(hits[0].memory.text, "Prefers a window seat");
    assert!(hits[0].score > 0.9, "{}", hits[0].score);
    assert!(hits[0].score >= hits[1].score);
}

#[test]
fn memories_survive_a_restart_and_the_index_is_rebuilt() {
    let dir = tempfile::tempdir().unwrap();
    let id = {
        let db = Liven::open(dir.path()).unwrap();
        db.memory(&["acme"])
            .remember(
                NewMemory::new("Usual table: by the window", embed(5, 1))
                    .metadata(json!({"source": "chat"})),
            )
            .unwrap()
    };
    let db = Liven::open(dir.path()).unwrap();
    let mem = db.memory(&["acme"]);
    assert_eq!(mem.len().unwrap(), 1);
    let hits = mem.recall(&embed(5, 7), 1).unwrap();
    assert_eq!(hits[0].memory.id, id);
    assert_eq!(hits[0].memory.metadata, Some(json!({"source": "chat"})));
}

#[test]
fn forget_removes_a_memory_and_history_keeps_its_versions() {
    let (db, _dir) = db();
    let mem = db.memory(&["acme"]);
    let id = mem
        .remember(NewMemory::new("Allergic to nothing", embed(2, 1)).id("diet"))
        .unwrap();
    assert_eq!(id, "diet");
    mem.remember(NewMemory::new("Allergic to peanuts", embed(2, 2)).id("diet"))
        .unwrap();
    assert_eq!(
        mem.get("diet").unwrap().unwrap().text,
        "Allergic to peanuts"
    );
    assert_eq!(mem.len().unwrap(), 1);

    assert!(mem.forget("diet").unwrap());
    assert!(!mem.forget("diet").unwrap());
    assert!(mem.get("diet").unwrap().is_none());
    assert!(mem.recall(&embed(2, 5), 5).unwrap().is_empty());

    let history: Vec<String> = mem
        .history("diet")
        .unwrap()
        .into_iter()
        .map(|m| m.text)
        .collect();
    assert_eq!(
        history,
        vec!["Allergic to nothing", "Allergic to peanuts", ""]
    );
}

#[test]
fn expired_memories_are_not_recalled_and_can_be_purged() {
    let (db, _dir) = db();
    let mem = db.memory(&["acme"]);
    mem.remember(NewMemory::new("Temporary: in a meeting", embed(4, 1)).ttl_ms(1))
        .unwrap();
    let keep = mem
        .remember(NewMemory::new("Name is Ada", embed(4, 2)))
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(20));
    let hits = mem.recall(&embed(4, 3), 5).unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].memory.id, keep);
    assert_eq!(mem.forget_expired().unwrap(), 1);
}

#[test]
fn recall_as_of_sees_what_the_agent_knew_then() {
    let (db, _dir) = db();
    let mem = db.memory(&["acme"]);
    mem.remember(NewMemory::new("Lives in Abuja", embed(8, 1)).id("home"))
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(10));
    let then = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    std::thread::sleep(std::time::Duration::from_millis(10));
    mem.remember(NewMemory::new("Lives in Lagos", embed(8, 2)).id("home"))
        .unwrap();

    assert_eq!(
        mem.recall(&embed(8, 3), 1).unwrap()[0].memory.text,
        "Lives in Lagos"
    );
    let past = mem.recall_as_of(&embed(8, 3), 1, then).unwrap();
    assert_eq!(past[0].memory.text, "Lives in Abuja");

    mem.forget("home").unwrap();
    assert!(mem.recall(&embed(8, 3), 1).unwrap().is_empty());
    assert_eq!(mem.recall_as_of(&embed(8, 3), 1, then).unwrap().len(), 1);
}

#[test]
fn namespaces_are_isolated_and_filters_apply_inside_the_search() {
    let (db, _dir) = db();
    let a = db.memory(&["acme", "agent-a"]);
    let b = db.memory(&["acme", "agent-b"]);
    for i in 0..30 {
        a.remember(
            NewMemory::new(format!("a{i}"), embed(1, i))
                .metadata(json!({"kind": if i % 3 == 0 { "fact" } else { "chat" }})),
        )
        .unwrap();
    }
    b.remember(NewMemory::new("b only", embed(1, 999))).unwrap();

    let hits = a.recall(&embed(1, 500), 50).unwrap();
    assert_eq!(hits.len(), 30);
    assert!(hits.iter().all(|h| h.memory.text.starts_with('a')));

    let facts = a
        .recall_filtered(&embed(1, 500), 5, |m| {
            m.metadata.as_ref().and_then(|v| v["kind"].as_str()) == Some("fact")
        })
        .unwrap();
    assert_eq!(facts.len(), 5);
    assert!(
        facts
            .iter()
            .all(|h| h.memory.metadata.as_ref().unwrap()["kind"] == "fact")
    );
}

#[test]
fn dimensions_are_enforced() {
    let (db, _dir) = db();
    let mem = db.memory(&["acme"]);
    mem.remember(NewMemory::new("x", vec![1.0, 0.0, 0.0]))
        .unwrap();
    assert!(mem.remember(NewMemory::new("y", vec![1.0, 0.0])).is_err());
    assert!(mem.recall(&[1.0, 0.0], 1).is_err());
    assert!(mem.remember(NewMemory::new("z", vec![])).is_err());
}

/// Shredding the tenant erases its memories for good, index included.
#[cfg(feature = "crypto")]
#[test]
fn shredding_a_tenant_erases_its_memories() {
    let dir = tempfile::tempdir().unwrap();
    let key = dir.path().join("master.key");
    liven::crypto::MasterKey::generate().save(&key).unwrap();
    let data = dir.path().join("data");
    let db = Liven::open_with_config(
        &data,
        liven::embed::LivenConfig {
            encryption_mode: liven::cipher::EncryptionMode::On,
            encryption_master_key_path: Some(key),
            ..Default::default()
        },
    )
    .unwrap();
    let acme = db.memory(&["acme", "agent-1"]);
    let other = db.memory(&["globex", "agent-1"]);
    acme.remember(NewMemory::new("acme secret", embed(6, 1)))
        .unwrap();
    other
        .remember(NewMemory::new("globex note", embed(6, 2)))
        .unwrap();
    assert_eq!(acme.recall(&embed(6, 3), 5).unwrap().len(), 1);

    for i in 0..35 {
        acme.remember(NewMemory::new("changing secret", embed(2, i)).id("hot"))
            .unwrap();
    }
    assert_eq!(acme.recall(&embed(2, 0), 5).unwrap().len(), 2);
    let engine = db.engine();
    let tenant = engine.namespace(&["acme", "agent-1"]);
    let isolated = engine.namespace(&["globex", "agent-1"]);
    let other_charge = isolated.index_ram_bytes();
    assert!(tenant.index_ram_bytes() > 0);
    db.shred_tenant("acme").unwrap();
    assert_eq!(tenant.index_ram_bytes(), 0);
    assert_eq!(isolated.index_ram_bytes(), other_charge);
    assert!(acme.recall(&embed(6, 3), 5).unwrap().is_empty());
    assert_eq!(acme.len().unwrap(), 0);
    assert_eq!(other.recall(&embed(6, 3), 5).unwrap().len(), 1);
}

#[test]
fn churn_preserves_latest_vectors_across_namespaces_streams_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    for initial in [true, false] {
        let db = Liven::open(dir.path()).unwrap();
        let a = db.memory(&["org", "a"]);
        let b = db.memory(&["org", "b"]);
        let other = db.memory_in(&["org", "a"], "other");
        if initial {
            for store in [&b, &other] {
                store
                    .remember(NewMemory::new("isolated", embed(5, 0)).id("hot"))
                    .unwrap();
            }
            a.remember(
                NewMemory::new("expired", embed(3, 0))
                    .id("expired")
                    .ttl_ms(0),
            )
            .unwrap();
            a.remember(NewMemory::new("anchor", embed(1, 0)).id("anchor"))
                .unwrap();
            a.remember(NewMemory::new("remove", embed(2, 0)).id("gone"))
                .unwrap();
            assert!(a.forget("gone").unwrap());
            for i in 0..70 {
                a.remember(NewMemory::new(format!("v{i}"), embed(i % 32, 0)).id("hot"))
                    .unwrap();
            }
        }
        let hits = a.recall(&embed(69 % 32, 0), 10).unwrap();
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0].memory.text, "v69");
        assert!(hits[0].score > 0.999);
        assert_eq!(hits[1].memory.id, "anchor");
        assert!(a.get("gone").unwrap().is_none());
        for store in [&b, &other] {
            assert_eq!(
                store.recall(&embed(5, 0), 1).unwrap()[0].memory.text,
                "isolated"
            );
        }
    }
}

#[test]
fn concurrent_memory_churn_agrees_with_durable_records() {
    use std::sync::Barrier;
    let (db, _dir) = db();
    let store = db.memory(&["churn"]);
    store
        .remember(NewMemory::new("stable", embed(0, 0)).id("stable"))
        .unwrap();
    let barrier = Barrier::new(4);
    std::thread::scope(|scope| {
        for writer in 1..=3 {
            let store = &store;
            let barrier = &barrier;
            scope.spawn(move || {
                let private = format!("writer-{writer}");
                for round in 0..36 {
                    barrier.wait();
                    let topic = (writer * 5 + round) % 32;
                    store
                        .remember(NewMemory::new(topic.to_string(), embed(topic, 0)).id(&private))
                        .unwrap();
                    if writer == 3 && round % 2 == 0 {
                        store.forget("shared").unwrap();
                    } else {
                        store
                            .remember(
                                NewMemory::new(topic.to_string(), embed(topic, 0)).id("shared"),
                            )
                            .unwrap();
                    }
                }
            });
        }
        let mut missing = Vec::new();
        for round in 0..36 {
            barrier.wait();
            let hits = store.recall(&embed(0, 0), 10).unwrap();
            if !hits.iter().any(|hit| hit.memory.id == "stable") {
                missing.push(round);
            }
        }
        // Complete every barrier round before asserting, or a failed read
        // would strand the writers at the next rendezvous.
        assert!(missing.is_empty(), "stable missing in rounds {missing:?}");
    });
    for key in ["writer-1", "writer-2", "writer-3", "shared"] {
        let latest = store.get(key).unwrap().unwrap();
        let topic = latest.text.parse().unwrap();
        let hits = store
            .recall_filtered(&embed(topic, 0), 1, |m| m.id == key)
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].memory.sequence_id, latest.sequence_id);
        assert!(hits[0].score > 0.999);
    }
    assert_eq!(store.len().unwrap(), 5);
}

#[test]
fn dropping_a_churned_memory_stream_clears_only_its_index() {
    let (db, _dir) = db();
    let store = db.memory_in(&[], "notes");
    let other = db.memory_in(&["org"], "notes");
    other
        .remember(NewMemory::new("other", embed(3, 0)).id("hot"))
        .unwrap();
    store
        .remember(NewMemory::new("anchor", embed(0, 0)))
        .unwrap();
    for i in 0..35 {
        store
            .remember(NewMemory::new("old", embed(2, i)).id("hot"))
            .unwrap();
    }
    db.drop_stream("notes").unwrap();
    assert!(store.recall(&embed(2, 0), 5).unwrap().is_empty());
    assert_eq!(
        other.recall(&embed(3, 0), 1).unwrap()[0].memory.text,
        "other"
    );
}
