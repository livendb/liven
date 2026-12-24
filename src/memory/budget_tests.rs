use super::*;
use crate::storage::StorageOptions;
use std::sync::Barrier;

fn open(dir: &std::path::Path, max: u64, quota: u64) -> Arc<StorageEngine> {
    let mut e = StorageOptions::new(dir)
        .snapshot_interval_secs(0)
        .max_index_ram_bytes(max)
        .open()
        .unwrap();
    e.set_namespace_index_ram_bytes(Some(quota));
    Arc::new(e)
}
fn store(e: &Arc<StorageEngine>, ns: &str, stream: &str) -> MemoryStore {
    MemoryStore::new(e.clone(), vec![ns.into()], stream)
}
fn value(k: &str, d: usize) -> NewMemory {
    NewMemory::new("test", vec![1.; d]).id(k)
}
fn used(e: &StorageEngine) -> u64 {
    e.index_usage().used_bytes
}
fn charge(s: &MemoryStore) -> u64 {
    let handle = s.index().unwrap();
    let i = handle.read().unwrap();
    assert!(i.charge.bytes() >= i.metadata + i.graph.allocated_bytes() as u64);
    i.charge.bytes()
}

#[test]
fn capacity_accounting_tracks_tombstones_cleanup_and_last_drop() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(dir.path(), 1 << 22, 1 << 21);
    let s = store(&e, "a", "s");
    let ns = e.namespace(&["a"]);
    let empty = charge(&s);
    assert_eq!(empty, ns.index_ram_bytes());
    assert!(empty > 0);
    let long = "k".repeat(500);
    s.remember(value(&long, 384)).unwrap();
    let one = charge(&s);
    assert!(one >= empty + 384 + 1000);
    for _ in 0..4 {
        s.remember(value(&long, 384)).unwrap();
        assert_eq!(charge(&s), one);
    }
    s.remember(value("b", 384)).unwrap();
    let two = charge(&s);
    for _ in 0..31 {
        s.remember(value("b", 384)).unwrap();
        assert!(charge(&s) > two);
    }
    let before = charge(&s);
    let ns_before = ns.index_ram_bytes();
    s.remember(value("b", 384)).unwrap();
    assert_eq!(charge(&s), two);
    assert_eq!(ns_before - ns.index_ram_bytes(), before - two);
    assert!(s.forget("b").unwrap());
    assert_eq!(charge(&s), two);
    assert!(!s.forget("b").unwrap());
    assert_eq!(charge(&s), two);
    assert!(s.forget(&long).unwrap());
    assert_eq!(charge(&s), empty);
    assert_eq!(ns.index_ram_bytes(), empty);
    s.remember(value(&long, 384)).unwrap();
    assert_eq!(charge(&s), one);
    let held = s.index().unwrap();
    let prior = used(&e);
    s.rebuild_index().unwrap();
    assert_eq!(used(&e), prior + one);
    drop(held);
    assert_eq!(used(&e), prior);
    let held = s.index().unwrap();
    e.memory_indexes.forget_stream(s.namespace(), "s");
    assert_eq!(used(&e), prior);
    drop(held);
    assert_eq!(used(&e), prior - one);
}

#[test]
fn global_and_namespace_limits_precede_persistence() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(dir.path(), 8192, 4096);
    let a = store(&e, "a", "s");
    let b = store(&e, "b", "s");
    let other = store(&e, "a", "other");
    assert!(matches!(
        a.remember(value("huge", 16384)),
        Err(LivenError::IndexRamLimitExceeded { .. })
    ));
    assert_eq!(used(&e), 0);
    assert!(a.get("huge").unwrap().is_none());
    a.remember(value("key", 128)).unwrap();
    let a_bytes = e.namespace(&["a"]).index_ram_bytes();
    let before = used(&e);
    assert!(matches!(
        other.remember(value("key", 320)),
        Err(LivenError::NamespaceIndexRamLimitExceeded { .. })
    ));
    assert_eq!(used(&e), before);
    assert!(other.get("key").unwrap().is_none());
    b.remember(value("key", 320)).unwrap();
    assert_eq!(e.namespace(&["a"]).index_ram_bytes(), a_bytes);
    let c = store(&e, "c", "s");
    let before = used(&e);
    assert!(matches!(
        c.remember(value("key", 1024)),
        Err(LivenError::IndexRamLimitExceeded { .. })
    ));
    assert_eq!(used(&e), before);
    assert!(c.get("key").unwrap().is_none());
}

#[test]
fn exact_boundary_and_failed_storage_write_release_reservations() {
    let dir = tempfile::tempdir().unwrap();
    let mut e = StorageOptions::new(dir.path())
        .max_streams_per_namespace(1)
        .max_index_ram_bytes(65536)
        .open()
        .unwrap();
    e.set_namespace_index_ram_bytes(Some(65536));
    let e = Arc::new(e);
    let s = store(&e, "a", "s");
    s.remember(value("k", 128)).unwrap();
    let before = used(&e);
    let hold = e.reserve_index_bytes(&[], 65536 - before - 128).unwrap();
    s.remember(value("k", 128)).unwrap();
    let seq = s.get("k").unwrap().unwrap().sequence_id;
    let extra = e.reserve_index_bytes(&[], 1).unwrap();
    assert!(matches!(
        s.remember(value("k", 128)),
        Err(LivenError::IndexRamLimitExceeded { .. })
    ));
    assert_eq!(s.get("k").unwrap().unwrap().sequence_id, seq);
    drop(extra);
    drop(hold);
    assert_eq!(used(&e), before);
    let b = store(&e, "a", "other");
    assert!(matches!(
        b.remember(value("k", 128)),
        Err(LivenError::StreamLimitExceeded { .. })
    ));
    assert_eq!(used(&e), before);
    assert!(b.get("k").unwrap().is_none());
    let bad = store(&e, "b", "overflow").with_index_params(HnswParams {
        m: usize::MAX,
        ..Default::default()
    });
    assert!(matches!(
        bad.remember(value("k", 2)),
        Err(LivenError::IndexRamLimitExceeded { .. })
    ));
    assert!(e.reserve_index_bytes(&[], u64::MAX).is_err());
    assert_eq!(used(&e), before);
}

#[test]
fn denied_rebuild_preserves_graph_and_forget_can_release_it() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(dir.path(), 1 << 20, 1 << 20);
    let s = store(&e, "a", "s");
    for key in ["x", "y"] {
        s.remember(value(key, 32)).unwrap();
    }
    for _ in 0..31 {
        s.remember(value("x", 32)).unwrap();
    }
    let index = s.index().unwrap();
    let prior = charge(&s);
    let seq = s.get("x").unwrap().unwrap().sequence_id;
    let plan = index.read().unwrap().plan(&s.core(), "x", 32).unwrap();
    assert!(plan.rebuild);
    let hold = e
        .reserve_index_bytes(&[], (1 << 20) - used(&e) - plan.reserve + 1)
        .unwrap();
    let full = used(&e);
    for _ in 0..4 {
        assert!(matches!(
            s.remember(value("x", 32)),
            Err(LivenError::IndexRamLimitExceeded { .. })
        ));
    }
    assert_eq!(charge(&s), prior);
    assert_eq!(used(&e), full);
    assert_eq!(s.get("x").unwrap().unwrap().sequence_id, seq);
    let rest = e.reserve_index_bytes(&[], (1 << 20) - full).unwrap();
    assert!(s.rebuild_index().is_err());
    assert!(Arc::ptr_eq(&index, &s.index().unwrap()));
    assert_eq!(s.recall(&[1.; 32], 5).unwrap().len(), 2);
    s.forget("y").unwrap();
    assert_eq!(charge(&s), prior);
    assert_eq!(s.len().unwrap(), 1);
    assert!(s.remember(value("x", 32)).is_err());
    s.forget("x").unwrap();
    assert_eq!(charge(&s), index.read().unwrap().metadata);
    drop(rest);
    drop(hold);
    s.remember(value("x", 32)).unwrap();
    assert_eq!(s.len().unwrap(), 1);
}

#[test]
fn lazy_reopen_never_publishes_a_partial_index() {
    let dir = tempfile::tempdir().unwrap();
    {
        let e = open(dir.path(), 1 << 20, 1 << 20);
        let a = store(&e, "a", "s");
        for k in ["x", "y", "z"] {
            a.remember(value(k, 1024)).unwrap();
        }
        store(&e, "b", "s").remember(value("k", 16)).unwrap();
    }
    let e = open(dir.path(), 1 << 20, 7500);
    let a = store(&e, "a", "s");
    let before = used(&e);
    assert!(matches!(
        a.recall(&[1.; 1024], 3),
        Err(LivenError::NamespaceIndexRamLimitExceeded { .. })
    ));
    assert_eq!(used(&e), before);
    assert!(e.memory_indexes.keys().is_empty());
    assert!(a.get("x").unwrap().is_some());
    assert!(a.forget("x").unwrap());
    assert_eq!(store(&e, "b", "s").len().unwrap(), 1);
    drop(a);
    drop(e);
    let e = open(dir.path(), 1 << 20, 1 << 20);
    let a = store(&e, "a", "s");
    let before = used(&e);
    assert_eq!(a.len().unwrap(), 2);
    assert_eq!(used(&e), before + charge(&a));
    a.remember(value("y", 1024)).unwrap();
    assert!(a.forget("z").unwrap());
    assert_eq!(a.len().unwrap(), 1);
}

#[test]
fn concurrent_admission_and_first_use_share_charges() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(dir.path(), 4096, 4096);
    let barrier = Barrier::new(8);
    std::thread::scope(|scope| {
        let jobs: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    let r = e.reserve_index_bytes(&[], 1024);
                    barrier.wait();
                    r.is_ok()
                })
            })
            .collect();
        assert_eq!(
            jobs.into_iter()
                .map(|j| j.join().unwrap())
                .filter(|ok| *ok)
                .count(),
            4
        );
    });
    assert_eq!(used(&e), 0);
    let s = store(&e, "a", "s");
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                barrier.wait();
                assert_eq!(s.len().unwrap(), 0);
            });
        }
    });
    assert_eq!(used(&e), charge(&s));
    assert_eq!(e.memory_indexes.keys().len(), 1);
}

#[test]
fn overlapping_manual_rebuilds_cannot_spend_the_same_capacity() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(dir.path(), 1 << 20, 1 << 20);
    let a = store(&e, "a", "s");
    let b = store(&e, "b", "s");
    for s in [&a, &b] {
        s.remember(value("k", 384)).unwrap();
    }
    let old_a = a.index().unwrap();
    let old_b = b.index().unwrap();
    let metadata = old_a.read().unwrap().metadata;
    let plan = Hnsw::new(Default::default())
        .plan("k", Some(384), 0)
        .unwrap();
    let headroom = 2 * metadata + plan.reserve;
    let before = used(&e);
    let hold = e
        .reserve_index_bytes(&[], (1 << 20) - before - headroom)
        .unwrap();
    let start = Barrier::new(2);
    let rebuild = |s: &MemoryStore| {
        start.wait();
        s.rebuild_index()
    };
    std::thread::scope(|scope| {
        let left = scope.spawn(|| rebuild(&a));
        let right = scope.spawn(|| rebuild(&b));
        let outcomes = [left.join().unwrap(), right.join().unwrap()];
        assert_eq!(outcomes.iter().filter(|r| r.is_ok()).count(), 1);
        assert!(
            outcomes
                .iter()
                .any(|r| matches!(r, Err(LivenError::IndexRamLimitExceeded { .. })))
        );
    });
    drop(hold);
    assert_eq!(used(&e), before + charge(&a));
    drop((old_a, old_b));
    assert_eq!(used(&e), before);
    for s in [&a, &b] {
        assert_eq!(s.recall(&[1.; 384], 1).unwrap().len(), 1);
    }
}

#[test]
fn superseded_publication_releases_reserved_growth() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(dir.path(), 1 << 20, 1 << 20);
    let s = store(&e, "a", "s");
    s.remember(value("x", 8)).unwrap();
    s.remember(value("y", 8)).unwrap();
    let old = e.get_ns(s.namespace(), "s", "x").unwrap().unwrap();
    let before = used(&e);
    let mut rx = e.subscribe();
    let handle = s.index().unwrap();
    let read = handle.read().unwrap();
    std::thread::scope(|scope| {
        let pending =
            scope.spawn(|| s.remember(NewMemory::new("intermediate", vec![-1.; 8]).id("x")));
        // The flusher announces the committed record before the graph write
        // lock is acquired. Restore the original vector with a newer sequence.
        let ack = rx.blocking_recv().unwrap();
        assert!(used(&e) > before);
        let new = e.replace_ns(s.namespace(), "s", "x", old.value).unwrap();
        assert!(new.sequence_id > ack.sequence_id);
        drop(read);
        pending.join().unwrap().unwrap();
    });
    assert_eq!(used(&e), before);
    assert_eq!(handle.read().unwrap().graph.physical_len(), 2);
    assert!(s.recall_filtered(&[1.; 8], 1, |m| m.id == "x").unwrap()[0].score > 0.99);
}

#[test]
fn registry_removal_does_not_uncharge_readers() {
    let dir = tempfile::tempdir().unwrap();
    let db = crate::Liven::open(dir.path()).unwrap();
    let e = db.engine();
    let s = db.memory_in(&[], "notes");
    s.remember(value("id", 32)).unwrap();
    let held = s.index().unwrap();
    let graph = charge(&s);
    db.drop_stream("notes").unwrap();
    assert_eq!(e.namespace(&[]).index_ram_bytes(), graph);
    let current = used(&e);
    drop(held);
    assert_eq!(used(&e), current - graph);
    assert_eq!(e.namespace(&[]).index_ram_bytes(), 0);
}

#[test]
fn budget_estimates_cover_variable_keys_and_rebuilds() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(dir.path(), 1 << 23, 1 << 22);
    let s = store(&e, "org", "nodes");
    for i in 0..144 {
        let id = format!("{i:03}{}", "x".repeat(i % 41));
        if i >= 48 {
            let j = i - 48;
            assert!(s.forget(&format!("{j:03}{}", "x".repeat(j % 41))).unwrap());
        }
        s.remember(value(&id, 64)).unwrap();
        charge(&s);
        if i % 16 == 15 {
            let current = s.index().unwrap();
            let predicted = current.read().unwrap().compact;
            s.rebuild_index().unwrap();
            let clean = s.index().unwrap();
            let g = clean.read().unwrap();
            assert_eq!(g.charge.bytes() - g.metadata, predicted);
        }
    }
}

#[test]
fn optional_history_growth_cannot_spend_a_vector_reservation() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(dir.path(), 8192, 8192);
    let s = store(&e, "a", "s");
    // Fill the first Bloom layer, then leave just the singleton scratch.
    for _ in 0..256 {
        s.remember(value("k", 8)).unwrap();
    }
    let hold = e.reserve_index_bytes(&[], 8192 - used(&e) - 8).unwrap();
    s.remember(value("k", 8)).unwrap();
    assert!(used(&e) <= 8192);
    assert_eq!(s.history("k").unwrap().len(), 257);
    assert!(used(&e) <= 8192);
    drop(hold);
    assert_eq!(s.history("k").unwrap().len(), 257);
}

type Pause = Box<dyn FnOnce(&mut Candidate)>;
thread_local! {
    static PAUSE: std::cell::RefCell<Option<Pause>> = const { std::cell::RefCell::new(None) };
    static WAIT: std::cell::RefCell<Option<std::sync::mpsc::Sender<()>>> = const { std::cell::RefCell::new(None) };
}
pub(super) fn pause_rebuild(candidate: &mut Candidate) {
    if let Some(f) = PAUSE.take() {
        f(candidate);
    }
}
pub(super) fn notify_wait() {
    if let Some(tx) = WAIT.take() {
        let _ = tx.send(());
    }
}

fn prime(s: &MemoryStore) {
    for k in ["a", "b", "c"] {
        s.remember(value(k, 32)).unwrap();
    }
    for _ in 0..31 {
        s.remember(value("a", 32)).unwrap();
    }
}

// Channel disconnect also resumes the owner on an assertion failure.
fn paused(s: &MemoryStore, work: impl FnOnce()) {
    let (started, ready) = std::sync::mpsc::channel();
    let (resume, wait) = std::sync::mpsc::channel::<()>();
    std::thread::scope(move |scope| {
        scope.spawn(move || {
            PAUSE.set(Some(Box::new(move |_| {
                started.send(()).unwrap();
                let _ = wait.recv();
            })));
            s.remember(value("a", 32)).unwrap();
        });
        ready
            .recv_timeout(std::time::Duration::from_secs(10))
            .unwrap();
        work();
        drop(resume);
    });
}

#[test]
fn reconstruction_replays_only_latest_live_payloads() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(dir.path(), 1 << 22, 1 << 22);
    let s = store(&e, "a", "s");
    prime(&s);
    paused(&s, || {
        assert_eq!(s.recall(&[1.; 32], 3).unwrap().len(), 3);
        s.remember(value("new", 32)).unwrap();
        s.forget("b").unwrap();
        s.forget("c").unwrap();
        for k in ["a", "c", "a", "new"] {
            s.remember(NewMemory::new("latest", vec![-1.; 32]).id(k))
                .unwrap();
        }
        s.remember(value("gone", 32)).unwrap();
        s.forget("gone").unwrap();
    });
    let hits = s.recall(&[-1.; 32], 10).unwrap();
    assert_eq!(hits.len(), 3);
    for hit in hits {
        assert!(hit.score > 0.999);
        assert_eq!(hit.memory.text, "latest");
    }
    let h = s.index().unwrap();
    let g = h.read().unwrap();
    assert!(g.rebuilding.is_none());
    assert_eq!(g.graph.physical_len(), 6);
    drop(g);
    charge(&s);
    s.rebuild_index().unwrap();
    assert_eq!(s.len().unwrap(), 3);
}

#[test]
fn bounded_replay_waits_without_holding_stripe_and_manual_serializes() {
    for manual in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let e = open(dir.path(), 1 << 22, 1 << 22);
        let s = store(&e, "a", "s");
        prime(&s);
        std::thread::scope(|scope| {
            paused(&s, || {
                if !manual {
                    for _ in 0..MAX_CHANGES {
                        s.remember(value("b", 32)).unwrap();
                    }
                }
                let (tx, rx) = std::sync::mpsc::channel();
                let other = &s;
                scope.spawn(move || {
                    WAIT.set(Some(tx));
                    if manual {
                        other.rebuild_index().unwrap()
                    } else {
                        other.remember(value("after", 32)).unwrap();
                    }
                });
                rx.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
                let _stripe = e.lock_stream_writes(s.namespace(), "s");
                assert!(s.get("after").unwrap().is_none());
            });
        });
        assert_eq!(s.len().unwrap(), if manual { 3 } else { 4 });
        let h = s.index().unwrap();
        let g = h.read().unwrap();
        assert!(g.rebuilding.is_none());
        assert!(g.graph.physical_len() <= 5);
    }
}

#[test]
fn invalidated_candidate_never_overwrites_recreated_registry_entry() {
    for tenant in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let e = open(dir.path(), 1 << 22, 1 << 22);
        let s = store(&e, "a", "s");
        prime(&s);
        let old = s.index().unwrap();
        let mut new = None;
        paused(&s, || {
            if tenant {
                e.memory_indexes.forget_tenant("a")
            } else {
                e.memory_indexes.forget_stream(s.namespace(), "s")
            }
            new = Some(s.index().unwrap());
            s.remember(value("new", 32)).unwrap();
        });
        assert!(Arc::ptr_eq(&s.index().unwrap(), &new.unwrap()));
        assert_eq!(s.len().unwrap(), 4);
        let prior = used(&e);
        let old_bytes = old.read().unwrap().charge.bytes();
        assert!(old.read().unwrap().rebuilding.is_none());
        drop(old);
        assert_eq!(prior - used(&e), old_bytes);
    }
}

#[test]
fn reset_and_failed_construction_release_owner_and_candidate() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(dir.path(), 1 << 22, 1 << 22);
    let s = store(&e, "a", "s");
    prime(&s);
    let h = s.index().unwrap();
    let metadata = h.read().unwrap().metadata;
    PAUSE.set(Some(Box::new(|c| c.positions[1] = u32::MAX)));
    s.remember(value("a", 32)).unwrap();
    assert_eq!(s.recall(&[1.; 32], 3).unwrap().len(), 3);
    assert!(h.read().unwrap().rebuilding.is_none());
    paused(&s, || {
        for k in ["a", "b", "c"] {
            s.forget(k).unwrap();
        }
    });
    assert_eq!(charge(&s), metadata);
    assert_eq!(e.namespace(&["a"]).index_ram_bytes(), metadata);
    s.remember(value("again", 32)).unwrap();
    assert_eq!(s.len().unwrap(), 1);
}

#[test]
fn concurrent_replay_headroom_is_reserved_before_persistence() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(dir.path(), 1 << 22, 1 << 22);
    let s = store(&e, "a", "s");
    prime(&s);
    paused(&s, || {
        let h = s.index().unwrap();
        let plan = h.read().unwrap().plan(&s.core(), "b", 32).unwrap();
        let hold = e
            .reserve_index_bytes(&[], (1 << 22) - used(&e) - plan.reserve + 1)
            .unwrap();
        let full = used(&e);
        let seq = s.get("b").unwrap().unwrap().sequence_id;
        assert!(matches!(
            s.remember(value("b", 32)),
            Err(LivenError::IndexRamLimitExceeded { .. })
        ));
        assert_eq!(seq, s.get("b").unwrap().unwrap().sequence_id);
        assert_eq!(used(&e), full);
        assert_eq!(h.read().unwrap().rebuilding.as_ref().unwrap().count, 0);
        drop(hold);
    });
    assert_eq!(s.index().unwrap().read().unwrap().graph.physical_len(), 3);
}

#[test]
fn independent_automatic_candidates_overlap_and_release_reservations() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(dir.path(), 1 << 22, 1 << 22);
    let a = store(&e, "a", "s");
    let b = store(&e, "b", "s");
    prime(&a);
    prime(&b);
    let before = used(&e);
    paused(&a, || {
        paused(&b, || {
            assert!(used(&e) > before);
            a.remember(value("b", 32)).unwrap();
            b.forget("b").unwrap();
        })
    });
    assert!(used(&e) < before);
    assert_eq!(a.len().unwrap(), 3);
    assert_eq!(b.len().unwrap(), 2);
    charge(&a);
    charge(&b);
}

#[test]
fn exact_reconstruction_budget_includes_capture_and_gate() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(dir.path(), 1 << 22, 1 << 22);
    let s = store(&e, "a", "s");
    prime(&s);
    let h = s.index().unwrap();
    let plan = h.read().unwrap().plan(&s.core(), "a", 32).unwrap();
    let hold = e
        .reserve_index_bytes(&[], (1 << 22) - used(&e) - plan.reserve)
        .unwrap();
    paused(&s, || assert_eq!(used(&e), 1 << 22));
    drop(hold);
    assert_eq!(h.read().unwrap().graph.physical_len(), 3);
    charge(&s);
}

#[test]
fn repeated_automatic_reconstruction_matches_exact_neighbors() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(dir.path(), 1 << 24, 1 << 24);
    let s = store(&e, "a", "s");
    let mut seed = 42u64;
    let mut vector = || {
        (0..32)
            .map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed as i32 as f32
            })
            .collect::<Vec<_>>()
    };
    let mut hits = 0;
    for cycle in 0..4 {
        let mut live = Vec::new();
        for i in 0..128 {
            let v = vector();
            live.push(quantize(&v));
            s.remember(NewMemory::new("v", v).id(i.to_string()))
                .unwrap();
        }
        let h = s.index().unwrap();
        assert_eq!(h.read().unwrap().graph.physical_len(), 128);
        charge(&s);
        if cycle == 0 {
            continue;
        }
        for _ in 0..20 {
            let query = vector();
            let q = quantize(&query);
            let mut exact = live
                .iter()
                .enumerate()
                .map(|(i, v)| {
                    let dot = v
                        .iter()
                        .zip(&q)
                        .map(|(&x, &y)| f64::from(x) * f64::from(y))
                        .sum::<f64>();
                    let norm = v.iter().map(|&x| f64::from(x).powi(2)).sum::<f64>().sqrt();
                    (i.to_string(), dot / norm)
                })
                .collect::<Vec<_>>();
            exact.sort_by(|a, b| b.1.total_cmp(&a.1));
            for hit in s.recall(&query, 5).unwrap() {
                if exact[..5].iter().any(|(id, _)| *id == hit.memory.id) {
                    hits += 1;
                }
            }
        }
    }
    eprintln!("automatic reconstruction recall@5: {hits}/300");
    assert!(hits >= 270);
}

#[test]
fn recall_storage_read_allows_replacement_deletion_and_reinsertion() {
    for op in 0..3 {
        let dir = tempfile::tempdir().unwrap();
        let e = open(dir.path(), 1 << 22, 1 << 22);
        let s = store(&e, "a", "s");
        s.remember(value("a", 8)).unwrap();
        let other = s.clone();
        crate::storage::set_read_test_hook(move || {
            assert!(other.index().unwrap().try_write().is_ok());
            std::thread::spawn(move || {
                if op != 0 {
                    assert!(other.forget("a").unwrap());
                }
                if op != 1 {
                    other
                        .remember(NewMemory::new("new", vec![-1.; 8]).id("a"))
                        .unwrap();
                }
            })
            .join()
            .unwrap();
        });
        let hits = s.recall(&[1.; 8], 1).unwrap();
        if op == 1 {
            assert!(hits.is_empty());
        } else {
            assert_eq!(hits.len(), 1);
            assert_eq!(hits[0].memory.text, "new");
            assert!(hits[0].score < -0.99);
            assert_eq!(
                hits[0].memory.sequence_id,
                s.get("a").unwrap().unwrap().sequence_id
            );
        }
    }
}

#[test]
fn recall_callback_can_replace_and_expire_candidates_without_stale_scores() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(dir.path(), 1 << 22, 1 << 22);
    let s = store(&e, "a", "s");
    s.remember(value("a", 8)).unwrap();
    s.remember(NewMemory::new("b", vec![1., 0., 0., 0., 0., 0., 0., 0.]).id("b"))
        .unwrap();
    let mut called = false;
    let hits = s
        .recall_filtered(&[1.; 8], 1, |m| {
            if !called {
                called = true;
                assert_eq!(m.id, "a");
                assert!(s.index().unwrap().try_write().is_ok());
                s.remember(NewMemory::new("changed", vec![-1.; 8]).id("a"))
                    .unwrap();
                s.remember(value("expires", 8).ttl_ms(0)).unwrap();
            }
            true
        })
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].memory.id, "b");
    assert!(hits[0].score < 0.4);
}

#[test]
fn recall_deferred_expiry_cleanup_preserves_newer_graph_entry() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(dir.path(), 1 << 22, 1 << 22);
    let s = store(&e, "a", "s");
    s.remember(value("old", 8).ttl_ms(0)).unwrap();
    s.remember(NewMemory::new("other", vec![-1.; 8]).id("other"))
        .unwrap();
    let hits = s
        .recall_filtered(&[1.; 8], 1, |m| {
            assert_eq!(m.id, "other");
            assert!(s.index().unwrap().try_write().is_ok());
            s.remember(value("old", 8)).unwrap();
            true
        })
        .unwrap();
    assert_eq!(hits[0].memory.id, "other");
    assert_eq!(s.len().unwrap(), 2);
    assert_eq!(s.recall(&[1.; 8], 1).unwrap()[0].memory.id, "old");
}

#[test]
fn recall_expands_after_multiple_rejected_batches_and_exhausts() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(dir.path(), 1 << 22, 1 << 22);
    let s = store(&e, "a", "s");
    for i in 0..132 {
        s.remember(
            NewMemory::new("v", vec![if i < 128 { 1. } else { -1. }; 8])
                .id(i.to_string())
                .metadata(serde_json::json!({"ok":i>=128})),
        )
        .unwrap();
    }
    for (k, want) in [(3, 3), (7, 4), (usize::MAX, 4)] {
        let hits = s
            .recall_filtered(&[1.; 8], k, |m| m.metadata.as_ref().unwrap()["ok"] == true)
            .unwrap();
        assert_eq!(hits.len(), want);
        assert!(hits.iter().all(|h| h.score < -0.99));
    }
}

#[test]
fn recall_allows_automatic_and_manual_publication_before_next_batch() {
    for manual in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let e = open(dir.path(), 1 << 22, 1 << 22);
        let s = store(&e, "a", "s");
        for i in 0..32 {
            s.remember(value(&i.to_string(), 8)).unwrap();
        }
        for _ in 0..31 {
            s.remember(value("0", 8)).unwrap();
        }
        let old = s.index().unwrap();
        let mut done = false;
        let hits = s
            .recall_filtered(&[1.; 8], 32, |_| {
                if !done {
                    done = true;
                    assert!(old.try_write().is_ok());
                    if manual {
                        s.rebuild_index().unwrap();
                        assert!(!Arc::ptr_eq(&old, &s.index().unwrap()));
                    } else {
                        s.remember(value("0", 8)).unwrap();
                        assert_eq!(old.read().unwrap().graph.physical_len(), 32);
                    }
                }
                true
            })
            .unwrap();
        assert_eq!(hits.len(), 32);
        assert_eq!(
            hits.iter()
                .map(|h| &h.memory.id)
                .collect::<std::collections::HashSet<_>>()
                .len(),
            32
        );
    }
}

#[test]
fn recall_cannot_return_dropped_stream_or_cross_namespaces() {
    let dir = tempfile::tempdir().unwrap();
    let db = crate::Liven::open(dir.path()).unwrap();
    let s = db.memory_in(&[], "notes");
    let other = db.memory_in(&["org"], "notes");
    s.remember(value("key", 8)).unwrap();
    other
        .remember(NewMemory::new("private", vec![1.; 8]).id("key"))
        .unwrap();
    let mut once = false;
    let hits = s
        .recall_filtered(&[1.; 8], 1, |_| {
            if !once {
                once = true;
                assert!(s.index().unwrap().try_write().is_ok());
                db.drop_stream("notes").unwrap();
                s.remember(NewMemory::new("recreated", vec![-1.; 8]).id("key"))
                    .unwrap();
            }
            true
        })
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].memory.text, "recreated");
    assert!(hits[0].score < -0.99);
    assert_eq!(other.recall(&[1.; 8], 1).unwrap()[0].memory.text, "private");
}

#[test]
fn recall_rejects_unindexed_direct_vector_change_and_bounds_retries() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(dir.path(), 1 << 22, 1 << 22);
    let s = store(&e, "a", "s");
    s.remember(value("a", 8)).unwrap();
    let mut raw = e.get_ns(s.namespace(), "s", "a").unwrap().unwrap().value;
    if let DataValue::Object(obj) = &mut raw {
        obj.insert("embedding".into(), DataValue::Vector(quantize(&[-1.; 8])));
    }
    e.replace_ns(s.namespace(), "s", "a", raw).unwrap();
    assert!(s.recall(&[1.; 8], 1).unwrap().is_empty());
    s.rebuild_index().unwrap();
    assert!(s.recall(&[1.; 8], 1).unwrap()[0].score < -0.99);
    let mut calls = 0;
    let hits = s
        .recall_filtered(&[1.; 8], 1, |_| {
            calls += 1;
            assert!(calls <= 2);
            s.remember(value("a", 8)).unwrap();
            true
        })
        .unwrap();
    assert!(hits.is_empty());
    assert_eq!(calls, 2);
}

#[test]
fn recall_keeps_scanning_when_the_top_hit_changes_on_both_attempts() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(dir.path(), 1 << 22, 1 << 22);
    let s = store(&e, "a", "s");
    s.remember(value("hot", 8)).unwrap();
    s.remember(NewMemory::new("stable", vec![-1.; 8]).id("stable"))
        .unwrap();
    let mut calls = 0;
    let hits = s
        .recall_filtered(&[1.; 8], 1, |m| {
            if m.id == "hot" {
                calls += 1;
                assert!(calls <= 2);
                s.remember(value("hot", 8)).unwrap();
            }
            true
        })
        .unwrap();
    assert_eq!(calls, 2);
    assert_eq!(hits[0].memory.id, "stable");
}

#[test]
fn public_drop_and_recreate_during_recall_and_rebuild() {
    let dir = tempfile::tempdir().unwrap();
    let db = crate::Liven::open(dir.path()).unwrap();
    let s = db.memory_in(&[], "notes");
    let other = db.memory_in(&["other"], "notes");
    other.remember(value("isolated", 32)).unwrap();
    prime(&s);
    let old = s.index().unwrap();
    paused(&s, || {
        let mut dropped = false;
        let hits = s
            .recall_filtered(&[1.; 32], 3, |_| {
                if !dropped {
                    dropped = true;
                    db.drop_stream("notes").unwrap();
                    s.remember(NewMemory::new("new", vec![-1.; 32]).id("a"))
                        .unwrap();
                }
                true
            })
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].memory.text, "new");
        assert!(hits[0].score < -0.99);
    });
    assert!(old.read().unwrap().rebuilding.is_none());
    assert!(!Arc::ptr_eq(&old, &s.index().unwrap()));
    assert_eq!(s.len().unwrap(), 1);
    assert!(s.get("b").unwrap().is_none());
    assert_eq!(other.recall(&[1.; 32], 3).unwrap()[0].memory.id, "isolated");
}

#[cfg(feature = "crypto")]
#[test]
fn public_tenant_shred_during_recall_and_rebuild() {
    let dir = tempfile::tempdir().unwrap();
    let key = dir.path().join("master.key");
    crate::crypto::MasterKey::generate().save(&key).unwrap();
    let db = crate::Liven::open_with_config(
        dir.path().join("data"),
        crate::embed::LivenConfig {
            encryption_mode: crate::cipher::EncryptionMode::On,
            encryption_master_key_path: Some(key),
            ..Default::default()
        },
    )
    .unwrap();
    let s = db.memory(&["acme", "agent"]);
    let other = db.memory(&["other", "agent"]);
    other.remember(value("a", 32)).unwrap();
    prime(&s);
    let engine = db.engine();
    let tenant = engine.namespace(&["acme", "agent"]);
    let old = s.index().unwrap();
    paused(&s, || {
        let mut shredded = false;
        let hits = s
            .recall_filtered(&[1.; 32], 3, |_| {
                if !shredded {
                    shredded = true;
                    db.shred_tenant("acme").unwrap();
                }
                true
            })
            .unwrap();
        assert!(shredded && hits.is_empty());
        assert!(tenant.index_ram_bytes() > 0);
    });
    assert!(old.read().unwrap().rebuilding.is_none());
    drop(old);
    assert_eq!(tenant.index_ram_bytes(), 0);
    assert!(s.recall(&[1.; 32], 3).unwrap().is_empty());
    assert_eq!(s.len().unwrap(), 0);
    assert_eq!(other.recall(&[1.; 32], 3).unwrap().len(), 1);
}

#[test]
fn namespace_replay_admission_and_last_gate_reference() {
    let dir = tempfile::tempdir().unwrap();
    let quota = 1 << 20;
    let e = open(dir.path(), quota * 2, quota);
    let s = store(&e, "a", "s");
    let ns = e.namespace(&["a"]);
    prime(&s);
    let mut gate = None;
    paused(&s, || {
        let h = s.index().unwrap();
        gate = Some(h.read().unwrap().rebuilding.as_ref().unwrap().gate.clone());
        let plan = h.read().unwrap().plan(&s.core(), "b", 32).unwrap();
        let mut held = e
            .reserve_index_bytes(
                s.namespace(),
                quota - ns.index_ram_bytes() - plan.reserve + 1,
            )
            .unwrap();
        let before = used(&e);
        let seq = s.get("b").unwrap().unwrap().sequence_id;
        assert!(matches!(
            s.remember(value("b", 32)),
            Err(LivenError::NamespaceIndexRamLimitExceeded { .. })
        ));
        assert_eq!(used(&e), before);
        assert_eq!(s.get("b").unwrap().unwrap().sequence_id, seq);
        assert_eq!(s.recall(&[1.; 32], 3).unwrap().len(), 3);
        held.shrink_to(held.bytes() - 1);
        s.remember(NewMemory::new("latest", vec![-1.; 32]).id("b"))
            .unwrap();
        assert!(ns.index_ram_bytes() <= quota);
    });
    let gate = gate.unwrap();
    assert!(gate.done.get().is_some());
    let before = (used(&e), ns.index_ram_bytes());
    drop(gate);
    assert_eq!(
        before,
        (used(&e) + GATE_BYTES, ns.index_ram_bytes() + GATE_BYTES)
    );
    assert_eq!(s.recall(&[-1.; 32], 1).unwrap()[0].memory.text, "latest");
}
