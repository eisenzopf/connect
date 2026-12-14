use super::*;
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc::sync_channel,
        TryLockError,
    },
    time::Instant,
};

struct Origin {
    session: String,
    public: String,
    epoch: usize,
    visits: Arc<AtomicUsize>,
}

impl Names for Arc<Origin> {
    fn session_id(&self) -> &str {
        self.visits.fetch_add(1, Ordering::Relaxed);
        &self.session
    }
    fn public_id(&self) -> &str {
        self.visits.fetch_add(1, Ordering::Relaxed);
        &self.public
    }
}

fn origin(session: &str, public: &str, epoch: usize, visits: &Arc<AtomicUsize>) -> Arc<Origin> {
    Arc::new(Origin {
        session: session.into(),
        public: public.into(),
        epoch,
        visits: visits.clone(),
    })
}

fn id(index: usize) -> ConnectionId {
    ConnectionId::from_string(format!("native-runtime-shared-name-{index:016x}"))
}

#[test]
fn initial_and_later_publishers_resolve_without_inspecting_other_sessions() {
    let registry = new();
    let visits = Arc::new(AtomicUsize::new(0));
    registry
        .lock()
        .unwrap()
        .insert(id(0), origin("room", "audio", 1, &visits));
    let first = registry.snapshot().unwrap();
    registry
        .lock()
        .unwrap()
        .insert(id(1), origin("room", "camera", 2, &visits));
    for unrelated in [0, 10_000, 100_000] {
        {
            let mut entries = registry.lock().unwrap();
            for n in entries.len()..(unrelated + 2) {
                entries.insert(
                    id(n),
                    origin(&format!("room-{n}"), &format!("camera-{n}"), n, &visits),
                );
            }
        }
        let entries = registry.snapshot().unwrap();
        assert_eq!(entries.len(), unrelated + 2);
        visits.store(0, Ordering::Relaxed);
        let start = Instant::now();
        const READS: usize = 1024;
        for _ in 0..READS {
            // Keep the same secondary scope/name filters as the production callers.
            assert!(entries
                .session("room")
                .filter(|e| e.session_id() == "room")
                .map(|e| e.epoch)
                .eq([1, 2]));
            assert!(entries
                .public("camera")
                .filter(|e| e.public_id() == "camera")
                .map(|e| e.epoch)
                .eq([2]));
            assert_eq!(entries.session("absent").count(), 0);
        }
        let elapsed = start.elapsed();
        let probes = visits.load(Ordering::Relaxed);
        println!("unrelated_sessions={unrelated} reads_per_scope={READS} origin_name_checks={probes} elapsed={elapsed:?}");
        assert_eq!(probes, 3 * READS);
        assert!(first.session("room").map(|e| e.epoch).eq([1]));
        assert!(first.public("camera").next().is_none());
    }
}

#[test]
fn duplicate_public_names_keep_all_incarnations_ordered_until_exact_removal() {
    let registry = new();
    let visits = Arc::new(AtomicUsize::new(0));
    {
        let mut entries = registry.lock().unwrap();
        for n in (0..1024).rev() {
            let room = if n % 2 == 0 { "other" } else { "here" };
            entries.insert(id(n), origin(room, "ambiguous", n, &visits));
        }
    }
    let original = registry.snapshot().unwrap();
    assert!(original.public("ambiguous").map(|e| e.epoch).eq(0..1024));
    assert!(original
        .session("here")
        .map(|e| e.epoch)
        .eq((1..1024).step_by(2)));
    let mut entries = registry.lock().unwrap();
    for n in 0..1023 {
        assert_eq!(entries.remove(&id(n)).unwrap().epoch, n);
    }
    assert!(entries.session("other").next().is_none());
    assert!(entries.public("ambiguous").map(|e| e.epoch).eq([1023]));
    let old = entries
        .insert(id(1023), origin("new", "different", 1024, &visits))
        .unwrap();
    assert!(Arc::ptr_eq(&old, original.get(&id(1023)).unwrap()));
    assert!(entries.session("here").next().is_none());
    assert!(entries.public("ambiguous").next().is_none());
    assert!(entries.public("different").map(|e| e.epoch).eq([1024]));
    entries.remove(&id(1023)).unwrap();
    assert!(entries.public.0.is_empty() && entries.session.0.is_empty());
    assert_eq!(entries.len(), 0);
    assert_eq!(original.public("ambiguous").count(), 1024);
}

#[test]
fn adoption_refresh_and_stale_retirement_cannot_mix_publications() {
    let registry = Arc::new(new());
    let visits = Arc::new(AtomicUsize::new(0));
    {
        let mut entries = registry.lock().unwrap();
        entries.insert(id(0), origin("room", "source", 1, &visits));
        entries.insert(id(1), origin("room", "retained", 1, &visits));
    }
    let before = registry.snapshot().unwrap();
    let stale = Arc::downgrade(before.get(&id(0)).unwrap());
    let (armed, paused) = sync_channel(0);
    let (release, resume) = sync_channel(0);
    let adopting = registry.clone();
    let writer = std::thread::spawn(move || {
        let mut entries = adopting.lock().unwrap();
        entries.insert(id(2), origin("room", "successor", 2, &visits));
        armed.send(()).unwrap();
        resume.recv().unwrap();
        let old = entries
            .insert(id(1), origin("room", "retained", 2, &visits))
            .unwrap();
        assert_eq!(old.epoch, 1);
        entries.remove(&id(0)).unwrap();
        entries.insert(id(0), origin("foreign", "source", 1, &visits));
    });
    paused.recv().unwrap();
    assert!(matches!(registry.try_lock(), Err(TryLockError::WouldBlock)));
    assert!(Arc::ptr_eq(&before, &registry.snapshot().unwrap()));
    assert!(before.public("successor").next().is_none());
    let retiring = registry.clone();
    let retired = stale.upgrade().unwrap();
    let (ready, started) = sync_channel(0);
    let dropper = std::thread::spawn(move || {
        ready.send(()).unwrap();
        let mut entries = retiring.lock().unwrap();
        if same_incarnation(entries.get(&id(0)), &retired) {
            entries.remove(&id(0));
        }
    });
    started.recv().unwrap();
    release.send(()).unwrap();
    writer.join().unwrap();
    dropper.join().unwrap();
    let after = registry.snapshot().unwrap();
    assert!(after.session("room").map(|e| e.epoch).eq([2, 2]));
    assert!(after.session("foreign").map(|e| e.epoch).eq([1]));
    assert!(after.public("retained").map(|e| e.epoch).eq([2]));
    assert!(Arc::ptr_eq(
        after.public("successor").next().unwrap(),
        after.get(&id(2)).unwrap()
    ));
    assert!(Arc::ptr_eq(
        after.public("source").next().unwrap(),
        after.get(&id(0)).unwrap()
    ));
    assert!(before.session("room").map(|e| e.epoch).eq([1, 1]));
    drop(before);
    assert!(stale.upgrade().is_none());
}
