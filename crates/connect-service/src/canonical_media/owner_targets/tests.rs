use super::*;
use std::{hint::black_box, sync::Barrier, time::Instant};

fn id(n: usize) -> ConnectionId {
    ConnectionId::from_string(format!("private-target-shared-prefix-{n:016x}"))
}

#[test]
fn native_and_telephone_entries_reuse_one_exact_slot_without_cross_removing() {
    let targets = Targets::default();
    let name = id(1);
    let bucket = targets.bucket(&name);
    reserve(
        bucket,
        &name,
        Registration::Native(Weak::new()),
        Registration::live,
    )
    .unwrap();
    let retained = bucket.snapshot().unwrap();
    assert!(targets.active(&name).unwrap().is_none());
    reserve(
        bucket,
        &name,
        Registration::Telephone(Weak::new()),
        Registration::live,
    )
    .unwrap();
    let now = bucket.snapshot().unwrap();
    assert!(matches!(retained.get(&name), Some(Registration::Native(_))));
    assert!(matches!(now.get(&name), Some(Registration::Telephone(_))));
    targets.remove(&name, |leg| matches!(leg, Registration::Native(_)));
    assert!(Arc::ptr_eq(&now, &bucket.snapshot().unwrap()));
    assert!(targets.active(&name).unwrap().is_none());
    targets.remove(&name, |leg| matches!(leg, Registration::Telephone(_)));
    assert!(bucket.snapshot().unwrap().is_empty());
}

#[test]
fn simultaneous_replacements_and_a_delayed_drop_have_one_winner() {
    let bucket = Arc::new(directory::new());
    let name = id(2);
    let old = Arc::new(0u8);
    let stale = Arc::downgrade(&old);
    let live = |entry: &Weak<u8>| entry.strong_count() > 0;
    reserve(&bucket, &name, stale.clone(), live).unwrap();
    let before = bucket.snapshot().unwrap();
    drop(old);
    let start = Arc::new(Barrier::new(3));
    let writers = [1, 2].map(|n| {
        let bucket = bucket.clone();
        let start = start.clone();
        std::thread::spawn(move || {
            let owner = Arc::new(n);
            start.wait();
            reserve(&bucket, &id(2), Arc::downgrade(&owner), live).map(|()| owner)
        })
    });
    start.wait();
    let mut winner = None;
    for result in writers.map(|t| t.join().unwrap()) {
        match result {
            Ok(owner) => assert!(winner.replace(owner).is_none()),
            Err(StreamControlError::Authority) => (),
            Err(_) => panic!("unexpected private target error"),
        }
    }
    let winner = winner.unwrap();
    let now = bucket.snapshot().unwrap();
    assert!(before.get(&name).unwrap().upgrade().is_none());
    assert!(Arc::ptr_eq(
        &winner,
        &now.get(&name).unwrap().upgrade().unwrap()
    ));
    release(&bucket, &name, |entry| entry.ptr_eq(&stale));
    assert!(Arc::ptr_eq(&now, &bucket.snapshot().unwrap()));
    release(&bucket, &name, |entry| {
        entry.as_ptr() == Arc::as_ptr(&winner)
    });
    assert!(bucket.snapshot().unwrap().is_empty());
    drop(winner);
    assert!(now.get(&name).unwrap().upgrade().is_none());
}

#[test]
fn retained_packet_snapshots_bound_weak_copies_per_private_shard_edit() {
    for count in [16usize, 10_000, 100_000] {
        // Exercise one shard directly. Retain the original and the next
        // publication concurrently, exactly as a pair of packet readers can.
        let old = Published::new(BTreeMap::new());
        let shard = directory::new();
        let control = Arc::new(());
        let owner = Arc::new(());
        {
            let mut a = old.lock().unwrap();
            let mut b = shard.lock().unwrap();
            for n in 0..count {
                a.insert(id(n), Arc::downgrade(&control));
                b.insert(id(n), Arc::downgrade(&owner));
            }
        }
        let a0 = old.snapshot().unwrap();
        let b0 = shard.snapshot().unwrap();
        let start = (Arc::weak_count(&control), Arc::weak_count(&owner));
        assert_eq!(start, (2 * count, count));
        let new = id(count);
        let first = id(0);
        let clock = Instant::now();
        old.lock()
            .unwrap()
            .insert(new.clone(), Arc::downgrade(&control));
        let old_insert = clock.elapsed();
        let clock = Instant::now();
        reserve(&shard, &new, Arc::downgrade(&owner), |v| {
            v.strong_count() != 0
        })
        .unwrap();
        let insert = clock.elapsed();
        let a1 = old.snapshot().unwrap();
        let b1 = shard.snapshot().unwrap();
        let fresh = (Arc::weak_count(&control), Arc::weak_count(&owner));
        let clock = Instant::now();
        old.lock().unwrap().remove(&first);
        let old_remove = clock.elapsed();
        let clock = Instant::now();
        release(&shard, &first, |v| v.as_ptr() == Arc::as_ptr(&owner));
        let remove = clock.elapsed();
        let end = (Arc::weak_count(&control), Arc::weak_count(&owner));
        let adds = (fresh.0 - start.0, fresh.1 - start.1);
        let deletes = (end.0 - fresh.0, end.1 - fresh.1);
        let clock = Instant::now();
        for _ in 0..1024 {
            black_box(a1.get(black_box(&new)).unwrap().upgrade().unwrap());
        }
        let old_reads = clock.elapsed();
        let clock = Instant::now();
        for _ in 0..1024 {
            black_box(b1.get(black_box(&new)).unwrap().upgrade().unwrap());
        }
        let reads = clock.elapsed();
        println!("private_shard={count} weak_added_insert={adds:?} weak_added_remove={deletes:?} insert=({old_insert:?},{insert:?}) remove=({old_remove:?},{remove:?}) reads_1024=({old_reads:?},{reads:?})");
        assert_eq!(adds.0, count + 2);
        assert_eq!(deletes.0, count - 1);
        assert!(adds.1 <= 17 && deletes.1 <= 31);
        assert!(a0.keys().eq(b0.keys()));
        assert!(a1.keys().eq(b1.keys()));
        assert!(old
            .snapshot()
            .unwrap()
            .keys()
            .eq(shard.snapshot().unwrap().keys()));
        drop((a0, a1, b0, b1));
        assert_eq!(Arc::weak_count(&owner), count);
        assert_eq!(Arc::weak_count(&control), 2 * count);
    }
}
