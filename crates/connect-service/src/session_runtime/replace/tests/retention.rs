use super::*;

#[tokio::test]
async fn settled_moves_release_private_state_and_bound_every_live_lookup() {
    let r = rig_with_retention(budget(1_000), budget(1_000), 2);
    let mut records = Vec::new();
    for n in 0..6 {
        let name = format!("move-{n}");
        let original = o(&name);
        let mut request = submit(&name, 60_000);
        let key = request.key.clone();
        request.new = c(&format!("phone-{n}"));
        r.replacer.submit(r.slot, &grant(), request).unwrap();
        prepared(&r, &name).await;
        let accepted = r.replacer.accepted(r.slot, &original).await.unwrap();
        r.replacer.cancel(r.slot, &original);
        eventually("settlement and eviction", || {
            let live = r.carriers.lock();
            live.len() <= 2 && live.get(&original).is_some_and(|e| e.closed)
        })
        .await;
        let done = finished(&r, &name).unwrap();
        assert_eq!(done.state, DurableState::Cancelled);
        assert_eq!(done.accepted.record_id, accepted.record_id);
        assert!(r.replacer.find_record(&accepted.record_id).is_none());
        {
            let live = r.carriers.lock();
            let entry = &live[&original];
            assert!(entry.credential.is_empty() && entry.recipients.is_empty());
            assert!(entry.target.is_none() && entry.media_effects.is_empty());
            assert!(entry.required.is_empty() && entry.scope.native.is_none());
        }
        records.push((key, done));
    }
    for (n, (key, record)) in records.into_iter().enumerate() {
        let retained = n >= 4;
        assert_eq!(r.replacer.find(&key).is_some(), retained);
        let target = c(&format!("phone-{n}"));
        assert_eq!(
            r.carriers.lock().successors(r.slot, &target).len(),
            usize::from(retained)
        );
        assert_eq!(r.replacer.stored(&key).unwrap(), Some(record));
    }
    assert!(r.carriers.lock().moving(&c("laptop")).is_empty());
    assert_eq!(
        r.sink.writes(),
        Writes {
            accepts: 6,
            externals: 0,
            finishes: 6,
            journal_entries: 12
        }
    );
    r.stop.cancel();
}

#[tokio::test]
async fn held_finish_keeps_the_exact_original_and_its_recipients() {
    let r = rig_with_retention(budget(1_000), budget(1_000), 1);
    let request = submit("held", 60_000);
    let id = o("held");
    r.replacer
        .submit(r.slot, &grant(), request.clone())
        .unwrap();
    prepared(&r, "held").await;
    r.sink.hold();
    let pending = r.replacer.cancel(r.slot, &id);
    r.carriers.release_terminal(&id);
    let held = {
        let live = r.carriers.lock();
        live.get(&id)
            .is_some_and(|e| !e.closed && e.recipients == request.recipients)
    };
    r.sink.release();
    assert_eq!(pending, ReplaceStatus::CancelRequested);
    assert!(held);
    eventually("released after commit", || {
        r.carriers.lock().get(&id).is_some_and(|e| e.closed)
    })
    .await;
    let done = finished(&r, "held").unwrap();
    assert_eq!(
        r.replacer.submit(r.slot, &grant(), request).unwrap(),
        ReplaceStatus::Finished(done)
    );
    assert_eq!(
        r.sink.writes(),
        Writes {
            accepts: 1,
            externals: 0,
            finishes: 1,
            journal_entries: 2
        }
    );
    r.stop.cancel();
}
