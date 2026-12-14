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

#[tokio::test]
async fn a_late_registry_disconnect_cannot_keep_a_retired_public_name_or_unlink_its_successor() {
    let r = rig();
    let owner = r.replacer.owner();
    let old = c("laptop");
    let generation = || {
        owner
            .read(r.slot, |s| s.attachment(&old).unwrap().generation)
            .unwrap()
    };
    let admitted = generation();
    owner.project_owner(old.clone(), "conn-old", "idn-alice", r.slot, "cnv");
    r.replacer
        .submit(r.slot, &grant(), submit("unlink", 60_000))
        .unwrap();
    prepared(&r, "unlink").await;
    let plan = ready_and_cut(&r, "unlink").await;
    publish_observation(&r, &plan.attempt);
    eventually("committed", || finished(&r, "unlink").is_some()).await;
    let retired = generation();
    assert_ne!(admitted, retired);
    assert!(owner.project_disconnect(r.slot, &old, admitted).is_err());
    assert!(owner.attached("conn-old").is_some());
    owner.project_disconnect(r.slot, &old, retired).unwrap();
    assert!(owner.attached("conn-old").is_none());
    let key = grant().session;
    owner.close(r.slot).unwrap();
    let next = owner
        .project_attach(key, old.clone(), p("alice"), 1, "cnv", 1)
        .unwrap();
    owner.project_owner(old.clone(), "conn-old", "idn-alice", next, "cnv");
    assert!(owner.project_disconnect(r.slot, &old, retired).is_err());
    assert!(owner.attached("conn-old").is_some());
    r.stop.cancel();
}

#[tokio::test]
async fn another_session_evicting_a_refusal_cannot_leave_the_retry_pending_forever() {
    let r = rig_with_retention(budget(8), budget(1_000), 1);
    let original = o("definite-refusal");
    let request = submit("definite-refusal", 60_000);
    let key = request.key.clone();
    r.sink.memory.fail_next(DurableError::Refused);
    r.replacer
        .submit(r.slot, &grant(), request.clone())
        .unwrap();
    eventually("original refusal", || {
        r.replacer.receipt_state_for_test(r.slot, &original)
            == Some(ReceiptState::Refused("reservation"))
            && r.carriers.lock().get(&original).is_some_and(|entry| {
                entry.closed && entry.accept_refused == Some(ReplaceRefusal::Stopped)
            })
    })
    .await;
    assert!(r.replacer.stored(&key).unwrap().is_none());
    let mut other = grant();
    other.session.session = SessionId::new("second").unwrap();
    let slot = r
        .replacer
        .owner()
        .project_attach(
            other.session.clone(),
            c("second-laptop"),
            p("alice"),
            1,
            "cnv",
            1,
        )
        .unwrap();
    assert_ne!(slot, r.slot);
    let mut second = submit("evictor", 60_000);
    second.old = c("second-laptop");
    second.new = c("second-target");
    second.session = "second".into();
    r.sink.memory.fail_next(DurableError::Refused);
    r.replacer.submit(slot, &other, second).unwrap();
    eventually("other Session evicts service response", || {
        r.replacer.find(&key).is_none()
    })
    .await;
    assert_eq!(
        r.replacer.receipt_state_for_test(r.slot, &original),
        Some(ReceiptState::Refused("reservation"))
    );
    let tenant = capacity_tenant(KEYS.tenant).unwrap();
    assert_eq!(r.carriers.held(&tenant), Units::default());
    let retried = r.replacer.submit(r.slot, &grant(), request);
    let stale = r
        .carriers
        .lock()
        .get(&original)
        .is_some_and(|entry| !entry.accept_settled);
    assert!(
        !stale,
        "retry {retried:?} left an unsettled reservation with a terminal Session receipt and no writer effect"
    );
    assert!(matches!(retried, Err(ReplaceRefusal::Conflict)));
    assert!(r.replacer.find(&key).is_none());
    assert_eq!(r.carriers.held(&tenant), Units::default());
    assert!(r.media.cuts.lock().unwrap().is_empty());
    assert_eq!(r.sink.writes(), Writes::default());
    let mut fresh = submit("unrelated", 60_000);
    fresh.new = c("unrelated-phone");
    r.replacer.submit(r.slot, &grant(), fresh).unwrap();
    prepared(&r, "unrelated").await;
    assert_eq!(r.sink.writes().accepts, 1);
    r.replacer.cancel(r.slot, &o("unrelated"));
    eventually("unrelated move settled", || {
        finished(&r, "unrelated").is_some()
    })
    .await;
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
