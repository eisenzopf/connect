use super::*;
use connect_protocol::transitions::OperationState;

struct Release(Arc<Sink>);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.release();
    }
}

#[tokio::test]
async fn closed_session_reports_only_its_own_pending_finish_then_replays_the_committed_record() {
    let r = rig();
    let command = submit("terminal", 60_000);
    let key = command.key.clone();
    let original = o("terminal");
    r.replacer.submit(r.slot, &grant(), command).unwrap();
    prepared(&r, "terminal").await;
    let accepted = r.replacer.view(r.slot, &original).unwrap();
    r.sink.hold();
    let release = Release(r.sink.clone());
    let owner = r.replacer.owner();
    assert!(owner.terminal(&grant().session, "cnv").unwrap());
    assert!(owner.receipt(r.slot, &original).is_err());
    assert!(owner.settlement_pending(r.slot, &original));
    assert_eq!(
        r.replacer.status(r.slot, &original),
        ReplaceStatus::Committing
    );
    let held = r.replacer.view(r.slot, &original).unwrap();
    assert_eq!(held.record_id, accepted.record_id);
    assert_eq!(held.underlying, OperationState::Committing);
    let other = owner.open(grant().session.clone()).unwrap();
    assert_ne!(other, r.slot);
    assert!(!owner.settlement_pending(other, &original));
    assert!(!owner.settlement_pending(r.slot, &o("other")));
    assert!(r.replacer.view(other, &original).is_none());
    assert!(r.replacer.view(r.slot, &o("other")).is_none());
    assert_ne!(
        r.replacer.status(other, &original),
        ReplaceStatus::Committing
    );
    assert_eq!(r.sink.writes().finishes, 0);
    drop(release);
    eventually("terminal record", || finished(&r, "terminal").is_some()).await;
    eventually("writer ticket released", || {
        !owner.settlement_pending(r.slot, &original)
    })
    .await;
    let done = finished(&r, "terminal").unwrap();
    assert_eq!(done.accepted.record_id, accepted.record_id);
    assert!(done.state.is_final());
    assert_ne!(done.state, DurableState::Completed);
    r.replacer.forget(&original);
    assert_eq!(r.replacer.stored(&key).unwrap(), Some(done));
    assert_eq!(r.sink.writes().finishes, 1);
    r.stop.cancel();
}

#[tokio::test]
async fn missing_unrelated_slot_or_unaccepted_original_cannot_claim_commit() {
    let r = rig();
    r.sink.hold();
    r.sink.hold_accept.store(true, Ordering::Release);
    let release = Release(r.sink.clone());
    let id = o("preaccept");
    r.replacer
        .submit(r.slot, &grant(), submit("preaccept", 60_000))
        .unwrap();
    assert!(r.replacer.view(r.slot, &id).is_none());
    let other = r
        .replacer
        .owner()
        .open(SessionKey {
            tenant: TenantId::new("other").unwrap(),
            session: SessionId::new("ses").unwrap(),
        })
        .unwrap();
    r.replacer.owner().close(other).unwrap();
    assert!(r.replacer.view(other, &id).is_none());
    assert_ne!(r.replacer.status(other, &id), ReplaceStatus::Committing);
    assert_ne!(
        r.replacer.status(r.slot, &o("missing")),
        ReplaceStatus::Committing
    );
    drop(release);
    prepared(&r, "preaccept").await;
    assert!(r.replacer.view(other, &id).is_none());
    assert_ne!(r.replacer.status(other, &id), ReplaceStatus::Committing);
    r.stop.cancel();
}
