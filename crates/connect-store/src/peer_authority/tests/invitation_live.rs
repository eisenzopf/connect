//! Use the real completed issue and peer proof. The owner can supply live
//! metadata and current source scopes. It must never supply a stale decision.
use super::*;
use crate::session_invitations::{decisions, read_scopes};
thread_local! {
    static STATEMENTS:std::cell::Cell<usize>=const { std::cell::Cell::new(0) };
}
fn count(_: &str) {
    STATEMENTS.set(STATEMENTS.get() + 1);
}

#[test]
fn signed_pending_metadata_and_decision_are_in_memory_until_original_settlement() {
    let f = Fixture::new(600);
    f.store.load_runtime_memberships().unwrap();
    let (_, invite, cold) = owned_invitation(&f);
    let record: String = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT record_id FROM operations WHERE operation_id='owned-invitation-original'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let batch = f
        .store
        .session_invitation_delivery(&invite.session_id, &record)
        .unwrap()
        .unwrap();
    let mut live = cold.clone();
    live.source = batch.sources()[0].clone();
    assert_eq!(live.source, cold.source);
    let actor = f.store.revalidate(&f.user).unwrap();
    let mut request = f.request.clone();
    request.command = PeerCommand::SessionInvitationRead(live.source.clone());
    let proof = f.admit(&request).unwrap();
    let actual = f
        .store
        .session_invitation_metadata_with_peer(&live.source, &f.user, &proof)
        .unwrap();
    let saved = f
        .store
        .session_invitation_metadata_with_peer(&cold.source, &f.user, &proof)
        .unwrap();
    assert_eq!(actual, saved);
    drop(proof);

    let mut c = f.store.connection().unwrap();
    let read = read_scopes(&f.store, &c, &actor, &cold.source).unwrap();
    let decision = decisions::scopes(&f.store, &c, &actor, &cold).unwrap();
    c.trace(Some(count));
    STATEMENTS.set(0);
    assert_eq!(
        read_scopes(&f.store, &c, &actor, &live.source).unwrap(),
        read
    );
    assert_eq!(
        decisions::scopes(&f.store, &c, &actor, &live).unwrap(),
        decision
    );
    let mut restricted = actor.clone();
    restricted.scope.recipients = vec![actor.identity_id.clone()];
    assert!(read_scopes(&f.store, &c, &restricted, &live.source).is_err());
    assert!(decisions::scopes(&f.store, &c, &restricted, &live).is_err());
    let mut foreign = actor.clone();
    foreign.identity_id = saved.from_identity_id;
    assert!(read_scopes(&f.store, &c, &foreign, &live.source).is_err());
    assert!(decisions::scopes(&f.store, &c, &foreign, &live).is_err());
    let reads = STATEMENTS.get();
    c.trace(None);
    drop(c);
    assert_eq!(reads, 0);

    request.command = PeerCommand::SessionInvitationDecision(live.clone());
    let proof = f.admit(&request).unwrap();
    let apply = |claim| {
        f.store
            .apply_session_invitation_decision(&f.user, claim, &proof, &|| true)
    };
    let result = apply(live.clone()).unwrap();
    assert_eq!(result.session.state, "accepted");
    assert_eq!(apply(live.clone()).unwrap(), result);
    assert_eq!(apply(cold).unwrap(), result);
    drop(proof);
    assert!(f
        .store
        .try_session_invitation_read(&live.source, &f.user)
        .is_err());
    let mut changed = live;
    changed.decision = crate::SessionInvitationDecision::Reject {
        by_participant: None,
        reason_code: 486,
        reason: "busy".into(),
    };
    let c = f.store.connection().unwrap();
    assert_eq!(
        decisions::scopes(&f.store, &c, &actor, &changed)
            .unwrap_err()
            .code,
        "conflict"
    );
}
