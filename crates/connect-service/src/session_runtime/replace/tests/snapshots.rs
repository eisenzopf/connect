use super::*;

#[tokio::test]
async fn the_snapshot_membership_is_the_owners_and_a_claimed_one_is_refused() {
    use crate::session_runtime::replace_media_adapter::{owner_member, target_member};
    use connect_media::replace::LiveRefusal;
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit("op-member", 60_000))
        .unwrap();
    eventually("prepare effect", || {
        !r.media.memberships.lock().unwrap().is_empty()
    })
    .await;
    let held = r.carriers.snapshot(Some(&o("op-member")));
    let member = held.membership.clone().expect("the owner's membership");
    assert_eq!(
        (member.participant_id.as_str(), member.membership_epoch),
        ("alice", 1)
    );
    assert!(member.current);
    assert_eq!(
        r.media.memberships.lock().unwrap()[0],
        Some(member.clone()),
        "the media path saw the owner's membership"
    );
    // A request claiming another epoch or participant is refused: the check
    // compares against what the owner holds, never the claim.
    assert!(held.current_member("alice", 1).is_ok());
    assert_eq!(
        held.current_member("alice", 2).err(),
        Some(LiveRefusal::Forbidden)
    );
    assert_eq!(
        held.current_member("bob", 1).err(),
        Some(LiveRefusal::Forbidden)
    );
    let c2 = owner_member(&held, "idn-alice").unwrap();
    assert_eq!(
        (c2.membership_epoch, c2.active, c2.present),
        (1, true, true)
    );
    let c3 = target_member(
        &held,
        "idn-alice",
        "cnv",
        connect_protocol::provisioning::IdentityKind::Human,
    )
    .unwrap();
    assert_eq!((c3.membership_epoch, c3.active), (1, true));

    // The owner re-grants alice at epoch 2 (a rejoin): a request still
    // claiming epoch 1 is refused, and so is the C2 owner input for it.
    r.replacer
        .owner()
        .turn(r.slot, |s| {
            let grant = connect_session_runtime::Permit {
                epoch: 2,
                may_send: true,
                may_receive: true,
            };
            ((), s.permit_for_test(&p("alice"), Some(grant)))
        })
        .unwrap();
    let moved = r.carriers.snapshot(Some(&o("op-member")));
    assert_eq!(
        moved.current_member("alice", 1).err(),
        Some(LiveRefusal::Forbidden)
    );
    assert_eq!(
        owner_member(&moved, "idn-alice").unwrap().membership_epoch,
        2
    );

    // The owner holds no membership for a replace it does not know: the
    // request's claim alone never makes one.
    let unknown = r.carriers.snapshot(Some(&o("op-other")));
    assert_eq!(unknown.membership, None);
    assert_eq!(
        unknown.current_member("alice", 1).err(),
        Some(LiveRefusal::Missing("membership"))
    );
    assert!(owner_member(&unknown, "idn-alice").is_none());
    r.stop.cancel();
}

fn generation(r: &Rig, connection: &str) -> u64 {
    r.replacer
        .owner()
        .read(r.slot, |s| {
            s.attachment(&c(connection)).map(|a| a.generation)
        })
        .unwrap()
        .unwrap()
}

/// E-c (A1, A2, A6): origin, credential and context come from admission's
/// memory and the Session owner. The context exists only once the target
/// bound its endpoint, follows the owner's current membership and source
/// attachment, and the first bound endpoint cannot be swapped.
#[tokio::test]
async fn the_snapshot_context_is_the_owners_and_the_bound_targets() {
    let r = rig();
    let owner = r.replacer.owner().clone();
    owner.project_owner(c("laptop"), "conn-laptop", "idn-alice", r.slot, "cnv");
    owner.project_owner(c("bob"), "conn-bob", "idn-bob", r.slot, "cnv");
    r.replacer
        .submit(r.slot, &grant(), scoped("op-context"))
        .unwrap();
    let original = o("op-context");
    let accepted = r.replacer.accepted(r.slot, &original).await.unwrap();

    let before = r.carriers.snapshot(Some(&original));
    let origin = before.origin.as_ref().expect("admission's origin");
    assert_eq!(
        (
            origin.record_id.as_str(),
            origin.credential.as_str(),
            origin.digest.as_str()
        ),
        (accepted.record_id.as_str(), "cred", "digest-op-context")
    );
    assert_eq!(origin.request.intent.retained(), "conn-bob");
    let credential = before
        .credential
        .as_ref()
        .expect("the binding's credential");
    assert_eq!(credential.scopes, vec!["connection.replace".to_owned()]);
    assert_eq!(credential.expires_at, i64::MAX);
    // No target bound yet: the context is missing, never guessed.
    assert!(before.context.is_none());

    assert!(r.carriers.bind_target(&original, endpoint("dev-phone")));
    let bound = r.carriers.snapshot(Some(&original));
    let context = bound
        .context
        .clone()
        .expect("owner scope plus bound target");
    assert_eq!(
        (
            context.participant_id.as_str(),
            context.identity_id.as_str(),
            context.membership_epoch
        ),
        ("alice", "idn-alice", 1)
    );
    assert_eq!(
        (
            context.source_connection_id.as_str(),
            context.source_runtime_connection_id.as_str(),
            context.source_generation
        ),
        ("conn-laptop", "laptop", generation(&r, "laptop"))
    );
    assert_eq!(
        (
            context.retained_connection_id.as_str(),
            context.retained_runtime_connection_id.as_str(),
            context.retained_generation
        ),
        ("conn-bob", "bob", generation(&r, "bob"))
    );
    assert_eq!(
        (
            context.target_endpoint_id.as_str(),
            context.target_device_id.as_str(),
            context.target_address.as_str()
        ),
        ("end-phone", "dev-phone", "quic://phone")
    );

    // Counter: another device cannot rebind the target; the first stays.
    assert!(!r.carriers.bind_target(&original, endpoint("dev-other")));
    assert!(r.carriers.bind_target(&original, endpoint("dev-phone")));
    let kept = r.carriers.snapshot(Some(&original));
    assert_eq!(kept.context.unwrap().target_device_id, "dev-phone");

    // Counter (A1): the owner re-grants alice at epoch 2; the context
    // follows the owner, not admission's epoch.
    owner
        .turn(r.slot, |s| {
            let grant = connect_session_runtime::Permit {
                epoch: 2,
                may_send: true,
                may_receive: true,
            };
            ((), s.permit_for_test(&p("alice"), Some(grant)))
        })
        .unwrap();
    let rejoined = r.carriers.snapshot(Some(&original));
    assert_eq!(rejoined.context.unwrap().membership_epoch, 2);

    // Counter (A2): the source attachment is gone, so no context at all.
    owner.project_detach(r.slot, &c("laptop")).unwrap();
    let gone = r.carriers.snapshot(Some(&original));
    assert!(gone.context.is_none());
    // An unknown replace binds nothing.
    assert!(!r
        .carriers
        .bind_target(&o("op-unknown"), endpoint("dev-phone")));
    r.stop.cancel();
}

/// E-c (A4): a held media invocation's authority is the fresh check and the
/// cancel state, never a default of true.
#[tokio::test]
async fn held_media_authority_is_fresh_and_never_assumed() {
    let r = rig();
    let unknown = r.carriers.authority(&o("op-nobody")).await;
    assert!(!unknown.credential_current && unknown.cancelled);

    // The save of the acceptance is held back: a cancel can only name a saved
    // move, and this must not depend on how fast the save is.
    r.sink.hold();
    r.sink.hold_accept.store(true, Ordering::Release);
    r.replacer
        .submit(r.slot, &grant(), submit("op-authority", 60_000))
        .unwrap();
    let original = o("op-authority");
    let live = r.carriers.authority(&original).await;
    assert!(live.credential_current && !live.cancelled);

    // Counter: the credential is revoked elsewhere.
    r.fresh.0.store(false, Ordering::Release);
    assert!(!r.carriers.authority(&original).await.credential_current);
    r.fresh.0.store(true, Ordering::Release);

    // Counter: a cancel was requested.
    r.sink.release();
    r.replacer.accepted(r.slot, &original).await.unwrap();
    r.replacer.cancel(r.slot, &original);
    assert!(r.carriers.authority(&original).await.cancelled);
    r.stop.cancel();
}

/// E-c fix: the snapshot's one constructor takes owner memory only.
#[tokio::test]
async fn the_snapshot_is_assembled_from_owner_memory_only() {
    let r = rig();
    let original = o("op-assemble");
    let held = Held {
        record_id: None,
        revision: 3,
        slot: r.slot,
        participant: p("alice"),
        old: c("laptop"),
        conversation: "cnv".into(),
        session: "ses".into(),
        credential: "cred".into(),
        digest: "dig".into(),
        identity: "idn-alice".into(),
        tenant: "tnt".into(),
        may_replace: false,
        credential_expires_at: None,
        scope: ReplaceScope::default(),
        target: None,
        route: None,
    };
    let live = assemble(&original, &held, Default::default(), None, None, None);
    assert_eq!(
        (live.original.as_str(), live.revision),
        (original.as_str(), 3)
    );
    // No scope or target: no context; an unknown expiry is no authority.
    assert!(live.context.is_none() && live.origin.is_none());
    let credential = live.credential.unwrap();
    assert!(credential.scopes.is_empty());
    assert_eq!(credential.expires_at, i64::MIN);
    r.stop.cancel();
}
