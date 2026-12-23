//! Real signed target, durable acceptance and published receipt. The media
//! observations here are controlled at the adapter seam.
use super::*;
use crate::connection_control::tests::control_receipt::Attempt;
use crate::{AuthorityWait, PeerCommand};
use connect_protocol::native_streams::{Command, Intent, SelectionObservation};

mod moved_selection;

fn scene() -> Scene {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    for op in ["connection.end", "stream.subscribe", "stream.unsubscribe"] {
        if !scope.operations.iter().any(|s| s == op) {
            scope.operations.push(op.into());
        }
    }
    Scene::with_scope(scope)
}

fn request(scene: &Scene, command: Command) -> PeerAuthorityRequest {
    let mut request = scene.request.clone();
    let (operation, payload) = match command {
        Command::End => ("end", json!({"reason_code":1000,"reason":"finished"})),
        Command::Subscribe => (
            "listen",
            json!({"subscriptions":[{"from_participant":scene.f.pids[1]}]}),
        ),
        Command::Unsubscribe => ("quiet", json!({"strm_ids":["guest-audio"]})),
        _ => unreachable!(),
    };
    request.command = PeerCommand::NativeStream(Intent {
        command,
        operation_id: operation.into(),
        conversation_id: scene.f.cid.clone(),
        session_id: scene.original.session.clone(),
        connection_id: scene.connection.connection_id.clone(),
        expected_revision: Some(5),
        by_participant: None,
        payload,
    });
    request
}

fn grant(
    s: &Scene,
    request: &PeerAuthorityRequest,
) -> crate::Result<Option<crate::PeerAuthorityGuard>> {
    s.f.store.admit_session_control_peer(
        request,
        &AuthorityWait::new(std::time::Duration::from_secs(1)),
        None,
    )
}

#[tokio::test]
async fn end_requires_the_confirmed_successor_and_retains_its_physical_reference() {
    let mut s = scene();
    let draft = Move::accepted(&mut s).await;
    let _writer = draft.db.clone();
    let origin = draft.origin.clone();
    assert_eq!(origin.successor_stream_revision(), None);
    let signed = request(&s, Command::End);
    assert!(grant(&s, &signed).unwrap().is_none());
    origin
        .confirm_runtime_successor(draft.commit().await)
        .unwrap();
    let mut other = signed.clone();
    other.device.id = "foreign".into();
    assert!(grant(&s, &other).is_err());
    let mut other = signed.clone();
    other.credentials[0] = s.original.target.as_ref().unwrap().controller.clone();
    assert!(grant(&s, &other).is_err());
    #[cfg(feature = "test-support")]
    {
        let _held = s.f.store.connection().unwrap();
        s.f.store
            .with_conversation_readers_held_for_test(|| {
                let proof = grant(&s, &signed).unwrap().unwrap();
                let control = s.f.store.prepare_session_control(&proof).unwrap();
                assert!(Arc::ptr_eq(control.origin(), &origin));
                assert!(control.revision_matches());
                drop(proof);
                assert!(grant(&s, &other).is_err());
            })
            .unwrap();
    }
    let proof = grant(&s, &signed).unwrap().unwrap();
    let control = s.f.store.prepare_session_control(&proof).unwrap();
    assert!(Arc::ptr_eq(control.origin(), &origin));
    assert!(control.revision_matches());
    let expected = crate::ControlOrigin {
        record_id: s.original.record.clone(),
        connection_id: s.connection.connection_id.clone(),
        generation: 2,
        revision: 2,
        device_id: s.request.device.id.clone(),
        endpoint_id: s.connection.endpoint_id.clone(),
        participant_id: s.original.participant.clone(),
        membership_epoch: s.original.epoch,
        predecessor: Some(s.original.source.clone()),
    };
    assert_eq!(control.reference().unwrap(), expected);
    assert!(control.audience().control_memberships().is_none());
    let mut slot = control.reserve(&s.f.store, &proof).unwrap();
    let issued = Attempt::begin(&_writer, &control).await;
    assert_eq!(origin.successor_stream_revision(), Some(5));
    origin.retire_runtime_successor();
    assert_eq!(origin.successor_stream_revision(), None);
    assert!(issued.dispatch(&mut slot, &control).is_err());
    assert!(control.check(&s.f.store, &proof).is_err());
    assert_eq!(control.reference().unwrap(), expected);
    drop(proof);
    assert!(grant(&s, &signed).unwrap().is_none());
}

#[tokio::test]
async fn subscriptions_use_the_moved_peer_epoch_and_connection_generation() {
    let mut s = scene();
    let draft = Move::accepted(&mut s).await;
    let _writer = draft.db.clone();
    let origin = draft.origin.clone();
    origin
        .confirm_runtime_successor(draft.commit().await)
        .unwrap();
    for command in [Command::Subscribe, Command::Unsubscribe] {
        let signed = request(&s, command);
        let proof = grant(&s, &signed).unwrap().unwrap();
        let store = &s.f.store;
        let control = store.prepare_session_control(&proof).unwrap();
        let digest = crate::transitions::digest(&serde_json::to_value(control.intent()).unwrap())
            .unwrap()
            .0;
        assert_eq!(hex::encode(control.audience().request_digest()), digest);
        assert!(control
            .audience()
            .control_memberships()
            .unwrap()
            .contains(&(s.original.participant.clone(), s.original.epoch)));
        assert_eq!(control.reference().unwrap().generation, 2);
        {
            let _held = store.connection().unwrap();
            control
                .validate_selection_sources(store, &proof, None, &["audio".into()])
                .unwrap();
            let (receiver, peers) = control.selection_reads(store, &proof, None).unwrap();
            assert!(receiver.current());
            assert!(
                peers.is_empty(),
                "no unrelated legacy receiver can supply a Session grant"
            );
        }
        let mut slot = control.reserve(store, &proof).unwrap();
        let issued = Attempt::begin(&_writer, &control).await;
        issued.dispatch(&mut slot, &control).unwrap();
        let mut observed = SelectionObservation {
            command_type: command,
            connection_id: s.connection.connection_id.clone(),
            connection_generation: 1,
            expected_revision: 5,
            stream_revision: if command == Command::Unsubscribe {
                6
            } else {
                5
            },
            resources_changed: false,
            stream_bindings: None,
        };
        observed.connection_generation = 2;
        let (row, mut receipt) = issued.finish(&observed, false).await;
        let mut altered = row.clone();
        observed.connection_generation = 1;
        altered.outcome = Some(serde_json::to_vec(&observed).unwrap());
        assert!(slot.publish(&control, &mut receipt, &altered).is_err());
        assert_eq!(origin.successor_stream_revision(), Some(5));
        slot.publish(&control, &mut receipt, &row).unwrap();
        assert!(slot.publish(&control, &mut receipt, &row).is_err());
    }
    let end = grant(&s, &request(&s, Command::End)).unwrap().unwrap();
    let stale = s.f.store.prepare_session_control(&end).unwrap();
    assert!(!stale.revision_matches());
    assert_eq!(stale.stream_revision(), 6);
    assert_eq!(origin.successor_stream_revision(), Some(6));
}

/// The server refreshes a listener's subscription by itself when a publisher
/// changes. A device that joined by a move keeps that after its own subscribe.
#[tokio::test]
async fn automatic_refresh_continues_on_a_device_that_joined_by_a_move() {
    let mut s = scene();
    let draft = Move::accepted(&mut s).await;
    let writer = draft.db.clone();
    let origin = draft.origin.clone();
    origin
        .confirm_runtime_successor(draft.commit().await)
        .unwrap();
    let store = &s.f.store;
    assert!(
        store.try_native_reconciliation_read(&origin).is_err(),
        "a refresh needs an explicit subscription to continue"
    );
    let proof = grant(&s, &request(&s, Command::Subscribe))
        .unwrap()
        .unwrap();
    let control = store.prepare_session_control(&proof).unwrap();
    let mut slot = control.reserve(store, &proof).unwrap();
    let issued = Attempt::begin(&writer, &control).await;
    issued.dispatch(&mut slot, &control).unwrap();
    let observed = SelectionObservation {
        command_type: Command::Subscribe,
        connection_id: s.connection.connection_id.clone(),
        connection_generation: 2,
        expected_revision: 5,
        stream_revision: 5,
        resources_changed: false,
        stream_bindings: None,
    };
    let (row, mut receipt) = issued.finish(&observed, false).await;
    slot.publish(&control, &mut receipt, &row).unwrap();
    drop((slot, proof));

    let source = store.try_native_reconciliation_read(&origin).unwrap();
    assert_eq!(source.stream_revision(), 5);
    store
        .prepare_session_reconciliation(
            &origin,
            &source,
            "refresh-after-move",
            json!({"streams":[],"sources":[],"resources_changed":true}),
        )
        .unwrap();
    origin.retire_runtime_successor();
    assert!(store.try_native_reconciliation_read(&origin).is_err());
}

#[tokio::test]
async fn readmission_of_the_same_publisher_cannot_reuse_the_original_selection_ceiling() {
    use connect_protocol::membership::{MembershipAction, MembershipRequest};
    let mut s = scene();
    let draft = Move::accepted(&mut s).await;
    let _writer = draft.db.clone();
    let origin = draft.origin.clone();
    origin
        .confirm_runtime_successor(draft.commit().await)
        .unwrap();
    let signed = request(&s, Command::Subscribe);
    let store = &s.f.store;
    let before = || store.membership_snapshot(&s.f.admin, &s.f.cid).unwrap();
    let subject = || {
        before()
            .participants
            .into_iter()
            .find(|m| m.participant_id == s.f.pids[1])
            .unwrap()
    };
    let publisher = subject();
    {
        let proof = grant(&s, &signed).unwrap().unwrap();
        let selection = store.prepare_session_control(&proof).unwrap();
        assert!(selection
            .audience()
            .control_memberships()
            .unwrap()
            .contains(&(publisher.participant_id.clone(), publisher.membership_epoch)));
    }
    // The Session owner drops the withdrawn appearance. It keeps the original
    // epoch as history, and the later membership never rejoins by itself.
    let mut roster = s.roster();
    for (operation_id, change) in [
        (
            "withdraw-before-selection",
            MembershipAction::Remove {
                participant_id: publisher.participant_id.clone(),
                reason: None,
            },
        ),
        (
            "readmit-before-selection",
            MembershipAction::Add {
                identity_id: publisher.identity_id.clone(),
                kind: publisher.kind.clone(),
                role: publisher.role.clone(),
            },
        ),
    ] {
        store
            .execute_membership(
                &s.f.admin,
                MembershipRequest {
                    operation_id: operation_id.into(),
                    conversation_id: s.f.cid.clone(),
                    expected_revision: before().revision,
                    change,
                },
            )
            .unwrap();
    }
    let fresh = subject();
    assert_eq!(fresh.membership_epoch, publisher.membership_epoch + 1);
    assert_eq!(fresh.identity_id, publisher.identity_id);
    let gone = roster
        .members
        .iter_mut()
        .find(|m| m.member.participant_id == publisher.participant_id)
        .unwrap();
    assert_eq!(gone.member.membership_epoch, publisher.membership_epoch);
    gone.member.active = false;
    gone.state = "removed".into();
    roster.conversation_revision = before().revision;
    roster.session.revision += 1;
    roster.session.topology_revision += 1;
    store.publish_runtime_roster(roster).unwrap();
    assert_eq!(origin.runtime_successor_current(), Some(true));
    assert!(matches!(grant(&s,&signed),Err(e) if e.code=="forbidden"));
    // The original receiver still owns its physical connection. An End
    // addresses its own attachment and cannot reinstate the publisher.
    let proof = grant(&s, &request(&s, Command::End)).unwrap().unwrap();
    assert!(store.prepare_session_control(&proof).is_ok());
}

#[tokio::test]
async fn the_device_signal_must_belong_to_this_exact_control_before_dispatch() {
    let mut s = scene();
    let draft = Move::accepted(&mut s).await;
    let writer = draft.db.clone();
    let origin = draft.origin.clone();
    origin
        .confirm_runtime_successor(draft.commit().await)
        .unwrap();
    let first = request(&s, Command::End);
    let store = &s.f.store;
    let proof = grant(&s, &first).unwrap().unwrap();
    let plan = store.prepare_session_control(&proof).unwrap();
    let issued = Attempt::begin(&writer, &plan).await;
    let mut changed = first.clone();
    let PeerCommand::NativeStream(input) = &mut changed.command else {
        unreachable!()
    };
    input.payload["reason"] = json!("different");
    let other_proof = grant(&s, &changed).unwrap().unwrap();
    let other = store.prepare_session_control(&other_proof).unwrap();
    assert_eq!(other.reference().unwrap(), plan.reference().unwrap());
    assert_eq!(other.intent().operation_id, plan.intent().operation_id);
    assert_ne!(
        other.audience().request_digest(),
        plan.audience().request_digest()
    );
    let mut slot = other.reserve(store, &other_proof).unwrap();
    assert!(
        issued.dispatch(&mut slot, &other).is_err(),
        "A fresh signed End with different intent borrowed another committed device begin"
    );
    drop(slot);
    let mut actual = plan.reserve(store, &proof).unwrap();
    issued.dispatch(&mut actual, &plan).unwrap();
}

#[tokio::test]
async fn a_cancelled_device_attempt_cannot_dispatch_late_even_with_the_original_grant() {
    let mut s = scene();
    let draft = Move::accepted(&mut s).await;
    let writer = draft.db.clone();
    let origin = draft.origin.clone();
    origin
        .confirm_runtime_successor(draft.commit().await)
        .unwrap();
    let end = request(&s, Command::End);
    let store = &s.f.store;
    let grant = grant(&s, &end).unwrap().unwrap();
    let plan = store.prepare_session_control(&grant).unwrap();
    let mut slot = plan.reserve(store, &grant).unwrap();
    let issued = Attempt::begin(&writer, &plan).await;
    issued.refuse_before_dispatch().await;
    plan.check(store, &grant).unwrap();
    assert!(
        issued.dispatch(&mut slot, &plan).is_err(),
        "a cancelled End still owned the physical dispatch"
    );
}
