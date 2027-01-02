use super::*;
use connect_protocol::session_control::{Action, Request};
use serde_json::json;
fn request(f: &Fixture) -> Request {
    let target = f.store.create_identity("session-target").unwrap().id;
    let Outcome::Conversation(room) = f
        .store
        .execute(
            &f.user,
            &Operation::Create {
                request_id: "session-room".into(),
                request: connect_protocol::conversations::CreateRequest::persistent(vec![
                    target.clone()
                ]),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    let members = f
        .store
        .membership_snapshot(&f.user, &room.id)
        .unwrap()
        .participants;
    Request {
        operation_id: "session-invite".into(),
        conversation_id: room.id,
        session_id: "protected-session".into(),
        by_participant: Some(
            members
                .iter()
                .find(|m| m.identity_id == f.identity)
                .unwrap()
                .participant_id
                .clone(),
        ),
        expected_revision: None,
        action: Action::Invite {
            participants: vec![members
                .iter()
                .find(|m| m.identity_id == target)
                .unwrap()
                .participant_id
                .clone()],
            medium: "voice".into(),
            intent: "call".into(),
            capabilities: json!({"audio":["opus"]}),
        },
    }
}
fn installed() -> (Fixture, Request, Arc<connect_durable::Durable>) {
    let f = Fixture::new(600);
    let command = request(&f);
    let members = f
        .store
        .membership_snapshot(&f.user, &command.conversation_id)
        .unwrap()
        .participants;
    let ids = members
        .iter()
        .map(|m| m.identity_id.as_str())
        .collect::<Vec<_>>();
    let writer = crate::artifacts::bind_test_writer(&f.store, &ids);
    (f, command, writer)
}

#[test]
fn session_control_requires_exact_current_owned_peer_proof_and_replays_one_receipt() {
    let (f, command, _writer) = installed();
    let before = recorded(&f.store.connection().unwrap());
    let mut admission = f.request.clone();
    admission.command = PeerCommand::Binding;
    let binding = f.admit(&admission).unwrap();
    let check = |request: &Request, proof: &PeerAuthorityGuard| {
        f.store.admit_runtime_session(&f.user, request, Some(proof))
    };
    assert!(check(&command, &binding).is_err());
    drop(binding);
    admission.command = PeerCommand::SessionControl(command.clone());
    let proof = f.admit(&admission).unwrap();
    let first = check(&command, &proof).unwrap();
    assert!(first.current());
    let replay = check(&command, &proof).unwrap();
    assert_eq!(first.member, replay.member);
    assert_eq!(first.member.identity_id, f.identity);
    assert_eq!(first.member.membership_epoch, 1);
    assert!(first.member.active);
    let mut changed = command.clone();
    if let Action::Invite { intent, .. } = &mut changed.action {
        *intent = "changed".into()
    }
    assert!(check(&changed, &proof).is_err());
    assert!(f
        .store
        .admit_runtime_session(&f.admin, &command, Some(&proof))
        .is_err());
    let foreign = Fixture::new(600);
    assert!(foreign
        .store
        .admit_runtime_session(&foreign.user, &command, Some(&proof))
        .is_err());
    // The admission is not a committed decision. Its journal, replay,
    // projection and exact delivery are exercised by membership_journal.
    assert_eq!(recorded(&f.store.connection().unwrap()), before);
}

#[test]
fn session_control_source_expiring_behind_sql_cannot_create_presence_audience_or_receipt() {
    let (f, command, _writer) = installed();
    let mut signed = f.request.clone();
    signed.command = PeerCommand::SessionControl(command.clone());
    let mut proof = f.admit(&signed).unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert!(proof.limit_expiry(crate::now()).is_err());
    assert!(f
        .store
        .admit_runtime_session(&f.user, &command, Some(&proof))
        .is_err());
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
}

#[test]
fn identity_invitation_peer_proof_seals_original_reference_and_current_projection() {
    let (f, mut command, _writer) = installed();
    let members = f
        .store
        .membership_snapshot(&f.user, &command.conversation_id)
        .unwrap()
        .participants;
    let target = members
        .iter()
        .find(|m| m.identity_id != f.identity)
        .unwrap();
    let by_pid = command.clone();
    if let Action::Invite { participants, .. } = &mut command.action {
        participants[0] = target.identity_id.clone();
    }
    let mut signed = f.request.clone();
    signed.command = PeerCommand::SessionControl(command.clone());
    let proof = f.admit(&signed).unwrap();
    let admitted = f
        .store
        .admit_runtime_session(&f.user, &command, Some(&proof))
        .unwrap();
    let resolved = admitted.resolve(&target.identity_id).unwrap();
    assert_eq!(resolved.member.participant_id, target.participant_id);
    assert_eq!(resolved.member.membership_epoch, target.membership_epoch);
    assert!(f
        .store
        .admit_runtime_session(&f.user, &by_pid, Some(&proof))
        .is_err());
}

/// The Session owner refuses the repeat as `invalid-request`. Admission must
/// let it get there only for a caller who may invite everyone named.
#[test]
fn a_repeated_invitee_passes_signed_admission_only_with_authority_over_every_name() {
    let (f, mut command, _writer) = installed();
    let members = f
        .store
        .membership_snapshot(&f.user, &command.conversation_id)
        .unwrap()
        .participants;
    let own = members
        .iter()
        .find(|m| m.identity_id == f.identity)
        .unwrap();
    let target = members
        .iter()
        .find(|m| m.identity_id != f.identity)
        .unwrap();
    let twice = [target.identity_id.clone(), target.participant_id.clone()];
    let name = |command: &mut Request, names: &[String]| {
        if let Action::Invite { participants, .. } = &mut command.action {
            *participants = names.to_vec();
        }
        command.normalize().unwrap();
    };
    name(&mut command, &twice);
    let mut signed = f.request.clone();
    signed.command = PeerCommand::SessionControl(command.clone());
    let proof = f.admit(&signed).unwrap();
    let admitted = f
        .store
        .admit_runtime_session(&f.user, &command, Some(&proof))
        .unwrap();
    assert_eq!(admitted.resolved_request(&command).unwrap(), command);
    drop((admitted, proof));

    let outsider = f.store.create_identity("outsider").unwrap().id;
    for extra in [&own.identity_id, &own.participant_id, &outsider] {
        name(
            &mut command,
            &[twice[0].clone(), twice[1].clone(), extra.clone()],
        );
        signed.command = PeerCommand::SessionControl(command.clone());
        assert!(matches!(f.admit(&signed), Err(e) if e.code == "forbidden"));
    }

    for refused in ["session.invite", "recipient"] {
        let mut scope = Scope::collaboration(vec!["*".into()]);
        if refused == "recipient" {
            scope.recipients = vec![f.identity.clone()];
        } else {
            scope.operations.retain(|held| held != refused);
        }
        let limited = f
            .store
            .issue(&f.identity, scope, crate::now() + 600)
            .unwrap()
            .id;
        name(&mut command, &twice);
        signed.credentials = vec![f.user.clone(), limited];
        signed.command = PeerCommand::SessionControl(command.clone());
        assert!(
            matches!(f.admit(&signed), Err(e) if e.code == "forbidden"),
            "{refused}"
        );
    }
}

#[cfg(feature = "test-support")]
#[test]
fn signed_owner_pilot_rechecks_session_visibility_and_rejects_a_queued_hint_after_key_revocation() {
    let (f, original) = super::runtime_replacement::setup();
    let mut admission = f.request.clone();
    let mut subscribe = subscription(&f, 30);
    subscribe.conversation_id = original.conversation.clone();
    admission.command = PeerCommand::Subscription(subscribe.clone());
    // The signed subscription needs a complete journal boundary. A roster
    // alone cannot provide an ordinary-only cursor over installed facts.
    assert!(matches!(f.admit(&admission), Err(e) if e.code == "unavailable"));
    let _history = f.store.task_media_host_observed_for_test();
    let initial = f.admit(&admission).unwrap();
    let (page, source) = f
        .store
        .start_peer_subscription(&f.user, &subscribe, &initial)
        .unwrap();
    assert!(page.snapshot.is_some());
    let source = source.unwrap();
    assert_eq!(
        source.pilot_membership().unwrap().0,
        original.participant.as_str()
    );
    f.store
        .check_session_update_member(&source, &original.session, &initial)
        .unwrap();
    assert!(f
        .store
        .check_session_update_member(&source, "other-session", &initial)
        .is_err());
    drop(initial);

    let wait = || AuthorityWait::new(Duration::from_secs(1));
    let writing = f
        .store
        .session_update_authority(&source, &original.session, &wait())
        .unwrap();
    let store = f.store.clone();
    let admin = f.admin.clone();
    let revoke = std::thread::spawn(move || {
        store.execute_provisioning(
            &admin,
            ProvisioningCommand::RevokeSigningKey {
                operation_id: "retire-session-update-reader".into(),
                key_id: "key".into(),
                expected_revision: 0,
            },
        )
    });
    crate::authority_fences::test_wait_for_writer(
        &f.store,
        &AuthorityScope::identity(&f.identity, AuthorityMode::Write).unwrap(),
    );
    assert!(writing.current());
    assert!(!revoke.is_finished());
    drop(writing);
    revoke.join().unwrap().unwrap();
    assert!(
        matches!(f.store.session_update_authority(&source, &original.session, &wait()), Err(e) if e.code == "forbidden")
    );
}

/// A media switch is recorded under its Conversation's Write interval. A
/// signed command that waits for that record gives its own interval up, and
/// neither its grant nor the retained envelope keeps a second hold.
#[test]
fn a_waiting_signed_session_command_lets_the_change_it_waits_for_be_recorded() {
    let (f, command, _writer) = installed();
    let mut signed = f.request.clone();
    signed.command = PeerCommand::SessionControl(command.clone());
    let write = || {
        f.store
            .try_acquire_authority(&[AuthorityScope::conversation(
                &command.conversation_id,
                AuthorityMode::Write,
            )
            .unwrap()])
    };
    let proof = f.admit(&signed).unwrap();
    let admitted = f
        .store
        .admit_runtime_session(&f.user, &command, Some(&proof))
        .unwrap();
    let kept = admitted.clone();
    assert!(write().is_err(), "an admitted command holds its interval");
    admitted.intervals().give_up();
    drop(write().expect("the change it waits for can be recorded"));
    assert!(proof.current() && admitted.current() && kept.current());
    f.store
        .revoke(&f.store.revalidate(&f.admin).unwrap(), &f.user)
        .unwrap();
    assert!(!proof.current() && !admitted.current() && !kept.current());
}
