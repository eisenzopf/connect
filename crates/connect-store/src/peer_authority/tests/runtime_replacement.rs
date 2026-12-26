//! Real credential, Device, signing key, endpoint and audience. The operation
//! lives only in the runtime. No legacy operation may be needed or created.
use super::*;

fn wait() -> AuthorityWait {
    AuthorityWait::new(Duration::from_secs(1))
}

/// The owned Store assigns principals on admission. Construct the
/// replacement only after both live identities are bound.
fn unloaded() -> (Fixture, RuntimeReplacement) {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.extend([
        "connection.replace".into(),
        "operation.cancel".into(),
        "stream.subscribe".into(),
    ]);
    let f = Fixture::with_scope(600, scope);
    let original = original_for(&f, "retained");
    (f, original)
}

fn original_for(f: &Fixture, logical: &str) -> RuntimeReplacement {
    let peer = f.store.create_identity(logical).unwrap().id;
    let Outcome::Conversation(room) = f
        .store
        .execute(
            &f.user,
            &Operation::Create {
                request_id: format!("create-{logical}"),
                request: connect_protocol::conversations::CreateRequest::persistent(vec![
                    peer.clone()
                ]),
            },
        )
        .unwrap()
    else {
        panic!("expected a Conversation");
    };
    let member =
        crate::audience::member(&f.store.connection().unwrap(), &f.identity, &room.id, true)
            .unwrap();
    let actor = f.store.credential_metadata(&f.user).unwrap();
    let durable_keys = f
        .store
        .identity_durable_keys(&f.identity)
        .unwrap()
        .keys
        .unwrap();
    assert_eq!(actor.actor.identity_id, f.identity);
    assert_eq!(actor.durable_keys, Some(durable_keys));
    assert_ne!(
        Some(durable_keys),
        f.store.identity_durable_keys(&peer).unwrap().keys
    );
    RuntimeReplacement {
        tenant: actor.tenant_id,
        owner: f.identity.clone(),
        durable_keys,
        operation: "move".into(),
        record: "original".into(),
        conversation: room.id,
        session: format!("session-{logical}"),
        source: "laptop".into(),
        retained: "peer".into(),
        candidate: None,
        participant: member.participant_id,
        epoch: member.membership_epoch,
        initiator: f.identity.clone(),
        retained_owner: peer,
        target: None,
    }
}

pub(super) fn setup() -> (Fixture, RuntimeReplacement) {
    let (f, original) = unloaded();
    f.store.load_runtime_memberships().unwrap();
    f.store
        .publish_runtime_roster(roster(&f, &original, 1))
        .unwrap();
    (f, original)
}

pub(super) fn roster(
    f: &Fixture,
    original: &RuntimeReplacement,
    revision: u64,
) -> crate::RuntimeRoster {
    // The signed target needs the Session owner's published appearance.
    // An invitation would require a service host and proves no acceptance.
    let room = f
        .store
        .membership_snapshot(&f.user, &original.conversation)
        .unwrap();
    assert_eq!(room.participants.len(), 2);
    let audio = serde_json::json!({"audio": ["opus"]});
    crate::RuntimeRoster {
        closed: false,
        codec_policy: None,
        record_retention: None,
        terminal_reason_code: None,
        record_connections: Vec::new(),
        counterpart_identity: original.retained_owner.clone(),
        session: connect_protocol::session_control::SessionView {
            id: original.session.clone(),
            conversation_id: original.conversation.clone(),
            state: "active".into(),
            media: vec!["audio".into()],
            intent: None,
            capabilities_offer: Some(audio.clone()),
            codec_preferences: Vec::new(),
            is_main: true,
            revision,
            topology_revision: revision,
            created_at: 1,
            updated_at: i64::try_from(revision).unwrap(),
            ended_reason: None,
        },
        reconnect_deadline: None,
        initiator_identity: original.initiator.clone(),
        conversation_k: f
            .store
            .conversation_key(&original.conversation)
            .unwrap()
            .unwrap(),
        conversation_revision: room.revision,
        tenant: original.tenant.clone(),
        members: room
            .participants
            .into_iter()
            .map(|member| crate::RuntimeRosterMember {
                invitation: None,
                role: member.role.clone(),
                member,
                state: "present".into(),
                accepted: Some(audio.clone()),
            })
            .collect(),
    }
}

fn actor_member<'a>(
    roster: &'a mut crate::RuntimeRoster,
    original: &RuntimeReplacement,
) -> &'a mut crate::RuntimeRosterMember {
    roster
        .members
        .iter_mut()
        .find(|m| m.member.participant_id == original.participant)
        .unwrap()
}

fn claim(original: &RuntimeReplacement, cancel: bool) -> PeerOperationClaim {
    PeerOperationClaim {
        action: if cancel {
            OperationAction::Cancel {
                operation_id: "decision".into(),
                target_operation_id: "move".into(),
                reason: None,
            }
        } else {
            OperationAction::Get {
                operation_id: "move".into(),
            }
        },
        conversation_id: Some(original.conversation.clone()),
        session_id: Some(original.session.clone()),
        connection_id: Some(original.source.clone()),
    }
}

fn assert_no_legacy(f: &Fixture) {
    let count: i64 = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM operations WHERE operation_id IN ('move','decision')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn signed_and_http_replacement_operations_hold_the_exact_original_until_reply() {
    let (f, original) = setup();
    assert_no_legacy(&f);
    for cancel in [false, true] {
        let claim = claim(&original, cancel);
        let mut request = f.request.clone();
        request.command = PeerCommand::Operation(claim.clone());
        assert!(f.admit(&request).is_err());
        // Neither route may consult the shared command SQL connection.
        let _held = f.store.connection().unwrap();
        let guard = f
            .store
            .admit_runtime_peer(&request, &wait(), &original)
            .unwrap();
        assert!(guard.current());
        assert!(guard.runtime_session_witness().is_none());
        assert_eq!(guard.replacement_record(), Some("original"));
        assert_eq!(guard.key_id(), "key");
        assert!(f
            .store
            .try_acquire_authority(&[
                AuthorityScope::connection("peer", AuthorityMode::Write).unwrap()
            ])
            .is_err());
        drop(guard);
        let http = f
            .store
            .admit_runtime_operation(&f.user, crate::now() + 60, &claim, &original, &wait())
            .unwrap();
        assert!(http.current());
        assert_eq!(http.replacement_record(), "original");
        assert!(f
            .store
            .try_acquire_authority(&[AuthorityScope::identity(
                &original.retained_owner,
                AuthorityMode::Write
            )
            .unwrap()])
            .is_err());
        drop(http);
        assert!(f
            .store
            .admit_runtime_operation(&f.user, crate::now(), &claim, &original, &wait())
            .is_err());
    }
    assert_no_legacy(&f);
}

#[test]
fn status_read_survives_its_cut_and_grace_but_never_an_epoch_change() {
    let (f, original) = setup();
    let mut request = f.request.clone();
    request.command = PeerCommand::Operation(claim(&original, false));
    let mut cut = roster(&f, &original, 2);
    cut.reconnect_deadline = Some(crate::now() + 20);
    let reconnected = roster(&f, &original, 2);
    let mut replaced = roster(&f, &original, 3);
    actor_member(&mut replaced, &original)
        .member
        .membership_epoch += 1;
    let later = roster(&f, &original, 4);
    let peer = f
        .store
        .admit_runtime_peer(&request, &wait(), &original)
        .unwrap();
    let bearer = f
        .store
        .admit_runtime_operation(
            &f.user,
            crate::now() + 60,
            &claim(&original, false),
            &original,
            &wait(),
        )
        .unwrap();
    for published in [cut, reconnected] {
        f.store.publish_runtime_roster(published).unwrap();
        assert!(peer.current() && bearer.current());
    }
    f.store.publish_runtime_roster(replaced).unwrap();
    assert!(!peer.current() && !bearer.current());
    f.store.publish_runtime_roster(later).unwrap();
    assert!(!peer.current() && !bearer.current());
}

#[test]
fn status_read_does_not_preserve_cancellation_or_cross_a_skipped_revision() {
    let (f, original) = setup();
    let cut = roster(&f, &original, 2);
    let later = roster(&f, &original, 4);
    let read = |cancel| {
        f.store
            .admit_runtime_operation(
                &f.user,
                crate::now() + 60,
                &claim(&original, cancel),
                &original,
                &wait(),
            )
            .unwrap()
    };
    let cancel = read(true);
    f.store.publish_runtime_roster(cut).unwrap();
    assert!(!cancel.current());
    drop(cancel);
    let status = read(false);
    f.store.publish_runtime_roster(later).unwrap();
    assert!(!status.current());
}

#[test]
fn held_operation_membership_proves_the_same_http_credential_without_sql() {
    let (f, original) = setup();
    let (foreign, _) = setup();
    for cancel in [false, true] {
        let guard = f
            .store
            .admit_runtime_operation(
                &f.user,
                crate::now() + 60,
                &claim(&original, cancel),
                &original,
                &wait(),
            )
            .unwrap();
        let _held = f.store.connection().unwrap();
        let metadata = guard.held_credential(&f.store).unwrap().unwrap();
        assert_eq!(metadata.actor.credential_id, f.user);
        assert_eq!(metadata.actor.identity_id, original.owner);
        assert_eq!(metadata.durable_keys, Some(original.durable_keys));
        assert_eq!(
            guard.held_credential(&foreign.store).err().unwrap().code,
            "forbidden"
        );
        assert!(f
            .store
            .try_acquire_authority(&[AuthorityScope::identity(
                &original.owner,
                AuthorityMode::Write
            )
            .unwrap(),])
            .is_err());
    }
}

#[cfg(feature = "test-support")]
#[test]
fn installed_replacement_reads_hold_the_exact_grant_without_borrowing_the_writer() {
    let (f, original) = unloaded();
    assert!(f.store.has_session_journal());
    f.store.load_runtime_memberships().unwrap();
    f.store
        .publish_runtime_roster(roster(&f, &original, 1))
        .unwrap();
    let admin = f.store.revalidate(&f.admin).unwrap();
    let rights = f.store.revalidate(&f.user).unwrap().scope.operations;
    let read = |cancel| {
        f.store.admit_runtime_operation(
            &f.user,
            crate::now() + 60,
            &claim(&original, cancel),
            &original,
            &wait(),
        )
    };
    let command = connect_protocol::transitions::TransitionCommand {
        operation_id: original.operation.clone(),
        conversation_id: original.conversation.clone(),
        session_id: original.session.clone(),
        connection_id: Some(original.source.clone()),
        expected_revision: 4,
        intent: connect_protocol::transitions::TransitionIntent::Replace {
            retained_connid: original.retained.clone(),
            endpoint_id: Some("endpoint".into()),
            candidate_connid: None,
            video: None,
        },
        payload_extensions: Default::default(),
    };
    let retry = |original: &RuntimeReplacement| {
        let mut request = f.request.clone();
        request.command = PeerCommand::Transition(command.clone());
        f.store
            .admit_runtime_replay_peer(&request, &wait(), original)
    };
    let check = || {
        let _occupied = f.store.connection().unwrap();
        let meta = f
            .store
            .runtime_credential_metadata(&f.user, &wait())
            .unwrap();
        assert_eq!(meta.actor.identity_id, original.owner);
        assert_eq!(
            f.store
                .credential_metadata(&f.user)
                .unwrap()
                .actor
                .identity_id,
            original.owner
        );
        let proof = retry(&original).unwrap();
        assert_eq!(
            proof.controller_record(&f.user, &command).unwrap(),
            Some(original.record.as_str())
        );
        let lost = proof.runtime_controller_witness().unwrap();
        drop(proof);
        let replay = f
            .store
            .admit_runtime_replay(&f.user, crate::now() + 60, &command, &original, &wait())
            .unwrap();
        assert_eq!(replay.replacement_record(), original.record);
        drop(replay);
        for cancel in [false, true] {
            let mut request = f.request.clone();
            request.command = PeerCommand::Operation(claim(&original, cancel));
            let signed = f
                .store
                .admit_runtime_peer(&request, &wait(), &original)
                .unwrap();
            assert!(signed.current());
            assert_eq!(signed.replacement_record(), Some(original.record.as_str()));
            drop(signed);
            let held = read(cancel).unwrap();
            assert_eq!(
                held.held_credential(&f.store)
                    .unwrap()
                    .unwrap()
                    .actor
                    .credential_id,
                f.user
            );
            assert!((held.commit_guard())());
        }
        lost
    };
    let old = f
        .store
        .with_conversation_readers_held_for_test(check)
        .unwrap();
    f.store
        .set_credential_operations_for_test(&admin, &f.identity, &f.user, &["operation.get".into()])
        .unwrap();
    assert!(!old.current());
    assert_eq!(retry(&original).err().unwrap().code, "forbidden");
    assert_eq!(read(false).err().unwrap().code, "forbidden");
    assert_eq!(read(true).err().unwrap().code, "forbidden");
    f.store
        .set_credential_operations_for_test(&admin, &f.identity, &f.user, &rights)
        .unwrap();
    f.store
        .with_conversation_readers_held_for_test(check)
        .unwrap();
    assert!(
        !old.current(),
        "restoring permission cannot revive an old witness"
    );
    f.store.revoke(&admin, &f.user).unwrap();
    assert!(retry(&original).is_err());
    assert!(read(false).is_err());
    assert!(read(true).is_err());
}

#[test]
fn stale_epoch_wrong_resources_different_owner_and_absent_permissions_never_authorize() {
    let (f, mut original) = setup();
    let get = claim(&original, false);
    let http = |original: &RuntimeReplacement, id: &str, claim: &PeerOperationClaim| {
        f.store
            .admit_runtime_operation(id, crate::now() + 60, claim, original, &wait())
    };
    for index in 0..5 {
        let mut wrong = get.clone();
        match index {
            0 => wrong.connection_id = Some(original.retained.clone()),
            1 => wrong.session_id = Some("other".into()),
            2 => wrong.conversation_id = Some(f.cid.clone()),
            3 => {
                wrong.action = OperationAction::Get {
                    operation_id: "decision".into(),
                }
            }
            _ => {
                wrong.action = OperationAction::Cancel {
                    operation_id: "move".into(),
                    target_operation_id: "move".into(),
                    reason: None,
                }
            }
        }
        let mut request = f.request.clone();
        request.command = PeerCommand::Operation(wrong.clone());
        assert!(f
            .store
            .admit_runtime_peer(&request, &wait(), &original)
            .is_err());
        assert!(http(&original, &f.user, &wrong).is_err());
    }
    let mut scope = Scope::communications(vec![original.retained_owner.clone()]);
    scope.operations.push("connection.replace".into());
    let issue = |scope| {
        f.store
            .issue(&f.identity, scope, crate::now() + 300)
            .unwrap()
            .id
    };
    let reader = issue(scope.clone());
    assert!(http(&original, &reader, &get).unwrap().current());
    assert!(http(&original, &reader, &claim(&original, true)).is_err());
    scope.recipients = vec![f.identity.clone()];
    assert!(http(&original, &issue(scope), &get).is_err());
    assert!(http(
        &original,
        &issue(Scope::communications(vec!["*".into()])),
        &get
    )
    .is_err());
    original.epoch += 1;
    assert!(http(&original, &f.user, &get).is_err());
    original.epoch -= 1;
    original.durable_keys.1 += 1;
    assert!(http(&original, &f.user, &get).is_err());
    original.durable_keys.1 -= 1;
    original.owner = original.retained_owner.clone();
    assert!(http(&original, &f.user, &get).is_err());
    assert_no_legacy(&f);
}

#[test]
fn current_action_and_owner_retirement_apply_to_both_transports() {
    let (f, original) = setup();
    let mut request = f.request.clone();
    let get = claim(&original, false);
    request.command = PeerCommand::Operation(get.clone());
    let signed = || f.store.admit_runtime_peer(&request, &wait(), &original);
    let http = || {
        f.store
            .admit_runtime_operation(&f.user, crate::now() + 60, &get, &original, &wait())
    };
    let admin = f.store.revalidate(&f.admin).unwrap();
    let update = |operations: &[String]| {
        f.store
            .set_credential_operations_for_test(&admin, &f.identity, &f.user, operations)
            .unwrap()
    };
    assert!(signed().unwrap().current());
    assert!(http().unwrap().current());
    update(&["connection.replace".into()]);
    assert!(signed().is_err());
    assert!(http().is_err());
    update(&["operation.get".into()]);
    assert!(signed().is_err());
    assert!(http().is_err());
    update(&["operation.get".into(), "connection.replace".into()]);
    let peer = signed().unwrap();
    let bearer = http().unwrap();
    assert!(peer.current() && bearer.current());
    f.store.require_runtime_owner().unwrap().retire();
    assert!(!peer.current() && !bearer.current());
}

#[path = "runtime_replacement_target.rs"]
mod target;

mod lifecycle_reads;
mod membership;

mod publication_gap;

mod publication_controls;

mod replay;

#[test]
fn installed_missing_grant_denies_both_replacement_reads_without_the_sql_connection() {
    let (f, original) = setup();
    assert!(f.store.has_session_journal());
    let held = f.store.connection().unwrap();
    // Simulate the committed withdrawal while a prior ordinary credential
    // still exists. The directory alone decides this generation.
    crate::identity::direct::Directory::retire(&held, &f.user).unwrap();
    for credential in [f.user.as_str(), "missing-grant"] {
        let refusal = f
            .store
            .runtime_credential_metadata(credential, &wait())
            .err()
            .unwrap();
        assert_eq!(refusal.code, "unauthorized");
        let refusal = f
            .store
            .admit_runtime_operation(
                credential,
                crate::now() + 60,
                &claim(&original, false),
                &original,
                &wait(),
            )
            .err()
            .unwrap();
        assert_eq!(refusal.code, "unauthorized");
        let refusal = crate::peer_credentials::credential_metadata(&held, credential)
            .err()
            .unwrap();
        assert_eq!(refusal.code, "unauthorized");
    }
}
