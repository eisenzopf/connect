//! Real credential, Device, signing key, endpoint and audience. The operation
//! lives only in the runtime. No legacy operation may be needed or created.
use super::*;

fn wait() -> AuthorityWait {
    AuthorityWait::new(Duration::from_secs(1))
}

fn unloaded() -> (Fixture, RuntimeReplacement) {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["connection.replace".into(), "operation.cancel".into()]);
    let f = Fixture::with_scope(600, scope);
    f.store
        .record_identity_durable_keys(&f.identity, 1, 2)
        .unwrap();
    let (cid, sid, peer) = super::session_decisions::invitation(&f, "retained");
    let member =
        crate::audience::member(&f.store.connection().unwrap(), &f.identity, &cid, true).unwrap();
    let original = RuntimeReplacement {
        tenant: f.store.credential_metadata(&f.user).unwrap().tenant_id,
        owner: f.identity.clone(),
        durable_keys: (1, 2),
        operation: "move".into(),
        record: "original".into(),
        conversation: cid,
        session: sid,
        source: "laptop".into(),
        retained: "peer".into(),
        candidate: None,
        participant: member.participant_id,
        epoch: member.membership_epoch,
        initiator: f.identity.clone(),
        retained_owner: peer,
        target: None,
    };
    (f, original)
}

fn setup() -> (Fixture, RuntimeReplacement) {
    let (f, original) = unloaded();
    f.store.load_runtime_memberships().unwrap();
    (f, original)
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

mod membership;

mod replay;
