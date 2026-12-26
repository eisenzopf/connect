//! The submit is built from memory: the caller's binding and the owner's
//! projection of attached connections. A command naming connections the
//! owner does not hold, or holds for another identity, is refused.
use super::*;
use crate::session_runtime::durable_sink::Finish;
use crate::session_runtime::{SessionRuntime, ShadowCarriers};
use connect_protocol::transitions::TransitionCommand;
use connect_session_runtime::{ParticipantId, SessionId, SessionKey, TenantId};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

fn c(s: &str) -> ConnectionId {
    ConnectionId::new(s).unwrap()
}

fn key() -> SessionKey {
    SessionKey {
        tenant: TenantId::new("tnt").unwrap(),
        session: SessionId::new("ses").unwrap(),
    }
}

fn caller() -> Caller {
    Caller {
        credential: "cred".into(),
        binding: None,
        identity: "idn-alice".into(),
        tenant: "tnt".into(),
        may_replace: true,
        may_read_operation: true,
        may_cancel_operation: true,
        may_release: true,
        keys: Some(DurableKeys {
            tenant: 3,
            principal: 5,
        }),
        expires_at: Some(i64::MAX),
    }
}

fn command(source: &str, retained: &str, candidate: Option<&str>) -> TransitionCommand {
    let mut command: TransitionCommand = serde_json::from_value(serde_json::json!({
        "operation_id": "op-1",
        "conversation_id": "cnv",
        "session_id": "ses",
        "connection_id": source,
        "expected_revision": 4,
        "intent": {"type": "connection.replace", "retained_connid": retained,
                   "endpoint_id": if candidate.is_none() { Some("ep-new") } else { None },
                   "candidate_connid": candidate}
    }))
    .expect("command");
    command.normalize().expect("normal");
    command
}

/// alice on `rt-laptop` (public `conn-laptop`), bob on `rt-bob`.
fn owner() -> (Arc<SessionRuntime>, SlotRef, CancellationToken) {
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(4, 64, Arc::new(ShadowCarriers::default()), stop.clone());
    let alice = ParticipantId::new("alice").unwrap();
    let bob = ParticipantId::new("bob").unwrap();
    let slot = owner
        .project_attach(key(), c("rt-laptop"), alice, 1, "cnv", 4)
        .unwrap();
    owner
        .project_attach(key(), c("rt-bob"), bob, 1, "cnv", 4)
        .unwrap();
    owner.project_owner(c("rt-laptop"), "conn-laptop", "idn-alice", slot, "cnv");
    owner.project_owner(c("rt-bob"), "conn-bob", "idn-bob", slot, "cnv");
    for name in ["rt-laptop", "rt-bob"] {
        assert!(owner.project_origin(&c(name), slot, "cnv", 7, "idn-initiator", 1));
    }
    assert_eq!(
        owner.load_conversation("cnv", || panic!("already projected")),
        Some(7)
    );
    (owner, slot, stop)
}

#[tokio::test]
async fn the_submit_maps_public_connections_to_the_owners_attachments() {
    let (owner, slot, stop) = owner();
    let command = command("conn-laptop", "conn-bob", None);
    let admitted = admission(&owner, &caller(), &command).unwrap();
    assert_eq!(admitted.slot, slot);
    let submit = &admitted.submit;
    assert_eq!(submit.old, c("rt-laptop"));
    assert_eq!(submit.participant.as_str(), "alice");
    assert_ne!(submit.new, submit.old);
    assert_eq!(submit.key.owner, "idn-alice");
    assert_eq!(submit.key.operation, "op-1");
    let proof = submit.authority.as_ref().unwrap();
    assert_eq!(proof.initiator_identity, "idn-initiator");
    assert_eq!(proof.actor_participant_id, "alice");
    assert_eq!(proof.actor_epoch, 1);
    assert_eq!(proof.retained_identity, "idn-bob");
    assert_eq!(proof.source_connection_id, "conn-laptop");
    assert_eq!(proof.retained_connection_id, "conn-bob");
    assert_eq!(proof.candidate_connection_id, None);
    assert_eq!(submit.recipients, vec!["idn-alice".to_owned()]);
    assert_eq!(submit.digest, digest(&command).unwrap());
    assert_eq!(submit.digest.len(), 64);
    assert_eq!(admitted.grant.participant_identity, "idn-alice");
    // A retry names the same target.
    assert_eq!(
        admission(&owner, &caller(), &command).unwrap().submit.new,
        submit.new
    );
    stop.cancel();
}

#[tokio::test]
async fn connections_the_owner_does_not_hold_are_refused() {
    let (owner, slot, stop) = owner();
    owner
        .project_attach(
            key(),
            c("rt-tablet"),
            ParticipantId::new("alice").unwrap(),
            1,
            "cnv",
            4,
        )
        .unwrap();
    owner.project_owner(c("rt-tablet"), "conn-tablet", "idn-alice", slot, "cnv");
    for (source, retained) in [
        ("conn-unknown", "conn-bob"),
        ("conn-laptop", "conn-unknown"),
        // Source and retained must be two different participants.
        ("conn-laptop", "conn-tablet"),
    ] {
        let refused = admission(&owner, &caller(), &command(source, retained, None)).unwrap_err();
        assert_eq!(refused.code, "forbidden", "{source}/{retained}");
    }
    // An unprovisioned identity cannot submit.
    let unprovisioned = Caller {
        keys: None,
        ..caller()
    };
    // Refused as forbidden; keys are never provisioned on the request path.
    let refused = admission(
        &owner,
        &unprovisioned,
        &command("conn-laptop", "conn-bob", None),
    )
    .unwrap_err();
    assert_eq!(refused.code, "forbidden");
    stop.cancel();
}

/// Validator 02 finding 2: the conversation a replace's durable record and
/// journal entries are addressed to comes from the Session owner's
/// projection, as the durable keys come from the binding. A request naming
/// another conversation is refused; nothing is interned or looked up.
#[tokio::test]
async fn the_conversation_comes_from_the_owner_and_another_is_refused() {
    let (owner, _slot, stop) = owner();
    let admitted = admission(&owner, &caller(), &command("conn-laptop", "conn-bob", None)).unwrap();
    assert_eq!(admitted.submit.conversation, "cnv");
    assert_eq!(admitted.submit.conversation_k, 7, "the owner's key");
    // A later projection for the same Session keeps the key loaded first.
    assert_eq!(
        owner.load_conversation("cnv", || panic!("duplicate load")),
        Some(7)
    );
    let again = admission(&owner, &caller(), &command("conn-laptop", "conn-bob", None)).unwrap();
    assert_eq!(again.submit.conversation_k, 7);
    let mut elsewhere = command("conn-laptop", "conn-bob", None);
    elsewhere.conversation_id = "cnv-other".into();
    let refused = admission(&owner, &caller(), &elsewhere).unwrap_err();
    assert_eq!(refused.code, "forbidden");
    stop.cancel();
}

#[tokio::test]
async fn moving_another_identitys_connection_is_refused_by_the_grant() {
    let (owner, _slot, stop) = owner();
    assert_eq!(&*owner.attached("conn-bob").unwrap().identity, "idn-bob");
    let denied =
        admission(&owner, &caller(), &command("conn-bob", "conn-laptop", None)).unwrap_err();
    assert_eq!(denied.code, "forbidden");
    stop.cancel();
}

#[test]
fn records_carry_the_state_and_a_cancel_reply_only_says_requested() {
    let view = AcceptView {
        record_id: "rec-1".into(),
        created_at: 10,
        expires_at: Some(20),
        underlying: OperationState::Preparing,
    };
    let named = Named {
        conversation_id: Some("cid".into()),
        session_id: Some("sid".into()),
        connection_id: Some("target-connection".into()),
        ..Named::default()
    };
    let pending = live_record("op-1", &named, &view, &ReplaceStatus::CancelRequested);
    assert_eq!(pending.state, OperationState::Preparing);
    assert!(pending.cancel_requested);
    let reply = cancel_reply("op-cancel", &pending, 11).unwrap();
    assert_eq!(
        reply.result,
        Some(serde_json::json!({
            "disposition": "cancel_requested",
            "target_operation_id": "op-1",
            "state_at_decision": "preparing",
        }))
    );
    assert!(reply.problem.is_none());
    assert_eq!(reply.operation_id, "op-cancel");
    assert_ne!(reply.record_id, pending.record_id);
    assert_eq!(
        reply.record_id,
        decision_id("operation.cancel", "op-cancel", &pending.record_id)
    );
    assert_ne!(
        reply.record_id,
        decision_id("operation.cancel", "other-cancel", &pending.record_id)
    );
    assert_eq!(reply.conversation_id, pending.conversation_id);
    assert_eq!(reply.session_id, pending.session_id);
    assert!(reply.connection_id.is_none());
    assert_eq!(pending.connection_id.as_deref(), Some("target-connection"));
    let mut unregistered = pending.clone();
    unregistered.cancel_requested = false;
    assert_eq!(
        cancel_reply("lost-owner", &unregistered, 12)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    for (state, disposition) in [
        (OperationState::Committing, "reconciliation_required"),
        (OperationState::Unknown, "reconciliation_required"),
        (OperationState::Cancelled, "already_terminal"),
        (OperationState::Failed, "already_terminal"),
        (OperationState::Completed, "already_terminal"),
    ] {
        let mut target = pending.clone();
        target.state = state;
        target.cancel_requested = false;
        let decision = cancel_reply("later-cancel", &target, 12).unwrap();
        let receipt = decision.result.unwrap();
        assert_eq!(receipt["target_operation_id"], "op-1");
        assert_eq!(receipt["state_at_decision"], state.as_str());
        assert_eq!(receipt["disposition"], disposition);
    }
    let failed = stored_record(
        "op-1",
        &DurableRecord {
            accepted: crate::session_runtime::durable_sink::AcceptedRef {
                key: caller().key("op-1").unwrap(),
                record_id: "rec-1".into(),
                created_at: 100,
                accepted_revision: 1,
            },
            conversation_id: Some("cnv".into()),
            session_id: Some("ses".into()),
            connection_id: Some("conn-1".into()),
            expected_revision: Some(7),
            authority: None,
            created_at: 100,
            updated_at: 110,
            expires_at: Some(120),
            digest: "d".into(),
            state: DurableState::Failed,
            outcome: Some(Finish::Failed {
                problem: connect_media::replace::FinishProblem::Expired,
            }),
            attempts: Vec::new(),
            effects: Vec::new(),
        },
    );
    assert_eq!(failed.state, OperationState::Failed);
    assert_eq!(failed.conversation_id.as_deref(), Some("cnv"));
    assert_eq!(failed.session_id.as_deref(), Some("ses"));
    assert_eq!(failed.connection_id.as_deref(), Some("conn-1"));
    assert_eq!(failed.expected_revision, Some(7));
    assert_eq!(
        (failed.created_at, failed.updated_at, failed.expires_at),
        (100, 110, Some(120))
    );
    assert_eq!(failed.problem, Some(serde_json::json!({"code": "expired"})));
}

#[tokio::test]
async fn activation_is_shared_across_sessions_and_released_at_last_detach() {
    let (owner, slot, stop) = owner();
    let other = SessionKey {
        session: SessionId::new("other").unwrap(),
        ..key()
    };
    let slot2 = owner
        .project_attach(
            other,
            c("rt-peer"),
            ParticipantId::new("peer").unwrap(),
            1,
            "cnv",
            4,
        )
        .unwrap();
    owner.project_owner(c("rt-peer"), "conn-peer", "idn-peer", slot2, "cnv");
    owner.project_detach(slot, &c("rt-laptop")).unwrap();
    owner.project_detach(slot, &c("rt-bob")).unwrap();
    assert_eq!(
        owner.load_conversation("cnv", || panic!("duplicate activation")),
        Some(7)
    );
    owner.project_owner(c("rt-peer"), "new-public", "idn-peer", slot2, "cnv");
    assert_eq!(
        owner.attached("new-public").unwrap().conversation_k,
        Some(7)
    );
    assert!(owner.attached("conn-peer").is_none());
    owner.project_detach(slot2, &c("rt-peer")).unwrap();
    assert_eq!(
        owner.load_conversation("cnv", || panic!("owner retained")),
        None
    );
    stop.cancel();
}

#[tokio::test]
async fn an_attachment_in_a_different_conversation_cannot_be_retained() {
    let (owner, slot, stop) = owner();
    owner.project_owner(c("rt-bob"), "conn-bob", "idn-bob", slot, "different");
    let refused =
        admission(&owner, &caller(), &command("conn-laptop", "conn-bob", None)).unwrap_err();
    assert_eq!(refused.code, "forbidden");
    stop.cancel();
}

#[tokio::test]
async fn replacement_admission_validates_session_tenant_and_live_credential() {
    let (owner, _, stop) = owner();
    let request = command("conn-laptop", "conn-bob", None);
    let mut other = request.clone();
    other.session_id = "other".into();
    assert_eq!(
        admission(&owner, &caller(), &other).unwrap_err().code,
        "forbidden"
    );
    for caller in [
        Caller {
            tenant: "other".into(),
            ..caller()
        },
        Caller {
            may_replace: false,
            ..caller()
        },
        Caller {
            expires_at: Some(0),
            ..caller()
        },
        Caller {
            expires_at: None,
            ..caller()
        },
    ] {
        assert_eq!(
            admission(&owner, &caller, &request).unwrap_err().code,
            "forbidden"
        );
    }
    stop.cancel();
}

#[test]
fn original_is_stable_across_refresh_and_distinct_across_tenants_and_people() {
    let first = caller().key("shared").unwrap();
    let original = first.replacement_id().unwrap();
    assert_eq!(first.operation, "shared");
    assert_eq!(
        original,
        Caller {
            credential: "refreshed".into(),
            ..caller()
        }
        .key("shared")
        .unwrap()
        .replacement_id()
        .unwrap()
    );
    for (tenant, principal) in [(3, 6), (4, 5)] {
        let mut other = first.clone();
        other.keys = DurableKeys { tenant, principal };
        assert_ne!(other.replacement_id(), Some(original.clone()));
        assert_ne!(target_id(&other).unwrap(), target_id(&first).unwrap());
    }
    assert!(caller().key("invalid id").is_err());
}

#[tokio::test]
async fn an_origin_cannot_be_rebound_or_used_after_membership_rollover() {
    let (owner, slot, stop) = owner();
    let laptop = c("rt-laptop");
    for (conv, key, identity, epoch) in [
        ("other", 7, "idn-initiator", 1),
        ("cnv", 8, "idn-initiator", 1),
        ("cnv", 7, "foreign", 1),
        ("cnv", 7, "idn-initiator", 2),
    ] {
        assert!(!owner.project_origin(&laptop, slot, conv, key, identity, epoch));
    }
    let request = command("conn-laptop", "conn-bob", None);
    assert!(admission(&owner, &caller(), &request).is_ok());
    owner
        .turn(slot, |s| {
            let effects = s.permit_for_test(
                &ParticipantId::new("alice").unwrap(),
                Some(connect_session_runtime::Permit {
                    epoch: 2,
                    may_send: true,
                    may_receive: true,
                }),
            );
            ((), effects)
        })
        .unwrap();
    assert_eq!(
        admission(&owner, &caller(), &request).unwrap_err().code,
        "forbidden"
    );
    stop.cancel();
}

#[test]
fn status_requires_both_current_grants_and_the_exact_original_resources() {
    use connect_protocol::transitions::OperationAction;
    let named = Named::of(&command("conn-laptop", "conn-bob", None));
    for cancel in [false, true] {
        let action = if cancel {
            OperationAction::Cancel {
                operation_id: "cancel".into(),
                target_operation_id: "op-1".into(),
                reason: None,
            }
        } else {
            OperationAction::Get {
                operation_id: "op-1".into(),
            }
        };
        let claim = connect_store::PeerOperationClaim {
            action,
            conversation_id: named.conversation_id.clone(),
            session_id: named.session_id.clone(),
            connection_id: named.connection_id.clone(),
        };
        caller().authorize_status(&claim, &named).unwrap();
        for denied in [
            Caller {
                may_replace: false,
                ..caller()
            },
            Caller {
                expires_at: Some(0),
                ..caller()
            },
            Caller {
                may_read_operation: cancel,
                may_cancel_operation: !cancel,
                ..caller()
            },
        ] {
            assert_eq!(
                denied.authorize_status(&claim, &named).unwrap_err().code,
                "forbidden"
            );
        }
        for field in 0..3 {
            let mut wrong = claim.clone();
            let resource = match field {
                0 => &mut wrong.conversation_id,
                1 => &mut wrong.session_id,
                _ => &mut wrong.connection_id,
            };
            *resource = Some("foreign".into());
            assert_eq!(
                caller().authorize_status(&wrong, &named).unwrap_err().code,
                "forbidden"
            );
        }
        if cancel {
            let mut bad = claim.clone();
            if let OperationAction::Cancel { operation_id, .. } = &mut bad.action {
                *operation_id = "op-1".into();
            }
            assert_eq!(
                caller().authorize_status(&bad, &named).unwrap_err().code,
                "invalid-request"
            );
        }
    }
}

/// The same business tenant can name data in multiple installations. The
/// authenticated Core namespace must select the Session before we attach
/// an original, and must never replace the journal's business tenant key.
#[tokio::test]
async fn bearer_namespaces_session_by_installation_and_operation_by_tenant() {
    use rvoip_auth_core::BearerValidator;
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        connect_store::Store::initialize(
            &dir.path().join("state.sqlite3"),
            connect_protocol::Limits::default(),
        )
        .unwrap(),
    );
    let alice = store.create_identity("alice").unwrap().id;
    let token = store
        .issue(
            &alice,
            connect_store::Scope::operator(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let credential = crate::StoreValidator::canonical(store.clone())
        .validate_credential(&token.token)
        .await
        .unwrap();
    let initial = crate::StoreCredentialBinding::from_validated(&store, &credential).unwrap();
    let unprovisioned = Caller::of(initial.credential_id(), &initial);
    assert!(unprovisioned.keys.is_none());
    assert_eq!(
        unprovisioned.require_current_replace().unwrap_err().code,
        "forbidden"
    );
    crate::provision_identity_durable_keys_offline(&store, &alice).unwrap();
    let binding = crate::StoreCredentialBinding::from_validated(&store, &credential).unwrap();
    let bound = Caller::of(binding.credential_id(), &binding);
    assert!(bound.keys.is_some());
    let installation = binding.principal().tenant.as_deref().unwrap();
    assert_ne!(installation, bound.tenant);
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(4, 64, Arc::new(ShadowCarriers::default()), stop.clone());
    let request = command("conn-laptop", "conn-bob", None);
    let session =
        crate::session_runtime::session_key(Some(installation), &request.session_id).unwrap();
    let mut slot = None;
    for (id, public, who, identity) in [
        ("rt-laptop", "conn-laptop", "alice", alice.as_str()),
        ("rt-bob", "conn-bob", "bob", "idn-bob"),
    ] {
        let attached = owner
            .project_attach(
                session.clone(),
                c(id),
                ParticipantId::new(who).unwrap(),
                1,
                "cnv",
                4,
            )
            .unwrap();
        owner.project_owner(c(id), public, identity, attached, "cnv");
        assert!(owner.project_origin(&c(id), attached, "cnv", 7, &alice, 1));
        slot = Some(attached);
    }
    assert!(owner
        .resolve(&crate::session_runtime::session_key(Some(&bound.tenant), "ses").unwrap())
        .is_err());
    let accepted = admission(&owner, &bound, &request).unwrap();
    assert_eq!(Some(accepted.slot), slot);
    assert_eq!(accepted.grant.session, session);
    assert_eq!(accepted.grant.tenant, bound.tenant);
    assert_eq!(accepted.submit.key.tenant, binding.tenant_id);
    assert_eq!(Some(accepted.submit.key.keys), binding.durable_keys);
    for invalid in [
        Caller {
            tenant: installation.into(),
            ..bound.clone()
        },
        Caller {
            credential: "another".into(),
            ..bound.clone()
        },
        Caller {
            keys: Some(DurableKeys {
                tenant: 100,
                principal: 100,
            }),
            ..bound.clone()
        },
    ] {
        assert_eq!(
            admission(&owner, &invalid, &request).unwrap_err().code,
            "forbidden"
        );
    }
    stop.cancel();
}

#[tokio::test]
async fn an_explicit_target_keeps_its_public_name_but_reserves_a_different_core_connection() {
    let (owner, slot, stop) = owner();
    let command = command("conn-laptop", "conn-bob", Some("conn-candidate"));
    assert!(admission(&owner, &caller(), &command).is_err());
    let provisional = c("ordinary-core");
    let participant = ParticipantId::new("alice").unwrap();
    owner
        .project_attach(key(), provisional.clone(), participant, 1, "cnv", 4)
        .unwrap();
    owner.project_owner(
        provisional.clone(),
        "conn-candidate",
        "idn-alice",
        slot,
        "cnv",
    );
    assert!(
        admission(&owner, &caller(), &command).is_err(),
        "No epoch projection"
    );
    assert!(owner.project_origin(&provisional, slot, "cnv", 7, "idn-initiator", 1));
    let expected = admission(&owner, &caller(), &command).unwrap().submit;
    assert_ne!(expected.new, provisional);
    assert_ne!(expected.new, expected.old);
    assert_eq!(expected.scope.candidate.as_deref(), Some("conn-candidate"));
    assert_eq!(
        expected
            .authority
            .unwrap()
            .candidate_connection_id
            .as_deref(),
        Some("conn-candidate")
    );
    assert_eq!(
        admission(&owner, &caller(), &command).unwrap().submit.new,
        expected.new
    );
    assert_eq!(
        owner.attached("conn-candidate").unwrap().runtime,
        provisional
    );
    stop.cancel();
}
