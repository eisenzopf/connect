//! Runtime operation visibility through the real Session audience and event page.
mod receipt;
use super::Fixture;
use crate::{
    runtime_journal::{offer, MARKER},
    RuntimeJournalEntry,
};
use connect_protocol::events::{EventQuery, SnapshotQuery};
use serde_json::{json, Value};

#[test]
fn linked_offer_uses_original_actor_incarnation_and_complete_recipient_grant() {
    let f = Fixture::device_journal_room();
    let actor = f.store.revalidate(&f.keys[0]).unwrap();
    let peer = f.store.revalidate(&f.keys[1]).unwrap();
    let member = crate::audience::member(
        &f.store.connection().unwrap(),
        &actor.identity_id,
        &f.cid,
        true,
    )
    .unwrap();
    let mut names = vec![actor.identity_id.clone(), peer.identity_id.clone()];
    names.sort();
    let start = f
        .store
        .conversation_snapshot(
            &f.keys[0],
            &f.cid,
            SnapshotQuery {
                page: None,
                limit: Some(100),
            },
        )
        .unwrap()
        .cursor;
    let mirrored = || {
        let c = f.store.connection().unwrap();
        f.count_unlocked(&c, "journal")
    };
    let ordinary = mirrored();
    let mut body = receipt::append(&f, &member, names);
    assert_eq!(mirrored(), ordinary, "device events are never mirrored");
    let delivered = f
        .store
        .conversation_events(
            &f.keys[0],
            &f.cid,
            EventQuery {
                after: Some(start),
                limit: Some(50),
                ..Default::default()
            },
        )
        .unwrap();
    let events: Vec<_> = delivered
        .events
        .iter()
        .filter(|e| e.operation_id.as_deref() == Some("signed-7"))
        .collect();
    assert_eq!(events.len(), 2, "{delivered:?}");
    assert_eq!(events[0].revision, 1);
    assert_eq!(events[1].revision, 3); // The private Attempt is revision 2.
    let public = serde_json::to_string(&events).unwrap();
    assert!(!public.contains("offer_subjects") && !public.contains(&peer.identity_id));
    verify_dispatch(
        &f,
        member.membership_epoch,
        body["record_id"].as_str().unwrap(),
    );
    let c = f.store.connection().unwrap();
    body[MARKER] = json!(true);
    let epoch = member.membership_epoch;
    let check = |user: &crate::Actor, pid: &str, epoch, body: &Value| {
        offer::visible(&c, user, &f.cid, pid, epoch, body).unwrap()
    };
    let pid = &member.participant_id;
    assert!(check(&actor, pid, epoch, &body));
    assert!(!check(&peer, pid, epoch, &body));
    assert!(!check(&actor, pid, epoch + 1, &body));
    assert!(!check(&actor, &f.pids[1], epoch, &body));
    for (key, bad) in [
        ("record_id", json!("other")),
        ("operation_id", json!("other")),
        ("connection_id", json!("other")),
        ("session_id", json!("other")),
        ("accepted_revision", json!(2)),
        ("command_type", json!("connection.replace")),
    ] {
        let mut changed = body.clone();
        changed[key] = bad;
        assert!(!check(&actor, pid, epoch, &changed), "{key}");
    }
    for allowed in ["operation.get", "connection.offer"] {
        let mut restricted = actor.clone();
        restricted.scope.operations = vec![allowed.into()];
        assert!(!check(&restricted, pid, epoch, &body));
    }
    let mut restricted = actor.clone();
    restricted.scope.recipients.clear();
    assert!(!check(&restricted, pid, epoch, &body));
    restricted.scope.recipients.push(peer.identity_id.clone());
    assert!(check(&restricted, pid, epoch, &body));
    for subjects in [
        json!([]),
        json!([actor.identity_id, actor.identity_id]),
        json!([peer.identity_id]),
        json!([""]),
    ] {
        assert!(!offer::matches_subjects(
            &actor,
            &json!({"offer_subjects":subjects})
        ));
    }
}

#[test]
fn guest_offer_uses_the_signed_guests_own_preparation_keys_and_frozen_session_recipients() {
    let f = Fixture::new();
    f.store.load_runtime_memberships().unwrap();
    let guest = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    // The fixture recorded the guest's durable keys for its Session host.
    let keys = f.store.identity_durable_keys(&guest).unwrap().keys.unwrap();
    let request = f.native_request_for(1, 600, "guest");
    let mut proof = f.admit(&request);
    let crate::PeerCommand::NativeConnectionOffer(intent) = &request.command else {
        panic!()
    };

    let original = preparation_while_locked(&f, &proof, intent);
    f.store
        .prepare_connection_with_peer(&f.keys[1], intent.clone(), f.endpoints[1].clone(), &proof)
        .unwrap();
    assert!(f.store.project_offer_with_peer(&f.keys[0], &proof).is_err());
    proof.metadata.durable_keys = Some((8, 9));
    let accepted = f.store.project_offer_with_peer(&f.keys[1], &proof).unwrap();
    assert_eq!(accepted.keys(), Some(keys));
    let view = accepted.view();
    assert_eq!(original.subjects, accepted.recipients());
    assert_eq!(original.presence_role, view.presence_role);
    assert_eq!(*original.accepted, view.accepted_capabilities);
    assert_eq!(original.session.actor, view.session.actor);
    assert!(original.session.session == view.session.session);
    assert_eq!(
        original.session.conversation_revision,
        view.session.conversation_revision
    );
    assert_eq!(original.session.conversation_k, view.session.conversation_k);
    assert_eq!(
        original.session.initiator_identity,
        view.session.initiator_identity
    );
    assert!(accepted.intent() == intent);
    assert_eq!(accepted.recipients().len(), 4);
    assert!(accepted.recipients().windows(2).all(|p| p[0] < p[1]));
    assert!(accepted.recipients().contains(&guest));
    assert_eq!(accepted.view().session.actor.identity_id, guest);
    assert_ne!(accepted.view().session.initiator_identity, guest);
    assert_eq!(accepted.expires_at(), proof.expires_at());
    live_scope(&f, &accepted);
    let expected = accepted.digest().unwrap();
    f.store
        .accept_native_offer_with_peer(&f.keys[1], &proof)
        .unwrap();
    let (lease, _) = f
        .store
        .begin_native_offer_with_peer(&f.keys[1], &proof)
        .unwrap()
        .unwrap();
    assert_eq!(lease.acceptance().unwrap().0, expected);
}

fn verify_dispatch(f: &Fixture, epoch: u64, record: &str) {
    use connect_protocol::transitions::OperationAction;
    let metadata = f.store.credential_metadata(&f.keys[0]).unwrap();
    let actor = &metadata.actor;
    let mut signed = f.enrolled_request(0, "native");
    let mut offer = crate::RuntimeOffer {
        observed_generation: None,
        command: crate::RuntimeConnectionCommand::Offer,
        tenant: metadata.tenant_id.clone(),
        owner: actor.identity_id.clone(),
        durable_keys: metadata.durable_keys.unwrap(),
        operation: "signed-7".into(),
        record: record.into(),
        conversation: f.cid.clone(),
        session: "session".into(),
        source: "connection-7".into(),
        participant: f.pids[0].clone(),
        epoch,
        accepted_revision: 1,
        audience: None,
    };
    let mut request = crate::PeerOperationClaim {
        action: OperationAction::Get {
            operation_id: offer.operation.clone(),
        },
        conversation_id: Some(f.cid.clone()),
        session_id: Some(offer.session.clone()),
        connection_id: Some(offer.source.clone()),
    };
    let wait = || crate::AuthorityWait::new(std::time::Duration::from_secs(1));
    let http = |key: &str, req: &crate::PeerOperationClaim, original: &crate::RuntimeOffer| {
        f.store
            .admit_runtime_offer_operation(key, actor.expires_at, req, original, &wait())
    };
    let refused = |req: &crate::PeerOperationClaim, original: &crate::RuntimeOffer| {
        assert!(http(&f.keys[0], req, original).is_err())
    };
    let granted = http(&f.keys[0], &request, &offer).unwrap();
    assert!(granted.current());
    assert_eq!(granted.offer_record(), Some(record));
    drop(granted);
    signed.command = crate::PeerCommand::Operation(request.clone());
    let held = f
        .store
        .admit_runtime_offer_peer(&signed, &wait(), &offer)
        .unwrap();
    assert_eq!(held.offer_record(), Some(record));
    assert_eq!(held.replacement_record(), None);
    assert!(f
        .store
        .require_peer_operation(
            &f.store.connection().unwrap(),
            &held,
            &f.keys[0],
            &request.action
        )
        .is_err());
    drop(held);
    assert!(http(&f.keys[1], &request, &offer).is_err());
    offer.accepted_revision += 1;
    refused(&request, &offer);
    assert!(f
        .store
        .admit_runtime_offer_peer(&signed, &wait(), &offer)
        .is_err());
    offer.accepted_revision -= 1;
    offer.durable_keys.1 += 1;
    refused(&request, &offer);
    offer.durable_keys.1 -= 1;
    request.session_id = Some("foreign".into());
    refused(&request, &offer);
    request.session_id = None;
    request.action = OperationAction::Cancel {
        operation_id: "cancel-7".into(),
        target_operation_id: offer.operation.clone(),
        reason: None,
    };
    // The collaboration credential grants operation.get but not cancel.
    // The operator credential is for the same conversation member.
    refused(&request, &offer);
    assert!(http(&f.admin, &request, &offer).unwrap().current());
    request.action = OperationAction::Cancel {
        operation_id: offer.operation.clone(),
        target_operation_id: offer.operation.clone(),
        reason: None,
    };
    assert!(http(&f.admin, &request, &offer).is_err());
}

/// No durable accept row exists yet in this fixture. Only the sealed
/// preparation may supply the audience of an active worker.
fn live_scope(f: &Fixture, prepared: &crate::PreparedOffer) {
    use connect_protocol::transitions::OperationAction;
    let metadata = f.store.credential_metadata(&f.keys[1]).unwrap();
    let view = prepared.view();
    let mut scope = crate::RuntimeOffer {
        observed_generation: None,
        command: crate::RuntimeConnectionCommand::Offer,
        owner: metadata.actor.identity_id.clone(),
        tenant: metadata.tenant_id.clone(),
        durable_keys: prepared.keys().unwrap(),
        operation: prepared.intent().operation_id.clone(),
        record: "record-guest".into(),
        conversation: f.cid.clone(),
        session: "session".into(),
        source: view.connection.connection_id.clone(),
        participant: view.connection.participant_id.clone(),
        epoch: view.connection.membership_epoch,
        accepted_revision: 1,
        audience: Some(prepared.audience().unwrap()),
    };
    let claim = crate::PeerOperationClaim {
        action: OperationAction::Get {
            operation_id: scope.operation.clone(),
        },
        conversation_id: None,
        session_id: None,
        connection_id: None,
    };
    let read = |original: &crate::RuntimeOffer| {
        f.store.admit_runtime_offer_operation(
            &f.keys[1],
            metadata.actor.expires_at,
            &claim,
            original,
            &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
        )
    };
    assert!(read(&scope).unwrap().current());
    scope.epoch += 1;
    assert!(read(&scope).is_err());
    scope.epoch -= 1;
    scope.source.push_str("-other");
    assert!(read(&scope).is_err());
    scope.source = view.connection.connection_id.clone();
    scope.audience = None;
    assert!(
        read(&scope).is_err(),
        "missing history cannot recover an offer"
    );
}

/// A caller lacking a right is told "forbidden". What the Session does not
/// carry for anybody is unsupported.
fn offer_refusals_name_what_is_missing(
    intent: &connect_protocol::connection_control::OfferIntent,
    current: &crate::runtime_membership::NativeMember,
) {
    let session = &current.session.session;
    let refusal = |session: &connect_protocol::session_control::SessionView,
                   endpoint: &[String],
                   accepted: &serde_json::Value| {
        crate::connection_control::check_profile(intent, session, endpoint, accepted)
            .unwrap_err()
            .code
    };
    let endpoint: Vec<String> = vec!["audio".into(), "video".into()];
    let kind = intent.offer["streams_offered"][0]["kind"].as_str().unwrap();
    // This caller's own endpoint, medium and codec.
    assert_eq!(refusal(session, &[], &current.accepted), "forbidden");
    let mut accepted = current.accepted.as_ref().clone();
    accepted[kind] = serde_json::json!(["another-codec"]);
    assert_eq!(refusal(session, &endpoint, &accepted), "forbidden");
    accepted.as_object_mut().unwrap().remove(kind);
    assert_eq!(refusal(session, &endpoint, &accepted), "forbidden");
    // Nobody in this Session could be served these.
    let mut other = session.clone();
    other.capabilities_offer.as_mut().unwrap()[kind] = serde_json::json!(["another-codec"]);
    assert_eq!(
        refusal(&other, &endpoint, &current.accepted),
        "unsupported-media-profile"
    );
    other = session.clone();
    other.media.retain(|medium| medium != kind);
    assert_eq!(
        refusal(&other, &[], &current.accepted),
        "unsupported-media-profile"
    );
}

fn preparation_while_locked(
    f: &Fixture,
    proof: &crate::PeerAuthorityGuard,
    intent: &connect_protocol::connection_control::OfferIntent,
) -> crate::runtime_membership::NativeMember {
    let (pid, epoch) = proof.native_member().unwrap();
    let owner = f.store.require_runtime_owner().unwrap();
    let _held = f.store.connection().unwrap();
    let actor = &proof.metadata.actor;
    let tenant = &proof.metadata.tenant_id;
    let prepare = |actor: &crate::Actor,
                   tenant: &str,
                   intent: &connect_protocol::connection_control::OfferIntent,
                   epoch| {
        owner
            .memberships
            .prepare_offer(actor, tenant, intent, pid, epoch)
    };
    let current = prepare(actor, tenant, intent, epoch).unwrap();
    assert!(current.generation.current());
    assert!(prepare(actor, "foreign", intent, epoch).is_err());
    assert!(prepare(actor, tenant, intent, epoch + 1).is_err());
    let mut changed = intent.clone();
    changed.by_participant = Some(f.pids[0].clone());
    assert!(prepare(actor, tenant, &changed, epoch).is_err());
    changed = intent.clone();
    changed.conversation_id.push_str("-different");
    assert!(prepare(actor, tenant, &changed, epoch).is_err());
    changed = intent.clone();
    changed.session_id.push_str("-different");
    assert!(prepare(actor, tenant, &changed, epoch).is_err());
    let mut narrower = actor.clone();
    narrower.scope.recipients = vec![current.session.initiator_identity.clone()];
    assert!(prepare(&narrower, tenant, intent, epoch).is_err());
    let mut unpermitted = actor.clone();
    unpermitted.scope.operations = vec!["operation.get".into()];
    assert!(prepare(&unpermitted, tenant, intent, epoch).is_err());
    let mut other = actor.clone();
    other.identity_id = current.session.initiator_identity.clone();
    assert!(prepare(&other, tenant, intent, epoch).is_err());
    crate::connection_control::check_profile(
        intent,
        &current.session.session,
        &["audio".into(), "video".into()],
        &current.accepted,
    )
    .unwrap();
    offer_refusals_name_what_is_missing(intent, &current);
    current
}

#[test]
fn leave_withdraws_the_prepared_generation_and_blocks_new_offers() {
    use connect_protocol::{
        session_control::{Action, Request},
        Operation,
    };
    let f = Fixture::new();
    f.store.load_runtime_memberships().unwrap();
    let request = f.native_request_for(1, 600, "before-leave");
    let proof = f.admit(&request);
    let crate::PeerCommand::NativeConnectionOffer(intent) = &request.command else {
        panic!()
    };
    let original = preparation_while_locked(&f, &proof, intent);
    let metadata = f.store.credential_metadata(&f.keys[1]).unwrap();
    let member = &original.session.actor;
    drop(proof);
    f.store
        .execute(
            &f.keys[1],
            &Operation::SessionControl {
                request: Request {
                    operation_id: "leave".into(),
                    conversation_id: f.cid.clone(),
                    session_id: intent.session_id.clone(),
                    by_participant: None,
                    expected_revision: Some(original.session.session.topology_revision),
                    action: Action::Leave {
                        participant_id: member.participant_id.clone(),
                    },
                },
            },
        )
        .unwrap();
    assert!(!original.generation.current());
    let owner = f.store.require_runtime_owner().unwrap();
    let _held = f.store.connection().unwrap();
    assert!(owner
        .memberships
        .prepare_offer(
            &metadata.actor,
            &metadata.tenant_id,
            intent,
            &member.participant_id,
            member.membership_epoch
        )
        .is_err());
}
