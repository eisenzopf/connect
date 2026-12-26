//! Cold receipts and operation events must apply the same ceiling as a
//! live selection, including the original membership of every publisher.
use super::{member, readmit, Fixture};
use crate::{
    AuthorityWait, PeerOperationClaim, RuntimeConnectionCommand, RuntimeJournalEntry, RuntimeOffer,
};
use connect_durable as durable;
use connect_protocol::{
    events::{EventQuery, SnapshotQuery},
    membership::MemberView,
    native_streams::{Command, Intent},
    transitions::OperationAction,
};
use serde_json::{json, Value};
use std::time::Duration;

/// One accepted selection, written by the Session owner's own journal
/// writer. The journal itself refuses some malformed acceptances.
fn accept(
    f: &Fixture,
    owner: &MemberView,
    operation: &str,
    raw: [u8; 32],
    names: &[String],
    roster: Value,
    physical: Value,
) -> Result<String, durable::Error> {
    let writer = f.store.test_writer().unwrap();
    let (tenant, principal) = f
        .store
        .identity_durable_keys(&owner.identity_id)
        .unwrap()
        .keys
        .unwrap();
    let key = durable::PrincipalKey::new(durable::TenantKey::new(tenant), principal);
    let conversation = f.store.conversation_key(&f.cid).unwrap().unwrap();
    let source = durable::OperationSource {
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some("receiver".into()),
        expected_revision: Some(1),
        authority: Some(durable::OperationAuthority::Subscribe(
            durable::OfferAuthority {
                actor_participant_id: owner.participant_id.clone(),
                actor_epoch: owner.membership_epoch,
                initiator_identity: owner.identity_id.clone(),
            },
        )),
    };
    let (owner, names, operation) = (owner.clone(), names.to_vec(), operation.to_owned());
    let ids = writer.ids().clone();
    let _unit = f.store.runtime_journal_unit().unwrap();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(writer.write_retained(move |tx| {
            let accepted = tx.accept_device_with_source(
                durable::AcceptIntent {
                    owner: key,
                    command: durable::Command::StreamSubscribe,
                    operation_id: operation.as_bytes(),
                    digest: &raw,
                    session: None,
                    terminal_reserve: None,
                    journal: Some(conversation),
                    expires_at: Some((crate::now() + 60) * 1000),
                },
                &source,
                durable::device_ledger::Scope {
                    target: None,
                    request_digest: &raw,
                    subjects: &names,
                    recipients: None,
                },
            )?;
            let durable::Accept::New(handle) = accepted else {
                panic!("the selection was already accepted")
            };
            let record = ids.encode(handle.op());
            let mut body = json!({
                "record_id":record,"operation_id":operation,"session_id":"session",
                "connection_id":"receiver","command_type":"stream.subscribe",
                "accepted_revision":1,"state":"accepted","offer_subjects":names,
                "control_binding":physical,
            });
            if !roster.is_null() {
                body["control_memberships"] = roster;
            }
            tx.append_transition_journal(&[RuntimeJournalEntry::operation(
                format!("rt-{record}-1-0"),
                owner.identity_id.clone(),
                owner.conversation_id.clone(),
                "operation_accepted".into(),
                body.to_string(),
                1,
                Some((owner.participant_id.clone(), owner.membership_epoch)),
            )])?;
            Ok(record)
        }))
        .map(|done| done.value)
}

#[test]
fn cold_selection_reads_and_events_require_all_original_epoch_pairs() {
    let mut f = Fixture::new();
    f.keys[0] = f.admin.clone();
    let template = f.native_request(600);
    f.store
        .bind_session_writer(&f.store.test_writer().unwrap())
        .unwrap();
    f.store.load_runtime_memberships().unwrap();
    let owner = member(&f, 0);
    let publisher = member(&f, 1);
    let metadata = f.store.credential_metadata(&f.admin).unwrap();
    let cursor = f
        .store
        .conversation_snapshot(
            &f.admin,
            &f.cid,
            SnapshotQuery {
                page: None,
                limit: Some(100),
            },
        )
        .unwrap()
        .cursor;
    let mut audience = [&owner, &publisher];
    audience.sort_by_key(|member| &member.identity_id);
    let names: Vec<String> = audience.iter().map(|m| m.identity_id.clone()).collect();
    let epochs: Vec<(String, u64)> = audience
        .iter()
        .map(|m| (m.participant_id.clone(), m.membership_epoch))
        .collect();
    let parent = crate::ControlOrigin {
        record_id: "replacement-1".into(),
        connection_id: "receiver".into(),
        generation: 2,
        revision: 2,
        endpoint_id: "desk".into(),
        device_id: "terminal".into(),
        predecessor: Some("old-connection".into()),
        participant_id: owner.participant_id.clone(),
        membership_epoch: owner.membership_epoch,
    };
    // The signed command, its parent binding and the receipt that seals the
    // given original memberships.
    let selection = |operation: &str, roster: &[(String, u64)]| {
        let wire = Intent {
            command: Command::Subscribe,
            operation_id: operation.into(),
            conversation_id: f.cid.clone(),
            session_id: "session".into(),
            connection_id: "receiver".into(),
            expected_revision: Some(1),
            by_participant: None,
            payload: json!({"subscriptions":[{"strm_id":"guest-audio"}]}),
        };
        let (hash, _) = crate::transitions::digest(&json!(wire)).unwrap();
        let mut raw = [0; 32];
        hex::decode_to_slice(&hash, &mut raw).unwrap();
        let binding = crate::ControlBinding::new(parent.clone(), raw).unwrap();
        let seal = binding
            .seal("stream.subscribe", operation, &names, Some(roster))
            .unwrap();
        assert_ne!(seal, raw);
        let receipt = RuntimeOffer {
            observed_generation: Some(2),
            command: RuntimeConnectionCommand::Subscribe(seal),
            tenant: metadata.tenant_id.clone(),
            owner: owner.identity_id.clone(),
            durable_keys: metadata.durable_keys.unwrap(),
            operation: operation.into(),
            record: String::new(),
            conversation: f.cid.clone(),
            session: "session".into(),
            source: "receiver".into(),
            participant: owner.participant_id.clone(),
            epoch: owner.membership_epoch,
            accepted_revision: 1,
            audience: None,
        };
        let mut request = template.clone();
        request.command = crate::PeerCommand::NativeStream(wire.clone());
        (wire, raw, binding, receipt, request)
    };
    let get = |scope: &RuntimeOffer| {
        f.store.admit_runtime_offer_operation(
            &f.admin,
            metadata.actor.expires_at,
            &PeerOperationClaim {
                action: OperationAction::Get {
                    operation_id: scope.operation.clone(),
                },
                conversation_id: Some(f.cid.clone()),
                session_id: Some("session".into()),
                connection_id: Some("receiver".into()),
            },
            scope,
            &AuthorityWait::new(Duration::from_secs(1)),
        )
    };
    let visible = || {
        f.store
            .conversation_events(
                &f.admin,
                &f.cid,
                EventQuery {
                    after: Some(cursor.clone()),
                    limit: Some(100),
                    ..Default::default()
                },
            )
            .unwrap()
            .events
            .into_iter()
            .filter(|e| e.kind == "operation_accepted")
            .map(|e| serde_json::to_value(e).unwrap())
            .collect::<Vec<_>>()
    };
    assert!(visible().is_empty());
    // The journal refuses an acceptance that does not name one membership for
    // each subject. A wrong but complete set is recorded, and even a receipt
    // that seals that same wrong set reads nothing.
    for (label, roster, recorded) in [
        ("empty", Value::Null, None),
        ("malformed", json!(["not a pair", epochs[1]]), None),
        ("missing", json!([epochs[0]]), None),
        (
            "swapped",
            json!([epochs[1], epochs[0]]),
            Some([epochs[1].clone(), epochs[0].clone()]),
        ),
        (
            "zero-epoch",
            json!([(&epochs[0].0, 0), epochs[1]]),
            Some([(epochs[0].0.clone(), 0), epochs[1].clone()]),
        ),
        (
            "later-epoch",
            json!([epochs[0], (&epochs[1].0, epochs[1].1 + 1)]),
            Some([epochs[0].clone(), (epochs[1].0.clone(), epochs[1].1 + 1)]),
        ),
        (
            "duplicate",
            json!([epochs[0], epochs[0]]),
            Some([epochs[0].clone(), epochs[0].clone()]),
        ),
    ] {
        let sealed = recorded.as_ref().map_or(&epochs[..], |pairs| &pairs[..]);
        let (_, raw, binding, mut receipt, request) = selection(label, sealed);
        let accepted = accept(&f, &owner, label, raw, &names, roster, json!(binding));
        assert_eq!(
            accepted.is_ok(),
            recorded.is_some(),
            "{label}: {accepted:?}"
        );
        receipt.record = accepted.unwrap_or_else(|_| "refused".into());
        assert!(get(&receipt).is_err(), "{label}");
        assert!(replay(&f, &request, &receipt).is_err(), "{label}");
        assert!(visible().is_empty(), "{label}");
    }
    let (wire, raw, binding, mut current, request) = selection("selected", &epochs);
    current.record = accept(
        &f,
        &owner,
        "selected",
        raw,
        &names,
        json!(epochs),
        json!(binding),
    )
    .unwrap();
    assert!(get(&current).unwrap().current());
    let held = replay(&f, &request, &current).unwrap().unwrap();
    assert_eq!(held.offer_record(), Some(current.record.as_str()));
    assert!(f.store.prepare_session_control(&held).is_err());
    drop(held);
    for other in [
        Intent {
            expected_revision: Some(2),
            ..wire.clone()
        },
        Intent {
            payload: json!({"subscriptions":[{"strm_id":"other"}]}),
            ..wire.clone()
        },
        Intent {
            connection_id: "other".into(),
            ..wire.clone()
        },
    ] {
        let mut changed = request.clone();
        changed.command = crate::PeerCommand::NativeStream(other);
        assert!(matches!(replay(&f,&changed,&current),Err(error) if error.code=="conflict"));
    }
    let wrong = RuntimeOffer {
        command: RuntimeConnectionCommand::Unsubscribe([4; 32]),
        ..current.clone()
    };
    assert!(get(&wrong).is_err());
    let rows = visible();
    assert_eq!(rows.len(), 1, "{rows:?}");
    let event = rows[0].to_string();
    assert!(!event.contains("control_memberships") && !event.contains(&publisher.identity_id));
    assert!(!event.contains("replacement-1") && !event.contains("control_binding"));
    assert!(get(&RuntimeOffer {
        observed_generation: Some(3),
        ..current.clone()
    })
    .is_err());
    // The receipt seals the original parent. The journal already refuses a
    // parent on another connection or membership.
    for (field, wrong, recorded) in [
        ("generation", json!(3), true),
        ("record_id", json!("replacement-2"), true),
        ("connection_id", json!("other"), false),
        ("endpoint_id", json!("another-device"), true),
        ("device_id", json!("another-endpoint"), true),
        ("predecessor", json!("different"), true),
        ("membership_epoch", json!(owner.membership_epoch + 1), false),
    ] {
        let label = format!("altered-{field}");
        let (_, raw, binding, mut changed, request) = selection(&label, &epochs);
        let mut altered = json!(binding);
        altered["origin"][field] = wrong;
        let accepted = accept(&f, &owner, &label, raw, &names, json!(epochs), altered);
        assert_eq!(accepted.is_ok(), recorded, "{field}: {accepted:?}");
        changed.record = accepted.unwrap_or_else(|_| "refused".into());
        changed.observed_generation = Some(if field == "generation" { 3 } else { 2 });
        assert!(get(&changed).is_err(), "{field}");
        assert!(replay(&f, &request, &changed).is_err(), "{field}");
    }
    // The Session owner drops the withdrawn appearance. It keeps the original
    // epoch as history, and the later membership never rejoins by itself.
    let mut roster = f
        ._session_host
        .as_ref()
        .unwrap()
        .roster_before_removal(&f.admin, &f.cid, "session");
    readmit(&f, 1);
    let gone = roster
        .members
        .iter_mut()
        .find(|m| m.member.participant_id == publisher.participant_id)
        .unwrap();
    assert_eq!(gone.member.membership_epoch, publisher.membership_epoch);
    gone.member.active = false;
    gone.state = "removed".into();
    roster.conversation_revision = f
        .store
        .membership_snapshot(&f.admin, &f.cid)
        .unwrap()
        .revision;
    roster.session.revision += 1;
    roster.session.topology_revision += 1;
    f.store.publish_runtime_roster(roster).unwrap();
    assert_eq!(member(&f, 0).membership_epoch, owner.membership_epoch);
    assert!(get(&current).is_err());
    assert!(matches!(replay(&f,&request,&current),Err(error) if error.code=="forbidden"));
    let mut changed = request.clone();
    changed.command = crate::PeerCommand::NativeStream(Intent {
        expected_revision: Some(2),
        ..wire.clone()
    });
    assert!(
        matches!(replay(&f,&changed,&current),Err(error) if error.code=="forbidden"),
        "an intervening role cannot learn whether an earlier digest matched"
    );
    assert!(visible().is_empty());
}

fn replay(
    f: &Fixture,
    signed: &crate::PeerAuthorityRequest,
    original: &RuntimeOffer,
) -> crate::Result<Option<crate::PeerAuthorityGuard>> {
    f.store.admit_session_control_peer(
        signed,
        &AuthorityWait::new(Duration::from_secs(1)),
        Some(original),
    )
}
