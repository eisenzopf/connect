//! Cold receipts and operation events must apply the same ceiling as a
//! live selection, including the original membership of every publisher.
use super::{member, readmit, Fixture};
use crate::{
    AuthorityWait, PeerOperationClaim, RuntimeConnectionCommand, RuntimeJournalEntry, RuntimeOffer,
};
use connect_protocol::{
    events::{EventQuery, SnapshotQuery},
    native_streams::{Command, Intent},
    transitions::OperationAction,
};
use serde_json::{json, Value};
use std::time::Duration;

#[test]
fn cold_selection_reads_and_events_require_all_original_epoch_pairs() {
    let mut f = Fixture::new();
    f.keys[0] = f.admin.clone();
    let mut request = f.native_request(600);
    let wire = Intent {
        command: Command::Subscribe,
        operation_id: "selected".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: "receiver".into(),
        expected_revision: Some(1),
        by_participant: None,
        payload: json!({"subscriptions":[{"strm_id":"guest-audio"}]}),
    };
    request.command = crate::PeerCommand::NativeStream(wire.clone());
    let (hash, _) = crate::transitions::digest(&json!(wire)).unwrap();
    let mut raw = [0; 32];
    hex::decode_to_slice(&hash, &mut raw).unwrap();
    let owner = member(&f, 0);
    let publisher = member(&f, 1);
    // The fixture recorded the owner's durable keys for its Session host.
    let keys = f
        .store
        .identity_durable_keys(&owner.identity_id)
        .unwrap()
        .keys
        .unwrap();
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
    let names: Vec<_> = audience
        .iter()
        .map(|member| member.identity_id.as_str())
        .collect();
    let epochs: Vec<_> = audience
        .iter()
        .map(|member| (&member.participant_id, member.membership_epoch))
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
    let binding = crate::ControlBinding::new(parent, raw).unwrap();
    let subjects: Vec<_> = names.iter().map(|id| id.to_string()).collect();
    let roster: Vec<_> = epochs
        .iter()
        .map(|(id, epoch)| (id.to_string(), *epoch))
        .collect();
    let seal = binding
        .seal("stream.subscribe", "selected", &subjects, Some(&roster))
        .unwrap();
    assert_ne!(seal, raw);
    let current = RuntimeOffer {
        observed_generation: Some(2),
        command: RuntimeConnectionCommand::Subscribe(seal),
        tenant: metadata.tenant_id.clone(),
        owner: owner.identity_id.clone(),
        durable_keys: keys,
        operation: "selected".into(),
        record: "confirmed".into(),
        conversation: f.cid.clone(),
        session: "session".into(),
        source: "receiver".into(),
        participant: owner.participant_id.clone(),
        epoch: owner.membership_epoch,
        accepted_revision: 1,
        audience: None,
    };
    let append = |record: &str, roster: Value, physical: Value| {
        let body = json!({
            "record_id":record,"operation_id":"selected","session_id":"session","connection_id":"receiver",
            "command_type":"stream.subscribe","accepted_revision":1,"state":"accepted",
            "offer_subjects":names,"control_memberships":roster,"control_binding":physical,
        });
        let accepted = RuntimeJournalEntry::operation(
            format!("rt-{record}-1-0"),
            owner.identity_id.clone(),
            f.cid.clone(),
            "operation_accepted".into(),
            body.to_string(),
            1,
            Some((owner.participant_id.clone(), owner.membership_epoch)),
        );
        assert_eq!(f.store.append_runtime_journal(&[accepted]).unwrap(), 1);
    };
    let get = |scope: &RuntimeOffer| {
        f.store.admit_runtime_offer_operation(
            &f.admin,
            metadata.actor.expires_at,
            &PeerOperationClaim {
                action: OperationAction::Get {
                    operation_id: "selected".into(),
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
    let swapped = vec![epochs[1], epochs[0]];
    for (record, roster) in [
        ("empty", Value::Null),
        ("swapped", json!(swapped)),
        ("malformed", json!(["not a pair", epochs[1]])),
        ("zero-epoch", json!([(&epochs[0].0, 0), epochs[1]])),
        ("missing", json!([epochs[0]])),
        ("duplicate", json!([epochs[0], epochs[0]])),
    ] {
        append(record, roster, json!(binding));
        let wrong = RuntimeOffer {
            record: record.into(),
            ..current.clone()
        };
        assert!(get(&wrong).is_err(), "{record}");
    }
    append(&current.record, json!(epochs), json!(binding));
    assert!(get(&current).unwrap().current());
    let replay = |signed: &crate::PeerAuthorityRequest, original: &RuntimeOffer| {
        f.store.admit_session_control_peer(
            signed,
            &AuthorityWait::new(Duration::from_secs(1)),
            Some(original),
        )
    };
    let held = replay(&request, &current).unwrap().unwrap();
    assert_eq!(held.offer_record(), Some("confirmed"));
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
        assert!(matches!(replay(&changed,&current),Err(error) if error.code=="conflict"));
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
    for (field, wrong) in [
        ("generation", json!(3)),
        ("record_id", json!("replacement-2")),
        ("connection_id", json!("other")),
        ("endpoint_id", json!("another-device")),
        ("device_id", json!("another-endpoint")),
        ("predecessor", json!("different")),
        ("membership_epoch", json!(owner.membership_epoch + 1)),
    ] {
        let mut altered = json!(binding);
        altered["origin"][field] = wrong;
        let record = format!("altered-{field}");
        append(&record, json!(epochs), altered);
        let changed = RuntimeOffer {
            record,
            observed_generation: Some(if field == "generation" { 3 } else { 2 }),
            ..current.clone()
        };
        assert!(get(&changed).is_err(), "{field}");
        assert!(replay(&request, &changed).is_err(), "{field}");
    }
    readmit(&f, 1);
    assert_eq!(member(&f, 0).membership_epoch, owner.membership_epoch);
    assert!(get(&current).is_err());
    assert!(matches!(replay(&request,&current),Err(error) if error.code=="forbidden"));
    let mut changed = request.clone();
    changed.command = crate::PeerCommand::NativeStream(Intent {
        expected_revision: Some(2),
        ..wire.clone()
    });
    assert!(
        matches!(replay(&changed,&current),Err(error) if error.code=="forbidden"),
        "an intervening role cannot learn whether an earlier digest matched"
    );
    assert!(visible().is_empty());
}
