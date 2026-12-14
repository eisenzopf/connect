//! Cold receipts and operation events must apply the same ceiling as a
//! live selection, including the original membership of every publisher.
use super::{member, readmit, Fixture};
use crate::{
    AuthorityWait, PeerOperationClaim, RuntimeConnectionCommand, RuntimeJournalEntry, RuntimeOffer,
};
use connect_protocol::{
    events::{EventQuery, SnapshotQuery},
    transitions::OperationAction,
};
use serde_json::{json, Value};
use std::time::Duration;

#[test]
fn cold_selection_reads_and_events_require_all_original_epoch_pairs() {
    let f = Fixture::new();
    let owner = member(&f, 0);
    let publisher = member(&f, 1);
    f.store
        .record_identity_durable_keys(&owner.identity_id, 3, 5)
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
    let current = RuntimeOffer {
        command: RuntimeConnectionCommand::Subscribe([4; 32]),
        tenant: metadata.tenant_id.clone(),
        owner: owner.identity_id.clone(),
        durable_keys: (3, 5),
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
    let append = |record: &str, roster: Value| {
        let body = json!({
            "record_id":record,"operation_id":"selected","session_id":"session","connection_id":"receiver",
            "command_type":"stream.subscribe","accepted_revision":1,"state":"accepted",
            "offer_subjects":names,"control_memberships":roster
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
        append(record, roster);
        let wrong = RuntimeOffer {
            record: record.into(),
            ..current.clone()
        };
        assert!(get(&wrong).is_err(), "{record}");
    }
    append(&current.record, json!(epochs));
    assert!(get(&current).unwrap().current());
    let wrong = RuntimeOffer {
        command: RuntimeConnectionCommand::Unsubscribe([4; 32]),
        ..current.clone()
    };
    assert!(get(&wrong).is_err());
    let rows = visible();
    assert_eq!(rows.len(), 1, "{rows:?}");
    let event = rows[0].to_string();
    assert!(!event.contains("control_memberships") && !event.contains(&publisher.identity_id));
    readmit(&f, 1);
    assert_eq!(member(&f, 0).membership_epoch, owner.membership_epoch);
    assert!(get(&current).is_err());
    assert!(visible().is_empty());
}
