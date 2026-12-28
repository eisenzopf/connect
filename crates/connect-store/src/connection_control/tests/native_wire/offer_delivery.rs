//! Use the signed Session plan and the real shared-file journal. These
//! controls exercise the writer, not an external transport.
use super::Fixture;
use crate::{OfferAudience, RuntimeJournalEntry, Scope};
use connect_durable as d;
use connect_protocol::events::{EventQuery, JournalData, JournalEvent, SnapshotQuery};
use std::sync::Arc;

fn cursor(f: &Fixture, key: &str) -> String {
    f.store
        .conversation_snapshot(
            key,
            &f.cid,
            SnapshotQuery {
                page: None,
                limit: Some(100),
            },
        )
        .unwrap()
        .cursor
}

/// What a reader is answered while an offer's outcome is saved and the offer
/// is not listed yet. The read waits for the listing (`Store::after_listing`)
/// and shows nothing of the conversation meanwhile.
fn before_the_listing(f: &Fixture, key: &str) -> String {
    f.store
        .conversation_snapshot(
            key,
            &f.cid,
            SnapshotQuery {
                page: None,
                limit: Some(100),
            },
        )
        .map(|page| page.items.len())
        .unwrap_err()
        .code
}

fn observed(f: &Fixture, key: &str) -> Vec<connect_protocol::events::ConnectionState> {
    f.store
        .conversation_snapshot(
            key,
            &f.cid,
            SnapshotQuery {
                page: None,
                limit: Some(100),
            },
        )
        .unwrap()
        .items
        .into_iter()
        .filter_map(|item| match item {
            connect_protocol::events::SnapshotItem::Connection(v) => Some(v),
            _ => None,
        })
        .collect()
}

fn events(f: &Fixture, key: &str, after: &str) -> Vec<JournalEvent> {
    let page = f
        .store
        .conversation_events(
            key,
            &f.cid,
            EventQuery {
                after: Some(after.into()),
                limit: Some(100),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(!page.resync_required);
    page.events
        .into_iter()
        .filter(|entry| {
            matches!(
                entry.kind.as_str(),
                "connection_ready" | "connection_retired"
            )
        })
        .collect()
}

mod collision;
mod epochs;
mod first_flow;
mod history;
pub(super) mod issuer;
mod publication;
mod streams;
use issuer::original;

#[tokio::test]
async fn guest_facts_are_atomic_and_scoped_to_the_original_participants_and_current_grants() {
    let f = Fixture::new();
    let (db, audience, handle, effect, lease) = original(&f).await;
    // Same pre-answer observer construction as the public worker.
    let observer = f.store.native_data_writer(lease.origin()).unwrap();
    let before = f.count("journal");
    let cursors: Vec<_> = f.keys.iter().map(|key| cursor(&f, key)).collect();
    let issuer = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    let host = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let participant = f.store.revalidate(&f.keys[2]).unwrap().identity_id;
    let scoped = |scope| {
        f.store
            .issue(&participant, scope, crate::now() + 600)
            .unwrap()
            .id
    };
    let only_host = scoped(Scope::collaboration(vec![host.clone()]));
    let only_guest = scoped(Scope::collaboration(vec![issuer.clone()]));
    let mut no_session = Scope::collaboration(vec!["*".into()]);
    no_session
        .operations
        .retain(|action| action != "session_get");
    let restricted = scoped(no_session);
    // A cursor belongs to what its own credential may read.
    let narrow = [only_host, only_guest, restricted].map(|key| {
        let cursor = cursor(&f, &key);
        (key, cursor)
    });
    let write = |rollback| {
        let ids = db.ids().clone();
        let audience = audience.clone();
        let handle = handle.clone();
        let guard = f.store.runtime_journal_unit().unwrap();
        db.write_retained(move |tx| {
            let outcome = br#"{"streams":["audio"],"stream_revision":5,"participant_revision":2}"#;
            let row = issuer::settle(tx, &ids, &audience, &handle, effect, Some(outcome))?;
            if rollback {
                return Err(d::Error::Storage);
            }
            Ok((row, guard))
        })
    };
    assert!(matches!(write(true).await, Err(d::Error::Storage)));
    assert_eq!(f.count("journal"), before);
    assert_eq!(
        db.read(move |r| r.effect(effect))
            .await
            .unwrap()
            .value
            .unwrap()
            .state,
        d::EffectState::Submitting
    );
    let done = write(false).await.unwrap();
    let (row, guard) = done.value;
    drop(guard);
    assert_eq!(before_the_listing(&f, &f.keys[1]), "authority-busy");
    lease.publish_ready(&row).unwrap();
    for key in &f.keys {
        let visible = observed(&f, key);
        assert_eq!(visible.len(), 1, "{visible:?}");
        let ready = &visible[0];
        assert_eq!(ready.connection_id, "connection-delivery");
        assert_eq!(ready.participant_id, f.pids[1]);
        assert_eq!(ready.session_id, "session");
        assert_eq!(ready.state, "ready");
        assert_eq!(
            (ready.generation, ready.revision, ready.stream_revision),
            (1, 1, Some(5))
        );
    }
    for (key, _) in &narrow {
        assert!(observed(&f, key).is_empty());
    }
    assert!(f
        .store
        .try_reserve_native_data_write(
            &observer,
            "absent-operation",
            "absent-message",
            "absent-source"
        )
        .is_err());
    // The caller's own result, and one fact addressed to each recipient.
    assert_eq!(f.count("journal"), before + 2);
    assert_eq!(f.count("connections"), 0);
    let record_id = db.ids().encode(row.op);
    let ready = audience.connection_events(db.ids(), &row, None).unwrap();
    assert_eq!(ready.len(), 4);
    assert!(f.store.append_runtime_journal(&ready).is_err());
    let repeated = db
        .write(move |tx| tx.append_transition_journal(&ready))
        .await;
    assert!(
        matches!(repeated, Err(d::Error::Invalid(_))),
        "{:?}",
        repeated.err()
    );
    let mut conflicting = row.clone();
    conflicting.operation_id.push(b'x');
    assert!(audience
        .connection_events(db.ids(), &conflicting, None)
        .is_err());
    conflicting = row.clone();
    conflicting.digest[0] ^= 1;
    assert!(audience
        .connection_events(db.ids(), &conflicting, None)
        .is_err());
    assert!(audience
        .connection_events(db.ids(), &row, Some((1, 2)))
        .is_err());
    let retired = audience
        .connection_events(db.ids(), &row, Some((2, 2)))
        .unwrap();
    lease.retire();
    assert!(!observed(&f, &f.keys[1])
        .iter()
        .any(|item| item.state == "ready"));
    let guard = f.store.runtime_journal_unit().unwrap();
    let original = row.clone();
    db.write(move |tx| {
        assert!(matches!(
            tx.retire_device(&original, 2, 2, retired.len())?,
            d::device_ledger::Retirement::Append
        ));
        tx.append_transition_journal(&retired)
    })
    .await
    .unwrap();
    drop(guard);
    for key in &f.keys {
        let observed = observed(&f, key);
        assert_eq!(observed.len(), 1, "{observed:?}");
        assert_eq!(observed[0].state, "retired");
        assert_eq!(
            (
                observed[0].generation,
                observed[0].revision,
                observed[0].stream_revision
            ),
            (2, 2, None)
        );
    }
    for (i, (key, cursor)) in f.keys.iter().zip(cursors.iter()).enumerate() {
        let page = events(&f, key, cursor);
        assert_eq!(page.len(), 2, "{page:?}");
        for (index, event) in page.into_iter().enumerate() {
            assert_eq!(event.revision, 1 + index as u64);
            assert_eq!(
                event.operation_id.as_deref(),
                (i == 1).then_some("prepare-delivery")
            );
            assert_eq!(event.source.kind, "connect-native-runtime");
            assert_eq!(event.source.correlation_id, "connection-delivery");
            assert!(!event.event_id.contains(&record_id));
            assert_eq!(event.audience[0].participant_id, f.pids[i]);
            assert_eq!(event.audience[0].membership_epoch, 1);
            let fact = match (index, event.data) {
                (0, JournalData::ConnectionReady(value)) => value,
                (1, JournalData::ConnectionRetired(value)) => value,
                _ => panic!("deliver Ready before Retired"),
            };
            assert_eq!(fact.generation, 1 + index as u64);
            assert_eq!(fact.revision, event.revision);
            assert_eq!(fact.stream_revision, (index == 0).then_some(5));
            assert_eq!(fact.participant_id, f.pids[1]);
            assert_eq!(fact.endpoint_id, f.endpoints[1]);
        }
    }
    for (key, cursor) in narrow {
        assert!(observed(&f, &key).is_empty());
        assert!(events(&f, &key, &cursor).is_empty());
    }
    let c = f.store.connection().unwrap();
    // Ready and Retired each reach four recipients from the ordered journal.
    // Neither is mirrored into the Store's own journal.
    let one = |sql: &str| c.query_row(sql, [], |row| row.get::<_, i64>(0)).unwrap();
    assert_eq!(
        one("SELECT count(*) FROM durable_journal_deliveries WHERE projection=2"),
        8
    );
    assert_eq!(
        one("SELECT count(*) FROM journal WHERE kind IN ('connection_ready','connection_retired')"),
        0
    );
    assert!(c
        .prepare("PRAGMA foreign_key_check")
        .unwrap()
        .query([])
        .unwrap()
        .next()
        .unwrap()
        .is_none());
    drop(c);
    drop(db);
}
