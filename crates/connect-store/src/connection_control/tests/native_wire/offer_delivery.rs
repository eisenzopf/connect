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

async fn original(
    f: &Fixture,
) -> (
    Arc<d::Durable>,
    Arc<OfferAudience>,
    Arc<d::Accepted>,
    d::EffectKey,
    crate::SessionOfferLease,
) {
    let config = d::Config {
        installation_id: [9; 16],
        id_secret: [8; 32],
        meter: true,
        transition_journal: Some(d::TransitionJournal::new(
            crate::register_runtime_journal_writer,
            |c, k| crate::conversation_id_in(c, k).map_err(|_| d::Error::Storage),
            |c, entries| {
                crate::append_runtime_journal_in(c, entries).map_err(|_| d::Error::Storage)
            },
            RuntimeJournalEntry::bound_bytes,
        )),
        ..Default::default()
    };
    let db = Arc::new(d::Durable::open(f.store.path(), config).unwrap());
    f.store.bind_session_writer(&db).unwrap();
    let guest = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    let identity = guest.clone();
    let owner = db
        .write(move |tx| {
            let tenant = tx.provision_tenant("tnt_default")?;
            tx.provision_principal(tenant, &identity)
        })
        .await
        .unwrap()
        .value;
    f.store
        .record_identity_durable_keys(&guest, owner.tenant().get(), owner.get())
        .unwrap();
    f.store.load_runtime_memberships().unwrap();
    let request = f.native_request_for(1, 600, "delivery");
    let proof = f.admit(&request);
    let plan = f.store.plan_session_offer(&f.keys[1], &proof).unwrap();
    let audience = plan.audience().unwrap();
    assert_eq!(audience.recipients().len(), 4);
    let wire = plan.intent();
    let digest = d::offer_audience_digest(
        &hex::decode(plan.digest().unwrap())
            .unwrap()
            .try_into()
            .unwrap(),
        plan.recipients(),
    );
    let source = d::OperationSource {
        conversation_id: wire.conversation_id.clone(),
        session_id: wire.session_id.clone(),
        connection_id: Some(wire.connection_id.clone()),
        expected_revision: wire.expected_revision,
        authority: Some(d::OperationAuthority::Offer(d::OfferAuthority {
            actor_participant_id: f.pids[1].clone(),
            actor_epoch: 1,
            initiator_identity: guest,
        })),
    };
    let operation = wire.operation_id.clone();
    let journal = plan.view().session.conversation_k;
    let until = proof.expires_at() * 1000;
    let (handle, effect) = db
        .write(move |tx| {
            let d::Accept::New(handle) = tx.accept_with_source(
                d::AcceptIntent {
                    owner,
                    operation_id: operation.as_bytes(),
                    command: d::Command::ConnectionOffer,
                    digest: &digest,
                    session: None,
                    terminal_reserve: Some(5),
                    expires_at: Some(until),
                    journal: Some(journal),
                },
                Some(&source),
            )?
            else {
                panic!()
            };
            tx.begin_effect_kept(
                &handle,
                d::EffectIntent {
                    provider: d::Provider::DeviceSignal,
                    provider_ref: None,
                },
            )
        })
        .await
        .unwrap()
        .value;
    let dispatch = db.claim_offer(&handle, effect).unwrap();
    let lease = f
        .store
        .session_offer_lease(&plan, &proof, dispatch)
        .unwrap();
    (db, audience, Arc::new(handle), effect, lease)
}

#[tokio::test]
async fn guest_facts_are_atomic_and_scoped_to_the_original_participants_and_current_grants() {
    let f = Fixture::new();
    let (db, audience, handle, effect, lease) = original(&f).await;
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
    let write = |rollback| {
        let ids = db.ids().clone();
        let audience = audience.clone();
        let handle = handle.clone();
        let guard = f.store.runtime_journal_unit(4).unwrap();
        db.write_retained(move |tx| {
            let outcome = br#"{"streams":["audio"],"stream_revision":5,"participant_revision":2}"#;
            let row = tx.finish_kept(&handle, d::Outcome::Succeeded(Some(outcome)))?;
            tx.settle_effect(effect, d::Settlement::Confirmed, None)?;
            let entries = audience.connection_events(&ids, &row, None).unwrap();
            tx.append_transition_journal(&entries)?;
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
    lease.publish_ready(&row).unwrap();
    assert_eq!(f.count("journal"), before + 4);
    assert_eq!(f.count("connections"), 0);
    let record_id = db.ids().encode(row.op);
    let ready = audience.connection_events(db.ids(), &row, None).unwrap();
    assert_eq!(ready.len(), 4);
    assert!(f.store.append_runtime_journal(&ready).is_err());
    assert!(matches!(
        db.write(move |tx| tx.append_transition_journal(&ready))
            .await,
        Err(d::Error::Conflict(_))
    ));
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
    let guard = f.store.runtime_journal_unit(4).unwrap();
    db.write(move |tx| tx.append_transition_journal(&retired))
        .await
        .unwrap();
    drop(guard);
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
    for key in [only_host, only_guest, restricted] {
        assert!(events(&f, &key, &cursors[2]).is_empty());
    }
    let c = f.store.connection().unwrap();
    let unlinked: i64 = c.query_row(
        "SELECT count(*) FROM journal WHERE kind IN ('connection_ready','connection_retired') AND operation_record_id IS NULL",
        [], |row| row.get(0)
    ).unwrap();
    assert_eq!(unlinked, 8);
    assert!(c
        .prepare("PRAGMA foreign_key_check")
        .unwrap()
        .query([])
        .unwrap()
        .next()
        .unwrap()
        .is_none());
    drop(c);
    Arc::try_unwrap(db).ok().unwrap().close();
}
