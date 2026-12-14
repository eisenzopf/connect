//! Real guarded Store projection plus the durable worker on the shared file.
//! The test supplies a confirmed signal. No physical adapter is simulated.
use super::*;
use crate::RuntimeJournalEntry;
use connect_durable as d;
use std::sync::Arc;

pub(super) fn open(store: &Store) -> Arc<d::Durable> {
    let journal = d::TransitionJournal::new(
        crate::register_runtime_journal_writer,
        |c, k| crate::conversation_id_in(c, k).map_err(|_| d::Error::Storage),
        |c, rows| crate::append_runtime_journal_in(c, rows).map_err(|_| d::Error::Storage),
        RuntimeJournalEntry::bound_bytes,
    );
    let writer = Arc::new(
        d::Durable::open(
            store.path(),
            d::Config {
                installation_id: [4; 16],
                id_secret: [3; 32],
                owner_epoch: 1,
                meter: true,
                transition_journal: Some(
                    store
                        .session_capacity(crate::register_session_end(journal))
                        .unwrap(),
                ),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    store.bind_session_writer(&writer).unwrap();
    writer
}

async fn reserve(
    store: &Store,
    writer: &Arc<d::Durable>,
    input: &crate::RuntimeSessionEnd,
) -> (Arc<d::Accepted>, d::EffectKey) {
    let request = input.request().clone();
    let source = d::OperationSource {
        conversation_id: request.conversation_id.clone(),
        session_id: request.session_id.clone(),
        connection_id: None,
        expected_revision: request.expected_revision,
        authority: Some(d::OperationAuthority::SessionEnd(input.issuer())),
    };
    let owner = input.principal();
    let issuer = input.issuer();
    let subjects = input.subjects().to_vec();
    let ids = writer.ids().clone();
    let pending = store.runtime_journal_unit().unwrap();
    let journal = input.conversation_key();
    let until = input.expires_at() * 1000;
    let (handle, effect) = writer
        .write(move |tx| {
            let digest = d::session_end_digest(&serde_json::to_vec(&request).unwrap());
            let intent = d::AcceptIntent {
                owner,
                operation_id: request.operation_id.as_bytes(),
                command: d::Command::SessionEnd,
                session: None,
                terminal_reserve: None,
                expires_at: Some(until),
                journal: Some(journal),
                digest: &digest,
            };
            let d::Accept::New(original) = tx.accept_with_source(intent, Some(&source))? else {
                panic!("new end")
            };
            let record=ids.encode(original.op());
            let accepted=RuntimeJournalEntry::operation(
                format!("rt-{record}-1-0"), issuer.initiator_identity,request.conversation_id,"operation_accepted".into(),
                json!({"operation_id":request.operation_id,"record_id":record,"session_id":request.session_id,"command_type":"session.end",
                       "accepted_revision":1,"state":"accepted","session_subjects":subjects}).to_string(),
                1,Some((issuer.actor_participant_id,issuer.actor_epoch)));
            tx.append_transition_journal(&[accepted])?;
            let result = tx.begin_effect_kept(
                &original,
                d::EffectIntent {
                    provider: d::Provider::DeviceSignal,
                    provider_ref: None,
                },
            )?;
            Ok((result, pending))
        })
        .await
        .unwrap()
        .value.0;
    (Arc::new(handle), effect)
}

#[tokio::test]
async fn failed_terminal_append_rolls_back_the_actual_store_and_same_signal_can_retry() {
    let mut f = Fixture::new();
    f.apply(0, f.invite());
    f.accept(1, 0);
    let request = f.request(
        "end-original",
        Some(1),
        Action::End {
            reason_code: 486,
            reason: "busy".into(),
        },
    );
    let used = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT (SELECT COUNT(*) FROM journal)+(SELECT COUNT(*) FROM task_events)",
            [],
            |row| row.get::<_, u64>(0),
        )
        .unwrap();
    f.store.limits.journal_events = used + 6;
    let store = Arc::new(f.store);
    let writer = open(&store);
    let actor = f.ids[1].clone();
    let tenant = store.identity_durable_keys(&actor).unwrap().tenant_id;
    let principal = writer
        .write(move |tx| {
            let tenant = tx.provision_tenant(&tenant)?;
            tx.provision_principal(tenant, &actor)
        })
        .await
        .unwrap()
        .value;
    store
        .record_identity_durable_keys(&f.ids[1], principal.tenant().get(), principal.get())
        .unwrap();
    store.load_runtime_memberships().unwrap();
    let grant = Arc::new(
        store
            .session_end_projection(&f.keys[1], request.clone(), None)
            .unwrap(),
    );
    assert_eq!(grant.subjects().len(), 4);
    let (handle, effect) = reserve(&store, &writer, &grant).await;
    let promised = || {
        let c = store.connection().unwrap();
        crate::session_control::ending::budget::pending(&c)
    };
    assert_eq!(promised(), (5, 0));
    let c = store.connection().unwrap();
    assert!(!crate::conversations::capacity(&c, 1, 0, &store).unwrap());
    drop(c);
    let other = writer
        .write(|tx| {
            tx.append_transition_journal(&[RuntimeJournalEntry::operation(
                "unrelated".into(),
                "unrelated".into(),
                "unrelated".into(),
                "operation_updated".into(),
                "{}".into(),
                1,
                None,
            )])
        })
        .await;
    assert!(matches!(other, Err(d::Error::Busy)));
    // The one held operation_updated entry covers Unknown once. A later
    // settlement in this same savepoint must compete for ordinary space.
    let original = handle.clone();
    let issuer = grant.issuer();
    let cid = f.cid.clone();
    let record = writer.ids().encode(original.op());
    let duplicate = writer.write(move |tx| {
        let event = |row: &d::OperationRecord, state: &str| RuntimeJournalEntry::operation(
            format!("rt-{record}-{}-0", row.revision), issuer.initiator_identity.clone(),
            cid.clone(), "operation_updated".into(),
            json!({"operation_id":"end-original","record_id":record,"session_id":"main-session",
                   "command_type":"session.end","accepted_revision":row.accepted_revision,"state":state}).to_string(),
            row.revision, Some((issuer.actor_participant_id.clone(),issuer.actor_epoch)),
        );
        let old = tx.close_operation(
            original.op(), d::OperationState::Committing, original.revision(), d::Close::Unknown,
        )?;
        tx.append_transition_journal(&[event(&old, "unknown")])?;
        let later = tx.reconcile_operation(old.op, old.revision, d::Outcome::Cancelled(None))?;
        tx.append_transition_journal(&[event(&later, "cancelled")])
    }).await;
    assert!(matches!(duplicate, Err(d::Error::Busy)));
    assert_eq!(promised(), (5, 0));
    let signal = writer.control_signal(&handle, effect).unwrap();
    let observe = || {
        let c = store.connection().unwrap();
        c.query_row("SELECT state,topology_revision,(SELECT COUNT(*) FROM session_terminal_facts WHERE session_id=s.id),
           (SELECT COUNT(*) FROM operations WHERE operation_id='end-original'),
           (SELECT COUNT(*) FROM journal_context) FROM sessions s WHERE s.id='main-session'",[],|row|{
            Ok((row.get::<_,String>(0)?,row.get::<_,u64>(1)?,row.get::<_,u64>(2)?,row.get::<_,u64>(3)?,row.get::<_,u64>(4)?))
        }).unwrap()
    };
    let held_reader = store.connection().unwrap();
    let released = grant.writer_release();
    let busy = writer
        .finish_session_end(
            handle.clone(),
            &signal,
            grant.clone(),
            |_| -> d::Result<RuntimeJournalEntry> {
                panic!("a contended writer must not start the projection")
            },
        )
        .await;
    assert!(matches!(busy, Err(d::Error::Busy)));
    assert!(signal.permits_session_end(&handle));
    // Deliberately release before parking. The original wake cannot be lost.
    drop(held_reader);
    released(&crate::AuthorityWait::new(std::time::Duration::from_secs(
        1,
    )))
    .unwrap();
    let initial = observe();
    assert_eq!(initial, ("accepted".into(), 1, 0, 0, 0));
    let failed = writer
        .finish_session_end(handle.clone(), &signal, grant.clone(), |_| {
            Err::<RuntimeJournalEntry, _>(d::Error::Invalid("refused event"))
        })
        .await;
    assert!(matches!(failed, Err(d::Error::Invalid("refused event"))));
    assert_eq!(observe(), initial);
    assert_eq!(promised(), (5, 0));
    assert!(grant.current());
    let issuer = grant.issuer();
    let cid = f.cid;
    let record = writer.ids().encode(handle.op());
    let (row,mut proof)=writer.finish_session_end(handle,&signal,grant.clone(),move|row|{
        Ok(RuntimeJournalEntry::operation(
            format!("rt-{record}-{}-0",row.revision),issuer.initiator_identity,cid,"operation_updated".into(),
            json!({"operation_id":"end-original","record_id":record,"session_id":"main-session","command_type":"session.end",
                   "accepted_revision":1,"state":"completed"}).to_string(),
            row.revision,Some((issuer.actor_participant_id,issuer.actor_epoch))))
    }).await.unwrap();
    proof.consume(&signal, &row).unwrap();
    assert_eq!(promised(), (0, 0));
    assert_eq!(observe(), ("ended".into(), 2, 1, 0, 0));
    assert!(!grant.current());
    let Outcome::SessionControl(control) =
        serde_json::from_slice(row.outcome.as_ref().unwrap()).unwrap()
    else {
        panic!("control")
    };
    assert_eq!(control.session.topology_revision, 2);
    assert_eq!(control.session.ended_reason.as_deref(), Some("busy"));
    let c = store.connection().unwrap();
    let fact: String = c
        .query_row(
            "SELECT fact_json FROM session_terminal_facts WHERE session_id='main-session'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let fact: serde_json::Value = serde_json::from_str(&fact).unwrap();
    assert_eq!(fact["by_participant"], f.pids[1]);
    assert_eq!(fact["by_membership_epoch"], 1);
    assert_eq!(fact["reason_code"], 486);
    assert_eq!(fact["reason"], "busy");
}

#[test]
fn fresh_end_after_activation_distinguishes_authorized_conflict_from_denial() {
    let f = Fixture::new();
    f.apply(0, f.invite());
    f.accept(1, 0);
    let mut command = f.request(
        "original",
        Some(1),
        Action::End {
            reason_code: 200,
            reason: "finished".into(),
        },
    );
    f.apply(1, command.clone());
    let store = Arc::new(f.store);
    store.load_runtime_memberships().unwrap();
    command.operation_id = "second-end".into();
    command.expected_revision = Some(2);
    let refused = |actor: usize, r: &Request| {
        store
            .session_end_projection(&f.keys[actor], r.clone(), None)
            .err()
            .expect("cannot reopen an ended Session")
            .code
    };
    assert_eq!(refused(1, &command), "forbidden");
    assert_eq!(refused(0, &command), "conflict");
    command.by_participant = Some(f.pids[1].clone());
    assert_eq!(refused(0, &command), "forbidden");
    command.by_participant = None;
    command.session_id = "unknown-session".into();
    assert_eq!(refused(0, &command), "forbidden");
}
