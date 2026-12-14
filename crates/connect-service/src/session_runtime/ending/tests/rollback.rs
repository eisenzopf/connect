//! Refusal after the journal append and DeviceSignal transition must
//! discard both. The original ID must remain available without a repair.
use super::*;
use crate::Service;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refused_signal_rolls_back_end_acceptance_and_allows_the_same_id() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("rollback.sqlite"));
    let service = Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    let runtime = service.canonical_runtime.get().unwrap();
    runtime.ensure_session_owner();
    let writer = &runtime.durable;
    let keys = provision(&world.store, writer, &world.owner).await.unwrap();
    let invite = invitation(&world);
    service
        .canonical_session_held(world.key.clone(), invite.clone(), None, None, None)
        .await
        .unwrap();
    let before = world
        .store
        .session_view(&world.key, &world.conversation, &invite.session_id)
        .unwrap();
    let command = Request {
        operation_id: "rollback".into(),
        expected_revision: Some(before.topology_revision),
        action: Action::End {
            reason_code: 200,
            reason: "cleared".into(),
        },
        ..invite
    };
    let cursor = world.cursor();
    let live = writer.counters().live_operations;
    for poison in [false, true] {
        let grant = world
            .store
            .session_end_projection(&world.key, command.clone(), None)
            .unwrap();
        let principal = grant.principal();
        let plan = Admission::from_grant(&grant).unwrap();
        let holds = runtime.end_holds.clone();
        let refused = plan
            .accept_with(writer, world.store.clone(), move |tx, handle| {
                grant.verify_original(&handle)?;
                let (attempt, _) = tx.begin_effect_kept(
                    &handle,
                    durable::EffectIntent {
                        provider: durable::Provider::DeviceSignal,
                        provider_ref: None,
                    },
                )?;
                let (ticket, issued) = holds.prepare(&grant, attempt)?;
                let sid = connect_session_runtime::SessionId::new(&grant.session().id).unwrap();
                assert!(holds.blocks(&sid).unwrap());
                assert!(!ticket.session_end_committed());
                if !poison {
                    return Err(durable::Error::Forbidden("refused before dispatch"));
                }
                // Model a failed statement after preparation. Even an otherwise
                // successful job must lose its result and its staged hold when
                // the writer rolls the poisoned savepoint back.
                assert!(matches!(
                    tx.append_transition_journal(&[()]),
                    Err(durable::Error::Invalid(_))
                ));
                Ok((ticket, issued, grant))
            })
            .await;
        if poison {
            assert!(matches!(
                refused,
                Err(durable::Error::Invalid(
                    "journal writer not registered for this entry"
                ))
            ));
        } else {
            assert!(matches!(
                refused,
                Err(durable::Error::Forbidden("refused before dispatch"))
            ));
        }
        assert!(writer
            .read(move |r| r.operation(principal, b"rollback"))
            .await
            .unwrap()
            .value
            .is_none());
        assert_eq!(writer.counters().live_operations, live);
        assert!(world.operation_events(&cursor).is_empty());
        assert!(writer
            .read(|r| r.unfinished_effects())
            .await
            .unwrap()
            .value
            .is_empty());
        assert!(!runtime.session_fenced(&before.id).unwrap());
        assert_eq!(
            before,
            world
                .store
                .session_view(&world.key, &world.conversation, &before.id)
                .unwrap()
        );
    }
    let retry = world
        .store
        .session_end_projection(&world.key, command.clone(), None)
        .unwrap();
    let key = crate::session_runtime::durable_sink::OperationKey {
        operation: command.operation_id.clone(),
        owner: world.owner.clone(),
        tenant: world
            .store
            .identity_durable_keys(&world.owner)
            .unwrap()
            .tenant_id,
        keys,
    };
    let end = dispatch::Dispatch {
        key,
        credential: world.key.clone(),
        request: command,
        peer: None,
        cutoff: tokio::time::Instant::now() + std::time::Duration::from_secs(5),
    }
    .submit(runtime, retry)
    .await
    .unwrap();
    assert_eq!(
        end.record.state,
        connect_protocol::transitions::OperationState::Completed
    );
    let events = world.operation_events(&cursor);
    assert_eq!(events.len(), 2);
    for event in events {
        assert_eq!(event["operation_id"], "rollback");
        assert_eq!(event["data"]["data"]["record_id"], end.record.record_id);
    }
    runtime.stop.cancel();
}
