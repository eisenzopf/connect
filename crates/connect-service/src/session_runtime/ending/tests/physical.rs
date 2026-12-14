//! Exercise an actual Core projection and the checked empty Session case.
//! Neither fixture supplies a physical flow. Live clients cover that separately.
use super::*;
use crate::Service;
use rvoip_core::{ids::SessionId, SessionState};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retain_the_fenced_slot_through_the_terminal_journal_transaction() {
    for project in [true, false] {
        let directory = tempfile::tempdir().unwrap();
        let world = TestStore::create(&directory.path().join("end.sqlite"));
        let service = Service::new(world.store.clone());
        service.install_canonical_runtime().unwrap();
        let runtime = service.canonical_runtime.get().unwrap();
        runtime.ensure_session_owner();
        let writer = &runtime.durable;
        provision(&world.store, writer, &world.owner).await.unwrap();
        let invite = invitation(&world);
        if project {
            service
                .canonical_session_held(world.key.clone(), invite.clone(), None, None, None)
                .await
                .unwrap();
        } else {
            world
                .store
                .execute(
                    &world.key,
                    &Operation::SessionControl {
                        request: invite.clone(),
                    },
                )
                .unwrap();
        }
        let session = world
            .store
            .session_view(&world.key, &world.conversation, &invite.session_id)
            .unwrap();
        let sid = SessionId::from_string(session.id.clone());
        assert_eq!(runtime.core.session(&sid).is_some(), project);
        let request = Request {
            operation_id: "end".into(),
            expected_revision: Some(session.topology_revision),
            action: Action::End {
                reason_code: 200,
                reason: "cleared".into(),
            },
            ..invite
        };
        let grant = || {
            world
                .store
                .session_end_projection(&world.key, request.clone(), None)
                .unwrap()
        };
        let start = grant();
        let intent = Admission::from_grant(&start).unwrap();
        let Reservation::New(accepted) = intent
            .clone()
            .reserve(writer, world.store.clone())
            .await
            .unwrap()
        else {
            panic!("new")
        };
        let (handle, effect) = writer
            .write(move |tx| {
                tx.begin_effect_kept(
                    &accepted,
                    durable::EffectIntent {
                        provider: durable::Provider::DeviceSignal,
                        provider_ref: None,
                    },
                )
            })
            .await
            .unwrap()
            .value;
        let handle = Arc::new(handle);
        let signal = writer.control_signal(&handle, effect).unwrap();
        let joined = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            runtime.join_session_end(start, &handle, &signal),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(runtime.session_fenced(&session.id).unwrap());
        if let Some(core) = runtime.core.session(&sid) {
            assert_eq!(core.try_read().unwrap().state, SessionState::Ended);
        } else {
            assert!(!project)
        }
        assert_eq!(
            world
                .store
                .session_view(&world.key, &world.conversation, &session.id)
                .unwrap()
                .state,
            session.state
        );
        let final_grant = Arc::new(grant());
        let failed = writer
            .finish_session_end(handle.clone(), &signal, final_grant.clone(), |_| {
                Err::<connect_store::RuntimeJournalEntry, _>(durable::Error::Storage)
            })
            .await;
        assert!(matches!(failed, Err(durable::Error::Storage)));
        assert!(runtime.session_fenced(&session.id).unwrap());
        assert!(signal.permits_session_end(&handle));
        let record = writer.ids().encode(handle.op());
        let recipient = world.owner.clone();
        let (row, proof) = writer
            .finish_session_end(handle.clone(), &signal, final_grant, move |row| {
                terminal(row, &record, &recipient)
            })
            .await
            .unwrap();
        assert!(runtime.session_fenced(&session.id).unwrap());
        joined.committed(&signal, &row, proof).unwrap();
        assert!(!runtime.session_fenced(&session.id).unwrap());
        assert!(!signal.permits_session_end(&handle));
        let ended = world
            .store
            .session_view(&world.key, &world.conversation, &session.id)
            .unwrap();
        assert_eq!(ended.state, "ended");
        assert_eq!(ended.topology_revision, session.topology_revision + 1);
        let Reservation::Replay(recovered) =
            intent.reserve(writer, world.store.clone()).await.unwrap()
        else {
            panic!("replay")
        };
        assert_eq!(recovered, row);
        runtime.stop.cancel();
    }
}
