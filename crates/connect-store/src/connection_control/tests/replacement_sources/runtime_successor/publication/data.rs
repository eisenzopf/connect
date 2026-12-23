//! A message already sent to the person who is moving. Their new device may
//! take it only once the move has completed.
use super::*;
use crate::connection_control::tests::native_stream_authority::mixed_data_request;

#[derive(Clone, Copy, Debug)]
enum End {
    BeforeCut,
    CutUnknown,
    Failed,
    Completed,
}

/// Signed write facts, reservations included.
fn writes(store: &crate::Store) -> u64 {
    store
        .connection()
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM durable_journal_facts WHERE subject_kind=?1",
            [d::session_journal::SUBJECT_NATIVE_DATA_WRITE],
            |row| row.get(0),
        )
        .unwrap()
}

/// The person who moves receives the message, so they come first in the scene.
fn addressed() -> (Scene, crate::NativeStreamLease) {
    let (mut f, message, publisher) = mixed_data_request();
    let moving = consultation_reads::ready(&f, 1);
    let proof = f
        .store
        .admit_peer_authority(
            &message,
            &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
        )
        .unwrap();
    f.store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    let (sent, _) = f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .unwrap();
    drop(proof);
    f.engage_session();
    f.keys.swap(0, 1);
    f.pids.swap(0, 1);
    let endpoint = endpoint(&f, vec!["audio".into()], "replacement");
    let controller = key(&f);
    let mut scene = Scene::from_parts(
        f,
        moving,
        publisher,
        listener(),
        (controller, endpoint, "move-addressed-device".into()),
        1,
    );
    // The publisher also started this call.
    scene.original.initiator = scene.original.retained_owner.clone();
    (scene, sent)
}

#[tokio::test]
async fn a_new_device_reserves_no_data_write_before_its_move_completes() {
    for end in [End::BeforeCut, End::CutUnknown, End::Failed, End::Completed] {
        let (mut scene, sent) = addressed();
        let draft = Move::accepted(&mut scene).await;
        let _writer = draft.db.clone();
        let origin = draft.origin.clone();
        let store = &scene.f.store;
        let reserve = |writer: &crate::NativeDataWriter| {
            store.try_reserve_native_data_write(
                writer,
                "publish-application",
                "application-message",
                sent.runtime_connection_id(),
            )
        };
        // The same writer the service installs before the route is visible.
        let writer = store.pending_runtime_data_writer(&origin).unwrap();
        assert_eq!(reserve(&writer).unwrap_err().code, "forbidden", "{end:?}");
        assert!(store.try_native_media_read(&origin, None).is_err());
        assert_eq!(writes(store), 0, "{end:?}");
        match end {
            End::BeforeCut => {}
            End::CutUnknown => draft.unknown().await,
            End::Failed => origin.retire_runtime_successor(),
            End::Completed => {
                origin
                    .confirm_runtime_successor(draft.commit().await)
                    .unwrap();
                // The control: only the completed move changed the answer.
                assert!(store
                    .try_native_media_read(&origin, None)
                    .unwrap()
                    .current());
                reserve(&writer).unwrap();
                assert_eq!(writes(store), 1);
                continue;
            }
        }
        assert_eq!(reserve(&writer).unwrap_err().code, "forbidden", "{end:?}");
        assert!(store.try_native_media_read(&origin, None).is_err());
        assert_eq!(writes(store), 0, "{end:?}");
    }
}
