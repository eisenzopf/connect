//! Only a signed selection can fail with a selection-specific refusal.
mod common;
use common::*;
use connect_durable::*;

fn refused(code: FailureCode) -> Outcome<'static> {
    Outcome::Failed {
        code,
        payload: None,
    }
}

#[tokio::test]
async fn selection_codes_round_trip_on_the_original_request_but_not_a_move_or_unknown() {
    use FailureCode::{SelectionIncompatible, SelectionNotFound};
    let d = open(&db("selection-refusal"));
    let fx = fixture(&d).await;
    for (command, code, id) in [
        (
            Command::StreamSubscribe,
            SelectionNotFound,
            b"missing".as_slice(),
        ),
        (
            Command::StreamUnsubscribe,
            SelectionIncompatible,
            b"unsupported".as_slice(),
        ),
    ] {
        let original = move || {
            let scope = OfferAuthority {
                actor_participant_id: "member".into(),
                actor_epoch: 3,
                initiator_identity: "guest".into(),
            };
            let source = OperationSource {
                conversation_id: "room".into(),
                session_id: "current".into(),
                connection_id: Some("active".into()),
                expected_revision: Some(7),
                authority: Some(match command {
                    Command::StreamSubscribe => OperationAuthority::Subscribe(scope),
                    _ => OperationAuthority::Unsubscribe(scope),
                }),
            };
            let request = AcceptIntent {
                command,
                terminal_reserve: None,
                expires_at: Some(i64::MAX),
                journal: Some(4),
                ..intent(fx, id)
            };
            (source, request)
        };
        let row = d
            .write(move |tx| {
                let (source, request) = original();
                let handle = accepted(tx.accept_with_source(request, Some(&source))?);
                tx.finish(handle, refused(code))
            })
            .await
            .unwrap()
            .value;
        assert_eq!(row.code, Some(code));
        assert_eq!(row.state, OperationState::Failed);
        let again = d
            .write(move |tx| {
                let (source, request) = original();
                tx.accept_with_source(request, Some(&source))
            })
            .await
            .unwrap()
            .value;
        assert!(matches!(again, Accept::Replay(saved) if saved == row));
    }

    let (op, revision) = d
        .write(move |tx| {
            let handle = accepted(tx.accept(intent(fx, b"move"))?);
            for code in [SelectionNotFound, SelectionIncompatible] {
                assert!(matches!(
                    tx.finish_kept(&handle, refused(code)),
                    Err(Error::Invalid(_))
                ));
            }
            let (device, _) = tx.begin_effect_kept(
                &handle,
                EffectIntent {
                    provider: Provider::DeviceSignal,
                    provider_ref: None,
                },
            )?;
            let row = tx.close_operation(
                device.op(),
                OperationState::Committing,
                device.revision(),
                Close::Unknown,
            )?;
            Ok((row.op, row.revision))
        })
        .await
        .unwrap()
        .value;
    for code in [
        SelectionNotFound,
        SelectionIncompatible,
        FailureCode::Interrupted,
    ] {
        let result = d
            .write(move |tx| tx.reconcile_operation(op, revision, refused(code)))
            .await;
        assert!(matches!(result, Err(Error::Invalid(_))));
    }
    d.write(move |tx| tx.reconcile_operation(op, revision, Outcome::Succeeded(None)))
        .await
        .unwrap();
}
