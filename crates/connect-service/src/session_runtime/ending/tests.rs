//! Use a real shared Store and durable file, then reopen with a different
//! process epoch. The client event reader must see just the original facts.
use super::*;
use crate::session_runtime::{
    durable_keys::provision,
    durable_open::{test_config, TestStore},
    replace_recovery::recover_unfinished,
};
use connect_protocol::{Operation, Outcome};
use serde_json::json;

fn open(path: &std::path::Path, epoch: u64) -> durable::Durable {
    durable::Durable::open(path, test_config(epoch)).unwrap()
}

mod event_order;
mod local;
mod physical;
#[cfg(feature = "test-support")]
mod receipt;
mod restart_fence;
mod rollback;

fn invitation(world: &TestStore) -> Request {
    Request {
        operation_id: "open".into(),
        conversation_id: world.conversation.clone(),
        session_id: "solo".into(),
        expected_revision: None,
        by_participant: None,
        action: Action::Invite {
            participants: vec![],
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: json!({"audio":["g.711-mu"]}),
        },
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_reports_the_bound_end_original_without_another_dispatch() {
    for dispatched in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ending.sqlite");
        let world = TestStore::create(&path);
        let invite = invitation(&world);
        let response = world
            .store
            .execute(
                &world.key,
                &Operation::SessionControl {
                    request: invite.clone(),
                },
            )
            .unwrap();
        let Outcome::SessionControl(initial) = response else {
            panic!("Session opening")
        };
        let d = open(&path, 1);
        let keys = provision(&world.store, &d, &world.owner).await.unwrap();
        let principal =
            durable::PrincipalKey::new(durable::TenantKey::new(keys.tenant), keys.principal);
        let member = world
            .store
            .membership_snapshot(&world.key, &world.conversation)
            .unwrap()
            .participants
            .into_iter()
            .find(|m| m.identity_id == world.owner)
            .unwrap();
        let issuer = durable::OfferAuthority {
            actor_participant_id: member.participant_id.clone(),
            actor_epoch: member.membership_epoch,
            initiator_identity: world.owner.clone(),
        };
        let command = Request {
            operation_id: "end-original".into(),
            expected_revision: Some(initial.session.topology_revision),
            by_participant: Some(member.participant_id),
            action: Action::End {
                reason_code: 200,
                reason: "cleared".into(),
            },
            ..invite
        };
        let prepare = |request| {
            Admission::new(
                principal,
                issuer.clone(),
                request,
                vec![world.owner.clone()],
                world.conversation_k,
                i64::MAX,
            )
            .map(Arc::new)
        };
        let mut wrong = command.clone();
        wrong.by_participant = Some("other".into());
        assert!(prepare(wrong).is_err());
        let plan = prepare(command.clone()).unwrap();
        let cursor = world.cursor();
        let journal = world.store.clone();
        let Reservation::New(handle) = plan.clone().reserve(&d, journal.clone()).await.unwrap()
        else {
            panic!("initial acceptance")
        };
        let key = handle.op();
        let id = d.ids().encode(key);
        let mut other = command;
        other.action = Action::End {
            reason_code: 486,
            reason: "different".into(),
        };
        assert!(matches!(
            prepare(other).unwrap().reserve(&d, journal.clone()).await,
            Err(durable::Error::Conflict(_))
        ));
        if dispatched {
            let (handle, effect) = d
                .write(move |tx| {
                    tx.begin_effect_kept(
                        &handle,
                        durable::EffectIntent {
                            provider: durable::Provider::DeviceSignal,
                            provider_ref: None,
                        },
                    )
                })
                .await
                .unwrap()
                .value;
            d.control_signal(&handle, effect).unwrap();
        }
        d.close();
        let d = open(&path, 2);
        let recovered = recover_unfinished(
            &d,
            journal.clone(),
            chrono::Utc::now().timestamp_millis() as u64,
        )
        .await
        .unwrap();
        assert_eq!(recovered.effects, usize::from(dispatched));
        assert!(recovered.teardown.is_empty() && recovered.rehold.is_empty());
        let [row] = recovered.closed.as_slice() else {
            panic!("one Session close-out")
        };
        assert_eq!(row.op, key);
        assert_eq!(
            row.status().unwrap(),
            if dispatched {
                durable::Status::Unknown
            } else {
                durable::Status::Interrupted
            }
        );
        let events = world.operation_events(&cursor);
        assert_eq!(events.len(), 2);
        for item in &events {
            assert_eq!(item["operation_id"], "end-original");
            assert_eq!(item["session_id"], "solo");
            assert!(item["connection_id"].is_null());
            assert_eq!(item["data"]["data"]["record_id"], id);
        }
        assert_eq!(
            events[1]["data"]["data"]["state"],
            if dispatched { "unknown" } else { "failed" }
        );
        let again = recover_unfinished(
            &d,
            journal.clone(),
            chrono::Utc::now().timestamp_millis() as u64,
        )
        .await
        .unwrap();
        assert!(again.closed.is_empty());
        let session = connect_session_runtime::SessionId::new("solo").unwrap();
        assert_eq!(recovered.unresolved_ends.contains(&session), dispatched);
        assert_eq!(again.unresolved_ends, recovered.unresolved_ends);
        // Each read seals a fresh cursor. Verify both positions by
        // resuming the journal, then compare every other field exactly.
        let mut resumed = world.operation_events(&cursor);
        assert_eq!(resumed.len(), events.len());
        for (index, (old, new)) in events.iter().zip(&mut resumed).enumerate() {
            let old_position = old["cursor"].as_str().unwrap();
            let new_position = new["cursor"].as_str().unwrap();
            assert_ne!(old_position, new_position);
            for position in [old_position, new_position] {
                let tail = world.operation_events(position);
                assert_eq!(tail.len(), events.len() - index - 1);
                for (mut actual, expected) in tail.into_iter().zip(&events[index + 1..]) {
                    actual["cursor"] = expected["cursor"].clone();
                    assert_eq!(&actual, expected);
                }
            }
            new["cursor"] = old["cursor"].clone();
            assert_eq!(new, old);
        }
        let retry = plan.reserve(&d, journal.clone()).await.unwrap();
        match retry {
            Reservation::Replay(stored) => assert!(dispatched && &stored == row),
            Reservation::New(next) => {
                assert!(!dispatched && next.op() == key && next.revision() > row.revision)
            }
        }
        d.close();
    }
}
