use super::{effect_helpers::*, fixture::Fixture, sms_fixture::*};
use crate::Store;
use connect_protocol::{tasks::*, Operation};

#[test]
fn task_dispatch_uses_its_selected_purpose_for_owner_and_invocation() {
    for invocation in [false, true] {
        let (f, human) = setup();
        let task = Fixture::record(
            f.run(&create(&f, &human, "task", vec![reference()]))
                .unwrap(),
        );
        let request = send(&f, &task, "send", "Please review the draft", false);
        if invocation {
            f.store
                .execute_task_invocation(&handle(&f, &task), &request)
                .unwrap();
        } else {
            f.run(&request).unwrap();
        }
        assert!(f.store.claim_provider_job().unwrap().is_some());
        assert_eq!(
            decision(&f),
            // No refusal is recorded, and the claim names the selected grant.
            (
                "sending".into(),
                None,
                Some("reviewed:selected".into())
            )
        );
    }
}
#[test]
fn task_without_sms_ceiling_cannot_borrow_conversation_enrollment() {
    let (f, human) = setup();
    let task = Fixture::record(f.run(&create(&f, &human, "task", vec![])).unwrap());
    f.run(&send(
        &f,
        &task,
        "send",
        "Native message remains useful",
        false,
    ))
    .unwrap();
    assert!(f.store.claim_provider_job().unwrap().is_none());
    assert_eq!(decision(&f).1.as_deref(), Some("task-sms-purpose-required"));
    assert_eq!(count(&f, "messages"), 1);
    assert!(f
        .run(&TaskRequest::new(TaskCommand::Recall {
            task_id: task.id,
            after: None,
            limit: 10
        }))
        .is_ok());
    // Existing non-task clients retain Gate 3's reviewed enrollment policy.
    f.store
        .execute(
            &f.key.id,
            &Operation::Send {
                request_id: "ordinary".into(),
                conversation_id: f.cid.clone(),
                message: connect_protocol::messages::MessageDraft::text_all(
                    "Requested ordinary send",
                ),
            },
        )
        .unwrap();
    assert!(f.store.claim_provider_job().unwrap().is_some());
}
#[test]
fn wrong_or_missing_reviewed_purpose_rolls_back_admission() {
    let (f, human) = setup();
    for missing in [false, true] {
        let mut r = reference();
        if missing {
            r.grant_id = "missing".into();
        } else {
            r.purpose = "Unreviewed task".into();
        }
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        assert_eq!(
            f.run(&create(&f, &human, "task", vec![r]))
                .unwrap_err()
                .code,
            "forbidden"
        );
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    }
}
#[test]
fn enrollment_for_another_conversation_cannot_be_attached_to_the_task() {
    let (f, human) = setup();
    let connect_protocol::Outcome::Conversation(other) = f
        .store
        .execute(
            &f.key.id,
            &Operation::Create {
                request_id: "other-conversation".into(),
                request: connect_protocol::conversations::CreateRequest::persistent(vec![
                    human.clone()
                ]),
            },
        )
        .unwrap()
    else {
        panic!("conversation")
    };
    let mut request = create(&f, &human, "task", vec![reference()]);
    let TaskCommand::Create { definition, .. } = &mut request.command else {
        panic!("create")
    };
    definition.conversation_id = other.id;
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(f.run(&request).unwrap_err().code, "forbidden");
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
}
#[test]
fn removal_and_stale_lease_cannot_fall_back_to_another_eligible_purpose() {
    for unavailable in 0..3 {
        let (f, human) = setup();
        let task = Fixture::record(
            f.run(&create(&f, &human, "task", vec![reference()]))
                .unwrap(),
        );
        f.run(&send(&f, &task, "send", "Requested draft", false))
            .unwrap();
        match unavailable {
            0 => f.store.expire_sms_authorities().unwrap(),
            1 => refresh(&f, 2, false),
            _ => (),
        }
        // The third case: the selected grant's own time has passed. Saved
        // evidence cannot be changed, so the claim is made after its expiry.
        // The source's lease (90 seconds) is renewed at that later time with
        // the same evidence, so the grant's expiry is the only thing passed.
        let late = (unavailable == 2).then(|| crate::test_clock::Clock::at(f.now + 120));
        if unavailable == 2 {
            refresh(&f, 1, true);
        }
        assert!(f.store.claim_provider_job().unwrap().is_none());
        assert_eq!(
            decision(&f).1.as_deref(),
            Some("task-sms-enrollment-unavailable")
        );
        drop(late);
        // SMS unavailability is not revocation of task history/native authority.
        assert!(f
            .run(&TaskRequest::new(TaskCommand::Recall {
                task_id: task.id,
                after: None,
                limit: 10
            }))
            .is_ok());
    }
}
#[test]
fn stop_and_start_do_not_revive_the_old_effect_or_cancel_the_task() {
    let (f, human) = setup();
    let task = Fixture::record(
        f.run(&create(&f, &human, "task", vec![reference()]))
            .unwrap(),
    );
    let old = send(&f, &task, "old", "Requested draft", false);
    f.run(&old).unwrap();
    f.store
        .receive_sms_control("stop", "stop-digest", PHONE, SENDER, "STOP", f.now)
        .unwrap();
    assert!(f.store.claim_provider_job().unwrap().is_none());
    assert_eq!(decision(&f).0, "cancelled");
    f.store
        .receive_sms_control("start", "start-digest", PHONE, SENDER, "START", f.now + 1)
        .unwrap();
    assert!(f.run(&old).is_err()); // retained provider failure; never redispatch
    assert!(f.store.claim_provider_job().unwrap().is_none());
    f.run(&send(
        &f,
        &task,
        "new",
        "A newly authorized follow-up",
        false,
    ))
    .unwrap();
    assert!(f.store.claim_provider_job().unwrap().is_some());
    assert_eq!(count(&f, "provider_jobs"), 2);
    assert_eq!(
        Fixture::record(
            f.run(&TaskRequest::new(TaskCommand::Get { task_id: task.id }))
                .unwrap()
        )
        .state,
        TaskState::Running
    );
}

#[test]
fn the_receipts_of_a_held_back_text_name_connects_own_record() {
    use connect_protocol::{receipts::DeliveryState, Outcome};
    let (f, _) = setup();
    let write = |id: &str| super::recall_helpers::send(&f, &f.cid, id, "Requested draft");
    // One text waits when STOP arrives. The other is written after it.
    let waiting = write("waiting");
    f.store
        .receive_sms_control("stop", "stop-digest", PHONE, SENDER, "STOP", f.now)
        .unwrap();
    let later = write("later");
    assert!(f.store.claim_provider_job().unwrap().is_none());
    let told: Vec<_> = [waiting, later]
        .into_iter()
        .map(|message_id| {
            let read = Operation::MessageReceipts {
                conversation_id: f.cid.clone(),
                message_id,
                after: None,
                limit: 10,
            };
            let Outcome::MessageReceipts(page) = f.store.execute(&f.key.id, &read).unwrap() else {
                panic!("receipts")
            };
            let mut texts = page
                .receipts
                .into_iter()
                .filter(|r| r.channel == "provider");
            let text = texts.next().unwrap();
            assert!(texts.next().is_none());
            (text.state, text.provenance)
        })
        .collect();
    let held_back = (DeliveryState::Failed, "journal".to_owned());
    assert_eq!(told, [held_back.clone(), held_back]);
}

#[test]
fn start_cannot_restore_a_cancelled_sms_task_or_its_invocation() {
    let (f, human) = setup();
    let task = Fixture::record(
        f.run(&create(&f, &human, "task", vec![reference()]))
            .unwrap(),
    );
    let invocation = handle(&f, &task);
    let request = send(&f, &task, "send", "Requested draft", false);
    f.store
        .execute_task_invocation(&invocation, &request)
        .unwrap();
    f.run(&TaskRequest::new(TaskCommand::Cancel {
        request_id: "cancel".into(),
        task_id: task.id.clone(),
        reason: None,
    }))
    .unwrap();
    f.store
        .receive_sms_control("start", "start-digest", PHONE, SENDER, "START", f.now)
        .unwrap();
    assert!(f.store.claim_provider_job().unwrap().is_none());
    assert_eq!(decision(&f).0, "cancelled");
    assert_eq!(
        f.store
            .execute_task_invocation(&invocation, &request)
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        f.run(&send(&f, &task, "new", "Still forbidden", false))
            .unwrap_err()
            .code,
        "forbidden"
    );
}
#[test]
fn sms_storage_failure_preserves_pending_job_without_dispatch_ack() {
    let (f, human) = setup();
    let task = Fixture::record(
        f.run(&create(&f, &human, "task", vec![reference()]))
            .unwrap(),
    );
    f.run(&send(&f, &task, "send", "Requested draft", false))
        .unwrap();
    f.store
        .connection()
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER test_fault BEFORE INSERT ON durable_journal_facts
             BEGIN SELECT RAISE(ABORT,'test fault'); END;",
        )
        .unwrap();
    assert_eq!(
        f.store.claim_provider_job().unwrap_err().code,
        "storage-unavailable"
    );
    assert_eq!(decision(&f).0, "pending");
}
