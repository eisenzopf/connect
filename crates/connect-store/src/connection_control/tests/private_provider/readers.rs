//! Who reads a private consultation's transcripts in their own view.
use super::*;
use connect_protocol::{membership::MembershipAction, tasks::*, ContextView, Operation, Outcome};

/// The caller on hold is a person here, so nothing but the private pair keeps
/// the consultation from their own view.
fn person_on_hold() -> ProviderFixture {
    let f = Fixture::with_identity_kinds(
        vec!["audio".into(), "video".into()],
        [
            IdentityKind::External,
            IdentityKind::Ai,
            IdentityKind::System,
        ],
    );
    let (f, sources, command, _) = consultation_reads::fixture_sources(f, false, 3);
    let (origin, execution) = consultation_audiences::execution_controller(&f, command);
    let candidate = consultation_audiences::candidate(&f, &origin);
    let endpoint = ai_endpoint(&f, &candidate);
    (f, sources, candidate, origin, execution, endpoint)
}
fn view_on(store: &Store, cid: &str, key: &str, limit: u32) -> ContextView {
    let Outcome::ContextView(view) = store
        .execute(
            key,
            &Operation::ContextView {
                conversation_id: cid.into(),
                limit,
            },
        )
        .unwrap()
    else {
        panic!("context")
    };
    view
}
/// Shown and counted items of one full view.
fn total(view: &ContextView) -> u64 {
    view.items.len() as u64 + view.omitted
}
fn shows(view: &ContextView, text: &str) -> bool {
    view.items.iter().any(|item| item.body.contains(text))
}
fn narrowed(f: &Fixture, actor: usize, recipients: Vec<String>) -> String {
    let identity = f.store.revalidate(&f.keys[actor]).unwrap().identity_id;
    f.store
        .issue(
            &identity,
            Scope::collaboration(recipients),
            crate::now() + 600,
        )
        .unwrap()
        .id
}
/// Remove this participant and add the same person again at a later epoch.
fn rejoin(f: &Fixture, index: usize) {
    let member = f.remove_member(index);
    let epoch = member.membership_epoch;
    if index == 2 {
        f.change_member(
            &f.admin,
            "readmit-consultant".into(),
            MembershipAction::Add {
                identity_id: member.identity_id.clone(),
                kind: member.kind,
                role: "participant".into(),
            },
        );
    } else {
        f.readmit_member(member.clone());
    }
    let again = f
        .store
        .membership_snapshot(&f.keys[2], &f.cid)
        .unwrap()
        .participants
        .into_iter()
        .find(|m| m.identity_id == member.identity_id && m.active)
        .unwrap();
    assert!(again.membership_epoch > epoch || again.participant_id != member.participant_id);
}
fn invoke(f: &Fixture, id: &str, permission: TaskPermission, operation: Operation) -> Outcome {
    let owner = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let key = f
        .store
        .issue(&owner, Scope::operator(), crate::now() + 600)
        .unwrap()
        .id;
    let recipients = (0..3)
        .map(|i| f.store.revalidate(&f.keys[i]).unwrap().identity_id)
        .collect();
    let TaskOutcome::Record(task) = f
        .store
        .execute_task(
            &key,
            &TaskRequest::new(TaskCommand::Create {
                request_id: format!("task-{id}"),
                definition: TaskDefinition {
                    conversation_id: f.cid.clone(),
                    scope: TaskScope {
                        sms_enrollments: vec![],
                        operations: vec![permission],
                        recipients,
                    },
                    expires_at: crate::now() + 500,
                    initiating_event_id: None,
                },
            }),
        )
        .unwrap()
    else {
        panic!("task")
    };
    let TaskOutcome::Tool(TaskToolResult::Completed { outcome, .. }) = f
        .store
        .execute_task(
            &key,
            &TaskRequest::new(TaskCommand::Invoke {
                request_id: format!("invoke-{id}"),
                task_id: task.id,
                step_id: "read".into(),
                operation: Box::new(operation),
                reply_to: None,
                wait_for_reply: false,
            }),
        )
        .unwrap()
    else {
        panic!("tool")
    };
    *outcome
}

#[test]
fn a_person_recalls_their_own_private_transcripts_and_nobody_else_counts_them() {
    let (f, sources, candidate, origin, _, endpoint) = person_on_hold();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let receipt = delivered(&f, &context);
    let before: Vec<_> = f
        .keys
        .iter()
        .map(|key| view_on(&f.store, &f.cid, key, 100))
        .collect();
    // The assistant's words need the credential to reach the assistant.
    let remote = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    let narrow = narrowed(&f, 0, vec![remote]);
    let narrow_before = view_on(&f.store, &f.cid, &narrow, 100);
    for (id, role, text) in [
        ("one", "user", "private question"),
        ("two", "assistant", "private answer"),
    ] {
        f.store
            .record_private_provider_transcript(&context, &receipt, id, role, "final", text)
            .unwrap()
            .unwrap();
    }
    let owner = view_on(&f.store, &f.cid, &f.keys[0], 100);
    assert!(shows(&owner, "private question") && shows(&owner, "private answer"));
    assert_eq!(total(&owner), total(&before[0]) + 2);
    // A page that stops after the newest one still counts the other.
    let newest = view_on(&f.store, &f.cid, &f.keys[0], 1);
    assert!(shows(&newest, "private answer"));
    assert_eq!(total(&newest), total(&owner));
    // The caller on hold, the AI consultant's own provider memory and the
    // party outside the pair are exactly as before, watermark included.
    for (key, before) in f.keys.iter().zip(&before).skip(1) {
        assert_eq!(&view_on(&f.store, &f.cid, key, 100), before);
    }
    let narrow = view_on(&f.store, &f.cid, &narrow, 100);
    assert!(shows(&narrow, "private question") && !shows(&narrow, "private answer"));
    assert_eq!(total(&narrow), total(&narrow_before) + 1);

    let Outcome::ContextView(task) = invoke(
        &f,
        "view",
        TaskPermission::ContextView,
        Operation::ContextView {
            conversation_id: f.cid.clone(),
            limit: 100,
        },
    ) else {
        panic!("context")
    };
    assert!(!shows(&task, "private question") && !shows(&task, "private answer"));
    assert_eq!(total(&task), total(&before[0]));
    assert!(task.deliveries.is_empty());

    {
        // Both original parties have the transcripts at their own appearance;
        // only a recipient or a delegate makes that index unavailable. A human
        // consultant is read exactly like the owner.
        use crate::messages::journal::providers::{context_messages, PrivateSource};
        let ai = f.store.revalidate(&f.keys[2]).unwrap();
        let c = f.store.connection().unwrap();
        let mut member = crate::audience::member(&c, &ai.identity_id, &f.cid, true).unwrap();
        let read = |member: &_, listeners: &[_], delegate, private| {
            context_messages(
                &c,
                &ai,
                delegate,
                member,
                listeners,
                private,
                1,
                i64::MAX,
                100,
            )
        };
        let public = read(&member, &[], None, PrivateSource::Excluded).unwrap().0;
        let own = read(&member, &[], None, PrivateSource::Own).unwrap();
        assert_eq!(own.0, public + 2);
        assert!(read(&member, &[], Some(&ai), PrivateSource::Own).is_err());
        let listener = member.clone();
        assert!(read(&member, &[listener], None, PrivateSource::Own).is_err());
        member.membership_epoch += 1;
        assert_eq!(read(&member, &[], None, PrivateSource::Own).unwrap().0, 0);
    }

    let (cid, key) = (f.cid.clone(), f.keys.clone());
    let next = f.restart();
    let again = view_on(&next.store, &cid, &key[0], 100);
    assert_eq!(again.items, owner.items);
    assert_eq!(
        (again.omitted, again.watermark),
        (owner.omitted, owner.watermark)
    );
    let remote = view_on(&next.store, &cid, &key[1], 100);
    assert_eq!(
        (remote.items, remote.omitted),
        (before[1].items.clone(), before[1].omitted)
    );
}

#[test]
fn a_later_membership_epoch_recalls_no_private_transcript_of_an_earlier_one() {
    for index in [0, 1] {
        let (f, sources, candidate, origin, _, endpoint) = person_on_hold();
        let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
        let receipt = delivered(&f, &context);
        f.store
            .record_private_provider_transcript(
                &context,
                &receipt,
                "one",
                "user",
                "final",
                "private question",
            )
            .unwrap()
            .unwrap();
        let view = || view_on(&f.store, &f.cid, &f.keys[index], 100);
        assert_eq!(shows(&view(), "private question"), index == 0);
        rejoin(&f, index);
        assert!(!shows(&view(), "private question"));
        assert_eq!(view().omitted, 0);
    }
}
