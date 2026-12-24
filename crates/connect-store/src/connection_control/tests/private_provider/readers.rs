//! Who reads a private consultation's receipts and transcripts, and where
//! each one lies among everything else that person may read.
use super::*;
use connect_protocol::{
    membership::MembershipAction, tasks::*, ContextDeliveryPage, ContextView, Operation, Outcome,
};

fn page_on(
    store: &Store,
    cid: &str,
    key: &str,
    before: Option<&str>,
    limit: u32,
) -> ContextDeliveryPage {
    let Outcome::ContextDeliveries(page) = store
        .execute(
            key,
            &Operation::ContextDeliveries {
                conversation_id: cid.into(),
                before: before.map(str::to_owned),
                limit,
            },
        )
        .unwrap()
    else {
        panic!("receipts")
    };
    page
}
/// Every receipt this credential can reach, and the cursors on the way.
fn walk(store: &Store, cid: &str, key: &str, limit: u32) -> (Vec<String>, Vec<String>) {
    let (mut ids, mut cursors) = (vec![], vec![]);
    loop {
        let page = page_on(store, cid, key, cursors.last().map(String::as_str), limit);
        assert!(page.deliveries.len() <= limit as usize);
        ids.extend(page.deliveries.into_iter().map(|d| d.id));
        match page.next {
            Some(next) => cursors.push(next),
            None => return (ids, cursors),
        }
    }
}
/// The caller on hold is a person here, so nothing but the private pair keeps
/// the consultation from their own view.
pub(super) fn person_on_hold() -> ProviderFixture {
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
/// The position sealed in one member's receipt cursor.
fn position(f: &Fixture, actor: usize, cursor: &str) -> i64 {
    let identity = f.store.revalidate(&f.keys[actor]).unwrap().identity_id;
    crate::cursor::decode(
        &f.store.connection().unwrap(),
        &identity,
        &format!("context-deliveries:{}", f.cid),
        Some(cursor),
    )
    .unwrap()
}
/// One ordinary Session receipt of this member, from the same journal.
fn ordinary(f: &Fixture, actor: usize, id: &str) {
    let owner = f.store.revalidate(&f.keys[actor]).unwrap().identity_id;
    let held = f.controlled_conversation_writer(actor);
    let mut c = f.store.connection_with_authority(&held).unwrap();
    let tx = c
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    crate::assistant_lifecycle::session_context::select(
        &f.store,
        tx,
        id,
        &f.cid,
        "session",
        &owner,
        &f.keys[actor],
        1,
        r#"{"items":[]}"#,
        crate::now() + 60,
    )
    .unwrap();
}
/// The first consultation ends before its provider starts. The same pair then
/// consults again from other connections, with its own reserved context.
fn another_prepared(
    f: &Fixture,
    sources: &[Arc<NativeMediaOrigin>],
    candidate: &Arc<NativeMediaOrigin>,
    first: &NativeConsultationOrigin,
    endpoint: &str,
) -> crate::Result<PrivateProviderContext> {
    assert!(f
        .store
        .fail_native_consultation_initialization(first, "forbidden")?);
    f.retire_offer(candidate);
    let primary = ready_named(f, 0, "another-primary");
    let remote = ready_named(f, 3, "another-remote");
    let command = connect_protocol::transitions::TransitionCommand {
        operation_id: "another-private-context".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some(primary.connection_id().into()),
        expected_revision: f.runtime_session().session.topology_revision,
        intent: connect_protocol::transitions::TransitionIntent::Consult {
            retained_connid: remote.connection_id().into(),
            private_participants: vec![f.pids[0].clone(), f.pids[2].clone()],
            hold_treatment: connect_protocol::transitions::HoldTreatment::Silence,
        },
        payload_extensions: Default::default(),
    };
    f.store
        .admit_transition_command(&f.keys[0], command.clone())?;
    let next = f.store.native_consultation_origin(&f.keys[0], command)?;
    let private = consultation_audiences::candidate_named(f, &next, "another-private-candidate");
    let read = f.store.try_native_consultation_scene_read(
        &next,
        &crate::ConsultationMediaOrigin::Native(remote),
        &[primary, private].map(crate::ConsultationMediaOrigin::Native),
        sources,
        &[],
    )?;
    f.store
        .prepare_private_provider_context(read, &f.keys[0], endpoint)
}
pub(super) fn narrowed(f: &Fixture, actor: usize, recipients: Vec<String>) -> String {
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
pub(super) fn rejoin(f: &Fixture, index: usize) {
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
fn private_receipts_page_in_order_with_ordinary_ones_for_the_original_pair_only() {
    let (f, sources, candidate, origin, _, endpoint) = person_on_hold();
    let names = |ids: &[&str]| ids.iter().map(|v| v.to_string()).collect::<Vec<_>>();
    ordinary(&f, 0, "owner-1");
    ordinary(&f, 1, "remote-1");
    ordinary(&f, 2, "consultant-1");
    let first = prepared(&f, &sources, &candidate, &origin, &endpoint);
    ordinary(&f, 0, "owner-2");
    ordinary(&f, 1, "remote-2");
    let second = another_prepared(&f, &sources, &candidate, &origin, &endpoint).unwrap();
    ordinary(&f, 1, "remote-3");
    ordinary(&f, 2, "consultant-2");
    ordinary(&f, 0, "owner-3");

    let (one, two) = (first.delivery_id(), second.delivery_id());
    let expected = [
        names(&["owner-3", two, "owner-2", one, "owner-1"]),
        names(&["remote-3", "remote-2", "remote-1"]),
        names(&["consultant-2", two, one, "consultant-1"]),
        vec![],
    ];
    let mut walked = vec![];
    for (key, expected) in f.keys.iter().zip(&expected) {
        for limit in [1, 2, 3, 5, 100] {
            let (ids, cursors) = walk(&f.store, &f.cid, key, limit);
            assert_eq!(&ids, expected, "limit {limit}");
            walked.push((key.clone(), limit, ids, cursors));
        }
        let view = view_on(&f.store, &f.cid, key, 100);
        let ids: Vec<_> = view.deliveries.into_iter().map(|d| d.id).collect();
        assert_eq!(&ids, expected);
        assert_eq!(view.deliveries_omitted, 0);
    }
    // The caller on hold counts eight ordinary receipts and no gap: their
    // positions are the same as if no private consultation had taken place.
    let (_, cursors) = walk(&f.store, &f.cid, &f.keys[1], 1);
    assert_eq!(
        cursors
            .iter()
            .map(|c| position(&f, 1, c))
            .collect::<Vec<_>>(),
        [6, 5]
    );
    // A private position is bound to its reader.
    let (_, cursors) = walk(&f.store, &f.cid, &f.keys[0], 2);
    let read = |key: &str| {
        f.store
            .execute(
                key,
                &Operation::ContextDeliveries {
                    conversation_id: f.cid.clone(),
                    before: Some(cursors[0].clone()),
                    limit: 2,
                },
            )
            .map(drop)
    };
    read(&f.keys[0]).unwrap();
    for other in [&f.keys[1], &f.keys[2]] {
        assert_eq!(read(other).unwrap_err().code, "invalid-request");
    }

    // A credential that may not reach the other party reads its own ordinary
    // receipts and does not count the private ones.
    let remote = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    let consultant = f.store.revalidate(&f.keys[2]).unwrap().identity_id;
    let private = [one, two];
    for (recipients, sees) in [(vec![remote], false), (vec![consultant], true)] {
        let key = narrowed(&f, 0, recipients);
        let (ids, _) = walk(&f.store, &f.cid, &key, 2);
        assert!(ids.contains(&"owner-3".to_string()));
        assert_eq!(ids.iter().any(|id| private.contains(&id.as_str())), sees);
        assert_eq!(ids.len(), if sees { 5 } else { 3 });
    }

    // No private receipt enters a task, by either operation.
    let Outcome::ContextDeliveries(page) = invoke(
        &f,
        "receipts",
        TaskPermission::ContextDeliveries,
        Operation::ContextDeliveries {
            conversation_id: f.cid.clone(),
            before: None,
            limit: 100,
        },
    ) else {
        panic!("receipts")
    };
    let ids: Vec<_> = page.deliveries.into_iter().map(|d| d.id).collect();
    assert_eq!(ids, ["owner-3", "owner-2", "owner-1"]);

    // The same order and the same cursors, rebuilt from the journal.
    let cid = f.cid.clone();
    let next = f.restart();
    for (key, limit, ids, cursors) in &walked {
        assert_eq!(
            &walk(&next.store, &cid, key, *limit),
            &(ids.clone(), cursors.clone())
        );
    }
}

#[test]
fn a_view_counts_private_receipts_past_its_page_for_the_original_pair_only() {
    let (f, sources, candidate, origin, _, endpoint) = person_on_hold();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let omitted = |key: &str| view_on(&f.store, &f.cid, key, 100).deliveries_omitted;
    for i in 0..100 {
        ordinary(&f, 0, &format!("owner-{i}"));
        ordinary(&f, 1, &format!("remote-{i}"));
    }
    // The one private receipt is the oldest, so each page ends before it.
    assert_eq!(omitted(&f.keys[0]), 1);
    assert_eq!(omitted(&f.keys[1]), 0);
    let remote = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    assert_eq!(omitted(&narrowed(&f, 0, vec![remote])), 0);
    let page = page_on(&f.store, &f.cid, &f.keys[0], None, 100);
    let last = page_on(&f.store, &f.cid, &f.keys[0], page.next.as_deref(), 100);
    assert_eq!(last.deliveries.len(), 1);
    assert_eq!(last.deliveries[0].id, context.delivery_id());
    assert!(last.next.is_none());
    assert!(page_on(&f.store, &f.cid, &f.keys[1], None, 100)
        .next
        .is_none());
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
    assert_eq!((task.deliveries.len(), task.deliveries_omitted), (100, 0));
}

#[test]
fn a_later_membership_epoch_reads_no_private_receipt_of_an_earlier_one() {
    for index in [0, 1, 2] {
        let (f, sources, candidate, origin, _, endpoint) = person_on_hold();
        let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
        let ids = |key: &str| walk(&f.store, &f.cid, key, 1).0;
        for (key, sees) in f.keys.iter().zip([true, false, true]) {
            assert_eq!(ids(key) == [context.delivery_id()], sees);
        }
        rejoin(&f, index);
        ordinary(&f, index, "after-rejoining");
        assert_eq!(ids(&f.keys[index]), ["after-rejoining"]);
        let view = view_on(&f.store, &f.cid, &f.keys[index], 100);
        assert_eq!((view.deliveries.len(), view.deliveries_omitted), (1, 0));
        // The other original party keeps their epoch and their receipt.
        let other = if index == 0 { 2 } else { 0 };
        assert_eq!(ids(&f.keys[other]), [context.delivery_id()]);
    }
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
