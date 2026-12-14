//! Real active history shares are journal recipients but never an issuer
//! grant. Insufficient space must refuse even the accepted operation.
use super::*;
use connect_durable as d;
use connect_protocol::membership::{
    ContentKind, ContentRef, MembershipAction, MembershipOutcome, MembershipRequest,
};

fn share(f: &Fixture) {
    let extra = f.store.create_identity("late-reader").unwrap();
    let apply = |id: &str, change| {
        let expected_revision = f
            .store
            .membership_snapshot(&f.keys[0], &f.cid)
            .unwrap()
            .revision;
        f.store
            .execute_membership(
                &f.keys[0],
                MembershipRequest {
                    operation_id: id.into(),
                    conversation_id: f.cid.clone(),
                    expected_revision,
                    change,
                },
            )
            .unwrap()
    };
    let MembershipOutcome::Participant { participant, .. } = apply(
        "late-admit",
        MembershipAction::Add {
            identity_id: extra.id,
            kind: IdentityKind::Human,
            role: "participant".into(),
        },
    ) else {
        panic!("added member")
    };
    apply(
        "late-history",
        MembershipAction::ShareHistory {
            participants: vec![participant.participant_id],
            resources: vec![ContentRef {
                kind: ContentKind::Session,
                id: "main-session".into(),
            }],
            provenance: "controlled history fixture".into(),
        },
    );
}

#[tokio::test]
async fn acceptance_requires_history_and_both_operation_events_before_dispatch() {
    for (available, receipts, admitted) in [
        (1, 10, false),
        (5, 10, false),
        (6, 10, false),
        (7, 0, false),
        (7, 1, true),
    ] {
        let mut f = Fixture::new();
        f.apply(0, f.invite());
        f.accept(1, 0);
        share(&f);
        let used = f
            .store
            .connection()
            .unwrap()
            .query_row(
                "SELECT (SELECT COUNT(*) FROM journal)+(SELECT COUNT(*) FROM task_events)",
                [],
                |r| r.get::<_, u64>(0),
            )
            .unwrap();
        f.store.limits.journal_events = used + available;
        f.store.limits.operation_receipts = receipts;
        let writer = super::end_projection::open(&f.store);
        let actor = f.ids[1].clone();
        let tenant = f.store.identity_durable_keys(&actor).unwrap().tenant_id;
        let issuer = d::OfferAuthority {
            actor_participant_id: f.pids[1].clone(),
            actor_epoch: 1,
            initiator_identity: actor.clone(),
        };
        let conversation = f.cid.clone();
        let journal = f.store.conversation_key(&conversation).unwrap().unwrap();
        let owner = writer
            .write(move |tx| {
                let tenant = tx.provision_tenant(&tenant)?;
                tx.provision_principal(tenant, &actor)
            })
            .await
            .unwrap()
            .value;
        let result = writer
            .write(move |tx| {
                let input = d::AcceptIntent {
                    owner,
                    operation_id: b"history-end",
                    command: d::Command::SessionEnd,
                    session: None,
                    terminal_reserve: None,
                    expires_at: Some(i64::MAX),
                    journal: Some(journal),
                    digest: &d::session_end_digest(b"test budget"),
                };
                let source = d::OperationSource {
                    conversation_id: conversation,
                    session_id: "main-session".into(),
                    connection_id: None,
                    expected_revision: Some(1),
                    authority: Some(d::OperationAuthority::SessionEnd(issuer)),
                };
                let accepted = tx.accept_with_source(input, Some(&source))?;
                let issuer = source.session_end().unwrap();
                let row = crate::RuntimeJournalEntry::operation(
                    "rt-history-end".into(),
                    issuer.initiator_identity.clone(),
                    source.conversation_id.clone(),
                    "operation_accepted".into(),
                    json!({"operation_id":"history-end","command_type":"session.end",
                        "record_id":"rt-history","state":"accepted","accepted_revision":1})
                    .to_string(),
                    1,
                    Some((issuer.actor_participant_id.clone(), issuer.actor_epoch)),
                );
                let (result, cost) =
                    d::statement_probe::count_here(|| tx.append_transition_journal(&[row]));
                result?;
                assert_eq!(
                    cost.statements, 1,
                    "the accepted event must not repeat quota queries"
                );
                Ok(accepted)
            })
            .await;
        let held = crate::session_control::ending::budget::pending(&f.store.connection().unwrap());
        if admitted {
            assert!(matches!(result.unwrap().value, d::Accept::New(_)));
            assert_eq!(held, (6, 0));
        } else {
            assert!(
                matches!(result, Err(d::Error::Busy)),
                "remaining {available} receipts {receipts}"
            );
            assert_eq!(held, (0, 0));
        }
        assert_eq!(writer.counters().live_operations, i64::from(admitted));
    }
}
