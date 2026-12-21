//! Public Conversation behavior with historical timestamps and ambiguous physical Session state.
use crate::{test_clock::Clock, Scope, Store};
use connect_protocol::{conversations::*, Limits, Operation, Outcome};
#[path = "../../tests/common/conversation_control.rs"]
mod common;
use common::Fixture;

#[test]
fn conversation_idle_policy_default_and_persistent_inert_configuration() {
    let f = Fixture::new(Limits::default());
    let now = crate::now();
    let clock = Clock::at(now);
    let mut ephemeral = f.input();
    ephemeral.policy = ConversationPolicy::Ephemeral;
    let e = f.create("ephemeral", ephemeral);
    assert_eq!(e.idle_close_secs, Some(60));
    let mut p = f.input();
    p.idle_close_secs = Some(1);
    let persistent = f.create("persistent", p);
    clock.set(now + 120);
    assert_eq!(f.store.expire_idle_conversations(32).unwrap(), 1);
    assert!(
        f.create("ephemeral", {
            let mut r = f.input();
            r.policy = ConversationPolicy::Ephemeral;
            r
        })
        .closed
    );
    assert!(
        !f.create("persistent", {
            let mut r = f.input();
            r.idle_close_secs = Some(1);
            r
        })
        .closed
    );
    assert_eq!(f.store.expire_idle_conversations(32).unwrap(), 0);
    assert_eq!(
        f.store
            .list_conversations(&f.token, ListQuery::default())
            .unwrap()
            .conversations[0]
            .id,
        persistent.id
    );
}

#[test]
fn conversation_unknown_session_blocks_explicit_and_idle_close() {
    let f = Fixture::new(Limits::default());
    let mut r = f.input();
    r.policy = ConversationPolicy::Ephemeral;
    r.idle_close_secs = Some(1);
    let host = f.store.task_media_host_observed_for_test();
    let now = crate::now();
    let clock = Clock::at(now);
    let v = f.create("ephemeral", r);
    let Outcome::Session(session) = f
        .store
        .execute(
            &f.token,
            &Operation::SessionInvite {
                request_id: "invite-for-unknown".into(),
                conversation_id: v.id.clone(),
                participant_id: f.peer.clone(),
                media: vec!["audio".into()],
            },
        )
        .unwrap()
    else {
        panic!("expected invited Session");
    };
    let mut roster = host.roster_before_removal(&f.token, &v.id, &session.id);
    roster.session.state = "unknown".into();
    roster.session.revision += 1;
    f.store.publish_runtime_roster(roster).unwrap();
    clock.set(now + 2);
    assert_eq!(
        f.store.check_idle_conversation(&v.id).unwrap(),
        crate::IdleDecision::Blocked
    );
    // The UCTP conversation.close contract admits an explicit close with unresolved
    // children, but only the owner may settle it. No final event or closed
    // state can be produced by the ordinary Store mutation path.
    let close = Operation::Close {
        request_id: "close".into(),
        conversation_id: v.id.clone(),
        options: Default::default(),
    };
    {
        let (proof, snapshot, _cut) = f
            .store
            .admit_conversation_close(&f.token, &close, None)
            .unwrap();
        assert!(proof.current());
        assert!(!snapshot.closed);
    }
    let original = f
        .sql()
        .query_row("SELECT COUNT(*) FROM main.durable_journal_facts", [], |r| {
            r.get::<_, u64>(0)
        })
        .unwrap();
    assert_eq!(
        f.store.execute(&f.token, &close).unwrap_err().code,
        "storage-unavailable"
    );
    assert_eq!(
        f.sql()
            .query_row("SELECT COUNT(*) FROM main.durable_journal_facts", [], |r| r
                .get::<_, u64>(0))
            .unwrap(),
        original
    );
    let live = f
        .store
        .list_conversations(&f.token, ListQuery::default())
        .unwrap()
        .conversations;
    assert_eq!(live.len(), 1);
    assert!(!live[0].closed);
    assert_eq!(f.store.expire_idle_conversations(32).unwrap(), 0);
    let mut settled = host.roster_before_removal(&f.token, &v.id, &session.id);
    settled.session.state = "ended".into();
    settled.session.revision += 2;
    settled.session.updated_at = now + 2;
    f.store.publish_runtime_roster(settled).unwrap();
    clock.set(now + 4);
    assert_eq!(f.store.expire_idle_conversations(32).unwrap(), 1);
}

#[test]
fn conversation_journal_capacity_rolls_back_create_and_idle_close() {
    let f = Fixture::new(Limits {
        journal_events: 2,
        ..Limits::default()
    });
    let mut r = f.input();
    r.policy = ConversationPolicy::Ephemeral;
    r.idle_close_secs = Some(1);
    let now = crate::now();
    let clock = Clock::at(now);
    let v = f.create("one", r);
    assert_eq!(
        f.store
            .execute(
                &f.token,
                &Operation::Create {
                    request_id: "two".into(),
                    request: f.input()
                }
            )
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    let visible = || {
        f.store
            .list_conversations(&f.token, ListQuery::default())
            .unwrap()
            .conversations
    };
    let before = visible();
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].id, v.id);
    assert!(!before[0].closed);
    assert_eq!(
        f.sql()
            .query_row("SELECT COUNT(*) FROM main.conversations", [], |r| r
                .get::<_, u64>(0))
            .unwrap(),
        0
    );
    clock.set(now + 1);
    assert_eq!(
        f.store.expire_idle_conversations(32).unwrap_err().code,
        "capacity-exceeded"
    );
    let after = visible();
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].id, v.id);
    assert!(!after[0].closed);
    assert_eq!(f.store.idle_deadlines_after(0).unwrap().len(), 1);
}

#[test]
fn conversation_list_time_participant_tenant_and_recipient_filters_are_current() {
    let f = Fixture::new(Limits::default());
    let now = crate::now();
    let clock = Clock::at(now);
    let one = f.create("one", f.input());
    clock.set(now + 100);
    let two = f.create("two", f.input());
    let query = ListQuery {
        filter: ListFilter {
            since: chrono::DateTime::from_timestamp(now + 50, 1),
            until: chrono::DateTime::from_timestamp(now + 100, 0),
            ..Default::default()
        },
        ..Default::default()
    };
    let page = f.store.list_conversations(&f.token, query).unwrap();
    assert_eq!(page.conversations.len(), 1);
    assert_eq!(page.conversations[0].id, two.id);
    let pid = one
        .participants
        .iter()
        .find(|p| p.identity_id == f.peer)
        .unwrap()
        .participant_id
        .clone();
    let q = ListQuery {
        filter: ListFilter {
            participant_id: Some(pid),
            ..Default::default()
        },
        ..Default::default()
    };
    assert_eq!(
        f.store
            .list_conversations(&f.token, q)
            .unwrap()
            .conversations[0]
            .id,
        one.id
    );
    assert_eq!(
        f.store
            .list_conversations(
                &f.token,
                ListQuery {
                    filter: ListFilter {
                        tenant_id: Some("tnt_foreign".into()),
                        ..Default::default()
                    },
                    ..Default::default()
                }
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    let token = f
        .store
        .issue(
            &f.owner,
            Scope::messaging(vec![]),
            chrono::Utc::now().timestamp() + 300,
        )
        .unwrap()
        .id;
    let page = f
        .store
        .list_conversations(&token, ListQuery::default())
        .unwrap();
    assert!(page
        .conversations
        .iter()
        .all(|c| c.participants.len() == 1 && c.participants[0].identity_id == f.owner));
    assert_eq!(
        f.store
            .list_conversations(
                &token,
                ListQuery {
                    filter: ListFilter {
                        identity_id: Some(f.peer),
                        ..Default::default()
                    },
                    ..Default::default()
                }
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
}

#[test]
fn keyed_idle_deadline_rehydrates_and_rechecks_current_activity_without_closing_other_conversations(
) {
    use crate::IdleDecision;
    let f = Fixture::new(Limits::default());
    let now = crate::now();
    let clock = Clock::at(now);
    let mut ephemeral = f.input();
    ephemeral.policy = ConversationPolicy::Ephemeral;
    ephemeral.idle_close_secs = Some(120);
    let first = f.create("first", ephemeral.clone());
    let second = f.create("second", ephemeral);
    let persistent = f.create("persistent", f.input());
    let deadlines = f.store.idle_deadlines_after(0).unwrap();
    assert_eq!(deadlines.len(), 2);
    assert_eq!(deadlines[0].1, first.id);
    assert_eq!(deadlines[1].1, second.id);
    assert!(f
        .store
        .idle_deadlines_after(deadlines[1].0)
        .unwrap()
        .is_empty());
    assert_eq!(
        f.store.check_idle_conversation(&first.id).unwrap(),
        IdleDecision::Later(deadlines[0].2)
    );
    assert_eq!(
        f.store.check_idle_conversation(&persistent.id).unwrap(),
        IdleDecision::Inactive
    );
    clock.set(now + 120);
    assert_eq!(
        f.store.check_idle_conversation(&second.id).unwrap(),
        IdleDecision::Closed
    );
    assert_eq!(
        f.store.check_idle_conversation(&second.id).unwrap(),
        IdleDecision::Inactive
    );
    let rows = f.store.idle_deadlines_after(0).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1, first.id);
    assert_eq!(
        f.store.check_idle_conversation(&first.id).unwrap(),
        IdleDecision::Closed
    );
}
