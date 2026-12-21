//! Public Conversation behavior with historical timestamps and ambiguous physical Session state.
use crate::changed_rows::Changed as _;
use crate::{AuthorityMode, AuthorityScope, Scope, Store};
use connect_protocol::{conversations::*, Limits, Operation, Outcome};
use rusqlite::params;
#[path = "../../tests/common/conversation_control.rs"]
mod common;
use common::Fixture;

impl Fixture {
    fn writer(&self, cid: &str) -> crate::installation_ownership::ConnectionGuard<'_> {
        let scopes = [
            AuthorityScope::conversation(cid, AuthorityMode::Write).unwrap(),
            AuthorityScope::identity(&self.owner, AuthorityMode::Write).unwrap(),
            AuthorityScope::identity(&self.peer, AuthorityMode::Write).unwrap(),
        ];
        let held = self.store.try_acquire_authority(&scopes).unwrap();
        self.store.connection_with_authority(&held).unwrap()
    }
    fn set_opened_at(&self, cid: &str, timestamp: i64) {
        assert_eq!(
            self.writer(cid)
                .execute(
                    "UPDATE conversations SET opened_at=?2 WHERE id=?1",
                    params![cid, timestamp]
                )
                .unwrap(),
            1
        );
    }
}

#[test]
fn conversation_idle_policy_default_and_persistent_inert_configuration() {
    let f = Fixture::new(Limits::default());
    let mut ephemeral = f.input();
    ephemeral.policy = ConversationPolicy::Ephemeral;
    let e = f.create("ephemeral", ephemeral);
    assert_eq!(e.idle_close_secs, Some(60));
    let mut p = f.input();
    p.idle_close_secs = Some(1);
    let persistent = f.create("persistent", p);
    let old_open = chrono::Utc::now().timestamp() - 120;
    f.set_opened_at(&e.id, old_open);
    f.set_opened_at(&persistent.id, old_open);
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
    f.set_opened_at(&v.id, 1);
    f.writer(&v.id)
        .execute(
            "UPDATE sessions SET state='unknown',updated_at=1 WHERE id=?1 AND conversation_id=?2",
            params![session.id, v.id],
        )
        .changed();
    assert_eq!(
        f.close("close", &v.id, Default::default())
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(f.store.expire_idle_conversations(32).unwrap(), 0);
    f.writer(&v.id)
        .execute(
            "UPDATE sessions SET state='ended',updated_at=1 WHERE id=?1 AND conversation_id=?2",
            params![session.id, v.id],
        )
        .changed();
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
    assert_eq!(
        f.sql()
            .query_row("SELECT COUNT(*) FROM conversations", [], |r| r
                .get::<_, u64>(0))
            .unwrap(),
        1
    );
    f.set_opened_at(&v.id, 1);
    assert_eq!(
        f.store.expire_idle_conversations(32).unwrap_err().code,
        "capacity-exceeded"
    );
    assert_eq!(
        f.sql()
            .query_row(
                "SELECT COUNT(*) FROM conversations WHERE closed=1",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
        0
    );
}

#[test]
fn conversation_list_time_participant_tenant_and_recipient_filters_are_current() {
    let f = Fixture::new(Limits::default());
    let one = f.create("one", f.input());
    let two = f.create("two", f.input());
    f.set_opened_at(&one.id, 100);
    f.set_opened_at(&two.id, 200);
    let query = ListQuery {
        filter: ListFilter {
            since: chrono::DateTime::from_timestamp(150, 1),
            until: chrono::DateTime::from_timestamp(200, 0),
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
    f.set_opened_at(&first.id, 1);
    f.set_opened_at(&second.id, 1);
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
