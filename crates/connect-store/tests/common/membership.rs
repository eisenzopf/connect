//! Public membership fixture used by integration and guarded setup tests.
use super::{Scope, Store};
use connect_protocol::{membership::*, provisioning::IdentityKind, Limits, Operation, Outcome};
use rusqlite::Connection;
use std::sync::Arc;

pub(super) struct Fixture {
    pub(super) _dir: tempfile::TempDir,
    pub(super) store: Arc<Store>,
    pub(super) ids: Vec<String>,
    pub(super) keys: Vec<String>,
    pub(super) cid: String,
}
impl Fixture {
    pub(super) fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default())
                .unwrap(),
        );
        let mut ids = vec![];
        let mut keys = vec![];
        for alias in ["alice", "bob", "carol", "agent"] {
            let id = store.create_identity(alias).unwrap().id;
            let key = store
                .issue(
                    &id,
                    Scope::collaboration(vec!["*".into()]),
                    chrono::Utc::now().timestamp() + 3600,
                )
                .unwrap()
                .id;
            ids.push(id);
            keys.push(key);
        }
        let Outcome::Conversation(c) = store
            .execute(
                &keys[0],
                &Operation::Create {
                    request_id: "create".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(vec![ids
                        [1]
                    .clone()]),
                },
            )
            .unwrap()
        else {
            panic!("conversation")
        };
        Self {
            _dir: dir,
            store,
            ids,
            keys,
            cid: c.id,
        }
    }
    pub(super) fn c(&self) -> Connection {
        let c = Connection::open(self.store.path()).unwrap();
        c.execute_batch("PRAGMA foreign_keys=ON").unwrap();
        c
    }
    pub(super) fn revision(&self) -> u64 {
        // Removal tests may have retired the creator's appearance.
        self.keys
            .iter()
            .find_map(|key| match self.store.membership_snapshot(key, &self.cid) {
                Ok(snapshot) => Some(snapshot.revision),
                Err(e) if e.code == "forbidden" => None,
                Err(e) => panic!("membership revision: {e:?}"),
            })
            .expect("at least one authorized member")
    }
    pub(super) fn request(&self, op: &str, change: MembershipAction) -> MembershipRequest {
        MembershipRequest {
            operation_id: op.into(),
            conversation_id: self.cid.clone(),
            expected_revision: self.revision(),
            change,
        }
    }
    pub(super) fn apply(
        &self,
        who: usize,
        op: &str,
        change: MembershipAction,
    ) -> MembershipOutcome {
        self.store
            .execute_membership(&self.keys[who], self.request(op, change))
            .unwrap_or_else(|e| panic!("membership operation {op} failed: {e:?}"))
    }
    /// Only a manager may bring back a creator who left.
    pub(super) fn promote(&self, op: &str, who: usize) {
        self.apply(
            0,
            op,
            MembershipAction::UpdateRole {
                participant_id: self.member(who).participant_id,
                role: "manager".into(),
            },
        );
    }
    pub(super) fn invite(&self, who: usize, op: &str) -> String {
        let MembershipOutcome::Invitation { invitation, .. } = self.apply(
            0,
            op,
            MembershipAction::Invite {
                identity_id: self.ids[who].clone(),
                kind: IdentityKind::Human,
                role: "member".into(),
                expires_at: chrono::Utc::now().timestamp() + 600,
            },
        ) else {
            panic!("invitation")
        };
        invitation.invitation_id
    }
    pub(super) fn join(&self, who: usize, op: &str) -> MemberView {
        let invitation_id = self.invite(who, &format!("invite-{op}"));
        let MembershipOutcome::Participant { participant, .. } =
            self.apply(who, op, MembershipAction::Join { invitation_id })
        else {
            panic!("participant")
        };
        participant
    }
    pub(super) fn member(&self, who: usize) -> MemberView {
        self.store
            .membership_snapshot(&self.keys[0], &self.cid)
            .unwrap()
            .participants
            .into_iter()
            .find(|p| p.identity_id == self.ids[who])
            .unwrap()
    }
    pub(super) fn send(&self, who: usize, op: &str, body: &str) -> String {
        let Outcome::Accepted { message_id, .. } = self
            .store
            .execute(
                &self.keys[who],
                &Operation::Send {
                    request_id: op.into(),
                    conversation_id: self.cid.clone(),
                    message: connect_protocol::messages::MessageDraft::text_all(body),
                },
            )
            .unwrap()
        else {
            panic!("message")
        };
        message_id
    }
    pub(super) fn history(&self, who: usize) -> Vec<connect_protocol::Message> {
        let Outcome::History { messages, .. } = self
            .store
            .execute(
                &self.keys[who],
                &Operation::History {
                    conversation_id: self.cid.clone(),
                    after: None,
                    limit: 100,
                },
            )
            .unwrap()
        else {
            panic!("history")
        };
        messages
    }
    pub(super) fn context(&self, who: usize) -> connect_protocol::ContextView {
        let Outcome::ContextView(v) = self
            .store
            .execute(
                &self.keys[who],
                &Operation::ContextView {
                    conversation_id: self.cid.clone(),
                    limit: 100,
                },
            )
            .unwrap()
        else {
            panic!("context")
        };
        v
    }
    pub(super) fn share(&self, op: &str, resources: Vec<ContentRef>, target: &str) -> String {
        let MembershipOutcome::Sharing { sharing_id, .. } = self.apply(
            0,
            op,
            MembershipAction::ShareHistory {
                resources,
                participants: vec![target.into()],
                provenance: "Explicit local fixture consent".into(),
            },
        ) else {
            panic!("share")
        };
        sharing_id
    }
    pub(super) fn source(&self, kind: ContentKind, id: &str) -> ContentRef {
        ContentRef {
            kind,
            id: id.into(),
        }
    }
    pub(super) fn session(&self, op: &str, who: usize) -> connect_protocol::Session {
        let Outcome::Session(s) = self
            .store
            .execute(
                &self.keys[0],
                &Operation::SessionInvite {
                    request_id: op.into(),
                    conversation_id: self.cid.clone(),
                    participant_id: self.ids[who].clone(),
                    media: vec!["audio".into()],
                },
            )
            .unwrap()
        else {
            panic!("session")
        };
        self.store
            .execute(
                &self.keys[who],
                &Operation::SessionAccept {
                    request_id: format!("accept-{op}"),
                    conversation_id: self.cid.clone(),
                    session_id: s.id.clone(),
                },
            )
            .unwrap();
        s
    }
}
