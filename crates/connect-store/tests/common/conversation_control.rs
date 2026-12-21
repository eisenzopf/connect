//! Shared public Conversation setup and read-only inspection for both suites.
use super::{Scope, Store};
use connect_protocol::{conversations::*, Limits, Operation, Outcome};
use rusqlite::Connection;
pub(super) struct Fixture {
    pub(super) dir: tempfile::TempDir,
    pub(super) store: Store,
    pub(super) owner: String,
    pub(super) peer: String,
    pub(super) token: String,
    pub(super) peer_token: String,
}
impl Fixture {
    pub(super) fn new(limits: Limits) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), limits).unwrap();
        let owner = store.create_identity("owner").unwrap().id;
        let peer = store.create_identity("peer").unwrap().id;
        let token = store
            .issue(
                &owner,
                Scope::collaboration(vec!["*".into()]),
                chrono::Utc::now().timestamp() + 300,
            )
            .unwrap()
            .id;
        let peer_token = store
            .issue(
                &peer,
                Scope::collaboration(vec!["*".into()]),
                chrono::Utc::now().timestamp() + 300,
            )
            .unwrap()
            .id;
        Self {
            dir,
            store,
            owner,
            peer,
            token,
            peer_token,
        }
    }
    pub(super) fn sql(&self) -> Connection {
        Connection::open(self.dir.path().join("state.sqlite3")).unwrap()
    }
    pub(super) fn create(&self, id: &str, request: CreateRequest) -> Conversation {
        let Outcome::Conversation(v) = self
            .store
            .execute(
                &self.token,
                &Operation::Create {
                    request_id: id.into(),
                    request,
                },
            )
            .unwrap()
        else {
            panic!()
        };
        v
    }
    pub(super) fn input(&self) -> CreateRequest {
        CreateRequest::persistent(vec![self.peer.clone()])
    }
    pub(super) fn close(
        &self,
        id: &str,
        cid: &str,
        options: CloseOptions,
    ) -> connect_protocol::Result<Outcome> {
        self.store.execute(
            &self.token,
            &Operation::Close {
                request_id: id.into(),
                conversation_id: cid.into(),
                options,
            },
        )
    }
}
