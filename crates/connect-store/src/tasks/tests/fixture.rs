#![allow(clippy::unwrap_used)]
use crate::Store;
use crate::{IssuedCredential, Scope};
use connect_protocol::Result;
use connect_protocol::{tasks::*, Limits, Operation, Outcome};

pub(super) struct Fixture {
    pub(super) _dir: tempfile::TempDir,
    pub(super) store: Store,
    pub(super) key: IssuedCredential,
    pub(super) owner: String,
    pub(super) cid: String,
    pub(super) now: i64,
}
impl Fixture {
    pub(super) fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default())
                .unwrap();
        let owner = store.create_identity("owner").unwrap().id;
        let key = store
            .issue(&owner, Scope::operator(), crate::now() + 3_600)
            .unwrap();
        // Fixed-time commands must never predate the credential they use.
        // Issuance can cross a second boundary before its journal commit.
        let now = crate::now();
        let cid = match store
            .execute(
                &key.id,
                &Operation::Create {
                    request_id: "conversation".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(vec![]),
                },
            )
            .unwrap()
        {
            Outcome::Conversation(c) => c.id,
            _ => panic!("conversation"),
        };
        Self {
            _dir: dir,
            store,
            key,
            owner,
            cid,
            now,
        }
    }
    /// The journal event that delivered `message` to `identity`, by its
    /// name: the same name the Store gives it, with no table read.
    pub(super) fn event(&self, message: &str, identity: &str) -> String {
        let members = self.store.membership_snapshot(&self.key.id, &self.cid).unwrap();
        let member = members
            .participants
            .iter()
            .find(|p| p.identity_id == identity)
            .unwrap();
        crate::messages::journal::event_name(
            &self.cid,
            message,
            &member.participant_id,
            member.membership_epoch,
        )
        .unwrap()
    }
    /// The holder of `credential` leaves this conversation, by the real
    /// membership command.
    pub(super) fn leave(&self, credential: &str) {
        let expected_revision = self
            .store
            .membership_snapshot(credential, &self.cid)
            .unwrap()
            .revision;
        self.store
            .execute_membership(
                credential,
                connect_protocol::membership::MembershipRequest {
                    operation_id: format!("leave-{expected_revision}"),
                    conversation_id: self.cid.clone(),
                    expected_revision,
                    change: connect_protocol::membership::MembershipAction::Leave {},
                },
            )
            .unwrap();
    }
    /// Narrow this fixture's own credential to `operations`, as its
    /// administrator.
    pub(super) fn narrow(&self, operations: &[&str]) {
        let admin = self.store.revalidate(&self.key.id).unwrap();
        self.store
            .set_credential_operations_for_test(
                &admin,
                &self.owner,
                &self.key.id,
                &operations.iter().map(|o| (*o).to_owned()).collect::<Vec<_>>(),
            )
            .unwrap();
    }
    pub(super) fn create(&self) -> TaskRequest {
        TaskRequest::new(TaskCommand::Create {
            request_id: "task-create".into(),
            definition: TaskDefinition {
                conversation_id: self.cid.clone(),
                scope: TaskScope {
                    sms_enrollments: Vec::new(),
                    operations: vec![TaskPermission::Send, TaskPermission::History],
                    recipients: vec![self.owner.clone()],
                },
                expires_at: self.now + 600,
                initiating_event_id: None,
            },
        })
    }
    pub(super) fn run(&self, request: &TaskRequest) -> Result<TaskOutcome> {
        self.store.execute_task_at(&self.key.id, request, self.now)
    }
    pub(super) fn record(outcome: TaskOutcome) -> TaskRecord {
        match outcome {
            TaskOutcome::Record(record) => *record,
            _ => panic!("record"),
        }
    }
    pub(super) fn task(&self) -> TaskRecord {
        Self::record(self.run(&self.create()).unwrap())
    }
    pub(super) fn transition(task: &TaskRecord, id: &str, state: TaskState) -> TaskRequest {
        TaskRequest::new(TaskCommand::Transition {
            request_id: id.into(),
            task_id: task.id.clone(),
            expected_revision: task.revision,
            state,
            reason: None,
        })
    }
}
