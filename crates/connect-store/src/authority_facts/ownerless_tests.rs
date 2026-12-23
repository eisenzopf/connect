//! Without a Session owner a command refuses; it never writes a second way.
use crate::{Limits, Scope, Store};
use connect_protocol::{
    conversations::CreateRequest, messages::MessageDraft, tasks::*, Operation, Outcome,
};

const RETIRED: [&str; 14] = [
    "conversations",
    "participants",
    "membership_invitations",
    "history_shares",
    "messages",
    "message_audiences",
    "journal",
    "operations",
    "tasks",
    "task_events",
    "task_requests",
    "task_claims",
    "task_replies",
    "task_effects",
];
fn rows(store: &Store) -> Vec<i64> {
    let c = store.connection().unwrap();
    RETIRED
        .iter()
        .map(|t| {
            c.query_row(&format!("SELECT COUNT(*) FROM main.{t}"), [], |r| r.get(0))
                .unwrap()
        })
        .collect()
}

#[test]
fn new_commands_refuse_and_record_nothing_until_an_owner_is_installed() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::initialize(&dir.path().join("state.sqlite3"), Limits::default()).unwrap();
    let one = store.create_identity("one").unwrap().id;
    let key = store
        .issue(&one, Scope::operator(), crate::now() + 600)
        .unwrap();
    let create = |id: &str| Operation::Create {
        request_id: id.into(),
        request: CreateRequest::persistent(vec![]),
    };
    let before = rows(&store);
    assert_eq!(
        store.execute(&key.id, &create("early")).unwrap_err().code,
        "authority-unavailable"
    );
    assert_eq!(rows(&store), before);

    // The same request succeeds once the owner is bound, and only there.
    let store = store.owned_for_test().unwrap();
    let Outcome::Conversation(room) = store.execute(&key.id, &create("early")).unwrap() else {
        panic!()
    };
    store
        .execute(
            &key.id,
            &Operation::Send {
                request_id: "send".into(),
                conversation_id: room.id.clone(),
                message: MessageDraft::text_all("journaled"),
            },
        )
        .unwrap();
    let task = TaskRequest::new(TaskCommand::Create {
        request_id: "task".into(),
        definition: TaskDefinition {
            conversation_id: room.id,
            scope: TaskScope {
                sms_enrollments: Vec::new(),
                operations: vec![TaskPermission::Send],
                recipients: vec![one.clone()],
            },
            expires_at: crate::now() + 300,
            initiating_event_id: None,
        },
    });
    store.execute_task(&key.id, &task).unwrap();
    assert_eq!(rows(&store), before, "an owner writes only the journal");
}

/// An earlier installation's rows, before any owner is mounted.
struct History {
    _dir: tempfile::TempDir,
    store: Store,
    owner: String,
    key: String,
}
impl History {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize(&dir.path().join("state.sqlite3"), Limits::default()).unwrap();
        let owner = store.create_identity("owner").unwrap().id;
        let key = store
            .issue(&owner, Scope::operator(), crate::now() + 600)
            .unwrap()
            .id;
        let history = Self {
            _dir: dir,
            store,
            owner,
            key,
        };
        history.record(
            "INSERT INTO conversations(id) VALUES('room');
             INSERT INTO participants(conversation_id,identity_id,participant_id,role)
             VALUES('room','{owner}','part_owner','participant');",
        );
        history
    }
    fn record(&self, sql: &str) {
        crate::records::record_fixture_writer(&self.store, "room", &[&self.owner])
            .execute_batch(
                &sql.replace("{owner}", &self.owner)
                    .replace("{key}", &self.key),
            )
            .unwrap();
    }
    fn snapshot(&self) -> connect_protocol::Result<crate::Snapshot> {
        Store::inspect_snapshot(self.store.path())
    }
    /// The write is refused and changes nothing. The same call from the
    /// earlier installation succeeds, so nothing else about it is wrong.
    #[track_caller]
    fn refuses<T>(&self, write: impl Fn() -> connect_protocol::Result<T>) -> T {
        let before = self.snapshot().unwrap();
        let Err(refused) = write() else {
            panic!("a write without an owner succeeded")
        };
        assert_eq!(refused.code, "authority-unavailable");
        assert_eq!(self.snapshot().unwrap(), before);
        let done = super::retired_history::import(write).unwrap();
        assert_ne!(self.snapshot().unwrap(), before);
        done
    }
}

#[test]
fn task_grant_revocation_without_an_owner_is_refused_and_records_nothing() {
    let h = History::new();
    h.record(&format!(
        "INSERT INTO tasks(id,owner_id,credential_id,conversation_id,scope_json,state,revision,
                           expires_at,created_at,updated_at)
         VALUES('task','{{owner}}','{{key}}','room',
                '{{\"operations\":[\"send\"],\"recipients\":[],\"sms_enrollments\":[]}}',
                'running',0,{0},1,1);
         INSERT INTO task_bindings(adapter,kind,external_id,task_id,registered_by,created_at)
         VALUES('adapter','native','external','task','{{key}}',1);
         INSERT INTO task_grants(id,task_id,credential_id,adapter,binding_kind,external_id,
                                 operations_json,expires_at,nonce,verifier,issuance_actor,
                                 issuance_request_id,issuance_digest)
         VALUES('grant','task','{{key}}','adapter','native','external','[\"send\"]',{0},
                'nonce','verifier','{{owner}}','issue','digest');",
        crate::now() + 300
    ));
    h.refuses(|| h.store.revoke_task_grant(&h.key, "grant"));
}

#[test]
fn record_writes_without_an_owner_are_refused_and_record_nothing() {
    use crate::records::{RecordBytes, RecordMutationKind, RecordScope};
    use connect_protocol::record_retention::{Lifetime, Policy};
    let h = History::new();
    let peer = h.store.create_identity("peer").unwrap().id;
    crate::records::record_fixture_writer(&h.store, "room", &[&h.owner, &peer])
        .execute(
            "INSERT INTO participants(conversation_id,identity_id,participant_id,role)
             VALUES('room',?1,'part_peer','participant')",
            [&peer],
        )
        .unwrap();
    let scope = RecordScope {
        tenant_id: "tnt_default".into(),
        conversation_id: "room".into(),
        session_id: "session".into(),
    };
    let room = crate::records::fixture::Room {
        owner: h.owner.clone(),
        peer,
        key: h.key.clone(),
        scope: scope.clone(),
        a: "part_owner".into(),
        b: "part_peer".into(),
    };
    let bytes = |uuid: &str, subject: &str| RecordBytes {
        uuid: uuid.into(),
        body: serde_json::to_vec(&serde_json::json!({"uuid":uuid,"subject":subject})).unwrap(),
        manifest: serde_json::to_vec(&serde_json::json!({"sources":[{
            "id":"document","target":{"kind":"document"},"state":"available",
            "metadata_retention":{"kind":"until","until":"1970-01-01T00:03:20Z"},
            "content_retention":{"kind":"until-deleted"}}]}))
        .unwrap(),
    };
    let id = uuid::Uuid::new_v4().to_string();
    // Creating a record first needs a loaded Session, so it was already refused
    // until then. Loaded Sessions without a writer are what is left.
    let before = h.snapshot().unwrap();
    let early = h.store.put_record(&scope, bytes(&id, "original"));
    assert_eq!(early.unwrap_err().code, "authority-busy");
    assert_eq!(h.snapshot().unwrap(), before);
    h.store.load_runtime_memberships().unwrap();
    room.publish(&h.store, false);
    let first = h.refuses(|| h.store.put_record(&scope, bytes(&id, "original")));
    let redacted = h
        .refuses(|| {
            h.store.mutate_record(
                &scope,
                "redact",
                RecordMutationKind::Redact,
                "fingerprint",
                &first,
                |_| Ok(Some(bytes(&id, "redacted"))),
            )
        })
        .unwrap();
    assert_eq!(redacted.result.revision, 2);

    h.refuses(|| {
        h.store.configure_record_retention(&Policy {
            name: "short".into(),
            metadata: Lifetime::After { seconds: 60 },
            ..Default::default()
        })
    });
    let decide = crate::records::retention::Decision::Delete;
    let job = h
        .refuses(|| {
            h.store
                .prepare_record_retention(&id, 200, |_, _, _, _| Ok(Some(decide.clone())))
        })
        .unwrap();
    // Applying the job writes, and so does finding that the record moved on.
    let apply = || h.store.apply_record_retention(&job, |_, _, _, _| Ok(None));
    let before = h.snapshot().unwrap();
    assert_eq!(apply().unwrap_err().code, "authority-unavailable");
    assert_eq!(h.snapshot().unwrap(), before);
    super::retired_history::import(|| {
        h.store.mutate_record(
            &scope,
            "redact-again",
            RecordMutationKind::Redact,
            "fingerprint-2",
            &redacted.result,
            |_| Ok(Some(bytes(&id, "redacted again"))),
        )
    })
    .unwrap()
    .unwrap();
    assert!(!h.refuses(apply), "a superseded job applies nothing");

    h.record(
        "INSERT INTO session_record_intents(session_id,tenant_id,conversation_id,policy,snapshot_json)
         VALUES('ended','tnt_default','room','connect-session-metadata-v1','{}');",
    );
    let pending: String = h
        .store
        .connection()
        .unwrap()
        .query_row("SELECT uuid FROM session_record_intents", [], |r| r.get(0))
        .unwrap();
    let before = h.snapshot().unwrap();
    let finished = h
        .store
        .finalize_record_intent(&pending, |i| Ok((bytes(&i.uuid, "outcome"), vec![])));
    assert_eq!(finished.unwrap_err().code, "authority-unavailable");
    assert_eq!(h.snapshot().unwrap(), before);
}
