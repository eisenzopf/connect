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

impl History {
    /// A route that the earlier installation configured, and its owner's jobs.
    fn job(&self, id: &str) {
        self.record(&format!(
            "INSERT INTO messages(id,conversation_id,sender,body,sender_participant_id)
             VALUES('message-{id}','room','{{owner}}','body','part_owner');
             INSERT INTO provider_jobs(id,route_id,message_id,credential_id,state)
             VALUES('{id}','route','message-{id}','{{key}}','pending');
             INSERT INTO provider_dispatch(job_id,state_identity) VALUES('{id}','{}');",
            self.store.authority.state_identity()
        ));
    }
    fn route(&self, connector: &str) -> crate::Route {
        let sms = connector == "telnyx";
        crate::Route {
            id: "route".into(),
            identity_id: self.owner.clone(),
            credential_id: self.key.clone(),
            conversation_id: "room".into(),
            connector: connector.into(),
            target: if sms {
                "+14155550101".into()
            } else {
                "12345678-1234-1234-1234-123456789012".into()
            },
            source: sms.then(|| "+14155550100".into()),
            enabled: true,
            incoming_to: connect_protocol::messages::MessageAudience::all(),
        }
    }
}

#[test]
fn task_grant_issue_and_binding_without_an_owner_are_refused_and_record_nothing() {
    let h = History::new();
    h.record(&format!(
        "INSERT INTO tasks(id,owner_id,credential_id,conversation_id,scope_json,state,revision,
                           expires_at,created_at,updated_at)
         VALUES('task','{{owner}}','{{key}}','room',
                '{{\"operations\":[\"send\"],\"recipients\":[],\"sms_enrollments\":[]}}',
                'running',0,{0},1,1);",
        crate::now() + 300
    ));
    let definition = |external: &str| GrantDefinition {
        task_id: "task".into(),
        binding: InvocationBinding {
            adapter: "adapter".into(),
            kind: InvocationKind::Native,
            external_id: external.into(),
        },
        operations: vec![TaskPermission::Send],
        expires_at: crate::now() + 200,
    };
    // Registering the origin is a write of its own.
    let bound = definition("bound");
    h.refuses(|| {
        h.store
            .register_task_binding(&h.key, "task", &bound.binding)
    });
    // With the origin known, only the grant itself is left to refuse.
    h.refuses(|| h.store.issue_task_grant(&h.key, "issue", &bound));
    let local = definition("local");
    h.refuses(|| h.store.issue_local_task_grant(&h.key, "local", &local));
}

#[test]
fn sms_authority_writes_without_an_owner_are_refused_and_record_nothing() {
    use crate::{SmsGrant, SmsGrantSnapshot};
    let h = History::new();
    let (phone, sender) = ("+14155550101", "+14155550100");
    let snapshot = SmsGrantSnapshot {
        revision: 1,
        grants: vec![SmsGrant {
            id: "grant".into(),
            phone: phone.into(),
            sender: sender.into(),
            conversation_id: "room".into(),
            purpose: "updates".into(),
            consent_id: "consent".into(),
            disclosure_version: "1".into(),
            disclosure_text: "disclosure".into(),
            submitted_at: crate::now() - 20,
            approved_at: crate::now() - 10,
            expires_at: crate::now() + 300,
        }],
    };
    h.refuses(|| h.store.refresh_sms_grants("authority", &snapshot));
    h.refuses(|| h.store.expire_sms_authorities());
    // A STOP that nothing can record must not look accepted. The provider
    // sends it again, and the same event then takes effect.
    let at = crate::now();
    let stop = || {
        h.store
            .receive_sms_control("stop", "digest", phone, sender, "STOP", at)
    };
    assert!(h.refuses(stop));
    let stopped: bool = h
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT stopped FROM main.sms_controls WHERE phone=?1",
            [phone],
            |r| r.get(0),
        )
        .unwrap();
    assert!(stopped);
    // A repeat of a recorded event is only a read of that history.
    let before = h.snapshot().unwrap();
    assert!(!stop().unwrap());
    assert_eq!(h.snapshot().unwrap(), before);
    assert!(h.refuses(|| h
        .store
        .delivery_sms("final", "digest", "external", "delivered")));
}

#[test]
fn route_configuration_without_an_owner_is_refused_and_records_nothing() {
    use connect_connector_api::manifest::{ConfigField, Manifest};
    use connect_protocol::provisioning::{
        DeviceSpec, EndpointTransport, ProvisioningCommand, ProvisioningOutcome,
    };
    let h = History::new();
    let mut manifest = Manifest::messaging(connect_connector_api::VAPI);
    manifest.configuration.push(ConfigField {
        name: "private-key".into(),
        required: true,
        secret: true,
    });
    let register = || {
        h.store
            .register_connector_manifest(connect_connector_api::VAPI, &manifest)
    };
    h.refuses(register);
    // An identical restart records nothing, so it still needs no owner.
    let before = h.snapshot().unwrap();
    register().unwrap();
    assert_eq!(h.snapshot().unwrap(), before);
    let mut extension = manifest.clone();
    extension.name = "extension".into();
    h.refuses(|| h.store.register_extension_manifest(&extension));

    let mut route = h.route("vapi");
    h.refuses(|| h.store.configure_route(&h.key, &route));
    route.enabled = false;
    h.refuses(|| h.store.configure_route(&h.key, &route));

    let command = |command: ProvisioningCommand| {
        h.store
            .import_provisioning_for_test(&h.key, command)
            .unwrap()
    };
    let ProvisioningOutcome::Endpoint { endpoint_id, .. } =
        command(ProvisioningCommand::Endpoint {
            operation_id: "endpoint".into(),
            identity_id: h.owner.clone(),
            device: DeviceSpec {
                id: "device".into(),
                kind: "service".into(),
                platform: "fixture".into(),
            },
            transport: EndpointTransport::VapiChat,
            address: route.target.clone(),
            capabilities: vec!["messaging".into()],
            secret_ref: Some("MESSAGE_KEY".into()),
        })
    else {
        panic!()
    };
    h.record(
        "UPDATE endpoints SET verification_state='verified',verification_evidence='fixture',
                              verified_at=1;
         UPDATE identities SET kind='ai' WHERE id='{owner}';",
    );
    let policy = crate::ProviderMessageEndpoint {
        route_id: route.id.clone(),
        connector: "vapi".into(),
        transport: EndpointTransport::VapiChat,
        endpoint_id,
        source_endpoint_id: None,
        account_credential_id: h.key.clone(),
        secret_reference: "MESSAGE_KEY".into(),
    };
    h.refuses(|| {
        h.store
            .bind_provider_message_endpoints(&h.key, std::slice::from_ref(&policy))
    });

    let mut voice = crate::VoiceRoute {
        id: "voice".into(),
        conversation_id: "room".into(),
        identity_id: h.owner.clone(),
        assistant_id: "12345678-1234-1234-1234-123456789012".into(),
        phone_number_id: "12345678-1234-1234-1234-123456789013".into(),
        destinations: vec!["+14155550101".into()],
        enabled: true,
    };
    h.refuses(|| h.store.configure_voice_route(&h.key, &voice));
    voice.enabled = false;
    h.refuses(|| h.store.configure_voice_route(&h.key, &voice));
}

#[test]
fn old_provider_jobs_without_an_owner_are_refused_and_settle_nothing() {
    use crate::AuthorityWait;
    let h = History::new();
    let route = h.route("vapi");
    super::retired_history::import(|| h.store.configure_route(&h.key, &route)).unwrap();
    let role = h.store.acquire_provider_worker().unwrap();
    let wait = || AuthorityWait::new(std::time::Duration::from_secs(1));
    let claim = |id: &str| {
        h.job(id);
        let job = h.refuses(|| h.store.claim_provider_job()).unwrap();
        assert_eq!(job.id, id);
        job
    };
    let job = claim("failed");
    drop(h.refuses(|| h.store.admit_provider_dispatch(&role, &job, &wait())));
    h.refuses(|| h.store.finish_provider_job(&job, "failed", None, None));
    let operator = h.store.revalidate(&h.key).unwrap();
    h.refuses(|| h.store.discard_failed_chat_job(&operator, "failed"));

    let job = claim("rejected");
    h.refuses(|| h.store.reject_provider_claim(&job));

    let job = claim("observed");
    drop(h.refuses(|| h.store.admit_provider_dispatch(&role, &job, &wait())));
    let receipt = crate::providers::sms_final_receipt("observed", "external", "event", "delivered");
    h.refuses(|| h.store.apply_connector_receipt("vapi", &receipt));

    claim("lost");
    assert_eq!(h.refuses(|| h.store.recover_provider_batch()), 1);
    // Nothing is left to recover, so starting again needs no owner.
    assert_eq!(h.store.recover_provider_batch().unwrap(), 0);
}

#[test]
fn old_operation_decisions_without_an_owner_are_refused_and_record_nothing() {
    use crate::{records::RecordScope, EvidenceSource};
    use connect_protocol::transitions::{OperationAction, ReconcileOutcome};
    let h = History::new();
    let peer = h.store.create_identity("peer").unwrap().id;
    crate::records::record_fixture_writer(&h.store, "room", &[&h.owner, &peer])
        .execute(
            "INSERT INTO participants(conversation_id,identity_id,participant_id,role)
             VALUES('room',?1,'part_peer','participant')",
            [&peer],
        )
        .unwrap();
    let room = crate::records::fixture::Room {
        owner: h.owner.clone(),
        peer,
        key: h.key.clone(),
        scope: RecordScope {
            tenant_id: "tnt_default".into(),
            conversation_id: "room".into(),
            session_id: "session".into(),
        },
        a: "part_owner".into(),
        b: "part_peer".into(),
    };
    h.store.load_runtime_memberships().unwrap();
    room.publish(&h.store, false);
    for (id, state) in [("live", "accepted"), ("failed", "failed")] {
        h.record(&format!(
            "INSERT INTO operations(record_id,tenant_id,owner_id,operation_id,digest,command_type,
                                    conversation_id,session_id,expected_revision,intent_json,state,
                                    created_at,updated_at,expires_at,ledger_version)
             VALUES('record-{id}','tnt_default','{{owner}}','{id}','{}','session.consult',
                    'room','session',1,'{{}}','{state}',1,1,{},1);
             INSERT INTO operation_members(operation_record_id,participant_id,identity_id,
                                           membership_epoch)
             VALUES('record-{id}','part_owner','{{owner}}',1);",
            "0".repeat(64),
            crate::now() + 300
        ));
    }
    let decide = |action: OperationAction| h.store.execute_operation_action(&h.key, action);
    let cancel = |target: &str| {
        decide(OperationAction::Cancel {
            operation_id: format!("cancel-{target}"),
            target_operation_id: target.into(),
            reason: None,
        })
    };
    // Changing an unfinished operation also announces it, so nothing could
    // record that without an owner. The answer to a finished one stands alone.
    let before = h.snapshot().unwrap();
    assert_eq!(cancel("live").unwrap_err().code, "authority-unavailable");
    assert_eq!(h.snapshot().unwrap(), before);
    h.refuses(|| cancel("failed"));
    let proof = h.refuses(|| {
        h.store.record_transition_evidence(
            &h.key,
            "failed",
            "proof",
            EvidenceSource::ProviderStatus,
            ReconcileOutcome::Failed,
            None,
        )
    });
    h.refuses(|| {
        decide(OperationAction::Reconcile {
            operation_id: "reconcile-failed".into(),
            target_operation_id: "failed".into(),
            outcome: ReconcileOutcome::Failed,
            evidence_id: proof.clone(),
            release: None,
        })
    });
}
