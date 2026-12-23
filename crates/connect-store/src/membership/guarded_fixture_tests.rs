//! Installed audience proofs with real journal sources and overbroad notification hints.
#![allow(clippy::unwrap_used)]
use crate::{Scope, Store};
use connect_protocol::{membership::*, provisioning::IdentityKind, Operation, Outcome};
use rusqlite::params;
use sha2::Digest;
#[path = "../../tests/common/membership.rs"]
mod common;
use common::Fixture;

impl Fixture {
    fn mounted() -> (Self, crate::connection_control::TaskSessionHost) {
        let f = Self::new();
        let host = f.store.task_media_host_observed_for_test();
        (f, host)
    }
    fn ready_record(&self) -> (connect_protocol::Session, String) {
        use crate::records::{RecordBytes, RecordSourceEpoch};
        let session = self.session("quota-history-session", 1);
        self.store
            .execute(
                &self.keys[0],
                &Operation::SessionEnd {
                    request_id: "end-quota-history".into(),
                    conversation_id: self.cid.clone(),
                    session_id: session.id.clone(),
                    reason: None,
                },
            )
            .unwrap();
        let record = self.store.pending_record_intents(1).unwrap().pop().unwrap();
        let targets = [self.member(0), self.member(1)];
        assert!(self.store.finalize_record_intent(&record, |i| {
        let bytes = RecordBytes {
            uuid:i.uuid.clone(), manifest:b"{}".to_vec(),
            body:serde_json::to_vec(&serde_json::json!({"vcon":"0.4.0","uuid":i.uuid,"created_at":"2026-10-21T00:00:00Z"})).unwrap(),
        };
        let epochs = targets.iter().map(|m| RecordSourceEpoch {
            source_group:"session".into(), participant_id:m.participant_id.clone(),
            membership_epoch:m.membership_epoch,
        }).collect();
        Ok((bytes, epochs))
    }).unwrap());

        (session, record)
    }
    fn private_message(&self, id: &str, body: &str) {
        use connect_protocol::messages::{MessageAudience, MessageDraft};
        let mut message = MessageDraft::text(
            MessageAudience::Participants(vec![self.member(0).participant_id]),
            body,
        );
        message.msg_id = Some(id.into());
        let Outcome::Accepted { message_id, .. } = self
            .store
            .execute(
                &self.keys[0],
                &Operation::Send {
                    request_id: format!("private-{id}"),
                    conversation_id: self.cid.clone(),
                    message,
                },
            )
            .unwrap()
        else {
            panic!("private send")
        };
        assert_eq!(message_id, id);
        // Project the exact same fact as though an overbroad notification woke both readers.
        let readers = [self.member(0), self.member(1)];
        let c = self.store.connection().unwrap();
        let seq: i64 = c
            .query_row(
                "SELECT seq FROM durable_journal_facts WHERE subject_kind=?1 AND mutation_id=?2",
                params![
                    connect_durable::session_journal::SUBJECT_MESSAGE,
                    format!("private-{id}")
                ],
                |r| r.get(0),
            )
            .unwrap();
        for (who, reader) in readers.iter().enumerate() {
            let actor = crate::identity::actor_from_connection(&c, &self.keys[who]).unwrap();
            let event = crate::messages::journal::event(
                &c,
                &actor,
                reader,
                seq,
                connect_durable::session_journal::SUBJECT_MESSAGE,
            )
            .unwrap();
            assert_eq!(event.is_some(), who == 0);
        }
    }
    fn retire_bob(
        &self,
        host: &crate::connection_control::TaskSessionHost,
        sid: &str,
    ) -> crate::RuntimeRoster {
        let roster = host.roster_before_removal(&self.keys[0], &self.cid, sid);
        // A subsequent room revision can republish the same historical
        // Session. Keep the original roster, never Bob's later epoch.
        let saved = host.roster_before_removal(&self.keys[0], &self.cid, sid);
        let bob = self.member(1);
        self.apply(
            0,
            "remove-bob",
            MembershipAction::Remove {
                participant_id: bob.participant_id.clone(),
                reason: None,
            },
        );
        assert!(self
            .store
            .authorize_session_binding(&self.keys[1], sid)
            .is_err());
        self.publish_withdrawal(roster);
        saved
    }
    fn publish_withdrawal(&self, mut roster: crate::RuntimeRoster) {
        let removed = roster
            .members
            .iter_mut()
            .find(|m| m.member.identity_id == self.ids[1])
            .unwrap();
        removed.member.active = false;
        removed.state = "removed".into();
        self.publish(roster);
    }
    /// The Session host publishes again after the room changed.
    fn publish(&self, mut roster: crate::RuntimeRoster) {
        roster.conversation_revision = self.revision();
        roster.session.revision += 1;
        roster.session.topology_revision += 1;
        self.store.publish_runtime_roster(roster).unwrap();
    }
}

#[test]
fn private_sources_do_not_enter_history_inbox_counts_or_model_exports() {
    let (f, _host) = Fixture::mounted();
    let session = f.session("voice", 1);
    f.private_message("msg_secret", "PRIVATE-CANARY");
    f.send(0, "public", "PUBLIC-FACT");
    assert!(f
        .context(0)
        .items
        .iter()
        .any(|i| i.body == "PRIVATE-CANARY"));
    assert!(!f.history(1).iter().any(|m| m.body == "PRIVATE-CANARY"));
    assert!(!f
        .context(1)
        .items
        .iter()
        .any(|i| i.body == "PRIVATE-CANARY"));
    let Outcome::Inbox { events, .. } = f
        .store
        .execute(
            &f.keys[1],
            &Operation::Inbox {
                cursor: None,
                limit: 100,
                wait_ms: 0,
            },
        )
        .unwrap()
    else {
        panic!("inbox")
    };
    assert!(!serde_json::to_string(&events)
        .unwrap()
        .contains("PRIVATE-CANARY"));
    let selected = f
        .store
        .context_for_session(&f.keys[0], &session.id)
        .unwrap();
    assert!(!serde_json::to_string(&selected)
        .unwrap()
        .contains("PRIVATE-CANARY"));
    assert_eq!(selected.omitted, 0);
    let prepared = f
        .store
        .prepare_vapi_session_context(&f.keys[0], &session.id)
        .unwrap();
    assert!(!prepared.json.contains("PRIVATE-CANARY"));
    let mut forged = selected.clone();
    forged.items[0].body = "FORGED".into();
    assert_eq!(
        f.store
            .begin_context_delivery(&f.keys[0], &session.id, "vapi", &forged)
            .unwrap_err()
            .code,
        "forbidden"
    );
    f.store
        .begin_context_delivery(&f.keys[0], &session.id, "vapi", &selected)
        .unwrap();
}

/// One conversation of Alice and Bob that holds one source of each kind, all
/// made by the normal commands. Carol and the agent are not in it.
pub(crate) struct EveryKind {
    f: Fixture,
    host: crate::connection_control::TaskSessionHost,
    pub(crate) sources: Vec<ContentRef>,
    pub(crate) session: connect_protocol::Session,
}
impl EveryKind {
    pub(crate) fn new() -> Self {
        let (mut f, host) = Fixture::mounted();
        for who in 0..4 {
            let mut scope = Scope::collaboration(vec!["*".into()]);
            scope.operations.push("record_get".into());
            f.keys[who] = f
                .store
                .issue(&f.ids[who], scope, chrono::Utc::now().timestamp() + 600)
                .unwrap()
                .id;
        }
        let (_, record) = f.ready_record();
        let message = f.send(0, "fact", "ORIGINAL");
        let session = f.session("session", 1);
        let Outcome::Artifact(artifact) = f
            .store
            .execute(
                &f.keys[0],
                &Operation::ArtifactBegin {
                    to: connect_protocol::messages::MessageAudience::all(),
                    request_id: "file".into(),
                    conversation_id: f.cid.clone(),
                    name: "fixture.txt".into(),
                    media_type: "text/plain".into(),
                    size: 5,
                    sha256: hex::encode(sha2::Sha256::digest(b"hello")),
                    expires_at: None,
                },
            )
            .unwrap()
        else {
            panic!("artifact")
        };
        f.store
            .execute(
                &f.keys[0],
                &Operation::ArtifactAppend {
                    request_id: "append".into(),
                    conversation_id: f.cid.clone(),
                    artifact_id: artifact.id.clone(),
                    offset: 0,
                    data: "aGVsbG8=".into(),
                },
            )
            .unwrap();
        f.store
            .execute(
                &f.keys[0],
                &Operation::ArtifactFinish {
                    request_id: "finish".into(),
                    conversation_id: f.cid.clone(),
                    artifact_id: artifact.id.clone(),
                },
            )
            .unwrap();
        let mut sources = vec![
            f.source(ContentKind::Message, &message),
            f.source(ContentKind::Artifact, &artifact.id),
            f.source(ContentKind::Session, &session.id),
        ];
        let transcript = f
            .store
            .record_session_transcript(&session.id, "final-one", "user", "final", "Public final")
            .unwrap()
            .unwrap();
        let outcome = f
            .store
            .record_session_outcome(
                &session.id,
                "call-summary",
                &serde_json::json!({"summary":"Public result"}),
            )
            .unwrap();
        let selected = f
            .store
            .context_for_session(&f.keys[0], &session.id)
            .unwrap();
        let delivery = f
            .store
            .begin_context_delivery(&f.keys[0], &session.id, "vapi", &selected)
            .unwrap();
        f.store
            .finish_context_delivery(&delivery, "delivered", None)
            .unwrap();
        let admin = f
            .store
            .issue(&f.ids[0], Scope::operator(), crate::now() + 600)
            .unwrap();
        f.store
            .configure_voice_route(
                &admin.id,
                &crate::VoiceRoute {
                    id: "voice".into(),
                    conversation_id: f.cid.clone(),
                    identity_id: f.ids[1].clone(),
                    assistant_id: "12345678-1234-1234-1234-123456789012".into(),
                    phone_number_id: "12345678-1234-1234-1234-123456789013".into(),
                    destinations: vec!["+15555550101".into()],
                    enabled: true,
                },
            )
            .unwrap();
        let Outcome::Call(call) = f
            .store
            .execute(
                &f.keys[0],
                &Operation::CallStart {
                    request_id: "dial-voice".into(),
                    conversation_id: f.cid.clone(),
                    route_id: "voice".into(),
                    destination: "+15555550101".into(),
                },
            )
            .unwrap()
        else {
            panic!("voice")
        };
        let Outcome::SipLeg(leg) = f
            .store
            .execute(
                &f.keys[0],
                &Operation::SipDial {
                    request_id: "dial-sip".into(),
                    conversation_id: f.cid.clone(),
                    session_id: session.id.clone(),
                    destination: "sip:fixture@127.0.0.1:5099".into(),
                },
            )
            .unwrap()
        else {
            panic!("sip")
        };
        sources.extend([
            f.source(ContentKind::Call, &call.id),
            f.source(ContentKind::SipLeg, &leg.id),
            f.source(ContentKind::ContextDelivery, &delivery),
            f.source(ContentKind::Record, &record),
            f.source(ContentKind::Transcript, &transcript.id),
            f.source(ContentKind::Observation, &outcome.id),
        ]);
        Self {
            f,
            host,
            sources,
            session,
        }
    }
    pub(crate) fn id(&self, kind: ContentKind) -> &str {
        &self.sources.iter().find(|s| s.kind == kind).unwrap().id
    }
    pub(crate) fn store(&self) -> &std::sync::Arc<Store> {
        &self.f.store
    }
    pub(crate) fn conversation(&self) -> &str {
        &self.f.cid
    }
    pub(crate) fn identity(&self, who: usize) -> &str {
        &self.f.ids[who]
    }
    pub(crate) fn key(&self, who: usize) -> &str {
        &self.f.keys[who]
    }
    pub(crate) fn member(&self, who: usize) -> MemberView {
        self.f.member(who)
    }
    /// Admit someone and let the Session owner republish its unchanged roster.
    pub(crate) fn join(&self, who: usize, op: &str) -> MemberView {
        let member = self.f.join(who, op);
        self.host
            .republish(&self.f.keys[0], &self.f.cid, &self.session.id)
            .unwrap();
        member
    }
    pub(crate) fn share(&self, op: &str, sources: Vec<ContentRef>, to: &MemberView) -> String {
        self.f.share(op, sources, &to.participant_id)
    }
    pub(crate) fn unshare(&self, op: &str, sharing_id: String) {
        self.f
            .apply(0, op, MembershipAction::RevokeHistoryShare { sharing_id });
    }
    /// Remove someone who is in no Session.
    pub(crate) fn remove(&self, who: usize, op: &str) {
        self.f.apply(
            0,
            op,
            MembershipAction::Remove {
                participant_id: self.f.member(who).participant_id,
                reason: None,
            },
        );
        self.host
            .republish(&self.f.keys[0], &self.f.cid, &self.session.id)
            .unwrap();
    }
    /// Remove Bob, who is in the Session, and readmit him in a new epoch.
    pub(crate) fn readmit_bob(&self, between: impl FnOnce()) -> MemberView {
        let withdrawn = self.f.retire_bob(&self.host, &self.session.id);
        between();
        let member = self.f.join(1, "readmit-bob");
        self.f.publish_withdrawal(withdrawn);
        member
    }
    pub(crate) fn start_session(&self, op: &str, who: usize) -> connect_protocol::Session {
        self.f.session(op, who)
    }
}

#[test]
fn current_authority_matrix_covers_all_source_kinds_and_preserves_other_members() {
    let kinds = EveryKind::new();
    let id = |kind| kinds.id(kind).to_owned();
    let message = id(ContentKind::Message);
    let transcript = id(ContentKind::Transcript);
    let outcome = id(ContentKind::Observation);
    let artifact = id(ContentKind::Artifact);
    let leg = id(ContentKind::SipLeg);
    let delivery = id(ContentKind::ContextDelivery);
    let EveryKind {
        f,
        host: _host,
        sources,
        session,
    } = kinds;
    for (kind, id) in [
        (ContentKind::Observation, &transcript),
        (ContentKind::Transcript, &outcome),
        (ContentKind::Observation, &message),
    ] {
        assert!(f
            .store
            .authorize_content(&f.keys[0], &f.cid, &f.source(kind, id))
            .is_err());
    }
    let carol = f.join(2, "late-join");
    _host.republish(&f.keys[0], &f.cid, &session.id).unwrap();
    for source in &sources {
        assert!(
            f.store
                .authorize_content(&f.keys[0], &f.cid, source)
                .is_ok(),
            "owner {:?}",
            source.kind
        );
        assert!(
            f.store
                .authorize_content(&f.keys[1], &f.cid, source)
                .is_ok()
                == (source.kind != ContentKind::ContextDelivery),
            "only Session context metadata starts owner-private {:?}",
            source.kind
        );
        assert_eq!(
            f.store
                .authorize_content(&f.keys[2], &f.cid, source)
                .unwrap_err()
                .code,
            "forbidden",
            "late {:?}",
            source.kind
        );
        assert_eq!(
            f.store
                .authorize_content(&f.keys[2], "unknown", source)
                .unwrap_err()
                .code,
            "forbidden"
        );
    }
    let sharing = f.share(
        "explicit-nine-kinds",
        sources.clone(),
        &carol.participant_id,
    );
    {
        use connect_durable::session_journal::SUBJECT_HISTORY_SOURCE;
        let c = f.store.connection().unwrap();
        let actor = crate::identity::actor_from_connection(&c, &f.keys[2]).unwrap();
        let mut q=c.prepare("SELECT seq,body,revision,occurred_ms FROM durable_journal_facts WHERE subject_kind=?1 ORDER BY seq").unwrap();
        let mut rows = q.query([SUBJECT_HISTORY_SOURCE]).unwrap();
        let mut checked = 0;
        while let Some(row) = rows.next().unwrap() {
            let body: Vec<u8> = row.get(1).unwrap();
            let event = crate::membership::journal::event(
                &c,
                &actor,
                &carol,
                row.get(0).unwrap(),
                SUBJECT_HISTORY_SOURCE,
                &body,
                row.get(2).unwrap(),
                row.get(3).unwrap(),
            )
            .unwrap()
            .unwrap();
            assert_eq!(event.source.kind, "history-share");
            assert_eq!(event.audience[0].membership_epoch, carol.membership_epoch);
            if event.source.correlation_id == leg {
                assert_eq!(event.revision, 1);
                checked += 1;
            } else if event.source.correlation_id == delivery {
                assert_eq!(event.revision, 2);
                checked += 1;
            }
        }
        assert_eq!(checked, 2);
    }
    for source in &sources {
        assert!(
            f.store
                .authorize_content(&f.keys[2], &f.cid, source)
                .is_ok(),
            "shared {:?}",
            source.kind
        );
    }
    let file_read = Operation::ArtifactGet {
        conversation_id: f.cid.clone(),
        artifact_id: artifact.clone(),
        offset: 0,
        limit: 5,
    };
    let Outcome::ArtifactChunk(chunk) = f.store.execute(&f.keys[2], &file_read).unwrap() else {
        panic!("chunk")
    };
    assert_eq!(chunk.data, "aGVsbG8=");
    assert!(f
        .store
        .execute(
            &f.keys[2],
            &Operation::SessionGet {
                conversation_id: f.cid.clone(),
                session_id: session.id.clone()
            }
        )
        .is_ok());
    let withdrawn = f.retire_bob(&_host, &session.id);
    for source in &sources {
        assert!(
            f.store
                .authorize_content(&f.keys[1], &f.cid, source)
                .is_err(),
            "removed {:?}",
            source.kind
        );
        assert!(
            f.store
                .authorize_content(&f.keys[0], &f.cid, source)
                .is_ok(),
            "unrelated {:?}",
            source.kind
        );
    }
    f.join(1, "readmit-bob");
    f.publish_withdrawal(withdrawn);
    for source in &sources {
        assert!(
            f.store
                .authorize_content(&f.keys[1], &f.cid, source)
                .is_err(),
            "new epoch {:?}",
            source.kind
        );
    }
    f.apply(
        0,
        "revoke-nine-kinds",
        MembershipAction::RevokeHistoryShare {
            sharing_id: sharing,
        },
    );
    for source in &sources {
        assert!(
            f.store
                .authorize_content(&f.keys[2], &f.cid, source)
                .is_err(),
            "revoked share {:?}",
            source.kind
        );
    }
    assert!(f.store.execute(&f.keys[2], &file_read).is_err());
    let sharing = f.share("share-again", sources.clone(), &carol.participant_id);
    let operator = f
        .store
        .issue(
            &f.ids[0],
            Scope::operator(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    f.store
        .revoke(&f.store.authenticate(&operator.token).unwrap(), &f.keys[2])
        .unwrap();
    for source in &sources {
        assert!(
            f.store
                .authorize_content(&f.keys[2], &f.cid, source)
                .is_err(),
            "revoked credential {:?}",
            source.kind
        );
    }
    assert!(!sharing.is_empty());
}

#[test]
fn sharing_requires_source_read_scope_current_recipient_ceiling_and_same_conversation() {
    let f = Fixture::new();
    let source = f.send(0, "fact", "PRIVATE");
    let carol = f.join(2, "join");
    let request = f.request(
        "share",
        MembershipAction::ShareHistory {
            resources: vec![f.source(ContentKind::Message, &source)],
            participants: vec![carol.participant_id],
            provenance: "Consent".into(),
        },
    );
    for scope in [
        Scope {
            operations: vec!["conversation.history.share".into()],
            recipients: vec!["*".into()],
        },
        Scope {
            operations: vec!["conversation.history.share".into(), "history".into()],
            recipients: vec![],
        },
    ] {
        let key = f
            .store
            .issue(&f.ids[0], scope, chrono::Utc::now().timestamp() + 600)
            .unwrap();
        assert_eq!(
            f.store
                .execute_membership(&key.id, request.clone())
                .unwrap_err()
                .code,
            "forbidden"
        );
    }
    let Outcome::Conversation(other) = f
        .store
        .execute(
            &f.keys[0],
            &Operation::Create {
                request_id: "other".into(),
                request: connect_protocol::conversations::CreateRequest::persistent(vec![
                    f.ids[2].clone()
                ]),
            },
        )
        .unwrap()
    else {
        panic!("conversation")
    };
    assert_eq!(
        f.store
            .authorize_content(
                &f.keys[2],
                &other.id,
                &f.source(ContentKind::Message, &source)
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    // Deliberately provision an outsider under a separate tenant. The
    // installed directory is the authority even for the operator credential.
    let owner = f.store.require_runtime_owner().unwrap();
    let directory = owner.identities.get().unwrap();
    let outsider = directory
        .create("foreign-person", "outsider", "tnt_other", "human", None)
        .unwrap();
    let foreign = outsider.id.clone();
    {
        let mut connection = f.store.connection().unwrap();
        let tx = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        crate::provisioning::journal::register(
            tx,
            &f.store.test_writer().unwrap(),
            &owner,
            directory,
            outsider,
            false,
        )
        .unwrap();
    }
    let denied = f.request(
        "cross-tenant",
        MembershipAction::Invite {
            identity_id: foreign.clone(),
            kind: IdentityKind::Human,
            role: "admin".into(),
            expires_at: chrono::Utc::now().timestamp() + 600,
        },
    );
    assert_eq!(
        f.store
            .execute_membership(&f.keys[0], denied)
            .unwrap_err()
            .code,
        "forbidden"
    );
    let admin = f
        .store
        .issue(
            &foreign,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    assert!(f.store.membership_snapshot(&admin.id, &f.cid).is_err());
    assert!(f
        .store
        .authorize_content(&admin.id, &f.cid, &f.source(ContentKind::Message, &source))
        .is_err());
}

#[test]
fn opaque_provider_memory_cannot_outlive_audience_changes_or_narrower_credentials() {
    let mut f = Fixture::new();
    let admin = f
        .store
        .issue(
            &f.ids[0],
            Scope::operator(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    f.store
        .configure_route(
            &admin.id,
            &crate::Route {
                id: "vapi".into(),
                identity_id: f.ids[1].clone(),
                credential_id: f.keys[1].clone(),
                conversation_id: f.cid.clone(),
                connector: "vapi".into(),
                target: "12345678-1234-1234-1234-123456789012".into(),
                source: None,
                enabled: true,
                incoming_to: connect_protocol::messages::MessageAudience::all(),
            },
        )
        .unwrap();
    f.private_message("private-source", "OWNER-ONLY-CANARY");
    let old = f.send(0, "first", "PUBLIC-QUESTION");
    let first = f.store.claim_provider_job().unwrap().unwrap();
    assert!(!first
        .context
        .as_ref()
        .unwrap()
        .contains("OWNER-ONLY-CANARY"));
    f.store
        .finish_provider_job(&first, "completed", Some("chat-first"), None)
        .unwrap();
    f.send(0, "same-policy", "Next question");
    let second = f.store.claim_provider_job().unwrap().unwrap();
    assert_eq!(second.previous_chat_id.as_deref(), Some("chat-first"));
    f.store
        .finish_provider_job(&second, "completed", Some("chat-second"), None)
        .unwrap();
    let carol = f.join(2, "join");
    f.send(0, "changed-policy", "New audience");
    let changed = f.store.claim_provider_job().unwrap().unwrap();
    assert!(changed.previous_chat_id.is_none());
    // A completion after policy changed retains the policy at dispatch, not a
    // newly blessed reference to remote memory from before the change.
    let sharing = f.share(
        "share",
        vec![f.source(ContentKind::Message, &old)],
        &carol.participant_id,
    );
    f.store
        .finish_provider_job(&changed, "completed", Some("stale-chat"), None)
        .unwrap();
    f.send(0, "after-callback", "Question");
    let after = f.store.claim_provider_job().unwrap().unwrap();
    assert!(after.previous_chat_id.is_none());
    f.store
        .finish_provider_job(&after, "completed", Some("current-chat"), None)
        .unwrap();
    f.apply(
        0,
        "revoke",
        MembershipAction::RevokeHistoryShare {
            sharing_id: sharing,
        },
    );
    f.send(0, "after-revoke", "Question");
    let revoked = f.store.claim_provider_job().unwrap().unwrap();
    assert!(revoked.previous_chat_id.is_none());
    f.store
        .finish_provider_job(&revoked, "completed", Some("post-revoke-chat"), None)
        .unwrap();
    let mut narrow = Scope::collaboration(vec!["*".into()]);
    narrow.operations.retain(|op| op != "context_view");
    f.keys[0] = f
        .store
        .issue(&f.ids[0], narrow, chrono::Utc::now().timestamp() + 600)
        .unwrap()
        .id;
    f.send(0, "narrow", "No history authority");
    let narrow = f.store.claim_provider_job().unwrap().unwrap();
    assert!(narrow.context.is_none());
    assert!(narrow.previous_chat_id.is_none());
}

#[test]
fn compound_source_events_respect_each_peer_audience_and_each_credential_ceiling() {
    use connect_protocol::messages::{AttachmentRef, MessageAudience, MessageDraft};
    for owner in [0, 1] {
        let (f, _host) = Fixture::mounted();
        let session = f.session("voice", 1);
        let target = if owner == 0 {
            MessageAudience::Participants(vec![f.member(0).participant_id])
        } else {
            MessageAudience::all()
        };
        let Outcome::Artifact(artifact) = f
            .store
            .execute(
                &f.keys[owner],
                &Operation::ArtifactBegin {
                    to: target.clone(),
                    request_id: "file".into(),
                    conversation_id: f.cid.clone(),
                    name: "ARTIFACT-CANARY".into(),
                    media_type: "text/plain".into(),
                    size: 5,
                    sha256: hex::encode(sha2::Sha256::digest(b"hello")),
                    expires_at: None,
                },
            )
            .unwrap()
        else {
            panic!("artifact")
        };
        f.store
            .execute(
                &f.keys[owner],
                &Operation::ArtifactAppend {
                    request_id: "append".into(),
                    conversation_id: f.cid.clone(),
                    artifact_id: artifact.id.clone(),
                    offset: 0,
                    data: "aGVsbG8=".into(),
                },
            )
            .unwrap();
        f.store
            .execute(
                &f.keys[owner],
                &Operation::ArtifactFinish {
                    request_id: "finish".into(),
                    conversation_id: f.cid.clone(),
                    artifact_id: artifact.id.clone(),
                },
            )
            .unwrap();
        let send = |op: &str, to: MessageAudience| {
            let mut message = MessageDraft::text(to, "PUBLIC");
            message.attachments.push(AttachmentRef {
                id: artifact.id.clone(),
                content_type: "text/plain".into(),
                size_bytes: 5,
            });
            f.store
                .send_message_as(&f.keys[0], op, &f.cid, None, message)
        };
        if owner == 0 {
            assert!(
                matches!(send("too-wide",MessageAudience::all()), Err(e) if e.code=="forbidden")
            );
        }
        let Outcome::Accepted { message_id, .. } = send("compound", target).unwrap() else {
            panic!("message")
        };
        assert!(f
            .context(0)
            .items
            .iter()
            .any(|i| i.body.contains(&artifact.id)));
        if owner == 0 {
            let hidden = f
                .store
                .context_for_session(&f.keys[0], &session.id)
                .unwrap();
            assert!(!hidden.items.iter().any(|i| i.source_id == message_id));
            assert_eq!(hidden.omitted, 0);
            f.share(
                "body-only",
                vec![f.source(ContentKind::Message, &message_id)],
                &f.member(1).participant_id,
            );
            let selected = f
                .store
                .context_for_session(&f.keys[0], &session.id)
                .unwrap();
            assert!(selected
                .items
                .iter()
                .any(|i| i.source_id == message_id && i.body == "PUBLIC"));
            assert!(!serde_json::to_string(&selected)
                .unwrap()
                .contains(&artifact.id));
            assert_eq!(selected.omitted, 0);
        } else {
            let narrow = f
                .store
                .issue(&f.ids[0], Scope::communications(vec![]), crate::now() + 600)
                .unwrap();
            let Outcome::ContextView(v) = f
                .store
                .execute(
                    &narrow.id,
                    &Operation::ContextView {
                        conversation_id: f.cid.clone(),
                        limit: 100,
                    },
                )
                .unwrap()
            else {
                panic!("context")
            };
            assert!(v
                .items
                .iter()
                .any(|i| i.source_id == message_id && i.body == "PUBLIC"));
            assert!(!serde_json::to_string(&v).unwrap().contains(&artifact.id));
            assert_eq!(v.omitted, 0);
            let Outcome::Inbox { events, .. } = f
                .store
                .execute(
                    &narrow.id,
                    &Operation::Inbox {
                        cursor: None,
                        limit: 100,
                        wait_ms: 0,
                    },
                )
                .unwrap()
            else {
                panic!("inbox")
            };
            let public = serde_json::to_string(&events).unwrap();
            assert!(!public.contains(&artifact.id) && !public.contains("ARTIFACT-CANARY"));
        }
    }
}

#[test]
fn removal_fences_only_the_targets_current_presence_and_preserves_other_sessions() {
    let (f, _host) = Fixture::mounted();
    f.join(2, "join");
    let bob_session = f.session("bob-session", 1);
    let carol_session = f.session("carol-session", 2);
    for (who, session) in [(1, &bob_session), (2, &carol_session)] {
        let p = f.member(who);
        let appearances = f
            .store
            .session_presence(&f.keys[0], &f.cid, &session.id)
            .unwrap();
        assert!(appearances
            .iter()
            .any(|a| a.participant_id == p.participant_id
                && a.membership_epoch == p.membership_epoch
                && a.state == "present"));
        let connected = f
            .store
            .bind_session_connection(&f.keys[who], &session.id, &format!("conn_{who}"))
            .unwrap();
        assert_eq!(connected.state, "ready");
    }
    f.retire_bob(&_host, &bob_session.id);
    // The room owner refreshes all remaining Sessions against the new
    // membership revision. Carol keeps her exact original connected socket.
    _host
        .republish(&f.keys[0], &f.cid, &carol_session.id)
        .unwrap();
    assert!(f
        .store
        .unbind_session_connection("conn_1")
        .unwrap()
        .is_none());
    assert!(f
        .store
        .bind_session_connection(&f.keys[1], &bob_session.id, "stale")
        .is_err());
    let other = f
        .store
        .authorize_session_binding(&f.keys[2], &carol_session.id)
        .unwrap();
    assert_eq!(other.state, "ready");
    assert_eq!(
        f.store
            .unbind_session_connection("conn_2")
            .unwrap()
            .unwrap()
            .id,
        carol_session.id
    );
    assert!(f
        .store
        .authorize_session_binding(&f.keys[1], &bob_session.id)
        .is_err());
    assert!(f
        .store
        .authorize_session_binding(&f.keys[2], &carol_session.id)
        .is_ok());
}

#[test]
fn voice_selection_rechecks_revoked_shares_after_preparation_and_history_cannot_resume_presence() {
    let (f, _host) = Fixture::mounted();
    let carol = f.join(2, "join-carol");
    // A private source belongs to Alice's epoch; Bob gets an explicit history grant.
    f.private_message("selected-private", "REVOCABLE-SELECTION");
    let bob = f.member(1);
    let sharing = f.share(
        "share-private",
        vec![f.source(ContentKind::Message, "selected-private")],
        &bob.participant_id,
    );
    let session = f.session("voice", 1);
    let selected = f
        .store
        .prepare_vapi_session_context(&f.keys[0], &session.id)
        .unwrap();
    assert!(selected.json.contains("REVOCABLE-SELECTION"));
    f.store
        .revalidate_vapi_session_context(&f.keys[0], &session.id, &selected.delivery_id)
        .unwrap();
    f.apply(
        0,
        "revoke",
        MembershipAction::RevokeHistoryShare {
            sharing_id: sharing,
        },
    );
    assert_eq!(
        f.store
            .revalidate_vapi_session_context(&f.keys[0], &session.id, &selected.delivery_id)
            .unwrap_err()
            .code,
        "forbidden"
    );
    let fresh = f
        .store
        .prepare_vapi_session_context(&f.keys[0], &session.id)
        .unwrap();
    assert!(!fresh.json.contains("REVOCABLE-SELECTION"));
    f.store
        .revalidate_vapi_session_context(&f.keys[0], &session.id, &fresh.delivery_id)
        .unwrap();
    let withdrawn = f.retire_bob(&_host, &session.id);
    let current = f.join(1, "readmit");
    f.publish_withdrawal(withdrawn);
    f.share(
        "session-history",
        vec![f.source(ContentKind::Session, &session.id)],
        &current.participant_id,
    );
    assert!(f
        .store
        .execute(
            &f.keys[1],
            &Operation::SessionGet {
                conversation_id: f.cid.clone(),
                session_id: session.id.clone()
            }
        )
        .is_ok());
    assert!(f
        .store
        .authorize_session_binding(&f.keys[1], &session.id)
        .is_err());
    assert!(f
        .store
        .prepare_vapi_session_context(&f.keys[0], &session.id)
        .is_err());
    assert!(f
        .store
        .revalidate_vapi_session_context(&f.keys[0], &session.id, &fresh.delivery_id)
        .is_err());
    assert!(f
        .store
        .execute(
            &f.keys[1],
            &Operation::SessionEnd {
                request_id: "cannot-end-old-presence".into(),
                conversation_id: f.cid.clone(),
                session_id: session.id,
                reason: None
            }
        )
        .is_err());
    assert!(carol.active);
}

#[test]
fn history_share_capacity_covers_deduplicated_ready_records_for_each_current_target() {
    let (mut f, _host) = Fixture::mounted();
    let (session, record) = f.ready_record();
    let targets = [f.member(0), f.member(1)];
    let counts = |store: &Store| -> (u64, u64, u64) {
        use connect_durable::session_journal::{SUBJECT_HISTORY_SOURCE, SUBJECT_MEMBERSHIP};
        let c = store.connection().unwrap();
        let (grant,deliveries):(u64,u64)=c.query_row(
            "SELECT (SELECT count(*) FROM durable_journal_facts WHERE subject_kind=?1),
                    (SELECT count(*) FROM durable_journal_deliveries d JOIN durable_journal_facts f ON d.seq=f.seq WHERE f.subject_kind=?2)",
            params![SUBJECT_MEMBERSHIP,SUBJECT_HISTORY_SOURCE],|r| Ok((r.get(0)?,r.get(1)?))).unwrap();
        (
            crate::session_control::ending::budget::pending(&c).0,
            grant,
            deliveries,
        )
    };
    let before = counts(&f.store);
    let revision = f.revision();
    let resources = vec![f.source(ContentKind::Session, &session.id)];
    let action = |resources| MembershipAction::ShareHistory {
        resources,
        participants: targets.iter().map(|m| m.participant_id.clone()).collect(),
        provenance: "bounded share".into(),
    };

    // Two membership facts and two sources (Session + ready Record) for
    // each of two targets. The former calculation reserved only four slots.
    let store = std::sync::Arc::get_mut(&mut f.store).unwrap();
    store.limits.participants = 2;
    store.limits.journal_events = before.0 + 5;
    let request = f.request("one-short", action(resources.clone()));
    let refused = f.store.execute_membership(&f.keys[0], request).unwrap_err();
    assert_eq!(refused.code, "capacity-exceeded");
    assert_eq!(counts(&f.store), before);
    assert_eq!(f.revision(), revision);

    let store = std::sync::Arc::get_mut(&mut f.store).unwrap();
    store.limits.participants = 8;
    store.limits.journal_events = before.0 + 6;
    let mut explicit = resources;
    explicit.push(f.source(ContentKind::Record, &record));
    let request = f.request("exact-fit", action(explicit));
    let outcome = f
        .store
        .execute_membership(&f.keys[0], request.clone())
        .unwrap();
    assert_eq!(counts(&f.store), (before.0 + 6, before.1 + 1, before.2 + 4));
    assert_eq!(f.revision(), revision + 1);
    assert_eq!(
        f.store.execute_membership(&f.keys[0], request).unwrap(),
        outcome
    );
    assert_eq!(counts(&f.store), (before.0 + 6, before.1 + 1, before.2 + 4));
}

#[test]
fn roles_do_not_grant_scope_or_rewrite_session_snapshots() {
    let (f, host) = Fixture::mounted();
    let session = f.session("voice", 1);
    let bob = f.member(1);
    // The role the Store holds for Bob in this Session, not the host's copy.
    let session_role = || {
        let owner = f.store.require_runtime_owner().unwrap();
        owner
            .memberships
            .installed_role_for_test(&session.id, &bob.participant_id)
    };
    let mut roster = host.roster_before_removal(&f.keys[0], &f.cid, &session.id);
    let original_role = session_role();
    assert_ne!(original_role, "admin");
    f.apply(
        0,
        "promote-label",
        MembershipAction::UpdateRole {
            participant_id: bob.participant_id.clone(),
            role: "admin".into(),
        },
    );
    assert_eq!(f.member(1).role, "admin");
    assert_eq!(session_role(), original_role);
    // The host names the new conversation role beside Bob's unchanged call role.
    let listed = roster
        .members
        .iter_mut()
        .find(|m| m.member.participant_id == bob.participant_id)
        .unwrap();
    listed.member = f.member(1);
    f.publish(roster);
    assert_eq!(session_role(), original_role);
    let key = f
        .store
        .issue(
            &f.ids[1],
            Scope {
                operations: vec!["history".into()],
                recipients: vec!["*".into()],
            },
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let denied = f.request(
        "role-isnt-scope",
        MembershipAction::Remove {
            participant_id: f.member(0).participant_id,
            reason: None,
        },
    );
    assert_eq!(
        f.store
            .execute_membership(&key.id, denied)
            .unwrap_err()
            .code,
        "forbidden"
    );
}

#[test]
fn voice_context_honors_the_configured_delegate_credential_ceiling() {
    let (f, _host) = Fixture::mounted();
    let session = f.session("voice", 1);
    f.send(0, "owner-fact", "OWNER-FACT");
    f.send(1, "peer-fact", "PEER-FACT");
    let admin = f
        .store
        .issue(
            &f.ids[0],
            Scope::operator(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let delegate = f
        .store
        .issue(
            &f.ids[1],
            Scope::communications(vec![]),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    f.store
        .configure_route(
            &admin.id,
            &crate::Route {
                id: "vapi".into(),
                identity_id: f.ids[1].clone(),
                credential_id: delegate.id.clone(),
                conversation_id: f.cid.clone(),
                connector: "vapi".into(),
                target: "12345678-1234-1234-1234-123456789012".into(),
                source: None,
                enabled: true,
                incoming_to: connect_protocol::messages::MessageAudience::all(),
            },
        )
        .unwrap();
    let selected = f
        .store
        .prepare_vapi_session_context(&f.keys[0], &session.id)
        .unwrap();
    assert!(!selected.json.contains("OWNER-FACT"));
    assert!(selected.json.contains("PEER-FACT"));
    let view = f
        .store
        .context_for_session(&f.keys[0], &session.id)
        .unwrap();
    assert_eq!(view.omitted, 0);
    assert_eq!(view.items.len(), 1);
    f.store
        .revalidate_vapi_session_context(&f.keys[0], &session.id, &selected.delivery_id)
        .unwrap();
    f.store
        .revoke(&f.store.authenticate(&admin.token).unwrap(), &delegate.id)
        .unwrap();
    assert!(f
        .store
        .revalidate_vapi_session_context(&f.keys[0], &session.id, &selected.delivery_id)
        .is_err());
}

#[test]
fn queued_voice_and_sip_effects_are_not_restored_by_readmission_and_history_sharing() {
    for (sip, claimed, who) in [
        (false, false, 0),
        (false, true, 0),
        (false, false, 1),
        (false, true, 1),
        (true, false, 0),
        (true, true, 0),
        (true, false, 1),
        (true, true, 1),
    ] {
        let (f, _host) = Fixture::mounted();
        let admin = f
            .store
            .issue(
                &f.ids[0],
                Scope::operator(),
                chrono::Utc::now().timestamp() + 600,
            )
            .unwrap();
        let mut voice_job = None;
        let mut sip_job = None;
        let source = if sip {
            let s = f.session("voice", 1);
            let Outcome::SipLeg(leg) = f
                .store
                .execute(
                    &f.keys[0],
                    &Operation::SipDial {
                        request_id: "dial".into(),
                        conversation_id: f.cid.clone(),
                        session_id: s.id,
                        destination: "sip:fixture@127.0.0.1:5099".into(),
                    },
                )
                .unwrap()
            else {
                panic!("leg")
            };
            if claimed {
                sip_job = f.store.claim_sip_leg_job().unwrap();
                assert!(sip_job.is_some());
            }
            f.source(ContentKind::SipLeg, &leg.id)
        } else {
            f.store
                .configure_voice_route(
                    &admin.id,
                    &crate::VoiceRoute {
                        id: "voice".into(),
                        conversation_id: f.cid.clone(),
                        identity_id: f.ids[1].clone(),
                        assistant_id: "12345678-1234-1234-1234-123456789012".into(),
                        phone_number_id: "12345678-1234-1234-1234-123456789013".into(),
                        destinations: vec!["+15555550101".into()],
                        enabled: true,
                    },
                )
                .unwrap();
            let Outcome::Call(call) = f
                .store
                .execute(
                    &f.keys[0],
                    &Operation::CallStart {
                        request_id: "dial".into(),
                        conversation_id: f.cid.clone(),
                        route_id: "voice".into(),
                        destination: "+15555550101".into(),
                    },
                )
                .unwrap()
            else {
                panic!("call")
            };
            if claimed {
                voice_job = f.store.claim_voice_job().unwrap();
                assert!(voice_job.is_some());
            }
            f.source(ContentKind::Call, &call.id)
        };
        let inviter = 1 - who;
        if who == 0 {
            f.promote("promote", 1);
        }
        // The creator removes the member, or withdraws from the room.
        f.apply(
            0,
            "remove",
            MembershipAction::Remove {
                participant_id: f.member(who).participant_id,
                reason: None,
            },
        );
        let MembershipOutcome::Invitation { invitation, .. } = f.apply(
            inviter,
            "invite-back",
            MembershipAction::Invite {
                identity_id: f.ids[who].clone(),
                kind: IdentityKind::Human,
                role: "member".into(),
                expires_at: chrono::Utc::now().timestamp() + 600,
            },
        ) else {
            panic!("invite")
        };
        let MembershipOutcome::Participant { participant, .. } = f.apply(
            who,
            "readmit",
            MembershipAction::Join {
                invitation_id: invitation.invitation_id,
            },
        ) else {
            panic!("participant")
        };
        f.apply(
            inviter,
            "history",
            MembershipAction::ShareHistory {
                resources: vec![source.clone()],
                participants: vec![participant.participant_id],
                provenance: "Historical metadata only".into(),
            },
        );
        assert!(f
            .store
            .authorize_content(&f.keys[who], &f.cid, &source)
            .is_ok());
        if let Some(job) = voice_job {
            assert!(!f.store.begin_voice_dispatch(&job).unwrap().is_some());
        } else if let Some(job) = sip_job {
            assert!(!f.store.sip_dispatch_allowed(&job).unwrap());
        } else if sip {
            assert!(f.store.claim_sip_leg_job().unwrap().is_none());
        } else {
            assert!(f.store.claim_voice_job().unwrap().is_none());
        }
    }
}

#[test]
fn history_journal_fanout_preserves_each_selected_target_and_source_in_order() {
    let (f, host) = Fixture::mounted();
    let first = f.send(0, "first", "ONE");
    let second = f.send(1, "second", "TWO");
    let session = f.session("history-session", 1);
    let roster = host.roster_before_removal(&f.keys[0], &f.cid, &session.id);
    let targets = vec![
        (f.join(3, "last").participant_id, 3),
        (f.join(2, "third").participant_id, 2),
    ];
    f.publish(roster);
    let mut resources = vec![
        f.source(ContentKind::Session, &session.id),
        f.source(ContentKind::Message, &second),
        f.source(ContentKind::Message, &first),
    ];
    let request = f.request(
        "multi-share",
        MembershipAction::ShareHistory {
            resources: resources.clone(),
            participants: targets.iter().map(|(id, _)| id.clone()).collect(),
            provenance: "deliberate multi-source history".into(),
        },
    );
    let first_receipt = f
        .store
        .execute_membership(&f.keys[0], request.clone())
        .unwrap();
    assert_eq!(
        f.store.execute_membership(&f.keys[0], request).unwrap(),
        first_receipt
    );
    resources.sort();
    let readers: Vec<_> = targets
        .iter()
        .map(|(_, who)| (f.member(*who), *who))
        .collect();
    let mut recipients: Vec<_> = readers
        .iter()
        .map(|(member, who)| {
            let owner = f.store.identity_durable_keys(&f.ids[*who]).unwrap();
            let (_, principal) = owner.keys.unwrap();
            (principal, member.membership_epoch)
        })
        .collect();
    recipients.sort_unstable();
    // One journal fact for each shared source, in the order of the sources,
    // addressed to every target.
    let c = f.store.connection().unwrap();
    let subject = connect_durable::session_journal::SUBJECT_HISTORY_SOURCE;
    let mut query = c
        .prepare(
            "SELECT seq,body,revision,occurred_ms
             FROM durable_journal_facts WHERE subject_kind=?1 ORDER BY seq",
        )
        .unwrap();
    let facts: Vec<(i64, Vec<u8>, u64, i64)> = query
        .query_map([subject], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(facts.len(), resources.len());
    let mut query = c
        .prepare(
            "SELECT recipient_k,membership_epoch FROM durable_journal_deliveries
             WHERE seq=?1 ORDER BY recipient_k",
        )
        .unwrap();
    for (seq, ..) in &facts {
        let addressed: Vec<(i64, u64)> = query
            .query_map([seq], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(addressed, recipients);
    }
    for (reader, who) in &readers {
        let actor = crate::identity::actor_from_connection(&c, &f.keys[*who]).unwrap();
        let mut seen = vec![];
        for (seq, body, revision, at) in &facts {
            let event = crate::membership::journal::event(
                &c, &actor, reader, *seq, subject, body, *revision, *at,
            )
            .unwrap()
            .unwrap();
            assert_eq!(event.source.kind, "history-share");
            let id = &event.source.correlation_id;
            match event.data {
                connect_protocol::events::JournalData::Session(shared) => {
                    assert_eq!(shared.id, *id)
                }
                connect_protocol::events::JournalData::Message(shared) => {
                    assert_eq!(shared.id, *id)
                }
                other => panic!("unexpected shared source: {other:?}"),
            }
            seen.push(id.clone());
        }
        let expected: Vec<_> = resources.iter().map(|r| r.id.clone()).collect();
        assert_eq!(seen, expected);
    }
}
