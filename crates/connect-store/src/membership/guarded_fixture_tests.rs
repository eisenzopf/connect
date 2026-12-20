//! Audience proofs that stage synthetic source or deliberately overbroad journal facts.
#![allow(clippy::unwrap_used)]
use crate::changed_rows::Changed as _;
use crate::{AuthorityMode, AuthorityScope, Scope, Store};
use connect_protocol::{membership::*, provisioning::IdentityKind, Operation, Outcome};
use rusqlite::params;
use sha2::Digest;
#[path = "../../tests/common/membership.rs"]
mod common;
use common::Fixture;

impl Fixture {
    fn writer(&self) -> crate::installation_ownership::ConnectionGuard<'_> {
        let mut scopes =
            vec![AuthorityScope::conversation(&self.cid, AuthorityMode::Write).unwrap()];
        scopes.extend(
            self.ids
                .iter()
                .map(|id| AuthorityScope::identity(id, AuthorityMode::Write).unwrap()),
        );
        let writer = self.store.try_acquire_authority(&scopes).unwrap();
        self.store.connection_with_authority(&writer).unwrap()
    }
    fn private_message(&self, id: &str, body: &str) {
        let p = self.member(0);
        let c = self.writer();
        c.execute("INSERT INTO messages(id,conversation_id,sender,body,audience_mode,sender_participant_id) VALUES(?1,?2,?3,?4,'explicit',?5)",params![id,self.cid,self.ids[0],body,p.participant_id]).unwrap();
        c.execute(
            "INSERT INTO message_audiences VALUES(?1,?2,?3,?4,'sender')",
            params![id, self.cid, p.participant_id, p.membership_epoch],
        )
        .unwrap();
        // Even an erroneously broad hint cannot expand the accepted audience.
        for recipient in &self.ids[..2] {
            crate::conversations::insert_event(&c, recipient, &self.cid, "message", Some(id))
                .unwrap();
        }
    }
}

#[test]
fn private_sources_do_not_enter_history_inbox_counts_or_model_exports() {
    let f = Fixture::new();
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

#[test]
fn current_authority_matrix_covers_all_source_kinds_and_preserves_other_members() {
    let mut f = Fixture::new();
    for who in 0..4 {
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.push("record_get".into());
        f.keys[who] = f
            .store
            .issue(&f.ids[who], scope, chrono::Utc::now().timestamp() + 600)
            .unwrap()
            .id;
    }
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
    // The policy is also used by later record/call writers. These six source
    // rows qualify only the shared admission hook, not those writers or media.
    let alice = f.member(0);
    let bob = f.member(1);
    for kind in [
        ContentKind::Call,
        ContentKind::SipLeg,
        ContentKind::ContextDelivery,
        ContentKind::Record,
        ContentKind::Transcript,
        ContentKind::Observation,
    ] {
        let id = format!("fixture:{}", kind.as_str());
        let c = f.writer();
        // SIP and context references carry their original stored revision in
        // journal facts. Seed those rows as well as the admission hook; a bare
        // audience reference is not an existing versioned resource.
        match kind {
            ContentKind::SipLeg => {
                c.execute(
                    "INSERT INTO sip_legs(id,conversation_id,session_id,credential_id,actor_id,destination,created_at,updated_at) VALUES(?1,?2,?3,(SELECT id FROM credentials WHERE identity_id=?4 LIMIT 1),?4,'sip:fixture@invalid',0,0)",
                    params![id, f.cid, session.id, f.ids[0]],
                ).unwrap();
                c.execute("UPDATE sip_legs SET state='active' WHERE id=?1", [&id])
                    .changed();
            }
            ContentKind::ContextDelivery => {
                c.execute(
                    "INSERT INTO context_deliveries(id,conversation_id,session_id,provider,watermark,selection_json,state,created_at,updated_at) VALUES(?1,?2,?3,'fixture',0,'{}','pending',0,0)",
                    params![id, f.cid, session.id],
                ).unwrap();
                c.execute(
                    "UPDATE context_deliveries SET state='accepted' WHERE id=?1",
                    [&id],
                )
                .changed();
            }
            _ => {}
        }
        c.execute(
            "INSERT OR IGNORE INTO audience_resources VALUES(?1,?2,?3,?4)",
            params![kind.as_str(), id, f.cid, f.ids[0]],
        )
        .unwrap();
        for member in [&alice, &bob] {
            c.execute(
                "INSERT OR IGNORE INTO resource_audiences VALUES(?1,?2,?3,?4,?5)",
                params![
                    kind.as_str(),
                    id,
                    f.cid,
                    member.participant_id,
                    member.membership_epoch
                ],
            )
            .unwrap();
        }
        sources.push(f.source(kind, &id));
    }
    let carol = f.join(2, "late-join");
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
                .is_ok(),
            "original {:?}",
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
    for kind in [ContentKind::SipLeg, ContentKind::ContextDelivery] {
        let (revision, provenance): (u64, String) = f.c().query_row(
            "SELECT resource_revision,json_extract(source_json,'$.kind') FROM journal WHERE recipient=?1 AND json_extract(data_json,'$.source_kind')=?2 ORDER BY sequence DESC LIMIT 1",
            params![f.ids[2], kind.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        assert_eq!(revision, 1, "original {kind:?} resource version");
        assert_eq!(provenance, "history-share");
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
        artifact_id: artifact.id.clone(),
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
                session_id: session.id
            }
        )
        .is_ok());
    f.apply(
        0,
        "remove-bob",
        MembershipAction::Remove {
            participant_id: bob.participant_id,
            reason: None,
        },
    );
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
    // A membership label does not make a cross-tenant row a valid participant.
    f.writer()
        .execute_batch("INSERT INTO tenants(id) VALUES('tnt_other');")
        .unwrap();
    f.writer()
        .execute(
            "UPDATE identities SET tenant_id='tnt_other' WHERE id=?1",
            [&f.ids[3]],
        )
        .changed();
    let denied = f.request(
        "cross-tenant",
        MembershipAction::Invite {
            identity_id: f.ids[3].clone(),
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
            &f.ids[3],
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
    for owner in [0, 1] {
        let f = Fixture::new();
        let session = f.session("voice", 1);
        let message = f.send(0, "public", "PUBLIC");
        let Outcome::Artifact(artifact) = f
            .store
            .execute(
                &f.keys[owner],
                &Operation::ArtifactBegin {
                    to: connect_protocol::messages::MessageAudience::all(),
                    request_id: "artifact".into(),
                    conversation_id: f.cid.clone(),
                    name: "ARTIFACT-CANARY".into(),
                    media_type: "text/plain".into(),
                    size: 1,
                    sha256: "0".repeat(64),
                    expires_at: None,
                },
            )
            .unwrap()
        else {
            panic!("artifact")
        };
        if owner == 0 {
            let target = f.member(1).participant_id;
            f.writer()
                .execute(
                    "DELETE FROM artifact_audiences WHERE artifact_id=?1 AND participant_id=?2",
                    params![artifact.id, target],
                )
                .changed();
        }
        let c = f.writer();
        crate::journal_append::append(
            &c,
            crate::journal_append::JournalRow {
                message_id: Some(&message),
                artifact_json: Some(serde_json::to_string(&artifact).unwrap()),
                ..crate::journal_append::JournalRow::new("compound", &f.ids[0], &f.cid, "message")
            },
        )
        .unwrap();
        let sequence = c.last_insert_rowid() as u64;
        drop(c);
        if owner == 0 {
            let selected = f
                .store
                .context_for_session(&f.keys[0], &session.id)
                .unwrap();
            assert!(!selected.items.iter().any(|i| i.sequence == sequence));
            assert_eq!(selected.omitted, 0);
        } else {
            let narrow = f
                .store
                .issue(
                    &f.ids[0],
                    Scope::communications(vec![]),
                    chrono::Utc::now().timestamp() + 600,
                )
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
            assert!(!v.items.iter().any(|i| i.sequence == sequence));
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
            assert!(!events.iter().any(|e| e.id == "compound"));
        }
    }
}

#[test]
fn removal_fences_only_the_targets_current_presence_and_preserves_other_sessions() {
    let f = Fixture::new();
    f.join(2, "join");
    let bob_session = f.session("bob-session", 1);
    let carol_session = f.session("carol-session", 2);
    for (who, session) in [(1, &bob_session), (2, &carol_session)] {
        let p = f.member(who);
        let c = f.writer();
        let device = format!("dev_{who}");
        let endpoint = format!("ep_{who}");
        c.execute("INSERT INTO devices(id,identity_id,tenant_id,kind,platform) VALUES(?1,?2,'tnt_default','native','fixture')",params![device,f.ids[who]]).unwrap();
        c.execute("INSERT INTO endpoints(id,identity_id,tenant_id,device_id,transport,address,capabilities_json,verification_state,verification_evidence,verified_at) VALUES(?1,?2,'tnt_default',?3,'quic',?4,'{}','verified','proof',100)",params![endpoint,f.ids[who],device,format!("fixture-{who}")]).unwrap();
        let present: u64 = c.query_row(
            "SELECT count(*) FROM session_participants WHERE session_id=?1 AND conversation_id=?2 AND participant_id=?3 AND membership_epoch=1 AND state='present'",
            params![session.id, f.cid, p.participant_id], |r|r.get(0),
        ).unwrap();
        assert_eq!(
            present, 1,
            "the public Session accept already established presence"
        );
        c.execute("INSERT INTO connections(id,session_id,participant_id,membership_epoch,identity_id,tenant_id,endpoint_id,generation,state,readiness_json) VALUES(?1,?2,?3,1,?4,'tnt_default',?5,1,'active','{}')",params![format!("conn_{who}"),session.id,p.participant_id,f.ids[who],endpoint]).unwrap();
    }
    f.apply(
        0,
        "remove",
        MembershipAction::Remove {
            participant_id: f.member(1).participant_id,
            reason: None,
        },
    );
    let c = f.c();
    let removed: (String, u64, Option<String>) = c
        .query_row(
            "SELECT state,generation,readiness_json FROM connections WHERE id='conn_1'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(removed, ("retired".into(), 2, None));
    let other: (String, u64) = c
        .query_row(
            "SELECT state,generation FROM connections WHERE id='conn_2'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(other, ("active".into(), 1));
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
    let f = Fixture::new();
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
    f.apply(
        0,
        "remove",
        MembershipAction::Remove {
            participant_id: bob.participant_id,
            reason: None,
        },
    );
    let current = f.join(1, "readmit");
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
    use crate::records::{RecordBytes, RecordSourceEpoch};
    let mut f = Fixture::new();
    let session = f.session("quota-history-session", 1);
    f.store
        .execute(
            &f.keys[0],
            &Operation::SessionEnd {
                request_id: "end-quota-history".into(),
                conversation_id: f.cid.clone(),
                session_id: session.id.clone(),
                reason: None,
            },
        )
        .unwrap();
    let record = f.store.pending_record_intents(1).unwrap().pop().unwrap();
    let targets = [f.member(0), f.member(1)];
    assert!(f.store.finalize_record_intent(&record, |i| {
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

    let counts = |c: &rusqlite::Connection| -> (u64, u64, u64) {
        c.query_row("SELECT (SELECT count(*) FROM journal)+(SELECT count(*) FROM task_events),
                            (SELECT count(*) FROM history_shares),(SELECT count(*) FROM history_share_items)",
                    [],|r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap()
    };
    let before = counts(&f.c());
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
    assert_eq!(counts(&f.c()), before);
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
    assert_eq!(counts(&f.c()), (before.0 + 6, before.1 + 1, before.2 + 4));
    assert_eq!(f.revision(), revision + 1);
    assert_eq!(
        f.store.execute_membership(&f.keys[0], request).unwrap(),
        outcome
    );
    assert_eq!(counts(&f.c()), (before.0 + 6, before.1 + 1, before.2 + 4));
}
