#![allow(clippy::unwrap_used)]
use super::*;
use crate::Scope;
use connect_protocol::{conversations::CreateRequest, Limits, Operation, Outcome};
use serde_json::json;
struct F {
    _tmp: tempfile::TempDir,
    s: Store,
    writer: std::sync::Arc<connect_durable::Durable>,
    root: String,
    owner: String,
    peer: String,
    candidates: Vec<Candidate>,
}
impl F {
    fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let s =
            Store::initialize_owned_for_test(&tmp.path().join("state.sqlite3"), Limits::default())
                .unwrap();
        let owner = s.create_identity("root").unwrap().id;
        let peer = s.create_identity("peer").unwrap().id;
        let writer = crate::artifacts::bind_test_writer(&s, &[&owner, &peer]);
        s.load_runtime_memberships().unwrap();
        let root = s
            .issue(&owner, Scope::operator(), crate::now() + 600)
            .unwrap()
            .id;
        let mut candidates = vec![];
        for n in 0..2 {
            let Outcome::Conversation(room) = s
                .execute(
                    &root,
                    &Operation::Create {
                        request_id: format!("room-{n}"),
                        request: CreateRequest::persistent(vec![peer.clone()]),
                    },
                )
                .unwrap()
            else {
                panic!()
            };
            let member =
                crate::audience::member(&s.connection().unwrap(), &peer, &room.id, true).unwrap();
            candidates.push(
                Candidate {
                    view: IncomingContactCandidate {
                        id: String::new(),
                        route_id: format!("configured-{n}"),
                        conversation_id: room.id,
                        endpoint_id: format!("fixture-endpoint-{n}"),
                        participant_id: member.participant_id,
                        membership_epoch: member.membership_epoch,
                    },
                    identity_id: peer.clone(),
                    source: json!({"policy":"original","control_url":"PRIVATE-CONTROL-CANARY"}),
                }
                .seal()
                .unwrap(),
            );
        }
        Self {
            _tmp: tmp,
            s,
            writer,
            root,
            owner,
            peer,
            candidates,
        }
    }
    fn proof<'a>(&'a self, event: &'a str, resource: &'a str) -> Capture<'a> {
        let mut proof = Capture {
            source: Source {
                kind: IncomingContactKind::Voice,
                provider: "vapi",
                account_reference: "SELECTED_ACCOUNT",
                credential_id: &self.root,
                binding: Value::Null,
            },
            provider_id: resource,
            event_id: event,
            event_digest: event,
            payload: Value::Null,
            candidates: self.candidates.clone(),
            reason: IncomingContactReason::AmbiguousRoute,
        };
        let tenant = tenant(&self.s.connection().unwrap(), &self.owner).unwrap();
        voice::test_capture(&self.owner, &tenant, &mut proof);
        proof
    }
    fn save(&self, proof: &Capture<'_>) -> Result<String> {
        self.save_on(&self.s, proof)
    }
    fn save_on(&self, store: &Store, proof: &Capture<'_>) -> Result<String> {
        let mut c = store.connection()?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let mut batch = incoming::Batch::decisions(&tx)?;
        let hash = digest(proof.event_digest.as_bytes());
        let evidence = Capture {
            source: Source {
                kind: proof.source.kind,
                provider: proof.source.provider,
                credential_id: proof.source.credential_id,
                account_reference: proof.source.account_reference,
                binding: proof.source.binding.clone(),
            },
            provider_id: proof.provider_id,
            event_id: proof.event_id,
            event_digest: if proof.event_digest.len() == 64 {
                proof.event_digest
            } else {
                &hash
            },
            payload: proof.payload.clone(),
            candidates: proof.candidates.clone(),
            reason: proof.reason,
        };
        let id = capture_voice(&tx, &evidence, store, &mut batch)?;
        batch.commit(store, tx, || true)?;
        Ok(id)
    }
    fn custody_facts(&self) -> u64 {
        self.s
            .connection()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM durable_journal_facts WHERE subject_kind=48",
                [],
                |r| r.get(0),
            )
            .unwrap()
    }
    fn count(&self, t: &str) -> u64 {
        self.s
            .connection()
            .unwrap()
            .query_row(&format!("SELECT count(*) FROM {t}"), [], |r| r.get(0))
            .unwrap()
    }
}
#[test]
fn incoming_voice_binds_the_current_journal_credential_to_the_account_owner() {
    let f = F::new();
    let wrong =
        f.s.issue(&f.peer, Scope::operator(), crate::now() + 600)
            .unwrap()
            .id;
    let mut capture = f.proof("incoming-voice", "call");
    capture.source.kind = IncomingContactKind::Voice;
    capture.source.provider = "vapi";
    let tenant = tenant(&f.s.connection().unwrap(), &f.owner).unwrap();
    let hash = voice::test_capture(&f.owner, &tenant, &mut capture);
    capture.event_digest = &hash;
    let base = f.count("durable_journal_facts");
    let deliveries = f.count("durable_journal_deliveries");
    let before = f.count("operations");
    {
        let mut c = f.s.connection().unwrap();
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        let mut batch = incoming::Batch::decisions(&tx).unwrap();
        let hold = capture_voice(&tx, &capture, &f.s, &mut batch).unwrap();
        let guard = std::cell::Cell::new(0);
        assert!(batch
            .commit(&f.s, tx, || {
                guard.set(guard.get() + 1);
                guard.get() == 1
            })
            .is_err());
        assert_eq!(guard.get(), 2);
        drop(c);
        assert!(f.s.incoming_contact(&f.root, &hold).is_err());
        assert_eq!(f.count("durable_journal_facts"), base);
    }
    let hold = f.save(&capture).unwrap();
    assert_eq!(f.save(&capture).unwrap(), hold);
    assert_eq!(f.count("durable_journal_facts"), base + 1);
    assert_eq!(f.count("incoming_contact_audit"), 0);
    assert!(f.s.incoming_contact(&wrong, &hold).is_err());
    assert!(f.s.incoming_contact("missing", &hold).is_err());
    assert!(crate::identity::actor_from_connection_at(
        &f.s.connection().unwrap(),
        &f.root,
        crate::now() + 601
    )
    .is_err());
    assert_eq!(
        f.s.incoming_contact(&f.root, &hold).unwrap().state,
        IncomingContactState::Held
    );
    assert_eq!(f.count("main.credentials"), 0);
    let audit = |actor: &str, credential: &str, at: i64| {
        f.s.connection().unwrap().execute(
            "INSERT INTO incoming_contact_audit(hold_id,event_type,actor_identity_id,actor_credential_id,created_at)
             VALUES(?1,'held',?2,?3,?4)",
            params![hold, actor, credential, at],
        )
    };
    assert!(audit(&f.owner, &wrong, crate::now()).is_err());
    assert!(audit(&f.peer, &wrong, crate::now()).is_err());
    assert!(audit(&f.owner, "missing", crate::now()).is_err());
    assert!(audit(&f.owner, &f.root, crate::now() + 601).is_err());
    f.s.reject_incoming_contact(&f.root, "decline", &hold, 0, "Unresolved ambiguity")
        .unwrap();
    let replay =
        f.s.reject_incoming_contact(&f.root, "decline", &hold, 0, "Unresolved ambiguity")
            .unwrap();
    assert_eq!(replay.state, IncomingContactState::Rejected);
    assert!(f
        .s
        .reject_incoming_contact(&f.root, "decline", &hold, 0, "Changed")
        .is_err());
    assert_eq!(f.count("durable_journal_facts"), base + 2);
    assert_eq!(f.count("durable_journal_deliveries"), deliveries);
    assert_eq!(f.count("operations"), before);
    let actor = f.s.revalidate(&f.root).unwrap();
    f.s.revoke(&actor, &f.root).unwrap();
    assert!(audit(&f.owner, &f.root, crate::now()).is_err());
    assert!(f.save(&capture).is_err());
    assert!(f.s.incoming_contact(&f.root, &hold).is_err());
    for table in [
        "incoming_contact_resources",
        "incoming_contact_holds",
        "incoming_contact_receipts",
        "incoming_contact_rejections",
        "incoming_contact_audit",
    ] {
        assert_eq!(f.count(table), 0, "{table}");
    }
}
#[test]
fn account_custody_holding_is_private_and_does_not_create_communication() {
    let f = F::new();
    let before = f.count("journal");
    let id = f.save(&f.proof("event", "resource")).unwrap();
    assert_eq!(f.count("journal"), before);
    assert_eq!(f.count("messages"), 0);
    assert_eq!(f.count("incoming_contact_audit"), 0);
    assert!(f.custody_facts() >= 1);
    let view = f.s.incoming_contact(&f.root, &id).unwrap();
    assert_eq!(view.state, IncomingContactState::Held);
    assert_eq!(view.candidates.len(), 2);
    let encoded = serde_json::to_string(&view).unwrap();
    assert!(
        !encoded.contains("PRIVATE-INCOMING-BODY") && !encoded.contains("PRIVATE-CONTROL-CANARY")
    );
}
#[test]
fn event_and_resource_replay_preserve_original_candidates_and_one_hold() {
    let f = F::new();
    let p = f.proof("event", "resource");
    let id = f.save(&p).unwrap();
    assert_eq!(f.save(&p).unwrap(), id);
    let mut replay = f.proof("retry-event", "resource");
    replay.candidates.truncate(1);
    replay.candidates[0].source = json!({"policy":"later"});
    assert_eq!(f.save(&replay).unwrap(), id);
    assert_eq!(f.count("incoming_contact_holds"), 0);
    assert_eq!(
        f.s.incoming_contacts(&f.root, None, 32)
            .unwrap()
            .contacts
            .len(),
        1
    );
    assert_eq!(f.count("incoming_contact_audit"), 0);
    assert!(f.custody_facts() >= 1);
    let old = f.s.incoming_contact(&f.root, &id).unwrap();
    assert_eq!(old.candidates.len(), 2);
    assert_eq!(
        old.candidates[0].id,
        p.candidates
            .iter()
            .map(|c| c.view.id.clone())
            .min()
            .unwrap()
    );
    let mut conflicting = f.proof("event", "resource");
    conflicting.event_digest = "changed-data";
    assert_eq!(f.save(&conflicting).unwrap_err().code, "conflict");
    assert_eq!(f.count("incoming_contact_receipts"), 0);
    assert_eq!(f.custody_facts(), 2);
}
#[test]
fn reused_resource_content_is_quarantined_and_account_reference_scopes_ids() {
    let f = F::new();
    let first = f.save(&f.proof("event", "same-provider-id")).unwrap();
    let mut reused = f.proof("later-event", "same-provider-id");
    reused.payload["created_at"] = json!(51);
    reused.candidates.truncate(1);
    let second = f.save(&reused).unwrap();
    assert_ne!(first, second);
    assert_eq!(
        f.s.incoming_contact(&f.root, &second).unwrap().reason,
        IncomingContactReason::ResourceConflict
    );
    let mut other = f.proof("event", "same-provider-id");
    other.source.account_reference = "DIFFERENT_ACCOUNT";
    let tenant = tenant(&f.s.connection().unwrap(), &f.owner).unwrap();
    voice::test_capture(&f.owner, &tenant, &mut other);
    let third = f.save(&other).unwrap();
    assert_ne!(first, third);
    assert_eq!(f.count("incoming_contact_resources"), 0);
    assert_eq!(f.custody_facts(), 3);
    assert_eq!(f.count("messages"), 0);
}
#[test]
fn current_admin_owner_recipient_scope_and_revocation_precede_read_or_replay() {
    let f = F::new();
    let id = f.save(&f.proof("event", "resource")).unwrap();
    let other = f.s.create_identity("other-admin").unwrap().id;
    let other =
        f.s.issue(&other, Scope::operator(), crate::now() + 600)
            .unwrap()
            .id;
    assert!(f.s.incoming_contact(&other, &id).is_err());
    assert!(f
        .s
        .incoming_contacts(&other, None, 10)
        .unwrap()
        .contacts
        .is_empty());
    let mut scope = Scope::operator();
    scope.recipients = vec![];
    let narrowed = f.s.issue(&f.owner, scope, crate::now() + 600).unwrap().id;
    assert!(f.s.incoming_contact(&narrowed, &id).is_err());
    assert!(f
        .s
        .incoming_contacts(&narrowed, None, 10)
        .unwrap()
        .contacts
        .is_empty());
    f.s.revoke(&f.s.revalidate(&f.root).unwrap(), &f.root)
        .unwrap();
    assert!(f.s.incoming_contact(&f.root, &id).is_err());
    assert!(f.save(&f.proof("event", "resource")).is_err());
}
#[test]
fn rejected_contact_has_one_attributed_current_receipt_and_no_delivery() {
    let f = F::new();
    let id = f.save(&f.proof("event", "resource")).unwrap();
    let rejected =
        f.s.reject_incoming_contact(&f.root, "reject-once", &id, 0, "No authorized destination")
            .unwrap();
    assert_eq!(rejected.state, IncomingContactState::Rejected);
    assert_eq!(rejected.revision, 1);
    assert_eq!(
        f.s.reject_incoming_contact(&f.root, "reject-once", &id, 0, "No authorized destination")
            .unwrap(),
        rejected
    );
    assert!(f
        .s
        .reject_incoming_contact(&f.root, "reject-once", &id, 0, "Changed intent")
        .is_err());
    assert!(f
        .s
        .reject_incoming_contact(
            &f.root,
            "different-decision",
            &id,
            0,
            "No authorized destination"
        )
        .is_err());
    assert_eq!(f.count("incoming_contact_rejections"), 0);
    assert_eq!(f.count("incoming_contact_audit"), 0);
    assert_eq!(f.custody_facts(), 2);
    assert_eq!(f.count("messages"), 0);
    f.s.revoke(&f.s.revalidate(&f.root).unwrap(), &f.root)
        .unwrap();
    assert!(f
        .s
        .reject_incoming_contact(&f.root, "reject-once", &id, 0, "No authorized destination")
        .is_err());
}
#[test]
fn private_cursor_is_bounded_owner_and_scope_bound() {
    let f = F::new();
    for n in 0..3 {
        f.save(&f.proof(&format!("event-{n}"), &format!("resource-{n}")))
            .unwrap();
    }
    let page = f.s.incoming_contacts(&f.root, None, 1).unwrap();
    let token = page.next.unwrap();
    assert!(token.starts_with("ev1_"));
    let next = f.s.incoming_contacts(&f.root, Some(&token), 1).unwrap();
    assert_ne!(page.contacts[0].id, next.contacts[0].id);
    let other = f.s.create_identity("other-admin").unwrap().id;
    let other =
        f.s.issue(&other, Scope::operator(), crate::now() + 600)
            .unwrap()
            .id;
    assert!(f.s.incoming_contacts(&other, Some(&token), 1).is_err());
    let mut scope = Scope::operator();
    scope.recipients = vec![f.peer.clone()];
    let limited = f.s.issue(&f.owner, scope, crate::now() + 600).unwrap().id;
    assert!(f.s.incoming_contacts(&limited, Some(&token), 1).is_err());
    assert!(f.s.incoming_contacts(&f.root, None, 0).is_err());
    assert!(f.s.incoming_contacts(&f.root, None, 33).is_err());
}
#[test]
fn receipt_audit_and_hold_rows_roll_back_together_on_storage_failure() {
    let f = F::new();
    f.s.connection().unwrap().execute_batch("CREATE TRIGGER fail_incoming_audit BEFORE INSERT ON durable_journal_facts WHEN NEW.subject_kind=48 BEGIN SELECT RAISE(ABORT,'fixture failure'); END;").unwrap();
    assert!(f.save(&f.proof("event", "resource")).is_err());
    for table in [
        "incoming_contact_resources",
        "incoming_contact_holds",
        "incoming_contact_receipts",
        "incoming_contact_audit",
    ] {
        assert_eq!(f.count(table), 0);
    }
    f.s.connection()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_incoming_audit")
        .unwrap();
    f.save(&f.proof("event", "resource")).unwrap();
    assert_eq!(f.count("incoming_contact_holds"), 0);
    assert_eq!(
        f.s.incoming_contacts(&f.root, None, 32)
            .unwrap()
            .contacts
            .len(),
        1
    );
}
#[test]
fn original_custody_and_rejection_audit_are_immutable_and_in_snapshot_digest() {
    let f = F::new();
    let before = Store::inspect_snapshot(f.s.path()).unwrap();
    let id = f.save(&f.proof("event", "resource")).unwrap();
    let after = Store::inspect_snapshot(f.s.path()).unwrap();
    assert_ne!(before.digest, after.digest);
    assert_eq!(after.schema, crate::SCHEMA_VERSION);
    f.s.reject_incoming_contact(&f.root, "reject", &id, 0, "Unresolved ambiguity")
        .unwrap();
    let c = f.s.connection().unwrap();
    let leaked: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM durable_journal_facts WHERE subject_kind=48 AND (instr(body,'Unresolved ambiguity')>0 OR instr(body,'+15555550111')>0))", [], |r|r.get(0)).unwrap();
    assert!(!leaked);
    drop(c);
    assert_eq!(f.custody_facts(), 2);
    assert_ne!(
        Store::inspect_snapshot(f.s.path()).unwrap().digest,
        after.digest
    );
}

#[test]
fn administrative_store_cannot_capture_provider_evidence() {
    let f = F::new();
    let administration = Store::open_administration(f.s.path(), Limits::default()).unwrap();
    assert!(f
        .save_on(&administration, &f.proof("event", "resource"))
        .is_err());
    assert_eq!(f.custody_facts(), 0);
    assert_eq!(f.count("incoming_contact_holds"), 0);
}

#[test]
fn current_candidate_epoch_and_payload_budgets_refuse_without_partial_custody() {
    let f = F::new();
    let mut stale = f.proof("event", "resource");
    stale.candidates[0].view.membership_epoch += 1;
    assert_eq!(f.save(&stale).unwrap_err().code, "forbidden");
    let mut huge = f.proof("event", "resource");
    huge.payload = json!({"body":"x".repeat(65536)});
    assert!(f.save(&huge).is_err());
    let mut duplicate = f.proof("event", "resource");
    duplicate.candidates[1] = duplicate.candidates[0].clone();
    assert!(f.save(&duplicate).is_err());
    assert_eq!(f.count("incoming_contact_resources"), 0);
    assert_eq!(f.count("incoming_contact_audit"), 0);
}
#[test]
fn custody_capacity_refuses_before_reserving_a_resource_or_event() {
    let mut f = F::new();
    f.s.limits.operation_receipts = 2;
    assert_eq!(
        f.save(&f.proof("event", "resource")).unwrap_err().code,
        "capacity-exceeded"
    );
    for table in [
        "incoming_contact_resources",
        "incoming_contact_holds",
        "incoming_contact_receipts",
        "incoming_contact_audit",
    ] {
        assert_eq!(f.count(table), 0);
    }
}

#[test]
fn delivery_sql_requires_original_candidate_real_message_and_one_resource() {
    let f = F::new();
    let id = f.save(&f.proof("event", "resource")).unwrap();
    let key =
        f.s.issue(&f.peer, Scope::operator(), crate::now() + 600)
            .unwrap()
            .id;
    let send = |cid: &str, request: &str| {
        let Outcome::Accepted { message_id, .. } =
            f.s.execute(
                &key,
                &Operation::Send {
                    request_id: request.into(),
                    conversation_id: cid.into(),
                    message: connect_protocol::messages::MessageDraft::text_all(
                        "PRIVATE-INCOMING-BODY",
                    ),
                },
            )
            .unwrap()
        else {
            panic!()
        };
        message_id
    };
    let selected = &f.candidates[0];
    let other_message = send(&f.candidates[1].view.conversation_id, "wrong-room");
    let original_message = send(&selected.view.conversation_id, "right-room");
    let c = f.s.connection().unwrap();
    let (actor, name) = admin(&c, &f.root).unwrap();
    let resource = visible(&c, &actor, &name, &id).unwrap().resource;
    let insert = |snapshot: &str, message: &str, credential: &str| {
        c.execute("INSERT INTO incoming_contact_deliveries(resource_id,hold_id,candidate_id,candidate_json,message_id,outcome_json,actor_identity_id,actor_credential_id,operation_id,created_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'fixture-resolve',?9)",params![resource,id,selected.view.id,snapshot,message,"{}",f.owner,credential,crate::now()])
    };
    let snapshot = encoded(selected).unwrap();
    assert!(insert(&snapshot, &other_message, &f.root).is_err());
    assert!(insert(&snapshot, "not-a-message", &f.root).is_err());
    assert!(insert(&snapshot, &original_message, &key).is_err());
    let mut changed = selected.clone();
    changed.source = json!({"policy":"different"});
    assert!(insert(&encoded(&changed).unwrap(), &original_message, &f.root).is_err());
    // Even an otherwise genuine ordinary message cannot authorize a
    // delivery or alter the private journal's resource namespace.
    assert!(insert(&snapshot, &original_message, &f.root).is_err());
    drop(c);
    assert_eq!(
        f.s.incoming_contact(&f.root, &id).unwrap().state,
        IncomingContactState::Held
    );
    assert_eq!(f.custody_facts(), 1);
    assert!(f
        .s
        .resolve_incoming_sms_contact(&f.root, "wrong-kind", &id, 0, &selected.view.id)
        .is_err());
}

#[test]
fn restored_custody_preserves_opaque_cursor_rejection_and_resource_replay() {
    let f = F::new();
    let id = f.save(&f.proof("event-1", "resource-1")).unwrap();
    f.save(&f.proof("event-2", "resource-2")).unwrap();
    let rejected =
        f.s.reject_incoming_contact(&f.root, "reject-once", &id, 0, "Keep unassigned")
            .unwrap();
    let cursor =
        f.s.incoming_contacts(&f.root, None, 1)
            .unwrap()
            .next
            .unwrap();
    let backup = f._tmp.path().join("custody-backup.sqlite3");
    let snapshot = f.s.backup(&backup).unwrap();
    let bytes = std::fs::read(&backup).unwrap();
    let path = f._tmp.path().join("restored.sqlite3");
    std::fs::copy(&backup, &path).unwrap();
    Store::protected_sdp_snapshot(&backup, Some(f.writer.ids()), Some(&path)).unwrap();
    let restored = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    let _writer = crate::artifacts::bind_test_writer(&restored, &[]);
    restored.load_runtime_memberships().unwrap();
    assert_ne!(restored.runtime_epoch(), f.s.runtime_epoch());
    assert_eq!(restored.incoming_contact(&f.root, &id).unwrap(), rejected);
    assert_eq!(
        restored
            .reject_incoming_contact(&f.root, "reject-once", &id, 0, "Keep unassigned")
            .unwrap(),
        rejected
    );
    assert_eq!(
        restored
            .incoming_contacts(&f.root, Some(&cursor), 1)
            .unwrap()
            .contacts
            .len(),
        1
    );
    assert_eq!(
        f.save_on(&restored, &f.proof("event-1", "resource-1"))
            .unwrap(),
        id
    );
    let c = restored.connection().unwrap();
    assert_eq!(
        c.query_row(
            "SELECT count(*) FROM durable_journal_facts WHERE subject_kind=48",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        3
    );
    assert_eq!(
        c.query_row("SELECT count(*) FROM messages", [], |r| r.get::<_, u64>(0))
            .unwrap(),
        0
    );
    drop(c);
    assert_eq!(std::fs::read(&backup).unwrap(), bytes);
    assert_eq!(Store::inspect_snapshot(&backup).unwrap(), snapshot);
}
