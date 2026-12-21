use super::*;
use connect_protocol::{membership::*, receipts::ClientReceiptState, transitions::OperationState};
struct ReadFixture {
    f: Fixture,
    sender: String,
    sender_credential: String,
    command: PeerReadReceiptCommand,
}
impl ReadFixture {
    fn new() -> Self {
        let f = Fixture::new(300);
        let sender = f.store.create_identity("receipt-sender").unwrap().id;
        let sender_credential = f
            .store
            .issue(
                &sender,
                Scope::collaboration(vec!["*".into()]),
                crate::now() + 300,
            )
            .unwrap()
            .id;
        let snapshot = f.store.membership_snapshot(&f.user, &f.cid).unwrap();
        f.store
            .execute_membership(
                &f.user,
                MembershipRequest {
                    operation_id: "add-receipt-sender".into(),
                    conversation_id: f.cid.clone(),
                    expected_revision: snapshot.revision,
                    change: MembershipAction::Add {
                        identity_id: sender.clone(),
                        kind: IdentityKind::Human,
                        role: "participant".into(),
                    },
                },
            )
            .unwrap();
        let mut message = MessageDraft::text_all("read report source");
        message.msg_id = Some("receipt-source".into());
        f.store
            .execute(
                &sender_credential,
                &Operation::Send {
                    request_id: "receipt-source-send".into(),
                    conversation_id: f.cid.clone(),
                    message,
                },
            )
            .unwrap();
        f.store
            .execute(
                &f.user,
                &Operation::ReceiptPreferencesSet {
                    request_id: "receipt-preferences".into(),
                    conversation_id: f.cid.clone(),
                    delivery: true,
                    read: true,
                },
            )
            .unwrap();
        let participant = f
            .store
            .membership_snapshot(&f.user, &f.cid)
            .unwrap()
            .participants
            .into_iter()
            .find(|p| p.identity_id == f.identity)
            .unwrap()
            .participant_id;
        let command = PeerReadReceiptCommand {
            operation_id: "canonical-read".into(),
            conversation_id: f.cid.clone(),
            message_id: "receipt-source".into(),
            by_participant: Some(participant),
            read_at: chrono::DateTime::from_timestamp(1, 0).unwrap(),
        };
        Self {
            f,
            sender,
            sender_credential,
            command,
        }
    }
    fn request(&self, command: &PeerReadReceiptCommand) -> PeerAuthorityRequest {
        let mut request = self.f.request.clone();
        request.command = PeerCommand::ReadReceipt(command.clone());
        request
    }
    fn counts(&self) -> (i64, i64, i64) {
        use connect_durable::session_journal::{SUBJECT_MESSAGE, SUBJECT_RECEIPT_STATE};
        let c = self.f.store.connection().unwrap();
        // One queued source, one independent client read, and its exact
        // original sender and reader addresses. No implicit delivered report.
        let (source,reports,edges,extra,legacy):(i64,i64,i64,i64,i64)=c.query_row(
            "SELECT
             (SELECT count(*) FROM durable_journal_facts WHERE subject_kind=?1 AND mutation_id='receipt-source-send'
                AND json_extract(CAST(body AS TEXT),'$.change.message')='receipt-source'),
             (SELECT count(*) FROM durable_journal_facts WHERE subject_kind=?2 AND mutation_id='canonical-read'
                AND json_extract(CAST(body AS TEXT),'$.change.receipt')='read'
                AND json_extract(CAST(body AS TEXT),'$.change.actor.identity')=?3
                AND json_extract(CAST(body AS TEXT),'$.change.actor.epoch')=1),
             (SELECT count(*) FROM durable_journal_facts f JOIN durable_journal_deliveries d ON d.seq=f.seq
                WHERE f.subject_kind=?2 AND f.mutation_id='canonical-read' AND d.membership_epoch=1
                AND d.projection=1 AND EXISTS(SELECT 1 FROM json_each(CAST(f.body AS TEXT),'$.change.recipients') a
                    WHERE a.value->>'$.identity' IN (?3,?4) AND a.value->>'$.principal'=d.recipient_k)),
             (SELECT count(*) FROM durable_journal_facts WHERE subject_kind=?2 AND mutation_id NOT IN ('receipt-preferences','canonical-read')),
             (SELECT count(*) FROM message_receipts WHERE message_id='receipt-source') +
             (SELECT count(*) FROM journal WHERE kind='message_receipt')",
            rusqlite::params![SUBJECT_MESSAGE,SUBJECT_RECEIPT_STATE,self.f.identity,self.sender],
            |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).unwrap();
        assert_eq!((source, extra, legacy), (1, 0, 0));
        (source, reports, edges)
    }
}
#[test]
fn canonical_read_receipt_exact_claim_and_original_recipient_share_control_ledger() {
    let r = ReadFixture::new();
    let f = &r.f;
    let native = f.store.execute(&f.user, &r.command.operation()).unwrap();
    let counts = r.counts();
    // UCTP §9 keeps read and delivered independent, even when both are enabled.
    assert_eq!(counts, (1, 1, 2));
    let proof = f.admit(&r.request(&r.command)).unwrap();
    let record = f
        .store
        .execute_read_receipt_with_peer(&f.user, &r.command, &proof)
        .unwrap();
    assert_eq!(record.state, OperationState::Completed);
    assert_eq!(record.result, Some(serde_json::to_value(native).unwrap()));
    assert_eq!(r.counts(), counts);
    for field in 0..5 {
        let mut changed = r.command.clone();
        match field {
            0 => changed.operation_id = "other".into(),
            1 => changed.conversation_id = "other".into(),
            2 => changed.message_id = "other".into(),
            3 => changed.by_participant = None,
            _ => changed.read_at += chrono::Duration::seconds(1),
        };
        assert_eq!(
            f.store
                .execute_read_receipt_with_peer(&f.user, &changed, &proof)
                .unwrap_err()
                .code,
            "forbidden"
        );
    }
    assert_eq!(r.counts(), counts);
    drop(proof);
    // A fresh signed report can change its diagnostic time while keeping the
    // same logical read intent; this never appends another receipt fact.
    let mut later = r.command.clone();
    later.read_at = chrono::Utc::now();
    later.by_participant = None;
    let proof = f.admit(&r.request(&later)).unwrap();
    assert_eq!(
        f.store
            .execute_read_receipt_with_peer(&f.user, &later, &proof)
            .unwrap()
            .record_id,
        record.record_id
    );
    assert_eq!(r.counts(), counts);
    drop(proof);
    let mut spoofed = r.command.clone();
    spoofed.by_participant = Some("other-participant".into());
    assert_eq!(f.admit(&r.request(&spoofed)).unwrap_err().code, "forbidden");
    let foreign = Fixture::new(300);
    let foreign_proof = foreign.admit(&foreign.request).unwrap();
    assert_eq!(
        f.store
            .execute_read_receipt_with_peer(&f.user, &r.command, &foreign_proof)
            .unwrap_err()
            .code,
        "forbidden"
    );
    // Being the sender or a manager is not original recipient authority.
    assert_eq!(
        f.store
            .execute(
                &r.sender_credential,
                &Operation::MessageReceipt {
                    request_id: "sender-spoof".into(),
                    conversation_id: f.cid.clone(),
                    message_id: r.command.message_id.clone(),
                    state: ClientReceiptState::Read
                }
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
}
#[test]
fn canonical_read_receipt_keeps_departed_sender_fenced_without_reader_reentry() {
    let r = ReadFixture::new();
    let f = &r.f;
    let snapshot = f
        .store
        .membership_snapshot(&r.sender_credential, &f.cid)
        .unwrap();
    f.store
        .execute_membership(
            &r.sender_credential,
            MembershipRequest {
                operation_id: "sender-leave".into(),
                conversation_id: f.cid.clone(),
                expected_revision: snapshot.revision,
                change: MembershipAction::Leave {},
            },
        )
        .unwrap();
    let proof = f.admit(&r.request(&r.command)).unwrap();
    assert!(f.store.authority_covers(
        &proof._scopes,
        &[AuthorityScope::identity(&r.sender, AuthorityMode::Read).unwrap()]
    ));
    let store = f.store.clone();
    let admin = f.admin.clone();
    let sender = r.sender.clone();
    let writer = std::thread::spawn(move || {
        store.execute_provisioning(
            &admin,
            ProvisioningCommand::RevokeIdentity {
                operation_id: "retire-receipt-sender".into(),
                identity_id: sender,
                expected_revision: 0,
            },
        )
    });
    crate::authority_fences::test_wait_for_writer(
        &f.store,
        &AuthorityScope::identity(&r.sender, AuthorityMode::Write).unwrap(),
    );
    let started = Instant::now();
    let record = f
        .store
        .execute_read_receipt_with_peer(&f.user, &r.command, &proof)
        .unwrap();
    assert_eq!(record.state, OperationState::Completed);
    assert!(started.elapsed() < Duration::from_millis(500));
    assert!(!writer.is_finished());
    drop(proof);
    writer.join().unwrap().unwrap();
}
#[test]
fn canonical_read_receipt_source_expiring_behind_sql_wait_leaves_no_fact_or_ledger_effect() {
    let r = ReadFixture::new();
    let f = &r.f;
    let mut proof = f.admit(&r.request(&r.command)).unwrap();
    proof.limit_expiry(crate::now() + 1).unwrap();
    let before = r.counts();
    let c = f.store.connection().unwrap();
    let store = f.store.clone();
    let credential = f.user.clone();
    let command = r.command.clone();
    let entered = Arc::new(std::sync::Barrier::new(2));
    let worker_entered = entered.clone();
    let worker = std::thread::spawn(move || {
        worker_entered.wait();
        store.execute_read_receipt_with_peer(&credential, &command, &proof)
    });
    entered.wait();
    std::thread::sleep(Duration::from_millis(1100));
    drop(c);
    assert_eq!(worker.join().unwrap().unwrap_err().code, "forbidden");
    assert_eq!(r.counts(), before);
    let c = f.store.connection().unwrap();
    let count: i64 = c
        .query_row(
            "SELECT (SELECT COUNT(*) FROM operations WHERE operation_id='canonical-read')
                 + (SELECT COUNT(*) FROM durable_journal_facts WHERE mutation_id='canonical-read')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn canonical_read_receipt_readmission_and_explicit_history_do_not_restore_report_authority() {
    let r = ReadFixture::new();
    let f = &r.f;
    let proof = f.admit(&r.request(&r.command)).unwrap();
    f.store
        .execute_read_receipt_with_peer(&f.user, &r.command, &proof)
        .unwrap();
    drop(proof);
    let before = r.counts();
    let snapshot = f.store.membership_snapshot(&f.user, &f.cid).unwrap();
    f.store
        .execute_membership(
            &f.user,
            MembershipRequest {
                operation_id: "reporter-leave".into(),
                conversation_id: f.cid.clone(),
                expected_revision: snapshot.revision,
                change: MembershipAction::Leave {},
            },
        )
        .unwrap();
    let snapshot = f
        .store
        .membership_snapshot(&r.sender_credential, &f.cid)
        .unwrap();
    f.store
        .execute_membership(
            &f.admin,
            MembershipRequest {
                operation_id: "reporter-readmit".into(),
                conversation_id: f.cid.clone(),
                expected_revision: snapshot.revision,
                change: MembershipAction::Add {
                    identity_id: f.identity.clone(),
                    kind: IdentityKind::Human,
                    role: "reviewer".into(),
                },
            },
        )
        .unwrap();
    let snapshot = f
        .store
        .membership_snapshot(&r.sender_credential, &f.cid)
        .unwrap();
    let subject = snapshot
        .participants
        .iter()
        .find(|p| p.identity_id == f.identity)
        .unwrap();
    assert_eq!(subject.membership_epoch, 2);
    f.store
        .execute_membership(
            &r.sender_credential,
            MembershipRequest {
                operation_id: "share-prior-report-source".into(),
                conversation_id: f.cid.clone(),
                expected_revision: snapshot.revision,
                change: MembershipAction::ShareHistory {
                    resources: vec![ContentRef {
                        kind: ContentKind::Message,
                        id: r.command.message_id.clone(),
                    }],
                    participants: vec![subject.participant_id.clone()],
                    provenance: "explicit retained history".into(),
                },
            },
        )
        .unwrap();
    let Outcome::History { messages, .. } = f
        .store
        .execute(
            &f.user,
            &Operation::History {
                conversation_id: f.cid.clone(),
                after: None,
                limit: 100,
            },
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(messages
        .iter()
        .any(|message| message.id == r.command.message_id));
    assert_eq!(
        f.admit(&r.request(&r.command)).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(
        f.store
            .execute(&f.user, &r.command.operation())
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        f.store
            .execute_operation_action(
                &f.user,
                connect_protocol::transitions::OperationAction::Get {
                    operation_id: r.command.operation_id.clone()
                }
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(r.counts(), before);
}

#[test]
fn canonical_read_receipt_storage_failure_rolls_back_fact_and_ledger_then_same_id_recovers() {
    let r = ReadFixture::new();
    let f = &r.f;
    let before = r.counts();
    let proof = f.admit(&r.request(&r.command)).unwrap();
    assert_eq!(before, (1, 0, 0));
    f.store
        .connection()
        .unwrap()
        .execute_batch(&format!(
            "CREATE TRIGGER refuse_receipt_journal BEFORE INSERT ON durable_journal_deliveries
         WHEN EXISTS(SELECT 1 FROM durable_journal_facts f WHERE f.seq=NEW.seq
           AND f.subject_kind={} AND f.mutation_id='canonical-read') BEGIN
           SELECT RAISE(ABORT,'fixture receipt storage failure'); END;",
            connect_durable::session_journal::SUBJECT_RECEIPT_STATE
        ))
        .unwrap();
    assert_eq!(
        f.store
            .execute_read_receipt_with_peer(&f.user, &r.command, &proof)
            .unwrap_err()
            .code,
        "storage-unavailable"
    );
    assert_eq!(r.counts(), before);
    let c = f.store.connection().unwrap();
    let count: i64 = c
        .query_row(
            "SELECT (SELECT COUNT(*) FROM operations WHERE operation_id='canonical-read')
                 + (SELECT COUNT(*) FROM durable_journal_facts WHERE mutation_id='canonical-read')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 0);
    c.execute_batch("DROP TRIGGER refuse_receipt_journal;")
        .unwrap();
    drop(c);
    let result = f
        .store
        .execute_read_receipt_with_peer(&f.user, &r.command, &proof)
        .unwrap();
    assert_eq!(result.state, OperationState::Completed);
    assert_eq!(r.counts(), (1, 1, 2));
}

/// ALIGN-023 M4 and M5: the recipient's own unrestricted credential may
/// receipt the message. The sender may not receipt their own message, and a
/// credential of the same recipient whose recipient scope excludes the
/// sender may not address a receipt to that sender. Neither refusal records
/// a fact or a ledger effect.
#[test]
fn receipts_exclude_the_sender_and_senders_outside_the_actor_scope() {
    let r = ReadFixture::new();
    let f = &r.f;
    let receipt = |id: &str| Operation::MessageReceipt {
        request_id: id.into(),
        conversation_id: f.cid.clone(),
        message_id: r.command.message_id.clone(),
        state: ClientReceiptState::Delivered,
    };
    let before = r.counts();
    assert_eq!(
        f.store
            .execute(&r.sender_credential, &receipt("own"))
            .unwrap_err()
            .code,
        "forbidden"
    );
    // The same recipient, scoped to everyone except the sender.
    let bystander = f.store.create_identity("receipt-bystander").unwrap().id;
    let scoped = f
        .store
        .issue(
            &f.identity,
            Scope::collaboration(vec![bystander.clone(), f.identity.clone()]),
            crate::now() + 300,
        )
        .unwrap()
        .id;
    assert_eq!(
        f.store
            .execute(&scoped, &receipt("scoped"))
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(r.counts(), before);
    // Positive control: the same narrowed credential that also names the
    // sender reaches it with the same command.
    let named = f
        .store
        .issue(
            &f.identity,
            Scope::collaboration(vec![bystander, f.identity.clone(), r.sender.clone()]),
            crate::now() + 300,
        )
        .unwrap()
        .id;
    f.store.execute(&named, &receipt("scoped")).unwrap();
}
