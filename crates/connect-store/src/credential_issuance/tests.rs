#![allow(clippy::unwrap_used)]
use super::*;
use crate::Scope;
use connect_protocol::{provisioning::ProvisioningCommand, Limits};
use std::sync::{mpsc, Barrier};

struct Fixture {
    _dir: tempfile::TempDir,
    store: Arc<Store>,
    admin: Actor,
    request: CredentialIssueRequest,
}
impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default())
                .unwrap(),
        );
        let owner = store.create_identity("owner").unwrap().id;
        let target = store.create_identity("agent").unwrap().id;
        let peer = store.create_identity("peer").unwrap().id;
        let key = store
            .issue(&owner, Scope::operator(), crate::now() + 600)
            .unwrap();
        let admin = store.authenticate(&key.token).unwrap();
        Self {
            _dir: dir,
            store,
            admin,
            request: CredentialIssueRequest {
                operation_id: "issue-original".into(),
                identity_id: target,
                operations: vec!["session.handoff".into(), "operation.get".into()],
                recipients: vec![peer],
                expires_at: crate::now() + 300,
            },
        }
    }
    fn issue(&self) -> IssuedScopedCredential {
        self.store
            .issue_scoped_credential(&self.admin.credential_id, self.request.clone())
            .unwrap()
    }
    fn counts(&self) -> (u64, u64) {
        self.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT (SELECT COUNT(*) FROM credentials),(SELECT COUNT(*) FROM operations)",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap()
    }
    /// The owner's record of this request: the journal rows under its original
    /// name, and the grants the target identity holds now.
    fn recorded(&self) -> (Vec<String>, usize) {
        let c = self.store.connection().unwrap();
        let mut q = c
            .prepare(
                "SELECT CAST(body AS TEXT) FROM main.durable_journal_facts
                 WHERE subject_kind=?1 AND mutation_id=?2",
            )
            .unwrap();
        let rows = q
            .query_map(
                rusqlite::params![
                    connect_durable::session_journal::SUBJECT_PROVISIONING,
                    &self.request.operation_id
                ],
                |r| r.get(0),
            )
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        let live = crate::identity::grants::active_for_test(&c, &self.request.identity_id);
        (rows, live)
    }
}

#[test]
fn lost_delivery_reopens_original_credential_without_secret_receipt_or_consent() {
    let f = Fixture::new();
    let original = f.issue().outcome().unwrap().clone();
    let before = f.counts();
    let mut reordered = f.request.clone();
    reordered.operations.reverse();
    reordered.operations.push("operation.get".into());
    reordered.recipients.push(reordered.recipients[0].clone());
    // Reopen on-disk state after the first response owner is gone. Only the
    // installed owner can admit the issuer, so the original runtime ends first.
    let recorded = f.recorded();
    assert_eq!((recorded.0.len(), recorded.1), (1, 1));
    let path = f.store.path().to_owned();
    let mut f = f;
    drop(std::mem::replace(
        &mut f.store,
        Arc::new(
            Store::initialize(&f._dir.path().join("gone.sqlite3"), Limits::default()).unwrap(),
        ),
    ));
    f.store = Arc::new(Store::open_owned_for_test(&path, Limits::default()).unwrap());
    let held = f
        .store
        .issue_scoped_credential(&f.admin.credential_id, reordered)
        .unwrap();
    assert_eq!(held.outcome().unwrap(), &original);
    assert_eq!(f.counts(), before);
    assert_eq!(f.recorded(), recorded);
    let actor = f.store.authenticate(&original.credential).unwrap();
    assert_eq!(actor.identity_id, f.request.identity_id);
    assert!(actor.permits("session.handoff"));
    assert!(!actor.permits("send"));
    assert!(!actor.permits("admin"));
    assert!(!actor.permits("credential.delegate"));
    assert_eq!(actor.expires_at, f.request.expires_at);
    assert!(f
        .store
        .credential_metadata(&actor.credential_id)
        .unwrap()
        .user_authorization
        .is_none());
    let [receipt] = &recorded.0[..] else {
        panic!("one receipt")
    };
    assert!(!receipt.contains(&original.credential));
    let receipt: serde_json::Value = serde_json::from_str(receipt).unwrap();
    assert_eq!(
        serde_json::from_value::<connect_protocol::provisioning::ProvisioningOutcome>(
            receipt["decision"]["outcome"].clone()
        )
        .unwrap(),
        connect_protocol::provisioning::ProvisioningOutcome::Credential {
            credential_id: original.credential_id.clone(),
            identity_id: f.request.identity_id.clone(),
            expires_at: f.request.expires_at,
            revoked: false,
        }
    );
    assert_eq!(format!("{held:?}"), "IssuedScopedCredential(redacted)");
    assert_eq!(format!("{original:?}"), "CredentialIssueOutcome(redacted)");
}

#[test]
fn changed_original_intent_or_same_identity_issuer_cannot_mint_replacement() {
    let f = Fixture::new();
    drop(f.issue());
    let other = f
        .store
        .issue(&f.admin.identity_id, Scope::operator(), crate::now() + 600)
        .unwrap();
    let before = f.counts();
    for change in ["scope", "recipient", "expiry", "target", "issuer"] {
        let mut request = f.request.clone();
        let mut issuer = f.admin.credential_id.as_str();
        match change {
            "scope" => request.operations = vec!["operation.get".into()],
            "recipient" => request.recipients.clear(),
            "expiry" => request.expires_at += 1,
            "target" => request.identity_id = f.admin.identity_id.clone(),
            _ => issuer = &other.id,
        }
        assert_eq!(
            f.store
                .issue_scoped_credential(issuer, request)
                .unwrap_err()
                .code,
            "conflict",
            "{change}"
        );
        assert_eq!(f.counts(), before);
    }
}

#[test]
fn admission_refuses_escalation_tenant_expiry_and_unknown_authority_fields_atomically() {
    let f = Fixture::new();
    let limited = f
        .store
        .issue(
            &f.admin.identity_id,
            Scope {
                operations: vec!["admin".into(), "operation.get".into()],
                recipients: vec![f.request.identity_id.clone()],
            },
            crate::now() + 500,
        )
        .unwrap();
    let nonadmin = f
        .store
        .issue(
            &f.admin.identity_id,
            Scope::messaging(vec!["*".into()]),
            crate::now() + 500,
        )
        .unwrap();
    let before = f.counts();
    for change in [
        "admin",
        "delegate",
        "wildcard",
        "empty",
        "expired",
        "issuer-expiry",
        "year",
        "target",
        "recipient",
        "scope-ceiling",
        "recipient-ceiling",
        "nonadmin",
    ] {
        let mut request = f.request.clone();
        let mut issuer = f.admin.credential_id.as_str();
        match change {
            "admin" => request.operations = vec!["admin".into()],
            "delegate" => request.operations = vec!["credential.delegate".into()],
            "wildcard" => request.operations = vec!["*".into()],
            "empty" => request.operations.clear(),
            "expired" => request.expires_at = crate::now() - 1,
            "issuer-expiry" => request.expires_at = crate::now() + 601,
            "year" => request.expires_at = crate::now() + 366 * 86400,
            "target" => request.identity_id = "missing".into(),
            "recipient" => request.recipients = vec!["missing".into()],
            "scope-ceiling" => {
                request.recipients.clear();
                issuer = &limited.id;
            }
            "recipient-ceiling" => {
                request.operations = vec!["operation.get".into()];
                issuer = &limited.id;
            }
            _ => issuer = &nonadmin.id,
        }
        assert!(
            f.store.issue_scoped_credential(issuer, request).is_err(),
            "{change}"
        );
        assert_eq!(f.counts(), before);
    }
    for field in [
        "issuer_credential_id",
        "installation_id",
        "user_id",
        "user_authorization",
    ] {
        let mut value = serde_json::to_value(&f.request).unwrap();
        value[field] = serde_json::json!("untrusted");
        assert!(
            serde_json::from_value::<CredentialIssueRequest>(value).is_err(),
            "{field}"
        );
    }
    // An identity of another tenant is neither a target nor a recipient
    // for this tenant's administrator, even under a wildcard recipient scope.
    let foreign = f
        .store
        .create_identity_in_tenant_for_test("foreign", "tnt_other")
        .unwrap()
        .id;
    assert_eq!(f.counts(), before);
    for place in ["target", "recipient"] {
        let mut request = f.request.clone();
        request.operation_id = format!("across-{place}");
        if place == "target" {
            request.identity_id = foreign.clone();
        } else {
            request.recipients = vec![foreign.clone()];
        }
        assert_eq!(
            f.store
                .issue_scoped_credential(&f.admin.credential_id, request)
                .unwrap_err()
                .code,
            "forbidden",
            "{place}"
        );
        assert_eq!(f.counts(), before);
    }
    // The same request inside the tenant is still accepted.
    f.issue();
}

#[test]
fn concurrent_original_requests_commit_one_credential_and_one_receipt() {
    let f = Fixture::new();
    let before = f.counts();
    let barrier = Arc::new(Barrier::new(3));
    let threads: Vec<_> = (0..2)
        .map(|_| {
            let store = f.store.clone();
            let request = f.request.clone();
            let issuer = f.admin.credential_id.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                store
                    .issue_scoped_credential(&issuer, request)
                    .unwrap()
                    .outcome()
                    .unwrap()
                    .clone()
            })
        })
        .collect();
    barrier.wait();
    let results: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert_eq!(results[0], results[1]);
    let (receipts, credentials) = f.recorded();
    assert_eq!((credentials, receipts.len()), (1, 1));
    assert_eq!(
        f.counts(),
        before,
        "no legacy credential or operation insert"
    );
}

#[test]
fn receipt_capacity_and_transaction_failure_leave_no_unrecoverable_credential() {
    let f = Fixture::new();
    let before = f.counts();
    let mut limits = Limits::default();
    limits.operation_receipts = 0;
    let owner = f.store.require_runtime_owner().unwrap();
    let bounded = Store::open_with_ownership(f.store.path(), limits, &owner).unwrap();
    assert_eq!(
        bounded
            .issue_scoped_credential(&f.admin.credential_id, f.request.clone())
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    assert_eq!(f.counts(), before);
    let receipts = || -> u64 {
        f.store.connection().unwrap().query_row(
            "SELECT count(*) FROM main.durable_journal_facts WHERE subject_kind=?1 AND mutation_id=?2",
            rusqlite::params![connect_durable::session_journal::SUBJECT_PROVISIONING, &f.request.operation_id],
            |r| r.get(0),
        ).unwrap()
    };
    assert_eq!(receipts(), 0);
    f.store
        .connection()
        .unwrap()
        .execute_batch(&format!(
            "CREATE TRIGGER refuse_issuance_receipt BEFORE INSERT ON main.durable_journal_facts
         WHEN NEW.subject_kind={} BEGIN SELECT RAISE(ABORT,'fixture'); END;",
            connect_durable::session_journal::SUBJECT_PROVISIONING
        ))
        .unwrap();
    assert!(f
        .store
        .issue_scoped_credential(&f.admin.credential_id, f.request.clone())
        .is_err());
    assert_eq!(f.counts(), before);
    assert_eq!(receipts(), 0);
    f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER refuse_issuance_receipt")
        .unwrap();
    drop(f.issue());
    assert_eq!(
        f.counts(),
        before,
        "no legacy credential or operation insert"
    );
    assert_eq!(receipts(), 1);
    // Existing original remains recoverable at capacity; a different ID is refused.
    drop(
        bounded
            .issue_scoped_credential(&f.admin.credential_id, f.request.clone())
            .unwrap(),
    );
    let mut next = f.request.clone();
    next.operation_id = "overflow".into();
    assert_eq!(
        bounded
            .issue_scoped_credential(&f.admin.credential_id, next)
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
}

#[test]
fn shared_provisioning_operation_namespace_refuses_cross_command_reuse() {
    let f = Fixture::new();
    f.store
        .execute_provisioning(
            &f.admin.credential_id,
            ProvisioningCommand::RevokeCredential {
                operation_id: f.request.operation_id.clone(),
                credential_id: f
                    .store
                    .issue(
                        &f.request.identity_id,
                        Scope::messaging(vec![]),
                        crate::now() + 100,
                    )
                    .unwrap()
                    .id,
            },
        )
        .unwrap();
    let before = f.counts();
    assert_eq!(
        f.store
            .issue_scoped_credential(&f.admin.credential_id, f.request.clone())
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(f.counts(), before);
}

#[test]
fn delivery_owner_blocks_supported_revocation_then_replay_refuses_current_loss() {
    for subject in ["issuer", "child", "target", "recipient"] {
        let f = Fixture::new();
        let held = f.issue();
        let outcome = held.outcome().unwrap().clone();
        let command = match subject {
            "issuer" => ProvisioningCommand::RevokeCredential {
                operation_id: "revoke-issuer".into(),
                credential_id: f.admin.credential_id.clone(),
            },
            "child" => ProvisioningCommand::RevokeCredential {
                operation_id: "revoke-child".into(),
                credential_id: outcome.credential_id.clone(),
            },
            _ => ProvisioningCommand::RevokeIdentity {
                operation_id: "revoke-identity".into(),
                identity_id: if subject == "target" {
                    f.request.identity_id.clone()
                } else {
                    f.request.recipients[0].clone()
                },
                expected_revision: 0,
            },
        };
        let store = f.store.clone();
        let admin = f.admin.credential_id.clone();
        let (tx, rx) = mpsc::channel();
        let writer = std::thread::spawn(move || {
            tx.send(store.execute_provisioning(&admin, command))
                .unwrap();
        });
        assert!(
            rx.recv_timeout(Duration::from_millis(50)).is_err(),
            "{subject}"
        );
        assert!(held.current());
        drop(held);
        rx.recv_timeout(Duration::from_secs(3)).unwrap().unwrap();
        writer.join().unwrap();
        let before = f.counts();
        assert!(
            f.store
                .issue_scoped_credential(&f.admin.credential_id, f.request.clone())
                .is_err(),
            "{subject}"
        );
        assert_eq!(f.counts(), before);
        if subject == "issuer" {
            // Administrative issuance is independent authority, not human consent.
            assert!(f.store.authenticate(&outcome.credential).is_ok());
        } else if subject != "recipient" {
            assert!(f.store.authenticate(&outcome.credential).is_err());
        }
    }
}

#[test]
fn fresh_credential_namespace_keeps_current_read_and_collision_victims_protected() {
    let f = Fixture::new();
    let target = AuthorityScope::identity(&f.request.identity_id, AuthorityMode::Read).unwrap();
    let read = f.store.try_acquire_authority(&[target.clone()]).unwrap();
    let issued = f.issue();
    assert!(issued.current());
    assert!(!f
        .store
        .authority_covers(&issued._authority, &[target.write_scope()]));
    assert!(f
        .store
        .authority_covers(&issued._authority, &[target.clone()]));
    let child = issued.outcome().unwrap();
    let before = f.counts();
    let c = f.store.connection().unwrap();
    for sql in [
        "UPDATE credentials SET revoked=1 WHERE id=?1",
        "INSERT OR REPLACE INTO credentials SELECT id,identity_id,'changed-verifier',operations,recipients,expires_at,revoked,issued_at FROM credentials WHERE id=?1",
        "INSERT OR REPLACE INTO credentials SELECT 'fresh-colliding-verifier',identity_id,verifier,operations,recipients,expires_at,revoked,issued_at FROM credentials WHERE id=?1",
    ] {assert!(c.execute(sql,[&child.credential_id]).is_err(),"{sql}");}
    drop(c);
    assert_eq!(f.counts(), before);
    assert!(read.covers(&[target]));
    assert_eq!(
        f.store
            .authenticate(&child.credential)
            .unwrap()
            .credential_id,
        child.credential_id
    );
}

#[test]
fn installed_issue_replays_one_private_receipt_then_revocation_withdraws_the_live_grant() {
    use std::cell::Cell;
    thread_local! { static SQL: Cell<usize> = const { Cell::new(0) }; }
    let f = Fixture::new();
    let writer = crate::artifacts::bind_test_writer(
        &f.store,
        &[
            &f.admin.identity_id,
            &f.request.identity_id,
            &f.request.recipients[0],
        ],
    );
    let before = f.counts();
    let issued = f.issue().outcome().unwrap().clone();
    assert_eq!(f.issue().outcome().unwrap(), &issued);
    assert_eq!(
        f.counts(),
        before,
        "installed grants use a single private append"
    );
    let body: Vec<u8> = f.store.connection().unwrap().query_row(
        "SELECT body FROM durable_journal_facts WHERE subject_kind=28 AND mutation_id=?1
         AND NOT EXISTS(SELECT 1 FROM durable_journal_deliveries WHERE seq=durable_journal_facts.seq)",
        [&f.request.operation_id], |row| row.get(0),
    ).unwrap();
    let payload = String::from_utf8(body).unwrap();
    assert!(!payload.contains(&issued.credential));
    assert!(!payload.contains(&crate::verifier(&issued.credential)));
    f.store
        .connection()
        .unwrap()
        .trace(Some(|_| SQL.set(SQL.get() + 1)));
    SQL.set(0);
    for _ in 0..2 {
        let (meta, admission) = f.store.admit_http_credential(&issued.credential).unwrap();
        assert_eq!(meta.actor.credential_id, issued.credential_id);
        assert!(admission.unwrap().current_metadata(&f.store).is_ok());
    }
    assert_eq!(
        SQL.get(),
        0,
        "a live direct grant requires no SQL verifier lookup"
    );
    drop(writer);
    let Fixture {
        _dir,
        store,
        request,
        admin,
    } = f;
    drop(store);
    let store =
        Store::open_owned_for_test(&_dir.path().join("state.sqlite3"), Limits::default()).unwrap();
    let writer = crate::artifacts::bind_test_writer(&store, &[]);
    let replay = store
        .issue_scoped_credential(&admin.credential_id, request.clone())
        .unwrap();
    assert_eq!(replay.outcome().unwrap(), &issued);
    drop(replay);
    let (_, admission) = store.admit_http_credential(&issued.credential).unwrap();
    let pin = admission.unwrap();
    let revoke = ProvisioningCommand::RevokeCredential {
        operation_id: "revoke-after-restore".into(),
        credential_id: issued.credential_id.clone(),
    };
    store
        .execute_provisioning(&admin.credential_id, revoke.clone())
        .unwrap();
    assert!(pin.current_metadata(&store).is_err());
    assert!(store.admit_http_credential(&issued.credential).is_err());
    assert!(store
        .issue_scoped_credential(&admin.credential_id, request)
        .is_err());
    store
        .execute_provisioning(&admin.credential_id, revoke)
        .unwrap();
    drop(writer);
}

#[test]
fn failed_private_append_cannot_publish_a_grant_or_spend_capacity() {
    let f = Fixture::new();
    let writer = crate::artifacts::bind_test_writer(
        &f.store,
        &[
            &f.admin.identity_id,
            &f.request.identity_id,
            &f.request.recipients[0],
        ],
    );
    let before = f.counts();
    f.store
        .connection()
        .unwrap()
        .execute_batch(
            "CREATE TEMP TRIGGER refuse_issue BEFORE INSERT ON main.durable_journal_facts
         WHEN NEW.subject_kind=28 BEGIN SELECT RAISE(ABORT,'fixture'); END;",
        )
        .unwrap();
    assert!(f
        .store
        .issue_scoped_credential(&f.admin.credential_id, f.request.clone())
        .is_err());
    assert_eq!(f.counts(), before);
    f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER refuse_issue")
        .unwrap();
    let issued = f.issue().outcome().unwrap().clone();
    assert_eq!(
        f.counts(),
        before,
        "installed grants use a single private append"
    );
    assert!(f
        .store
        .admit_http_credential(&issued.credential)
        .unwrap()
        .1
        .is_some());
    drop(writer);
}
