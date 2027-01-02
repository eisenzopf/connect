#![allow(clippy::unwrap_used)]
use super::*;
use connect_protocol::{Limits, Operation, Outcome};
use rvoip_core::{
    ids::SessionId,
    records::redaction::{SourceRedaction, SourceRedactionMode},
};
use serde_json::json;
use std::{process::Command, time::Duration};

struct Fixture {
    dir: tempfile::TempDir,
    store: Arc<Store>,
    scope: VconScope,
    credential: String,
    // Session commands run in the installed Rust runtime host. The Service
    // owns that host; release it before another process writes.
    service: Option<Arc<crate::Service>>,
}
impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::initialize(&dir.path().join("state.sqlite3"), Limits::default()).unwrap(),
        );
        let owner = store.create_identity("owner").unwrap().id;
        let peer = store.create_identity("peer").unwrap().id;
        let credential = store
            .issue(
                &owner,
                connect_store::Scope::operator(),
                chrono::Utc::now().timestamp() + 3600,
            )
            .unwrap();
        let service = crate::session_runtime::durable_open::test_session_host(store.clone()).await;
        let Outcome::Conversation(conversation) = store
            .execute(
                &credential.id,
                &Operation::Create {
                    request_id: "conversation".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(vec![
                        peer.clone()
                    ]),
                },
            )
            .unwrap()
        else {
            panic!("conversation")
        };
        let Outcome::Session(session) = store
            .execute(
                &credential.id,
                &Operation::SessionInvite {
                    request_id: "invite".into(),
                    conversation_id: conversation.id.clone(),
                    participant_id: peer,
                    media: vec!["audio".into()],
                },
            )
            .unwrap()
        else {
            panic!("session")
        };
        Self {
            credential: credential.id,
            service: Some(service),
            dir,
            store,
            scope: VconScope::new(
                TenantId::from_string("tnt_default"),
                ConversationId::from_string(conversation.id),
                SessionId::from_string(session.id),
            ),
        }
    }
    /// Stop the runtime host so no runtime owns the installation.
    async fn release(&mut self) {
        if let Some(service) = self.service.take() {
            service.drain_canonical_runtime().await.unwrap();
        }
    }
    fn records(&self) -> Records {
        Records::new(self.store.clone())
    }
}
fn value(marker: &str) -> VconRecord {
    let mut id = *uuid::Uuid::new_v4().as_bytes();
    id[6] = (id[6] & 15) | 128;
    let id = uuid::Uuid::from_bytes(id);
    VconRecord::unattributed(
        serde_json::to_vec(
            &json!({"vcon":"0.4.0","uuid":id,"created_at":chrono::Utc::now(),"subject":marker}),
        )
        .unwrap()
        .into(),
    )
    .unwrap()
}
fn redaction(handle: &VconHandle, record: &VconRecord, operation: &str) -> VconRedaction {
    let source = record
        .manifest()
        .sources()
        .iter()
        .find(|s| s.target() == rvoip_core::records::RecordTarget::Document)
        .unwrap();
    VconRedaction::new(
        operation.into(),
        handle.clone(),
        vec![SourceRedaction {
            source_id: source.id().into(),
            mode: SourceRedactionMode::Content,
        }],
    )
    .unwrap()
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_record_reopens_exact_bytes_manifest_and_local_selector_scope() {
    let f = Fixture::new().await;
    let records = f.records();
    let original = value("private-record-canary");
    let handle = records.put(&f.scope, original.clone()).await.unwrap();
    assert_eq!(
        records
            .put(&f.scope, original.clone())
            .await
            .unwrap()
            .content_hash,
        handle.content_hash
    );
    let backup = f.dir.path().join("backup.sqlite3");
    let snapshot = f.store.backup(&backup).unwrap();
    assert_eq!(Store::inspect_snapshot(&backup).unwrap(), snapshot);
    // A backup carries the journal's private installation file beside its
    // database. Serve the copy from its own runtime, as a restore does.
    let binding = crate::durable_installation_for_backup(f.store.path())
        .unwrap()
        .unwrap();
    std::fs::copy(
        binding,
        f.dir.path().join("backup.sqlite3.durable-installation"),
    )
    .unwrap();
    let restored = Arc::new(Store::open(&backup, Limits::default()).unwrap());
    let _restored = crate::session_runtime::durable_open::test_session_host(restored.clone()).await;
    let reopened = Records::new(restored);
    let read = reopened.get(&f.scope, &handle).await.unwrap().unwrap();
    assert_eq!(read.body(), original.body());
    assert_eq!(
        read.record().manifest_hash().unwrap(),
        original.manifest_hash().unwrap()
    );
    drop(read);
    let locator = VconLocator::new(Some(original.uuid()), Some(handle.url.clone())).unwrap();
    assert!(reopened.lookup(&f.scope, &locator).await.unwrap().is_some());
    let mismatch = VconLocator::new(Some(uuid::Uuid::new_v4()), Some(handle.url.clone())).unwrap();
    assert!(reopened
        .lookup(&f.scope, &mismatch)
        .await
        .unwrap()
        .is_none());
    let arbitrary = VconLocator::new(None, Some("https://127.0.0.1:1/private".into())).unwrap();
    assert!(reopened
        .lookup(&f.scope, &arbitrary)
        .await
        .unwrap()
        .is_none());
    for foreign in [
        VconScope::new(
            TenantId::from_string("foreign"),
            f.scope.conversation_id().clone(),
            f.scope.session_id().clone(),
        ),
        VconScope::new(
            f.scope.tenant_id().clone(),
            ConversationId::new(),
            f.scope.session_id().clone(),
        ),
        VconScope::new(
            f.scope.tenant_id().clone(),
            f.scope.conversation_id().clone(),
            SessionId::new(),
        ),
    ] {
        assert!(reopened.lookup(&foreign, &locator).await.unwrap().is_none());
        assert!(records.put(&foreign, original.clone()).await.is_err());
    }
    let mut changed = serde_json::from_slice::<serde_json::Value>(original.body()).unwrap();
    changed["subject"] = json!("changed-create-intent");
    assert!(records
        .put(
            &f.scope,
            VconRecord::unattributed(serde_json::to_vec(&changed).unwrap().into()).unwrap()
        )
        .await
        .is_err());
    assert_eq!(records.list_for_session(&f.scope).await.unwrap().len(), 1);
    assert_eq!(
        records
            .list_for_conversation(f.scope.tenant_id(), f.scope.conversation_id())
            .await
            .unwrap()
            .len(),
        1
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_redaction_and_deletion_recover_original_facts_without_resurrection() {
    let f = Fixture::new().await;
    let records = f.records();
    let original = value("private-record-canary");
    let first = records.put(&f.scope, original.clone()).await.unwrap();
    let redact = redaction(&first, &original, "redact_one");
    let fact = records.redact(&f.scope, &redact).await.unwrap().unwrap();
    assert_eq!(fact.result().revision, 2);
    assert!(records.get(&f.scope, &first).await.is_err());
    let current = records.get(&f.scope, fact.result()).await.unwrap().unwrap();
    assert!(!String::from_utf8_lossy(current.body()).contains("private-record-canary"));
    drop(current);
    let remove = VconDeletion::new("remove_one".into(), fact.result().clone()).unwrap();
    let tombstone = records.delete(&f.scope, &remove).await.unwrap().unwrap();
    assert_eq!(tombstone.revision(), 3);
    assert!(records.get(&f.scope, &first).await.unwrap().is_none());
    assert!(records.put(&f.scope, original.clone()).await.is_err());
    assert!(records.list_for_session(&f.scope).await.unwrap().is_empty());
    let reopened = Records::new(Arc::new(
        Store::open(f.store.path(), Limits::default()).unwrap(),
    ));
    assert_eq!(
        reopened
            .redact(&f.scope, &redact)
            .await
            .unwrap()
            .unwrap()
            .at(),
        fact.at()
    );
    assert_eq!(
        reopened
            .delete(&f.scope, &remove)
            .await
            .unwrap()
            .unwrap()
            .deleted_at(),
        tombstone.deleted_at()
    );
    assert_eq!(
        reopened
            .tombstone(&f.scope, &first.url)
            .await
            .unwrap()
            .unwrap()
            .operation_id(),
        "remove_one"
    );
    assert!(reopened
        .delete(
            &f.scope,
            &VconDeletion::new("redact_one".into(), fact.result().clone()).unwrap()
        )
        .await
        .is_err());
    assert!(reopened
        .redact(&f.scope, &redaction(fact.result(), &original, "redact_one"))
        .await
        .is_err());
    assert!(reopened
        .delete(
            &f.scope,
            &VconDeletion::new("remove_changed".into(), first).unwrap()
        )
        .await
        .is_err());
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_record_read_fences_other_handle_writer_while_independent_record_proceeds() {
    let f = Fixture::new().await;
    let records = f.records();
    let first = records.put(&f.scope, value("delivery")).await.unwrap();
    let other = records.put(&f.scope, value("independent")).await.unwrap();
    let held = records.get(&f.scope, &first).await.unwrap().unwrap();
    let independent = Records::new(Arc::new(
        Store::open(f.store.path(), Limits::default()).unwrap(),
    ));
    let remove = VconDeletion::new("blocked_delete".into(), first.clone()).unwrap();
    let scope = f.scope.clone();
    let deleting = tokio::spawn(async move { independent.delete(&scope, &remove).await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!deleting.is_finished());
    assert!(records.get(&f.scope, &other).await.unwrap().is_some());
    assert_eq!(held.handle().revision, 1);
    drop(held);
    assert!(tokio::time::timeout(Duration::from_secs(2), deleting)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .is_some());
    assert!(records.get(&f.scope, &first).await.unwrap().is_none());
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Subprocess helper invoked by the cross-process custody test"]
async fn record_delete_process_helper() {
    let Some(path) = std::env::var_os("CONNECT_RECORD_CHILD_PATH") else {
        return;
    };
    let scope: Vec<String> =
        serde_json::from_str(&std::env::var("CONNECT_RECORD_CHILD_SCOPE").unwrap()).unwrap();
    let expected: durable::RecordHandle =
        serde_json::from_str(&std::env::var("CONNECT_RECORD_CHILD_HANDLE").unwrap()).unwrap();
    let report = |outcome: &str| {
        std::fs::write(
            std::env::var_os("CONNECT_RECORD_CHILD_RESULT").unwrap(),
            outcome,
        )
        .unwrap();
    };
    let store = match Store::open(std::path::Path::new(&path), Limits::default()) {
        Ok(store) => Arc::new(store),
        Err(error) => return report(&error.code),
    };
    let service = crate::session_runtime::durable_open::test_session_host(store.clone()).await;
    let deleted = store.mutate_record(
        &durable::RecordScope {
            tenant_id: scope[0].clone(),
            conversation_id: scope[1].clone(),
            session_id: scope[2].clone(),
        },
        "child_delete",
        durable::RecordMutationKind::Delete,
        "delete-v1",
        &expected,
        |_| Ok(None),
    );
    service.drain_canonical_runtime().await.unwrap();
    report(match &deleted {
        Ok(tombstone) => {
            assert!(tombstone.is_some());
            "deleted"
        }
        Err(error) => &error.code,
    });
}
/// Another process can write records only as the installation's one runtime.
/// Once this runtime has stopped, an outstanding delivery read still keeps the
/// next process from erasing the record it is reading.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_read_retains_cross_process_custody_until_delivery_drop() {
    let mut f = Fixture::new().await;
    let original = value("delivery");
    let handle = f.records().put(&f.scope, original.clone()).await.unwrap();
    let read = f.records().get(&f.scope, &handle).await.unwrap().unwrap();
    let path = f.store.path().to_owned();
    let result = f.dir.path().join("child-result");
    let scope = serde_json::to_string(&vec![
        f.scope.tenant_id().to_string(),
        f.scope.conversation_id().to_string(),
        f.scope.session_id().to_string(),
    ])
    .unwrap();
    let selected = serde_json::to_string(&expected(&handle)).unwrap();
    let delete = || {
        let _ = std::fs::remove_file(&result);
        let child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "canonical_records::tests::record_delete_process_helper",
                "--ignored",
                "--nocapture",
            ])
            .env("CONNECT_RECORD_CHILD_PATH", &path)
            .env("CONNECT_RECORD_CHILD_RESULT", &result)
            .env("CONNECT_RECORD_CHILD_SCOPE", &scope)
            .env("CONNECT_RECORD_CHILD_HANDLE", &selected)
            .output()
            .unwrap();
        assert!(
            child.status.success(),
            "{}",
            String::from_utf8_lossy(&child.stderr)
        );
        std::fs::read_to_string(&result).unwrap()
    };
    assert_eq!(delete(), "installation-busy");
    f.release().await;
    let Fixture {
        dir, store, scope, ..
    } = f;
    drop(store);
    // The installation is free. Only the delivery's record fence remains.
    assert_eq!(delete(), "authority-busy");
    assert_eq!(read.body(), original.body());
    drop(read);
    assert_eq!(delete(), "deleted");
    let store = Arc::new(Store::open(&path, Limits::default()).unwrap());
    let service = crate::session_runtime::durable_open::test_session_host(store.clone()).await;
    let records = Records::new(store);
    assert!(records.get(&scope, &handle).await.unwrap().is_none());
    let tombstone = records.tombstone(&scope, &handle.url).await.unwrap();
    assert_eq!(tombstone.unwrap().operation_id(), "child_delete");
    service.drain_canonical_runtime().await.unwrap();
    drop(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_failed_transform_and_wrong_digests_preserve_original_record_and_snapshot() {
    let f = Fixture::new().await;
    let records = f.records();
    let original = value("original");
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let handle = records.put(&f.scope, original.clone()).await.unwrap();
    let after = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_ne!(before.digest, after.digest);
    for bad_manifest in [false, true] {
        let mut wrong = handle.clone();
        if bad_manifest {
            wrong.manifest_hash = "sha512-wrong".into();
        } else {
            wrong.content_hash = "sha512-wrong".into();
        }
        assert!(records.get(&f.scope, &wrong).await.is_err());
        assert!(records
            .delete(
                &f.scope,
                &VconDeletion::new("wrong_hash".into(), wrong).unwrap()
            )
            .await
            .is_err());
    }
    let bad = f.store.mutate_record(
        &scope(&f.scope),
        "rollback",
        durable::RecordMutationKind::Redact,
        "redact-v1",
        &expected(&handle),
        |_| Err(connect_protocol::Error::storage()),
    );
    assert!(bad.is_err());
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), after);
    let read = records.get(&f.scope, &handle).await.unwrap().unwrap();
    assert_eq!(read.body(), original.body());
    drop(read);
    // A failed attempt records no original-operation receipt and can be retried
    // with the same intent after its local transformation becomes available.
    f.store
        .mutate_record(
            &scope(&f.scope),
            "rollback",
            durable::RecordMutationKind::Redact,
            "redact-v1",
            &expected(&handle),
            |current| Ok(Some(current.clone())),
        )
        .unwrap()
        .unwrap();
    assert_ne!(Store::inspect_snapshot(f.store.path()).unwrap(), after);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_session_without_core_or_media_recovers_one_original_metadata_outcome() {
    let f = Fixture::new().await;
    f.store
        .execute(
            &f.credential,
            &Operation::SessionCancel {
                request_id: "cancel".into(),
                conversation_id: f.scope.conversation_id().to_string(),
                session_id: f.scope.session_id().to_string(),
            },
        )
        .unwrap();
    let original = f.store.pending_record_intents(1).unwrap().pop().unwrap();
    assert!(f
        .records()
        .list_for_session(&f.scope)
        .await
        .unwrap()
        .is_empty());
    // Reopen as a fresh Service; no Core runtime or captured media exists.
    let reopened = Arc::new(Store::open(f.store.path(), Limits::default()).unwrap());
    let service = crate::Service::new(reopened.clone());
    let batch = service.finalize_record_outcomes(1).await.unwrap();
    assert_eq!((batch.examined, batch.stored, batch.failed), (1, 1, 0));
    assert!(service.canonical_runtime_snapshot().is_none());
    let records = Records::new(reopened);
    let handle = records
        .list_for_session(&f.scope)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let record = records.get(&f.scope, &handle).await.unwrap().unwrap();
    let body: serde_json::Value = serde_json::from_slice(record.body()).unwrap();
    assert_eq!(body["uuid"], original);
    assert_eq!(body["extensions"], json!(["connect-session-metadata"]));
    assert!(body.get("group").is_none());
    assert_eq!(body["analysis"][0]["body"]["state"], "cancelled");
    assert_eq!(body["analysis"][0]["body"]["capture_complete"], false);
    assert_eq!(body["analysis"][0]["body"]["recorded_audio"], false);
    assert_eq!(body["analysis"][0]["body"]["transcript"], "unavailable");
    assert!(body.get("dialog").is_none());
    assert_eq!(body["parties"].as_array().unwrap().len(), 2);
    assert_eq!(
        record.record().manifest().policy(),
        "connect-session-metadata-v1"
    );
    let exact = record.body().clone();
    drop(record);
    assert_eq!(
        service.finalize_record_outcomes(32).await.unwrap().stored,
        0
    );
    assert_eq!(
        records
            .get(&f.scope, &handle)
            .await
            .unwrap()
            .unwrap()
            .body(),
        &exact
    );
    records
        .delete(
            &f.scope,
            &VconDeletion::new("delete_outcome".into(), handle.clone()).unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        service.finalize_record_outcomes(32).await.unwrap().stored,
        0
    );
    assert!(records.get(&f.scope, &handle).await.unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn frozen_named_metadata_retention_expires_canonical_outcome_and_never_resurrects_on_restart()
{
    use connect_protocol::record_retention::{Lifetime, Policy};
    let mut f = Fixture::new().await;
    f.store
        .configure_record_retention(&Policy {
            name: "one-second-test".into(),
            metadata: Lifetime::After { seconds: 1 },
            ..Default::default()
        })
        .unwrap();
    f.store
        .execute(
            &f.credential,
            &Operation::SessionCancel {
                request_id: "retention-cancel".into(),
                conversation_id: f.scope.conversation_id().to_string(),
                session_id: f.scope.session_id().to_string(),
            },
        )
        .unwrap();
    f.store
        .configure_record_retention(&Policy::default())
        .unwrap();
    // Rehydrate the terminal Session before any Record has been created.
    // Replaying the new default here would lose the frozen deadline.
    let ids = f.store.pending_record_intents(2).unwrap();
    assert_eq!(ids.len(), 1);
    f.release().await;
    let path = f.store.path().to_path_buf();
    drop(f.store);
    f.store = Arc::new(Store::open(&path, Limits::default()).unwrap());
    let service = crate::session_runtime::durable_open::test_session_host(f.store.clone()).await;
    assert_eq!(f.store.pending_record_intents(2).unwrap(), ids);
    assert_eq!(service.finalize_record_outcomes(1).await.unwrap().stored, 1);
    let records = f.records();
    let handle = records
        .list_for_session(&f.scope)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let read = records.get(&f.scope, &handle).await.unwrap().unwrap();
    let body: serde_json::Value = serde_json::from_slice(read.body()).unwrap();
    assert_eq!(
        body["analysis"][0]["body"]["retention_policy"],
        "one-second-test"
    );
    let expires = read
        .record()
        .manifest()
        .sources()
        .iter()
        .find(|s| s.target() == rvoip_core::records::RecordTarget::Document)
        .unwrap()
        .metadata_retention();
    let rvoip_core::records::RecordRetention::Until(at) = expires else {
        panic!("frozen deadline")
    };
    drop(read);
    if let Ok(wait) = (at - chrono::Utc::now()).to_std() {
        tokio::time::sleep(wait).await;
    }
    let batch = service.expire_record_outcomes(32).await.unwrap();
    assert_eq!((batch.examined, batch.stored, batch.failed), (1, 1, 0));
    assert!(records.get(&f.scope, &handle).await.unwrap().is_none());
    service.drain_canonical_runtime().await.unwrap();
    drop(service);
    drop(records);
    drop(f.store);
    let reopened = Arc::new(Store::open(&path, Limits::default()).unwrap());
    let service = crate::session_runtime::durable_open::test_session_host(reopened.clone()).await;
    assert_eq!(
        service.finalize_record_outcomes(32).await.unwrap().stored,
        0
    );
    assert_eq!(service.expire_record_outcomes(32).await.unwrap().stored, 0);
    assert!(Records::new(reopened)
        .get(&f.scope, &handle)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_content_expiry_keeps_original_selection_then_separately_erases_expired_source_metadata(
) {
    use rvoip_core::records::{
        RecordAudience, RecordCategory, RecordRetention, RecordSource, RecordSourceState,
        RecordTarget,
    };
    let f = Fixture::new().await;
    let now = chrono::DateTime::from_timestamp(chrono::Utc::now().timestamp(), 0).unwrap();
    let metadata_deadline = now + chrono::Duration::seconds(2);
    let mut id = *uuid::Uuid::new_v4().as_bytes();
    id[6] = (id[6] & 15) | 128;
    let id = uuid::Uuid::from_bytes(id);
    let until = RecordRetention::UntilDeleted;
    let original=VconRecord::new(serde_json::to_vec(&json!({"vcon":"0.4.0","uuid":id,"created_at":now,"analysis":[{"type":"transcript","vendor":"connect-test","encoding":"json","mediatype":"application/json","body":{"text":"retention-private-content-canary"}}]})).unwrap().into(),RecordManifest::new("retention-test".into(),vec![
        RecordSource::new("document".into(),1,RecordTarget::Document,RecordCategory::Metadata,RecordAudience::Policy,"fixture-metadata".into(),until,until),
        RecordSource::new("transcript".into(),1,RecordTarget::Analysis(0),RecordCategory::Transcript,RecordAudience::Policy,"fixture-transcript".into(),RecordRetention::Until(metadata_deadline),RecordRetention::Until(now-chrono::Duration::seconds(1))),
    ]).unwrap()).unwrap();
    let records = f.records();
    let handle = records.put(&f.scope, original.clone()).await.unwrap();
    f.store
        .prepare_record_retention(
            &original.uuid().to_string(),
            now.timestamp(),
            super::retention::select,
        )
        .unwrap()
        .unwrap();
    // The retry happens after a second deadline. It must apply the original
    // content-only decision before a separate metadata expiry is selected.
    while chrono::Utc::now() < metadata_deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let service = crate::Service::new(f.store.clone());
    let batch = service.expire_record_outcomes(32).await.unwrap();
    assert_eq!((batch.stored, batch.failed), (1, 0));
    let current = records
        .list_for_session(&f.scope)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(current.revision, handle.revision + 1);
    let read = records.get(&f.scope, &current).await.unwrap().unwrap();
    assert!(!String::from_utf8_lossy(read.body()).contains("retention-private-content-canary"));
    assert_eq!(
        read.record()
            .manifest()
            .sources()
            .iter()
            .find(|s| s.id() == "transcript")
            .unwrap()
            .state(),
        RecordSourceState::ContentUnavailable
    );
    drop(read);
    let batch = service.expire_record_outcomes(32).await.unwrap();
    assert_eq!((batch.stored, batch.failed), (1, 0));
    let current = records
        .list_for_session(&f.scope)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(current.revision, handle.revision + 2);
    let read = records.get(&f.scope, &current).await.unwrap().unwrap();
    assert_eq!(
        read.record()
            .manifest()
            .sources()
            .iter()
            .find(|s| s.id() == "transcript")
            .unwrap()
            .state(),
        RecordSourceState::MetadataUnavailable
    );
    drop(read);
    assert_eq!(
        service.expire_record_outcomes(32).await.unwrap().examined,
        0
    );
}

async fn context_record_fixture(f: &Fixture) -> (Arc<crate::Service>, String) {
    f.store
        .execute(
            &f.credential,
            &Operation::SessionCancel {
                request_id: "context-cancel".into(),
                conversation_id: f.scope.conversation_id().to_string(),
                session_id: f.scope.session_id().to_string(),
            },
        )
        .unwrap();
    let uuid = f.store.pending_record_intents(1).unwrap().pop().unwrap();
    let service = crate::Service::new(f.store.clone());
    assert_eq!(service.finalize_record_outcomes(1).await.unwrap().stored, 1);
    (service, uuid)
}
/// Repeat a call that the Store answered with its retryable refusal while the
/// Session owner publishes the roster of a membership change.
fn settled<T>(call: impl Fn() -> connect_protocol::Result<T>) -> connect_protocol::Result<T> {
    let end = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        match call() {
            Err(e) if e.code == "authority-busy" && std::time::Instant::now() < end => {
                std::thread::sleep(Duration::from_millis(5));
            }
            answer => return answer,
        }
    }
}
fn context_view(f: &Fixture, credential: &str) -> connect_protocol::ContextView {
    match settled(|| {
        f.store.execute(
            credential,
            &Operation::ContextView {
                conversation_id: f.scope.conversation_id().to_string(),
                limit: 100,
            },
        )
    })
    .unwrap()
    {
        Outcome::ContextView(view) => view,
        _ => panic!("context view"),
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn record_context_selection_has_exact_projection_and_independent_permission_and_task_ceiling()
{
    use connect_protocol::tasks::*;
    let f = Fixture::new().await;
    let (_service, uuid) = context_record_fixture(&f).await;
    let view = context_view(&f, &f.credential);
    let item = view.items.iter().find(|i| i.source_id == uuid).unwrap();
    assert_eq!(item.kind, "record_ready");
    let reference = item.record.as_ref().unwrap();
    assert_eq!(
        reference.state,
        connect_protocol::ContextRecordState::Available
    );
    assert_eq!(reference.revision, 1);
    assert!(reference
        .content_hash
        .as_ref()
        .unwrap()
        .starts_with("sha512-"));
    let body: serde_json::Value = serde_json::from_str(&item.body).unwrap();
    assert_eq!(body["uuid"], uuid);
    let encoded = serde_json::to_string(&reference).unwrap();
    assert!(!encoded.contains("manifest_hash") && !encoded.contains("body_hash"));
    let actor = f.store.revalidate(&f.credential).unwrap();
    let restricted = f
        .store
        .issue(
            &actor.identity_id,
            connect_store::Scope {
                operations: vec!["context_view".into()],
                recipients: vec!["*".into()],
            },
            chrono::Utc::now().timestamp() + 300,
        )
        .unwrap();
    assert!(!context_view(&f, &restricted.id)
        .items
        .iter()
        .any(|i| i.record.is_some()));
    for allowed in [false, true] {
        let mut operations = vec![TaskPermission::ContextView];
        if allowed {
            operations.push(TaskPermission::RecordGet);
        }
        let TaskOutcome::Record(task) = f
            .store
            .execute_task(
                &f.credential,
                &TaskRequest::new(TaskCommand::Create {
                    request_id: format!("context-task-{allowed}"),
                    definition: TaskDefinition {
                        conversation_id: f.scope.conversation_id().to_string(),
                        scope: TaskScope {
                            operations,
                            recipients: vec![actor.identity_id.clone()],
                            sms_enrollments: vec![],
                        },
                        expires_at: chrono::Utc::now().timestamp() + 300,
                        initiating_event_id: None,
                    },
                }),
            )
            .unwrap()
        else {
            panic!("task")
        };
        let TaskOutcome::Recall { sources, .. } = f
            .store
            .execute_task(
                &f.credential,
                &TaskRequest::new(TaskCommand::Recall {
                    task_id: task.id.clone(),
                    after: None,
                    limit: 100,
                }),
            )
            .unwrap()
        else {
            panic!("recall")
        };
        assert_eq!(sources.iter().any(|s| s.record.is_some()), allowed);
        let TaskOutcome::Tool(TaskToolResult::Completed { outcome, .. }) = f
            .store
            .execute_task(
                &f.credential,
                &TaskRequest::new(TaskCommand::Invoke {
                    request_id: format!("context-read-{allowed}"),
                    task_id: task.id.clone(),
                    step_id: "context".into(),
                    operation: Box::new(Operation::ContextView {
                        conversation_id: f.scope.conversation_id().to_string(),
                        limit: 100,
                    }),
                    reply_to: None,
                    wait_for_reply: false,
                }),
            )
            .unwrap()
        else {
            panic!("context tool")
        };
        let Outcome::ContextView(view) = *outcome else {
            panic!("context")
        };
        assert_eq!(view.items.iter().any(|s| s.record.is_some()), allowed);
        if allowed {
            for grant_records in [false, true] {
                let binding = InvocationBinding {
                    kind: InvocationKind::Native,
                    adapter: "record-context-fixture".into(),
                    external_id: format!("record-grant-{grant_records}"),
                };
                f.store
                    .register_task_binding(&f.credential, &task.id, &binding)
                    .unwrap();
                let mut operations = vec![TaskPermission::ContextView];
                if grant_records {
                    operations.push(TaskPermission::RecordGet);
                }
                let issued = f
                    .store
                    .issue_task_grant(
                        &f.credential,
                        &format!("record-grant-{grant_records}"),
                        &GrantDefinition {
                            task_id: task.id.clone(),
                            binding: binding.clone(),
                            operations,
                            expires_at: chrono::Utc::now().timestamp() + 120,
                        },
                    )
                    .unwrap();
                let invocation = f
                    .store
                    .authenticate_task_grant(issued.expose_secret(), &binding)
                    .unwrap();
                let TaskOutcome::Recall { sources, .. } = f
                    .store
                    .execute_task_invocation(
                        &invocation,
                        &TaskRequest::new(TaskCommand::Recall {
                            task_id: task.id.clone(),
                            after: None,
                            limit: 100,
                        }),
                    )
                    .unwrap()
                else {
                    panic!("grant recall")
                };
                assert_eq!(sources.iter().any(|s| s.record.is_some()), grant_records);
            }
        }
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn record_context_deleted_bytes_invalidate_copied_selection_before_export() {
    let f = Fixture::new().await;
    let (_service, uuid) = context_record_fixture(&f).await;
    let Outcome::Session(original) = f
        .store
        .execute(
            &f.credential,
            &Operation::SessionGet {
                conversation_id: f.scope.conversation_id().to_string(),
                session_id: f.scope.session_id().to_string(),
            },
        )
        .unwrap()
    else {
        panic!("session")
    };
    let peer = f
        .store
        .issue(
            &original.participant_id,
            connect_store::Scope::operator(),
            chrono::Utc::now().timestamp() + 300,
        )
        .unwrap();
    let Outcome::Session(live) = f
        .store
        .execute(
            &f.credential,
            &Operation::SessionInvite {
                request_id: "context-live".into(),
                conversation_id: f.scope.conversation_id().to_string(),
                participant_id: original.participant_id,
                media: vec!["audio".into()],
            },
        )
        .unwrap()
    else {
        panic!("live")
    };
    f.store
        .execute(
            &peer.id,
            &Operation::SessionAccept {
                request_id: "context-live-accept".into(),
                conversation_id: live.conversation_id.clone(),
                session_id: live.id.clone(),
            },
        )
        .unwrap();
    let selected = f
        .store
        .context_for_session(&f.credential, &live.id)
        .unwrap();
    assert!(selected.items.iter().any(|i| i.source_id == uuid));
    f.store
        .begin_context_delivery(&f.credential, &live.id, "vapi", &selected)
        .unwrap();
    let handle = f
        .records()
        .list_for_session(&f.scope)
        .await
        .unwrap()
        .pop()
        .unwrap();
    f.records()
        .delete(
            &f.scope,
            &VconDeletion::new("context-delete".into(), handle).unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        f.store
            .begin_context_delivery(&f.credential, &live.id, "vapi", &selected)
            .unwrap_err()
            .code,
        "forbidden"
    );
    let current = context_view(&f, &f.credential);
    let item = current.items.iter().find(|i| i.source_id == uuid).unwrap();
    assert_eq!(
        item.record.as_ref().unwrap().state,
        connect_protocol::ContextRecordState::Deleted
    );
    assert!(item.body.is_empty());
}

fn context_membership(
    f: &Fixture,
    operation: &str,
    change: connect_protocol::membership::MembershipAction,
) -> connect_protocol::membership::MembershipOutcome {
    settled(|| {
        f.store.execute_membership(
            &f.credential,
            connect_protocol::membership::MembershipRequest {
                operation_id: operation.into(),
                conversation_id: f.scope.conversation_id().to_string(),
                expected_revision: f
                    .store
                    .membership_snapshot(&f.credential, f.scope.conversation_id().as_str())?
                    .revision,
                change: change.clone(),
            },
        )
    })
    .unwrap_or_else(|error| panic!("{operation}: {error:?}"))
}

/// A member added after the fixture's Session, who may read context and records.
fn late_reader(f: &Fixture) -> (String, String, String) {
    let late = f.store.create_identity("late-reader").unwrap().id;
    let credential = f
        .store
        .issue(
            &late,
            connect_store::Scope {
                operations: vec![
                    "context_view".into(),
                    "record_get".into(),
                    "conversation.history.share".into(),
                ],
                recipients: vec!["*".into()],
            },
            chrono::Utc::now().timestamp() + 300,
        )
        .unwrap();
    let participant = add_reader(f, "late-add", &late);
    (late, credential.id, participant)
}
fn add_reader(f: &Fixture, operation: &str, identity: &str) -> String {
    use connect_protocol::membership::*;
    let MembershipOutcome::Participant { participant, .. } = context_membership(
        f,
        operation,
        MembershipAction::Add {
            identity_id: identity.into(),
            kind: connect_protocol::provisioning::IdentityKind::Human,
            role: "member".into(),
        },
    ) else {
        panic!("participant")
    };
    participant.participant_id
}
fn share_session(f: &Fixture, participant: &str) {
    use connect_protocol::membership::*;
    context_membership(
        f,
        "session-share",
        MembershipAction::ShareHistory {
            resources: vec![ContentRef {
                kind: ContentKind::Session,
                id: f.scope.session_id().to_string(),
            }],
            participants: vec![participant.into()],
            provenance: "Explicit record context fixture consent".into(),
        },
    );
}
/// Passing a record on needs the right to read it, and nothing else checks it.
fn passes_on(
    f: &Fixture,
    credential: &str,
    target: &str,
    uuid: &str,
) -> std::result::Result<(), String> {
    use connect_protocol::membership::*;
    settled(|| {
        f.store.execute_membership(
            credential,
            MembershipRequest {
                operation_id: format!("pass-on-{uuid}"),
                conversation_id: f.scope.conversation_id().to_string(),
                expected_revision: f
                    .store
                    .membership_snapshot(&f.credential, f.scope.conversation_id().as_str())?
                    .revision,
                change: MembershipAction::ShareHistory {
                    resources: vec![ContentRef {
                        kind: ContentKind::Record,
                        id: uuid.into(),
                    }],
                    participants: vec![target.into()],
                    provenance: "Explicit record context fixture consent".into(),
                },
            },
        )
    })
    .map(|_| ())
    .map_err(|e| e.code)
}
/// Both ways a person can reach a record: named in context, or fetched directly.
fn reaches_record(f: &Fixture, credential: &str, session: &str, uuid: &str) -> (bool, bool) {
    let named = context_view(f, credential)
        .items
        .iter()
        .any(|i| i.source_id == uuid);
    let intent = connect_store::records::RecordFetchIntent {
        conversation_id: f.scope.conversation_id().to_string(),
        session_id: session.into(),
        uuid: Some(uuid.into()),
        url: None,
    };
    let fetched = settled(|| {
        let wait = connect_store::AuthorityWait::new(Duration::from_secs(1));
        let held = f.store.record_read_authority(credential, &intent, &wait)?;
        f.store.record_read_policy(&held, credential, &intent)
    });
    (named, fetched.is_ok_and(|(_, policy)| policy.is_some()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn record_context_names_a_changed_record_once_and_only_to_its_readers() {
    use connect_protocol::record_mutations::*;
    let f = Fixture::new().await;
    let (service, uuid) = context_record_fixture(&f).await;
    let (_, late, _) = late_reader(&f);
    let eraser = f
        .store
        .issue(
            &f.store.revalidate(&f.credential).unwrap().identity_id,
            connect_store::Scope {
                operations: vec![
                    "record_get".into(),
                    "record_redact".into(),
                    "record_delete".into(),
                ],
                recipients: vec!["*".into()],
            },
            chrono::Utc::now().timestamp() + 300,
        )
        .unwrap();
    let end = std::time::Instant::now() + Duration::from_secs(10);
    let (service, store_scope, uuid_ref, key) = (&service, &f.scope, &uuid, &eraser.id);
    let change = |operation: &'static str, expected_revision, action: Action| async move {
        loop {
            let answer = service
                .mutate_record(
                    key.clone(),
                    Request {
                        operation_id: operation.into(),
                        conversation_id: store_scope.conversation_id().to_string(),
                        session_id: store_scope.session_id().to_string(),
                        uuid: uuid_ref.clone(),
                        expected_revision,
                        action: action.clone(),
                    },
                )
                .await;
            match answer {
                Err(e) if e.code == "authority-busy" && std::time::Instant::now() < end => {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                answer => return answer,
            }
        }
    };
    let named = |credential: &str| {
        let view = context_view(&f, credential);
        view.items
            .into_iter()
            .filter(|i| i.source_id == uuid)
            .collect::<Vec<_>>()
    };
    let sources = vec![Source {
        target: Target::SessionOutcome,
        mode: Mode::Content,
    }];
    change("context-redact", 1, Action::Redact { sources })
        .await
        .unwrap();
    let items = named(&f.credential);
    assert_eq!(items.len(), 1);
    let reference = items[0].record.as_ref().unwrap();
    assert_eq!(reference.revision, 2);
    assert!(named(&late).is_empty());
    change("context-delete", 2, Action::Delete).await.unwrap();
    let items = named(&f.credential);
    assert_eq!(items.len(), 1);
    assert!(items[0].body.is_empty());
    let reference = items[0].record.as_ref().unwrap();
    assert_eq!(
        reference.state,
        connect_protocol::ContextRecordState::Deleted
    );
    assert!(reference.content_hash.is_none());
    // The explanation names the record, so it stays with the record's readers.
    assert!(named(&late).is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_share_never_reaches_the_record_of_another_session() {
    let f = Fixture::new().await;
    let end = |request: &str, session: String| {
        f.store
            .execute(
                &f.credential,
                &Operation::SessionCancel {
                    request_id: request.into(),
                    conversation_id: f.scope.conversation_id().to_string(),
                    session_id: session,
                },
            )
            .unwrap();
    };
    let shared = f.scope.session_id().to_string();
    let Outcome::Session(first) = f
        .store
        .execute(
            &f.credential,
            &Operation::SessionGet {
                conversation_id: f.scope.conversation_id().to_string(),
                session_id: shared.clone(),
            },
        )
        .unwrap()
    else {
        panic!("session")
    };
    end("cancel-shared", shared.clone());
    let covered = f.store.pending_record_intents(1).unwrap().pop().unwrap();
    let Outcome::Session(second) = f
        .store
        .execute(
            &f.credential,
            &Operation::SessionInvite {
                request_id: "second-session".into(),
                conversation_id: f.scope.conversation_id().to_string(),
                participant_id: first.participant_id,
                media: vec!["audio".into()],
            },
        )
        .unwrap()
    else {
        panic!("second session")
    };
    end("cancel-second", second.id.clone());
    let other = f
        .store
        .pending_record_intents(8)
        .unwrap()
        .into_iter()
        .find(|id| *id != covered)
        .unwrap();
    let (_, late, participant) = late_reader(&f);
    share_session(&f, &participant);
    let service = crate::Service::new(f.store.clone());
    assert_eq!(service.finalize_record_outcomes(8).await.unwrap().stored, 2);
    assert_eq!(reaches_record(&f, &late, &shared, &covered), (true, true));
    assert_eq!(
        reaches_record(&f, &late, &second.id, &other),
        (false, false)
    );
    // Naming the shared Session does not carry the other Session's record.
    assert_eq!(reaches_record(&f, &late, &shared, &other), (false, false));
    assert_eq!(
        reaches_record(&f, &f.credential, &second.id, &other),
        (true, true)
    );
    assert_eq!(
        passes_on(&f, &late, &participant, &other),
        Err("forbidden".into())
    );
    assert_eq!(passes_on(&f, &late, &participant, &covered), Ok(()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_share_never_reaches_a_record_finished_after_its_reader_left() {
    use connect_protocol::membership::*;
    let f = Fixture::new().await;
    let session = f.scope.session_id().to_string();
    f.store
        .execute(
            &f.credential,
            &Operation::SessionCancel {
                request_id: "context-cancel".into(),
                conversation_id: f.scope.conversation_id().to_string(),
                session_id: session.clone(),
            },
        )
        .unwrap();
    let uuid = f.store.pending_record_intents(1).unwrap().pop().unwrap();
    let (identity, late, participant) = late_reader(&f);
    share_session(&f, &participant);
    context_membership(
        &f,
        "late-remove",
        MembershipAction::Remove {
            participant_id: participant,
            reason: None,
        },
    );
    let service = crate::Service::new(f.store.clone());
    // A removal can still be publishing. Retry only named contention and
    // only after a release, including one racing the refusal.
    let end = tokio::time::Instant::now() + Duration::from_secs(10);
    let batch = loop {
        let scope = f.store.release_scope();
        let batch = scope
            .scoped(service.finalize_record_outcomes(1))
            .await
            .unwrap();
        if !batch.only_authority_busy() {
            break batch;
        }
        assert!(tokio::time::Instant::now() < end, "record remained busy");
        tokio::time::timeout_at(end, scope.busy())
            .await
            .expect("record authority was not released");
    };
    assert_eq!((batch.examined, batch.stored, batch.failed), (1, 1, 0));
    let refused = settled(|| {
        f.store.execute(
            &late,
            &Operation::ContextView {
                conversation_id: f.scope.conversation_id().to_string(),
                limit: 100,
            },
        )
    });
    assert_eq!(refused.unwrap_err().code, "forbidden");
    // A new appearance of the same person does not inherit the old share.
    let again = add_reader(&f, "late-again", &identity);
    assert_eq!(reaches_record(&f, &late, &session, &uuid), (false, false));
    assert_eq!(passes_on(&f, &late, &again, &uuid), Err("forbidden".into()));
    assert_eq!(
        reaches_record(&f, &f.credential, &session, &uuid),
        (true, true)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn record_context_shares_ready_and_future_records_with_original_revocation_and_no_new_mutation_rights(
) {
    use connect_protocol::membership::*;
    for mode in ["record", "session-ready", "session-pending"] {
        let f = Fixture::new().await;
        f.store
            .execute(
                &f.credential,
                &Operation::SessionCancel {
                    request_id: "context-cancel".into(),
                    conversation_id: f.scope.conversation_id().to_string(),
                    session_id: f.scope.session_id().to_string(),
                },
            )
            .unwrap();
        let uuid = f.store.pending_record_intents(1).unwrap().pop().unwrap();
        let service = crate::Service::new(f.store.clone());
        if mode != "session-pending" {
            assert_eq!(service.finalize_record_outcomes(1).await.unwrap().stored, 1);
        }
        let late = f.store.create_identity("late-reader").unwrap().id;
        let credential = f
            .store
            .issue(
                &late,
                connect_store::Scope {
                    operations: vec![
                        "context_view".into(),
                        "record_get".into(),
                        "record_delete".into(),
                    ],
                    recipients: vec!["*".into()],
                },
                chrono::Utc::now().timestamp() + 300,
            )
            .unwrap();
        let MembershipOutcome::Participant { participant, .. } = context_membership(
            &f,
            "late-add",
            MembershipAction::Add {
                identity_id: late,
                kind: connect_protocol::provisioning::IdentityKind::Human,
                role: "member".into(),
            },
        ) else {
            panic!("late participant")
        };
        assert!(!context_view(&f, &credential.id)
            .items
            .iter()
            .any(|i| i.record.is_some()));
        let MembershipOutcome::Sharing { sharing_id, .. } = context_membership(
            &f,
            "record-share",
            MembershipAction::ShareHistory {
                resources: vec![ContentRef {
                    kind: if mode == "record" {
                        ContentKind::Record
                    } else {
                        ContentKind::Session
                    },
                    id: if mode == "record" {
                        uuid.clone()
                    } else {
                        f.scope.session_id().to_string()
                    },
                }],
                participants: vec![participant.participant_id],
                provenance: "Explicit record context fixture consent".into(),
            },
        ) else {
            panic!("sharing")
        };
        if mode == "session-pending" {
            assert_eq!(service.finalize_record_outcomes(1).await.unwrap().stored, 1);
        }
        let view = context_view(&f, &credential.id);
        let item = view.items.iter().find(|i| i.source_id == uuid).unwrap();
        assert_eq!(
            item.record.as_ref().unwrap().state,
            connect_protocol::ContextRecordState::Available
        );
        if mode == "record" {
            use connect_protocol::record_mutations::{Action, Request};
            let request = Request {
                operation_id: "read-share-does-not-authorize-erasure".into(),
                conversation_id: f.scope.conversation_id().to_string(),
                session_id: f.scope.session_id().to_string(),
                uuid: uuid.clone(),
                expected_revision: 1,
                action: Action::Delete,
            };
            assert_eq!(
                f.store
                    .mutate_authorized_record(&credential.id, &request, |_, _, _| panic!(
                        "read share admitted erasure"
                    ))
                    .err()
                    .unwrap()
                    .code,
                "forbidden"
            );
        }
        context_membership(
            &f,
            "record-unshare",
            MembershipAction::RevokeHistoryShare { sharing_id },
        );
        assert!(!context_view(&f, &credential.id)
            .items
            .iter()
            .any(|i| i.record.is_some()));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn record_context_chat_custody_blocks_erasure_and_changed_record_starts_fresh_memory() {
    let f = Fixture::new().await;
    let (_service, uuid) = context_record_fixture(&f).await;
    let unrelated = value("unrelated-record");
    let unrelated_id = unrelated.uuid().to_string();
    f.records().put(&f.scope, unrelated).await.unwrap();
    let Outcome::Session(session) = f
        .store
        .execute(
            &f.credential,
            &Operation::SessionGet {
                conversation_id: f.scope.conversation_id().to_string(),
                session_id: f.scope.session_id().to_string(),
            },
        )
        .unwrap()
    else {
        panic!("session")
    };
    let bot_key = f
        .store
        .issue(
            &session.participant_id,
            connect_store::Scope::operator(),
            chrono::Utc::now().timestamp() + 300,
        )
        .unwrap();
    f.store
        .configure_route(
            &f.credential,
            &connect_store::Route {
                id: "record-context-chat".into(),
                identity_id: session.participant_id,
                credential_id: bot_key.id,
                conversation_id: f.scope.conversation_id().to_string(),
                connector: "vapi".into(),
                target: "12345678-1234-1234-1234-123456789012".into(),
                source: None,
                enabled: true,
                incoming_to: connect_protocol::messages::MessageAudience::all(),
            },
        )
        .unwrap();
    let role = f.store.acquire_provider_worker().unwrap();
    let send = |id: &str| {
        f.store
            .execute(
                &f.credential,
                &Operation::Send {
                    request_id: id.into(),
                    conversation_id: f.scope.conversation_id().to_string(),
                    message: connect_protocol::messages::MessageDraft::text_all(id),
                },
            )
            .unwrap();
        f.store.claim_provider_job().unwrap().unwrap()
    };
    let first = send("record-chat-one");
    assert!(first.context.as_ref().unwrap().contains(&uuid));
    let permit = f
        .store
        .admit_provider_dispatch(
            &role,
            &first,
            &connect_store::AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap();
    permit.admit_effect().unwrap();
    let transport_permit = permit.clone();
    drop(permit);
    // Retention preparation only takes a Record writer. This distinguishes
    // exact record custody from the original broad conversation reader.
    assert!(f
        .store
        .prepare_record_retention(&unrelated_id, 0, |_, _, _, _| unreachable!())
        .unwrap()
        .is_none());
    let store = f.store.clone();
    let record_id = uuid.clone();
    let refusal = tokio::task::spawn_blocking(move || {
        store.prepare_record_retention(&record_id, 0, |_, _, _, _| unreachable!())
    })
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(refusal.code, "authority-busy");
    assert!(transport_permit.check().is_ok());
    drop(transport_permit);
    assert!(f
        .store
        .prepare_record_retention(&uuid, 0, |_, _, _, _| unreachable!())
        .unwrap()
        .is_none());
    f.store
        .finish_provider_job(&first, "completed", Some("record-memory-one"), None)
        .unwrap();
    let second = send("record-chat-two");
    assert_eq!(
        second.previous_chat_id.as_deref(),
        Some("record-memory-one")
    );
    let permit = f
        .store
        .admit_provider_dispatch(
            &role,
            &second,
            &connect_store::AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap();
    permit.admit_effect().unwrap();
    let handle = f
        .records()
        .list_for_session(&f.scope)
        .await
        .unwrap()
        .into_iter()
        .find(|handle| handle.url == format!("connect:vcon/{uuid}"))
        .unwrap();
    let records = f.records();
    let scope = f.scope.clone();
    let mut deletion = tokio::spawn(async move {
        records
            .delete(
                &scope,
                &VconDeletion::new("record-chat-delete".into(), handle).unwrap(),
            )
            .await
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut deletion)
            .await
            .is_err()
    );
    assert!(permit.check().is_ok());
    drop(permit);
    assert!(deletion.await.unwrap().unwrap().is_some());
    f.store
        .finish_provider_job(&second, "completed", Some("record-memory-two"), None)
        .unwrap();
    let third = send("record-chat-three");
    assert!(third.previous_chat_id.is_none());
    let context: connect_protocol::ContextView =
        serde_json::from_str(third.context.as_ref().unwrap()).unwrap();
    assert_eq!(
        context
            .items
            .iter()
            .find(|i| i.source_id == uuid)
            .unwrap()
            .record
            .as_ref()
            .unwrap()
            .state,
        connect_protocol::ContextRecordState::Deleted
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn record_finalization_reports_a_busy_writer_and_recovers_on_release() {
    use connect_store::{AuthorityMode, AuthorityScope, AuthorityWait};
    let f = Fixture::new().await;
    let conversation_id = f.scope.conversation_id().to_string();
    f.store
        .execute(
            &f.credential,
            &Operation::SessionCancel {
                request_id: "cancel-before-finalization".into(),
                conversation_id: conversation_id.clone(),
                session_id: f.scope.session_id().to_string(),
            },
        )
        .unwrap();
    let original = f.store.pending_record_intents(1).unwrap();
    assert_eq!(original.len(), 1);
    let service = crate::Service::new(f.store.clone());
    let read = f
        .store
        .acquire_authority(
            &[AuthorityScope::conversation(&conversation_id, AuthorityMode::Read).unwrap()],
            &AuthorityWait::new(Duration::from_secs(2)),
        )
        .unwrap();
    let scope = f.store.release_scope();
    let batch = scope
        .scoped(service.finalize_record_outcomes(1))
        .await
        .unwrap();
    assert_eq!((batch.examined, batch.stored, batch.failed), (1, 0, 1));
    assert!(batch.only_authority_busy());
    assert!(!format!("{batch:?}").contains(original[0].as_str()));
    let released = scope.busy();
    drop(read);
    tokio::time::timeout(Duration::from_secs(2), released)
        .await
        .unwrap();
    assert_eq!(f.store.pending_record_intents(1).unwrap(), original);
    let stored = service.finalize_record_outcomes(1).await.unwrap();
    assert_eq!((stored.examined, stored.stored, stored.failed), (1, 1, 0));
    assert!(stored.refusal_codes.is_empty());
    assert!(f.store.pending_record_intents(1).unwrap().is_empty());
    assert_eq!(
        f.records().list_for_session(&f.scope).await.unwrap().len(),
        1
    );
}
