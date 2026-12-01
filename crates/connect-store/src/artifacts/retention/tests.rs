#![allow(clippy::unwrap_used)]
use crate::{AuthorityMode, AuthorityScope, InstallationOwnership, Scope, Store};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use connect_protocol::{
    conversations::CreateRequest,
    messages::{AttachmentRef, MessageAudience, MessageDraft},
    Artifact, Operation, Outcome,
};
use rusqlite::{params, TransactionBehavior};
use sha2::{Digest, Sha256};
use std::sync::Arc;

const BYTES: [u8; 6] = [1, 0, 255, 42, 5, 2];

struct Fixture {
    store: Store,
    cid: String,
    credential: String,
    _owner: Option<Arc<InstallationOwnership>>,
    _directory: tempfile::TempDir,
}

impl Fixture {
    fn new(ephemeral: bool) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("state.sqlite3");
        let owner = ephemeral.then(|| Store::acquire_ephemeral_ownership(&path).unwrap());
        let store = match &owner {
            Some(owner) => Store::initialize_ephemeral(&path, Default::default(), owner).unwrap(),
            None => Store::initialize(&path, Default::default()).unwrap(),
        };
        let identity = store.create_identity("payload-owner").unwrap();
        let credential = store
            .issue(
                &identity.id,
                Scope::collaboration(vec!["*".into()]),
                crate::now() + 7200,
            )
            .unwrap()
            .id;
        let Outcome::Conversation(room) = store
            .execute(
                &credential,
                &Operation::Create {
                    request_id: "artifact-room".into(),
                    request: CreateRequest::persistent(vec![]),
                },
            )
            .unwrap()
        else {
            panic!("expected conversation")
        };
        Self {
            store,
            cid: room.id,
            credential,
            _owner: owner,
            _directory: directory,
        }
    }

    fn begin(&self, label: &str, expires_at: Option<i64>) -> Artifact {
        let Outcome::Artifact(artifact) = self
            .store
            .execute(
                &self.credential,
                &Operation::ArtifactBegin {
                    request_id: format!("begin-{label}"),
                    conversation_id: self.cid.clone(),
                    name: "fixture.bin".into(),
                    media_type: "application/octet-stream".into(),
                    size: BYTES.len() as u64,
                    sha256: hex::encode(Sha256::digest(BYTES)),
                    to: MessageAudience::all(),
                    expires_at,
                },
            )
            .unwrap()
        else {
            panic!("expected artifact")
        };
        artifact
    }

    fn append(&self, label: &str, artifact: &Artifact) {
        self.store
            .execute(
                &self.credential,
                &Operation::ArtifactAppend {
                    request_id: format!("append-{label}"),
                    conversation_id: self.cid.clone(),
                    artifact_id: artifact.id.clone(),
                    offset: 0,
                    data: STANDARD.encode(BYTES),
                },
            )
            .unwrap();
    }

    fn finish(&self, label: &str, artifact: &Artifact) {
        self.store
            .execute(
                &self.credential,
                &Operation::ArtifactFinish {
                    request_id: format!("finish-{label}"),
                    conversation_id: self.cid.clone(),
                    artifact_id: artifact.id.clone(),
                },
            )
            .unwrap();
    }

    fn stored(&self, artifact: &Artifact) -> (String, i64, u64) {
        self.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT state,state_revision,length(content) FROM artifacts WHERE id=?1",
                [&artifact.id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap()
    }
}

#[test]
fn ephemeral_artifact_expiry_clamps_and_durable_policy_is_unchanged() {
    let f = Fixture::new(true);
    let default = f.begin("default", None);
    assert_eq!(default.expires_at, Some(default.created_at + 3600));
    let far = Some(crate::now() + 7200);
    let capped = f.begin("far", far);
    assert_eq!(capped.expires_at, Some(capped.created_at + 3600));
    let soon = Some(crate::now() + 120);
    assert_eq!(f.begin("soon", soon).expires_at, soon);

    let disk = Fixture::new(false);
    let retained = disk.begin("no-expiry", None);
    assert_eq!(retained.expires_at, None);
    assert_eq!(disk.begin("explicit", far).expires_at, far);
    disk.append("live", &retained);
    assert_eq!(disk.store.sweep_expired_artifact_payloads(10).unwrap(), 0);
    assert_eq!(disk.stored(&retained).2, BYTES.len() as u64);
}

#[test]
fn ephemeral_artifact_sweep_preserves_references_and_unrelated_admissions() {
    let f = Fixture::new(true);
    let attachment = f.begin("attachment", None);
    let partial = f.begin("partial", None);
    let current = f.begin("current", None);
    f.append("attachment", &attachment);
    f.finish("attachment", &attachment);
    f.append("partial", &partial);
    f.append("current", &current);
    let mut message = MessageDraft::text(MessageAudience::all(), "with attachment");
    message.attachments.push(AttachmentRef {
        id: attachment.id.clone(),
        content_type: attachment.media_type.clone(),
        size_bytes: attachment.size,
    });
    let Outcome::Accepted { message_id, .. } = f
        .store
        .execute(
            &f.credential,
            &Operation::Send {
                request_id: "message-with-artifact".into(),
                conversation_id: f.cid.clone(),
                message,
            },
        )
        .unwrap()
    else {
        panic!("expected accepted message")
    };

    let proof = f
        .store
        .try_acquire_authority(&[
            AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap()
        ])
        .unwrap();
    {
        let c = f.store.connection_with_authority(&proof).unwrap();
        let now = crate::now();
        for (id, expiry) in [(&attachment.id, now - 2), (&partial.id, now - 1)] {
            c.execute(
                "UPDATE artifacts SET expires_at=?2 WHERE id=?1",
                params![id, expiry],
            )
            .unwrap();
        }
    }
    drop(proof);

    let expired = f
        .store
        .execute(
            &f.credential,
            &Operation::ArtifactGet {
                conversation_id: f.cid.clone(),
                artifact_id: attachment.id.clone(),
                offset: 0,
                limit: 6,
            },
        )
        .unwrap_err();
    assert_eq!(expired.code, "forbidden");
    let linked = f.stored(&attachment);
    let uploading = f.stored(&partial);
    let untouched = f.stored(&current);
    let read = AuthorityScope::conversation(&f.cid, AuthorityMode::Read).unwrap();
    let held = f.store.try_acquire_authority(&[read]).unwrap();
    {
        let mut c = f.store.try_connection().unwrap();
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        let (rows, permit) = f
            .store
            .authority_writer_boundary
            .capture_artifact_retention(&f.store, &tx, 1)
            .unwrap();
        assert_eq!(rows, [attachment.id.clone()]);
        assert!(tx
            .execute(
                "UPDATE artifacts SET content=X'' WHERE id=?1",
                [&current.id]
            )
            .is_err());
        assert!(tx
            .execute(
                "UPDATE artifacts SET content=X'',name='changed' WHERE id=?1",
                [&attachment.id],
            )
            .is_err());
        drop(permit);
        tx.rollback().unwrap();
    }
    assert_eq!(f.store.sweep_expired_artifact_payloads(1).unwrap(), 1);
    assert_eq!(f.stored(&attachment), (linked.0, linked.1 + 1, 0));
    assert_eq!(f.stored(&partial), uploading);
    assert_eq!(f.store.sweep_expired_artifact_payloads(1).unwrap(), 1);
    assert_eq!(f.stored(&partial), (uploading.0, uploading.1 + 1, 0));
    assert_eq!(f.store.sweep_expired_artifact_payloads(10).unwrap(), 0);
    assert_eq!(f.stored(&current), untouched);
    let c = f.store.connection().unwrap();
    let retained = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM message_attachments a
                            JOIN artifacts b ON (b.id,b.conversation_id)=(a.artifact_id,a.conversation_id)
                            WHERE a.message_id=?1 AND a.artifact_id=?2)",
            params![message_id, attachment.id],
            |r| r.get::<_, bool>(0),
        )
        .unwrap();
    assert!(retained);
    assert!(!f.store.blob_directory().exists());
    drop(held);
}
