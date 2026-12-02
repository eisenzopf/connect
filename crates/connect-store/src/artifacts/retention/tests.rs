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

fn finish_request(f: &Fixture, artifact: &Artifact) -> Operation {
    Operation::ArtifactFinish {
        request_id: format!("settle-{}", artifact.id),
        conversation_id: f.cid.clone(),
        artifact_id: artifact.id.clone(),
    }
}

fn with_verification_held(
    f: &Fixture,
    artifact: &Artifact,
    check: impl FnOnce(),
) -> connect_protocol::Result<Outcome> {
    with_artifact_io_held(f, artifact, &finish_request(f, artifact), check)
}

fn with_artifact_io_held(
    f: &Fixture,
    artifact: &Artifact,
    request: &Operation,
    check: impl FnOnce(),
) -> connect_protocol::Result<Outcome> {
    use std::sync::{mpsc, Mutex};
    use std::time::Duration;
    let (entered, reached) = mpsc::sync_channel(1);
    let (release, released) = mpsc::sync_channel(1);
    let released = Mutex::new(released);
    let watched = artifact.id.clone();
    f.store
        .uploads
        .hold
        .lock()
        .unwrap()
        .replace(Arc::new(move |id| {
            if id == watched {
                entered.send(()).unwrap();
                released
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5))
                    .expect("verification hook was never released");
            }
        }));
    let result = std::thread::scope(|scope| {
        let worker = scope.spawn(|| f.store.execute(&f.credential, request));
        reached
            .recv_timeout(Duration::from_secs(5))
            .expect("verification did not reach its held completion");
        check();
        release.send(()).unwrap();
        worker.join().expect("verification worker panicked")
    });
    f.store.uploads.hold.lock().unwrap().take();
    result
}

#[test]
fn held_verified_upload_allows_sql_and_enforces_tenant_quota_until_publication() {
    for memory in [false, true] {
        let f = Fixture::new(memory);
        let a = f.begin("held", None);
        f.append("held", &a);
        let b = f.begin("other", None);
        let result = with_verification_held(&f, &a, || {
            f.append("other", &b);
            let busy = f
                .store
                .execute(&f.credential, &finish_request(&f, &b))
                .unwrap_err();
            assert_eq!(busy.code, "capacity-exceeded");
            assert_eq!(f.stored(&b).0, "uploading");
            assert_eq!(f.stored(&a).0, "uploading");
            assert_eq!(f.store.purge_orphan_artifact_blobs(4).unwrap(), 0);
            if !memory {
                assert_eq!(
                    std::fs::read(f.store.blob_directory().join(format!("{}.blob", a.id))).unwrap(),
                    BYTES
                );
            }
        })
        .unwrap();
        assert!(
            matches!(result, Outcome::Artifact(ref ar) if ar.id == a.id && ar.state == "ready")
        );
        let second = f
            .store
            .execute(&f.credential, &finish_request(&f, &b))
            .unwrap();
        assert!(
            matches!(second, Outcome::Artifact(ref ar) if ar.id == b.id && ar.state == "ready")
        );
        let replay = f
            .store
            .execute(&f.credential, &finish_request(&f, &a))
            .unwrap();
        assert!(
            matches!(replay, Outcome::Artifact(ref ar) if ar.id == a.id && ar.state == "ready")
        );
        if memory {
            assert!(!f.store.blob_directory().exists());
        }
    }
}

#[test]
fn deletion_between_verification_and_publish_refuses_original_generation() {
    for memory in [false, true] {
        let f = Fixture::new(memory);
        let a = f.begin("withdrawn", None);
        f.append("withdrawn", &a);
        let result = with_verification_held(&f, &a, || {
            f.store
                .execute(
                    &f.credential,
                    &Operation::ArtifactDelete {
                        request_id: "delete-withdrawn".into(),
                        conversation_id: f.cid.clone(),
                        artifact_id: a.id.clone(),
                    },
                )
                .unwrap();
        });
        assert!(result.is_err());
        assert_eq!(f.stored(&a).0, "deleted");
        let read = f.store.execute(
            &f.credential,
            &Operation::ArtifactGet {
                conversation_id: f.cid.clone(),
                artifact_id: a.id.clone(),
                offset: 0,
                limit: 128,
            },
        );
        assert!(read.is_err());
        assert_eq!(
            f.store.purge_orphan_artifact_blobs(4).unwrap(),
            usize::from(!memory)
        );
    }
}

#[test]
fn verification_does_not_carry_old_credential_authority_into_publication() {
    let f = Fixture::new(false);
    let a = f.begin("revoked", None);
    f.append("revoked", &a);
    let admin = f.store.create_identity("artifact-admin").unwrap();
    let admin_credential = f
        .store
        .issue(&admin.id, Scope::operator(), crate::now() + 600)
        .unwrap();
    let admin_actor = f
        .store
        .credential_metadata(&admin_credential.id)
        .unwrap()
        .actor;
    assert!(with_verification_held(&f, &a, || f
        .store
        .revoke(&admin_actor, &f.credential)
        .unwrap())
    .is_err());
    assert_eq!(f.stored(&a).0, "uploading");
    let restored = f
        .store
        .issue(
            &a.owner_id,
            Scope::collaboration(vec!["*".into()]),
            crate::now() + 600,
        )
        .unwrap();
    let result = f
        .store
        .execute(&restored.id, &finish_request(&f, &a))
        .unwrap();
    assert!(matches!(result,Outcome::Artifact(ar) if ar.state=="ready" && ar.id==a.id));
}

#[test]
fn retained_incomplete_finish_cannot_stage_bytes_or_publish_on_replay() {
    let f = Fixture::new(false);
    let a = f.begin("incomplete", None);
    let request = finish_request(&f, &a);
    let original = f.store.execute(&f.credential, &request).unwrap_err();
    f.append("incomplete", &a);
    let replay = f.store.execute(&f.credential, &request).unwrap_err();
    assert_eq!(original.code, replay.code);
    assert!(!f
        .store
        .blob_directory()
        .join(format!("{}.blob", a.id))
        .exists());
    assert_eq!(f.stored(&a).0, "uploading");
}

#[test]
fn verification_streams_across_chunk_boundaries_and_rejects_a_wrong_digest() {
    const WINDOW: usize = 32_768;
    let f = Fixture::new(false);
    let bytes: Vec<u8> = (0..(2 * WINDOW + 113)).map(|i| (i % 241) as u8).collect();
    for valid in [true, false] {
        let expected = if valid {
            hex::encode(Sha256::digest(&bytes))
        } else {
            "f".repeat(64)
        };
        let Outcome::Artifact(a) = f
            .store
            .execute(
                &f.credential,
                &Operation::ArtifactBegin {
                    request_id: format!("begin-{valid}"),
                    conversation_id: f.cid.clone(),
                    name: "multi.bin".into(),
                    media_type: "application/octet-stream".into(),
                    size: bytes.len() as u64,
                    sha256: expected,
                    to: MessageAudience::all(),
                    expires_at: None,
                },
            )
            .unwrap()
        else {
            panic!("expected uploading Artifact");
        };
        for (index, part) in bytes.chunks(WINDOW).enumerate() {
            f.store
                .execute(
                    &f.credential,
                    &Operation::ArtifactAppend {
                        request_id: format!("append-{valid}-{index}"),
                        conversation_id: f.cid.clone(),
                        artifact_id: a.id.clone(),
                        offset: (index * WINDOW) as u64,
                        data: STANDARD.encode(part),
                    },
                )
                .unwrap();
        }
        let result = f.store.execute(&f.credential, &finish_request(&f, &a));
        let file = f.store.blob_directory().join(format!("{}.blob", a.id));
        if valid {
            assert!(matches!(result.unwrap(),Outcome::Artifact(ar) if ar.state=="ready"));
            assert_eq!(std::fs::read(file).unwrap(), bytes);
        } else {
            assert_eq!(result.unwrap_err().code, "digest-mismatch");
            assert_eq!(f.stored(&a).0, "uploading");
            assert!(!file.exists());
        }
    }
}

#[test]
fn held_download_rechecks_link_and_source_before_bytes_leave_the_store() {
    for memory in [false, true] {
        for linked in [false, true] {
            let f = Fixture::new(memory);
            let a = f.begin("download", None);
            f.append("download", &a);
            f.finish("download", &a);
            let request = if linked {
                let mut message = MessageDraft::text(MessageAudience::all(), "attachment");
                message.attachments.push(AttachmentRef {
                    id: a.id.clone(),
                    content_type: a.media_type.clone(),
                    size_bytes: a.size,
                });
                let Outcome::Accepted { message_id, .. } = f
                    .store
                    .execute(
                        &f.credential,
                        &Operation::Send {
                            request_id: "file".into(),
                            conversation_id: f.cid.clone(),
                            message,
                        },
                    )
                    .unwrap()
                else {
                    panic!("expected message")
                };
                let Outcome::ArtifactLink(link) = f
                    .store
                    .execute(
                        &f.credential,
                        &Operation::ArtifactDownloadLink {
                            conversation_id: f.cid.clone(),
                            artifact_id: a.id.clone(),
                            message_id,
                            expires_in: 300,
                        },
                    )
                    .unwrap()
                else {
                    panic!("expected link")
                };
                Operation::ArtifactLinkGet {
                    conversation_id: f.cid.clone(),
                    artifact_id: a.id.clone(),
                    link: link.path,
                    offset: 1,
                    limit: 2,
                }
            } else {
                Operation::ArtifactGet {
                    conversation_id: f.cid.clone(),
                    artifact_id: a.id.clone(),
                    offset: 1,
                    limit: 2,
                }
            };
            let Outcome::ArtifactChunk(window) = f.store.execute(&f.credential, &request).unwrap()
            else {
                panic!("expected download")
            };
            assert_eq!(STANDARD.decode(window.data).unwrap(), BYTES[1..3]);
            assert!(!window.eof);
            let denied = with_artifact_io_held(&f, &a, &request, || {
                f.store
                    .execute(
                        &f.credential,
                        &Operation::ArtifactDelete {
                            request_id: "delete-staged-download".into(),
                            conversation_id: f.cid.clone(),
                            artifact_id: a.id.clone(),
                        },
                    )
                    .unwrap();
                assert_eq!(f.store.purge_orphan_artifact_blobs(4).unwrap(), 0);
            })
            .unwrap_err();
            assert_eq!(denied.code, "forbidden");
            assert!(f.store.uploads.windows.lock().unwrap().is_empty());
        }
    }
}

#[test]
fn foreign_delivery_cannot_consume_another_download_reservation() {
    let f = Fixture::new(false);
    let a = f.begin("foreign", None);
    f.append("foreign", &a);
    f.finish("foreign", &a);
    let request = Operation::ArtifactGet {
        conversation_id: f.cid.clone(),
        artifact_id: a.id.clone(),
        offset: 1,
        limit: 2,
    };
    let _reservation = f
        .store
        .prepare_artifact_io(&request, None, |c| {
            crate::identity::actor_from_connection(c, &f.credential).map(Some)
        })
        .unwrap()
        .unwrap();
    std::thread::scope(|scope| {
        let foreign = scope.spawn(|| {
            let c = f.store.connection().unwrap();
            super::super::read::get_chunk(&c, &f.cid, &a.id, 1, 2, &f.store)
        });
        assert!(foreign.join().unwrap().is_err());
    });
    let c = f.store.connection().unwrap();
    let window = super::super::read::get_chunk(&c, &f.cid, &a.id, 1, 2, &f.store).unwrap();
    assert_eq!(STANDARD.decode(window.data).unwrap(), BYTES[1..3]);
}

#[test]
fn restart_collects_abandoned_temporary_of_unexpired_upload_and_preserves_active_writer() {
    use std::{
        path::PathBuf,
        process::{Command, Stdio},
        time::{Duration, Instant},
    };
    const CHILD: &str = "CONNECT_COS3_TEMP_CRASH_CHILD";
    if let Some(marker) = std::env::var_os(CHILD) {
        let directory = PathBuf::from(std::env::var_os("CONNECT_COS3_TEMP_CRASH_DIR").unwrap());
        let id = std::env::var("CONNECT_COS3_TEMP_CRASH_ID").unwrap();
        super::super::verification::crash_fixture_temp(&directory, &id, &PathBuf::from(marker));
    }
    let f = Fixture::new(false);
    let a = f.begin("unexpired", None);
    f.append("unexpired", &a);
    let finish = finish_request(&f, &a);
    let database = f.store.path().to_owned();
    let directory = f.store.blob_directory().to_owned();
    let marker = f._directory.path().join("child.ready");
    let candidate = directory.join(format!("{}.blob", a.id));
    std::fs::write(&candidate, BYTES).unwrap();
    const SELECTOR: &str = concat!(
        "artifacts::retention::tests::",
        "restart_collects_abandoned_temporary_of_unexpired_upload_and_preserves_active_writer"
    );
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", SELECTOR, "--nocapture"])
        .env(CHILD, &marker)
        .env("CONNECT_COS3_TEMP_CRASH_DIR", &directory)
        .env("CONNECT_COS3_TEMP_CRASH_ID", &a.id)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let until = Instant::now() + Duration::from_secs(5);
    let staged = loop {
        if let Ok(name) = std::fs::read_to_string(&marker) {
            if !name.is_empty() {
                break PathBuf::from(name);
            }
        }
        assert!(
            child.try_wait().unwrap().is_none(),
            "child exited before holding its file lease"
        );
        assert!(Instant::now() < until, "child never signaled its lease");
        std::thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(f.store.purge_orphan_artifact_blobs(8).unwrap(), 0);
    assert_eq!(std::fs::read(&staged).unwrap(), b"partial");
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(staged.exists());
    drop(f.store);
    let reopened = Store::open(&database, Default::default()).unwrap();
    assert!(!staged.exists(), "restart retained an abandoned partial");
    assert_eq!(std::fs::read(&candidate).unwrap(), BYTES);
    let ready = reopened.execute(&f.credential, &finish).unwrap();
    assert!(matches!(ready,Outcome::Artifact(ref ar) if ar.id==a.id && ar.state=="ready"));
}
