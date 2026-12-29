#![allow(clippy::unwrap_used)]
use crate::{AuthorityMode, AuthorityScope, InstallationOwnership, Scope, Store};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use connect_protocol::{
    conversations::CreateRequest,
    messages::{AttachmentRef, MessageAudience, MessageDraft},
    Artifact, Operation, Outcome,
};
use sha2::{Digest, Sha256};
use std::sync::Arc;

const BYTES: [u8; 6] = [1, 0, 255, 42, 5, 2];

use crate::artifacts::bind_test_writer;

struct Fixture {
    writer: Arc<connect_durable::Durable>,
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
        let writer = bind_test_writer(&store, &[&identity.id]);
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
            writer,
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
        let reg = self.store.artifact_registry().unwrap();
        let state = reg.state.lock().unwrap();
        let u = &state.uploads[&artifact.id];
        let bytes = if self.store.is_ephemeral() {
            u.pieces
                .iter()
                .filter_map(|p| state.memory.get(&p.name))
                .map(|b| b.len() as u64)
                .sum()
        } else {
            u.metadata.received
        };
        (u.metadata.state.clone(), u.revision as i64, bytes)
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
    let at = crate::now();
    let clock = crate::test_clock::Clock::at(at);
    let attachment = f.begin("attachment", Some(at + 30));
    let partial = f.begin("partial", Some(at + 31));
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

    clock.set(at + 32);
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
    assert!(f.store.sweep_expired_artifact_payloads(0).is_err());
    assert!(f.store.sweep_expired_artifact_payloads(1001).is_err());
    assert_eq!(f.store.sweep_expired_artifact_payloads(1).unwrap(), 1);
    assert_eq!(f.stored(&attachment), (linked.0, linked.1, 0));
    let reg = f.store.artifact_registry().unwrap();
    assert!(reg.state.lock().unwrap().uploads[&attachment.id].retired);
    assert_eq!(
        reg.metadata(&attachment.conversation_id, &attachment.id)
            .unwrap()
            .0
            .state,
        "unavailable"
    );
    assert_eq!(f.stored(&partial), uploading);
    assert_eq!(f.store.sweep_expired_artifact_payloads(1).unwrap(), 1);
    assert_eq!(f.stored(&partial), (uploading.0, uploading.1, 0));
    assert_eq!(f.store.sweep_expired_artifact_payloads(10).unwrap(), 0);
    assert_eq!(f.stored(&current), untouched);
    let c = f.store.connection().unwrap();
    assert!(crate::messages::has_attachment(&c, &f.cid, &message_id, &attachment).unwrap());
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
        f.append("other", &b);
        let result = with_verification_held(&f, &a, || {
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
            2 * usize::from(!memory)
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
    assert_eq!(f.store.purge_orphan_artifact_blobs(8).unwrap(), 1);
    assert!(!candidate.exists());
    assert_eq!(std::fs::read(&staged).unwrap(), b"partial");
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(staged.exists());
    drop(f.writer);
    drop(f.store);
    let reopened = Store::open(&database, Default::default()).unwrap();
    let _writer = bind_test_writer(&reopened, &[]);
    assert!(!staged.exists(), "restart retained an abandoned partial");
    assert!(!candidate.exists());
    let ready = reopened.execute(&f.credential, &finish).unwrap();
    assert!(matches!(ready,Outcome::Artifact(ref ar) if ar.id==a.id && ar.state=="ready"));
}

#[test]
fn ranges_have_private_receipts_and_links_do_not_become_durable_authority() {
    for ephemeral in [false, true] {
        let f = Fixture::new(ephemeral);
        let a = f.begin("bound", None);
        let request = Operation::ArtifactUploadLink {
            conversation_id: f.cid.clone(),
            artifact_id: a.id.clone(),
            expires_in: 300,
        };
        let Outcome::ArtifactLink(link) = f.store.execute(&f.credential, &request).unwrap() else {
            panic!()
        };
        let chunk = |data: &[u8]| Operation::ArtifactAppend {
            conversation_id: f.cid.clone(),
            artifact_id: a.id.clone(),
            offset: 0,
            request_id: "same-range".into(),
            data: STANDARD.encode(data),
        };
        let first = f
            .store
            .execute(
                &f.credential,
                &Operation::ArtifactLinkAppend {
                    conversation_id: f.cid.clone(),
                    artifact_id: a.id.clone(),
                    link: link.path.clone(),
                    offset: 0,
                    request_id: "same-range".into(),
                    data: STANDARD.encode(BYTES),
                },
            )
            .unwrap();
        assert_eq!(
            f.store.execute(&f.credential, &chunk(&BYTES)).unwrap(),
            first
        );
        assert!(f.store.execute(&f.credential, &chunk(b"alter!")).is_err());
        let request = finish_request(&f, &a);
        let ready = f.store.execute(&f.credential, &request).unwrap();
        assert_eq!(f.store.execute(&f.credential, &request).unwrap(), ready);
        let c = f.store.connection().unwrap();
        let counts: (i64, i64, i64, i64, i64) = c
            .query_row(
                "SELECT count(*),count(DISTINCT f.mutation_id),count(d.seq),
                sum(CASE WHEN f.subject_kind=24 AND d.seq IS NOT NULL THEN 1 ELSE 0 END),
                sum(CASE WHEN instr(f.body,?1)>0 OR instr(f.body,?2)>0 THEN 1 ELSE 0 END)
             FROM durable_journal_facts f LEFT JOIN durable_journal_deliveries d ON d.seq=f.seq
             WHERE f.subject_kind IN (23,24)",
                rusqlite::params![STANDARD.encode(BYTES), link.path],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .unwrap();
        assert_eq!(counts, (3, 3, 1, 0, 0));
        assert_eq!(c.query_row("SELECT (SELECT count(*) FROM artifacts)+(SELECT count(*) FROM operations WHERE operation_id='same-range')",[],|r|r.get::<_,i64>(0)).unwrap(),0);
    }
}

#[test]
fn backup_resumes_from_the_last_committed_range_and_rejects_substitution() {
    let f = Fixture::new(false);
    let a = f.begin("resume", None);
    let chunk = |id: &str, offset: u64, bytes: &[u8]| Operation::ArtifactAppend {
        request_id: id.into(),
        conversation_id: f.cid.clone(),
        artifact_id: a.id.clone(),
        offset,
        data: STANDARD.encode(bytes),
    };
    let request = chunk("prefix", 0, &BYTES[..3]);
    let prefix = f.store.execute(&f.credential, &request).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot.sqlite3");
    f.store.backup(&path).unwrap();
    let refs = Store::snapshot_blobs(&path, crate::now()).unwrap();
    assert_eq!(refs.len(), 1);
    assert_eq!(refs[0].size, 3);
    let restored = Store::open(&path, Default::default()).unwrap();
    let _writer = bind_test_writer(&restored, &[]);
    assert_eq!(restored.execute(&f.credential, &request).unwrap(), prefix);
    assert!(restored
        .execute(&f.credential, &chunk("hole", 4, &BYTES[4..]))
        .is_err());
    restored
        .execute(&f.credential, &chunk("suffix", 3, &BYTES[3..]))
        .unwrap();
    let ready = restored
        .execute(&f.credential, &finish_request(&f, &a))
        .unwrap();
    assert!(matches!(ready,Outcome::Artifact(ref a) if a.state=="ready"));
    assert_eq!(
        std::fs::read(restored.blob_directory().join(format!("{}.blob", a.id))).unwrap(),
        BYTES
    );

    let bad = dir.path().join("substitution.sqlite3");
    f.store.backup(&bad).unwrap();
    std::fs::write(
        Store::blob_directory_for(&bad).join(&refs[0].name),
        [8u8, 9, 10],
    )
    .unwrap();
    let corrupt = Store::open(&bad, Default::default()).unwrap();
    let replacement = Arc::new(
        connect_durable::Durable::open(
            corrupt.path(),
            connect_durable::Config {
                installation_id: [4; 16],
                id_secret: [3; 32],
                transition_journal: Some(crate::runtime_transition_journal()),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    assert!(corrupt.bind_session_writer(&replacement).is_err());
    assert!(corrupt.artifact_registry().is_err());
}

fn begin_bytes(f: &Fixture, label: &str, bytes: &[u8]) -> Artifact {
    let Outcome::Artifact(artifact) = f
        .store
        .execute(
            &f.credential,
            &Operation::ArtifactBegin {
                request_id: format!("begin-{label}"),
                conversation_id: f.cid.clone(),
                name: "pieces.bin".into(),
                media_type: "application/octet-stream".into(),
                size: bytes.len() as u64,
                sha256: hex::encode(Sha256::digest(bytes)),
                to: MessageAudience::all(),
                expires_at: None,
            },
        )
        .unwrap()
    else {
        panic!("expected uploading Artifact")
    };
    artifact
}

fn append_at(f: &Fixture, artifact: &Artifact, id: &str, offset: u64, bytes: &[u8]) {
    f.store
        .execute(
            &f.credential,
            &Operation::ArtifactAppend {
                request_id: id.into(),
                conversation_id: f.cid.clone(),
                artifact_id: artifact.id.clone(),
                offset,
                data: STANDARD.encode(bytes),
            },
        )
        .unwrap();
}

fn piece_names(f: &Fixture, artifact: &Artifact) -> Vec<String> {
    let reg = f.store.artifact_registry().unwrap();
    let state = reg.state.lock().unwrap();
    state.uploads[&artifact.id]
        .pieces
        .iter()
        .map(|p| p.name.clone())
        .collect()
}

/// ALIGN-025 U3: a committed range whose bytes change on disk before finish
/// is storage corruption, not a client digest error. Nothing is published,
/// the upload stays open, and the same finish succeeds once the original
/// bytes are back.
#[test]
fn finish_rejects_a_committed_range_changed_on_disk_as_storage_corruption() {
    let f = Fixture::new(false);
    let a = f.begin("changed", None);
    append_at(&f, &a, "changed-0", 0, &BYTES[..3]);
    append_at(&f, &a, "changed-3", 3, &BYTES[3..]);
    let names = piece_names(&f, &a);
    assert_eq!(names.len(), 2);
    let piece = f.store.blob_directory().join(&names[1]);
    std::fs::write(&piece, [9u8, 9, 9]).unwrap();
    let finish = finish_request(&f, &a);
    let file = f.store.blob_directory().join(format!("{}.blob", a.id));
    assert_eq!(
        f.store.execute(&f.credential, &finish).unwrap_err().code,
        "storage-unavailable"
    );
    assert_eq!(f.stored(&a).0, "uploading");
    assert!(!file.exists());
    std::fs::write(&piece, &BYTES[3..]).unwrap();
    let ready = f.store.execute(&f.credential, &finish).unwrap();
    assert!(matches!(ready, Outcome::Artifact(ref r) if r.state == "ready"));
    assert_eq!(std::fs::read(file).unwrap(), BYTES);
}

/// ALIGN-025 U5: finish checks that committed ranges are contiguous in
/// order, even when reordered ranges would hash to the declared digest.
#[test]
fn finish_refuses_committed_ranges_out_of_order() {
    let f = Fixture::new(false);
    let bytes = [7u8; 6];
    let a = begin_bytes(&f, "order", &bytes);
    append_at(&f, &a, "order-0", 0, &bytes[..3]);
    append_at(&f, &a, "order-3", 3, &bytes[3..]);
    let swap = || {
        let reg = f.store.artifact_registry().unwrap();
        let mut state = reg.state.lock().unwrap();
        state.uploads.get_mut(&a.id).unwrap().pieces.swap(0, 1);
    };
    swap();
    let finish = finish_request(&f, &a);
    assert_eq!(
        f.store.execute(&f.credential, &finish).unwrap_err().code,
        "storage-unavailable"
    );
    assert_eq!(f.stored(&a).0, "uploading");
    swap();
    let ready = f.store.execute(&f.credential, &finish).unwrap();
    assert!(matches!(ready, Outcome::Artifact(ref r) if r.state == "ready"));
}

/// ALIGN-025 U6, U7 (ALIGN-024): a staged range is consumed only by the
/// request that staged it: the same worker, revision, offset and bytes.
#[test]
fn a_staged_range_binds_its_worker_revision_offset_and_bytes() {
    let f = Fixture::new(false);
    let a = f.begin("staged", None);
    let data = STANDARD.encode(&BYTES[..3]);
    let request = Operation::ArtifactAppend {
        request_id: "staged".into(),
        conversation_id: f.cid.clone(),
        artifact_id: a.id.clone(),
        offset: 0,
        data: data.clone(),
    };
    let _reservation = f
        .store
        .prepare_artifact_io(&request, None, |c| {
            crate::identity::actor_from_connection(c, &f.credential).map(Some)
        })
        .unwrap()
        .unwrap();
    let (artifact, revision) = f
        .store
        .artifact_registry()
        .unwrap()
        .metadata(&f.cid, &a.id)
        .unwrap();
    let uploads = &f.store.uploads;
    let (piece, _) = uploads.range(&artifact, revision, &data).unwrap();
    assert_eq!((piece.offset, piece.size), (0, 3));
    let other = STANDARD.encode(&BYTES[3..]);
    assert!(
        uploads.range(&artifact, revision, &other).is_err(),
        "U6 bytes"
    );
    let mut moved = artifact.clone();
    moved.received = 3;
    assert!(uploads.range(&moved, revision, &data).is_err(), "U7 offset");
    assert!(
        uploads.range(&artifact, revision + 1, &data).is_err(),
        "revision"
    );
    std::thread::scope(|scope| {
        let foreign = scope.spawn(|| uploads.range(&artifact, revision, &data).is_err());
        assert!(foreign.join().unwrap(), "worker");
    });
}

/// ALIGN-025 U8, U9 (ALIGN-024): a finish proof is consumed only for the
/// digest and revision it verified, on the worker that verified it.
#[test]
fn a_finish_proof_binds_its_digest_revision_and_worker() {
    let f = Fixture::new(false);
    let a = f.begin("proof", None);
    f.append("proof", &a);
    let _reservation = f
        .store
        .prepare_artifact_io(&finish_request(&f, &a), None, |c| {
            crate::identity::actor_from_connection(c, &f.credential).map(Some)
        })
        .unwrap()
        .unwrap();
    let (artifact, revision) = f
        .store
        .artifact_registry()
        .unwrap()
        .metadata(&f.cid, &a.id)
        .unwrap();
    let uploads = &f.store.uploads;
    assert_eq!(
        uploads
            .verified_blob(&artifact, revision, crate::now(), true)
            .unwrap()
            .1,
        revision
    );
    let mut declared = artifact.clone();
    declared.sha256 = "f".repeat(64);
    assert!(
        uploads
            .verified_blob(&declared, revision, crate::now(), true)
            .is_err(),
        "U8 digest"
    );
    assert!(
        uploads
            .verified_blob(&artifact, revision + 1, crate::now(), true)
            .is_err(),
        "U9 revision"
    );
    std::thread::scope(|scope| {
        let foreign = scope.spawn(|| {
            uploads
                .verified_blob(&artifact, revision, crate::now(), true)
                .is_err()
        });
        assert!(foreign.join().unwrap(), "worker");
    });
}

/// ALIGN-025 U1, U10: a wrong offset stages nothing, and the client gets one
/// journaled conflict that replays, never a storage error. The upload then
/// continues from its committed offset.
#[test]
fn a_wrong_offset_is_a_recorded_conflict_and_stages_no_bytes() {
    let f = Fixture::new(false);
    let a = f.begin("offset", None);
    append_at(&f, &a, "offset-0", 0, &BYTES[..3]);
    let files = || {
        let mut names = std::fs::read_dir(f.store.blob_directory())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect::<Vec<_>>();
        names.sort();
        names
    };
    let before = (files(), piece_names(&f, &a), f.stored(&a));
    for (id, offset) in [("overlap", 0), ("inside", 2), ("gap", 4)] {
        let wrong = Operation::ArtifactAppend {
            request_id: id.into(),
            conversation_id: f.cid.clone(),
            artifact_id: a.id.clone(),
            offset,
            data: STANDARD.encode(&BYTES[3..5]),
        };
        // U10: preparation itself refuses to stage the range.
        let prepared = f
            .store
            .prepare_artifact_io(&wrong, None, |c| {
                crate::identity::actor_from_connection(c, &f.credential).map(Some)
            })
            .unwrap();
        assert!(prepared.is_none(), "{id}");
        assert_eq!(files(), before.0, "{id}");
        // U1: the commit records the refusal under the request's own ID.
        for _ in 0..2 {
            assert_eq!(
                f.store.execute(&f.credential, &wrong).unwrap_err().code,
                "conflict",
                "{id}"
            );
        }
        let recorded: i64 = f
            .store
            .connection()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM durable_journal_facts WHERE mutation_id=?1",
                [id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(recorded, 1, "{id}");
        assert_eq!((files(), piece_names(&f, &a), f.stored(&a)), before, "{id}");
    }
    append_at(&f, &a, "offset-3", 3, &BYTES[3..]);
    f.finish("offset", &a);
    assert_eq!(f.stored(&a).0, "ready");
}

#[test]
fn room_held_by_an_upload_that_expired_while_the_installation_was_stopped_is_free_after_the_start()
{
    let f = Fixture::new(false);
    let database = f.store.path().to_path_buf();
    let at = crate::now();
    let clock = crate::test_clock::Clock::at(at);
    let kept = f.begin("kept", None);
    f.append("kept", &kept);
    f.finish("kept", &kept);
    let held = f.begin("held", Some(at + 30));
    f.append("held", &held);
    f.finish("held", &held);
    let room = |store: &Store| {
        let reg = store.artifact_registry().unwrap();
        let state = reg.state.lock().unwrap();
        (state.reserved, state.uploads[&held.id].retired)
    };
    assert_eq!(room(&f.store), (2 * BYTES.len() as u64, false));
    drop(f.writer);
    drop(f.store);

    // The upload's own time passes while nothing runs.
    clock.set(at + 32);
    let started = Store::open(&database, Default::default()).unwrap();
    let _writer = bind_test_writer(&started, &[]);
    // Read before any new upload begins: a begin expires by the clock itself
    // and would hide a start that left the room held.
    assert_eq!(
        room(&started),
        (BYTES.len() as u64, true),
        "the start left the room of an expired upload held"
    );
    let refused = started
        .execute(
            &f.credential,
            &Operation::ArtifactGet {
                conversation_id: f.cid.clone(),
                artifact_id: held.id.clone(),
                offset: 0,
                limit: 6,
            },
        )
        .unwrap_err();
    assert_eq!(refused.code, "forbidden");
    let read = started
        .execute(
            &f.credential,
            &Operation::ArtifactGet {
                conversation_id: f.cid.clone(),
                artifact_id: kept.id.clone(),
                offset: 0,
                limit: 6,
            },
        )
        .unwrap();
    assert!(matches!(read, Outcome::ArtifactChunk(_)));
}
