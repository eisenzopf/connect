//! The membership writer enforces the joining fence before staging any
//! Session change. This standalone fixture owns no media transports.
use super::*;
use close_journal::{Checkpoint, Subject};
use connect_durable::session_journal::{Entry, SUBJECT_CONVERSATION_CLOSE};
use connect_protocol::conversations::CloseOptions;
use connect_session_runtime::membership::close::{Action as Close, Child, Observation, Recovery};

fn subject() -> Subject {
    Subject::register(SUBJECT_CONVERSATION_CLOSE).unwrap()
}

#[path = "conversation_close/align004.rs"]
mod align004;
#[path = "conversation_close/mixed.rs"]
mod mixed;

fn measure(phase: &str, start: Instant, cost: connect_durable::Cost, rows: u64) {
    let elapsed = start.elapsed();
    assert_eq!(cost.data_statements(), rows);
    assert_eq!(cost.control_statements, 2);
    eprintln!(
        "joined_close sessions=1 phase={phase} data={} control={} vm={} us={}",
        cost.data_statements(),
        cost.control_statements,
        cost.vm_steps,
        elapsed.as_micros()
    );
}

fn options() -> CloseOptions {
    CloseOptions {
        expected_revision: Some(0),
        reason_code: Some(0),
        reason: Some("room closed".into()),
    }
}

fn child() -> Child {
    Child {
        session: SessionId::new("call").unwrap(),
        generation: 101,
        operation: OriginalId::new("close-call").unwrap(),
    }
}

fn end() -> Request {
    req(
        "close-call",
        Some(1),
        Action::End {
            reason_code: 0,
            reason: "room closed".into(),
        },
    )
}

#[tokio::test]
async fn only_an_authorized_end_for_the_exact_joining_child_reaches_the_writer() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("close.sqlite");
    let w = writer(&path);
    let d = room();
    first(&w, &d).await;
    w.execute(
        admission(&d, 2, false),
        req("accept", Some(0), accept()),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    let roster = w.directory_sessions(&d).unwrap();
    let checkpoint = Checkpoint {
        subject: subject(),
        journal: &w.journal,
        original: &d,
        owned: &roster,
    };
    let scope = checkpoint.scope("id1", "close-room", &options()).unwrap();
    let Close::Reserve(ticket) = d
        .owner
        .lock()
        .unwrap()
        .start_close(scope, Some(0), true, vec![child()], 2)
        .unwrap()
    else {
        panic!()
    };
    let authorized = || {
        let mut proof = admission(&d, 1, false);
        proof.closing = Some(ticket.clone());
        proof.record_retention = Some(Default::default());
        proof
    };
    assert!(d.live_actor(&authorized(), &end()).is_err());
    let reservation = checkpoint
        .first(&ticket, options(), 1_765_432_100_010)
        .unwrap();
    let mut changed = options();
    changed.reason = Some("other".into());
    assert!(checkpoint.first(&ticket, changed, 1).is_err());
    assert!(Checkpoint {
        owned: &[],
        ..checkpoint
    }
    .first(&ticket, options(), 1)
    .is_err());
    let started = Instant::now();
    let accepted = w
        .journal
        .write(move |tx| tx.append_session_facts(&[reservation]))
        .await
        .unwrap();
    measure("admission", started, accepted.cost, 1);
    let original_seq = accepted.value[0];
    let start = |e| d.owner.lock().unwrap().observe_close(&ticket, e);
    assert!(matches!(
        start(Observation::Admitted(original_seq)),
        Ok(Close::EndOwned(_))
    ));
    assert!(matches!(start(Observation::Unresolved), Ok(Close::Pending)));
    let mut different = authorized();
    different.session_k += 1;
    let mut outsider = authorized();
    outsider.actor = Actor::member(IdentityId::new("id2").unwrap());
    let mut wrong = end();
    wrong.operation_id = "other".into();
    for (proof, request) in [
        (admission(&d, 1, false), end()),
        (different, end()),
        (outsider, end()),
        (authorized(), wrong),
        (authorized(), req("close-call", Some(1), accept())),
    ] {
        assert!(matches!(
            w.execute(
                proof,
                request,
                || true,
                |_, _| panic!("unauthorized publication")
            )
            .await,
            Err(Refusal::Forbidden)
        ));
    }
    let started = Instant::now();
    let result = w
        .execute(authorized(), end(), || true, |_, _| {})
        .await
        .unwrap();
    let Outcome::Applied { seq, cost, .. } = result else {
        panic!()
    };
    measure("child-end", started, cost, 2);
    assert_eq!(seq, original_seq + 1);
    assert!(matches!(
        start(Observation::Joined {
            child: child(),
            release_sequence: seq
        }),
        Ok(Close::Append(_))
    ));
    assert!(d.live_actor(&authorized(), &end()).is_err());
    assert_eq!(d.owner.lock().unwrap().revision(), 0);
    drop(w);
    drop(ticket);
    drop(d);

    // Crash after child release but before the final close. The original
    // admission and terminal child row are enough to avoid a second dispatch.
    let w = writer(&path);
    let rows = w
        .journal
        .read(|read| read.session_history(9, 11, 0, 16))
        .await
        .unwrap()
        .value;
    assert_eq!(rows.len(), 4);
    let cold = room();
    let first: Body = serde_json::from_slice(&rows[0].fact.body).unwrap();
    let original = [(
        SessionId::new(first.request.session_id).unwrap(),
        rows[0].fact.session_k.unwrap(),
    )];
    let replay = Checkpoint {
        subject: subject(),
        journal: &w.journal,
        original: &cold,
        owned: &original,
    };
    let now = 1_765_432_100_020;
    let (recovered, final_fact) = {
        let mut owner = cold.owner.lock().unwrap();
        let mut swapped = rows[2].clone();
        swapped.fact.conversation_k = Some(12);
        assert!(replay
            .restore(&mut owner, &swapped, &rows[3..], None, 2, now)
            .is_err());
        let mut foreign = rows[3].clone();
        foreign.fact.actor_k += 1;
        assert!(replay
            .restore(&mut owner, &rows[2], &[foreign], None, 2, now)
            .is_err());
        let mut stale = rows[3].clone();
        stale.fact.session_k = Some(102);
        stale.fact.subject_k = 102;
        assert!(replay
            .restore(&mut owner, &rows[2], &[stale], None, 2, now)
            .is_err());
        assert!(!owner.is_fenced());
        let (Recovery::Finalize(recovered), Some(final_fact)) = replay
            .restore(&mut owner, &rows[2], &rows[3..], None, 2, now)
            .unwrap()
        else {
            panic!()
        };
        assert!(!owner.joining_child(&recovered, &child()));
        (recovered, final_fact)
    };
    assert_eq!(final_fact.deliveries.len(), 4);
    let scope = replay.scope("id1", "close-room", &options()).unwrap();
    let started = Instant::now();
    let final_commit = w
        .journal
        .write(move |tx| tx.append_session_facts(&[final_fact]))
        .await
        .unwrap();
    measure("final", started, final_commit.cost, 2);
    let terminal = w
        .journal
        .read(move |reader| reader.session_result(9, 1, "close-room"))
        .await
        .unwrap()
        .value
        .unwrap();
    let reopened = room();
    let mut verified = reopened.owner.lock().unwrap();
    let mut forged = terminal.clone();
    forged.fact.deliveries.pop();
    assert!(replay
        .restore(&mut verified, &rows[2], &rows[3..], Some(&forged), 2, now)
        .is_err());
    assert!(matches!(
        replay.restore(&mut verified, &rows[2], &rows[3..], Some(&terminal), 2, now),
        Ok((Recovery::Closed { revision: 1, .. }, None))
    ));
    let mut owner = cold.owner.lock().unwrap();
    assert!(matches!(
        owner.observe_close(&recovered, Observation::Committed(final_commit.value[0])),
        Ok(Close::Closed { revision: 1, .. })
    ));
    assert!(matches!(
        owner.start_close(scope, Some(0), true, vec![], 0),
        Ok(Close::Closed { revision: 1, .. })
    ));
}

#[tokio::test]
async fn empty_close_persists_its_exact_scope_reason_and_audience_in_one_append() {
    let tmp = tempfile::tempdir().unwrap();
    let db = writer(&tmp.path().join("empty.sqlite"));
    let room_at_cut = room();
    let cut = Checkpoint {
        subject: subject(),
        journal: &db.journal,
        original: &room_at_cut,
        owned: &[],
    };
    let scope = cut.scope("id1", "empty", &options()).unwrap();
    let Close::Append(ticket) = room_at_cut
        .owner
        .lock()
        .unwrap()
        .start_close(scope, Some(0), true, vec![], 1)
        .unwrap()
    else {
        panic!()
    };
    let first = cut.first(&ticket, options(), 1_765_432_100_010).unwrap();
    assert_eq!(first.subject_kind, SUBJECT_CONVERSATION_CLOSE);
    assert_eq!(first.deliveries.len(), 4);
    assert!(matches!(first.phase, Phase::Immediate { .. }));
    let corrupt = writer(&tmp.path().join("lost-recipient.sqlite"));
    let mut incomplete = first.clone();
    incomplete.deliveries.pop();
    corrupt
        .journal
        .write(move |tx| tx.append_session_facts(&[incomplete]))
        .await
        .unwrap();
    assert!(matches!(
        Catalog::load_installed(&corrupt.journal, 1).await,
        Err(Storage::Invalid("invalid Conversation close history"))
    ));
    let result = db
        .journal
        .write(move |tx| tx.append_session_facts(&[first]))
        .await
        .unwrap();
    assert_eq!(result.cost.data_statements(), 2);
    assert!(
        Catalog::load_installed(&db.journal, 1)
            .await
            .unwrap()
            .has_closes
    );
    let (_, index) = Catalog::load_registered(&db.journal, 1).await.unwrap();
    let mut restored = index
        .restore(
            |cut, original| {
                assert_eq!(cut.sequence, result.value[0]);
                assert_eq!(cut.revision, 0);
                assert_eq!(original.member("id2")?, &member(2));
                assert!(original.provisioning.is_none());
                Ok(())
            },
            0,
        )
        .await
        .unwrap();
    assert_eq!(restored.len(), 1);
    assert!(matches!(
        restored.pop().unwrap().recovery,
        Recovery::Closed { revision: 1, sequence } if sequence == result.value[0]
    ));
    let row = db
        .journal
        .read(|r| r.session_result(9, 1, "empty"))
        .await
        .unwrap()
        .value
        .unwrap();
    let cold = room();
    let mut owner = cold.owner.lock().unwrap();
    let mut wrong = row.clone();
    wrong.fact.tenant_k = 2;
    assert!(cut.restore(&mut owner, &wrong, &[], None, 1, 0).is_err());
    let mut changed = row.clone();
    let mut body: serde_json::Value = serde_json::from_slice(&changed.fact.body).unwrap();
    body["options"]["reason"] = json!("other");
    changed.fact.body = serde_jcs::to_vec(&body).unwrap();
    assert!(cut.restore(&mut owner, &changed, &[], None, 1, 0).is_err());
    assert!(!owner.is_fenced());
    assert!(matches!(
        cut.restore(&mut owner, &row, &[], None, 1, 0),
        Ok((Recovery::Closed { revision: 1, .. }, None))
    ));
}

fn command(directory: &Arc<Directory>) -> close_journal::Command {
    close_journal::Command {
        actor: Actor::member(IdentityId::new("id1").unwrap()),
        epoch: 1,
        operation: "close-authorized".into(),
        options: options(),
        deadline: 60_000,
        capacity: 3,
        directory: directory.clone(),
        retention: Default::default(),
        current: Arc::new(|| true),
    }
}

#[tokio::test]
async fn close_driver_joins_only_live_children_then_replays_the_same_terminal() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("driver.sqlite");
    let w = writer(&path);
    let dir = room();
    for (sid, key) in [("call", 101), ("second", 102)] {
        for (actor, initial, mut request) in [
            (1, true, req(&format!("open-{sid}"), None, invite(&["id2"]))),
            (2, false, req(&format!("accept-{sid}"), Some(0), accept())),
        ] {
            request.session_id = sid.into();
            let mut proof = admission(&dir, actor, initial);
            proof.session_k = key;
            w.execute(proof, request, || true, |_, _| {}).await.unwrap();
        }
    }
    let mut too_small = command(&dir);
    too_small.capacity = 2;
    assert!(w.close_explicit(too_small).await.is_err());
    assert!(!dir.owner.lock().unwrap().is_fenced());
    assert!(matches!(
        w.close_explicit(command(&dir)).await,
        Ok(Close::Closed {
            sequence: 8,
            revision: 1
        })
    ));
    assert!(matches!(
        w.close_explicit(command(&dir)).await,
        Ok(Close::Closed {
            sequence: 8,
            revision: 1
        })
    ));
    let mut changed = command(&dir);
    changed.options.reason = Some("different".into());
    assert!(matches!(
        w.close_explicit(changed).await,
        Err(Refusal::Conflict)
    ));
    let mut stale = command(&dir);
    stale.epoch = 2;
    assert!(matches!(
        w.close_explicit(stale).await,
        Err(Refusal::Forbidden)
    ));
    let mut revoked = command(&dir);
    revoked.current = Arc::new(|| false);
    assert!(matches!(
        w.close_explicit(revoked).await,
        Err(Refusal::Forbidden)
    ));
    let facts = w
        .journal
        .read(|r| r.session_recovery(4, 16))
        .await
        .unwrap()
        .value;
    assert_eq!(facts.len(), 4);
    assert!(matches!(facts[0].fact.phase, Phase::Admission { .. }));
    assert!(facts[0].fact.deliveries.is_empty());
    for child in &facts[1..3] {
        let body: Body = serde_json::from_slice(&child.fact.body).unwrap();
        assert!(body.terminal && body.record_retention.is_some());
        assert!(matches!(body.request.action, Action::End { .. }));
    }
    assert!(matches!(
        facts[3].fact.phase,
        Phase::Final { original_seq: 5 }
    ));
    assert_eq!(facts[3].fact.deliveries.len(), 4);
    drop(w);
    let mut cold = writer(&path);
    let (catalog, mut recovered) = Catalog::load_registered(&cold.journal, 3).await.unwrap();
    cold.catalog = Arc::new(catalog);
    cold.views.seed(&cold.catalog);
    let current = room();
    for (sid, key) in [("second", 102), ("call", 101)] {
        recovered
            .recover_session(
                &cold,
                current.clone(),
                SessionId::new(sid).unwrap(),
                key,
                || true,
            )
            .await
            .unwrap();
    }
    let restored = recovered
        .restore(
            |_, original| {
                assert!(!Arc::ptr_eq(&original.owner, &current.owner));
                assert!(original.provisioning.is_none());
                Ok(())
            },
            1_765_432_100_020,
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert!(matches!(
        restored.recovery,
        Recovery::Closed {
            revision: 1,
            sequence: 8
        }
    ));
    assert!(restored.finalize.is_none());
}

#[tokio::test]
async fn close_losing_its_pin_after_admission_keeps_the_child_and_original_pending() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("revoked.sqlite"));
    let dir = room();
    first(&w, &dir).await;
    let mut close = command(&dir);
    // Admission and its final guard succeed. The first issue sees loss.
    let checks = AtomicUsize::new(0);
    close.current = Arc::new(move || checks.fetch_add(1, Ordering::SeqCst) < 2);
    assert!(matches!(
        w.close_explicit(close).await,
        Err(Refusal::Forbidden)
    ));
    assert!(dir.owner.lock().unwrap().is_fenced());
    assert!(matches!(
        w.close_explicit(command(&dir)).await,
        Ok(Close::Pending)
    ));
    let facts = w
        .journal
        .read(|r| r.session_recovery(0, 16))
        .await
        .unwrap()
        .value;
    assert_eq!(facts.len(), 2);
    assert!(matches!(facts[1].fact.phase, Phase::Admission { .. }));
    assert!(facts[1].fact.deliveries.is_empty());
    assert!(!crate::canonical_sessions::terminal(
        &w.views.session("call").unwrap().state
    ));
}

#[tokio::test]
async fn close_archive_rejects_a_changed_roster_and_another_installation() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("empty-source.sqlite"));
    let dir = room();
    assert!(matches!(
        w.close_explicit(command(&dir)).await,
        Ok(Close::Closed {
            revision: 1,
            sequence: 1
        })
    ));
    let first = w
        .journal
        .read(|r| r.session_recovery(0, 2))
        .await
        .unwrap()
        .value
        .pop()
        .unwrap()
        .fact;
    let (_, index) = Catalog::load_registered(&w.journal, 1).await.unwrap();
    let restored = index
        .restore(
            |_, d| {
                assert_eq!(d.member("id3")?, &member(3));
                assert!(d.provisioning.is_none());
                Ok(())
            },
            0,
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert!(matches!(
        restored.recovery,
        Recovery::Closed {
            revision: 1,
            sequence: 1
        }
    ));
    for i in 0..6 {
        let mut altered = first.clone();
        let mut data: serde_json::Value = serde_json::from_slice(&altered.body).unwrap();
        let mut cfg = config();
        match i {
            0 => data["roster"][1]["role"] = json!("observer"),
            1 => data["roster"][1]["participant"] = json!("other"),
            2 => data["owner"] = json!("id2"),
            3 => data["tenant_label"] = json!("not-the-original-tenant"),
            4 => cfg.installation_id = [0x12; 16],
            _ => cfg.id_secret = [0x32; 32],
        }
        altered.body = serde_jcs::to_vec(&data).unwrap();
        let journal =
            Arc::new(Durable::open(&tmp.path().join(format!("wrong-{i}.sqlite")), cfg).unwrap());
        journal
            .write(move |tx| tx.append_session_facts(&[altered]))
            .await
            .unwrap();
        assert!(matches!(
            Catalog::load_installed(&journal, 1).await,
            Err(Storage::Invalid("invalid Conversation close archive"))
        ));
    }
}

#[tokio::test]
async fn close_rejected_before_commit_never_strands_an_empty_or_owned_room() {
    let tmp = tempfile::tempdir().unwrap();
    for owned in [false, true] {
        let w = writer(&tmp.path().join(format!("{owned}.sqlite")));
        let dir = room();
        if owned {
            first(&w, &dir).await;
        }
        let mut close = command(&dir);
        let checks = AtomicUsize::new(0);
        close.current = Arc::new(move || checks.fetch_add(1, Ordering::SeqCst) == 0);
        assert!(matches!(
            w.close_explicit(close).await,
            Err(Refusal::Forbidden)
        ));
        assert!(!dir.owner.lock().unwrap().is_fenced());
        let entries = w
            .journal
            .read(|r| r.session_recovery(0, 16))
            .await
            .unwrap()
            .value;
        assert_eq!(entries.len(), usize::from(owned));
        assert!(matches!(
            w.close_explicit(command(&dir)).await,
            Ok(Close::Closed { .. })
        ));
    }
}

/// Refuse every further journal fact once `kept` of them are stored.
fn refuse_saves_after(path: &std::path::Path, kept: usize) -> rusqlite::Connection {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.execute_batch(&format!(
        "CREATE TRIGGER refuse_save BEFORE INSERT ON durable_journal_facts
         WHEN (SELECT count(*) FROM durable_journal_facts) >= {kept}
         BEGIN SELECT RAISE(ABORT,'refused'); END;"
    ))
    .unwrap();
    raw
}

/// The close of an empty Conversation is one save. If it fails, the
/// Conversation is open as before, and the same close can be sent again.
#[tokio::test]
async fn a_close_whose_only_save_failed_leaves_the_conversation_open() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("empty.sqlite");
    let w = writer(&path);
    let dir = room();
    let raw = refuse_saves_after(&path, 0);
    assert!(matches!(
        w.close_explicit(command(&dir)).await,
        Err(Refusal::Unavailable)
    ));
    assert!(!dir.owner.lock().unwrap().is_fenced());
    assert!(w.host.closes.read().unwrap().is_empty());
    assert_eq!(w.host.close_receipts.load(Ordering::SeqCst), 0);
    raw.execute_batch("DROP TRIGGER refuse_save").unwrap();
    assert!(matches!(
        w.close_explicit(command(&dir)).await,
        Ok(Close::Closed { .. })
    ));
}

#[tokio::test]
async fn close_stale_directory_preflight_keeps_the_owner_open() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("stale.sqlite"));
    let mut dir = room();
    Arc::get_mut(&mut dir).unwrap().conversation_revision = 1;
    let mut close = command(&dir);
    close.options.expected_revision = None;
    assert!(w.close_explicit(close).await.is_err());
    assert!(!dir.owner.lock().unwrap().is_fenced());
    assert!(w
        .journal
        .read(|r| r.session_recovery(0, 2))
        .await
        .unwrap()
        .value
        .is_empty());
}

#[tokio::test]
async fn close_roster_never_delivers_to_a_withdrawn_member() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("withdrawn.sqlite"));
    let dir = room();
    dir.revoked.write().unwrap().insert("id3".into());
    assert!(matches!(
        w.close_explicit(command(&dir)).await,
        Ok(Close::Closed { .. })
    ));
    let rows = w
        .journal
        .read(|r| r.session_recovery(0, 2))
        .await
        .unwrap()
        .value;
    assert_eq!(
        rows[0]
            .fact
            .deliveries
            .iter()
            .map(|d| d.recipient_k)
            .collect::<Vec<_>>(),
        [1, 2, 4]
    );
    let (_, index) = Catalog::load_registered(&w.journal, 1).await.unwrap();
    index
        .restore(
            |_, historical| {
                assert!(historical.member("id3").is_err());
                Ok(())
            },
            0,
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn dropping_a_close_waiter_cannot_abandon_the_queued_admission() {
    use std::time::Duration;
    use tokio::sync::oneshot;
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("cancelled.sqlite"));
    let dir = room();
    first(&w, &dir).await;
    let (entered, waiting) = oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let blocker = w
        .journal
        .try_write(move |_| {
            entered.send(()).unwrap();
            blocked.recv_timeout(Duration::from_secs(5)).unwrap();
            Ok(())
        })
        .unwrap();
    waiting.await.unwrap();
    let mut close = command(&dir);
    let (started, ready) = oneshot::channel();
    let started = Mutex::new(Some(started));
    // A closed sender here means the retained driver released its last pin.
    let (pin, finished) = oneshot::channel::<()>();
    close.current = Arc::new(move || {
        let _retain = &pin;
        if let Some(signal) = started.lock().unwrap().take() {
            signal.send(()).unwrap();
        }
        true
    });
    let client = w.clone();
    let caller = tokio::spawn(async move { client.close_explicit(close).await });
    ready.await.unwrap();
    assert!(dir.owner.lock().unwrap().is_fenced());
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    release.send(()).unwrap();
    blocker.wait().await.unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(5), finished)
        .await
        .unwrap()
        .is_err());
    assert!(matches!(
        w.close_explicit(command(&dir)).await,
        Ok(Close::Closed { sequence: 4, .. })
    ));
}

// Installed children cross the JRN-008 physical boundary. Require exactly
// one private pair and verify its binding before comparing logical receipts.
fn verified_close_entries(writer: &Writer, entries: &[Entry]) -> Vec<Entry> {
    // Two verified assignment records precede the invite and close.
    assert_eq!((entries[2].seq, entries[3].seq), (5, 6));
    let admission = &entries[2].fact;
    assert_eq!(admission.subject_kind, SUBJECT_SESSION);
    assert!(matches!(admission.phase, Phase::Admission { .. }));
    assert!(matches!(
        entries[3].fact.phase,
        Phase::Attempt { original_seq: 5 }
    ));
    assert!(entries[2..4].iter().all(|e| e.fact.deliveries.is_empty()));
    if let Some(receipt) = entries.get(4) {
        assert!(matches!(
            receipt.fact.phase,
            Phase::Settlement {
                original_seq: 5,
                attempt_seq: 6,
                terminal: true
            }
        ));
        assert!(!receipt.fact.deliveries.is_empty());
    }
    let mut fold = end_attempt::Fold::default();
    let mut receipts = Vec::new();
    for mut entry in entries.iter().cloned() {
        let private = fold
            .observe(
                &mut entry,
                writer.journal.ids(),
                &writer.journal.installation_id(),
            )
            .unwrap();
        assert_eq!(private, matches!(entry.seq, 5 | 6));
        if !private {
            receipts.push(entry);
        }
    }
    fold.complete().unwrap();
    assert_eq!(
        fold.unresolved(admission.tenant_k, admission.subject_k),
        entries.len() == 4
    );
    receipts
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn joined_child_retries_only_the_receipt_after_precommit_denial() {
    use crate::{session_runtime::durable_open::TestStore, Service};
    let tmp = tempfile::tempdir().unwrap();
    let world = TestStore::create(&tmp.path().join("child-retry.sqlite"));
    let service = Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    let runtime = service.canonical_runtime.get().unwrap();
    service.activate_session_journal().await.unwrap();
    let provision = world
        .store
        .runtime_session_directory(&world.conversation)
        .unwrap();
    let peer = provision
        .members
        .iter()
        .find(|m| m.member.identity_id != world.owner)
        .unwrap()
        .member
        .identity_id
        .clone();
    let mut open = req("open", None, invite(&[&peer]));
    open.conversation_id = world.conversation.clone();
    service
        .execute(
            world.key.clone(),
            connect_protocol::Operation::SessionControl { request: open },
        )
        .await
        .unwrap();
    let writer = runtime.membership_writer().unwrap();
    let dir = writer.activate(runtime, provision).await.unwrap();
    let close = || {
        let mut close = command(&dir);
        close.actor = Actor::member(dir.owner_identity.clone());
        close.epoch = dir.member(&world.owner).unwrap().epoch;
        close.options.expected_revision = Some(dir.revision());
        close
    };
    let mut denied = close();
    // Reserve and admit the close, enter and reserve the child, approve its
    // private issue, then lose the pin. The issue commit was the end's one
    // authorization (OPS-006): physical release and the child's Settlement
    // take no further check, so the Session reads ended at once and only
    // the close's own record is left for an authorized retry (ALIGN-008).
    let checks = AtomicUsize::new(0);
    denied.current = Arc::new(move || checks.fetch_add(1, Ordering::SeqCst) < 5);
    assert!(matches!(
        writer.close_explicit(denied).await,
        Err(Refusal::Forbidden)
    ));
    assert_eq!(
        writer
            .views
            .session("call")
            .map(|v| v.state.clone())
            .as_deref(),
        Some("ended")
    );
    let issued = writer
        .journal
        .read(|r| r.session_recovery(0, 16))
        .await
        .unwrap()
        .value;
    let issued = TestStore::after_assignments(&issued);
    assert_eq!(issued.len(), 5);
    assert!(matches!(
        issued[4].fact.phase,
        Phase::Settlement { terminal: true, .. }
    ));
    let entries = verified_close_entries(writer, issued).len();
    assert!(matches!(
        writer.close_explicit(close()).await,
        Ok(Close::Closed { sequence: 8, .. })
    ));
    let settled = writer
        .journal
        .read(|r| r.session_recovery(0, 16))
        .await
        .unwrap()
        .value;
    let settled = TestStore::after_assignments(&settled);
    // The retry re-issues nothing: it appends only the close's Final.
    assert_eq!(settled.len(), 6);
    assert_eq!(&settled[..5], issued);
    assert_eq!(verified_close_entries(writer, settled).len(), entries + 1);
    service.drain_canonical_runtime().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unissued_child_needs_fresh_same_scope_authority_on_the_live_cut() {
    use crate::{session_runtime::durable_open::TestStore, Service};
    let tmp = tempfile::tempdir().unwrap();
    let world = TestStore::create(&tmp.path().join("child-unissued.sqlite"));
    let service = Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    let runtime = service.canonical_runtime.get().unwrap();
    service.activate_session_journal().await.unwrap();
    let provision = world
        .store
        .runtime_session_directory(&world.conversation)
        .unwrap();
    let peer = provision
        .members
        .iter()
        .find(|m| m.member.identity_id != world.owner)
        .unwrap()
        .member
        .identity_id
        .clone();
    let mut open = req("open", None, invite(&[&peer]));
    open.conversation_id = world.conversation.clone();
    service
        .execute(
            world.key.clone(),
            connect_protocol::Operation::SessionControl { request: open },
        )
        .await
        .unwrap();
    let writer = runtime.membership_writer().unwrap();
    let dir = writer.activate(runtime, provision).await.unwrap();
    let close = || {
        let mut close = command(&dir);
        close.actor = Actor::member(dir.owner_identity.clone());
        close.epoch = dir.member(&world.owner).unwrap().epoch;
        close.options.expected_revision = Some(dir.revision());
        close
    };
    let mut denied = close();
    // Reservation and admission succeed. Lose the pin before the first
    // child enters execute_ordered. No terminal or attempted join exists.
    let checks = AtomicUsize::new(0);
    denied.current = Arc::new(move || checks.fetch_add(1, Ordering::SeqCst) < 2);
    assert!(matches!(
        writer.close_explicit(denied).await,
        Err(Refusal::Forbidden)
    ));
    assert!(dir.owner.lock().unwrap().is_fenced());
    assert!(matches!(
        writer.close_explicit(close()).await,
        Ok(Close::Pending)
    ));
    let mut wrong = close();
    wrong.actor = Actor::member(IdentityId::new(&peer).unwrap());
    wrong.epoch = dir.member(&peer).unwrap().epoch;
    assert!(matches!(
        writer.close_explicit(wrong).await,
        Err(Refusal::Conflict)
    ));
    let cut = close();
    let mut changed = cut.options.clone();
    changed.reason = Some("changed".into());
    let retry = |options| connect_protocol::Operation::Close {
        conversation_id: world.conversation.clone(),
        request_id: cut.operation.clone(),
        options,
    };
    assert!(service
        .execute(world.key.clone(), retry(changed))
        .await
        .is_err());
    let before = writer
        .journal
        .read(|r| r.session_recovery(0, 16))
        .await
        .unwrap()
        .value;
    let before = TestStore::after_assignments(&before);
    assert_eq!(before.len(), 2);
    assert!(matches!(before[1].fact.phase, Phase::Admission { .. }));
    assert!(before[1].fact.deliveries.is_empty());
    assert!(!crate::canonical_sessions::terminal(
        &writer.views.session("call").unwrap().state
    ));
    // A fresh Store writer can consume the never-issued tail once.
    for _ in 0..2 {
        let outcome = service
            .execute(world.key.clone(), retry(cut.options.clone()))
            .await
            .unwrap();
        assert!(matches!(outcome,connect_protocol::Outcome::Conversation(view) if view.closed));
    }
    let after = writer
        .journal
        .read(|r| r.session_recovery(0, 16))
        .await
        .unwrap()
        .value;
    let after = TestStore::after_assignments(&after);
    assert_eq!(after.len(), 6);
    assert_eq!(&after[..2], before);
    let after = verified_close_entries(writer, after);
    assert_eq!(after.len(), 4);
    assert_eq!(before[1].fact.body, after[1].fact.body);
    let body: Body = serde_json::from_slice(&after[2].fact.body).unwrap();
    assert!(body.terminal && matches!(body.request.action, Action::End { .. }));
    assert!(matches!(
        after[3].fact.phase,
        Phase::Final { original_seq: 4 }
    ));
    service.drain_canonical_runtime().await.unwrap();
}

/// Independent review (ALIGN-004): lose the caller's pin at each later
/// guard check, not only before the first child. Whatever point the pin is
/// lost, a fresh Store-authorized retry of the same close must still be able
/// to finish the never-issued tail (or report the close as closed), never
/// stay Pending for the life of the process.
#[tokio::test]
async fn validator_a_pin_lost_at_any_check_never_strands_the_close() {
    use crate::{session_runtime::durable_open::TestStore, Service};
    for lose_after in 2..12usize {
        let tmp = tempfile::tempdir().unwrap();
        let world = TestStore::create(&tmp.path().join("child-strand.sqlite"));
        let service = Service::new(world.store.clone());
        service.install_canonical_runtime().unwrap();
        let runtime = service.canonical_runtime.get().unwrap();
        service.activate_session_journal().await.unwrap();
        let provision = world
            .store
            .runtime_session_directory(&world.conversation)
            .unwrap();
        let peer = provision
            .members
            .iter()
            .find(|m| m.member.identity_id != world.owner)
            .unwrap()
            .member
            .identity_id
            .clone();
        let mut open = req("open", None, invite(&[&peer]));
        open.conversation_id = world.conversation.clone();
        service
            .execute(
                world.key.clone(),
                connect_protocol::Operation::SessionControl { request: open },
            )
            .await
            .unwrap();
        let writer = runtime.membership_writer().unwrap();
        let dir = writer.activate(runtime, provision).await.unwrap();
        // The same caller the service builds from this credential, so the
        // first attempt and its Store-authorized retry are one original.
        let caller = world.store.revalidate(&world.key).unwrap();
        let close = || {
            let mut close = command(&dir);
            close.actor = Actor {
                identity: dir.owner_identity.clone(),
                admin: caller.permits("admin"),
                manage_sessions: caller.permits("session.manage"),
                place: None,
            };
            close.epoch = dir.member(&world.owner).unwrap().epoch;
            close.options.expected_revision = Some(dir.revision());
            close
        };
        let mut denied = close();
        let checks = Arc::new(AtomicUsize::new(0));
        let counted = checks.clone();
        denied.current = Arc::new(move || counted.fetch_add(1, Ordering::SeqCst) < lose_after);
        let first = writer.close_explicit(denied).await;
        let rows = writer
            .journal
            .read(|r| r.session_recovery(0, 32))
            .await
            .unwrap()
            .value;
        for r in &rows {
            eprintln!(
                "VALIDATOR   seq={} kind={} phase={:?} deliveries={}",
                r.seq,
                r.fact.subject_kind,
                r.fact.phase,
                r.fact.deliveries.len()
            );
        }
        eprintln!(
            "VALIDATOR   session_state={} fenced={}",
            writer
                .views
                .session("call")
                .map(|v| v.state.clone())
                .unwrap_or_default(),
            dir.owner.lock().unwrap().is_fenced()
        );
        let cut = close();
        let retry = connect_protocol::Operation::Close {
            conversation_id: world.conversation.clone(),
            request_id: cut.operation.clone(),
            options: cut.options.clone(),
        };
        let outcome = service.execute(world.key.clone(), retry).await;
        eprintln!(
            "VALIDATOR lose_after={lose_after} checks={} first={first:?} retry_closed={}",
            checks.load(Ordering::SeqCst),
            matches!(&outcome, Ok(connect_protocol::Outcome::Conversation(view)) if view.closed)
        );
        // Whatever point the pin is lost, nothing is stranded: before the
        // child's end attempt the unissued tail resumes, and a committed
        // attempt is dispatched and settled once without a third
        // authorization check (OPS-006), so a fresh retry finishes the close.
        assert!(
            matches!(&outcome, Ok(connect_protocol::Outcome::Conversation(view)) if view.closed),
            "lose_after={lose_after}: first={first:?} retry={outcome:?}"
        );
        service.drain_canonical_runtime().await.unwrap();
    }
}

// An explicit close that finds receipt admission held queues behind the
// writer, and a writer that outlives the deadline gives Deadline with nothing
// recorded, so the same close then commits.
#[tokio::test]
async fn a_close_waits_for_a_held_receipt_writer_and_its_deadline_records_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("close-wait.sqlite"));
    let dir = room();
    let held = dir.receipts.clone().write_owned().await;
    let mut late = command(&dir);
    late.deadline = tick(w.clock) + 150;
    let refused = w.close_explicit(late).await;
    assert!(matches!(refused, Err(Refusal::Deadline)), "{refused:?}");
    assert!(!dir.owner.lock().unwrap().is_fenced());
    let close = w.close_explicit(command(&dir));
    tokio::pin!(close);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(200), &mut close)
            .await
            .is_err(),
        "the close must wait while the writer holds receipts"
    );
    drop(held);
    let closed = tokio::time::timeout(std::time::Duration::from_secs(5), close)
        .await
        .expect("released receipts admit the waiting close");
    assert!(matches!(closed, Ok(Close::Closed { .. })), "{closed:?}");
}
