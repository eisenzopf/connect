//! The membership writer enforces the joining fence before staging any
//! Session change. This standalone fixture owns no media transports.
use super::*;
use close_journal::{Checkpoint, Subject};
use connect_durable::session_journal::SUBJECT_CONVERSATION_CLOSE;
use connect_protocol::conversations::CloseOptions;
use connect_session_runtime::membership::close::{Action as Close, Child, Observation, Recovery};

fn subject() -> Subject {
    Subject::register(SUBJECT_CONVERSATION_CLOSE).unwrap()
}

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
    assert!(matches!(
        Catalog::load_installed(&db.journal, 1).await,
        Err(Storage::Invalid(
            "missing historical Conversation directory"
        ))
    ));
    let (_, index) = Catalog::load_registered(&db.journal, 1).await.unwrap();
    let mut restored = index
        .restore(
            |cut| {
                assert_eq!(cut.sequence, result.value[0]);
                assert_eq!(cut.revision, 0);
                Arc::try_unwrap(room()).map_err(|_| Refusal::Unavailable)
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
