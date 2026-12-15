//! The production Session journal on the real ordered WAL worker.
mod common;
use common::*;
use connect_durable::{
    session_journal::{Delivery, Entry, Fact, Phase, MAX_DELIVERIES, MAX_FACTS},
    Durable, Error,
};
use std::time::Instant;

fn fact(phase: Phase, body: u8, n: usize) -> Fact {
    Fact {
        tenant_k: 1,
        conversation_k: Some(2),
        session_k: Some(3),
        actor_k: 4,
        subject_kind: 7,
        subject_k: 3,
        revision: Some(i64::from(body)),
        occurred_ms: 1_700_000_000_000,
        phase,
        body: vec![body; 192],
        deliveries: (1..=n as i64)
            .map(|id| Delivery {
                recipient_k: id,
                membership_epoch: Some(1 + id % 8),
                projection: 1 + id % 2,
            })
            .collect(),
    }
}

fn immediate(id: &str, n: usize) -> Fact {
    fact(
        Phase::Immediate {
            mutation_id: id.into(),
            digest: DIGEST,
        },
        1,
        n,
    )
}

fn start(id: &str) -> Vec<Fact> {
    vec![
        fact(
            Phase::Admission {
                mutation_id: id.into(),
                digest: DIGEST,
            },
            2,
            0,
        ),
        fact(Phase::BatchAttempt { admission: 0 }, 4, 0),
    ]
}

async fn reject(d: &Durable, facts: Vec<Fact>) {
    assert!(matches!(
        d.write(move |tx| tx.append_session_facts(&facts)).await,
        Err(Error::Invalid(_) | Error::Conflict(_))
    ));
}

#[tokio::test]
async fn ordered_writer_one_or_two_inserts_for_full_audience_then_cold_history() {
    let path = db("session-writer");
    let d = open(&path);
    let mut pages = Vec::new();
    for n in [0, 1, 3, 16, 256, 257, MAX_DELIVERIES] {
        for prefix in ["warm", "measure"] {
            let id = format!("{prefix}-{n}");
            let item = immediate(&id, n);
            let input = item.clone();
            let began = Instant::now();
            let done = d
                .write(move |tx| tx.append_session_facts(&[input]))
                .await
                .unwrap();
            let us = began.elapsed().as_micros();
            let seq = pages.len() as i64 + 1;
            assert_eq!(done.value, vec![seq]);
            assert_eq!(done.cost.control_statements, 2);
            assert_eq!(done.cost.data_statements(), 1 + u64::from(n > 0));
            assert!(done.cost.vm_steps > 0);
            if prefix == "measure" {
                eprintln!("session_journal recipients={n} data={} controls={} progress_callbacks={} worker_us={us}",
                    done.cost.data_statements(),done.cost.control_statements,done.cost.vm_steps);
            }
            pages.push(Entry { seq, fact: item });
        }
    }
    d.close();
    let d = open(&path);
    assert_eq!(
        d.read(|r| r.session_recovery(0, 14)).await.unwrap().value,
        pages
    );
    let history = d.read(|r| r.session_history(1, 2, 11, 3)).await.unwrap();
    assert_eq!(history.cost.data_statements(), 2);
    assert_eq!(history.value, pages[11..]);
    let inbox = d
        .read(|r| r.session_inbox(1, 4096, 12, 1))
        .await
        .unwrap()
        .value;
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0].seq, 13);
    assert_eq!(inbox[0].fact.deliveries, pages[12].fact.deliveries[4095..]);
    assert!(d
        .read(|r| r.session_inbox(8, 4096, 0, 10))
        .await
        .unwrap()
        .value
        .is_empty());
    assert!(d
        .read(|r| r.session_history(1, 8, 0, 10))
        .await
        .unwrap()
        .value
        .is_empty());
    assert_eq!(
        d.read(|r| r.session_original(1, 4, "measure-4096"))
            .await
            .unwrap()
            .value
            .as_ref(),
        pages.last()
    );
    assert_eq!(
        d.write(|tx| tx.append_session_facts(&[immediate("next", 1)]))
            .await
            .unwrap()
            .value,
        vec![15]
    );
    d.close();
}

#[tokio::test]
async fn admission_and_attempt_share_one_insert_unknown_survives_restart_without_new_attempt() {
    let path = db("session-phases");
    let d = open(&path);
    let initial = d
        .write(|tx| tx.append_session_facts(&start("replace")))
        .await
        .unwrap();
    assert_eq!(initial.value, vec![1, 2]);
    assert_eq!(initial.cost.data_statements(), 1);
    assert_eq!(
        d.read(|r| r.session_result(1, 4, "replace"))
            .await
            .unwrap()
            .value
            .unwrap()
            .fact
            .phase,
        Phase::Attempt { original_seq: 1 }
    );
    let unknown = || {
        fact(
            Phase::Unknown {
                original_seq: 1,
                attempt_seq: 2,
            },
            6,
            1,
        )
    };
    d.write(move |tx| tx.append_session_facts(&[unknown()]))
        .await
        .unwrap();
    d.close();
    let d = open(&path);
    assert_eq!(
        d.read(|r| r.session_result(1, 4, "replace"))
            .await
            .unwrap()
            .value
            .unwrap()
            .fact,
        unknown()
    );
    reject(&d, vec![unknown()]).await;
    reject(&d, vec![fact(Phase::Attempt { original_seq: 1 }, 4, 0)]).await;
    reject(&d, vec![fact(Phase::Final { original_seq: 1 }, 3, 0)]).await;
    let settle = || {
        fact(
            Phase::Settlement {
                original_seq: 1,
                attempt_seq: 2,
                terminal: false,
            },
            5,
            0,
        )
    };
    let end = || fact(Phase::Final { original_seq: 1 }, 3, 3);
    let answer = d
        .write(move |tx| tx.append_session_facts(&[settle(), end()]))
        .await
        .unwrap();
    assert_eq!(answer.value, vec![4, 5]);
    assert_eq!(answer.cost.data_statements(), 2);
    reject(&d, vec![settle()]).await;
    reject(&d, vec![end()]).await;
    reject(&d, vec![fact(Phase::Observation { original_seq: 1 }, 7, 0)]).await;
    reject(&d, start("replace")).await;
    d.close();
    let d = open(&path);
    assert_eq!(
        d.read(|r| r.session_original(1, 4, "replace"))
            .await
            .unwrap()
            .value
            .unwrap()
            .fact,
        start("replace")[0]
    );
    assert_eq!(
        d.read(|r| r.session_result(1, 4, "replace"))
            .await
            .unwrap()
            .value
            .unwrap()
            .fact,
        end()
    );
    assert_eq!(
        d.read(|r| r.session_recovery(3, 10))
            .await
            .unwrap()
            .value
            .len(),
        2
    );
    d.close();
}

#[tokio::test]
async fn refuse_crossed_scope_foreign_attempt_and_malformed_groups_even_when_error_is_ignored() {
    let d = open(&db("scope"));
    let mut foreign = start("other");
    foreign[1].actor_k = 8;
    reject(&d, foreign).await;
    let mut forward = start("forward");
    forward.reverse();
    reject(&d, forward).await;
    let mut guessed = start("guess");
    guessed[1].phase = Phase::Attempt { original_seq: 1 };
    reject(&d, guessed).await;
    let mut same = start("same");
    same[0].tenant_k = 8;
    same[1].tenant_k = 8;
    d.write(move |tx| tx.append_session_facts(&same))
        .await
        .unwrap();
    d.write(|tx| tx.append_session_facts(&start("same")))
        .await
        .unwrap();
    for key in 0..6 {
        let mut wrong = fact(
            Phase::Settlement {
                original_seq: 3,
                attempt_seq: 4,
                terminal: true,
            },
            5,
            0,
        );
        match key {
            0 => wrong.actor_k = 7,
            1 => wrong.tenant_k = 8,
            2 => wrong.conversation_k = Some(8),
            3 => wrong.session_k = Some(8),
            4 => wrong.subject_k = 9,
            _ => {
                wrong.phase = Phase::Settlement {
                    original_seq: 1,
                    attempt_seq: 4,
                    terminal: true,
                }
            }
        }
        reject(&d, vec![immediate("partial", 1), wrong]).await;
    }
    let wrong = fact(
        Phase::Settlement {
            original_seq: 1,
            attempt_seq: 4,
            terminal: true,
        },
        5,
        0,
    );
    assert!(d
        .write(move |tx| {
            tx.append_session_facts(&[immediate("poison", 1)])?;
            let _ = tx.append_session_facts(&[wrong]);
            Ok(())
        })
        .await
        .is_err());
    assert!(d
        .read(|r| r.session_result(1, 4, "partial"))
        .await
        .unwrap()
        .value
        .is_none());
    assert!(d
        .read(|r| r.session_result(1, 4, "poison"))
        .await
        .unwrap()
        .value
        .is_none());
    assert!(d
        .read(|r| r.session_result(1, 7, "same"))
        .await
        .unwrap()
        .value
        .is_none());
    assert_eq!(
        d.read(|r| r.session_original(8, 4, "same"))
            .await
            .unwrap()
            .value
            .unwrap()
            .seq,
        1
    );
    assert_eq!(
        d.read(|r| r.session_original(1, 4, "same"))
            .await
            .unwrap()
            .value
            .unwrap()
            .seq,
        3
    );
    let result = d
        .write(|tx| {
            tx.append_session_facts(&[fact(
                Phase::Settlement {
                    original_seq: 3,
                    attempt_seq: 4,
                    terminal: true,
                },
                5,
                1,
            )])
        })
        .await
        .unwrap();
    assert_eq!(result.value, vec![5]);
    d.close();
}

#[tokio::test]
async fn bounded_batches_and_savepoint_rollback_reuse_only_unpublished_sequences() {
    let d = open(&db("bounded-journal"));
    reject(&d, vec![]).await;
    reject(&d, vec![immediate("", 1)]).await;
    reject(&d, vec![immediate("full", MAX_DELIVERIES + 1)]).await;
    reject(
        &d,
        vec![immediate("full", MAX_DELIVERIES), immediate("extra", 1)],
    )
    .await;
    reject(&d, vec![immediate("over", 0); MAX_FACTS + 1]).await;
    let mut duplicate = immediate("duplicate", 2);
    duplicate.deliveries[1].recipient_k = 1;
    reject(&d, vec![duplicate]).await;
    let mut zero = immediate("zero", 1);
    zero.deliveries[0].membership_epoch = Some(0);
    reject(&d, vec![zero]).await;
    let (release, blocker) = running_blocker(&d);
    let first = d
        .try_write(|tx| tx.append_session_facts(&[immediate("first", 2)]))
        .unwrap();
    let failed = d
        .try_write(|tx| tx.append_session_facts(&[immediate("second", 1), immediate("first", 1)]))
        .unwrap();
    let second = d
        .try_write(|tx| tx.append_session_facts(&[immediate("second", 3)]))
        .unwrap();
    release.send(()).unwrap();
    blocker.wait().await.unwrap();
    assert_eq!(first.wait().await.unwrap().value, vec![1]);
    assert!(matches!(failed.wait().await, Err(Error::Conflict(_))));
    assert_eq!(second.wait().await.unwrap().value, vec![2]);
    assert!(d
        .write(|tx| {
            tx.append_session_facts(&[immediate("third", 1)])?;
            tx.fault_abort_transaction();
            Ok(())
        })
        .await
        .is_err());
    assert_eq!(
        d.write(|tx| tx.append_session_facts(&[immediate("third", 1)]))
            .await
            .unwrap()
            .value,
        vec![3]
    );
    assert!(d.read(|r| r.session_recovery(0, 0)).await.is_err());
    assert!(d.read(|r| r.session_recovery(-1, 1)).await.is_err());
    let pages = d
        .read(|r| r.session_recovery(0, MAX_FACTS))
        .await
        .unwrap()
        .value;
    assert_eq!(
        pages
            .iter()
            .map(|e| e.fact.deliveries.len())
            .collect::<Vec<_>>(),
        vec![2, 3, 1]
    );
    d.close();
}

#[tokio::test]
async fn observed_guard_rejection_rolls_back_both_writes_and_does_not_spend_a_sequence() {
    let d = open(&db("session-observed"));
    let (release, blocker) = running_blocker(&d);
    let (answer, rejected) = tokio::sync::oneshot::channel();
    let (complete, accepted) = tokio::sync::oneshot::channel();
    let live = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let checked = live.clone();
    d.try_write_observed(
        move |tx| {
            let issued = tx.append_session_facts(&[immediate("guarded", 3)])?;
            if !checked.load(std::sync::atomic::Ordering::Acquire) {
                return Err(Error::Forbidden("withdrawn before commit"));
            }
            Ok(issued)
        },
        move |result| {
            let _ = answer.send(result);
        },
    )
    .unwrap();
    d.try_write_observed(
        |tx| tx.append_session_facts(&[immediate("accepted", 1)]),
        move |result| {
            let _ = complete.send(result);
        },
    )
    .unwrap();
    live.store(false, std::sync::atomic::Ordering::Release);
    release.send(()).unwrap();
    blocker.wait().await.unwrap();
    assert!(matches!(
        rejected.await.unwrap(),
        Err(Error::Forbidden("withdrawn before commit"))
    ));
    assert_eq!(accepted.await.unwrap().unwrap().value, vec![1]);
    assert!(d
        .read(|r| r.session_original(1, 4, "guarded"))
        .await
        .unwrap()
        .value
        .is_none());
    assert!(matches!(
        d.write(|tx| {
            tx.append_session_facts(&[immediate("batch1", 1)])?;
            let _ = tx.append_session_facts(&[immediate("batch2", 1)]);
            Ok(())
        })
        .await,
        Err(Error::Conflict("one Session journal batch per job"))
    ));
    let pages = d.read(|r| r.session_recovery(0, 10)).await.unwrap().value;
    assert_eq!(
        pages,
        vec![Entry {
            seq: 1,
            fact: immediate("accepted", 1)
        }]
    );
    d.close();
}

#[tokio::test]
async fn final_group_guard_prevents_a_later_job_from_committing_a_withdrawn_fact() {
    use std::sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    };
    let d = open(&db("session-guard-group"));
    for revoke in [true, false] {
        let checks = Arc::new(AtomicUsize::new(0));
        let valid = Arc::new(AtomicBool::new(true));
        let observed = checks.clone();
        let witness = valid.clone();
        let (release, blocker) = running_blocker(&d);
        let first = d
            .try_write(move |tx| {
                let seq = tx.append_session_facts(&[immediate("first", 3)])?;
                tx.guard_session_commit(move || {
                    observed.fetch_add(1, Ordering::AcqRel);
                    witness.load(Ordering::Acquire)
                })?;
                Ok(seq)
            })
            .unwrap();
        let second = d
            .try_write(move |tx| {
                let seq = tx.append_session_facts(&[immediate("second", 1)])?;
                valid.store(!revoke, Ordering::Release);
                Ok(seq)
            })
            .unwrap();
        release.send(()).unwrap();
        blocker.wait().await.unwrap();
        let (first, second) = (first.wait().await, second.wait().await);
        assert_eq!(checks.load(Ordering::Acquire), 1);
        if revoke {
            assert!(matches!(first, Err(Error::Forbidden(_))));
            assert!(matches!(second, Err(Error::Busy)));
            assert!(d
                .read(|r| r.session_recovery(0, 10))
                .await
                .unwrap()
                .value
                .is_empty());
        } else {
            let (first, second) = (first.unwrap(), second.unwrap());
            assert_eq!((first.group, second.group), (2, 2));
            assert_eq!((first.value, second.value), (vec![1], vec![2]));
            assert_eq!(first.cost.data_statements(), 2);
            assert_eq!(second.cost.data_statements(), 2);
        }
    }
    assert!(matches!(
        d.write(|tx| {
            tx.append_session_facts(&[immediate("duplicate-guard", 1)])?;
            tx.guard_session_commit(|| true)?;
            let _ = tx.guard_session_commit(|| true);
            Ok(())
        })
        .await,
        Err(Error::Conflict(_))
    ));
    d.close();
}

#[tokio::test]
async fn a_later_guard_denial_rolls_back_earlier_approvals_and_skips_remaining_checks() {
    let d = open(&db("session-guard-order"));
    let (release, blocker) = running_blocker(&d);
    let (observed, checks) = std::sync::mpsc::channel();
    let pending = ["allowed", "denied", "skipped"].map(|id| {
        let observed = observed.clone();
        d.try_write(move |tx| {
            tx.append_session_facts(&[immediate(id, 1)])?;
            tx.guard_session_commit(move || {
                observed.send(id).unwrap();
                id != "denied"
            })
        })
        .unwrap()
    });
    drop(observed);
    release.send(()).unwrap();
    blocker.wait().await.unwrap();
    let [allowed, denied, skipped] = pending;
    assert!(matches!(allowed.wait().await, Err(Error::Busy)));
    assert!(matches!(denied.wait().await, Err(Error::Forbidden(_))));
    assert!(matches!(skipped.wait().await, Err(Error::Busy)));
    assert_eq!(checks.try_iter().collect::<Vec<_>>(), ["allowed", "denied"]);
    assert!(d
        .read(|r| r.session_recovery(0, 10))
        .await
        .unwrap()
        .value
        .is_empty());
    d.close();
}

#[tokio::test]
async fn corrupted_phase_never_appears_as_an_authorized_result_or_an_empty_recovery() {
    for (name, damage) in [
        (
            "crossed-actor",
            "UPDATE durable_journal_facts SET actor_k=99 WHERE seq=2",
        ),
        (
            "crossed-room",
            "UPDATE durable_journal_facts SET conversation_k=99 WHERE seq=2",
        ),
        (
            "crossed-tenant",
            "UPDATE durable_journal_facts SET tenant_k=99 WHERE seq=2",
        ),
        (
            "foreign-format",
            "UPDATE durable_journal_facts SET format_version=99 WHERE seq=2",
        ),
        (
            "torn-attempt",
            "UPDATE durable_journal_facts SET attempt_seq=NULL WHERE seq=2",
        ),
    ] {
        let path = db(name);
        let d = open(&path);
        d.write(|tx| tx.append_session_facts(&start("test")))
            .await
            .unwrap();
        // A reader already serving this file must reject the damaged stream.
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch(damage)
            .unwrap();

        assert!(matches!(
            d.read(|r| r.session_recovery(0, 10)).await,
            Err(Error::Storage)
        ));
        assert!(matches!(
            d.read(|r| r.session_result(1, 4, "test")).await,
            Err(Error::Storage)
        ));
        d.close();
        // A fresh owner now verifies every link before it can serve any read.
        assert!(matches!(
            Durable::open(&path, metered()),
            Err(Error::Storage)
        ));
    }
}

#[tokio::test]
async fn a_torn_terminal_cannot_hide_an_unresolved_sibling_attempt() {
    let path = db("sibling-attempt");
    let d = open(&path);
    let mut issued = start("effects");
    let mut sibling = issued[1].clone();
    sibling.subject_k = 8;
    issued.push(sibling);
    d.write(move |tx| tx.append_session_facts(&issued))
        .await
        .unwrap();
    reject(
        &d,
        vec![fact(
            Phase::Settlement {
                original_seq: 1,
                attempt_seq: 2,
                terminal: true,
            },
            5,
            1,
        )],
    )
    .await;
    d.write(|tx| {
        tx.append_session_facts(&[fact(
            Phase::Settlement {
                original_seq: 1,
                attempt_seq: 2,
                terminal: false,
            },
            5,
            1,
        )])
    })
    .await
    .unwrap();
    // A reader already serving this file must reject the damaged stream.
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE durable_journal_facts SET terminal=1 WHERE seq=4",
            [],
        )
        .unwrap();

    assert!(matches!(
        d.read(|r| r.session_result(1, 4, "effects")).await,
        Err(Error::Storage)
    ));
    assert!(matches!(
        d.read(|r| r.session_recovery(3, 1)).await,
        Err(Error::Storage)
    ));
    d.close();
    // A fresh owner now verifies every link before it can serve any read.
    assert!(matches!(
        Durable::open(&path, metered()),
        Err(Error::Storage)
    ));
}

#[tokio::test]
async fn activating_one_subject_uses_its_full_namespace_and_exclusive_cursor() {
    let path = db("journal-subject");
    let d = open(&path);
    let mut batch = vec![
        immediate("first", 1),
        immediate("other-tenant", 0),
        immediate("other-kind", 0),
        immediate("other-subject", 0),
        immediate("next", 3),
    ];
    batch[1].tenant_k = 2;
    batch[2].subject_kind = 8;
    batch[3].subject_k = 9;
    let first = Entry {
        seq: 1,
        fact: batch[0].clone(),
    };
    let next = Entry {
        seq: 5,
        fact: batch[4].clone(),
    };
    d.write(move |tx| tx.append_session_facts(&batch))
        .await
        .unwrap();
    d.close();
    let d = open(&path);
    let head = d.read(|r| r.session_subject(1, 7, 3, 0, 1)).await.unwrap();
    assert_eq!(head.cost.data_statements(), 2);
    assert_eq!(head.value, [first]);
    let tail = d
        .read(|r| r.session_subject(1, 7, 3, 1, MAX_FACTS))
        .await
        .unwrap();
    assert_eq!(tail.value, [next]);
    let empty = d.read(|r| r.session_subject(1, 7, 3, 5, 1)).await.unwrap();
    assert!(empty.value.is_empty());
    assert_eq!(empty.cost.data_statements(), 1);
    for (t, k, s, cursor, size) in [
        (0, 7, 3, 0, 1),
        (1, -1, 3, 0, 1),
        (1, 7, 0, 0, 1),
        (1, 7, 3, -1, 1),
        (1, 7, 3, 0, 0),
        (1, 7, 3, 0, MAX_FACTS + 1),
    ] {
        assert!(matches!(
            d.read(move |r| r.session_subject(t, k, s, cursor, size))
                .await,
            Err(Error::Invalid(_))
        ));
    }
    d.close();
}

/// A dense Session sequence alone is not an installation position. Use a
/// second writer to exercise gaps left by conflict, retention and rollback.
#[tokio::test]
async fn installation_order_survives_clock_reversal_gaps_pruning_and_reopen() {
    let path = db("installation-order");
    let ordinary = rusqlite::Connection::open(&path).unwrap();
    ordinary
        .execute_batch(
            "CREATE TABLE journal(sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                              id TEXT NOT NULL UNIQUE, observed_at INTEGER NOT NULL);
         INSERT INTO journal(id, observed_at) VALUES('first',1700000000);",
        )
        .unwrap();
    let d = open(&path);
    let initial = d
        .write(|tx| {
            let equal = immediate("tie", 1);
            let mut earlier = immediate("clock-displaced", 1);
            earlier.occurred_ms -= 86_400_000;
            tx.append_session_facts(&[equal, earlier])
        })
        .await
        .unwrap();
    assert_eq!(initial.value, [1, 2]);
    assert_eq!(initial.cost.data_statements(), 2);
    assert_eq!(initial.cost.control_statements, 2);
    assert!(initial.cost.vm_steps > 0);
    ordinary.execute_batch(
        "INSERT INTO journal(id, observed_at) VALUES('first',1700000000) ON CONFLICT(id) DO NOTHING;
         INSERT INTO journal(id, observed_at) VALUES('middle',1690000000);
         BEGIN IMMEDIATE;
         INSERT INTO journal(id, observed_at) VALUES('never-committed',1690000000);
         ROLLBACK;"
    ).unwrap();
    let rolled = d
        .write(|tx| {
            tx.append_session_facts(&[immediate("rollback", 1)])?;
            Err::<(), _>(Error::Conflict("force rollback"))
        })
        .await;
    assert!(matches!(rolled, Err(Error::Conflict("force rollback"))));
    let last = d
        .write(|tx| tx.append_session_facts(&[immediate("last", 0)]))
        .await
        .unwrap();
    assert_eq!(last.value, [3]);
    assert_eq!(last.cost.data_statements(), 1);
    d.close();
    // A retained Session row must not move when the ordinary rows retire.
    ordinary.execute("DELETE FROM journal", []).unwrap();
    let d = open(&path);
    let reopened = d
        .write(|tx| tx.append_session_facts(&[immediate("restart", 2)]))
        .await
        .unwrap();
    assert_eq!(reopened.value, [4]);
    assert_eq!(reopened.cost.data_statements(), 2);
    let positions: Vec<(i64, i64)> = ordinary
        .prepare(
            "SELECT ordinary_anchor,seq+ordinary_anchor FROM durable_journal_facts ORDER BY seq",
        )
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    // Slot 4 belongs to an ignored insert, slot 5 to the middle message.
    assert_eq!(positions, [(1, 2), (1, 3), (3, 6), (3, 7)]);
    assert_eq!(
        d.read(|r| r.session_recovery(0, 8))
            .await
            .unwrap()
            .value
            .len(),
        4
    );
    d.close();
}

#[tokio::test]
async fn installation_order_upgrade_keeps_old_facts_and_places_new_ones_after_the_snapshot() {
    let path = db("installation-order-upgrade");
    let d = open(&path);
    let original = immediate("older", 1);
    let copy = original.clone();
    d.write(move |tx| tx.append_session_facts(&[copy]))
        .await
        .unwrap();
    d.close();
    let c = rusqlite::Connection::open(&path).unwrap();
    fixture_before_installation_order(&c);
    c.execute_batch(
        "CREATE TABLE journal(sequence INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT);
         INSERT INTO journal(id) VALUES('prior'),('snapshot');",
    )
    .unwrap();
    let d = open(&path);
    let recovered = d.read(|r| r.session_recovery(0, 8)).await.unwrap();
    assert_eq!(
        recovered.value,
        vec![Entry {
            seq: 1,
            fact: original
        }]
    );
    d.write(|tx| tx.append_session_facts(&[immediate("next", 1)]))
        .await
        .unwrap();
    assert_eq!(
        c.query_row(
            "SELECT seq+ordinary_anchor FROM durable_journal_facts WHERE mutation_id='next'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        4
    );
    assert_no_legacy_purges(&path);
    d.close();
}
