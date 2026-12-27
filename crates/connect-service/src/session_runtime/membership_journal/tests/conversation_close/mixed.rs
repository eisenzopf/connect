//! The installed scanner verifies the sealed directory at the original cut.
use super::*;
use close_journal::{Cut, Ordered};
use connect_protocol::events::{JournalData, SessionJoinedParticipant, SessionParticipantJoined};
use connect_session_runtime::membership::close::Ticket;

const AT: i64 = 1_765_432_100_050;
// The installed owner derives a 63-bit Session address. This one and its
// predecessor would alias if the journal passed either through f64.
const SECOND: i64 = (1 << 53) + 1;

fn historical(cut: Cut, directory: &Directory) -> Result<(), Refusal> {
    assert_eq!(
        (cut.tenant_k, cut.conversation_k, cut.sequence, cut.revision),
        (9, 11, 6, 0)
    );
    assert_eq!(directory.member("id1")?, &member(1));
    assert_eq!(directory.member("pid2")?, &member(2));
    assert_eq!(directory.owner_identity.as_str(), "id1");
    assert_eq!(directory.tenant_name(), "tenant");
    assert!(directory.provisioning.is_none());
    assert!(directory.history.is_empty());
    assert!(directory.display_names.is_empty());
    Ok(())
}

fn appearance(w: &Writer) -> delivery::Published {
    let actor = member(1);
    let event = JournalData::SessionParticipantJoined(SessionParticipantJoined {
        fact_id: "first-appearance".into(),
        session: w.views.session("call").unwrap(),
        membership_epoch: actor.epoch,
        participant: SessionJoinedParticipant {
            participant_id: actor.participant.clone(),
            identity_id: actor.identity.clone(),
            kind: actor.kind.clone(),
            role: actor.role.clone(),
            display_name: "Caller".into(),
            joined_at: AT / 1000,
        },
        via_connection: "device".into(),
    });
    serde_json::from_value(json!({
        "members": [actor], "terminal": false, "data": event,
    }))
    .unwrap()
}

fn joined(w: &Writer) -> Fact {
    appearance(w).seal([9, 11, 101], 1, AT).unwrap()
}

fn assert_paired_departure(left: &Entry, end: &Entry) {
    assert_eq!((left.seq, end.seq), (8, 9));
    assert_eq!(left.fact.subject_kind, delivery::SUBJECT_LIFECYCLE);
    assert_eq!(end.fact.subject_kind, SUBJECT_SESSION);
    assert_eq!(end.fact.session_k, Some(101));
    let published = delivery::Published::checked(&left.fact, [9, 11, 101], "call", "room").unwrap();
    let JournalData::SessionParticipantLeft(departure) = published.data else {
        panic!("the original appearance did not leave before End")
    };
    assert_eq!(departure.participant_id, "pid1");
    assert_eq!(departure.membership_epoch, 1);
    assert_eq!(departure.reason, "all-connections-ended");
    assert_eq!(left.fact.deliveries, end.fact.deliveries);
    let child: Body = serde_json::from_slice(&end.fact.body).unwrap();
    assert!(child.terminal && matches!(child.request.action, Action::End { .. }));
    assert_eq!(child.request.operation_id, "end-call");
}

async fn append(w: &Writer, fact: Fact) -> i64 {
    w.journal
        .write(move |tx| tx.append_session_facts(&[fact]))
        .await
        .unwrap()
        .value[0]
}

async fn reopen(path: &std::path::Path) -> (Writer, Ordered) {
    let mut w = writer(path);
    assert!(
        Catalog::load_installed(&w.journal, 3)
            .await
            .unwrap()
            .has_closes
    );
    let (catalog, mut index) = Catalog::load_registered(&w.journal, 3).await.unwrap();
    w.catalog = Arc::new(catalog);
    w.views.seed(&w.catalog);
    let directory = room();
    for (sid, key) in [("call", 101), ("second", SECOND)] {
        index
            .recover_session(
                &w,
                directory.clone(),
                SessionId::new(sid).unwrap(),
                key,
                || true,
            )
            .await
            .unwrap();
    }
    (w, index)
}

async fn reserve(path: &std::path::Path) -> (Writer, Arc<Directory>, Ticket, Vec<Child>) {
    let w = writer(path);
    w.delivery.prepare();
    let mut d = room();
    Arc::get_mut(&mut d)
        .unwrap()
        .display_names
        .insert("pid1".into(), "Caller".into());
    let mut children = Vec::new();
    for (sid, key) in [("call", 101), ("second", SECOND)] {
        for (actor, initial, mut request) in [
            (1, true, req(&format!("open-{sid}"), None, invite(&["id2"]))),
            (2, false, req(&format!("accept-{sid}"), Some(0), accept())),
        ] {
            request.session_id = sid.into();
            let mut proof = admission(&d, actor, initial);
            proof.session_k = key;
            w.execute(proof, request, || true, |_, _| {}).await.unwrap();
        }
        children.push(Child {
            session: SessionId::new(sid).unwrap(),
            generation: key as u64,
            operation: OriginalId::new(format!("end-{sid}")).unwrap(),
        });
    }
    // Publish the fifth row through the lifecycle owner. A direct
    // journal append would leave the warm owner unaware of this join.
    w.append_observations(&d, slot(&w), 0, 1, AT, vec![appearance(&w)])
        .await
        .unwrap();
    let observed = w
        .journal
        .read(|r| r.session_recovery(4, 2))
        .await
        .unwrap()
        .value;
    assert_eq!(
        observed,
        vec![Entry {
            seq: 5,
            fact: joined(&w)
        }]
    );
    let roster = w.directory_sessions(&d).unwrap();
    let checkpoint = Checkpoint {
        subject: subject(),
        journal: &w.journal,
        original: &d,
        owned: &roster,
    };
    let scope = checkpoint.scope("id1", "close-two", &options()).unwrap();
    let Close::Reserve(ticket) = d
        .owner
        .lock()
        .unwrap()
        .start_close(scope, Some(0), true, children.clone(), 3)
        .unwrap()
    else {
        panic!("missing reservation")
    };
    let reservation = checkpoint.first(&ticket, options(), AT).unwrap();
    let sequence = append(&w, reservation).await;
    assert_eq!(sequence, 6);
    d.owner
        .lock()
        .unwrap()
        .observe_close(&ticket, Observation::Admitted(sequence))
        .unwrap();
    (w, d, ticket, children)
}

#[tokio::test]
async fn startup_requires_history_even_when_the_children_are_still_active() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("pending.sqlite");
    let (w, _, _, _) = reserve(&path).await;
    assert!(matches!(
        Catalog::load_installed(&w.journal, 2).await,
        Err(Storage::Invalid("Conversation close capacity"))
    ));
    let (_, missing) = Catalog::load_registered(&w.journal, 3).await.unwrap();
    assert!(matches!(
        missing.restore(historical, AT).await,
        Err(Refusal::Unavailable)
    ));
    drop(w);
    let (_cold, index) = reopen(&path).await;
    let active = index.restore(historical, AT).await.unwrap().pop().unwrap();
    let Recovery::Reconcile(pending) = active.recovery else {
        panic!("a missing join must keep the original pending");
    };
    assert_eq!(pending.plan().children[1].generation, SECOND as u64);
    assert!(active.directory.owner.lock().unwrap().is_fenced());
    assert!(active.finalize.is_none());
}

#[tokio::test]
async fn only_the_unissued_child_resumes_after_a_partial_close() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("resume-partial.sqlite");
    let (w, d, ticket, children) = reserve(&path).await;
    // The prior process ended the second child. Its slot is no longer
    // needed to complete, nor may replay select it for another end.
    let mut proof = admission(&d, 1, false);
    proof.session_k = SECOND;
    proof.closing = Some(ticket);
    proof.record_retention = Some(Default::default());
    let mut request = end();
    request.session_id = "second".into();
    request.operation_id = children[1].operation.as_str().into();
    assert!(matches!(
        w.execute(proof, request, || true, |_, _| {}).await,
        Ok(Outcome::Applied { seq: 7, .. })
    ));
    drop(w);
    let (cold, index) = reopen(&path).await;
    let restored = index.restore(historical, AT).await.unwrap().pop().unwrap();
    let dir = cold.delivery.directory("call").unwrap();
    cold.host
        .closes
        .write()
        .unwrap()
        .insert("room".into(), restored.record().unwrap());
    let retry = || {
        let mut retry = command(&dir);
        retry.operation = "close-two".into();
        retry
    };
    assert!(matches!(
        cold.close_explicit(retry()).await,
        Ok(Close::Pending)
    ));
    let mut stale = retry();
    stale.epoch += 1;
    assert!(matches!(
        cold.resume_standalone(stale).await,
        Err(Refusal::Forbidden)
    ));
    let mut revoked = retry();
    let calls = AtomicUsize::new(0);
    revoked.current = Arc::new(move || calls.fetch_add(1, Ordering::SeqCst) == 0);
    assert!(matches!(
        cold.resume_standalone(revoked).await,
        Err(Refusal::Forbidden)
    ));
    assert!(cold
        .journal
        .read(|r| r.session_recovery(7, 1))
        .await
        .unwrap()
        .value
        .is_empty());
    assert!(matches!(
        cold.resume_standalone(retry()).await,
        Ok(Close::Closed {
            sequence: 10,
            revision: 1
        })
    ));
    let rows = cold
        .journal
        .read(|r| r.session_recovery(7, 4))
        .await
        .unwrap()
        .value;
    assert_eq!(rows.len(), 3);
    assert_paired_departure(&rows[0], &rows[1]);
    assert_eq!(rows[2].fact.subject_kind, SUBJECT_CONVERSATION_CLOSE);
    let body: serde_json::Value = serde_json::from_slice(&rows[2].fact.body).unwrap();
    assert_eq!(body["joined"], json!([7, 9]));
    drop(cold);
    let (_cold, index) = reopen(&path).await;
    let closed = index.restore(historical, AT).await.unwrap().pop().unwrap();
    assert!(matches!(
        closed.recovery,
        Recovery::Closed {
            sequence: 10,
            revision: 1
        }
    ));
}

#[tokio::test]
async fn a_private_end_attempt_is_never_treated_as_an_unissued_child() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("attempt-pending.sqlite");
    let (w, d, ticket, children) = reserve(&path).await;
    let mut proof = admission(&d, 1, false);
    proof.closing = Some(ticket);
    proof.record_retention = Some(Default::default());
    let mut request = end();
    request.operation_id = children[0].operation.as_str().into();
    let Stage::Append(_, stamp, fact, _, _) = w
        .turn()
        .stage(&w.runtime, proof, request, Some(&w))
        .unwrap()
    else {
        panic!("missing staged end")
    };
    end_attempt::issue(
        &w.journal,
        &fact,
        &stamp,
        w.clock,
        end_attempt::Release::Legs(vec![end_attempt::Leg {
            owner: "sip".into(),
            id: "leg-1".into(),
        }]),
        || true,
    )
    .await
    .unwrap();
    drop(w);
    for _ in 0..2 {
        let (cold, index) = reopen(&path).await;
        let restored = index.restore(historical, AT).await.unwrap().pop().unwrap();
        assert!(matches!(restored.recovery, Recovery::Reconcile(_)));
        let dir = cold.delivery.directory("call").unwrap();
        cold.host
            .closes
            .write()
            .unwrap()
            .insert("room".into(), restored.record().unwrap());
        let mut retry = command(&dir);
        retry.operation = "close-two".into();
        assert!(matches!(
            cold.resume_standalone(retry).await,
            Err(Refusal::Unavailable)
        ));
        assert!(cold
            .journal
            .read(|r| r.session_recovery(8, 1))
            .await
            .unwrap()
            .value
            .is_empty());
    }
}

#[tokio::test]
async fn ordered_close_requires_two_verified_ends_and_the_original_directory() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("mixed.sqlite");
    let (w, d, ticket, children) = reserve(&path).await;
    // Release in the opposite order from hydration. Only journal order is
    // admissible in the final receipt, even when subjects are read separately.
    let mut ends = Vec::new();
    for child in children.iter().rev() {
        let mut proof = admission(&d, 1, false);
        proof.session_k = child.generation as i64;
        proof.closing = Some(ticket.clone());
        proof.record_retention = Some(Default::default());
        let mut request = end();
        request.session_id = child.session.as_str().into();
        request.operation_id = child.operation.as_str().into();
        let Outcome::Applied { seq, .. } =
            w.execute(proof, request, || true, |_, _| {}).await.unwrap()
        else {
            panic!("missing child release")
        };
        ends.push(seq);
        d.owner
            .lock()
            .unwrap()
            .observe_close(
                &ticket,
                Observation::Joined {
                    child: child.clone(),
                    release_sequence: seq,
                },
            )
            .unwrap();
    }
    // Keep both release IDs and the exact number of children. Swapping
    // their generations must not create authority to finalize this close.
    let rows = w
        .journal
        .read(|r| r.session_recovery(5, 5))
        .await
        .unwrap()
        .value;
    assert_eq!(rows.len(), 4);
    assert_paired_departure(&rows[2], &rows[3]);
    assert_eq!(ends, vec![7, 9]);
    let releases = [rows[1].clone(), rows[3].clone()];
    let mut crossed = rows[0].clone();
    let mut body: serde_json::Value = serde_json::from_slice(&crossed.fact.body).unwrap();
    assert_eq!(body["children"][1][1], json!(SECOND));
    let left = body["children"][0][1].clone();
    let right = body["children"][1][1].clone();
    assert_ne!(left, right);
    body["children"][0][1] = right;
    body["children"][1][1] = left;
    crossed.fact.body = serde_json::to_vec(&body).unwrap();
    let original = room();
    let roster = children
        .iter()
        .map(|c| (c.session.clone(), c.generation as i64))
        .collect::<Vec<_>>();
    let checkpoint = Checkpoint {
        subject: subject(),
        journal: &w.journal,
        original: &original,
        owned: &roster,
    };
    {
        let mut directory = original.owner.lock().unwrap();
        assert!(checkpoint
            .restore(&mut directory, &crossed, &releases, None, 3, AT)
            .is_err());
        assert!(!directory.is_fenced());
    }
    drop(w);
    let (cold, index) = reopen(&path).await;
    assert!(matches!(
        index.restore(|_, _| Err(Refusal::StaleEpoch), AT).await,
        Err(Refusal::StaleEpoch)
    ));
    drop(cold);
    let (cold, index) = reopen(&path).await;
    let mut groups = index.restore(historical, AT).await.unwrap();
    assert_eq!(groups.len(), 1);
    let staged = groups.pop().unwrap();
    assert!(matches!(staged.recovery, Recovery::Finalize(_)));
    assert!(staged.directory.owner.lock().unwrap().is_fenced());
    let final_fact = staged.finalize.as_ref().unwrap();
    let body: serde_json::Value = serde_json::from_slice(&final_fact.body).unwrap();
    assert_eq!(body["joined"], json!(ends));
    assert_eq!(final_fact.deliveries.len(), 4);
    let dir = room();
    cold.host
        .closes
        .write()
        .unwrap()
        .insert(dir.conversation.as_str().into(), staged.record().unwrap());
    let retry = || {
        let mut cmd = command(&dir);
        cmd.operation = "close-two".into();
        cmd
    };
    let mut unauthorized = retry();
    unauthorized.current = Arc::new(|| false);
    assert!(matches!(
        cold.close_explicit(unauthorized).await,
        Err(Refusal::Forbidden)
    ));
    let mut crossed = retry();
    crossed.options.reason = Some("different".into());
    assert!(matches!(
        cold.close_explicit(crossed).await,
        Err(Refusal::Conflict)
    ));
    let mut expired = retry();
    let guards = AtomicUsize::new(0);
    expired.current = Arc::new(move || guards.fetch_add(1, Ordering::SeqCst) == 0);
    assert!(matches!(
        cold.close_explicit(expired).await,
        Err(Refusal::Forbidden)
    ));
    assert!(cold
        .journal
        .read(|r| r.session_recovery(9, 1))
        .await
        .unwrap()
        .value
        .is_empty());
    let Close::Closed {
        sequence: terminal, ..
    } = cold.close_explicit(retry()).await.unwrap()
    else {
        panic!("verified release proof did not settle")
    };
    assert!(
        matches!(cold.close_explicit(retry()).await,Ok(Close::Closed{sequence,..}) if sequence==terminal)
    );
    drop(cold);
    let (_writer, index) = reopen(&path).await;
    let restored = index.restore(historical, AT).await.unwrap().pop().unwrap();
    assert!(
        matches!(restored.recovery, Recovery::Closed { revision: 1, sequence } if sequence == terminal)
    );
    assert!(restored.finalize.is_none());
}

#[tokio::test]
async fn startup_without_close_history_needs_no_close_reservations() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("ordinary.sqlite"));
    assert_eq!(
        Catalog::load_installed(&w.journal, 0).await.unwrap(),
        Catalog::default()
    );
    first(&w, &room()).await;
    let catalog = Catalog::load_installed(&w.journal, 0).await.unwrap();
    assert_ne!(catalog, Catalog::default());
}

#[tokio::test]
async fn registration_never_accepts_an_unrecognized_or_crossed_subject() {
    assert_eq!(SUBJECT_CONVERSATION_CLOSE, 6);
    for kind in (-1..=connect_durable::session_journal::SUBJECT_SIGNAL).chain([999]) {
        assert_eq!(
            Subject::register(kind).is_ok(),
            kind == SUBJECT_CONVERSATION_CLOSE
        );
    }
    let tmp = tempfile::tempdir().unwrap();
    for kind in [
        SUBJECT_CONVERSATION_CLOSE,
        SUBJECT_SESSION,
        delivery::SUBJECT_LIFECYCLE,
        999,
    ] {
        let w = writer(&tmp.path().join(format!("bad-{kind}.sqlite")));
        first(&w, &room()).await;
        let mut forged = joined(&w);
        forged.subject_kind = kind;
        forged.deliveries.clear();
        if kind == SUBJECT_CONVERSATION_CLOSE {
            // The retention writer already rejects the crossed numeric room.
            // Prove rollback, then test a plausible address with the wrong body
            // so the independent recovery scanner must still reject it.
            let crossed = forged.clone();
            assert!(matches!(
                w.journal
                    .write(move |tx| tx.append_session_facts(&[crossed]))
                    .await,
                Err(Storage::Invalid("unverified device retention"))
            ));
            let valid = Catalog::load_installed(&w.journal, 2).await.unwrap();
            assert!(!valid.has_closes);
            forged.subject_k = forged.conversation_k.unwrap();
            forged.session_k = None;
        }
        assert_eq!(append(&w, forged).await, 2);
        let startup = Catalog::load_installed(&w.journal, 2).await;
        match kind {
            999 => assert!(matches!(
                startup,
                Err(Storage::Invalid("unregistered journal subject"))
            )),
            SUBJECT_CONVERSATION_CLOSE => assert!(matches!(
                startup,
                Err(Storage::Invalid("invalid Conversation close history"))
            )),
            _ => assert!(startup.is_err()),
        }
        assert!(Catalog::load_registered(&w.journal, 2).await.is_err());
    }
}

// The movement ledger authenticates original/attempt correlation. The Session
// scanner must additionally reject a well-formed movement at the wrong cut.
#[tokio::test]
async fn native_movement_requires_prior_matching_live_session_and_allows_late_settlement() {
    use connect_durable::{
        session_journal::{Entry, SUBJECT_MOVEMENT},
        OperationAuthority, OperationSource, ReplacementAuthority, ReplacementTransport,
    };
    use connect_session_runtime::membership::RevocationCause;
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("moves.sqlite"));
    let d = room();
    let source = OperationSource {
        conversation_id: "room".into(),
        session_id: "call".into(),
        connection_id: Some("old".into()),
        expected_revision: Some(1),
        authority: Some(OperationAuthority::Replacement(ReplacementAuthority {
            private_consultation: None,
            transport: Some(ReplacementTransport::Native),
            actor_participant_id: "pid1".into(),
            actor_epoch: 1,
            initiator_identity: "id1".into(),
            retained_identity: "id2".into(),
            source_connection_id: "old".into(),
            retained_connection_id: "remote".into(),
            candidate_connection_id: None,
            video: None,
        })),
    };
    let mut entry = Entry {
        seq: 99,
        fact: Fact {
            tenant_k: 9,
            conversation_k: Some(11),
            session_k: Some(101),
            subject_kind: SUBJECT_MOVEMENT,
            subject_k: 91,
            revision: Some(1),
            actor_k: 1,
            occurred_ms: AT,
            phase: Phase::Admission {
                mutation_id: "replace".into(),
                digest: [3; 32],
            },
            body: vec![],
            deliveries: vec![],
        },
    };
    let (empty, start) = Catalog::load_registered(&w.journal, 3).await.unwrap();
    assert!(empty.check_movement(&start, &entry, &source).is_err());
    first(&w, &d).await;
    let (invited, offered) = Catalog::load_registered(&w.journal, 3).await.unwrap();
    assert!(invited.check_movement(&offered, &entry, &source).is_err());
    w.execute(
        admission(&d, 2, false),
        req("accept", Some(0), accept()),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    let (catalog, active) = Catalog::load_registered(&w.journal, 3).await.unwrap();
    catalog.check_movement(&active, &entry, &source).unwrap();
    for i in 0..10 {
        let mut crossed = entry.clone();
        let mut wrong = source.clone();
        let Some(OperationAuthority::Replacement(authority)) = &mut wrong.authority else {
            unreachable!()
        };
        match i {
            0 => crossed.fact.tenant_k += 1,
            1 => crossed.fact.conversation_k = Some(12),
            2 => crossed.fact.session_k = Some(102),
            3 => crossed.fact.actor_k += 1,
            4 => crossed.seq = 1,
            5 => wrong.conversation_id = "other".into(),
            6 => wrong.session_id = "other".into(),
            7 => authority.actor_epoch += 1,
            8 => authority.initiator_identity = "id2".into(),
            _ => authority.retained_identity = "id1".into(),
        }
        assert!(
            catalog.check_movement(&active, &crossed, &wrong).is_err(),
            "crossed field {i}"
        );
    }
    entry.seq = 100;
    entry.fact.phase = Phase::Attempt { original_seq: 99 };
    catalog.check_movement(&active, &entry, &source).unwrap();
    w.withdraw(
        &d,
        &Original {
            id: OriginalId::new("withdraw").unwrap(),
            digest: "original".into(),
        },
        &IdentityId::new("id2").unwrap(),
        RevocationCause::IdentityRevoked,
        AT + 50,
        |_, _| {},
    )
    .await
    .unwrap();
    let (withdrawn, loss) = Catalog::load_registered(&w.journal, 3).await.unwrap();
    let transfer = writer(&tmp.path().join("transfer.sqlite"));
    let room = room();
    first(&transfer, &room).await;
    transfer
        .execute(
            admission(&room, 2, false),
            req("accept", Some(0), accept()),
            || true,
            |_, _| {},
        )
        .await
        .unwrap();
    let mut staged = transfer
        .test_movement(
            &room,
            connect_store::ConfirmedTopology {
                session: "call".into(),
                conversation: "room".into(),
                issuer: "id1".into(),
                record: "transfer".into(),
                control: Some(connect_store::ConfirmedControl {
                    cancellation: None,
                    action: "session.handoff".into(),
                    operation: "handoff-op".into(),
                    participant: "pid1".into(),
                    epoch: 1,
                    previous: 2,
                    original_digest: "a".repeat(64),
                    result: serde_json::json!({"session_revision":2}),
                    preparing: true,
                }),
                base: 1,
                handoff: Some(connect_store::ConfirmedHandoff {
                    retirements: Vec::new(),
                    conversation_revision: None,
                    incoming: "pid1".into(),
                    epoch: 1,
                    role: "participant".into(),
                    outgoing: "pid2".into(),
                    prior_epoch: 1,
                    leave: true,
                }),
            },
        )
        .unwrap();
    staged.precommit.take().unwrap()().unwrap();
    let movement: topology::Movement = serde_json::from_slice(&staged.fact.body).unwrap();
    let mut group = vec![staged.fact.clone()];
    group.extend(movement.effect.progress(&staged.fact).unwrap());
    let seq = transfer
        .journal
        .write(move |tx| tx.append_session_facts(&group))
        .await
        .unwrap()
        .value[0];
    staged.finish.take().unwrap()(Ok(Some(seq))).unwrap();
    let (transferred, departure) = Catalog::load_registered(&transfer.journal, 3)
        .await
        .unwrap();
    let (closing, _, _, _) = reserve(&tmp.path().join("closing.sqlite")).await;
    let (blocked, fence) = Catalog::load_registered(&closing.journal, 3).await.unwrap();
    for (catalog, index) in [
        (&withdrawn, &loss),
        (&blocked, &fence),
        (&transferred, &departure),
    ] {
        assert!(catalog.check_movement(index, &entry, &source).is_err());
        for phase in [
            Phase::Unknown {
                original_seq: 99,
                attempt_seq: 100,
            },
            Phase::Settlement {
                original_seq: 99,
                attempt_seq: 100,
                terminal: true,
            },
            Phase::Final { original_seq: 99 },
        ] {
            let mut observed = entry.clone();
            observed.seq = 101;
            observed.fact.phase = phase;
            catalog.check_movement(index, &observed, &source).unwrap();
        }
    }
}
