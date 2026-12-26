//! Real Session-owner appends, indexed appearances and restart. All media
//! observations here are controlled. Adapter qualification is independent.
use super::*;
use crate::session_runtime::membership_journal::tests::{accept, admission, req};
use connect_durable::session_journal::{MAX_DELIVERIES, MAX_FACTS};
const AT: i64 = 1_765_432_101_000;

async fn accepted(w: &Writer, d: &Arc<Directory>, people: i64) {
    w.delivery.prepare();
    first(w, d).await;
    for index in 2..=people {
        w.execute(
            admission(d, index, false),
            req(
                &format!("accept-{index}"),
                Some((index - 2) as u64),
                accept(),
            ),
            || true,
            |_, _| {},
        )
        .await
        .unwrap();
    }
}
fn join(w: &Writer, d: &Arc<Directory>, index: i64, id: &str) -> Published {
    let mut value = appearance(w, d, id, AT);
    let member = d.member(&format!("id{index}")).unwrap();
    value.members = vec![member.clone()];
    let JournalData::SessionParticipantJoined(v) = &mut value.data else {
        unreachable!()
    };
    v.participant.identity_id.clone_from(&member.identity);
    v.participant.participant_id.clone_from(&member.participant);
    v.participant.display_name = d.joined_label(member).unwrap().into();
    v.via_connection = format!("device-{index}");
    value
}
fn loss(w: &Writer, original: &Published, id: &str) -> Published {
    let JournalData::SessionParticipantJoined(joined) = &original.data else {
        unreachable!()
    };
    let mut value = original.clone();
    value.data = JournalData::SessionParticipantLeft(SessionParticipantLeft {
        fact_id: id.into(),
        session: w.views.session("call").unwrap(),
        participant_id: joined.participant.participant_id.clone(),
        membership_epoch: joined.membership_epoch,
        left_at: AT / 1000 + 1,
        reason: "disconnected".into(),
    });
    value
}
fn generation(w: &Writer) -> u64 {
    w.delivery.events.get().unwrap().lock().sessions["call"].generation
}
async fn page(w: &Writer, after: i64, limit: usize) -> Vec<Entry> {
    w.journal
        .read(move |r| r.session_subject(9, SUBJECT_LIFECYCLE, 101, after, limit))
        .await
        .unwrap()
        .value
}

#[test]
fn ready_before_first_packet_retires_only_on_exact_disconnect_and_never_replays_as_live() {
    let index = DeliveryIndex::default();
    index.prepare();
    let events = index.events.get().unwrap();
    events.restore("call", Live::default());
    let runtime = ConnectionId::new("exact").unwrap();
    let target = replacement::Ready {
        connection: "target".into(),
        generation: 2,
    };
    index.project_cut(
        "call",
        "old",
        "pid1",
        8,
        5,
        Some((target.clone(), Some((runtime.clone(), 7)))),
    );
    for (id, generation) in [("other", 7), ("exact", 6)] {
        index.disconnected("call", &ConnectionId::new(id).unwrap(), generation);
        let queue = events.lock();
        let live = &queue.sessions["call"];
        assert!(live.lineage_changes(&[]).is_empty());
        assert!(live.flows.is_empty() && live.joined.is_empty() && !live.started);
    }
    index.disconnected("call", &runtime, 7);
    let mut queue = events.lock();
    let live = queue.sessions.get_mut("call").unwrap();
    let retirement = live.lineage_changes(&[]);
    assert_eq!(
        retirement,
        vec![Lineage {
            connection_id: "target".into(),
            participant_id: "pid1".into(),
            membership_epoch: 8,
            generation: 2,
            replaces: Some("old".into()),
            state: "retired".into(),
        }]
    );
    // Restart between Finish and disconnect must reconstruct the same loss
    // without a second Ready or a fabricated Session media witness.
    let mut restored = Live::default();
    restored.ready_successor("old", "pid1", 8, target, None);
    assert_eq!(restored.lineage_changes(&[]), retirement);
    assert!(restored.awaiting_flow.is_empty() && restored.flows.is_empty());
    for current in [live, &mut restored] {
        current
            .lineage
            .insert("target".into(), retirement[0].clone());
        assert!(current.lineage_changes(&[]).is_empty());
    }
}

#[tokio::test]
async fn physical_cut_invalidates_only_the_previous_session_snapshot_before_settlement() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("queued-before-cut.sqlite"));
    let d = room();
    accepted(&w, &d, 2).await;
    let before = generation(&w);
    let stale = join(&w, &d, 1, "spf_before_cut");
    w.delivery.invalidate_before_cut_receipt("another-session");
    assert_eq!(generation(&w), before);
    w.delivery.invalidate_before_cut_receipt("call");
    assert_eq!(generation(&w), before + 1);
    assert!(w
        .append_observations(&d, slot(&w), before, 1, AT, vec![stale])
        .await
        .is_err());
    assert!(page(&w, 0, 1).await.is_empty());

    // Force the opposite ordering. A Ready fact committed first, but the
    // later movement's callback ran before the waiter could fold that fact.
    let mut earlier = join(&w, &d, 1, "spf_committed_first");
    earlier.lineage.push(Lineage {
        connection_id: "old".into(),
        participant_id: "pid1".into(),
        membership_epoch: 1,
        generation: 1,
        replaces: None,
        state: "ready".into(),
    });
    earlier.lineage.push(Lineage {
        connection_id: "other".into(),
        ..earlier.lineage[0].clone()
    });
    let mut ordered = Live::default();
    earlier.fold(&mut ordered).unwrap();
    ordered.retire_predecessor("old", "pid1", 1);
    let state = w.delivery.events.get().unwrap();
    state
        .lock()
        .sessions
        .insert("projection".into(), Live::default());
    {
        let _pending = PendingLineage::register(state, "projection").unwrap();
        w.delivery
            .project_cut("projection", "other", "pid1", 2, 2, None);
        w.delivery
            .project_cut("projection", "old", "pid1", 1, 2, None);
        let mut queue = state.lock();
        let live = queue.sessions.get_mut("projection").unwrap();
        earlier.fold(live).unwrap();
        assert_eq!(live.lineage, ordered.lineage);
        assert_eq!(live.lineage["old"].state, "retired");
        assert_eq!(live.lineage["other"].state, "ready");
    }
    assert!(state.lock().sessions["projection"]
        .cuts_during_receipt
        .is_none());
    append(&w, &d, join(&w, &d, 1, "spf_after_cut"), AT + 1)
        .await
        .unwrap();
    assert_eq!(page(&w, 0, 2).await.len(), 1);
}

#[tokio::test]
async fn latest_committed_fact_is_the_only_presence_across_rollback_rejoin_and_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("presence.sqlite");
    let w = writer(&path);
    let d = room();
    accepted(&w, &d, 2).await;
    let first = join(&w, &d, 1, "spf_z");
    let mut crossed = first.clone();
    let JournalData::SessionParticipantJoined(v) = &mut crossed.data else {
        unreachable!()
    };
    v.membership_epoch += 1;
    assert!(append(&w, &d, crossed, AT).await.is_err());
    let mut missing = first.clone();
    missing.members.clear();
    assert!(append(&w, &d, missing, AT).await.is_err());
    assert!(page(&w, 0, 1).await.is_empty());
    append(&w, &d, first.clone(), AT).await.unwrap();
    let gone = loss(&w, &first, "spf_a");
    assert!(w
        .append_observations(
            &d,
            slot(&w),
            generation(&w) + 1,
            1,
            AT + 1000,
            vec![gone.clone()]
        )
        .await
        .is_err());
    assert!(w.delivery.current_event(&first));
    assert!(!w.delivery.current_event(&gone));
    assert_eq!(page(&w, 0, 8).await.len(), 1);
    append(&w, &d, gone.clone(), AT + 1000).await.unwrap();
    assert!(w.delivery.current_event(&gone));
    assert!(!w.delivery.current_event(&first));
    let again = join(&w, &d, 1, "spf_b");
    append(&w, &d, again.clone(), AT + 2000).await.unwrap();
    drop(w);
    let w = writer(&path);
    w.delivery.prepare();
    w.recover(room(), SessionId::new("call").unwrap(), 101, || true)
        .await
        .unwrap();
    assert!(w.delivery.current_event(&again));
    assert!(!w.delivery.current_event(&gone));
    assert!(!w.delivery.current_event(&first));
    let history = page(&w, 0, 8).await;
    assert_eq!(history.len(), 3);
    for (original, row) in [first, gone, again].into_iter().zip(history) {
        let restored = Published::checked(&row.fact, [9, 11, 101], "call", "room").unwrap();
        assert_eq!(restored.data, original.data);
    }
    let events = w.delivery.events.get().unwrap().lock();
    let live = &events.sessions["call"];
    assert_eq!(live.joined.get("pid1"), Some(&1));
    assert!(live.flows.is_empty());
}

#[tokio::test]
async fn lifecycle_pages_seek_all_four_sources_and_share_one_rollback_safe_order() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("lifecycle-cursor.sqlite"));
    let d = room();
    accepted(&w, &d, 2).await;
    let base = w
        .journal
        .read(|r| r.session_recovery(0, 8))
        .await
        .unwrap()
        .value
        .last()
        .unwrap()
        .seq;
    // The old four-way SQL union has one authoritative sequence now.
    // Interleave a private loss boundary with public appearance receipts.
    let mut events = Vec::new();
    for n in 0..17 {
        if n == 8 {
            events.push(Published {
                members: vec![],
                data: JournalData::SessionControl(w.views.session("call").unwrap()),
                terminal: false,
                loss_deadline_ms: Some(AT + 30000),
                retention: None,
                lineage: vec![],
            });
        }
        let entered = join(&w, &d, 1, &format!("spf_join_{n}"));
        let left = loss(&w, &entered, &format!("spf_left_{n}"));
        events.extend([entered, left]);
    }
    assert_eq!(events.len(), 35);
    let facts: Vec<_> = events
        .iter()
        .map(|e| e.seal([9, 11, 101], 1, AT).unwrap())
        .collect();
    for commit in [false, true] {
        let trial = facts.clone();
        let result = w
            .journal
            .write(move |tx| {
                let mut keys = Vec::new();
                for chunk in trial.chunks(MAX_FACTS) {
                    keys.extend(tx.append_session_facts(chunk)?);
                }
                if !commit {
                    return Err(Storage::Busy);
                }
                Ok(keys)
            })
            .await;
        if commit {
            assert_eq!(
                result.unwrap().value,
                (base + 1..=base + 35).collect::<Vec<_>>()
            );
        } else {
            assert!(matches!(result, Err(Storage::Busy)));
            assert!(page(&w, base, 16).await.is_empty());
        }
    }
    let mut cursor = base;
    let mut seen = Vec::new();
    for count in [16, 16, 3, 0] {
        let entries = page(&w, cursor, 16).await;
        assert_eq!(entries.len(), count);
        for row in entries {
            assert_eq!(row.seq, cursor + 1);
            cursor = row.seq;
            seen.push(row.fact);
        }
    }
    assert_eq!(seen, facts);
    assert_eq!(cursor, base + 35);
}

#[tokio::test]
async fn latest_lookup_seeks_the_session_or_member_and_never_walks_history() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("latest.sqlite"));
    let d = room();
    accepted(&w, &d, 2).await;
    let current = join(&w, &d, 1, "spf_exact");
    append(&w, &d, current.clone(), AT).await.unwrap();
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (resume, hold) = mpsc::channel();
    let blocked = w
        .journal
        .try_write(move |_| {
            entered.send(()).unwrap();
            hold.recv_timeout(Duration::from_secs(3)).unwrap();
            Ok(())
        })
        .unwrap();
    ready.await.unwrap();
    assert!(w.delivery.current_event(&current));
    {
        let q = w.delivery.events.get().unwrap().lock();
        let live = &q.sessions["call"];
        assert_eq!(live.joined.get("pid1"), Some(&1));
        assert!(!live.joined.contains_key("pid2"));
        assert_eq!(live.get("spf_exact").unwrap().data, current.data);
        assert!(live.get("absent").is_none());
        assert!(!q.sessions.contains_key("another-call"));
    }
    resume.send(()).unwrap();
    blocked.wait().await.unwrap();
}

#[tokio::test]
async fn participant_join_failure_is_atomic_and_original_facts_survive_role_changes_and_terminal_loss(
) {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("join-loss.sqlite"));
    let d = room();
    accepted(&w, &d, 2).await;
    let start = join(&w, &d, 1, "spf_original");
    let initial = w.views.session("call").unwrap();
    assert!(w
        .append_observations(&d, slot(&w), generation(&w) + 1, 1, AT, vec![start.clone()])
        .await
        .is_err());
    assert!(page(&w, 0, 1).await.is_empty());
    assert!(!w.delivery.current_event(&start));
    assert_eq!(w.views.session("call").unwrap(), initial);
    append(&w, &d, start.clone(), AT).await.unwrap();
    let original = page(&w, 0, 1).await.remove(0);
    let JournalData::SessionParticipantJoined(v) = &start.data else {
        unreachable!()
    };
    assert_eq!(v.via_connection, "device-1");
    assert_eq!(v.participant.participant_id, "pid1");
    assert_eq!(v.membership_epoch, 1);
    let mut renamed = start.clone();
    let JournalData::SessionParticipantJoined(v) = &mut renamed.data else {
        unreachable!()
    };
    v.participant.role = "changed".into();
    assert!(!w.delivery.current_event(&renamed));
    assert!(append(&w, &d, renamed, AT).await.is_err());
    let mut left = loss(&w, &start, "spf_all_ended");
    let JournalData::SessionParticipantLeft(v) = &mut left.data else {
        unreachable!()
    };
    v.reason = "all-connections-ended".into();
    assert!(w
        .append_observations(
            &d,
            slot(&w),
            generation(&w) + 1,
            1,
            AT + 1000,
            vec![left.clone()]
        )
        .await
        .is_err());
    assert!(w.delivery.current_event(&start));
    append(&w, &d, left.clone(), AT + 1000).await.unwrap();
    assert!(!w.delivery.current_event(&start));
    assert!(w.delivery.current_event(&left));
    let history = page(&w, 0, 8).await;
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].fact, original.fact);
    assert_eq!(history[1].fact.body, serde_json::to_vec(&left).unwrap());
}

#[tokio::test]
async fn participant_departure_keeps_owner_correlation_and_original_removed_recipient_epoch() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("recipient.sqlite"));
    let d = room();
    accepted(&w, &d, 2).await;
    let start = join(&w, &d, 2, "spf_target");
    append(&w, &d, start, AT).await.unwrap();
    let operation = "controlled-membership-removal";
    w.execute(
        admission(&d, 1, false),
        req(
            operation,
            Some(1),
            Action::Leave {
                participant_id: "pid2".into(),
            },
        ),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    assert!(w.views.operation("id1", operation).is_some());
    assert!(w.views.operation("id2", operation).is_none());
    let view = w.views.session("call").unwrap();
    let changes = w
        .observe(
            w.delivery.events.get().unwrap(),
            &d,
            slot(&w),
            &view,
            AT + 1000,
        )
        .unwrap()
        .unwrap()
        .changes(&view, AT + 1000)
        .unwrap();
    assert_eq!(changes.len(), 1);
    let JournalData::SessionParticipantLeft(v) = &changes[0].data else {
        panic!("lost departure")
    };
    assert_eq!(
        (&*v.participant_id, v.membership_epoch, &*v.reason),
        ("pid2", 1, "kicked")
    );
    append(&w, &d, changes[0].clone(), AT + 1000).await.unwrap();
    let entries = page(&w, 0, 8).await;
    assert_eq!(entries.len(), 2);
    let left = &entries[1].fact;
    assert_eq!(left.actor_k, 1);
    assert_eq!(
        left.deliveries
            .iter()
            .filter(|r| r.recipient_k == 2 && r.membership_epoch == Some(1))
            .count(),
        1
    );
    assert!(!String::from_utf8_lossy(&left.body).contains(operation));
}

#[tokio::test]
async fn four_public_departures_keep_each_revision_and_roll_back_a_mid_batch_failure() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("four.sqlite"));
    let d = room();
    accepted(&w, &d, 4).await;
    let mut joins = vec![];
    let mut departures = vec![];
    for index in 1..=4 {
        let mut original = join(&w, &d, index, &format!("spf_j_{index}"));
        original.members = (1..=4)
            .map(|i| d.member(&format!("id{i}")).unwrap().clone())
            .collect();
        departures.push(loss(&w, &original, &format!("spf_l_{index}")));
        joins.push(original);
    }
    w.append_observations(&d, slot(&w), generation(&w), 1, AT, joins)
        .await
        .unwrap();
    let events = w.delivery.events.get().unwrap();
    assert_eq!(events.lock().sessions["call"].joined.len(), 4);
    let before = w.views.session("call").unwrap();
    let originals = page(&w, 0, 8).await;
    let base = originals.last().unwrap().seq;
    let mut invalid: Vec<_> = departures
        .iter()
        .map(|e| e.seal([9, 11, 101], 1, AT + 1000).unwrap())
        .collect();
    invalid[1] = invalid[0].clone();
    assert!(w
        .journal
        .write(move |tx| tx.append_session_facts(&invalid))
        .await
        .is_err());
    assert_eq!(events.lock().sessions["call"].joined.len(), 4);
    assert_eq!(w.views.session("call").unwrap(), before);
    assert!(page(&w, base, 8).await.is_empty());
    w.append_observations(
        &d,
        slot(&w),
        generation(&w),
        1,
        AT + 1000,
        departures.clone(),
    )
    .await
    .unwrap();
    assert!(events.lock().sessions["call"].joined.is_empty());
    let history = page(&w, base, 8).await;
    assert_eq!(history.len(), 4);
    for (index, entry) in history.iter().enumerate() {
        assert_eq!(entry.seq, base + index as i64 + 1);
        assert_eq!(entry.fact.deliveries.len(), 4);
        assert_eq!(entry.fact.revision, Some(before.topology_revision as i64));
        assert_eq!(
            entry.fact.body,
            serde_json::to_vec(&departures[index]).unwrap()
        );
    }
}

#[tokio::test]
async fn teardown_reserves_every_left_delivery_and_the_departure_receipt() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("fanout.sqlite"));
    let d = room();
    accepted(&w, &d, 2).await;
    let mut joined = join(&w, &d, 1, "spf_left_budget");
    joined.members.push(d.member("id2").unwrap().clone());
    let departed = loss(&w, &joined, "spf_departed");
    let facts = [
        joined.seal([9, 11, 101], 1, AT).unwrap(),
        departed.seal([9, 11, 101], 1, AT + 1000).unwrap(),
    ];
    assert_eq!(facts[0].deliveries, facts[1].deliveries);
    assert_eq!(facts[1].deliveries.len(), 2);
    let mut excess = Vec::new();
    let per_fact = MAX_DELIVERIES / MAX_FACTS + 1;
    for n in 0..=MAX_DELIVERIES / per_fact {
        let mut item = facts[1].clone();
        item.deliveries = (1..=per_fact)
            .map(|k| Delivery {
                recipient_k: k as i64,
                membership_epoch: Some(1),
                projection: 1,
            })
            .collect();
        if let Phase::Immediate { mutation_id, .. } = &mut item.phase {
            *mutation_id = format!("over_{n}")
        }
        excess.push(item);
    }
    assert!(excess.len() <= MAX_FACTS);
    assert!(excess.iter().map(|f| f.deliveries.len()).sum::<usize>() > MAX_DELIVERIES);
    assert!(w
        .journal
        .write(move |tx| tx.append_session_facts(&excess))
        .await
        .is_err());
    assert!(page(&w, 0, 1).await.is_empty());
    let success = w
        .journal
        .write(move |tx| tx.append_session_facts(&facts))
        .await
        .unwrap();
    assert_eq!(success.cost.data_statements(), 2);
    assert_eq!(success.value.len(), 2);
    let entries = page(&w, 0, 8).await;
    assert_eq!(
        entries
            .iter()
            .map(|e| e.fact.deliveries.len())
            .sum::<usize>(),
        4
    );
}

fn terminal(w: &Writer, d: &Directory, at: i64) -> Published {
    ended_by_server(w, d, at, "reconnect-grace-expired")
}
fn ended_by_server(w: &Writer, d: &Directory, at: i64, reason: &str) -> Published {
    let mut session = w.views.session("call").unwrap();
    session.revision += 1;
    session.topology_revision += 1;
    session.state = "ended".into();
    session.ended_reason = Some(reason.into());
    session.updated_at = at / 1000;
    Published {
        members: vec![
            d.member("id1").unwrap().clone(),
            d.member("id2").unwrap().clone(),
        ],
        terminal: true,
        retention: Some(Default::default()),
        loss_deadline_ms: None,
        lineage: vec![],
        data: JournalData::SessionEnded(SessionEnded {
            session,
            by_participant: None,
            by_membership_epoch: None,
            reason_code: 0,
            reason: reason.into(),
            ended_at: at / 1000,
        }),
    }
}

/// A Session that the server ended because a handoff stopped half way stays
/// ended when the journal is read again.
#[tokio::test]
async fn an_interrupted_session_stays_ended_after_a_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("interrupted.sqlite");
    let w = writer(&path);
    let d = room();
    accepted(&w, &d, 2).await;
    let reason = connect_session_runtime::membership::INTERRUPTED;
    let end = ended_by_server(&w, &d, AT + 1000, reason);
    append(&w, &d, end.clone(), AT + 1000).await.unwrap();
    drop(w);
    let w = writer(&path);
    w.delivery.prepare();
    w.recover(room(), SessionId::new("call").unwrap(), 101, || true)
        .await
        .unwrap();
    let session = w.views.session("call").unwrap();
    assert_eq!(session.state, "ended");
    assert_eq!(session.ended_reason.as_deref(), Some(reason));
    assert!(w.delivery.current_event(&end));
    let late = join(&w, &d, 1, "spf_late");
    assert!(append(&w, &d, late, AT + 2000).await.is_err());
}

/// What passes brings another try. A lost directory or roster never comes back
/// in this process, so its record is not tried on every Store commit.
#[tokio::test]
async fn the_end_of_an_interrupted_session_stops_asking_once_it_cannot_be_recorded() {
    use std::sync::atomic::Ordering;
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("lost.sqlite"));
    let d = room();
    accepted(&w, &d, 2).await;
    let code = |refusal| w.end_refused("call", refusal).code;
    for passing in [
        Refusal::Unavailable,
        Refusal::Forbidden,
        Refusal::StaleEpoch,
        Refusal::Capacity,
    ] {
        assert_eq!(code(passing), "storage-unavailable");
    }
    for lasting in [Refusal::WrongScope, Refusal::WrongState, Refusal::Conflict] {
        assert_eq!(code(lasting), "recovery-required");
    }
    let directory = w.delivery.directory("call").unwrap();
    directory.propagation_failed.store(true, Ordering::Release);
    for lost in [Refusal::Forbidden, Refusal::Unavailable] {
        assert_eq!(code(lost), "recovery-required");
    }
}

#[tokio::test]
async fn warm_session_metadata_pages_see_committed_loss_and_terminal_facts() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("loss.sqlite"));
    let d = room();
    accepted(&w, &d, 2).await;
    let original = join(&w, &d, 1, "spf_previous");
    append(&w, &d, original.clone(), AT).await.unwrap();
    let cursor = page(&w, 0, 16).await.last().unwrap().seq;
    assert!(page(&w, cursor, 16).await.is_empty());
    let left = loss(&w, &original, "spf_lost");
    let end = terminal(&w, &d, AT + 1000);
    w.append_observations(
        &d,
        slot(&w),
        generation(&w),
        1,
        AT + 1000,
        vec![left.clone(), end.clone()],
    )
    .await
    .unwrap();
    let terminal = page(&w, cursor, 16).await;
    assert_eq!(terminal.len(), 2);
    assert_eq!(terminal[0].fact.body, serde_json::to_vec(&left).unwrap());
    assert_eq!(terminal[1].fact.body, serde_json::to_vec(&end).unwrap());
    assert!(w.delivery.current_event(&end));
    assert!(!w.delivery.current_event(&original));
    assert_eq!(w.views.session("call").unwrap().state, "ended");
}

/// The end is saved, but the roster that shows it is lost. Nobody may go on
/// talking in a call that is over.
#[tokio::test]
async fn a_lost_automatic_end_silences_everybody_and_a_shown_one_nobody() {
    for lost in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let mut w = writer(&tmp.path().join("lost-end.sqlite"));
        let d = room();
        accepted(&w, &d, 2).await;
        if lost {
            w.host = Arc::new(host::Host::without_store());
        }
        let end = terminal(&w, &d, AT + 1000);
        let answer = append(&w, &d, end, AT + 1000).await;
        assert_eq!(answer.is_err(), lost);
        assert_eq!(page(&w, 0, 8).await.len(), 1, "the end is saved either way");
        assert_eq!(
            w.host.silenced.load(MemoryOrder::Acquire),
            usize::from(lost)
        );
    }
}

/// The journal stops, so neither the end nor the look for it gets an answer.
/// The call may be over, and that is enough to end its audio.
#[tokio::test]
async fn an_unclear_automatic_end_silences_everybody() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("unclear-end.sqlite"));
    let d = room();
    accepted(&w, &d, 2).await;
    let end = terminal(&w, &d, AT + 1000);
    let stopped = w
        .journal
        .read(|_| -> connect_durable::Result<()> { panic!("the journal worker stops") })
        .await;
    assert!(stopped.is_err());
    let answer = append(&w, &d, end, AT + 1000).await;
    assert_eq!(answer.unwrap_err(), Refusal::Unavailable);
    assert_eq!(w.host.silenced.load(MemoryOrder::Acquire), 1);
    assert!(d.propagation_failed.load(MemoryOrder::Acquire));
    assert_eq!(w.views.session("call").unwrap().state, "accepted");
}

#[tokio::test]
async fn session_activation_can_publish_observed_join_before_start_without_reviving_terminal_session(
) {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("preactivation.sqlite"));
    let d = room();
    accepted(&w, &d, 2).await;
    let first = join(&w, &d, 1, "spf_pre_activation");
    append(&w, &d, first.clone(), AT).await.unwrap();
    assert_eq!(w.views.session("call").unwrap().state, "accepted");
    assert_eq!(page(&w, 0, 8).await.len(), 1);
    assert!(w.delivery.current_event(&first));
    assert!(w.delivery.events.get().unwrap().lock().sessions["call"]
        .started_event
        .is_none());
    let end = terminal(&w, &d, AT + 1000);
    append(&w, &d, end.clone(), AT + 1000).await.unwrap();
    assert!(w.delivery.current_event(&end));
    assert!(!w.delivery.current_event(&first));
    let late = join(&w, &d, 2, "spf_late");
    assert!(append(&w, &d, late, AT + 2000).await.is_err());
    assert!(w.delivery.events.get().unwrap().lock().sessions["call"]
        .started_event
        .is_none());
    assert_eq!(page(&w, 0, 8).await.len(), 2);
}

// Both allocation-only stops and candidates refused before the cut release
// their own resources in the replacement owner. Only the lifecycle owner
// may withdraw a *real* last-route appearance. Fail its actual commit after
// the physical observation and retry the very same departure.
#[tokio::test]
async fn last_route_cleanup_keeps_both_appearances_and_the_receipt_until_departure_commits() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("cleanup-loss.sqlite");
    let w = writer(&path);
    let d = room();
    accepted(&w, &d, 2).await;
    let sibling = join(&w, &d, 1, "spf_sibling");
    let incumbent = join(&w, &d, 2, "spf_incumbent");
    append(&w, &d, sibling.clone(), AT).await.unwrap();
    append(&w, &d, incumbent.clone(), AT).await.unwrap();
    let before = page(&w, 0, 8).await;
    assert_eq!(before.len(), 2);
    let cursor = before.last().unwrap().seq;
    let events = w.delivery.events.get().unwrap();
    events.lock().sessions.get_mut("call").unwrap().record_flow(
        "incumbent".into(),
        Arc::new(Flow {
            physical: 2,
            generation: 2,
            connection: SessionActiveConnection {
                connid: "device-2".into(),
                participant_id: "pid2".into(),
                transport: "quic".into(),
            },
            epoch: 1,
            at: AT,
            expires: i64::MAX,
            replaces: None,
            capabilities: serde_json::json!({"audio":["opus"]}),
        }),
    );
    let mut receipt = w
        .delivery
        .track_end("call", "incumbent", "device-2", "pid2", 1, 2)
        .unwrap()
        .confirmed()
        .unwrap();
    let mut departed = loss(&w, &incumbent, "spf_last_route");
    let JournalData::SessionParticipantLeft(left) = &mut departed.data else {
        unreachable!()
    };
    left.reason = "all-connections-ended".into();
    w.journal.fault_fail_next_commit(|facts| {
        facts
            .iter()
            .any(|fact| fact.subject_kind == SUBJECT_LIFECYCLE)
    });
    assert_eq!(
        append(&w, &d, departed.clone(), AT + 1000).await,
        Err(Refusal::Unavailable)
    );
    assert!(page(&w, cursor, 8).await.is_empty());
    assert!(w.delivery.current_event(&sibling));
    assert!(w.delivery.current_event(&incumbent));
    assert!(!w.delivery.current_event(&departed));
    assert!(matches!(
        receipt.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    append(&w, &d, departed.clone(), AT + 1000).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), receipt)
        .await
        .unwrap()
        .unwrap();
    let after = page(&w, cursor, 8).await;
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].fact.body, serde_json::to_vec(&departed).unwrap());
    assert!(w.delivery.current_event(&sibling));
    assert!(!w.delivery.current_event(&incumbent));
    assert!(w.delivery.current_event(&departed));
    drop(w);
    let restored = writer(&path);
    restored.delivery.prepare();
    restored
        .recover(room(), SessionId::new("call").unwrap(), 101, || true)
        .await
        .unwrap();
    assert!(restored.delivery.current_event(&sibling));
    assert!(!restored.delivery.current_event(&incumbent));
    assert!(restored.delivery.current_event(&departed));
    assert_eq!(page(&restored, cursor, 8).await.len(), 1);
}

#[tokio::test]
async fn a_candidate_switch_during_departure_rolls_back_the_stale_appearance_and_preserves_the_successor(
) {
    for stage in ["allocated", "started"] {
        let tmp = tempfile::tempdir().unwrap();
        let w = writer(&tmp.path().join("replace-loss.sqlite"));
        let d = room();
        accepted(&w, &d, 2).await;
        let incumbent = join(&w, &d, 1, &format!("spf_{stage}"));
        append(&w, &d, incumbent.clone(), AT).await.unwrap();
        let old = generation(&w);
        let departure = loss(&w, &incumbent, "spf_pre_cut");
        let events = w.delivery.events.get().unwrap();
        {
            let mut queue = events.lock();
            let live = queue.sessions.get_mut("call").unwrap();
            live.generation += 1;
            live.record_flow(
                "second".into(),
                Arc::new(Flow {
                    physical: 2,
                    generation: 2,
                    connection: SessionActiveConnection {
                        connid: "device-2".into(),
                        participant_id: "pid1".into(),
                        transport: "quic".into(),
                    },
                    epoch: 1,
                    at: AT + 1,
                    expires: i64::MAX,
                    replaces: Some("device-1".into()),
                    capabilities: serde_json::json!({"audio":["opus"]}),
                }),
            );
        }
        assert!(w
            .append_observations(&d, slot(&w), old, 1, AT + 1000, vec![departure.clone()])
            .await
            .is_err());
        assert_eq!(page(&w, 0, 16).await.len(), 1);
        assert!(w.delivery.current_event(&incumbent));
        assert!(!w.delivery.current_event(&departure));
        let mut removed = departure.clone();
        let JournalData::SessionParticipantLeft(v) = &mut removed.data else {
            unreachable!()
        };
        v.reason = "all-connections-ended".into();
        let claim = w
            .delivery
            .track_end("call", "second", "device-2", "pid1", 1, 2)
            .unwrap();
        let mut wake = claim.confirmed().unwrap();
        assert!(matches!(
            wake.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        append(&w, &d, removed.clone(), AT + 2000).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), wake)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(page(&w, 0, 16).await.len(), 2);
        assert!(w.delivery.current_event(&removed));
        assert!(!w.delivery.current_event(&incumbent));
    }
}

#[tokio::test]
async fn reconnect_failed_pending_offer_ends_once_and_blocks_new_offers_after_deadline() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("expired.sqlite"));
    let d = room();
    accepted(&w, &d, 2).await;
    let slot = slot(&w);
    let now = tick(w.clock);
    w.runtime
        .turn(slot, now, |s| {
            s.confirm_member_start("room", "call", 1)?;
            s.recover_public_loss(Some(0))
        })
        .unwrap()
        .unwrap();
    let timer = w
        .runtime
        .read_membership(slot, |m| m.grace_timer().cloned())
        .unwrap()
        .unwrap();
    let original = connect_session_runtime::OriginalId::new("reconnect-grace-expired").unwrap();
    w.runtime
        .turn(slot, timer.at, |s| {
            assert!(
                s.expire_member_grace(&timer, true).is_err(),
                "a current pending offer preserves grace"
            );
            s.expire_member_grace(&timer, false).unwrap();
            assert!(s.expire_member_grace(&timer, false).is_err());
            s.member_grace_joined(&timer, &original).unwrap();
            assert!(s.member_grace_joined(&timer, &original).is_err());
            let p = ParticipantId::new("pid1").unwrap();
            assert!(s
                .check_member_device(&p, 1, "room", 1, Some("id1"))
                .is_err());
        })
        .unwrap();
    let end = terminal(&w, &d, AT + 1000);
    append(&w, &d, end.clone(), AT + 1000).await.unwrap();
    assert!(w.delivery.current_event(&end));
    let history = page(&w, 0, 8).await;
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].fact.body, serde_json::to_vec(&end).unwrap());
    assert_eq!(w.views.session("call").unwrap().state, "ended");
}

#[test]
fn replacement_projection_consumes_only_a_waiting_revision_and_exact_predecessor() {
    let mut q = Queue::default();
    let wake = Notify::new();
    let mut live = Live::default();
    live.lineage.insert(
        "old".into(),
        Lineage {
            connection_id: "old".into(),
            participant_id: "pid1".into(),
            membership_epoch: 2,
            generation: 4,
            replaces: None,
            state: "ready".into(),
        },
    );
    live.retire_predecessor("old", "pid1", 1);
    live.retire_predecessor("old", "pid2", 2);
    assert_eq!(live.lineage["old"].state, "ready");
    live.retire_predecessor("old", "pid1", 2);
    assert_eq!(live.lineage["old"].state, "retired");
    assert_eq!(live.lineage.len(), 1);
    q.sessions.insert("call".into(), live);
    q.resume_topology("call", 2, &wake);
    assert!(q.ready.is_empty());
    q.sessions.get_mut("call").unwrap().deferred_topology = Some(3);
    q.resume_topology("call", 2, &wake);
    assert!(q.ready.is_empty());
    q.resume_topology("call", 3, &wake);
    assert_eq!(q.ready.pop_first().as_deref(), Some("call"));
    q.resume_topology("call", 3, &wake);
    assert!(q.ready.is_empty());
}

fn lineage(id: &str, state: &str) -> Lineage {
    Lineage {
        connection_id: id.into(),
        participant_id: "pid2".into(),
        membership_epoch: 1,
        generation: 1,
        replaces: None,
        state: state.into(),
    }
}
fn recorded(w: &Writer) -> Vec<(String, String)> {
    w.delivery
        .record_connections("call")
        .iter()
        .map(|row| {
            let text = |key: &str| row[key].as_str().unwrap().to_owned();
            (text("connection_id"), text("state"))
        })
        .collect()
}

/// A private consultation belongs to the finished record, also after a restart.
/// It tells the live Session nothing: no appearance, no flow, no recipient and
/// no end of a reconnect deadline.
#[tokio::test]
async fn a_private_connection_reaches_the_record_and_nothing_else() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("private-lineage.sqlite");
    let w = writer(&path);
    let d = room();
    accepted(&w, &d, 2).await;
    append(&w, &d, join(&w, &d, 1, "spf_public"), AT)
        .await
        .unwrap();
    let session = |deadline, lineage| Published {
        members: vec![],
        data: JournalData::SessionControl(w.views.session("call").unwrap()),
        terminal: false,
        loss_deadline_ms: deadline,
        retention: None,
        lineage,
    };
    let waiting = Some(AT + 30_000);
    append(&w, &d, session(waiting, vec![]), AT).await.unwrap();
    let grace = |w: &Writer| w.delivery.events.get().unwrap().lock().sessions["call"].grace;
    let before = grace(&w);
    assert!(before.is_some());

    let private = lineage("private", "private");
    let kept = [("private".to_owned(), "retired".to_owned())];
    let pending = {
        let mut queue = w.delivery.events.get().unwrap().lock();
        let live = queue.sessions.get_mut("call").unwrap();
        assert!(live.keep_unlisted(private.clone()));
        assert!(!live.keep_unlisted(private.clone()), "one row for a retry");
        live.lineage_changes(&[])
    };
    assert_eq!(pending, [private.clone()]);
    // A Session that ends right now still names it.
    assert_eq!(recorded(&w), kept);
    append(&w, &d, session(None, pending), AT).await.unwrap();
    assert_eq!(recorded(&w), kept);
    assert_eq!(grace(&w), before);
    {
        let mut queue = w.delivery.events.get().unwrap().lock();
        let live = queue.sessions.get_mut("call").unwrap();
        assert!(live.lineage_changes(&[]).is_empty());
        assert!(!live.keep_unlisted(private));
        assert_eq!(live.joined.keys().collect::<Vec<_>>(), ["pid1"]);
        assert!(live.flows.is_empty() && live.awaiting_flow.is_empty());
    }
    drop(w);
    let w = writer(&path);
    w.delivery.prepare();
    w.recover(room(), SessionId::new("call").unwrap(), 101, || true)
        .await
        .unwrap();
    assert_eq!(recorded(&w), kept);
}

/// A handoff can make the private Connection public before or after its
/// private row reaches the journal. Its public lineage stays.
#[test]
fn a_private_row_never_replaces_a_public_one() {
    let mut live = Live::default();
    let ready = lineage("handed", "ready");
    assert!(live.keep_unlisted(lineage("handed", "private")));
    live.lineage.insert("handed".into(), ready.clone());
    assert!(!live
        .lineage_changes(&[])
        .contains(&lineage("handed", "private")));
    let late = Published {
        members: vec![],
        data: JournalData::Changed {
            resource_kind: None,
            resource_id: None,
        },
        terminal: false,
        loss_deadline_ms: None,
        retention: None,
        lineage: vec![lineage("handed", "private")],
    };
    assert!(
        late.fold(&mut live).is_err(),
        "only Session facts carry rows"
    );
    live.keep_rows(&late.lineage).unwrap();
    assert_eq!(live.lineage["handed"], ready);
    assert!(live.unlisted_connections.is_empty());
    let unknown = [lineage("other", "hidden")];
    assert!(live.keep_rows(&unknown).is_err());
}

/// A Connection that was attached and only listened is named at the end. It
/// causes no write of its own and never hides a later flow.
#[test]
fn an_attached_connection_is_named_without_a_write_of_its_own() {
    let mut live = Live::default();
    let listener = lineage("listener", "attached");
    assert!(live.keep_unlisted(listener.clone()));
    assert!(live.lineage_changes(&[]).is_empty());
    live.lineage.insert("gone".into(), lineage("gone", "ready"));
    let rows = live.lineage_changes(&[]);
    assert_eq!(rows, [lineage("gone", "retired"), listener.clone()]);
    live.keep_rows(&rows).unwrap();
    assert!(live.unlisted_connections.is_empty());
    assert_eq!(live.lineage["listener"], listener);
    assert!(live.lineage_changes(&[]).is_empty());
    live.keep_rows(&[lineage("listener", "ready")]).unwrap();
    live.keep_rows(&[listener]).unwrap();
    assert_eq!(live.lineage["listener"].state, "ready");
}
