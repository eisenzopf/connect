//! A later job may invalidate a first appearance before the group commits.
#![allow(clippy::unwrap_used)]
use super::*;
use std::future::{poll_fn, Future};
use std::sync::mpsc;
use std::task::Poll;
use std::time::Duration;

use crate::session_runtime::membership_journal::tests::{first, room, slot, writer};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshot_during_receipt_publication_refuses_a_cursor_with_temporary_authority_status() {
    use crate::session_runtime::durable_open::TestStore;
    use connect_protocol::{
        canonical_http::Problem,
        events::{EventQuery, SnapshotQuery},
    };
    let tmp = tempfile::tempdir().unwrap();
    let world = TestStore::create(&tmp.path().join("publication.sqlite"));
    let service = crate::Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    service.activate_session_journal().await.unwrap();
    let runtime = service.canonical_runtime.get().unwrap();
    let cid = &world.conversation;
    let directory = runtime
        .membership_writer()
        .unwrap()
        .activate(runtime, world.store.runtime_session_directory(cid).unwrap())
        .await
        .unwrap();
    let snapshot = || {
        world.store.conversation_snapshot(
            &world.key,
            cid,
            SnapshotQuery {
                page: None,
                limit: Some(1),
            },
        )
    };
    let events = || {
        world.store.conversation_events(
            &world.key,
            cid,
            EventQuery {
                limit: Some(1),
                ..Default::default()
            },
        )
    };
    let held = directory.receipts.write().await;
    for error in [snapshot().unwrap_err(), events().unwrap_err()] {
        assert_eq!(error.code, "authority-busy");
        let problem = Problem::from_error(&error);
        assert_eq!(problem.code, 503);
        assert_eq!(problem.reason, "authority_unavailable");
    }
    drop(held);
    assert!(snapshot().unwrap().has_more);
    assert!(events().unwrap().snapshot.unwrap().has_more);
    service.drain_canonical_runtime().await.unwrap();
}

fn named_room(name: &str) -> Arc<Directory> {
    let mut directory = room();
    Arc::get_mut(&mut directory)
        .unwrap()
        .display_names
        .insert("pid1".into(), name.into());
    directory
}

fn appearance(w: &Writer, d: &Directory, id: &str, at: i64) -> Published {
    let member = d.member("id1").unwrap();
    Published {
        members: vec![member.clone()],
        terminal: false,
        loss_deadline_ms: None,
        retention: None,
        lineage: Vec::new(),
        data: JournalData::SessionParticipantJoined(SessionParticipantJoined {
            fact_id: id.into(),
            session: w.views.session("call").unwrap(),
            membership_epoch: member.epoch,
            participant: SessionJoinedParticipant {
                participant_id: member.participant.clone(),
                identity_id: member.identity.clone(),
                kind: member.kind.clone(),
                role: member.role.clone(),
                display_name: d.joined_label(member).unwrap().into(),
                joined_at: at / 1000,
            },
            via_connection: "device".into(),
        }),
    }
}

#[tokio::test]
async fn final_observation_guard_refuses_a_stale_flow_or_directory_before_publishing_a_join() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("appearance.sqlite"));
    let d = named_room("Original name");
    w.delivery.prepare();
    first(&w, &d).await;
    let slot = slot(&w);
    let events = w.delivery.events.get().unwrap();
    let member = d.member("id1").unwrap();
    let now = 1_765_432_101_000;
    let event = appearance(&w, &d, "spf_first", now);
    let generation = || events.lock().sessions["call"].generation;
    for lose_flow in [true, false] {
        // Block the previous group, then enqueue the observation and its
        // invalidation together. Neither timing nor scheduler order is an oracle.
        events.lock().ready.remove("call");
        let (entered, running) = mpsc::channel();
        let (release, blocked) = mpsc::channel();
        let blocker = w
            .journal
            .try_write(move |_| {
                entered.send(()).unwrap();
                blocked.recv_timeout(Duration::from_secs(5)).unwrap();
                Ok(())
            })
            .unwrap();
        running.recv_timeout(Duration::from_secs(5)).unwrap();
        let mut append = Box::pin(w.append_observations(
            &d,
            slot,
            generation(),
            member.principal,
            now,
            vec![event.clone()],
        ));
        poll_fn(|cx| {
            assert!(append.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        let authority = d.clone();
        let delivery = w.delivery.clone();
        let sibling = w
            .journal
            .try_write(move |_| {
                if lose_flow {
                    delivery.fence_observations("call");
                } else {
                    authority.generation.fetch_add(1, MemoryOrder::AcqRel);
                }
                Ok(())
            })
            .unwrap();
        release.send(()).unwrap();
        blocker.wait().await.unwrap();
        assert!(matches!(append.await, Err(Refusal::StaleEpoch)));
        assert!(matches!(sibling.wait().await, Err(Storage::Busy)));
        assert!(events.lock().ready.contains("call"));
        assert!(events.lock().sessions["call"].joined.is_empty());
        assert!(w
            .journal
            .read(|r| r.session_recovery(1, 1))
            .await
            .unwrap()
            .value
            .is_empty());
    }
    // A newly observed generation may still establish the first appearance.
    w.append_observations(
        &d,
        slot,
        generation(),
        member.principal,
        now,
        vec![event.clone()],
    )
    .await
    .unwrap();
    assert_eq!(events.lock().sessions["call"].joined["pid1"], member.epoch);
    let entries = w
        .journal
        .read(|r| r.session_recovery(1, 2))
        .await
        .unwrap()
        .value;
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].fact.body, serde_json::to_vec(&event).unwrap());
}

#[tokio::test]
async fn an_observation_the_journal_lost_is_made_again_by_the_next_commit_only() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("lost.sqlite");
    let w = writer(&path);
    let d = named_room("Original name");
    w.delivery.prepare();
    first(&w, &d).await;
    let events = w.delivery.events.get().unwrap();
    let now = 1_765_432_101_000;
    let database = rusqlite::Connection::open(&path).unwrap();
    database
        .execute_batch(&format!(
            "CREATE TRIGGER lose BEFORE INSERT ON durable_journal_facts
             WHEN NEW.subject_kind={SUBJECT_LIFECYCLE}
             BEGIN SELECT RAISE(ABORT,'isolated storage failure'); END;"
        ))
        .unwrap();
    events.lock().ready.clear();
    for attempt in 1..=PROMPT_REPEATS + 1 {
        let event = appearance(&w, &d, "spf_lost", now);
        assert_eq!(append(&w, &d, event, now).await, Err(Refusal::Unavailable));
        let mut q = events.lock();
        assert_eq!(q.ready.pop_first().is_some(), attempt <= PROMPT_REPEATS);
        assert!(q.sessions["call"].joined.is_empty());
    }
    // Several prompt repeats, then nothing until the writer commits again.
    let mut next = Box::pin(w.delivery.next_session());
    for _ in 0..2 {
        poll_fn(|cx| {
            assert!(next.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
    }
    database.execute_batch("DROP TRIGGER lose").unwrap();
    w.journal.write(|_| Ok(())).await.unwrap();
    let woken = tokio::time::timeout(Duration::from_secs(5), next).await;
    assert_eq!(woken.unwrap().as_deref(), Some("call"));
    let event = appearance(&w, &d, "spf_kept", now);
    append(&w, &d, event, now).await.unwrap();
    let q = events.lock();
    assert!(q.sessions["call"].joined.contains_key("pid1"));
    assert!(q.unsaved.is_empty() && q.sessions["call"].refused == 0);
}

#[tokio::test]
async fn provisioning_lost_before_submit_cannot_publish_an_old_profile_at_the_new_generation() {
    use crate::session_runtime::durable_open::TestStore;
    let tmp = tempfile::tempdir().unwrap();
    let world = TestStore::create(&tmp.path().join("pins.sqlite"));
    // Directory admission requires the installation's durable keys even
    // though this counter-test uses a separate, controlled receipt writer.
    let db = crate::session_runtime::durable_open::open_for_store(&world.store, true).unwrap();
    for identity in world.store.unprovisioned_session_identities().unwrap() {
        crate::session_runtime::durable_keys::provision(&world.store, &db, &identity)
            .await
            .unwrap();
    }
    db.close();
    let pins = world
        .store
        .runtime_session_directory(&world.conversation)
        .unwrap();
    let w = writer(&tmp.path().join("observation.sqlite"));
    let mut d = named_room("Old name");
    Arc::get_mut(&mut d).unwrap().provisioning = Some(pins.clone());
    w.delivery.prepare();
    first(&w, &d).await;
    assert!(pins.current());
    let now = 1_765_432_101_000;
    let event = appearance(&w, &d, "spf_already_stale", now);
    // Simulate the interval between generation advance and rebind. The
    // counter will not change again during this write.
    world.release_view();
    drop(world);
    assert!(!pins.current());
    d.generation.fetch_add(1, MemoryOrder::AcqRel);
    let _receipt = d.receipts.write().await;
    assert!(append(&w, &d, event, now).await.is_err());
    assert!(!w.delivery.events.get().unwrap().lock().sessions["call"]
        .joined
        .contains_key("pid1"));
    assert!(w
        .journal
        .read(|r| r.session_recovery(1, 2))
        .await
        .unwrap()
        .value
        .is_empty());
}

async fn append(w: &Writer, d: &Arc<Directory>, event: Published, at: i64) -> Result<(), Refusal> {
    let generation = w.delivery.events.get().unwrap().lock().sessions["call"].generation;
    w.append_observations(d, slot(w), generation, 1, at, vec![event])
        .await
}

#[tokio::test]
async fn final_end_receipt_waits_for_the_exact_committed_departure_and_reopens() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("final-end.sqlite");
    let w = writer(&path);
    w.delivery.prepare();
    let d = room();
    first(&w, &d).await;
    let at = 1_765_432_101_000;
    let mut event = appearance(&w, &d, "spf_ready", at);
    append(&w, &d, event.clone(), at).await.unwrap();
    let events = w.delivery.events.get().unwrap();
    events.lock().sessions.get_mut("call").unwrap().record_flow(
        "runtime".into(),
        Arc::new(Flow {
            connection: SessionActiveConnection {
                connid: "device".into(),
                participant_id: "pid1".into(),
                transport: "quic".into(),
            },
            physical: 3,
            generation: 13,
            epoch: 1,
            at,
            expires: i64::MAX,
            replaces: None,
            capabilities: serde_json::json!({}),
        }),
    );
    let claim = w
        .delivery
        .track_end("call", "runtime", "device", "pid1", 1, 3)
        .unwrap();
    let mut waiter = claim.confirmed().unwrap();
    event.data = JournalData::SessionParticipantLeft(SessionParticipantLeft {
        fact_id: "spf_end".into(),
        session: w.views.session("call").unwrap(),
        participant_id: "pid1".into(),
        membership_epoch: 1,
        left_at: at / 1000 + 1,
        reason: "all-connections-ended".into(),
    });
    for (epoch, reason) in [(2, "all-connections-ended"), (1, "disconnected")] {
        let mut wrong = event.clone();
        let JournalData::SessionParticipantLeft(left) = &mut wrong.data else {
            unreachable!()
        };
        left.membership_epoch = epoch;
        left.reason = reason.into();
        assert_eq!(
            wrong.fold(events.lock().sessions.get_mut("call").unwrap()),
            Err(Refusal::Conflict)
        );
        assert!(matches!(
            waiter.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
    }
    append(&w, &d, event.clone(), at + 1000).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .unwrap()
        .unwrap();
    drop(w);
    let restored = writer(&path);
    restored.delivery.prepare();
    restored
        .recover(room(), SessionId::new("call").unwrap(), 101, || true)
        .await
        .unwrap();
    assert!(restored.delivery.current_event(&event));
    let queue = restored.delivery.events.get().unwrap().lock();
    assert!(queue.sessions["call"].joined.is_empty());
    assert!(queue.sessions["call"].end_receipts.is_empty());
}

#[tokio::test]
async fn a_committed_loss_allows_one_fresh_invite_in_source_order_across_recovery() {
    use crate::session_runtime::membership_journal::tests::{accept, admission, req};
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("reissue.sqlite");
    let at = 1_765_432_101_000;
    let w = writer(&path);
    w.delivery.prepare();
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
    let mut event = appearance(&w, &d, "spf_before_loss", at);
    let target = d.member("id2").unwrap();
    event.members = vec![target.clone()];
    let JournalData::SessionParticipantJoined(v) = &mut event.data else {
        unreachable!()
    };
    v.participant.identity_id = target.identity.clone();
    v.participant.participant_id = target.participant.clone();
    v.participant.display_name = d.joined_label(target).unwrap().into();
    append(&w, &d, event.clone(), at).await.unwrap();
    event.data = JournalData::SessionParticipantLeft(SessionParticipantLeft {
        fact_id: "spf_lost".into(),
        session: w.views.session("call").unwrap(),
        participant_id: target.participant.clone(),
        membership_epoch: target.epoch,
        left_at: at / 1000 + 1,
        reason: "disconnected".into(),
    });
    append(&w, &d, event, at + 1000).await.unwrap();
    let invite = |id: &str, rev| {
        req(
            id,
            Some(rev),
            Action::Invite {
                participants: vec!["pid2".into()],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: serde_json::json!({"audio":["opus"]}),
            },
        )
    };
    w.execute(
        admission(&d, 1, false),
        invite("reissue", 1),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    let participant = ParticipantId::new("pid2").unwrap();
    let sid = SessionId::new("call").unwrap();
    assert_eq!(d.owner.lock().unwrap().grants_held(&participant, &sid), 1);
    drop(w);

    let w = writer(&path);
    let d = room();
    w.delivery.prepare();
    w.recover(d.clone(), sid.clone(), 101, || true)
        .await
        .unwrap();
    w.execute(
        admission(&d, 2, false),
        req("next-accept", Some(2), accept()),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    assert!(w
        .execute(
            admission(&d, 1, false),
            invite("third", 3),
            || true,
            |_, _| {}
        )
        .await
        .is_err());
    assert_eq!(d.owner.lock().unwrap().grants_held(&participant, &sid), 1);
}

#[tokio::test]
async fn confirmed_leave_and_removal_keep_their_cause_across_both_restart_windows() {
    use crate::session_runtime::membership_journal::tests::{accept, admission, req};
    let at = 1_765_432_101_000;
    let pending = |w: &Writer, d: &Directory| {
        let view = w.views.session("call").unwrap();
        w.observe(w.delivery.events.get().unwrap(), d, slot(w), &view, at)
            .unwrap()
            .unwrap()
            .changes(&view, at)
            .unwrap()
    };
    for (actor, expected) in [(2, "explicit-leave"), (1, "kicked")] {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("leave.sqlite");
        let w = writer(&path);
        w.delivery.prepare();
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
        let mut joined = appearance(&w, &d, "spf_participant", at);
        let target = d.member("id2").unwrap();
        joined.members = vec![target.clone()];
        let JournalData::SessionParticipantJoined(v) = &mut joined.data else {
            unreachable!()
        };
        v.participant.identity_id = target.identity.clone();
        v.participant.participant_id = target.participant.clone();
        v.participant.display_name = d.joined_label(target).unwrap().into();
        append(&w, &d, joined, at).await.unwrap();
        w.execute(
            admission(&d, actor, false),
            req(
                "leave",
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
        let check = |rows: &[Published]| {
            assert_eq!(rows.len(), 1);
            let JournalData::SessionParticipantLeft(v) = &rows[0].data else {
                panic!("missing departure")
            };
            assert_eq!(v.participant_id, "pid2");
            assert_eq!(v.membership_epoch, 1);
            assert_eq!(v.reason, expected);
            assert_eq!(
                rows[0]
                    .members
                    .iter()
                    .filter(|m| m.participant == "pid2" && m.identity == "id2" && m.epoch == 1)
                    .count(),
                1
            );
        };
        check(&pending(&w, &d));
        drop(w);

        // The command alone must recover the cause before the worker
        // appends the departure. A restart cannot promote loss to End.
        let w = writer(&path);
        w.delivery.prepare();
        let d = room();
        w.recover(d.clone(), SessionId::new("call").unwrap(), 101, || true)
            .await
            .unwrap();
        w.restore_lifecycle().await.unwrap();
        let mut rows = pending(&w, &d);
        check(&rows);
        let left = rows.pop().unwrap();
        append(&w, &d, left.clone(), at).await.unwrap();
        assert!(pending(&w, &d).is_empty());
        drop(w);

        let w = writer(&path);
        w.delivery.prepare();
        let d = room();
        w.recover(d.clone(), SessionId::new("call").unwrap(), 101, || true)
            .await
            .unwrap();
        assert!(w.delivery.current_event(&left));
        assert!(pending(&w, &d).is_empty());
    }
}

#[tokio::test]
async fn joined_label_survives_restart_and_reentry_freezes_the_new_profile() {
    use crate::canonical_session_lifecycle::participant_payload;
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("joined.sqlite");
    let at = 1_765_432_101_000;
    let w = writer(&path);
    w.delivery.prepare();
    let d = named_room("Original name");
    first(&w, &d).await;
    let initial = appearance(&w, &d, "spf_initial", at);
    let payload = participant_payload(&initial.data).unwrap();
    assert_eq!(payload["participant"]["display_name"], "Original name");
    append(&w, &d, initial.clone(), at).await.unwrap();
    assert!(w.delivery.current_event(&initial));
    drop(w);

    let reopened = writer(&path);
    reopened.delivery.prepare();
    let renamed = named_room("New name");
    reopened
        .recover(
            renamed.clone(),
            SessionId::new("call").unwrap(),
            101,
            || true,
        )
        .await
        .unwrap();
    assert!(reopened.delivery.current_event(&initial));
    let events = reopened.delivery.events.get().unwrap();
    let original_hint = events.lock().sessions["call"].get("spf_initial").unwrap();
    assert_eq!(participant_payload(&original_hint.data).unwrap(), payload);

    // A departure closes the appearance. Re-entry on the same SID and
    // membership epoch is a new observation with a fresh public name.
    let mut departure = initial.clone();
    departure.data = JournalData::SessionParticipantLeft(SessionParticipantLeft {
        fact_id: "spf_departure".into(),
        session: reopened.views.session("call").unwrap(),
        participant_id: "pid1".into(),
        membership_epoch: 1,
        left_at: at / 1000 + 1,
        reason: "disconnected".into(),
    });
    append(&reopened, &renamed, departure, at + 1000)
        .await
        .unwrap();
    let next = appearance(&reopened, &renamed, "spf_reentry", at + 2000);
    append(&reopened, &renamed, next.clone(), at + 2000)
        .await
        .unwrap();
    assert!(reopened.delivery.current_event(&next));
    assert!(!reopened.delivery.current_event(&initial));
    drop(reopened);

    let restored = writer(&path);
    restored.delivery.prepare();
    restored
        .recover(room(), SessionId::new("call").unwrap(), 101, || true)
        .await
        .unwrap();
    assert!(restored.delivery.current_event(&next));
    let history = restored
        .journal
        .read(|r| r.session_subject(9, SUBJECT_LIFECYCLE, 101, 0, 8))
        .await
        .unwrap()
        .value;
    assert_eq!(history.len(), 3);
    let body = |index: usize| {
        let event = Published::checked(&history[index].fact, [9, 11, 101], "call", "room").unwrap();
        participant_payload(&event.data).unwrap()
    };
    assert_eq!(body(0), payload);
    assert_eq!(body(2)["participant"]["display_name"], "New name");
}

/// The start-up scan lists the facts that belong to a Session. A Session
/// restored with any earlier scan is the same as without one.
#[tokio::test]
async fn a_session_is_restored_from_the_start_up_scan_and_from_what_came_after_it() {
    use crate::session_runtime::membership_journal::{observed::Observed, Catalog};
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("scan.sqlite");
    let at = 1_765_432_101_000;
    let w = writer(&path);
    w.delivery.prepare();
    let d = room();
    first(&w, &d).await;
    let mut scans = vec![Catalog::load(&w.journal).await.unwrap()];
    let joined = appearance(&w, &d, "spf_initial", at);
    append(&w, &d, joined.clone(), at).await.unwrap();
    scans.push(Catalog::load(&w.journal).await.unwrap());
    let mut left = joined.clone();
    left.data = JournalData::SessionParticipantLeft(SessionParticipantLeft {
        fact_id: "spf_departure".into(),
        session: w.views.session("call").unwrap(),
        participant_id: "pid1".into(),
        membership_epoch: 1,
        left_at: at / 1000 + 1,
        reason: "disconnected".into(),
    });
    append(&w, &d, left, at + 1000).await.unwrap();
    let again = appearance(&w, &d, "spf_reentry", at + 2000);
    append(&w, &d, again.clone(), at + 2000).await.unwrap();
    scans.push(Catalog::load(&w.journal).await.unwrap());
    let (facts, listed) = w
        .journal
        .read(|r| {
            let mut listed = Observed::default();
            for entry in r.session_recovery(0, 16)? {
                listed.note(&entry);
            }
            Ok((r.session_observations(9, 11, 101, 0, 8)?, listed))
        })
        .await
        .unwrap()
        .value;
    assert_eq!(facts.len(), 3);
    assert_eq!(
        listed.rows((9, 11, 101)),
        facts.iter().map(|f| f.seq).collect::<Vec<_>>()
    );
    drop(w);

    scans.push(Catalog::default());
    for scan in scans {
        let mut restored = writer(&path);
        restored.catalog = Arc::new(scan);
        restored.delivery.prepare();
        restored
            .recover(room(), SessionId::new("call").unwrap(), 101, || true)
            .await
            .unwrap();
        assert!(restored.delivery.current_event(&again));
        assert!(!restored.delivery.current_event(&joined));
    }
}

#[tokio::test]
async fn crossed_label_epoch_or_role_cannot_publish_or_restore_a_join() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("invalid-join.sqlite");
    let at = 1_765_432_101_000;
    let w = writer(&path);
    w.delivery.prepare();
    let d = named_room("Original name");
    first(&w, &d).await;
    let original = appearance(&w, &d, "spf_initial", at);
    let changes: &[fn(&mut SessionParticipantJoined)] = &[
        |j| j.participant.display_name = "Wrong profile".into(),
        |j| j.participant.display_name.clear(),
        |j| j.membership_epoch += 1,
        |j| j.participant.identity_id = "id2".into(),
        |j| j.participant.role = "host".into(),
        |j| j.participant.participant_id = "pid2".into(),
    ];
    for change in changes {
        let mut bad = original.clone();
        let JournalData::SessionParticipantJoined(ref mut join) = bad.data else {
            unreachable!()
        };
        change(join);
        assert!(append(&w, &d, bad, at).await.is_err());
    }
    assert!(!w.delivery.current_event(&original));
    assert!(w
        .journal
        .read(|r| r.session_recovery(1, 1))
        .await
        .unwrap()
        .value
        .is_empty());

    // Even a well-sealed body cannot grant a different historical role.
    let mut bad = original;
    let JournalData::SessionParticipantJoined(ref mut join) = bad.data else {
        unreachable!()
    };
    join.participant.role = "host".into();
    let crossed = bad.seal([9, 11, 101], 1, at).unwrap();
    w.journal
        .write(move |tx| tx.append_session_facts(&[crossed]))
        .await
        .unwrap();
    drop(w);
    let reopened = writer(&path);
    reopened.delivery.prepare();
    assert!(reopened
        .recover(room(), SessionId::new("call").unwrap(), 101, || true)
        .await
        .is_err());
    assert!(reopened
        .delivery
        .events
        .get()
        .unwrap()
        .lock()
        .sessions
        .is_empty());
}

#[path = "tests/native.rs"]
mod native;

#[tokio::test]
async fn session_end_settlement_binds_each_joined_appearance_before_the_original() {
    use crate::session_runtime::membership_journal::tests::{accept, admission, req};
    for case in ["ok", "interrupted", "missing", "wrong", "repeated"] {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("end.sqlite");
        let w = writer(&path);
        w.delivery.prepare();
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
        let mut grant = admission(&d, 1, false);
        grant.record_retention = Some(Default::default());
        let at = grant.occurred_ms;
        append(&w, &d, appearance(&w, &d, "spf_ready", at), at)
            .await
            .unwrap();
        let command = req(
            "end",
            Some(1),
            Action::End {
                reason_code: 0,
                reason: "done".into(),
            },
        );
        let Stage::Append(_, stamp, mut fact, _, intent) = w
            .turn()
            .stage(&w.runtime, grant.clone(), command.clone(), Some(&w))
            .unwrap()
        else {
            panic!("new End")
        };
        let events = w
            .delivery
            .end_departures(&grant, &w.views, &command, &intent)
            .unwrap();
        assert_eq!(events.len(), 1, "only a committed appearance can leave");
        assert!(
            matches!(&events[0].data, JournalData::SessionParticipantLeft(v)
            if v.participant_id == "pid1" && v.membership_epoch == 1 && v.reason == "all-connections-ended")
        );
        fact.deliveries.sort_unstable_by_key(|d| d.recipient_k);
        if case == "ok" {
            end_size_boundary(&fact, &events[0], false);
            end_size_boundary(&fact, &events[0], true);
            assert!(stamp.end_issue().is_none());
        }
        let (frozen, mut rows) = end_attempt::freeze(&fact, &events, None).unwrap();
        let issue = end_attempt::issue_bound(
            &w.journal,
            &fact,
            &stamp,
            w.clock,
            end_attempt::Release::Core,
            None,
            &frozen,
            || true,
        )
        .await
        .unwrap();
        assert_eq!(issue.data_statements(), 1);
        if case != "interrupted" {
            end_attempt::settle_bound(&w.journal, &mut fact, &stamp, &frozen).unwrap();
            let mut changed = events[0].clone();
            if let JournalData::SessionParticipantLeft(left) = &mut changed.data {
                left.fact_id = "spf_crossed".into();
                if case == "wrong" {
                    left.membership_epoch += 1;
                }
            }
            let crossed = changed.seal([9, 11, 101], 1, at).unwrap();
            match case {
                "wrong" => rows[0] = crossed,
                "missing" => rows.clear(),
                "repeated" => rows.push(crossed),
                _ => {}
            }
            rows.push(fact);
            let receipt = w
                .journal
                .write(move |tx| tx.append_session_facts(&rows))
                .await
                .unwrap();
            assert_eq!(receipt.cost.data_statements(), 2);
        }
        drop(w);
        let mut restored = writer(&path);
        let catalog = Catalog::load(&restored.journal).await;
        if !matches!(case, "ok" | "interrupted") {
            assert!(catalog.is_err(), "{case} departure accepted");
            continue;
        }
        restored.catalog = Arc::new(catalog.unwrap());
        restored.delivery.prepare();
        restored
            .recover(room(), SessionId::new("call").unwrap(), 101, || true)
            .await
            .unwrap();
        assert_eq!(restored.views.session("call").unwrap().state, "ended");
        assert!(restored.delivery.current_event(&events[0]));
        let rows = restored
            .journal
            .read(|r| r.session_recovery(5, 4))
            .await
            .unwrap()
            .value;
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].fact.subject_kind, SUBJECT_LIFECYCLE);
        assert_eq!(rows[1].fact.subject_kind, SUBJECT_SESSION);
    }
}

// Charge a real departure at exactly the budget and one byte over. The
// private draft below isolates the two changing arrays in Store's envelope.
// The mounted Task tests exercise the signed envelope and actual recovery.
fn end_size_boundary(original: &Fact, event: &Published, paired: bool) {
    use connect_durable::session_journal::{MAX_BATCH_BYTES, SUBJECT_TASK_EFFECT};
    let mut parent = original.clone();
    let mut body: Body = serde_json::from_slice(&parent.body).unwrap();
    let max = [u8::MAX; 32];
    let mut draft = None;
    let mut receipt_bytes = 0;
    if paired {
        body.task_intent = Some("session-end".into());
        parent.body = serde_jcs::to_vec(&body).unwrap();
        let mut task = parent.clone();
        task.subject_kind = SUBJECT_TASK_EFFECT;
        task.session_k = None;
        task.deliveries.clear();
        task.phase = Phase::Immediate {
            mutation_id: format!("task_effect_{}", "0".repeat(64)),
            digest: [0; 32],
        };
        let envelope = |digest: [u8; 32], witness: [u8; 32]| {
            serde_json::to_vec(&serde_json::json!({
                "decision": { "paired": [parent.subject_k, parent.occurred_ms, digest] },
                "witness": witness,
            }))
            .unwrap()
        };
        task.body = envelope(max, max);
        receipt_bytes = task.append_bytes();
        task.body = envelope(Sha256::digest(&parent.body).into(), [0; 32]);
        assert!(receipt_bytes > task.append_bytes());
        draft = Some(task);
    }
    let mut settled = parent.clone();
    body.end_witness = Some(max);
    settled.body = serde_json::to_vec(&body).unwrap();
    settled.phase = Phase::Settlement {
        original_seq: 1,
        attempt_seq: 2,
        terminal: true,
    };
    let row = event
        .seal([9, 11, 101], parent.actor_k, parent.occurred_ms)
        .unwrap();
    let padding = MAX_BATCH_BYTES - row.append_bytes() - settled.append_bytes() - receipt_bytes;
    // The previous check counted the original parent and no Task body.
    // Even the oversized settlement fit that weaker budget.
    assert!(row.append_bytes() + padding + 1 + parent.append_bytes() <= MAX_BATCH_BYTES);
    let mut event = event.clone();
    let grow = |event: &mut Published, count: usize| {
        let JournalData::SessionParticipantLeft(left) = &mut event.data else {
            unreachable!()
        };
        left.fact_id.push_str(&"x".repeat(count));
    };
    grow(&mut event, padding);
    end_attempt::freeze(&parent, std::slice::from_ref(&event), draft.as_ref()).unwrap();
    grow(&mut event, 1);
    assert!(matches!(
        end_attempt::freeze(&parent, &[event], draft.as_ref()),
        Err(Refusal::Capacity)
    ));
}

#[tokio::test]
async fn recovered_oversized_session_can_shrink_before_publishing_another_appearance() {
    use crate::session_runtime::membership_journal::tests::{admission, end_boundary, req};
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("older-room.sqlite");
    let (d, limit, command) = end_boundary();
    let w = writer(&path);
    // Recreate the pre-reservation journal using the actual staged
    // membership fact. Live admission would now reject this opening.
    let Stage::Append(_, _, mut fact, _, _) = w
        .turn()
        .stage(&w.runtime, admission(&d, 1, true), command, Some(&w))
        .unwrap()
    else {
        panic!("new invitation")
    };
    fact.deliveries
        .sort_unstable_by_key(|delivery| delivery.recipient_k);
    w.journal
        .write(move |tx| tx.append_session_facts(&[fact]))
        .await
        .unwrap();
    drop(w);
    let w = writer(&path);
    w.delivery.prepare();
    w.recover(d.clone(), SessionId::new("call").unwrap(), 101, || true)
        .await
        .unwrap();
    let at = admission(&d, 1, false).occurred_ms;
    assert_eq!(
        append(&w, &d, appearance(&w, &d, "spf_too_many", at), at).await,
        Err(Refusal::Capacity)
    );
    assert!(w
        .journal
        .read(|r| r.session_recovery(1, 1))
        .await
        .unwrap()
        .value
        .is_empty());
    // A rejection reduces potential appearances by one. The former
    // invitee remains an End recipient, so the batch now fits exactly.
    w.execute(
        admission(&d, 2, false),
        req(
            "reject",
            Some(0),
            Action::Reject {
                reason: "declined".into(),
                reason_code: 0,
            },
        ),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    assert_eq!(
        limit * limit,
        connect_durable::session_journal::MAX_DELIVERIES
    );
    append(&w, &d, appearance(&w, &d, "spf_ready", at), at)
        .await
        .unwrap();
}
