//! What happens to a Session between a handoff's switch and its record.
use super::super::tests::{accept, admission, first, req, room, slot, writer};
use super::*;
use connect_session_runtime::membership::{PresenceState, RevocationCause};
use std::{future::Future, pin::Pin, task::Poll};

/// A call of id1 and id2 at revision 1.
async fn call(w: &Writer) -> Arc<Directory> {
    w.delivery.prepare();
    let d = room();
    first(w, &d).await;
    w.execute(
        admission(&d, 2, false),
        req("accept", Some(0), accept()),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    d
}

/// id1 hands over to id2. Core has made the switch.
async fn switch(w: &Writer) -> SwitchTurn {
    let until = Instant::now() + std::time::Duration::from_secs(5);
    w.switch_turn("move", "call", 1, until).await.unwrap()
}

fn effect() -> connect_store::ConfirmedTopology {
    connect_store::ConfirmedTopology {
        session: "call".into(),
        conversation: "room".into(),
        issuer: "id1".into(),
        record: "move".into(),
        control: Some(connect_store::ConfirmedControl {
            cancellation: None,
            action: "session.handoff".into(),
            operation: "handoff-op".into(),
            participant: "pid1".into(),
            epoch: 1,
            previous: 2,
            original_digest: "a".repeat(64),
            result: serde_json::json!({"session_revision":2}),
            preparing: false,
        }),
        base: 1,
        handoff: Some(connect_store::ConfirmedHandoff {
            retirements: vec![],
            conversation_revision: None,
            incoming: "pid2".into(),
            epoch: 1,
            role: "agent".into(),
            outgoing: "pid1".into(),
            prior_epoch: 1,
            leave: false,
        }),
    }
}

async fn record(w: &Writer, d: &Arc<Directory>) {
    let mut staged = w.test_movement(d, effect()).unwrap();
    let mut group = vec![staged.fact.clone()];
    group.extend(effect().progress(&staged.fact).unwrap());
    staged.precommit.take().unwrap()().unwrap();
    let seq = w
        .journal
        .write(move |tx| tx.append_session_facts(&group))
        .await
        .unwrap()
        .value[0];
    staged.finish.take().unwrap()(Ok(Some(seq))).unwrap();
}

/// Let it run until it waits, and say whether it does.
async fn waits<T>(work: &mut Pin<&mut impl Future<Output = T>>) -> bool {
    for _ in 0..50 {
        let done = std::future::poll_fn(|cx| Poll::Ready(work.as_mut().poll(cx).is_ready())).await;
        if done {
            return false;
        }
        tokio::task::yield_now().await;
    }
    true
}

fn permitted(w: &Writer) -> Vec<String> {
    w.runtime
        .read(slot(w), |s| {
            s.permits().map(|(id, _)| id.as_str().to_owned()).collect()
        })
        .unwrap()
}

fn state(w: &Writer, who: &str) -> PresenceState {
    let who = ParticipantId::new(who).unwrap();
    w.runtime
        .read_membership(slot(w), |m| m.presence(&who).unwrap().state)
        .unwrap()
}

fn revision(w: &Writer) -> u64 {
    w.views.session("call").unwrap().topology_revision
}

async fn remove(w: &Writer, d: &Arc<Directory>, who: &str) -> Result<(), Refusal> {
    w.withdraw(
        d,
        &Original {
            id: OriginalId::new("removal").unwrap(),
            digest: "original".into(),
        },
        &IdentityId::new(who).unwrap(),
        RevocationCause::IdentityRevoked,
        1_765_432_100_100,
        |_, _| {},
    )
    .await
}

#[tokio::test]
async fn a_removal_right_after_the_switch_follows_its_record_also_after_a_restart() {
    // The new agent, and the one who asked for the handoff.
    for (who, pid, other) in [("id2", "pid2", "pid1"), ("id1", "pid1", "pid2")] {
        let tmp = tempfile::tempdir().unwrap();
        let w = writer(&tmp.path().join("removal.sqlite"));
        let d = call(&w).await;
        let turn = switch(&w).await;
        {
            let removal = remove(&w, &d, who);
            tokio::pin!(removal);
            assert!(waits(&mut removal).await, "{who}: did not wait");
            assert_eq!(permitted(&w), [other], "{who}: silent before any record");
            assert_eq!(revision(&w), 1);
            record(&w, &d).await;
            assert_eq!(permitted(&w), [other], "{who}: silent through the record");
            removal.await.unwrap();
        }
        drop(turn);
        assert_eq!(revision(&w), 3, "{who}");
        assert_eq!(state(&w, pid), PresenceState::Removed);
        assert_eq!(permitted(&w), [other]);
        Catalog::load_registered(&w.journal, 3)
            .await
            .unwrap_or_else(|_| panic!("{who}: the journal does not open again"));
    }
}

#[tokio::test]
async fn every_way_a_switch_ends_lets_the_next_change_go_on() {
    for way in ["recorded", "never recorded", "not saved", "unknown"] {
        let tmp = tempfile::tempdir().unwrap();
        let w = writer(&tmp.path().join("ways.sqlite"));
        let d = call(&w).await;
        let turn = switch(&w).await;
        let removal = remove(&w, &d, "id2");
        tokio::pin!(removal);
        assert!(waits(&mut removal).await, "{way}: did not wait");
        match way {
            "recorded" => record(&w, &d).await,
            "not saved" | "unknown" => {
                let mut staged = w.test_movement(&d, effect()).unwrap();
                staged.precommit.take().unwrap()().unwrap();
                let saved = if way == "unknown" {
                    Err(connect_protocol::Error::storage())
                } else {
                    Ok(None)
                };
                let settled = staged.finish.take().unwrap()(saved);
                assert_eq!(settled.is_err(), way == "unknown");
                // It may be asked again, so nobody goes past it yet.
                assert!(waits(&mut removal).await, "{way}: went past the switch");
            }
            _ => {}
        }
        // The task that made the switch ends.
        drop(turn);
        let limit = std::time::Duration::from_secs(5);
        let removed = tokio::time::timeout(limit, removal)
            .await
            .unwrap_or_else(|_| panic!("{way}: waits for ever"));
        assert_eq!(permitted(&w), ["pid1"], "{way}");
        if way == "unknown" {
            assert_eq!(removed, Err(Refusal::Unavailable), "{way}");
        } else {
            removed.unwrap();
            let expected = if way == "recorded" { 3 } else { 2 };
            assert_eq!(revision(&w), expected, "{way}");
        }
    }
}

#[tokio::test]
async fn an_end_or_a_leave_right_after_the_switch_is_silent_at_once_and_follows_it() {
    for ends in [true, false] {
        let tmp = tempfile::tempdir().unwrap();
        let w = writer(&tmp.path().join("ends.sqlite"));
        let d = call(&w).await;
        let turn = switch(&w).await;
        let leaver = (!ends).then_some("pid1");
        let action = match leaver {
            None => Action::End {
                reason_code: 200,
                reason: "done".into(),
            },
            Some(id) => Action::Leave {
                participant_id: id.into(),
            },
        };
        let mut admitted = admission(&d, 1, false);
        // A command about another revision silences nobody.
        let hush = |expected| w.hush(&d, &admitted.actor, "call", Some(expected), leaver);
        assert!(hush(0).unwrap().is_none());
        assert_eq!(permitted(&w).len(), 2);
        admitted.follows = hush(1).unwrap();
        assert!(admitted.follows.is_some());
        let left: &[&str] = if ends { &[] } else { &["pid2"] };
        assert_eq!(permitted(&w), left, "sound goes on");
        let apply = w.execute(
            admitted,
            req("follows", Some(1), action),
            || true,
            |_, _| {},
        );
        tokio::pin!(apply);
        assert!(waits(&mut apply).await, "did not wait for the record");
        record(&w, &d).await;
        assert_eq!(permitted(&w), left, "the record gave sound back");
        let done = apply.await.unwrap();
        assert!(
            matches!(done, Outcome::Applied { revision: 3, .. }),
            "{done:?}"
        );
        drop(turn);
        assert_eq!(w.views.followed("id1", "follows"), Some(2));
        let asked = w.views.operation("id1", "follows").unwrap();
        assert_eq!(asked.expected_revision, Some(1), "the caller's own words");
        Catalog::load_registered(&w.journal, 3).await.unwrap();
    }
}

/// Another change holds the turn, a switch waits for it, and an end or a leave
/// comes behind both. No switch has begun when it asks whose sound to stop.
#[tokio::test]
async fn an_end_or_a_leave_behind_a_switch_that_has_not_begun_is_silent_when_it_begins() {
    for ends in [true, false] {
        let tmp = tempfile::tempdir().unwrap();
        let w = writer(&tmp.path().join("behind.sqlite"));
        let d = call(&w).await;
        let action = match ends {
            true => Action::End {
                reason_code: 200,
                reason: "done".into(),
            },
            false => Action::Leave {
                participant_id: "pid1".into(),
            },
        };
        let other = w.views.session_turn(&d, 101, "call").unwrap().unwrap();
        let other = other.lock_owned().await;
        let begins = switch(&w);
        tokio::pin!(begins);
        assert!(waits(&mut begins).await, "the switch did not wait");

        let request = req("behind", Some(1), action);
        let mut admitted = admission(&d, 1, false);
        admitted.silences = Silences::of(&request.action);
        let sound = admitted.silences.clone().unwrap();
        w.silence_now(&mut admitted, &request).unwrap();
        assert!(admitted.follows.is_none() && !sound.stopped());
        let apply = w.execute(admitted, request, || true, |_, _| {});
        tokio::pin!(apply);
        assert!(waits(&mut apply).await, "did not wait for the other change");
        assert_eq!(
            permitted(&w).len(),
            2,
            "silent for a change that is no switch"
        );

        drop(other);
        let turn = begins.await;
        assert!(waits(&mut apply).await, "did not wait for the record");
        let left: &[&str] = if ends { &[] } else { &["pid2"] };
        assert_eq!(permitted(&w), left, "sound goes on until the record");
        assert!(sound.stopped(), "nobody would hang up if the end failed");
        record(&w, &d).await;
        let done = apply.await.unwrap();
        assert!(
            matches!(done, Outcome::Applied { revision: 3, .. }),
            "{done:?}"
        );
        drop(turn);
        let asked = w.views.operation("id1", "behind").unwrap();
        assert_eq!(asked.expected_revision, Some(1), "the caller's own words");
        Catalog::load_registered(&w.journal, 3).await.unwrap();
    }
}

#[tokio::test]
async fn a_switch_waits_for_an_end_that_came_first_and_then_does_not_start() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("first.sqlite"));
    let d = call(&w).await;
    let end = Action::End {
        reason_code: 200,
        reason: "done".into(),
    };
    w.execute(
        admission(&d, 1, false),
        req("end-first", Some(1), end),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    let until = Instant::now() + std::time::Duration::from_secs(5);
    assert!(w.switch_turn("move", "call", 1, until).await.is_err());
}

/// The leave is admitted and silent, and its own record fails. The person
/// does not come back, neither in this server nor after it starts again.
#[tokio::test]
async fn a_leave_whose_save_fails_does_not_bring_the_person_back_also_after_a_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("failed.sqlite");
    let w = writer(&path);
    let d = call(&w).await;
    let turn = switch(&w).await;
    let mut admitted = admission(&d, 1, false);
    admitted.follows = w
        .hush(&d, &admitted.actor, "call", Some(1), Some("pid1"))
        .unwrap();
    record(&w, &d).await;
    let leave = || Action::Leave {
        participant_id: "pid1".into(),
    };
    {
        let sql = rusqlite::Connection::open(&path).unwrap();
        let tables: Vec<String> = sql
            .prepare("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'durable%'")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(!tables.is_empty());
        for table in &tables {
            sql.execute_batch(&format!(
                "CREATE TRIGGER no_{table} BEFORE INSERT ON {table}
                 BEGIN SELECT RAISE(ABORT,'injected failure'); END;"
            ))
            .unwrap();
        }
        let request = req("leave", Some(1), leave());
        let left = w.execute(admitted, request, || true, |_, _| {}).await;
        assert!(left.is_err(), "{left:?}");
        assert_eq!(permitted(&w), ["pid2"], "the failure gave sound back");
        for table in &tables {
            sql.execute_batch(&format!("DROP TRIGGER no_{table}"))
                .unwrap();
        }
    }
    drop(turn);
    drop(w);

    let again = writer(&path);
    let session = SessionId::new("call").unwrap();
    again
        .recover(d.clone(), session, 101, || true)
        .await
        .unwrap();
    let who = ParticipantId::new("pid1").unwrap();
    let devices = again
        .runtime
        .read_membership(slot(&again), |m| {
            m.presence(&who).unwrap().connections.len()
        })
        .unwrap();
    assert_eq!(devices, 0, "the restart brought a device back");
    // Asked again, the leave is recorded.
    again
        .execute(
            admission(&d, 1, false),
            req("leave-again", Some(2), leave()),
            || true,
            |_, _| {},
        )
        .await
        .unwrap();
    assert_eq!(state(&again, "pid1"), PresenceState::Left);
}

/// The switch has the turn and has passed its checks. A removal starts before
/// the switch is entered, and finds none. The one who stays is shown a roster
/// when the switch begins, not when it is recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_switch_that_begins_just_before_a_removal_shows_the_others_a_roster_before_its_record() {
    use crate::{session_runtime::durable_open::TestStore, Service};
    use connect_protocol::membership::{MembershipAction, MembershipRequest};
    use std::time::Duration;
    let tmp = tempfile::tempdir().unwrap();
    let world = TestStore::create(&tmp.path().join("removal.sqlite"));
    let service = Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    service.activate_session_journal().await.unwrap();
    let cid = &world.conversation;
    let people = world.store.runtime_session_directory(cid).unwrap();
    let guest = people
        .members
        .iter()
        .find(|row| row.member.identity_id != world.owner)
        .unwrap();
    let guest = guest.member.participant_id.clone();
    let invite = Request {
        operation_id: "invite".into(),
        conversation_id: cid.clone(),
        session_id: "call".into(),
        by_participant: None,
        expected_revision: None,
        action: Action::Invite {
            participants: vec![guest.clone()],
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: serde_json::json!({"audio":["opus"]}),
        },
    };
    service
        .runtime_session_command(world.key.clone(), invite, None, None, || true)
        .await
        .unwrap();
    let server = service.canonical_runtime.get().unwrap();
    let w = server.membership_writer().unwrap();
    let d = w.delivery.directory("call").unwrap();
    let id = SessionId::new("call").unwrap();
    let k = w.lookup_address(&d, &id).unwrap().unwrap();
    let turn = w.views.session_turn(&d, k, "call").unwrap().unwrap();
    let turn = turn.lock_owned().await;
    let shown = || world.store.session_view(&world.key, cid, "call").is_ok();
    assert!(shown());

    let request = MembershipRequest {
        operation_id: "remove".into(),
        conversation_id: cid.clone(),
        expected_revision: people.revision,
        change: MembershipAction::Remove {
            participant_id: guest,
            reason: None,
        },
    };
    let removal = connect_protocol::Operation::Membership { request };
    let removal = tokio::spawn({
        let (service, key) = (service.clone(), world.key.clone());
        async move { service.execute(key, removal).await }
    });
    let reads = |wanted: bool, what: &'static str| async move {
        let arrived = async {
            while shown() != wanted {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let limit = tokio::time::timeout(Duration::from_secs(5), arrived).await;
        assert!(limit.is_ok(), "{what}");
    };
    reads(false, "the removal retires the roster").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!shown(), "no switch has begun yet");

    let base = w.views.session("call").unwrap().topology_revision;
    let begun = Held {
        session: "call".into(),
        base,
        recorded: Default::default(),
        turn,
    };
    w.host.turns.lock().unwrap().insert("move".into(), begun);
    w.host.switched.notify_waiters();
    reads(true, "the others wait for the record of the switch").await;
    assert_eq!(
        w.views.session("call").unwrap().topology_revision,
        base,
        "nothing is recorded yet"
    );
    // The switch ends, and the removal is recorded.
    drop(w.host.turns.lock().unwrap().remove("move"));
    let limit = Duration::from_secs(5);
    tokio::time::timeout(limit, removal)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    service.drain_canonical_runtime().await.unwrap();
}
