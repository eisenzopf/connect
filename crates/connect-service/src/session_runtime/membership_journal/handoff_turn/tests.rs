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
async fn switch(w: &Writer) -> HandoffTurn {
    let until = Instant::now() + std::time::Duration::from_secs(5);
    w.handoff_turn("move", "call", 1, until).await.unwrap()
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
    assert!(w.handoff_turn("move", "call", 1, until).await.is_err());
}
