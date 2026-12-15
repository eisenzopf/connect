//! A later job may invalidate a first appearance before the group commits.
#![allow(clippy::unwrap_used)]
use super::*;
use std::future::{poll_fn, Future};
use std::sync::mpsc;
use std::task::Poll;
use std::time::Duration;

#[tokio::test]
async fn final_observation_guard_refuses_a_stale_flow_or_directory_before_publishing_a_join() {
    use crate::session_runtime::membership_journal::tests::{first, room, slot, writer};

    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("appearance.sqlite"));
    let d = room();
    w.delivery.prepare();
    first(&w, &d).await;
    let slot = slot(&w);
    let events = w.delivery.events.get().unwrap();
    let member = d.member("id1").unwrap();
    let event = Published {
        members: vec![member.clone()],
        terminal: false,
        loss_deadline_ms: None,
        retention: None,
        lineage: Vec::new(),
        data: JournalData::SessionParticipantJoined(SessionParticipantJoined {
            fact_id: "spf_first".into(),
            session: w.views.session("call").unwrap(),
            membership_epoch: member.epoch,
            participant: SessionJoinedParticipant {
                participant_id: member.participant.clone(),
                identity_id: member.identity.clone(),
                kind: member.kind.clone(),
                role: member.role.clone(),
                display_name: "Original name".into(),
                joined_at: 1_765_432_101,
            },
            via_connection: "device".into(),
        }),
    };
    let now = 1_765_432_101_000;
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
                    delivery
                        .events
                        .get()
                        .unwrap()
                        .lock()
                        .sessions
                        .get_mut("call")
                        .unwrap()
                        .generation += 1;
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
