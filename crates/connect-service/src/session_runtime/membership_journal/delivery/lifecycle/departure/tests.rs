#![allow(clippy::unwrap_used)]
use super::*;

fn flow(public: &str, physical: u64) -> Arc<Flow> {
    Arc::new(Flow {
        connection: SessionActiveConnection {
            connid: public.into(),
            participant_id: "p".into(),
            transport: "quic".into(),
        },
        epoch: 7,
        generation: 13,
        physical,
        replaces: None,
        at: 10,
        expires: 100,
        capabilities: serde_json::json!({}),
    })
}

#[test]
fn only_the_confirmed_final_end_of_the_same_appearance_can_assert_termination() {
    let index = Arc::new(DeliveryIndex::default());
    index.prepare();
    let events = index.events.get().unwrap();
    let mut live = Live::default();
    live.joined.insert("p".into(), 7);
    live.flows.insert("a".into(), flow("one", 1));
    live.flows.insert("b".into(), flow("two", 3));
    events.restore("s", live);
    let ending = || index.track_end("s", "b", "two", "p", 7, 3).unwrap();
    let cause = || events.lock().sessions["s"].departures.get("p").copied();
    assert!(index
        .track_end("s", "a", "one", "p", 7, 1)
        .unwrap()
        .confirmed()
        .is_none());
    assert_eq!(cause(), None);
    assert!(index.track_end("s", "b", "two", "p", 8, 3).is_none());
    assert!(index.track_end("s", "b", "two", "p", 7, 2).is_none());
    assert!(index.track_end("s", "b", "one", "p", 7, 3).is_none());
    let pending = ending();
    index.disconnected("s", &ConnectionId::new("b").unwrap(), 13);
    assert!(events.lock().sessions["s"].ending.contains_key("b"));
    drop(pending);
    assert_eq!(cause(), None);
    let put = |f| {
        events
            .lock()
            .sessions
            .get_mut("s")
            .unwrap()
            .flows
            .insert("b".into(), f);
    };
    put(flow("two", 3));
    let stale = ending();
    put(flow("successor", 4));
    assert!(stale.confirmed().is_none());
    assert_eq!(cause(), None);
    let last = index.track_end("s", "b", "successor", "p", 7, 4).unwrap();
    index.disconnected("s", &ConnectionId::new("b").unwrap(), 13);
    let mut receipt = last.confirmed().unwrap();
    assert_eq!(cause(), Some((7, Departure::Ended)));
    assert!(matches!(
        receipt.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    events.lock().sessions.get_mut("s").unwrap().retire();
    assert!(matches!(
        receipt.try_recv(),
        Err(oneshot::error::TryRecvError::Closed)
    ));
    assert_eq!(Departure::Ended.reason(), "all-connections-ended");
}

#[tokio::test]
async fn exact_successor_preserves_the_appearance_before_the_end_wait_is_polled() {
    let index = Arc::new(DeliveryIndex::default());
    index.prepare();
    let events = index.events.get().unwrap();
    let mut live = Live::default();
    live.joined.insert("p".into(), 7);
    live.record_flow("a".into(), flow("old", 3));
    events.restore("s", live);
    let last = index.track_end("s", "a", "old", "p", 7, 3).unwrap();
    index.disconnected("s", &ConnectionId::new("a").unwrap(), 13);
    let mut wait = last.confirmed().unwrap();
    let successor = |epoch, physical, predecessor: &str| {
        let mut next = flow("new", physical);
        let f = Arc::get_mut(&mut next).unwrap();
        f.epoch = epoch;
        f.replaces = Some(predecessor.into());
        events
            .lock()
            .sessions
            .get_mut("s")
            .unwrap()
            .record_flow("b".into(), next);
    };
    successor(8, 4, "old");
    successor(7, 3, "old");
    successor(7, 4, "other");
    events
        .lock()
        .sessions
        .get_mut("s")
        .unwrap()
        .appearance_settled("p", 8);
    assert_eq!(
        events.lock().sessions["s"].departures["p"],
        (7, Departure::Ended)
    );
    assert!(matches!(
        wait.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    successor(7, 4, "old");
    tokio::time::timeout(Duration::from_secs(1), wait)
        .await
        .unwrap()
        .unwrap();
    let q = events.lock();
    assert_eq!(q.sessions["s"].joined["p"], 7);
    assert!(q.sessions["s"].departures.is_empty());
    assert!(q.sessions["s"].end_receipts.is_empty());
}

#[test]
fn transfers_and_withdrawals_only_close_the_correlated_outgoing_epoch() {
    let index = DeliveryIndex::default();
    index.prepare();
    let events = index.events.get().unwrap();
    let mut live = Live::default();
    live.joined.insert("out".into(), 7);
    live.joined.insert("in".into(), 3);
    events.restore("s", live);
    let movement = |leave, prior_epoch| connect_store::ConfirmedTopology {
        conversation: "room".into(),
        session: "s".into(),
        issuer: "owner".into(),
        record: "handoff".into(),
        control: Some(connect_store::ConfirmedControl {
            cancellation: None,
            action: "session.handoff".into(),
            operation: "handoff-op".into(),
            participant: "pid1".into(),
            epoch: 1,
            previous: 2,
            original_digest: "a".repeat(64),
            result: serde_json::json!({"session_revision":5}),
            preparing: true,
        }),
        base: 4,
        handoff: Some(connect_store::ConfirmedHandoff {
            retirements: Vec::new(),
            conversation_revision: None,
            outgoing: "out".into(),
            prior_epoch,
            incoming: "in".into(),
            epoch: 3,
            role: "participant".into(),
            leave,
        }),
    };
    let remove = |pid: &str, epoch| Change::ParticipantRemoved {
        participant: ParticipantId::new(pid).unwrap(),
        epoch,
        ending: None,
    };
    index.transfer_departure(&movement(false, 7)).unwrap();
    index.transfer_departure(&movement(true, 6)).unwrap();
    index.roster_departure("s", &remove("in", 2)).unwrap();
    assert!(events.lock().sessions["s"].departures.is_empty());
    index.transfer_departure(&movement(true, 7)).unwrap();
    index.roster_departure("s", &remove("out", 7)).unwrap();
    index.roster_departure("s", &remove("in", 3)).unwrap();
    let queue = events.lock();
    assert_eq!(
        queue.sessions["s"].departures["out"],
        (7, Departure::Transfer)
    );
    assert_eq!(queue.sessions["s"].departures["in"], (3, Departure::Kicked));
    assert_eq!(Departure::Transfer.reason(), "transferred-out");
}

/// A connection may be told gone more than once, and by somebody who still
/// holds an older generation of it. Only the first word for the generation
/// that is current changes anything.
#[test]
fn a_connection_told_gone_counts_once_and_only_for_its_current_generation() {
    let index = Arc::new(DeliveryIndex::default());
    index.prepare();
    let events = index.events.get().unwrap();
    let mut live = Live::default();
    live.flows.insert("b".into(), flow("two", 3));
    events.restore("s", live);
    let b = ConnectionId::new("b").unwrap();
    let state = || {
        let queue = events.lock();
        let live = &queue.sessions["s"];
        (live.flows.contains_key("b"), live.generation)
    };
    let (_, start) = state();
    index.disconnected("s", &b, 12);
    assert_eq!(state(), (true, start), "an older generation");
    index.disconnected("s", &b, 13);
    assert_eq!(state(), (false, start + 1), "the current generation");
    index.disconnected("s", &b, 13);
    assert_eq!(state(), (false, start + 1), "told again");
}
