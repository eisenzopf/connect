//! RT-0/4/8/12, SDK-027, TX-021. One process owns both SQL probes.
//! Exercise public calls with a pre-mount room and a journal-created room.
//! The independent file connection only checks durable postconditions.
#![allow(clippy::unwrap_used)]

use connect_protocol::{
    conversations::CreateRequest,
    messages::{HistoryQuery, MessageDraft},
    Limits, Operation, Outcome,
};
use connect_store::{
    native_handoff_pilot_for_test::{snapshot, statement_probe::Probe, PilotRun, SqlCounts},
    Scope, Store,
};
use rusqlite::Connection;
use std::{sync::Barrier, time::Instant};

const PER_ROOM: usize = 65;
const PAGE: usize = 7;

struct Meter {
    store: PilotRun,
    durable: Probe,
}

impl Meter {
    fn measure<T>(&self, phase: &str, run: impl FnOnce() -> T) -> (T, SqlCounts) {
        let before = snapshot();
        let (base, triggers) = self.store.vm_progress_and_triggers();
        self.durable.take();
        let worker = self.durable.vm_progress();
        let start = Instant::now();
        let value = run();
        let elapsed_us = start.elapsed().as_micros();
        let (progress, markers) = self.store.vm_progress_and_triggers();
        let sql = snapshot().since(before);
        let markers = markers - triggers;
        let bodies = sql.nested.checked_sub(markers).unwrap();
        eprintln!(
            "{phase} elapsed_us={elapsed_us} store={sql:?} trigger_markers={markers} \
             nested_statements={bodies} executed={} store_vm_progress={} \
             durable={:?} durable_vm_progress={}",
            sql.top_level() + bodies,
            progress - base,
            self.durable.take(),
            self.durable.vm_progress() - worker,
        );
        (value, sql)
    }
}

fn counts(store: &Store) -> (u64, u64, u64, u64, u64) {
    Connection::open(store.path())
        .unwrap()
        .query_row(
            "SELECT (SELECT count(*) FROM durable_journal_facts),
                (SELECT count(*) FROM durable_journal_deliveries),
                (SELECT count(*) FROM messages),
                (SELECT count(*) FROM message_audiences),
                (SELECT count(*) FROM journal)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .unwrap()
}

fn send(store: &Store, owner: &str, room: &str, index: usize) {
    // Lexical order deliberately disagrees with commit order.
    let name = format!("m-{room}-{}", PER_ROOM - index);
    let mut message = MessageDraft::text_all(&name);
    message.msg_id = Some(name.clone());
    let result = store
        .execute(
            owner,
            &Operation::Send {
                request_id: format!("send-{name}"),
                conversation_id: room.into(),
                message,
            },
        )
        .unwrap();
    assert!(matches!(result, Outcome::Accepted { message_id, .. } if message_id == name));
}

fn page(
    store: &Store,
    key: &str,
    room: &str,
    cursor: Option<String>,
    start: usize,
) -> Option<String> {
    let result = store
        .message_history(
            key,
            room,
            &HistoryQuery {
                cursor,
                limit: Some(PAGE as u32),
                ..Default::default()
            },
        )
        .unwrap();
    let Outcome::History { messages, next } = result else {
        panic!("missing history page")
    };
    let end = PER_ROOM.min(start + PAGE);
    assert_eq!(messages.len(), end - start);
    for (index, message) in (start..end).zip(messages) {
        assert_eq!(message.conversation_id, room);
        assert_eq!(message.id, format!("m-{room}-{}", PER_ROOM - index));
    }
    assert_eq!(next.is_some(), start < PER_ROOM);
    next
}

#[test]
fn adopted_and_journal_rooms_keep_addressed_pages_and_replay_across_three_writer_epochs() {
    let meter = Meter {
        store: PilotRun::start_with_progress(),
        durable: Probe::start(),
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let store = Store::initialize(&path, Limits::default()).unwrap();
    let sender = store.create_identity("sender").unwrap().id;
    let old_peer = store.create_identity("old-peer").unwrap().id;
    let expiry = chrono::Utc::now().timestamp() + 3600;
    let owner = store.issue(&sender, Scope::operator(), expiry).unwrap();
    let prior = store.issue(&old_peer, Scope::operator(), expiry).unwrap();
    store.import_prior_room_for_test("prior", &sender, &old_peer);
    let (store, _) = meter.measure("adoption", || store.owned_for_test().unwrap());
    let new_peer = store.create_identity("new-peer").unwrap().id;
    let fresh = store.issue(&new_peer, Scope::operator(), expiry).unwrap();
    let outsider = store.create_identity("outsider").unwrap().id;
    let unrelated = store.issue(&outsider, Scope::operator(), expiry).unwrap();
    let Outcome::Conversation(new) = store
        .execute(
            &owner.id,
            &Operation::Create {
                request_id: "new-room".into(),
                request: CreateRequest::persistent(vec![new_peer.clone()]),
            },
        )
        .unwrap()
    else {
        panic!("missing new room")
    };
    let rooms = [("prior", &prior.id), (new.id.as_str(), &fresh.id)];
    store
        .check_native_handoff_pilot_sql_tracing_for_test()
        .unwrap();
    let calibration = meter.store.report();
    assert!(
        calibration.calibrated && calibration.traced_writers > 0 && calibration.traced_readers > 0
    );
    assert_eq!(calibration.calibration_writer_sql.nested, 2);
    meter.store.reset_after_calibration();

    let initial = counts(&store);
    let (_, writes) = meter.measure("interleaved sends", || {
        for index in 0..PER_ROOM {
            for (room, _) in rooms {
                let start = snapshot();
                send(&store, &owner.id, room, index);
                let append = snapshot().since(start);
                assert_eq!(
                    (append.dml, append.nested, append.other, append.with_cte),
                    (2, 0, 0, 0),
                    "{append:?}"
                );
            }
        }
    });
    let n = (PER_ROOM * rooms.len()) as u64;
    assert_eq!(writes.dml, n * 2);
    let committed = counts(&store);
    assert_eq!(
        committed,
        (
            initial.0 + n,
            initial.1 + n * 2,
            initial.2,
            initial.3,
            initial.4
        )
    );
    let cursors = rooms.map(|(room, key)| page(&store, key, room, None, 0).unwrap());
    drop(store);

    for epoch in 2..=3 {
        let (store, _) = meter.measure(&format!("cold open epoch {epoch}"), || {
            Store::open_owned_for_test(&path, Limits::default()).unwrap()
        });
        assert_eq!(counts(&store), committed);
        let before = meter.store.vm_progress_and_triggers();
        let durable_progress = meter.durable.vm_progress();
        let (_, reads) = meter.measure("concurrent continuation and directory reads", || {
            let gate = Barrier::new(rooms.len());
            std::thread::scope(|scope| {
                for ((room, key), first) in rooms.into_iter().zip(&cursors) {
                    let (store, gate) = (&store, &gate);
                    scope.spawn(move || {
                        let mut cursor = Some(first.clone());
                        gate.wait();
                        for start in (PAGE..PER_ROOM).step_by(PAGE) {
                            cursor = page(store, key, room, cursor, start);
                        }
                        assert!(page(store, key, room, cursor, PER_ROOM).is_none());
                    });
                }
            });
            for (alias, expected) in [("old-peer", &old_peer), ("new-peer", &new_peer)] {
                let result = store
                    .execute(
                        &owner.id,
                        &Operation::Resolve {
                            address: format!("connect:{alias}@local"),
                        },
                    )
                    .unwrap();
                assert!(matches!(result, Outcome::Identity(i) if &i.id == expected));
            }
            assert!(store
                .execute(
                    &owner.id,
                    &Operation::Resolve {
                        address: "connect:absent@local".into(),
                    }
                )
                .is_err_and(|e| e.code == "forbidden"));
            assert!(store
                .message_history(&fresh.id, "prior", &Default::default())
                .is_err_and(|e| e.code == "forbidden"));
            assert!(store
                .message_history(
                    &owner.id,
                    "prior",
                    &HistoryQuery {
                        cursor: Some(cursors[0].clone()),
                        ..Default::default()
                    }
                )
                .is_err_and(|e| e.code == "invalid-request"));
            let result = store.execute(&prior.id, &Operation::History {
                conversation_id: "prior".into(),
                after: Some(cursors[0].clone()),
                limit: 1,
            }).unwrap();
            assert!(matches!(result, Outcome::History { messages, .. }
                if messages.len() == 1 && messages[0].id == format!("m-prior-{}", PER_ROOM - PAGE)));
            // No ordinary journal slot exists. No legacy visibility scan is necessary.
            assert_eq!(committed.4, 0);
            let mut cursor = None;
            for (room, _) in rooms {
                let Outcome::Inbox { events, cursor: next } = store.execute(
                    &owner.id,
                    &Operation::Inbox { cursor, wait_ms: 0, limit: 1 },
                ).unwrap() else { panic!("missing sender inbox") };
                assert_eq!(events.len(), 1);
                assert_eq!(events[0].message.as_ref().unwrap().id, format!("m-{room}-{PER_ROOM}"));
                assert_eq!(next.as_ref(), Some(&events[0].cursor));
                cursor = next;
            }
            let result = store
                .execute(
                    &unrelated.id,
                    &Operation::Inbox {
                        cursor: None,
                        wait_ms: 0,
                        limit: 1,
                    },
                )
                .unwrap();
            assert!(matches!(result, Outcome::Inbox { events, .. } if events.is_empty()));
        });
        assert_eq!(reads.statements, 0, "{reads:?}");
        assert_eq!(meter.store.vm_progress_and_triggers(), before);
        assert_eq!(meter.durable.vm_progress(), durable_progress);
        let (_, replay) = meter.measure("replay original", || send(&store, &owner.id, "prior", 0));
        assert_eq!(
            (replay.dml, replay.nested, replay.with_cte, replay.other),
            (0, 0, 0, 0)
        );
        assert_eq!(counts(&store), committed);
        if epoch == 3 {
            measure_pairing(&meter, &store, &owner.id, &fresh.id, &new_peer);
            let actor = store.authenticate(&owner.token).unwrap();
            // A parked sibling unit has no ownership of either directory.
            let unrelated = store.runtime_journal_unit().unwrap();
            let retained = store.revalidate(&fresh.id).unwrap();
            store.resolve(&retained, "connect:old-peer@local").unwrap();
            page(&store, &fresh.id, &new.id, None, 0);
            drop(unrelated);
            store.revoke(&actor, &fresh.id).unwrap();
            assert_eq!(
                store
                    .resolve(&retained, "connect:old-peer@local")
                    .unwrap_err()
                    .code,
                "unauthorized"
            );
            assert!(store
                .message_history(
                    &fresh.id,
                    &new.id,
                    &HistoryQuery {
                        cursor: Some(cursors[1].clone()),
                        ..Default::default()
                    }
                )
                .is_err_and(|e| e.code == "unauthorized"));
            assert_eq!(
                page(&store, &prior.id, "prior", None, 0).as_ref(),
                Some(&cursors[0])
            );
        }
    }
}

fn measure_pairing(meter: &Meter, store: &Store, key: &str, peer_key: &str, peer: &str) {
    let measure = |name: &str, id: &str, request: &Operation, writes| {
        let (outcome, sql) = meter.measure(name, || store.execute(id, request).unwrap());
        assert_eq!(
            (sql.dml, sql.nested, sql.with_cte, sql.other),
            (writes, 0, 0, 0),
            "{name} {sql:?}"
        );
        if matches!(request, Operation::ContactState { .. }) {
            assert_eq!(sql.statements, 0, "{name} {sql:?}");
        }
        outcome
    };
    let start = Operation::ContactPairingStart {
        request_id: "measured-start".into(),
        peer_identity_id: peer.into(),
        expires_at: chrono::Utc::now().timestamp() + 300,
    };
    let original = measure("pairing start", key, &start, 1);
    assert_eq!(measure("pairing retry", key, &start, 0), original);
    let Outcome::ContactPairing(issued) = original else {
        panic!("missing start")
    };
    let finish = Operation::ContactPairingComplete {
        request_id: "measured-complete".into(),
        pairing_id: issued.id.clone(),
        challenge: issued.challenge.unwrap(),
    };
    let completed = measure("pairing complete", peer_key, &finish, 1);
    assert_eq!(measure("pairing replay", peer_key, &finish, 0), completed);
    let state = Operation::ContactState {
        peer_identity_id: peer.into(),
    };
    let before = measure("pairing state", key, &state, 0);
    let revoke = Operation::ContactPairingRevoke {
        request_id: "measured-revoke".into(),
        pairing_id: issued.id,
    };
    measure("pairing revoke", key, &revoke, 1);
    assert_ne!(measure("pairing revoked", key, &state, 0), before);
}
