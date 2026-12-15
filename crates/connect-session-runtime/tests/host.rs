#![allow(clippy::unwrap_used)] // Panics are deliberate assertions in these tests.
//! A held Store never delays media: fences, drains and retirements reach the
//! adapter in the same turn, and established routes keep flowing while a
//! durable write is outstanding.
use connect_session_runtime::*;
use std::sync::Mutex;

/// Test fixture: publish a full permit for the participant (as the
/// membership owner would once it is present), then attach through the
/// gate.
trait AdmitForTest {
    fn admit_attachment(
        &mut self,
        connection: ConnectionId,
        participant: ParticipantId,
    ) -> Result<u64, MoveError>;
}

impl AdmitForTest for Session {
    fn admit_attachment(
        &mut self,
        connection: ConnectionId,
        participant: ParticipantId,
    ) -> Result<u64, MoveError> {
        if self.permit_of(&participant).is_none() {
            self.permit_for_test(
                &participant,
                Some(Permit {
                    epoch: 1,
                    may_send: true,
                    may_receive: true,
                }),
            );
        }
        self.attach(connection, participant)
    }
}

fn c(s: &str) -> ConnectionId {
    ConnectionId::new(s).unwrap()
}
fn p(s: &str) -> ParticipantId {
    ParticipantId::new(s).unwrap()
}
fn o(s: &str) -> OriginalId {
    OriginalId::new(s).unwrap()
}
fn key(direction: Direction, track: &str) -> TrackKey {
    TrackKey {
        track: TrackId::new(track).unwrap(),
        direction,
    }
}
fn e(source: &str, receiver: &str) -> Edge {
    Edge {
        source: c(source),
        receiver: c(receiver),
        track: TrackId::new("audio").unwrap(),
    }
}

/// Records the order effects arrive in. The Store lane is held: its writes
/// are queued and never completed.
#[derive(Default)]
struct Recorder {
    log: Mutex<Vec<(Lane, Effect)>>,
}
impl Recorder {
    fn take(&self) -> Vec<(Lane, Effect)> {
        std::mem::take(&mut *self.log.lock().unwrap())
    }
}
impl Dispatch for Recorder {
    fn media(&self, _: SlotRef, effect: Effect) {
        self.log.lock().unwrap().push((Lane::Media, effect));
    }
    fn runnable(&self, _: SlotRef, original: OriginalId) {
        self.log
            .lock()
            .unwrap()
            .push((Lane::Owner, Effect::Runnable { original }));
    }
    fn store(&self, _: SlotRef, effect: Effect) {
        self.log.lock().unwrap().push((Lane::Store, effect));
    }
    fn notice(&self, _: SlotRef, effect: Effect) {
        self.log.lock().unwrap().push((Lane::Notice, effect));
    }
}

fn host_with_call() -> (Host<Recorder>, SlotRef) {
    let host = Host::new(Runtime::new(2, 16), Recorder::default());
    let slot = host
        .runtime()
        .open(SessionKey {
            tenant: TenantId::new("t").unwrap(),
            session: SessionId::new("s").unwrap(),
        })
        .unwrap();
    host.turn(slot, 0, |s| {
        s.admit_attachment(c("laptop"), p("alice")).unwrap();
        s.admit_attachment(c("phone"), p("alice")).unwrap();
        s.admit_attachment(c("bob"), p("bob")).unwrap();
        s.subscribe(e("laptop", "bob")).unwrap();
        s.subscribe(e("bob", "laptop")).unwrap();
        ((), Vec::new())
    })
    .unwrap();
    (host, slot)
}

fn durable_replace() -> MoveRequest {
    MoveRequest {
        engagement: connect_session_runtime::SessionEngagement::Active,
        expected_revision: 1,
        original: o("r1"),
        digest: "d1".into(),
        variant: MoveVariant::ReplaceAttachment {
            participant: p("alice"),
            old: c("laptop"),
            new: c("phone"),
        },
        required: vec![
            key(Direction::Receive, "audio"),
            key(Direction::Send, "audio"),
        ],
        deadline: 1_000,
        drain: Some(DrainPolicy { duration: 500 }),
        durable: true,
        successor_may_receive: [c("bob")].into(),
    }
}

fn route_set(host: &Host<Recorder>, slot: SlotRef) -> Vec<(String, String)> {
    host.runtime()
        .read(slot, |s| {
            s.edges()
                .map(|e| (e.source.to_string(), e.receiver.to_string()))
                .collect()
        })
        .unwrap()
}

#[test]
fn every_effect_has_one_lane() {
    let cases = [
        (
            Effect::FenceSenders {
                senders: vec![c("a")],
            },
            Lane::Media,
        ),
        (Effect::Runnable { original: o("x") }, Lane::Owner),
        (
            Effect::RecordIntent {
                original: o("x"),
                digest: "d".into(),
            },
            Lane::Store,
        ),
        (
            Effect::Schedule {
                original: o("x"),
                at: 1,
                timer: TimerKind::Drain,
            },
            Lane::Timer,
        ),
    ];
    for (effect, lane) in cases {
        assert_eq!(effect.lane(), lane, "{effect:?}");
    }
}

#[test]
fn held_store_leaves_established_media_untouched_and_the_receipt_pending() {
    let (host, slot) = host_with_call();
    let before = route_set(&host, slot);
    host.turn(slot, 0, |s| match s.admit(durable_replace()).unwrap() {
        AdmitOutcome::Accepted(effects) => ((), effects),
        other => panic!("{other:?}"),
    })
    .unwrap();
    let routed = host.dispatch().take();
    assert!(
        routed.iter().all(|(lane, _)| *lane == Lane::Store),
        "a durable admission asks only the Store for its reservation: {routed:?}"
    );
    // The Store never answers. Nothing is prepared, the old media keeps
    // flowing and status reads the in-memory receipt.
    assert_eq!(route_set(&host, slot), before);
    let state = host
        .runtime()
        .read(slot, |s| s.receipt(&o("r1")).unwrap().state.clone())
        .unwrap();
    assert!(!state.is_terminal(), "{state:?}");
    // At the preparation deadline the move ends without touching media.
    assert_eq!(host.tick(1_000).unwrap(), 1);
    let expired = host.dispatch().take();
    assert!(expired.iter().all(|(lane, _)| *lane == Lane::Store));
    assert_eq!(route_set(&host, slot), before);
}

#[test]
fn media_effects_are_routed_before_durable_ones_in_the_same_turn() {
    let (host, slot) = host_with_call();
    let plan = host
        .turn(slot, 0, |s| {
            let mut request = durable_replace();
            request.durable = false;
            let AdmitOutcome::Accepted(mut effects) = s.admit(request).unwrap() else {
                panic!()
            };
            let generation = effects
                .iter()
                .find_map(|e| match e {
                    Effect::Prepare { generation, .. } => Some(*generation),
                    _ => None,
                })
                .unwrap();
            for k in [
                key(Direction::Receive, "audio"),
                key(Direction::Send, "audio"),
            ] {
                effects.extend(s.observe_ready(&o("r1"), &k, generation).1);
            }
            (s.begin_cut(&o("r1"), 10).unwrap(), effects)
        })
        .unwrap();
    let first = host.dispatch().take();
    let lanes: Vec<Lane> = first.iter().map(|(l, _)| *l).collect();
    // Ephemeral preparation emits no journal reservation. Publication
    // below still arms the actual drain before the settlement reaches SQL.
    assert_eq!(lanes, vec![Lane::Media, Lane::Owner]);

    host.turn(slot, 0, |s| {
        (
            (),
            s.complete_cut(&plan.attempt, CutOutcome::Published, 100)
                .unwrap(),
        )
    })
    .unwrap();
    let published = host.dispatch().take();
    let first_durable = published
        .iter()
        .position(|(l, _)| *l == Lane::Store)
        .expect("the outcome is recorded");
    assert!(
        published[..first_durable]
            .iter()
            .any(|(_, e)| matches!(e, Effect::ArmDrain { .. })),
        "the drain is armed before the durable record: {published:?}"
    );
    assert!(published[first_durable..]
        .iter()
        .all(|(l, _)| *l != Lane::Media));
}

#[test]
fn closing_a_session_fences_media_before_settling() {
    let (host, slot) = host_with_call();
    host.turn(slot, 0, |s| match s.admit(durable_replace()).unwrap() {
        AdmitOutcome::Accepted(effects) => ((), effects),
        other => panic!("{other:?}"),
    })
    .unwrap();
    host.dispatch().take();
    host.close(slot).unwrap();
    let closed = host.dispatch().take();
    assert!(
        matches!(closed.first(), Some((Lane::Media, Effect::FenceRoutes { removed, .. })) if removed.len() == 2),
        "{closed:?}"
    );
    assert!(closed.iter().any(|(l, _)| *l == Lane::Store));
    assert_eq!(host.runtime().read(slot, |_| ()), Err(RuntimeError::Stale));
}
