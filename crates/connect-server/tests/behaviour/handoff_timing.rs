//! One local topology only: a direct, prepared, Session-scope Leave on signed
//! native QUIC with EdDSA and PCMU. The receiver clocks below observe RTP
//! arrival. Neither the first packet nor the operation reply dates Core's cut.
use super::*;
use replace_support::{http_as, topology_revision, wait_state, SESSION};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use tokio::time::{timeout, timeout_at};

const TARGET: &str = "prepared-successor";
const GAP: Duration = Duration::from_secs(1);
// Derive the SSRC once from the first mark, including across silence.
const OLD: u8 = AGENTS[0];
const NEW: u8 = AGENTS[1];
const PRIVATE: u8 = 0x43;
const RETIRED: u8 = 0x62;
const CURRENT: u8 = 0x53;
const QUIET: u8 = 0xff;

// The audio filter carries a few samples across a step in the input.
// These are the measured PCMU step responses for this fixture. Match
// every sample, including the edge, before attributing the packet.
// Neither private nor retired input has an allowed step response.
const EDGES: &[(u8, &[u8])] = &[
    (OLD, &[0x11, 0x11]),
    (BEFORE, &[0x33, 0x32]),
    (NEW, &[0x7e, 0x34, 0x22, 0x22]),
    (BEFORE, &[0x7e, 0x42, 0x30, 0x30]),
    // Completion may precede the first delivered frame on the new route.
    (AFTER, &[0x7f, 0x5f, 0x50, 0x50]),
    (CURRENT, &[0x7f, 0x60, 0x52, 0x52]),
    (CURRENT, &[0x23, 0x2f, 0x5c, 0x58, 0x52]),
    (AFTER, &[0x31, 0x3c, 0x55, 0x53]),
];

fn identify(data: &[u8]) -> Option<u8> {
    let silence = |byte: u8| matches!(byte, 0xff | 0x7f | 0xfe | 0x7e);
    let mark = *data.last()?;
    if data
        .iter()
        .all(|&b| b == mark || (silence(b) && silence(mark)))
    {
        return Some(mark);
    }
    EDGES.iter().find_map(|&(target, edge)| {
        (mark == target
            && data.starts_with(edge)
            && data[edge.len()..].iter().all(|&b| b == target))
        .then_some(target)
    })
}

#[test]
fn a_foreign_sample_at_any_offset_invalidates_the_step() {
    for &(target, edge) in EDGES {
        for prefix in [edge, &[][..]] {
            let mut packet = [target; 160];
            packet[..prefix.len()].copy_from_slice(prefix);
            assert_eq!(identify(&packet), Some(target));
            for at in 0..packet.len() {
                for forbidden in [PRIVATE, RETIRED] {
                    let mut mixed = packet;
                    mixed[at] = forbidden;
                    assert_eq!(identify(&mixed), None);
                }
            }
        }
    }
}

/// One event stream per local sender or receiver. Submission means that the
/// original QUIC client accepted the datagram, never that Core accepted it.
#[derive(Default)]
struct Packets {
    heard: Arrivals,
    changed: tokio::sync::Notify,
}

impl Packets {
    fn push(&self, at: Instant, mark: u8) {
        self.heard.lock().unwrap().push((at, mark));
        self.changed.notify_one();
    }

    /// Keep the PCMU media clock running even on the muted and retired
    /// legs. A failed submit cannot pass as a successful isolation check.
    async fn send(&self, client: &CanonicalClient, handle: u16, mark: &AtomicU8, epoch: Instant) {
        let ssrc = u32::from(mark.load(Ordering::Acquire) & 0x0f) + 0x0500_0000;
        let mut tick = tokio::time::interval_at(epoch, Duration::from_millis(20));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            let at = tick.tick().await;
            let sequence = (at.duration_since(epoch).as_millis() / 20) as u32 + 1;
            let sample = mark.load(Ordering::Acquire);
            let bytes = pack_rtp_datagram(&RtpDatagram {
                flags: 0,
                stream_local_id: handle,
                seq: sequence,
                rtp: RtpMediaPayload {
                    payload: vec![sample; 160].into(),
                    payload_type: 0,
                    sequence_number: sequence as u16,
                    timestamp: sequence.wrapping_mul(160),
                    ssrc,
                },
            })
            .unwrap();
            client
                .send_native_media_datagram(&bytes)
                .expect("failed to queue the original PCMU datagram");
            self.push(Instant::now(), sample);
        }
    }

    /// A single reader remains on the original peer across admission, the
    /// permission refusal, publication and replay. Reader loss cannot prove mute.
    async fn record(&self, client: &CanonicalClient) {
        let mut reader = client.claim_native_datagrams().unwrap();
        loop {
            let bytes = reader.receive().await.expect("lost the PCMU reader");
            let at = Instant::now();
            if let ObservedNativeMediaDatagram::Rtp(packet) =
                observe_native_media_datagram(&bytes).expect("invalid native datagram")
            {
                let frame = packet.rtp.into_packet();
                assert_eq!(frame.header.payload_type, 0, "expected PCMU");
                let data = frame.payload;
                assert_eq!(data.len(), 160);
                let mark = identify(&data).expect("mixed or partial PCMU marker");
                self.push(at, mark);
            }
        }
    }

    fn count(&self, mark: u8, since: Instant) -> usize {
        self.heard
            .lock()
            .unwrap()
            .iter()
            .filter(|&&(at, sample)| at >= since && sample == mark)
            .count()
    }

    async fn samples(&self, mark: u8, since: Instant, required: usize) {
        // One waiter per stream. notify_one retains a permit between the
        // snapshot and await, including on the very last requested frame.
        while self.count(mark, since) < required {
            self.changed.notified().await;
        }
    }

    fn only(&self, from: Instant, until: Instant, allowed: &[u8]) {
        for &(at, mark) in self.heard.lock().unwrap().iter() {
            if at >= from && at < until && !matches!(mark, 0xff | 0x7f | 0xfe | 0x7e) {
                assert!(allowed.contains(&mark), "unauthorized audio {mark:#x}");
            }
        }
    }
}

/// For the caller the speaker changes. In the reverse direction the caller
/// stays on the same handle and the listening peer changes. Count neither a
/// neutral packet nor a status timestamp as resumed speech.
fn direction(
    prior: (&Packets, u8),
    after: (&Packets, &[u8]),
    baseline: Instant,
    asked: Instant,
    observed: Instant,
) -> Value {
    let first = after
        .0
        .heard
        .lock()
        .unwrap()
        .iter()
        .find(|&&(at, mark)| at >= baseline && after.1.contains(&mark))
        .expect("no new speech")
        .0;
    assert!(first >= asked, "speech reached the new route prematurely");
    let before = of(&prior.0.heard, prior.1);
    let last = *before
        .iter()
        .rev()
        .find(|&&t| t < first && t >= baseline)
        .expect("no original speech");
    let gap = first - last;
    assert!(gap <= GAP, "handoff PCMU gap {gap:?}");
    // A delayed packet at the edge must not hide a longer interruption
    // either during the command or just after the first new sample.
    let mut all = before;
    all.retain(|&arrival| arrival <= last);
    for &mark in after.1 {
        all.extend(of(&after.0.heard, mark));
    }
    all.sort_unstable();
    let worst = longest_gap(&all, baseline, observed);
    assert!(worst <= GAP, "PCMU interruption {worst:?}");
    json!({
        "last_old_ns": (last - baseline).as_nanos(),
        "first_new_ns": (first - baseline).as_nanos(),
        "gap_ns": gap.as_nanos(), "max_gap_ns": worst.as_nanos(),
    })
}

async fn measure(operation: &str) -> (String, Value) {
    let mut call = replace_support::call().await;
    let floor = Floor::new(&mut call).await;
    let mut agent = floor.agent(&mut call, "next", 221).await;
    let controller = |index, allowed| {
        let mut scope = Scope::collaboration(vec!["*".into()]);
        if allowed {
            scope.operations.push("session.handoff".into());
        }
        canonical_native_connections::party_with_scope(
            &call.f,
            &call.f.client.identity_id,
            index,
            vec!["audio".into()],
            scope,
        )
    };
    let mut denied = CanonicalClient::open(controller(222, false)).await.unwrap();
    let config = controller(223, true);
    let mut http = http_as(&call.f, &config.credential).await;
    let mut signed = CanonicalClient::open(config).await.unwrap();
    let caller = AtomicU8::new(BEFORE);
    let old = AtomicU8::new(OLD);
    let new = AtomicU8::new(PRIVATE);
    let at_caller = Packets::default();
    let at_old = Packets::default();
    let at_new = Packets::default();
    let caller_sent = Packets::default();
    let old_sent = Packets::default();
    let new_sent = Packets::default();
    let epoch = Instant::now() + Duration::from_millis(20);
    let story = async {
        let handle = agent.prepare(&call, TARGET).await;
        let handoff = async {
            let next = agent.leg();
            let from = floor.first();
            assert_ne!(from.participant, next.side.participant);
            assert_ne!(from.participant, call.peer_participant);
            assert_ne!(next.side.participant, call.peer_participant);
            let command = TransitionCommand {
                operation_id: operation.into(),
                conversation_id: call.cid.clone(),
                session_id: SESSION.into(),
                connection_id: Some(from.connection.clone()),
                expected_revision: topology_revision(&call).await,
                intent: TransitionIntent::Handoff {
                    source_participant: from.participant.clone(),
                    target_participant: next.side.participant.clone(),
                    retained_connid: REMOTE.into(),
                    candidate_connid: Some(next.side.connection.clone()),
                    outgoing: OutgoingDisposition::Leave,
                    role_scope: RoleScope::Session,
                    expected_conversation_revision: None,
                },
                payload_extensions: [("policy_ref".to_owned(), next.policy)].into(),
            };

            let mut refused = command.clone();
            refused.operation_id = format!("deny-{operation}");
            assert!(matches!(
                denied.transition(refused).await,
                Err(connect_client::ClientError::Application(e)) if e.code == "forbidden"
            ));
            let baseline = Instant::now();
            timeout(SOON, async {
                tokio::join!(
                    at_old.samples(BEFORE, baseline, 25),
                    at_caller.samples(OLD, baseline, 25),
                    new_sent.samples(PRIVATE, baseline, 25),
                );
                // Continue both public streams while the candidate sends
                // silence for the in-flight window. Wait on its media event.
                new.store(QUIET, Ordering::Release);
                new_sent
                    .samples(QUIET, Instant::now() + ON_THE_WIRE, 1)
                    .await;
            })
            .await
            .expect("refusal did not preserve both old routes");
            let isolated = new_sent.count(PRIVATE, baseline);
            let service = &call.f.server.service;
            assert_eq!(service.canonical_runtime_snapshot().unwrap().connections, 3);
            #[cfg(feature = "test-support")]
            let routes = [PRIMARY, REMOTE, TARGET].map(|name| {
                let origin = call
                    .f
                    .server
                    .store
                    .held_origin_for_test(SESSION, name)
                    .unwrap();
                let route = origin.runtime_connection_id().to_owned();
                assert_eq!(service.canonical_native_connection_live(&route), Some(true));
                route
            });

            let asked = Instant::now();
            new.store(NEW, Ordering::Release);
            let accepted = signed.transition(command.clone()).await.unwrap();
            let done = wait_state(
                (&call.f, &from.identity),
                &mut http,
                &call.cid,
                Some(PRIMARY),
                operation,
                &["completed", "failed", "cancelled", "unknown"],
                Duration::from_secs(20),
            )
            .await;
            let terminal = Instant::now();
            assert_eq!(done["state"], "completed");
            assert_eq!(done["command_type"], "session.handoff");
            assert_eq!(done["operation_id"], operation);
            let record = done["record_id"].as_str().unwrap().to_owned();
            assert!(!record.is_empty());
            assert_eq!(serde_json::to_value(accepted).unwrap()["record_id"], record);
            let result = &done["result"];
            assert_eq!(result["session_revision"], command.expected_revision + 1);
            assert_eq!(result["retained_connection_ids"], json!([REMOTE]));
            assert_eq!(result["admitted_connection_ids"], json!([TARGET]));
            assert_eq!(result["retired_connection_ids"], json!([PRIMARY]));
            let role = &result["native_handoff"];
            assert_eq!(role["role_scope"], "session");
            assert_eq!(role["outgoing"], "leave");
            assert_eq!(role["source_participant"], from.participant);
            assert_eq!(role["target_participant"], next.side.participant);

            caller.store(AFTER, Ordering::Release);
            old.store(RETIRED, Ordering::Release);
            new.store(CURRENT, Ordering::Release);
            let replay = signed.transition(command).await.unwrap();
            let replayed = Instant::now();
            assert_eq!(serde_json::to_value(replay).unwrap(), done);
            let retired = timeout_at(terminal + SOON, async {
                tokio::join!(
                    at_new.samples(AFTER, replayed, 25),
                    at_caller.samples(CURRENT, replayed, 25),
                    old_sent.samples(RETIRED, replayed, 25),
                );
                // Keep every reader armed until both live parties have
                // received speech beyond the last counted probe's window.
                let sent = old_sent.count(RETIRED, replayed);
                let through = Instant::now() + ON_THE_WIRE;
                tokio::join!(
                    at_new.samples(AFTER, through, 1),
                    at_caller.samples(CURRENT, through, 1),
                );
                sent
            })
            .await
            .expect("replay lost a successor route");
            let observed = Instant::now();
            assert!(observed > terminal + ON_THE_WIRE);
            at_new.only(epoch, asked, &[]);
            for listener in [&at_old, &at_caller] {
                assert_eq!(
                    listener.count(PRIVATE, epoch),
                    0,
                    "private preparation leaked"
                );
                assert!(
                    of(&listener.heard, NEW).iter().all(|&at| at >= asked),
                    "a muted or refused preparation spoke on the original route"
                );
            }
            at_caller.only(baseline, asked, &[OLD]);
            at_old.only(baseline, terminal + ON_THE_WIRE, &[BEFORE]);
            at_old.only(terminal + ON_THE_WIRE, observed, &[]);
            at_new.only(asked, observed, &[BEFORE, AFTER]);
            at_caller.only(asked, terminal + ON_THE_WIRE, &[OLD, NEW, CURRENT]);
            at_caller.only(terminal + ON_THE_WIRE, observed, &[NEW, CURRENT]);
            let to_caller = direction(
                (&at_caller, OLD),
                (&at_caller, &[NEW, CURRENT]),
                baseline,
                asked,
                observed,
            );
            let from_caller = direction(
                (&at_old, BEFORE),
                (&at_new, &[BEFORE, AFTER]),
                baseline,
                asked,
                observed,
            );
            assert_eq!(service.canonical_runtime_snapshot().unwrap().connections, 2);
            #[cfg(feature = "test-support")]
            {
                let [outgoing, retained, incoming] = routes;
                assert_eq!(
                    service.canonical_native_connection_live(&outgoing),
                    Some(false)
                );
                for (name, original) in [(REMOTE, retained), (TARGET, incoming)] {
                    let now = call
                        .f
                        .server
                        .store
                        .held_origin_for_test(SESSION, name)
                        .unwrap();
                    assert_eq!(now.runtime_connection_id(), original);
                    assert_eq!(
                        service.canonical_native_connection_live(&original),
                        Some(true)
                    );
                }
            }
            published_once(&call, operation);
            let row = json!({
                "profile": "local-quic-eddsa-pcmu-direct-session-leave",
                "operation": operation, "exact_route_check": cfg!(feature = "test-support"),
                "record_id_sha256": format!("{:x}", Sha256::digest(record.as_bytes())),
                "command_ns": (asked - baseline).as_nanos(),
                "terminal_ns": (terminal - baseline).as_nanos(),
                "command_to_terminal_ns": (terminal - asked).as_nanos(),
                "private_queued_before_request": isolated,
                "retired_queued_after_replay": retired,
                "observed_until_ns": (observed - baseline).as_nanos(),
                "to_caller": to_caller, "from_caller": from_caller,
            });
            (record, row, terminal)
        };
        tokio::select! {
            biased;
            () = at_new.record(&agent.client) => unreachable!(),
            () = new_sent.send(&agent.client, handle, &new, epoch) => unreachable!(),
            result = handoff => result,
        }
    };
    let (record, mut row, terminal) = tokio::select! {
        biased;
        () = at_old.record(&call.old) => unreachable!(),
        () = at_caller.record(&call.retained) => unreachable!(),
        () = caller_sent.send(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = old_sent.send(&call.old, call.old_handle, &old, epoch) => unreachable!(),
        result = story => result,
    };
    drop(http);
    timeout_at(terminal + SOON, async {
        let (a, b, c, d, e) = tokio::join!(
            denied.shutdown(),
            signed.shutdown(),
            agent.client.shutdown(),
            call.old.shutdown(),
            call.retained.shutdown(),
        );
        for result in [a, b, c, d, e] {
            result.unwrap();
        }
        call.f.server.shutdown().await.unwrap();
    })
    .await
    .expect("terminal to shutdown exceeded five seconds");
    let drained = terminal.elapsed();
    assert!(drained <= SOON);
    row["terminal_to_shutdown_ns"] = json!(drained.as_nanos());
    (record, row)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn twenty_signed_native_pcmu_handoffs_retire_the_outgoing_speaker() {
    let run = uuid::Uuid::new_v4().simple().to_string();
    let mut records = BTreeSet::new();
    for step in 1..=20 {
        let operation = format!("handoff-{run}-{step}");
        let (record, mut row) = measure(&operation).await;
        assert!(records.insert(record), "duplicate handoff receipt");
        row["run"] = json!(run);
        row["step"] = json!(step);
        println!("G6_NATIVE_HANDOFF {row}");
    }
    assert_eq!(records.len(), 20);
}
