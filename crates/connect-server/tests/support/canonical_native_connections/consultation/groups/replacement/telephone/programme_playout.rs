//! Observable original and successor programme while the SIP lifecycle INSERT is withheld.
use super::super::super::super::super::cleanup::pcmu_marker;
use super::*;
use rvoip_uctp::substrate::{pack_rtp_datagram, unpack_rtp_datagram, RtpDatagram, RtpMediaPayload};
use std::collections::BTreeSet;
use tokio::time::Instant;
#[path = "programme_playout/early.rs"]
pub(super) mod early;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pcmu_successor_carries_both_speakers_through_the_original_projection_hold() {
    ringing_case(Stop::ProgrammePcmu).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pcma_successor_carries_both_speakers_through_the_original_projection_hold() {
    ringing_case(Stop::ProgrammePcma).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revoked_staged_sip_programme_stops_both_markers_while_original_writer_remains_held() {
    ringing_case(Stop::RevokedProgrammePcma).await;
}

const RETAINED: usize = 32;
const ORIGINAL: usize = 8;
const SUCCESSOR: usize = 4;

#[derive(Default)]
struct Heard {
    times: Vec<Instant>,
    packets: BTreeSet<(u32, u16)>,
}
impl Heard {
    fn record(&mut self, at: Instant, ssrc: u32, sequence: u16) {
        assert!(
            self.packets.insert((ssrc, sequence)),
            "duplicate marked RTP packet"
        );
        assert!(self.times.len() < 1800);
        self.times.push(at);
    }
    fn first(&self) -> Instant {
        *self.times.first().expect("missing first speaker marker")
    }
    fn last(&self) -> Instant {
        *self.times.last().expect("missing last speaker marker")
    }
    fn max_gap(&self) -> Duration {
        self.times
            .windows(2)
            .map(|t| t[1] - t[0])
            .max()
            .unwrap_or_default()
    }
}

fn emit(peer: &mut Peer, marker: usize, ssrc: u32) {
    peer.sequence += 1;
    let body = (0..160)
        .map(|i| if i % marker < marker / 2 { 0x80 } else { 0 })
        .collect::<Vec<_>>();
    let packet = pack_rtp_datagram(&RtpDatagram {
        flags: 0,
        stream_local_id: peer.handle,
        seq: peer.sequence,
        rtp: RtpMediaPayload {
            payload: body.into(),
            payload_type: 0,
            sequence_number: peer.sequence as u16,
            timestamp: (peer.clock.elapsed().as_micros() * 8 / 1000) as u32,
            ssrc,
        },
    })
    .unwrap();
    peer.client.send_native_media_datagram(&packet).unwrap();
}

fn original_appearance(db: &rusqlite::Connection, operation: &str) -> (Option<String>, bool) {
    db.query_row(
        "SELECT (SELECT p.fact_id FROM session_connected_presence p WHERE p.session_id=c.session_id
           AND p.participant_id=c.participant_id AND p.membership_epoch=c.membership_epoch AND p.state='joined'),
           l.retired AND c.state='retired' FROM operations o JOIN connections c ON c.id=o.connection_id
           JOIN native_connection_lifetimes l ON l.connection_id=c.id
           WHERE o.command_type='connection.replace' AND o.operation_id=?1",
        [operation],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap()
}

pub(super) async fn exercise(
    f: &Fixture,
    db: &rusqlite::Connection,
    phone: &PeerSip,
    peers: &mut [Peer],
    payload: u8,
    operation: &str,
    controller: &str,
    route: &str,
    revoke: bool,
) {
    let record: String = db.query_row(
        "SELECT record_id FROM operations WHERE operation_id=?1 AND command_type='connection.replace'",
        [operation], |row| row.get(0),
    ).unwrap();
    let cut = f
        .server
        .service
        .original_sip_cut_observation_for_test(&record)
        .unwrap();
    assert!(!cut.committed());
    let writer = projection_recovery::hold_original(f, operation);
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let (done_tx, mut done_rx) = tokio::sync::oneshot::channel();
    let control = async {
        // Wait for actual tagged old duplex before allowing the candidate to move.
        tokio::time::timeout(Duration::from_secs(6), ready_rx)
            .await
            .unwrap()
            .unwrap();
        until(|| original_appearance(db, operation).0.is_some()).await;
        let appearance = original_appearance(db, operation).0.unwrap();
        assert!(!cut.committed());
        for digit in ["5", "5", "#"] {
            phone.digit(digit).await;
            tokio::time::sleep(Duration::from_millis(80)).await;
        }
        projection_recovery::wait_for_original_expiry(f, db, operation, controller, phone).await;
        if !revoke {
            let conversation: String = db.query_row(
                "SELECT conversation_id FROM operations WHERE record_id=?1",
                [&record], |row| row.get(0),
            ).unwrap();
            let store = f.server.store.clone();
            let held = tokio::task::spawn_blocking(move || {
                store.acquire_authority(
                    &[connect_store::AuthorityScope::conversation(
                        &conversation, connect_store::AuthorityMode::Write,
                    ).unwrap()],
                    &connect_store::AuthorityWait::new(Duration::from_secs(2)),
                )
            }).await.unwrap().unwrap();
            let sql = rusqlite::Connection::open(&f.config.database).unwrap();
            sql.execute_batch("BEGIN IMMEDIATE").unwrap();
            assert!(cut.committed());
            tokio::time::sleep(Duration::from_secs(2)).await;
            sql.execute_batch("ROLLBACK").unwrap();
            drop(held);
        }
        done_tx.send(Instant::now()).unwrap();
        appearance
    };
    let media = async {
        let mut ready_tx = Some(ready_tx);
        let mut at_cut = None;
        let mut old_publish = Heard::default();
        let mut old_receive = Heard::default();
        let mut new_publish = Heard::default();
        let mut new_receive = Heard::default();
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let (retained, rest) = peers.split_at_mut(1);
        let retained = &mut retained[0];
        let original = &mut rest[0];
        let mut buffer = [0u8; 4096];
        let mut old_packets_left = true;
        let restored = loop {
            let committed = cut.committed();
            if committed {
                at_cut.get_or_insert_with(Instant::now);
            }
            tokio::select! {
                biased;
                restored = &mut done_rx => break restored.unwrap(),
                _ = tick.tick() => {
                    emit(retained, RETAINED, 0x47368000);
                    if !cut.committed() { emit(original, ORIGINAL, 0x47368001); }
                    phone.send_rtp_marker(payload, SUCCESSOR).await;
                }
                incoming = retained.client.receive_native_media_datagram() => {
                    let bytes = incoming.unwrap();
                    let packet = unpack_rtp_datagram(&bytes).unwrap();
                    assert_eq!(packet.stream_local_id, retained.handle);
                    let bytes = &packet.rtp.payload;
                    let now = Instant::now();
                    if pcmu_marker::payload_has_tone(bytes, ORIGINAL) {
                        assert!(new_publish.times.is_empty(), "old speaker replayed after the new speaker");
                        old_publish.record(now, packet.rtp.ssrc, packet.rtp.sequence_number);
                    } else if pcmu_marker::payload_has_tone(bytes, SUCCESSOR) {
                        assert!(cut.committed(), "private SIP speaker entered programme before the cut");
                        new_publish.record(now, packet.rtp.ssrc, packet.rtp.sequence_number);
                    }
                    assert!(!pcmu_marker::payload_has_tone(bytes, RETAINED), "retained speaker heard its own marker");
                }
                incoming = original.client.receive_native_media_datagram(), if old_packets_left && !committed => {
                    match incoming {
                        Ok(bytes) => {
                            let packet = unpack_rtp_datagram(&bytes).unwrap();
                            assert_eq!(packet.stream_local_id, original.handle);
                            if pcmu_marker::payload_has_tone(&packet.rtp.payload, RETAINED) {
                                old_receive.record(Instant::now(), packet.rtp.ssrc, packet.rtp.sequence_number);
                            }
                        }
                        Err(_) if cut.committed() => old_packets_left = false,
                        Err(error) => panic!("original receiver stopped before handoff: {error}"),
                    }
                }
                incoming = phone.media.recv_from(&mut buffer) => {
                    let (n, _) = incoming.unwrap();
                    if let Some(bytes) = sip_rtp_payload(&buffer[..n], payload) {
                        let hear = if payload == 8 {
                            pcmu_marker::pcma_payload_has_tone(bytes, RETAINED)
                        } else {
                            pcmu_marker::payload_has_tone(bytes, RETAINED)
                        };
                        if hear {
                            assert!(cut.committed(), "private candidate heard programme before the cut");
                            let seq = u16::from_be_bytes([buffer[2], buffer[3]]);
                            let ssrc = u32::from_be_bytes(buffer[8..12].try_into().unwrap());
                            new_receive.record(Instant::now(), ssrc, seq);
                        }
                    }
                }
            }
            if old_publish.times.len() >= 12 && old_receive.times.len() >= 12 {
                if let Some(ready) = ready_tx.take() {
                    ready.send(()).unwrap();
                }
            }
        };
        eprintln!(
            "SIP held projection marker counts: old_published={} old_received={} new_published={} new_received={} committed={}",
            old_publish.times.len(), old_receive.times.len(), new_publish.times.len(), new_receive.times.len(),
            cut.committed(),
        );
        let cut_time = at_cut.expect("missing physical Core cut");
        // The local decoded-media clean-gap limit is 220 ms. The one handoff
        // transition in the retained speaker sequence has its separate 1s limit.
        let clean = Duration::from_millis(220);
        for (direction, previous, current) in [
            ("sip-to-native", &old_publish, &new_publish),
            ("native-to-sip", &old_receive, &new_receive),
        ] {
            let cut_gap = current.first().saturating_duration_since(previous.last());
            let tail = restored.saturating_duration_since(current.last());
            eprintln!("SIP held projection {direction} old={} new={} transition_ms={} gap_ms={} tail_ms={} held_after_cut_ms={}",
                previous.times.len(),current.times.len(),cut_gap.as_millis(),current.max_gap().as_millis(),
                tail.as_millis(),restored.saturating_duration_since(cut_time).as_millis());
            assert!(previous.max_gap() <= clean);
            assert!(
                current.times.len() >= 200,
                "insufficient marked audio while the writer was held"
            );
            assert!(
                current.max_gap() <= clean && tail <= clean,
                "new programme stalled during the journal hold"
            );
            assert!(cut_gap.saturating_sub(Duration::from_millis(20)) <= Duration::from_secs(1));
            assert!(current.last() - current.first() >= Duration::from_secs(6));
        }
    };
    let (appearance, ()) = tokio::time::timeout(Duration::from_secs(25), async {
        tokio::join!(control, media)
    }).await.unwrap();
    assert_eq!(original_appearance(db, operation), (Some(appearance.clone()), false),
        "an exact physically joined takeover lost its original appearance during the projection hold");
    if revoke {
        projection_recovery::revoke_route(f, route).await;
        silence_after_revoke(phone, &mut peers[0], payload).await;
        let projected: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM telephone_route_publications p JOIN operations o
             ON p.operation_record_id=o.record_id WHERE o.operation_id=?1 AND o.command_type='connection.replace')",
            [operation], |r|r.get(0)
        ).unwrap();
        assert!(
            !projected,
            "revocation silence was observed after ordinary route publication"
        );
    }
    if revoke {
        // The known cut loses its actual SIP route. Unrelated SQL is still
        // held, so this verifies real departure releases the original cleanup.
        until(|| phone.methods.lock().unwrap().contains(&Method::Bye)
            && original_appearance(db, operation) == (None, true)).await;
        eprintln!("SIP held projection: actual BYE and original durable departure before writer restoration");
    }
    projection_recovery::restore_projection(writer);
    if !revoke {
        until(|| original_appearance(db, operation).1).await;
        assert_eq!(original_appearance(db, operation).0.as_ref(), Some(&appearance),
            "the physical handoff produced an artificial leave and rejoin");
    }
}

async fn silence_after_revoke(phone: &PeerSip, retained: &mut Peer, payload: u8) {
    // A new fourth frequency distinguishes post-revocation emissions from any
    // pre-revocation datagram already in the receiver's kernel queue.
    const REVOKED: usize = 16;
    let mut udp = [0; 4096];
    let mut sent = 0usize;
    let mut leaked_native = 0usize;
    let mut leaked_sip = 0usize;
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut until = None;
    loop {
        tokio::select! { biased;
            _=tick.tick()=>{
                if sent<40 {emit(retained,REVOKED,0x47368000);phone.send_rtp_marker(payload,REVOKED).await;sent+=1;}
                if sent==40 && Instant::now()>=*until.get_or_insert_with(||Instant::now()+Duration::from_millis(250)) {break;}
            }
            received=retained.client.receive_native_media_datagram()=>{
                let bytes=received.unwrap();let frame=unpack_rtp_datagram(&bytes).unwrap();
                assert_eq!(frame.stream_local_id,retained.handle);
                leaked_native+=usize::from(pcmu_marker::payload_has_tone(&frame.rtp.payload,REVOKED));
            }
            received=phone.media.recv_from(&mut udp)=>{
                let (n,_)=received.unwrap();
                if let Some(bytes)=sip_rtp_payload(&udp[..n],payload) {
                    let leaked=if payload==8 {pcmu_marker::pcma_payload_has_tone(bytes,REVOKED)} else {pcmu_marker::payload_has_tone(bytes,REVOKED)};
                    leaked_sip+=usize::from(leaked);
                }
            }
        }
    }
    eprintln!("SIP held projection revoked: sent_each={sent} sip_to_native={leaked_native} native_to_sip={leaked_sip}");
    assert_eq!(
        (leaked_native, leaked_sip),
        (0, 0),
        "newly emitted revoked programme crossed the original cut"
    );
}
