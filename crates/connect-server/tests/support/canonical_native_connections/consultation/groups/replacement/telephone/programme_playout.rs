//! Original and successor audio while the Session owner holds the real SIP cut.
use super::super::super::super::super::cleanup::pcmu_marker;
use super::*;
use rvoip_uctp::substrate::{pack_rtp_datagram, unpack_rtp_datagram, RtpDatagram, RtpMediaPayload};
use std::collections::BTreeSet;
use tokio::time::Instant;
#[path = "programme_playout/early.rs"]
pub(super) mod early;
#[path = "programme_playout/roster.rs"]
pub(super) mod roster;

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

struct Heard {
    times: Vec<Instant>,
    packets: BTreeSet<(u32, u16)>,
    rtp: Vec<(u32, u16, u32)>,
}
impl Default for Heard {
    fn default() -> Self {
        Self {
            times: Vec::new(),
            packets: BTreeSet::new(),
            rtp: Vec::with_capacity(1800),
        }
    }
}
impl Heard {
    fn record(&mut self, at: Instant, ssrc: u32, sequence: u16, timestamp: u32) {
        assert!(
            self.packets.insert((ssrc, sequence)),
            "duplicate marked RTP packet"
        );
        assert!(self.times.len() < 1800);
        self.times.push(at);
        self.rtp.push((ssrc, sequence, timestamp));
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

struct Submitted {
    at: Instant,
    rtp: (u32, u16, u32),
}

fn emit(peer: &mut Peer, marker: usize, ssrc: u32) -> Submitted {
    peer.sequence += 1;
    let body = (0..160)
        .map(|i| if i % marker < marker / 2 { 0x80 } else { 0 })
        .collect::<Vec<_>>();
    let timestamp = (peer.clock.elapsed().as_micros() * 8 / 1000) as u32;
    let packet = pack_rtp_datagram(&RtpDatagram {
        flags: 0,
        stream_local_id: peer.handle,
        seq: peer.sequence,
        rtp: RtpMediaPayload {
            payload: body.into(),
            payload_type: 0,
            sequence_number: peer.sequence as u16,
            timestamp,
            ssrc,
        },
    })
    .unwrap();
    peer.client.send_native_media_datagram(&packet).unwrap();
    Submitted {
        at: Instant::now(),
        rtp: (ssrc, peer.sequence as u16, timestamp),
    }
}

fn old_gap_receipt(direction: &str, heard: &Heard, sent: &[Submitted], anchor: Instant) {
    let us = |at: Instant| at.saturating_duration_since(anchor).as_micros();
    let Some((index, pair)) = heard
        .times
        .windows(2)
        .enumerate()
        .max_by_key(|(_, p)| p[1] - p[0])
    else {
        return;
    };
    let within = sent
        .iter()
        .filter(|p| p.at > pair[0] && p.at < pair[1])
        .collect::<Vec<_>>();
    let largest_send = sent.windows(2).max_by_key(|p| p[1].at - p[0].at);
    eprintln!("SIP old-gap {direction} gap_us={} capture_us={}-{} received_rtp={:?}->{:?} source_submissions={} source_in_gap={} source_first_in_gap={:?} source_last_in_gap={:?} largest_source_gap={:?}",
        (pair[1]-pair[0]).as_micros(),us(pair[0]),us(pair[1]),heard.rtp[index],heard.rtp[index+1],sent.len(),within.len(),
        within.first().map(|p|(us(p.at),p.rtp)),within.last().map(|p|(us(p.at),p.rtp)),
        largest_send.map(|p|((p[1].at-p[0].at).as_micros(),us(p[0].at),us(p[1].at),p[0].rtp,p[1].rtp)));
}

fn original_appearance(db: &rusqlite::Connection, cid: &str, participant: &str) -> Option<String> {
    use connect_protocol::events::JournalData;
    let mut original = None;
    let mut left = false;
    for fact in participants::observed_lifecycle(db, cid) {
        match fact {
            JournalData::SessionParticipantJoined(j)
                if j.participant.participant_id == participant =>
            {
                assert!(
                    original.is_none(),
                    "a device cut cannot rejoin its participant"
                );
                assert_eq!(j.via_connection, "codec-target");
                original = Some((j.membership_epoch, j.fact_id));
            }
            JournalData::SessionParticipantLeft(l) if l.participant_id == participant => {
                assert!(!left);
                assert_eq!(original.as_ref().unwrap().0, l.membership_epoch);
                left = true;
            }
            _ => {}
        }
    }
    if left {
        None
    } else {
        original.map(|(_, id)| id)
    }
}

type Cut = connect_service::canonical_media_projection_fixture::ReplacementProjectionPause;

pub(super) async fn run(
    f: &Fixture,
    phone: &PeerSip,
    peers: &mut [Peer],
    payload: u8,
    controller: &mut CanonicalHttpClient,
    command: &TransitionCommand,
    key: &str,
    route: &str,
    stop: &Stop,
    credential: Option<credential_programme::Prepared>,
) -> Option<roster::Proof> {
    let revoke = matches!(stop, Stop::RevokedProgrammePcma | Stop::RevokedRosterPcma);
    let operation = &command.operation_id;
    let db = rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let muted = f
        .server
        .service
        .pause_canonical_telephone_muted_activation_for_test(operation)
        .unwrap();
    let cut = f
        .server
        .service
        .pause_canonical_sip_cut_for_test(operation)
        .unwrap();
    let first = controller.transition(command.clone()).await.unwrap();
    let record = first.record_id.as_ref().unwrap().as_str();
    assert_eq!(first.operation_id.as_str(), operation);
    tokio::time::timeout(Duration::from_secs(8), muted.entered())
        .await
        .expect("the exact answered SIP leg must reach private activation");
    phone.wait_method(Method::Ack).await;
    let call = phone
        .dialog
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .call_id
        .clone();
    assert_eq!(phone.unique(), 1);
    assert!(submitting_move(&db, &call));
    let replay = controller.transition(command.clone()).await.unwrap();
    assert_eq!(replay.record_id, first.record_id);
    assert_eq!(phone.unique(), 1);
    for (origin, other) in [
        ("codec-source", "codec-target"),
        ("codec-target", "codec-source"),
    ] {
        assert!(muted.answers(origin, origin));
        assert!(!muted.answers(origin, other));
        assert!(muted.keeps_hearing(origin, other));
    }
    assert_eq!(cut.sip_readers("codec-source"), None);
    let participant = peers[1].participant.clone();
    let appearance = original_appearance(&db, &command.conversation_id, &participant)
        .expect("original source joined before movement");
    muted.release();
    tokio::time::timeout(Duration::from_secs(1), muted.left())
        .await
        .unwrap();

    if let Some(proof) = &credential {
        tokio::join!(phone.rtp(payload), async {
            private_input_isolation(peers).await;
            phone.digit("9").await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(
                submitting_move(&db, &call),
                "wrong digit advanced the movement"
            );
            let duplicate = phone.digit("5").await;
            tokio::time::sleep(Duration::from_millis(80)).await;
            let address = phone.dialog.lock().unwrap().as_ref().unwrap().remote;
            phone.socket.send_to(&duplicate, address).await.unwrap();
            phone.digit("#").await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(
                submitting_move(&db, &call),
                "duplicate SIP INFO counted twice"
            );
        });
        confirm(phone, &cut).await;
        let pending = movement(&db, operation);
        let status = status(f, key, operation).await;
        assert_eq!(status.record_id, record);
        assert_eq!(status.state, OperationState::Committing);
        assert!(status.result.is_none());
        proof.while_unenrolled(f, &cut, phone, &mut peers[0]).await;
        assert_eq!(movement(&db, operation), pending);
    } else if matches!(stop, Stop::Rejoin) {
        // Only the way to a finished move; what follows it is the subject.
        tokio::join!(phone.rtp(payload), private_input_isolation(peers));
        confirm(phone, &cut).await;
    } else {
        exercise(
            f,
            phone,
            peers,
            payload,
            &cut,
            revoke,
            &command.conversation_id,
        )
        .await;
    }
    assert_eq!(
        original_appearance(&db, &command.conversation_id, &participant).as_ref(),
        Some(&appearance)
    );
    let pending = movement(&db, operation);
    assert_eq!(pending.len(), 3);
    assert_eq!(pending[1]["Dial"]["call_id"], call);
    assert!(pending[2]["Issue"]["effect"].is_i64());
    assert_ne!(pending[1]["Dial"]["effect"], pending[2]["Issue"]["effect"]);
    assert_eq!(cut.sip_readers("codec-target"), None);
    assert_eq!(cut.sip_readers("codec-source"), Some((true, true)));
    if revoke {
        projection_recovery::revoke_route(f, route).await;
        silence_after_revoke(phone, &mut peers[0], payload).await;
        assert_eq!(cut.sip_readers("codec-source"), Some((false, false)));
        assert_eq!(
            movement(&db, operation),
            pending,
            "revoked before owner publication"
        );
    }
    if matches!(stop, Stop::RevokedRosterPcma) {
        roster::withdraw(f, controller, command, &peers[0].participant, &cut, &db).await;
    } else {
        cut.release();
    }
    tokio::time::timeout(Duration::from_secs(2), cut.left())
        .await
        .unwrap();
    let desired = if revoke {
        OperationState::Unknown
    } else {
        OperationState::Completed
    };
    let until = Instant::now() + Duration::from_secs(10);
    if matches!(stop, Stop::RevokedRosterPcma) {
        // The HTTP removal confirms the Conversation mutation. The Session
        // must also finish projecting its withdrawal before a fresh status
        // grant can exist. Share the original deadline across both barriers.
        tokio::time::timeout_at(
            until,
            f.server.service.session_withdrawal_projected_for_test(
                &command.conversation_id,
                &command.session_id,
                &peers[0].participant,
                command.expected_revision + 2,
            ),
        )
        .await
        .expect("Session withdrawal did not follow the committed SIP cut")
        .expect("Session withdrawal projection failed");
    }
    let done = operation_watch::observe(
        f,
        key,
        operation,
        operation_watch::Need::State(desired),
        until.saturating_duration_since(Instant::now()),
    )
    .await;
    assert_eq!(done.record_id, record);
    let settled = movement(&db, operation);
    assert_eq!(
        settled.len(),
        5,
        "one admission, two issued and two settled effects"
    );
    assert_eq!(settled[..3], pending);
    assert_eq!(
        settled[3]["DialAnswer"]["state"],
        if revoke { "Unknown" } else { "Confirmed" }
    );
    assert_eq!(
        settled[4]["Finish"]["state"],
        if revoke { "Unknown" } else { "Succeeded" }
    );
    if revoke {
        assert!(done.result.is_none());
        phone.wait_method(Method::Bye).await;
        // Physical revocation above is immediate. A lost last device can
        // retain its appearance through the Session's reconnect grace. Keep
        // the normal delivery allowance after that exact policy interval.
        let grace = Duration::from_millis(f.server.store.session_reconnect_grace_ms().unwrap());
        let until = tokio::time::Instant::now() + grace + Duration::from_secs(5);
        loop {
            let changed = f.server.service.journal_change_for_test();
            if original_appearance(&db, &command.conversation_id, &participant).is_none() {
                break;
            }
            if tokio::time::timeout_at(until, changed).await.is_err() {
                assert!(
                    original_appearance(&db, &command.conversation_id, &participant).is_none(),
                    "original membership must leave on revoked SIP cut after grace"
                );
                break;
            }
        }
    } else {
        tokio::time::timeout(Duration::from_secs(5), cut.sip_recovered())
            .await
            .unwrap();
        let result = done.result.as_ref().unwrap();
        assert_eq!(result["generation"], 2);
        assert_eq!(result["retained_connection_ids"], json!(["codec-source"]));
        assert_eq!(result["retired_connection_ids"], json!(["codec-target"]));
        assert_eq!(
            original_appearance(&db, &command.conversation_id, &participant),
            Some(appearance)
        );
        if let Some(proof) = credential {
            proof.after_settlement(f, phone, &mut peers[0]).await;
            assert_eq!(movement(&db, operation), settled);
        }
    }
    assert_eq!(phone.unique(), 1);
    matches!(stop, Stop::RevokedRosterPcma)
        .then(|| roster::Proof::capture(f, command, &db, &peers[0].participant, record, settled))
}

async fn confirm(phone: &PeerSip, cut: &Cut) {
    for digit in ["5", "5", "#"] {
        phone.digit(digit).await;
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    tokio::time::timeout(Duration::from_secs(4), cut.entered())
        .await
        .expect("confirmed call never reached the actual SIP cut");
    assert_eq!(cut.sip_readers("codec-source"), Some((true, true)));
}

async fn exercise(
    f: &Fixture,
    phone: &PeerSip,
    peers: &mut [Peer],
    payload: u8,
    cut: &Cut,
    revoke: bool,
    conversation: &str,
) {
    let anchor = Instant::now();
    let prepared_observed = anchor;
    let projection_held = anchor;
    // Core's own moment of the cut. A packet may arrive before the test gets to
    // the pause behind it.
    let is_committed = || cut.sip_cut_published();
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let (done_tx, mut done_rx) = tokio::sync::oneshot::channel();
    let control = async {
        tokio::time::timeout(Duration::from_secs(6), ready_rx)
            .await
            .unwrap()
            .unwrap();
        assert!(!is_committed());
        confirm(phone, cut).await;
        // Require six complete seconds of marked duplex while the real
        // Session owner is unable to publish this exact original result.
        let through = Instant::now() + Duration::from_millis(6600);
        if !revoke {
            let conversation = conversation.to_owned();
            let store = f.server.store.clone();
            let held = tokio::task::spawn_blocking(move || {
                store.acquire_authority(
                    &[connect_store::AuthorityScope::conversation(
                        &conversation,
                        connect_store::AuthorityMode::Write,
                    )
                    .unwrap()],
                    &connect_store::AuthorityWait::new(Duration::from_secs(2)),
                )
            })
            .await
            .unwrap()
            .unwrap();
            let sql = rusqlite::Connection::open(&f.config.database).unwrap();
            sql.execute_batch("BEGIN IMMEDIATE").unwrap();
            tokio::time::sleep(Duration::from_secs(2)).await;
            sql.execute_batch("ROLLBACK").unwrap();
            drop(held);
        }
        tokio::select! {
            _ = cut.left() => panic!("SIP projection hold expired early"),
            _ = tokio::time::sleep_until(through) => {}
        }
        done_tx.send(Instant::now()).unwrap();
    };
    let media = async {
        let mut ready_tx = Some(ready_tx);
        let mut at_cut = None;
        let mut old_publish = Heard::default();
        let mut old_receive = Heard::default();
        let mut new_publish = Heard::default();
        let mut new_receive = Heard::default();
        let mut submitted_retained = Vec::with_capacity(1800);
        let mut submitted_original = Vec::with_capacity(1800);
        let mut ready_at = None;
        let mut longest_sip_send = (anchor, Duration::ZERO);
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let (retained, rest) = peers.split_at_mut(1);
        let retained = &mut retained[0];
        let original = &mut rest[0];
        let mut buffer = [0u8; 4096];
        let mut old_packets_left = true;
        let restored = loop {
            let committed = is_committed();
            if committed {
                at_cut.get_or_insert_with(Instant::now);
            }
            tokio::select! {
                biased;
                restored = &mut done_rx => break restored.unwrap(),
                _ = tick.tick() => {
                    assert!(submitted_retained.len() < 1800);
                    submitted_retained.push(emit(retained, RETAINED, 0x47368000));
                    if !is_committed() { submitted_original.push(emit(original, ORIGINAL, 0x47368001)); }
                    let sip_send_started = Instant::now();
                    phone.send_rtp_marker(payload, SUCCESSOR).await;
                    let elapsed = sip_send_started.elapsed();
                    if elapsed > longest_sip_send.1 { longest_sip_send = (sip_send_started, elapsed); }
                }
                incoming = retained.client.receive_native_media_datagram() => {
                    let bytes = incoming.unwrap();
                    let packet = unpack_rtp_datagram(&bytes).unwrap();
                    assert_eq!(packet.stream_local_id, retained.handle);
                    let bytes = &packet.rtp.payload;
                    let now = Instant::now();
                    if pcmu_marker::payload_has_tone(bytes, ORIGINAL) {
                        assert!(new_publish.times.is_empty(), "old speaker replayed after the new speaker");
                        old_publish.record(now, packet.rtp.ssrc, packet.rtp.sequence_number, packet.rtp.timestamp);
                    } else if pcmu_marker::payload_has_tone(bytes, SUCCESSOR) {
                        assert!(is_committed(), "private SIP speaker entered programme before the cut");
                        new_publish.record(now, packet.rtp.ssrc, packet.rtp.sequence_number, packet.rtp.timestamp);
                    }
                    assert!(!pcmu_marker::payload_has_tone(bytes, RETAINED), "retained speaker heard its own marker");
                }
                incoming = original.client.receive_native_media_datagram(), if old_packets_left && !committed => {
                    match incoming {
                        Ok(bytes) => {
                            let packet = unpack_rtp_datagram(&bytes).unwrap();
                            assert_eq!(packet.stream_local_id, original.handle);
                            if pcmu_marker::payload_has_tone(&packet.rtp.payload, RETAINED) {
                                old_receive.record(Instant::now(), packet.rtp.ssrc, packet.rtp.sequence_number, packet.rtp.timestamp);
                            }
                        }
                        Err(_) if is_committed() => old_packets_left = false,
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
                            assert!(is_committed(), "private candidate heard programme before the cut");
                            let seq = u16::from_be_bytes([buffer[2], buffer[3]]);
                            let ssrc = u32::from_be_bytes(buffer[8..12].try_into().unwrap());
                            let timestamp = u32::from_be_bytes(buffer[4..8].try_into().unwrap());
                            new_receive.record(Instant::now(), ssrc, seq, timestamp);
                        }
                    }
                }
            }
            if old_publish.times.len() >= 12 && old_receive.times.len() >= 12 {
                if let Some(ready) = ready_tx.take() {
                    ready_at = Some(Instant::now());
                    ready.send(()).unwrap();
                }
            }
        };
        eprintln!(
            "SIP held projection marker counts: old_published={} old_received={} new_published={} new_received={} committed={}",
            old_publish.times.len(), old_receive.times.len(), new_publish.times.len(), new_receive.times.len(),
            is_committed(),
        );
        let cut_time = at_cut.expect("missing physical Core cut");
        // Bounded in-memory observations only during media. Print both old
        // directions before either assertion can hide the other receipt.
        let us = |at: Instant| at.saturating_duration_since(anchor).as_micros();
        eprintln!("SIP programme timeline prepared_observed_us={} projection_held_us={} old_duplex_ready_us={:?} cut_first_observed_us={} completed_observation_us={} longest_sip_send_start_us={} longest_sip_send_us={}",
            us(prepared_observed),us(projection_held),ready_at.map(|at| us(at)),us(cut_time),us(restored),us(longest_sip_send.0),longest_sip_send.1.as_micros());
        old_gap_receipt(
            "original-to-retained",
            &old_publish,
            &submitted_original,
            anchor,
        );
        old_gap_receipt(
            "retained-to-original",
            &old_receive,
            &submitted_retained,
            anchor,
        );
        for (direction, previous, current) in [
            ("sip-to-native", &old_publish, &new_publish),
            ("native-to-sip", &old_receive, &new_receive),
        ] {
            eprintln!("SIP held projection {direction} old={} new={} transition_ms={} old_gap_us={} gap_ms={} tail_ms={} held_after_cut_ms={}",
                previous.times.len(),current.times.len(),current.first().saturating_duration_since(previous.last()).as_millis(),previous.max_gap().as_micros(),current.max_gap().as_millis(),
                restored.saturating_duration_since(current.last()).as_millis(),restored.saturating_duration_since(cut_time).as_millis());
        }
        // The local decoded-media clean-gap limit is 220 ms. The one handoff
        // transition in the retained speaker sequence has its separate 1s limit.
        let clean = Duration::from_millis(220);
        for (direction, previous, current) in [
            ("sip-to-native", &old_publish, &new_publish),
            ("native-to-sip", &old_receive, &new_receive),
        ] {
            let cut_gap = current.first().saturating_duration_since(previous.last());
            let tail = restored.saturating_duration_since(current.last());
            assert!(
                previous.max_gap() <= clean,
                "{direction}: original programme gap {:?}",
                previous.max_gap()
            );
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
    tokio::time::timeout(Duration::from_secs(25), async {
        tokio::join!(control, media)
    })
    .await
    .unwrap();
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
