//! Real production canonical Core + provisioned telephone route + actual UDP peer.
#[path = "telephone/configured.rs"]
mod configured;
#[cfg(feature = "test-support")]
#[path = "telephone/credential_programme.rs"]
mod credential_programme;
#[path = "telephone/dtmf.rs"]
mod dtmf;
#[path = "telephone/initial.rs"]
mod initial;
#[path = "telephone/private_primary.rs"]
mod private_primary;
#[cfg(feature = "test-support")]
#[path = "telephone/programme_playout.rs"]
mod programme_playout;
#[path = "telephone/projection_recovery.rs"]
mod projection_recovery;
#[path = "telephone/received.rs"]
mod received;
#[path = "telephone/restart.rs"]
mod restart;
#[path = "telephone/retained.rs"]
mod retained;
#[path = "telephone/return_native.rs"]
mod return_native;
#[path = "telephone/roles.rs"]
mod roles;
#[path = "telephone/streams.rs"]
mod streams;
use super::*;
use connect_service::TelephoneReplacementRoute;
use connect_store::TelephoneReplacementPolicy;
use rvoip_core::ConnectionAdapter;
use rvoip_sip::{Config as SipConfig, SipAdapter, SipOriginateContext, UnifiedCoordinator};
use rvoip_sip_core::{
    parser::parse_message,
    prelude::{HeaderName, Message, Method, StatusCode},
    types::headers::HeaderAccess,
};
use std::sync::{Arc, Mutex};
use tokio::net::UdpSocket;
/// Read one replacement's sealed checkpoints. The signed result and real
/// packet observations are checked separately from this independent audit.
fn movement(db: &rusqlite::Connection, operation: &str) -> Vec<Value> {
    let mut q = db
        .prepare(
            "SELECT f.body FROM durable_journal_facts root
          JOIN durable_journal_facts f ON f.subject_kind=root.subject_kind
             AND f.subject_k=root.subject_k AND f.tenant_k=root.tenant_k
          WHERE root.subject_kind=12 AND root.mutation_id=?1 ORDER BY f.seq",
        )
        .unwrap();
    let rows = q
        .query_map([operation], |row| row.get::<_, Vec<u8>>(0))
        .unwrap();
    rows.map(|row| {
        let mut envelope: Value = serde_json::from_slice(&row.unwrap()).unwrap();
        assert_eq!(envelope["proof"].as_array().unwrap().len(), 32);
        envelope["change"].take()
    })
    .collect()
}

/// Calls and consultations belong to the running Store, not to an old table.
fn live_row<T>(
    f: &Fixture,
    sql: &str,
    params: impl rusqlite::Params,
    read: impl FnOnce(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> T {
    f.server
        .store
        .with_committed_sql_reader_for_test(|c| c.query_row(sql, params, read))
        .unwrap()
        .unwrap()
}
/// The phones that the server called which answered and are still in the call.
fn phones_connected(f: &Fixture) -> u64 {
    live_row(
        f,
        "SELECT count(*) FROM issued_initial_telephone_answers
          WHERE accepted=1 AND connected_at IS NOT NULL AND retired_at IS NULL",
        [],
        |r| r.get(0),
    )
}
/// Send digits as an application does: the same operation again while the
/// server is only busy. A permission refresh may hold the database for a moment.
/// Every other answer is returned at once.
async fn tone(
    client: &mut CanonicalClient,
    scope: CommandScope,
    digits: &str,
    duration_ms: u32,
    method: &str,
) -> connect_client::Result<rvoip_uctp::v2::payloads::OperationUpdated> {
    let until = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let sent = client
            .send_native_dtmf(scope.clone(), digits, duration_ms, method)
            .await;
        match sent {
            Err(connect_client::ClientError::Application(e))
                if e.code == "authority-busy" && tokio::time::Instant::now() < until =>
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            answer => return answer,
        }
    }
}
fn submitting_move(db: &rusqlite::Connection, call: &str) -> bool {
    let steps = movement(db, "production-telephone-replacement");
    matches!(steps.as_slice(), [root, dial]
        if root["Admit"]["authority"]["source_connection_id"] == "codec-target"
            && root["Admit"]["authority"]["retained_connection_id"] == "codec-source"
            && dialled(dial, call))
        // Somebody moves to their own phone beside a phone the server called.
        || TO_THEIR_PHONE.iter().any(|operation| {
            matches!(movement(db, operation).as_slice(), [root, dial]
                if root.get("Admit").is_some() && dialled(dial, call))
        })
}

/// The moves to their own phone, first the ones that come to nothing.
const TO_THEIR_PHONE: [&str; 6] = [
    "my-phone-wrong-key",
    "my-phone-no-key",
    "my-phone-voicemail",
    "my-phone-no-answer",
    "my-phone-cancelled",
    "move-to-my-phone",
];

fn dialled(step: &Value, call: &str) -> bool {
    step["Dial"]["call_id"] == call && step["Dial"]["effect"].as_i64().is_some_and(|n| n > 0)
}

#[derive(Clone)]
struct Dialog {
    remote: std::net::SocketAddr,
    from: String,
    local_tag: String,
    offer: String,
    to: String,
    call_id: String,
    initial_uri: String,
}
struct PeerSip {
    socket: Arc<UdpSocket>,
    dialog: Arc<Mutex<Option<Dialog>>>,
    info_sequence: std::sync::atomic::AtomicU32,
    rtp_sequence: std::sync::atomic::AtomicU16,
    rtp_clock: tokio::time::Instant,
    /// The stamp of the last frame sent.
    rtp_stamp: std::sync::atomic::AtomicU32,
    address: std::net::SocketAddr,
    calls: Arc<Mutex<Vec<String>>>,
    methods: Arc<Mutex<Vec<Method>>>,
    method_seen: Arc<tokio::sync::Notify>,
    info: Arc<Mutex<Vec<Vec<u8>>>>,
    info_responses: tokio::sync::watch::Receiver<Vec<(u32, String)>>,
    reject_info: Arc<std::sync::atomic::AtomicBool>,
    reject_refresh: Arc<std::sync::atomic::AtomicBool>,
    /// The phone has lost its network: a BYE reaches the wire and nobody answers.
    unreachable: Arc<std::sync::atomic::AtomicBool>,
    ledger: Arc<Mutex<Option<std::path::PathBuf>>>,
    /// The first INVITE of a phone that rings, for [`PeerSip::answer`].
    ringing: Arc<Mutex<Option<(rvoip_sip_core::prelude::Request, std::net::SocketAddr)>>>,
    /// This call is only rung, although the phone usually answers at once.
    unattended: Arc<std::sync::atomic::AtomicBool>,
    /// The phone was picked up as the CANCEL arrived: it sends no 487.
    picked_up: Arc<std::sync::atomic::AtomicBool>,
    /// Every ACK must find the answer of its dial in the journal.
    acks_need_record: Arc<std::sync::atomic::AtomicBool>,
    media: UdpSocket,
    media_target: Arc<Mutex<Option<std::net::SocketAddr>>>,
    task: tokio::task::JoinHandle<()>,
}
/// Contact and the audio that this phone accepts.
fn with_audio_answer(
    response: &mut rvoip_sip_core::prelude::Response,
    address: std::net::SocketAddr,
    media_port: u16,
    pt: u8,
) {
    let codec = if pt == 0 { "PCMU" } else { "PCMA" };
    response.headers.push(rvoip_sip_core::TypedHeader::Contact(
        format!("<sip:peer@{address}>").parse().unwrap(),
    ));
    response
        .headers
        .push(rvoip_sip_core::TypedHeader::ContentType(
            rvoip_sip_core::types::ContentType::sdp(),
        ));
    response.body=format!("v=0\r\no=canonical-telephone 1 1 IN IP4 127.0.0.1\r\ns=canonical-telephone\r\nc=IN IP4 127.0.0.1\r\nt=0 0\r\nm=audio {media_port} RTP/AVP {pt} 101\r\na=rtpmap:{pt} {codec}/8000\r\na=rtpmap:101 telephone-event/8000\r\na=fmtp:101 0-15\r\na=sendrecv\r\n").into();
    response
        .headers
        .retain(|h| !matches!(h, rvoip_sip_core::TypedHeader::ContentLength(_)));
    response
        .headers
        .push(rvoip_sip_core::TypedHeader::ContentLength(
            rvoip_sip_core::types::ContentLength::new(response.body.len() as u32),
        ));
}
impl PeerSip {
    /// Pick up the ringing phone. Again with the same tag, it repeats its 200.
    async fn answer(&self, tag: &str) {
        // From here on a CANCEL changes nothing (RFC 3261 section 9.2): an
        // answered phone doesn't refuse the same INVITE with a 487 as well.
        self.picked_up
            .store(true, std::sync::atomic::Ordering::Release);
        let (invite, from) = self
            .ringing
            .lock()
            .unwrap()
            .clone()
            .expect("no ringing call");
        let mut response = rvoip_sip_dialog::transaction::utils::response_builders::create_response(
            &invite,
            StatusCode::Ok,
        );
        if let Some(rvoip_sip_core::TypedHeader::To(to)) = response
            .headers
            .iter_mut()
            .find(|h| matches!(h, rvoip_sip_core::TypedHeader::To(_)))
        {
            to.set_tag(tag);
        }
        let media = self.media.local_addr().unwrap().port();
        with_audio_answer(&mut response, self.address, media, 0);
        self.socket
            .send_to(&Message::Response(response).to_bytes(), from)
            .await
            .unwrap();
    }
    /// The phone that rings turns the call down, for example as busy.
    async fn decline(&self, status: StatusCode, tag: &str) {
        let (invite, from) = self
            .ringing
            .lock()
            .unwrap()
            .clone()
            .expect("no ringing call");
        let mut response = rvoip_sip_dialog::transaction::utils::response_builders::create_response(
            &invite, status,
        );
        if let Some(rvoip_sip_core::TypedHeader::To(to)) = response
            .headers
            .iter_mut()
            .find(|h| matches!(h, rvoip_sip_core::TypedHeader::To(_)))
        {
            to.set_tag(tag);
        }
        self.socket
            .send_to(&Message::Response(response).to_bytes(), from)
            .await
            .unwrap();
    }
    fn count(&self, method: Method) -> usize {
        let methods = self.methods.lock().unwrap();
        methods.iter().filter(|seen| **seen == method).count()
    }
    async fn new() -> Self {
        Self::with_audio(None).await
    }
    async fn with_audio(payload: Option<u8>) -> Self {
        Self::with_audio_for_user(payload, "+14155550123").await
    }
    async fn with_audio_for_user(payload: Option<u8>, user: &str) -> Self {
        let expected_user = user.to_owned();
        let media = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let media_port = media.local_addr().unwrap().port();
        let media_target = Arc::new(Mutex::new(None));
        let capture_target = media_target.clone();
        let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let wire = socket.clone();
        let dialog = Arc::new(Mutex::new(None::<Dialog>));
        let seen_dialog = dialog.clone();
        let address = socket.local_addr().unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let methods = Arc::new(Mutex::new(Vec::new()));
        let info = Arc::new(Mutex::new(Vec::new()));
        let info_seen = info.clone();
        let (responses_seen, info_responses) = tokio::sync::watch::channel(Vec::new());
        let reject_info = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let info_rejected = reject_info.clone();
        let ledger = Arc::new(Mutex::new(None::<std::path::PathBuf>));
        let recorded = ledger.clone();
        let captured = calls.clone();
        let seen = methods.clone();
        let method_seen = Arc::new(tokio::sync::Notify::new());
        let changed = method_seen.clone();
        let reject_refresh = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let reject = reject_refresh.clone();
        let unreachable = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let lost = unreachable.clone();
        let ringing = Arc::new(Mutex::new(None));
        let rung = ringing.clone();
        let picked_up = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let crossed = picked_up.clone();
        let unattended = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let nobody_there = unattended.clone();
        let acks_need_record = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let recorded_first = acks_need_record.clone();
        let task = tokio::spawn(async move {
            let mut data = [0; 16384];
            let mut original = None;
            let mut invited: Option<(Vec<u8>, Vec<u8>)> = None;
            loop {
                let (n, from) = wire.recv_from(&mut data).await.unwrap();
                // On a busy machine the phone's answer may come so late that the
                // server repeats its INVITE, byte for byte. That is no new call
                // and no new effect, so the same answer goes back once more.
                if let Some((_, answer)) = invited.as_ref().filter(|(i, _)| i == &data[..n]) {
                    wire.send_to(answer, from).await.unwrap();
                    continue;
                }
                let Ok(message) = parse_message(&data[..n]) else {
                    continue;
                };
                let request = match message {
                    Message::Request(request) => request,
                    Message::Response(response) => {
                        if let Some(value) = response.raw_header_value(&HeaderName::CSeq) {
                            let mut fields = value.split_whitespace();
                            if let (Some(sequence), Some("INFO" | "BYE")) =
                                (fields.next(), fields.next())
                            {
                                responses_seen.send_modify(|responses| {
                                    assert!(responses.len() < 256);
                                    responses.push((
                                        sequence.parse::<u32>().unwrap(),
                                        format!("{:?}", response.status),
                                    ));
                                });
                            }
                        }
                        continue;
                    }
                };
                if request.method() == Method::Ack
                    && recorded_first.load(std::sync::atomic::Ordering::Acquire)
                {
                    let path = recorded.lock().unwrap().clone().unwrap();
                    let db = rusqlite::Connection::open_with_flags(
                        path,
                        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                    )
                    .unwrap();
                    assert_eq!(
                        initial::journal::answers(&db, &request.call_id().unwrap().value()),
                        1,
                        "an answer was acknowledged before it was recorded"
                    );
                }
                seen.lock().unwrap().push(request.method());
                changed.notify_one();
                let mut response = match request.method() {
                    Method::Invite => {
                        let path = recorded
                            .lock()
                            .unwrap()
                            .clone()
                            .expect("ledger installed before callback");
                        let db = rusqlite::Connection::open_with_flags(
                            path,
                            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                        )
                        .unwrap();
                        // Only this operation's committed Dial may emit the
                        // initial INVITE, never a cut or a settled predecessor.
                        let durable = submitting_move(&db, &request.call_id().unwrap().value())
                            || initial::journal::submitting(
                                &db,
                                &request.call_id().unwrap().value(),
                            );
                        if request.to().and_then(|to| to.tag()).is_some() {
                            let established = seen_dialog
                                .lock()
                                .unwrap()
                                .clone()
                                .expect("refresh needs an established dialog");
                            assert_eq!(request.call_id().unwrap().value(), established.call_id);
                            assert_eq!(
                                request.from().and_then(|from| from.tag()).unwrap(),
                                established.local_tag
                            );
                            assert_eq!(
                                request.to().and_then(|to| to.tag()),
                                Some("canonical-telephone-peer")
                            );
                            assert!(!durable, "refresh reused the original submission interval");
                            assert_eq!(request.uri.user.as_deref(), Some("peer"));
                        } else {
                            assert!(
                                durable,
                                "SIP IO preceded durable exact allocation/submission correlation"
                            );
                            assert_eq!(request.uri.user.as_deref(), Some(expected_user.as_str()));
                            original = Some(request.clone());
                            *rung.lock().unwrap() = Some((request.clone(), from));
                        }
                        assert_eq!(request.uri.host_port(), address.to_string());
                        captured
                            .lock()
                            .unwrap()
                            .push(request.call_id().unwrap().value());
                        rvoip_sip_dialog::transaction::utils::response_builders::create_response(
                            &request,
                            if request.to().and_then(|to| to.tag()).is_some()
                                && reject.load(std::sync::atomic::Ordering::Acquire)
                            {
                                StatusCode::NotAcceptableHere
                            } else if payload.is_some()
                                && !nobody_there.load(std::sync::atomic::Ordering::Acquire)
                            {
                                StatusCode::Ok
                            } else {
                                StatusCode::Ringing
                            },
                        )
                    }
                    Method::Info => {
                        let established = seen_dialog.lock().unwrap().clone().unwrap();
                        assert_eq!(request.call_id().unwrap().value(), established.call_id);
                        assert_eq!(request.uri.user.as_deref(), Some("peer"));
                        assert_eq!(request.uri.host_port(), address.to_string());
                        let path = recorded.lock().unwrap().clone().unwrap();
                        let db = rusqlite::Connection::open_with_flags(
                            path,
                            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                        )
                        .unwrap();
                        let admitted: bool = db.query_row(signal_evidence!("SELECT EXISTS(SELECT 1 FROM sent_targets g JOIN signals o ON o.record_id=g.operation_record_id WHERE g.target_kind IN ('sip-initial','sip-established') AND json_extract(g.target_json,'$.call_tag')=?1 AND g.attempted=1 AND g.frame_id IS NOT NULL AND g.disposition IS NULL AND o.state='preparing' AND g.channel='sip-info')"),[signal_binding_tag!(established.call_id)],|r|r.get(0)).unwrap();
                        assert!(admitted, "SIP INFO preceded exact durable signal admission");
                        info_seen.lock().unwrap().push(data[..n].to_vec());
                        // method_seen can fire before durable target verification.
                        // Wake INFO observers again once the packet is recorded.
                        changed.notify_waiters();
                        rvoip_sip_dialog::transaction::utils::response_builders::create_response(
                            &request,
                            if info_rejected.load(std::sync::atomic::Ordering::Acquire) {
                                StatusCode::Forbidden
                            } else {
                                StatusCode::Ok
                            },
                        )
                    }
                    Method::Bye if lost.load(std::sync::atomic::Ordering::Acquire) => continue,
                    Method::Cancel | Method::Bye => {
                        rvoip_sip_dialog::transaction::utils::response_builders::create_response(
                            &request,
                            StatusCode::Ok,
                        )
                    }
                    Method::Ack => continue,
                    _ => panic!("unexpected fixture request"),
                };
                if request.method() == Method::Invite
                    && payload.is_some()
                    && response.status == StatusCode::Ok
                {
                    let pt = payload.unwrap();
                    let port = std::str::from_utf8(&request.body)
                        .unwrap()
                        .lines()
                        .find_map(|l| l.strip_prefix("m=audio "))
                        .unwrap()
                        .split_whitespace()
                        .next()
                        .unwrap()
                        .parse::<u16>()
                        .unwrap();
                    *capture_target.lock().unwrap() =
                        Some(std::net::SocketAddr::new(from.ip(), port));
                    if let Some(rvoip_sip_core::TypedHeader::To(to)) = response
                        .headers
                        .iter_mut()
                        .find(|h| matches!(h, rvoip_sip_core::TypedHeader::To(_)))
                    {
                        to.set_tag("canonical-telephone-peer");
                    }
                    let mut observed_dialog = seen_dialog.lock().unwrap();
                    let initial_uri = observed_dialog
                        .as_ref()
                        .map_or_else(|| request.uri.to_string(), |old| old.initial_uri.clone());
                    *observed_dialog = Some(Dialog {
                        remote: from,
                        from: request.raw_header_value(&HeaderName::From).unwrap(),
                        local_tag: request.from().and_then(|from| from.tag()).unwrap().into(),
                        offer: std::str::from_utf8(&request.body).unwrap().into(),
                        to: response.raw_header_value(&HeaderName::To).unwrap(),
                        call_id: request.call_id().unwrap().value(),
                        initial_uri,
                    });
                    drop(observed_dialog);
                    with_audio_answer(&mut response, address, media_port, pt);
                }
                let answer = Message::Response(response).to_bytes();
                wire.send_to(&answer, from).await.unwrap();
                if request.method() == Method::Invite {
                    invited = Some((data[..n].to_vec(), answer.to_vec()));
                }
                if request.method() == Method::Cancel
                    && !crossed.load(std::sync::atomic::Ordering::Acquire)
                {
                    let response =
                        rvoip_sip_dialog::transaction::utils::response_builders::create_response(
                            original.as_ref().unwrap(),
                            StatusCode::RequestTerminated,
                        );
                    wire.send_to(&Message::Response(response).to_bytes(), from)
                        .await
                        .unwrap();
                }
            }
        });
        Self {
            socket,
            dialog,
            info_sequence: std::sync::atomic::AtomicU32::new(2),
            rtp_sequence: std::sync::atomic::AtomicU16::new(1),
            rtp_clock: tokio::time::Instant::now(),
            rtp_stamp: std::sync::atomic::AtomicU32::new(0),
            address,
            calls,
            methods,
            method_seen,
            info,
            info_responses,
            reject_info,
            reject_refresh,
            unreachable,
            ledger,
            ringing,
            unattended,
            picked_up,
            acks_need_record,
            media,
            media_target,
            task,
        }
    }
    // A passive tone has no operation to await. Correlate the SIP response
    // independently of delivery, even when it precedes waiter registration.
    async fn info_response(&self, packet: &str) -> String {
        let sequence = packet
            .lines()
            .find_map(|line| line.strip_prefix("CSeq: "))
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .parse::<u32>()
            .unwrap();
        let mut responses = self.info_responses.clone();
        let received = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            responses.wait_for(|rows| rows.iter().any(|(id, _)| *id == sequence)),
        )
        .await
        .expect("exact SIP INFO received no correlated response")
        .unwrap();
        received
            .iter()
            .find(|(id, _)| *id == sequence)
            .unwrap()
            .1
            .clone()
    }
    async fn digit(&self, digit: &str) -> Vec<u8> {
        let (remote, from, to, call_id) = {
            let guard = self.dialog.lock().unwrap();
            let d = guard.as_ref().unwrap();
            (d.remote, d.to.clone(), d.from.clone(), d.call_id.clone())
        };
        let body = format!("Signal={digit}\r\nDuration=160\r\n");
        let sequence = self
            .info_sequence
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let message=format!("INFO sip:replacement@{remote} SIP/2.0\r\nVia: SIP/2.0/UDP {};branch=z9hG4bK-connect-{};rport\r\nMax-Forwards: 70\r\nFrom: {from}\r\nTo: {to}\r\nCall-ID: {call_id}\r\nCSeq: {sequence} INFO\r\nContent-Type: application/dtmf-relay\r\nContent-Length: {}\r\n\r\n{body}",self.address,uuid::Uuid::new_v4().simple(),body.len());
        self.socket
            .send_to(message.as_bytes(), remote)
            .await
            .unwrap();
        message.into_bytes()
    }
    async fn rtp(&self, payload: u8) {
        self.rtp_pattern(payload, 16).await;
    }
    async fn rtp_pattern(&self, payload: u8, period: usize) {
        assert!(period > 1 && 160 % period == 0);
        for _ in 0..30u16 {
            self.send_rtp_marker(payload, period).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    async fn send_rtp_marker(&self, payload: u8, period: usize) {
        let samples = std::array::from_fn(|i| if i % period < period / 2 { 0x80 } else { 0x00 });
        self.send_rtp_frame(payload, &samples).await;
    }
    async fn send_rtp_frame(&self, payload: u8, samples: &[u8; 160]) {
        let target = self.media_target.lock().unwrap().unwrap();
        let sequence = self
            .rtp_sequence
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut packet = vec![0x80, payload];
        packet.extend_from_slice(&sequence.to_be_bytes());
        // A phone counts samples, so its stamps are whole frames apart, also
        // when this task was late and sends two frames at once. Stamps taken
        // from the clock are not, and they meet a known fault of the server
        // with sound from phones, which is followed up apart from this
        // test. After a silence the stamp moves on by the whole frames that
        // passed.
        let frame = samples.len() as u32;
        let now = (self.rtp_clock.elapsed().as_micros() * 8 / 1000) as u32;
        let last = self.rtp_stamp.load(std::sync::atomic::Ordering::Relaxed);
        let frames = (now.saturating_sub(last) / frame).max(1);
        let stamp = last.wrapping_add(frames * frame);
        self.rtp_stamp
            .store(stamp, std::sync::atomic::Ordering::Relaxed);
        packet.extend_from_slice(&stamp.to_be_bytes());
        packet.extend_from_slice(&0x19374621u32.to_be_bytes());
        packet.extend_from_slice(samples);
        self.media.send_to(&packet, target).await.unwrap();
    }
    async fn wait_info_after(&self, before: usize) {
        tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                let changed = self.method_seen.notified();
                let count = self.info.lock().unwrap().len();
                if count > before {
                    assert_eq!(count, before + 1, "duplicate SIP INFO");
                    return;
                }
                changed.await;
            }
        })
        .await
        .expect("private SIP INFO missing");
    }

    async fn wait_method(&self, method: Method) {
        tokio::time::timeout(Duration::from_secs(8), async {
            while !self.methods.lock().unwrap().contains(&method) {
                self.method_seen.notified().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("missing SIP {method:?}"));
    }
    async fn wait_calls(&self, calls: usize) {
        tokio::time::timeout(Duration::from_secs(8), async {
            while self.unique() < calls {
                self.method_seen.notified().await;
            }
        })
        .await
        .expect("the phone is called");
    }
    fn unique(&self) -> usize {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>()
            .len()
    }
}
impl Drop for PeerSip {
    fn drop(&mut self) {
        self.task.abort();
    }
}
fn sip_rtp_payload(packet: &[u8], payload: u8) -> Option<&[u8]> {
    if packet.len() < 12 || packet[0] >> 6 != 2 || (200..=211).contains(&packet[1]) {
        return None;
    }
    assert_eq!(packet[1] & 0x7f, payload);
    let mut header = 12 + usize::from(packet[0] & 15) * 4;
    if packet[0] & 0x10 != 0 {
        header += 4 + 4 * usize::from(u16::from_be_bytes([packet[header + 2], packet[header + 3]]));
    }
    let end = if packet[0] & 0x20 != 0 {
        packet.len() - usize::from(*packet.last().unwrap())
    } else {
        packet.len()
    };
    Some(&packet[header..end])
}

/// The telephone ports of this process, in three groups of 64 below the ports
/// that the system hands out. A server learns where a phone is from what it
/// receives, so a test beside this one that took a port just given back would
/// get this phone's sound, and send it its own. A process keeps its ports until
/// it ends, by the listener it holds.
fn media_ports(group: u16) -> (u16, u16) {
    static PLACE: std::sync::OnceLock<(u16, std::net::TcpListener)> = std::sync::OnceLock::new();
    let (place, _) = PLACE.get_or_init(|| {
        let near = (std::process::id() % 60) as u16;
        (0..60)
            .map(|next| (near + next) % 60)
            .find_map(|place| {
                let held = std::net::TcpListener::bind(("127.0.0.1", 19_900 + place)).ok()?;
                Some((place, held))
            })
            .expect("sixty tests with telephones run already")
    });
    let first = 20_000 + place * 192 + group * 64;
    (first, first + 63)
}
async fn sip_audio(peer: &PeerSip, payload: u8, duration: Duration) -> usize {
    let until = tokio::time::Instant::now() + duration;
    let mut bytes = [0; 4096];
    let mut marked = 0;
    while let Ok(Ok((n, _))) =
        tokio::time::timeout_at(until, peer.media.recv_from(&mut bytes)).await
    {
        let Some(data) = sip_rtp_payload(&bytes[..n], payload) else {
            continue;
        };
        if data.iter().any(|b| {
            if payload == 0 {
                !matches!(*b, 0xff | 0x7f)
            } else {
                !matches!(*b, 0xd5 | 0x55)
            }
        }) {
            marked += 1;
        }
    }
    marked
}
async fn set_credential_operations(
    f: &Fixture,
    identity: &str,
    key: &str,
    operations: Vec<String>,
) {
    let store = f.server.store.clone();
    let admin = store.authenticate(&f.admin).unwrap();
    let identity = identity.to_owned();
    let key = key.to_owned();
    tokio::task::spawn_blocking(move || {
        store
            .set_credential_operations_for_test(&admin, &identity, &key, &operations)
            .unwrap();
    })
    .await
    .unwrap();
}

#[cfg(feature = "test-support")]
async fn hold_sip_registration(
    f: &Fixture,
    id: String,
) -> (std::sync::mpsc::Sender<()>, tokio::task::JoinHandle<()>) {
    let service = f.server.service.clone();
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let holder = tokio::task::spawn_blocking(move || {
        service
            .with_sip_route_registration_for_test(&id, || {
                entered.send(()).unwrap();
                released.recv_timeout(Duration::from_secs(15)).unwrap();
            })
            .unwrap();
    });
    ready.await.unwrap();
    (release, holder)
}
#[cfg(feature = "test-support")]
async fn first_sip_programme_packets(peer: &PeerSip, native: &mut Peer) {
    first_sip_markers(peer, native, 8, 32).await;
}

#[cfg(feature = "test-support")]
async fn first_sip_markers(peer: &PeerSip, native: &mut Peer, to_native: usize, to_sip: usize) {
    first_sip_markers_from(peer, native, audio_probe_ssrc(0), to_native, to_sip).await;
}

#[cfg(feature = "test-support")]
async fn first_sip_markers_from(
    peer: &PeerSip,
    native: &mut Peer,
    native_ssrc: u32,
    to_native: usize,
    to_sip: usize,
) {
    use super::super::super::super::cleanup::pcmu_marker;
    use rvoip_uctp::substrate::{pack_rtp_datagram, RtpDatagram, RtpMediaPayload};

    // Preserve each original clock and SSRC. Every earlier packet has period 16.
    // Only one packet per direction contains its new frequency. Silent fillers
    // keep playout moving without polluting the following duplex audience check.
    let source = async {
        peer.send_rtp_marker(0, to_native).await;
        for _ in 0..12 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            peer.send_rtp_frame(0, &[0xff; 160]).await;
        }
    };
    let receive = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let bytes = native.client.receive_native_media_datagram().await.unwrap();
            if pcmu_marker::tone_decoded(&bytes, native.handle, to_native) {
                break;
            }
        }
    });
    let (_, first) = tokio::join!(source, receive);
    first.expect("first post-completion PCMU marker must decode with SIP registration held");

    let source = async {
        for frame in 0..13 {
            native.sequence += 1;
            let samples = (0..160)
                .map(|i| {
                    if frame != 0 {
                        0xff
                    } else if i % to_sip < to_sip / 2 {
                        0x80
                    } else {
                        0x00
                    }
                })
                .collect::<Vec<_>>();
            let packet = pack_rtp_datagram(&RtpDatagram {
                flags: 0,
                stream_local_id: native.handle,
                seq: native.sequence,
                rtp: RtpMediaPayload {
                    payload: samples.into(),
                    payload_type: 0,
                    sequence_number: native.sequence as u16,
                    timestamp: (native.clock.elapsed().as_micros() * 8 / 1000) as u32,
                    ssrc: native_ssrc,
                },
            })
            .unwrap();
            native.client.send_native_media_datagram(&packet).unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let receive = tokio::time::timeout(Duration::from_secs(2), async {
        let mut buffer = [0; 4096];
        loop {
            let (n, _) = peer.media.recv_from(&mut buffer).await.unwrap();
            if sip_rtp_payload(&buffer[..n], 0)
                .is_some_and(|data| pcmu_marker::payload_has_tone(data, to_sip))
            {
                break;
            }
        }
    });
    let (_, first) = tokio::join!(source, receive);
    first.expect("first native programme packet must decode on actual SIP with registration held");
}

/// A phone whose account lost its rights was hung up, once. It and the person
/// who stayed do not hear each other, nobody is called again, and that person
/// keeps their own connection.
async fn line_ended(peers: &mut [Peer], phone: &PeerSip, payload: u8) {
    // The switch already ended the device that this phone replaced.
    peers[1].live = false;
    tokio::join!(phone.rtp(payload), private_input_isolation(peers));
    let (_, leaked) = tokio::join!(
        probe(peers, 0, &[], "telephone-line-ended"),
        sip_audio(phone, payload, Duration::from_millis(2600)),
    );
    assert_eq!(leaked, 0, "sound reached a phone without an account");
    let methods = phone.methods.lock().unwrap().clone();
    let byes = methods.iter().filter(|m| **m == Method::Bye).count();
    assert_eq!(byes, 1, "{methods:?}");
    assert_eq!(phone.unique(), 1, "the phone was called again");
}

/// The call's record agrees: the phone is out, and whoever stayed is in.
async fn phone_gone(f: &Fixture, key: &str, cid: &str, peers: &[Peer]) {
    let moved = peers[1].participant.clone();
    rejoin::gone(f, key, cid, &moved).await;
    let (_, devices) = try_current_connections(f, key, cid, &moved).unwrap();
    assert!(
        devices
            .iter()
            .any(|d| d.participant_id == peers[0].participant),
        "the person who stayed lost their connection: {devices:?}"
    );
}

async fn sip_native_duplex(peer: &PeerSip, peers: &mut [Peer], payload: u8, name: &str) {
    let receive = async {
        let until = tokio::time::Instant::now() + Duration::from_millis(900);
        let mut marked = 0;
        while let Ok(Ok(bytes)) =
            tokio::time::timeout_at(until, peers[0].client.receive_native_media_datagram()).await
        {
            let packet = rvoip_uctp::substrate::unpack_rtp_datagram(&bytes).unwrap();
            assert_eq!(packet.stream_local_id, peers[0].handle);
            if packet
                .rtp
                .payload
                .iter()
                .any(|b| !matches!(*b, 0xff | 0x7f))
            {
                marked += 1;
            }
        }
        marked
    };
    let (_, marked) = tokio::join!(peer.rtp(payload), receive);
    eprintln!("SIP/native audio {name}: direction=sip-to-native marked={marked}");
    assert!(
        marked > 10,
        "{name}: SIP input did not reach retained native peer: {marked}"
    );
    let (_, marked) = tokio::join!(
        probe(peers, 0, &[], name),
        sip_audio(peer, payload, Duration::from_millis(2600))
    );
    eprintln!("SIP/native audio {name}: direction=native-to-sip marked={marked}");
    assert!(
        marked > 10,
        "{name}: retained native input did not reach SIP target: {marked}"
    );
}
async fn private_input_isolation(peers: &mut [Peer]) {
    private_input_isolation_after_programme(peers, false).await;
}
async fn private_input_isolation_after_programme(peers: &mut [Peer], incumbent: bool) {
    use super::super::super::super::cleanup::pcmu_marker;
    let mut incumbent_packets = 0;
    let until = tokio::time::Instant::now() + Duration::from_millis(900);
    loop {
        let receives = peers
            .iter_mut()
            .enumerate()
            .filter(|(_, p)| p.live && p.handle != 0)
            .map(|(i, p)| {
                Box::pin(async move { (i, p.client.receive_native_media_datagram().await) })
            })
            .collect::<Vec<_>>();
        tokio::select! {
            _=tokio::time::sleep_until(until)=>break,
            ((i,bytes),_,_)=select_all(receives)=>{
                let packet=rvoip_uctp::substrate::unpack_rtp_datagram(&bytes.unwrap()).unwrap();
                let audio = &packet.rtp.payload;
                if audio.iter().all(|b| matches!(*b, 0xff | 0x7f)) {
                    continue;
                }
                // The early preparation witness has just sent active public speakers.
                // Each listener may drain its own queued incumbent programme. The
                // private SIP sender uses period 16 throughout this privacy check.
                let expected = if incumbent { [8, 32].get(i).copied() } else { None };
                assert!(
                    expected.is_some_and(|period| pcmu_marker::payload_has_tone(audio, period))
                        && !pcmu_marker::payload_has_tone(audio, 16),
                    "unexpected non-silent audio reached native receiver {i} during private SIP input"
                );
                incumbent_packets += 1;
            }
        }
    }
    if incumbent {
        eprintln!("SIP early private isolation: queued incumbent markers={incumbent_packets}");
    }
}
fn saved(f: &Fixture) -> rusqlite::Connection {
    rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap()
}
fn said(update: &rvoip_uctp::v2::payloads::OperationUpdated) -> String {
    serde_json::to_value(update.state)
        .unwrap()
        .as_str()
        .unwrap()
        .to_owned()
}
/// What an application reads: the status of the move, asked over HTTP.
async fn wire(
    controller: &mut CanonicalHttpClient,
    command: &TransitionCommand,
) -> rvoip_uctp::v2::payloads::OperationUpdated {
    let until = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let read = controller
            .operation_get(
                &command.operation_id,
                CommandScope {
                    conversation_id: Some(command.conversation_id.clone()),
                    session_id: Some(command.session_id.clone()),
                    connection_id: command.connection_id.clone(),
                    ..Default::default()
                },
            )
            .await;
        match read {
            Ok(record) => return record,
            Err(connect_client::ClientError::Application(e))
                if e.code == "authority-busy" && tokio::time::Instant::now() < until =>
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(error) => panic!("status read refused: {error:?}"),
        }
    }
}
/// Read until the move has ended, however it ended.
async fn wire_end(
    controller: &mut CanonicalHttpClient,
    command: &TransitionCommand,
) -> rvoip_uctp::v2::payloads::OperationUpdated {
    let until = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let record = wire(controller, command).await;
        if matches!(
            said(&record).as_str(),
            "failed" | "cancelled" | "unknown" | "completed"
        ) {
            return record;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "the move did not end: {record:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
/// Read until the move says one of `wanted`. A move that ended otherwise fails.
async fn wire_until(
    controller: &mut CanonicalHttpClient,
    command: &TransitionCommand,
    wanted: &[&str],
) -> rvoip_uctp::v2::payloads::OperationUpdated {
    let until = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let record = wire(controller, command).await;
        let state = said(&record);
        if wanted.contains(&state.as_str()) {
            return record;
        }
        assert!(
            !matches!(
                state.as_str(),
                "failed" | "cancelled" | "unknown" | "completed"
            ),
            "the move ended as {state}, wanted {wanted:?}: {}",
            serde_json::to_value(&record).unwrap()
        );
        assert!(
            tokio::time::Instant::now() < until,
            "the move stayed {state}, wanted {wanted:?}: {}",
            serde_json::to_value(&record).unwrap()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
async fn until(check: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(15), async {
        while !check() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_telephone_replacement_uses_same_core_records_call_before_io_and_releases_ring_readers_on_revocation(
) {
    ringing_case(Stop::RouteCredential).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_telephone_replacement_public_cancel_stops_one_call_preserves_original_and_replays_without_redial(
) {
    ringing_case(Stop::PublicCancel).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_telephone_replacement_no_answer_deadline_stops_one_call_without_changing_original_route(
) {
    ringing_case(Stop::Deadline).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_telephone_replacement_endpoint_revocation_stops_one_call_and_preserves_original_duplex(
) {
    ringing_case(Stop::Endpoint).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_telephone_movement_actual_pcmu_commits_once_survives_old_authority_and_retires_on_route_loss(
) {
    ringing_case(Stop::AnsweredPcmu).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_telephone_movement_actual_pcma_preserves_negotiated_codec_and_independent_lifetime(
) {
    ringing_case(Stop::AnsweredPcma).await;
}
#[derive(Clone, Copy)]
enum Stop {
    RouteCredential,
    PublicCancel,
    Deadline,
    Endpoint,
    AnsweredPcmu,
    AnsweredPcma,
    ProgrammePcmu,
    CredentialProgramme,
    ProgrammePcma,
    RevokedProgrammePcma,
    RevokedRosterPcma,
    EarlyPrivateProgramme,
    ProjectionRecovery,
    ProjectionRevocation,
    Shutdown,
    Voicemail,
    RejectedConfirmation,
    PrivateCancel,
    PrivateRestart,
    CommittedRestart,
    PrivateDrop,
    CommittedDrop,
    LostReply,
    StreamControl,
    Dtmf,
    DtmfReceive,
    /// The phone's account may not receive tones.
    DtmfToSilentKeys,
    /// The phone's account may not send tones.
    DtmfFromSilentKeys,
    DtmfRefresh,
    DtmfPrivacy,
    DtmfRetained,
    DtmfPrimary,
    ReturnNative,
    ReturnObserver,
    Rejoin,
    Refresh,
}
async fn ringing_case(stop: Stop) {
    telephone_case(stop, false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_telephone_configured_movement_loads_toml_and_drains_owned_sip_listener() {
    telephone_case(Stop::AnsweredPcmu, true).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_telephone_configured_cancel_preserves_original_duplex_and_drains_owned_sip_listener(
) {
    telephone_case(Stop::PublicCancel, true).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_telephone_configured_shutdown_cancels_the_actual_ringing_callback() {
    telephone_case(Stop::Shutdown, true).await;
}
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_telephone_hung_up_after_a_move_lets_the_person_join_again_and_be_heard() {
    ringing_case(Stop::Rejoin).await;
}
async fn telephone_case(stop: Stop, configured: bool) {
    telephone_case_profile(stop, configured, "EdDSA").await;
}
async fn telephone_case_profile(stop: Stop, configured: bool, algorithm: &str) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            std::env::var("RUST_LOG").unwrap_or_else(|_| "connect_service=debug".into()),
        )
        .with_test_writer()
        .try_init();
    let answered = match stop {
        Stop::AnsweredPcmu
        | Stop::ProgrammePcmu
        | Stop::CredentialProgramme
        | Stop::Voicemail
        | Stop::RejectedConfirmation
        | Stop::EarlyPrivateProgramme
        | Stop::PrivateCancel
        | Stop::PrivateRestart
        | Stop::CommittedRestart
        | Stop::PrivateDrop
        | Stop::CommittedDrop
        | Stop::StreamControl
        | Stop::Dtmf
        | Stop::DtmfReceive
        | Stop::DtmfToSilentKeys
        | Stop::DtmfFromSilentKeys
        | Stop::DtmfRefresh
        | Stop::DtmfPrivacy
        | Stop::DtmfRetained
        | Stop::DtmfPrimary
        | Stop::ReturnNative
        | Stop::ReturnObserver
        | Stop::Rejoin
        | Stop::Refresh => Some(0),
        Stop::AnsweredPcma
        | Stop::ProgrammePcma
        | Stop::RevokedProgrammePcma
        | Stop::RevokedRosterPcma
        | Stop::ProjectionRecovery
        | Stop::ProjectionRevocation => Some(8),
        _ => None,
    };
    let peer = if answered.is_some() {
        PeerSip::with_audio(answered).await
    } else {
        PeerSip::new().await
    };
    let sip_bind = std::net::UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let coordinator = if configured {
        None
    } else {
        Some(
            UnifiedCoordinator::new(SipConfig::local("connect-callback-fixture", 0))
                .await
                .unwrap(),
        )
    };
    let adapter = match &coordinator {
        Some(c) => Some(SipAdapter::new(c.clone()).await.unwrap()),
        None => None,
    };
    let configure = |f: &Fixture| {
        let store = &f.server.store;
        let admin = store.authenticate(&f.admin).unwrap();
        let ProvisioningOutcome::Identity {
            identity_id: owner, ..
        } = store
            .execute_provisioning(
                &admin.credential_id,
                ProvisioningCommand::Identity {
                    operation_id: "telephone-route-owner".into(),
                    alias: "telephone-route-owner".into(),
                    kind: IdentityKind::System,
                    display_name: None,
                },
            )
            .unwrap()
        else {
            panic!()
        };
        let route_key = store
            .issue(
                &owner,
                Scope::operator(),
                chrono::Utc::now().timestamp() + 600,
            )
            .unwrap();
        let ProvisioningOutcome::Endpoint { endpoint_id, .. } = store
            .execute_provisioning(
                &route_key.id,
                ProvisioningCommand::Endpoint {
                    operation_id: "telephone-endpoint".into(),
                    identity_id: f.client.identity_id.clone(),
                    device: DeviceSpec {
                        id: "callback-device".into(),
                        kind: "telephone".into(),
                        platform: "isolated-production-fixture".into(),
                    },
                    transport: EndpointTransport::Telephone,
                    address: "+14155550123".into(),
                    capabilities: vec!["audio".into()],
                    secret_ref: Some("config_test_callback".into()),
                },
            )
            .unwrap()
        else {
            panic!()
        };
        store
            .execute_provisioning(
                &route_key.id,
                ProvisioningCommand::VerifyEndpoint {
                    operation_id: "verify-telephone".into(),
                    endpoint_id: endpoint_id.clone(),
                    expected_revision: 0,
                    evidence_ref: "isolated-fixture".into(),
                },
            )
            .unwrap();
        // A phone account that lacks one right has lacked it from the start.
        let keeps = match stop {
            Stop::DtmfToSilentKeys => Some("dtmf.send"),
            Stop::DtmfFromSilentKeys => Some("dtmf.receive"),
            _ => None,
        };
        if let Some(keeps) = keeps {
            let rights = ["sip_dial", "connection.offer", "stream.subscribe", keeps];
            store
                .set_credential_operations_for_test(
                    &admin,
                    &owner,
                    &route_key.id,
                    &rights.map(str::to_owned),
                )
                .unwrap();
        }
        let route = TelephoneReplacementRoute {
            credential_id: route_key.id.clone(),
            policy: TelephoneReplacementPolicy {
                route_reference: "config_test_callback".into(),
                sip_authority: peer.address.to_string(),
                confirmation_digits: "55#".into(),
                timeout_seconds: if matches!(
                    stop,
                    Stop::Deadline
                        | Stop::LostReply
                        | Stop::AnsweredPcmu
                        | Stop::AnsweredPcma
                        | Stop::ProgrammePcmu
                        | Stop::CredentialProgramme
                        | Stop::ProgrammePcma
                        | Stop::RevokedProgrammePcma
                        | Stop::RevokedRosterPcma
                        | Stop::ProjectionRecovery
                        | Stop::ProjectionRevocation
                        | Stop::Voicemail
                        | Stop::RejectedConfirmation
                        | Stop::EarlyPrivateProgramme
                        | Stop::PrivateCancel
                        | Stop::PrivateRestart
                        | Stop::CommittedRestart
                        | Stop::PrivateDrop
                        | Stop::CommittedDrop
                        | Stop::StreamControl
                        | Stop::Dtmf
                        | Stop::DtmfReceive
                        | Stop::DtmfToSilentKeys
                        | Stop::DtmfFromSilentKeys
                        | Stop::DtmfRefresh
                        | Stop::DtmfPrivacy
                        | Stop::DtmfRetained
                        | Stop::DtmfPrimary
                        | Stop::ReturnNative
                        | Stop::ReturnObserver
                        | Stop::Rejoin
                        | Stop::Refresh
                ) {
                    10
                } else {
                    30
                },
            },
            originate: SipOriginateContext::default(),
        };
        if let Some(adapter) = &adapter {
            f.server
                .service
                .install_telephone_replacement_adapter(adapter.clone(), vec![route.clone()])
                .unwrap();
        }
        assert_ne!(owner, f.client.identity_id);
        (
            (endpoint_id, route_key, owner),
            connect_server::canonical_telephone::CanonicalTelephoneConfig {
                carrier_networks: Default::default(),
                media_bind_ip: None,
                advertised: None,
                media_public_ip: None,
                bind: sip_bind,
                media_port_start: media_ports(0).0,
                media_port_end: media_ports(0).1,
                outbound: None,
                initial: vec![],
                unanswered_check: Vec::new(),
                routes: vec![
                    connect_server::canonical_telephone::CanonicalTelephoneRoute {
                        credential_id: route.credential_id,
                        policy: route.policy,
                    },
                ],
            },
        )
    };
    #[cfg(feature = "test-support")]
    let mut retained_config = None;
    let (
        codecs::Running {
            mut f,
            mut clients,
            cid,
            sh,
            th,
        },
        (endpoint, route_key, route_owner),
    ) = if configured {
        if matches!(
            stop,
            Stop::Dtmf
                | Stop::DtmfReceive
                | Stop::DtmfToSilentKeys
                | Stop::DtmfFromSilentKeys
                | Stop::DtmfRefresh
                | Stop::DtmfPrivacy
                | Stop::DtmfRetained
                | Stop::DtmfPrimary
        ) {
            codecs::setup_with_telephone_dtmf(algorithm, configure).await
        } else {
            codecs::setup_with_telephone(configure).await
        }
    } else {
        #[cfg(feature = "test-support")]
        let setup = if matches!(stop, Stop::CredentialProgramme | Stop::Rejoin) {
            let (running, host, source) =
                codecs::setup_with_host_and_source(|f| configure(f).0).await;
            retained_config = Some(source);
            (running, host)
        } else {
            codecs::setup_with_host(|f| configure(f).0).await
        };
        #[cfg(not(feature = "test-support"))]
        let setup = codecs::setup_with_host(|f| configure(f).0).await;
        setup
    };
    *peer.ledger.lock().unwrap() = Some(f.config.database.clone());
    let room = clients[1]
        .list_conversations(Default::default())
        .await
        .unwrap()
        .conversations
        .into_iter()
        .find(|r| r.id == cid)
        .unwrap();
    let member = |identity: &str| {
        room.participants
            .iter()
            .find(|p| p.identity_id == identity)
            .unwrap()
            .participant_id
            .clone()
    };
    let owner = member(&f.client.identity_id);
    let remote = member(&f.peer.identity_id);
    let primary = clients.pop().unwrap();
    let other = clients.pop().unwrap();
    let make = |client, identity, participant, id: &str, handle| Peer {
        client,
        config: None,
        identity,
        participant,
        id: id.into(),
        handle,
        clock: tokio::time::Instant::now(),
        sequence: 1,
        live: true,
    };
    let mut peers = vec![
        make(
            other,
            f.peer.identity_id.clone(),
            remote,
            "codec-source",
            sh,
        ),
        make(
            primary,
            f.client.identity_id.clone(),
            owner,
            "codec-target",
            th,
        ),
    ];
    if matches!(stop, Stop::ReturnObserver) {
        roles::sibling(&f, &cid, &mut peers).await;
    }
    probe(&mut peers, 0, &[1], "telephone-before-callback").await;
    // ORCH-SESSION-START precedes ORCH-REPLACE. A signed negotiation or
    // hearing the retained source alone cannot prove both parties are active.
    if peers.len() >= 2 {
        probe(&mut peers, 1, &[0], "telephone-before-callback-return").await;
        session_activation::observed(&f, &cid, &["codec-source", "codec-target"], "active").await;
    }
    if matches!(stop, Stop::StreamControl) {
        let participant = peers[1].participant.clone();
        let expected = stream_revision(&f, "codec-source");
        stream_control(
            &mut peers[0].client,
            &cid,
            "codec-source",
            "telephone-retain-member-before-move",
            expected,
            "stream.subscribe",
            json!({"subscriptions":[{"from_participant":participant,"kinds":["audio"]}]}),
        )
        .await;
    }
    let controller_key = f
        .server
        .store
        .issue(
            &f.client.identity_id,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let mut cfg = canonical_http_config(&f);
    cfg.credential = controller_key.token.clone();
    let mut controller = CanonicalHttpClient::open(cfg).await.unwrap();
    let command = TransitionCommand {
        operation_id: "production-telephone-replacement".into(),
        conversation_id: cid.clone(),
        session_id: "native-session".into(),
        connection_id: Some("codec-target".into()),
        expected_revision: revision(&f),
        intent: TransitionIntent::Replace {
            endpoint_id: Some(endpoint.clone()),
            candidate_connid: None,
            retained_connid: "codec-source".into(),
            video: None,
        },
        payload_extensions: Default::default(),
    };
    #[cfg(feature = "test-support")]
    if matches!(
        stop,
        Stop::ProgrammePcmu
            | Stop::ProgrammePcma
            | Stop::RevokedProgrammePcma
            | Stop::RevokedRosterPcma
            | Stop::CredentialProgramme
            | Stop::Rejoin
    ) {
        let credential = retained_config
            .as_ref()
            .filter(|_| matches!(stop, Stop::CredentialProgramme))
            .map(|cfg| credential_programme::Prepared::new(&f, cfg));
        let restart = programme_playout::run(
            &f,
            &peer,
            &mut peers,
            answered.unwrap(),
            &mut controller,
            &command,
            &controller_key.id,
            &route_key.id,
            &stop,
            credential,
        )
        .await;
        if matches!(stop, Stop::Rejoin) {
            // The person hangs up the phone and joins again in the browser.
            let stayed = retained_config.as_ref().unwrap();
            let key = &controller_key.id;
            received::send_bye(&peer).await;
            let left = peers.remove(1);
            let person = rejoin::person(&left);
            rejoin::gone(&f, key, &cid, &person.1).await;
            let returned = rejoin::joins(&f, &cid, &mut peers, person, 0, 393).await;
            rejoin::both_ways(&mut peers, returned, 0, "telephone-rejoin").await;
            rejoin::keeps_its_role(&f, &cid, &mut peers, returned, "speaker").await;
            rejoin::renews_sign_in(&f, &mut peers[0], stayed).await;
            rejoin::both_ways(&mut peers, returned, 0, "telephone-rejoin-renewed").await;
            let moved =
                rejoin::moves_on(&f, &cid, &mut peers, returned, 394, &mut controller, key).await;
            rejoin::both_ways(&mut peers, moved, 0, "telephone-rejoin-moved").await;
            assert_eq!(peer.unique(), 1, "somebody was called again");
        }
        drop(peers);
        drop(controller);
        f.server.shutdown().await.unwrap();
        adapter.as_ref().unwrap().drain().await.unwrap();
        coordinator
            .as_ref()
            .unwrap()
            .shutdown_gracefully(Some(Duration::from_secs(3)))
            .await
            .unwrap();
        if let Some(proof) = restart {
            proof
                .reopen(f.config, &command, &controller_key, &peer)
                .await;
        }
        return;
    }
    // Keep a real request socket unread until the actual callback proves
    // admission; then discard that physical reply and recover the logical ID.
    let unread_reply = if matches!(stop, Stop::LostReply) {
        Some(restart::submit_without_read(&f, &controller_key.token, &command).await)
    } else {
        #[cfg(feature = "test-support")]
        if matches!(stop, Stop::EarlyPrivateProgramme) {
            programme_playout::early::through_private_activation(
                &f,
                &mut controller,
                &command,
                &mut peers,
                &peer,
                answered.unwrap(),
            )
            .await;
        } else {
            controller.transition(command.clone()).await.unwrap();
        }
        #[cfg(not(feature = "test-support"))]
        controller.transition(command.clone()).await.unwrap();
        None
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while peer.unique() == 0 {
        if unread_reply.is_some() {
            // The intentionally unread request races the first status poll.
            // Wait for admission rather than treating a private not-found
            // refusal as a failed callback.
            let exists: bool = rusqlite::Connection::open_with_flags(
                &f.config.database,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap()
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM operations WHERE operation_id=?1 AND owner_id=?2)",
                [&command.operation_id, &f.client.identity_id],
                |r| r.get(0),
            )
            .unwrap();
            if !exists {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "unread HTTP replacement was not admitted"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
                continue;
            }
        }
        let state = status(&f, &controller_key.id, &command.operation_id).await;
        assert!(
            !matches!(
                state.state,
                OperationState::Failed | OperationState::Unknown | OperationState::Cancelled
            ),
            "callback refused before IO: {state:?}"
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "callback did not reach wire: {state:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    if let Some(socket) = unread_reply {
        drop(socket); // No response header/body or acceptance ACK was read.
        let raw = peer.calls.lock().unwrap().len();
        let replay = controller.transition(command.clone()).await.unwrap();
        assert_eq!(
            replay.state,
            rvoip_uctp::v2::payloads::OperationState::Preparing
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(
            peer.calls.lock().unwrap().len(),
            raw,
            "lost command reply caused another INVITE"
        );
    }
    if matches!(stop, Stop::Shutdown) {
        let during = status(&f, &controller_key.id, &command.operation_id).await;
        assert_eq!(during.state, OperationState::Preparing);
        assert_eq!(peer.unique(), 1);
        drop(peers);
        restart::without_redial(
            f,
            command,
            &controller_key.token,
            &peer,
            sip_bind,
            during,
            None,
            false,
        )
        .await;
        return;
    }
    if let Some(payload) = answered {
        // The phone has answered. What an application reads: the move is
        // being prepared, it has no result, and nothing has switched.
        until(|| peer.methods.lock().unwrap().contains(&Method::Ack)).await;
        let prepared = wire_until(&mut controller, &command, &["preparing"]).await;
        assert!(prepared.result.is_none(), "answered move: {prepared:?}");
        // The same command again changes nothing and calls nobody.
        let invites = peer.calls.lock().unwrap().len();
        controller.transition(command.clone()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(
            peer.calls.lock().unwrap().len(),
            invites,
            "the same command called the phone again"
        );
        assert_eq!(peer.unique(), 1);
        let db = saved(&f);
        let mut packet = [0; 4096];
        let output_until = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let (n, _) = tokio::time::timeout_at(output_until, peer.media.recv_from(&mut packet))
                .await
                .unwrap()
                .unwrap();
            if n >= 12 && packet[0] >> 6 == 2 && packet[1] & 0x7f == payload {
                assert!(
                    packet[12..n]
                        .iter()
                        .all(|b| *b == if payload == 0 { 0xff } else { 0xd5 }),
                    "private preparation was not encoded silence"
                );
                break;
            }
        }
        // The switch to the phone is one saved step of the move: the second
        // step that the server issues, after the call itself.
        let readiness = || {
            let steps = movement(&db, &command.operation_id);
            steps.iter().filter(|s| s.get("Issue").is_some()).count() as u64
        };
        if matches!(
            stop,
            Stop::Voicemail
                | Stop::RejectedConfirmation
                | Stop::EarlyPrivateProgramme
                | Stop::PrivateCancel
                | Stop::PrivateRestart
                | Stop::PrivateDrop
        ) {
            // An answered audio-producing endpoint still needs the configured
            // attributed confirmation; audio is not a human/voicemail classifier.
            tokio::join!(
                peer.rtp(payload),
                private_input_isolation_after_programme(
                    &mut peers,
                    matches!(stop, Stop::EarlyPrivateProgramme)
                )
            );
            assert_eq!(readiness(), 0);
            if matches!(stop, Stop::RejectedConfirmation) {
                for digit in ["9", "9", "#"] {
                    peer.digit(digit).await;
                    tokio::time::sleep(Duration::from_millis(80)).await;
                }
            }
            // Still being prepared for whoever asks, and nothing switched.
            let asked = wire(&mut controller, &command).await;
            assert_eq!(said(&asked), "preparing", "{asked:?}");
            assert!(asked.result.is_none());
            assert_eq!(readiness(), 0);
            let pending = status(&f, &controller_key.id, &command.operation_id).await;
            if matches!(stop, Stop::PrivateRestart | Stop::PrivateDrop) {
                drop(peers);
                restart::without_redial(
                    f,
                    command,
                    &controller_key.token,
                    &peer,
                    sip_bind,
                    pending,
                    Some(payload),
                    matches!(stop, Stop::PrivateDrop),
                )
                .await;
                return;
            }
            if matches!(stop, Stop::EarlyPrivateProgramme | Stop::PrivateCancel) {
                controller
                    .request_value(
                        "operation.cancel",
                        json!({"operation_id":command.operation_id}),
                        CommandScope {
                            conversation_id: Some(cid.clone()),
                            session_id: Some(command.session_id.clone()),
                            connection_id: command.connection_id.clone(),
                            operation_id: Some("cancel-private-telephone".into()),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap()
                    .ack()
                    .unwrap();
            }
            until(|| peer.methods.lock().unwrap().contains(&Method::Bye)).await;
            // A cancelled move says cancelled. One that nobody confirmed in
            // time says failed, because its time ran out.
            let end = wire_end(&mut controller, &command).await;
            assert!(end.result.is_none(), "{end:?}");
            if matches!(stop, Stop::EarlyPrivateProgramme | Stop::PrivateCancel) {
                assert_eq!(
                    said(&end),
                    "cancelled",
                    "{}",
                    serde_json::to_value(&end).unwrap()
                );
            } else {
                assert_eq!(
                    said(&end),
                    "failed",
                    "{}",
                    serde_json::to_value(&end).unwrap()
                );
                assert_eq!(
                    serde_json::to_value(&end).unwrap()["problem"]["code"],
                    "expired",
                    "{end:?}"
                );
            }
            assert_eq!(readiness(), 0);
            let raw = peer.calls.lock().unwrap().len();
            let again = controller.transition(command).await.unwrap();
            assert_eq!(
                said(&again),
                said(&end),
                "the same command reads the same end"
            );
            tokio::time::sleep(Duration::from_millis(150)).await;
            assert_eq!(peer.calls.lock().unwrap().len(), raw);
            assert_eq!(peer.unique(), 1);
            probe(
                &mut peers,
                0,
                &[1],
                "telephone-unconfirmed-retains-original-remote",
            )
            .await;
            probe(
                &mut peers,
                1,
                &[0],
                "telephone-unconfirmed-retains-original-source",
            )
            .await;
            drop(peers);
            f.server.shutdown().await.unwrap();
            assert_sip_listener_released(sip_bind);
            return;
        }
        // Output alone cannot confirm. An early complete sequence stays ineligible.
        for digit in ["5", "5", "#"] {
            peer.digit(digit).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(readiness(), 0, "output-only confirmation became ready");
        let projection_hold = matches!(stop, Stop::ProjectionRecovery | Stop::ProjectionRevocation)
            .then(|| projection_recovery::hold_original(&f, &command.operation_id));
        {
            // Actual decoded input establishes the live private IO incarnation.
            tokio::join!(peer.rtp(payload), async {
                private_input_isolation(&mut peers).await;
                peer.digit("9").await;
                tokio::time::sleep(Duration::from_millis(100)).await;
                assert_eq!(readiness(), 0, "wrong digits became ready");
                let repeated = peer.digit("5").await;
                tokio::time::sleep(Duration::from_millis(80)).await;
                let remote = peer.dialog.lock().unwrap().as_ref().unwrap().remote;
                peer.socket.send_to(&repeated, remote).await.unwrap();
                peer.digit("#").await;
                tokio::time::sleep(Duration::from_millis(100)).await;
                assert_eq!(
                    readiness(),
                    0,
                    "retransmitted INFO counted as another digit"
                );
                for digit in ["5", "5", "#"] {
                    peer.digit(digit).await;
                    tokio::time::sleep(Duration::from_millis(80)).await;
                }
                let ready = tokio::time::timeout(Duration::from_secs(15), async {
                    while readiness() != 1 {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await;
                if ready.is_err() {
                    // Read diagnostics only after the original bound fails. This
                    // must not delay positive digits or change their eligibility.
                    let failed = status(&f, &controller_key.id, &command.operation_id).await;
                    let steps = movement(&db, &command.operation_id);
                    let effects = failed
                        .effects
                        .iter()
                        .map(|e| {
                            json!({
                                "provider":e.provider,"state":e.state,"attempt":e.attempt
                            })
                        })
                        .collect::<Vec<_>>();
                    panic!(
                        "private SIP confirmation readiness timed out: {}",
                        json!({
                            "algorithm":algorithm,"state":failed.state,
                            "problem_code":failed.problem.as_ref().and_then(|p|p.get("code")),
                            "steps":steps,"ready_count":readiness(),"effects":effects
                        })
                    );
                }
            });
        }
        if let Some(held) = projection_hold {
            projection_recovery::waits(&f, &mut controller, &command, &peer).await;
            if matches!(stop, Stop::ProjectionRevocation) {
                // The phone's account is withdrawn while nothing can be saved.
                // The line ends at once all the same.
                projection_recovery::revoke_route(&f, &route_key.id).await;
                until(|| peer.methods.lock().unwrap().contains(&Method::Bye)).await;
                line_ended(&mut peers, &peer, payload).await;
                let unsaved = wire(&mut controller, &command).await;
                assert_eq!(said(&unsaved), "committing", "{unsaved:?}");
                assert!(unsaved.result.is_none(), "{unsaved:?}");
            }
            projection_recovery::release(&held, &mut controller, &command).await;
            if matches!(stop, Stop::ProjectionRevocation) {
                projection_recovery::verify_history(&f, &mut controller, &command, &peer).await;
                phone_gone(&f, &controller_key.id, &cid, &peers).await;
            }
        }
        if matches!(
            stop,
            Stop::ProjectionRevocation | Stop::RevokedProgrammePcma
        ) {
            if matches!(stop, Stop::RevokedProgrammePcma) {
                projection_recovery::verify_refused(&f, &mut controller, &command, &peer).await;
            }
            if matches!(stop, Stop::RevokedProgrammePcma) {
                line_ended(&mut peers, &peer, payload).await;
                phone_gone(&f, &controller_key.id, &cid, &peers).await;
            }
            drop(peers);
            f.server.shutdown().await.unwrap();
            adapter.as_ref().unwrap().drain().await.unwrap();
            coordinator
                .as_ref()
                .unwrap()
                .shutdown_gracefully(Some(Duration::from_secs(3)))
                .await
                .unwrap();
            return;
        }
        // What an application reads at the end: completed, the phone's new
        // connection stands in for the old device, the other person is kept.
        let finished = wire_until(&mut controller, &command, &["completed"]).await;
        let captured = finished.result.as_ref().unwrap();
        assert_eq!(captured["generation"], 2);
        assert_eq!(
            captured["retained_connection_ids"],
            json!([command.intent.retained()])
        );
        assert_eq!(
            captured["admitted_connection_ids"],
            json!([captured["connection_id"]])
        );
        assert_eq!(
            captured["retired_connection_ids"],
            json!([command.connection_id.as_ref().unwrap()])
        );
        assert_eq!(
            captured["replaces"],
            json!(command.connection_id.as_ref().unwrap())
        );
        assert!(captured["conversation_revision"].is_null());
        assert_eq!(peer.unique(), 1, "one call for one move");
        let done = status(&f, &controller_key.id, &command.operation_id).await;
        assert_eq!(done.state, OperationState::Completed);
        peers[1].live = false;
        #[cfg(feature = "test-support")]
        if matches!(stop, Stop::AnsweredPcmu) {
            // The very first packets after the move are heard both ways.
            first_sip_programme_packets(&peer, &mut peers[0]).await;
        }
        sip_native_duplex(&peer, &mut peers, payload, "telephone-after-compound-move").await;
        if matches!(stop, Stop::StreamControl) {
            streams::controls(&f, &cid, &mut peers, &peer, payload, &done).await;
        }
        if matches!(stop, Stop::ReturnNative | Stop::ReturnObserver) {
            let observer = matches!(stop, Stop::ReturnObserver);
            if observer {
                roles::cycle(&f, &cid, &mut peers, &peer, payload, &mut controller).await;
            }
            return_native::run(
                &mut f,
                &cid,
                &mut peers,
                &peer,
                payload,
                &mut controller,
                &controller_key,
                &route_key.id,
                &command,
                &done,
                observer,
            )
            .await;
            drop(peers);
            f.server.shutdown().await.unwrap();
            assert_sip_listener_released(sip_bind);
            return;
        }
        let admin = f.server.store.authenticate(&f.admin).unwrap();
        let old = f
            .server
            .store
            .authenticate(&f.client.credential)
            .unwrap()
            .credential_id;
        f.server.store.revoke(&admin, &old).unwrap();
        f.server.store.revoke(&admin, &controller_key.id).unwrap();
        let reader = f
            .server
            .store
            .issue(
                &f.client.identity_id,
                Scope::operator(),
                chrono::Utc::now().timestamp() + 600,
            )
            .unwrap();
        let mut cfg = canonical_http_config(&f);
        cfg.credential = reader.token.clone();
        controller = CanonicalHttpClient::open(cfg).await.unwrap();
        // Neither the old device nor whoever asked for the move has a sign-in
        // any more. The person reads with a new one from here on.
        for gone in [&f.client.credential, &controller_key.token] {
            let refused = f.server.store.authenticate(gone).unwrap_err();
            assert_eq!(refused.code, "unauthorized");
        }
        f.client.credential = reader.token.clone();
        controller
            .request_value(
                "operation.cancel",
                json!({"operation_id":command.operation_id}),
                CommandScope {
                    conversation_id: Some(cid.clone()),
                    session_id: Some("native-session".into()),
                    connection_id: command.connection_id.clone(),
                    operation_id: Some("late-cancel-moved-telephone".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .ack()
            .unwrap();
        let invites = peer.calls.lock().unwrap().len();
        controller.transition(command.clone()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            peer.calls.lock().unwrap().len(),
            invites,
            "completed replay wrote another INVITE"
        );
        sip_native_duplex(
            &peer,
            &mut peers,
            payload,
            "telephone-independent-of-old-authority",
        )
        .await;
        assert_eq!(
            status(&f, &reader.id, &command.operation_id).await.state,
            OperationState::Completed
        );
        if matches!(stop, Stop::Dtmf) {
            dtmf::exercise(&f, &cid, &mut peers, &peer, payload, &done, &route_key.id).await;
        }
        if matches!(stop, Stop::DtmfToSilentKeys) {
            dtmf::refused(&f, &cid, &mut peers, &peer, payload).await;
        }
        if matches!(stop, Stop::DtmfFromSilentKeys) {
            received::refused(&f, &mut peers, &peer, payload, &done).await;
            drop(peers);
            f.server.shutdown().await.unwrap();
            assert!(peer.methods.lock().unwrap().contains(&Method::Bye));
            assert_eq!(peer.unique(), 1);
            assert_sip_listener_released(sip_bind);
            return;
        }
        if matches!(stop, Stop::DtmfReceive) {
            received::exercise(
                &f,
                &cid,
                &mut peers,
                &peer,
                payload,
                &done,
                &route_key.id,
                algorithm,
            )
            .await;
        }
        if matches!(stop, Stop::DtmfRefresh) {
            received::refresh::exercise(&f, &cid, &mut peers, &peer, payload, &done, algorithm)
                .await;
        }
        if matches!(stop, Stop::DtmfPrimary) {
            received::private_primary::exercise(&f, &peer, &mut peers, &cid, algorithm, &done)
                .await;
            drop(peers);
            f.server.shutdown().await.unwrap();
            assert!(peer.methods.lock().unwrap().contains(&Method::Bye));
            assert_eq!(peer.unique(), 1);
            assert_sip_listener_released(sip_bind);
            return;
        }
        if matches!(stop, Stop::DtmfRetained) {
            received::retained::exercise(&f, &peer, &mut peers, &cid, algorithm, &done).await;
            drop(peers);
            f.server.shutdown().await.unwrap();
            assert!(peer.methods.lock().unwrap().contains(&Method::Bye));
            assert_eq!(peer.unique(), 1);
            assert_sip_listener_released(sip_bind);
            return;
        }
        if matches!(stop, Stop::DtmfPrivacy) {
            received::privacy::exercise(&f, &peer, &mut peers, &cid, algorithm, &done).await;
            drop(peers);
            f.server.shutdown().await.unwrap();
            assert!(peer.methods.lock().unwrap().contains(&Method::Bye));
            assert_eq!(peer.unique(), 1);
            assert_sip_listener_released(sip_bind);
            return;
        }
        let refresh_session = if matches!(stop, Stop::Refresh) {
            let coordinator = coordinator.as_ref().unwrap();
            let sessions = coordinator.list_sessions().await;
            assert_eq!(sessions.len(), 1, "one actual SIP callback session");
            let session = coordinator.session(&sessions[0].session_id);
            let identity = session.dialog_identity().await.unwrap().unwrap();
            assert_eq!(
                Some(identity.call_id),
                peer.calls.lock().unwrap().first().cloned()
            );
            assert_eq!(
                identity.remote_tag.as_deref(),
                Some("canonical-telephone-peer")
            );
            let before = peer.calls.lock().unwrap().len();
            let acks = peer
                .methods
                .lock()
                .unwrap()
                .iter()
                .filter(|m| **m == Method::Ack)
                .count();
            session
                .reinvite()
                .as_session_timer_refresh()
                .send()
                .await
                .unwrap();
            until(|| {
                peer.calls.lock().unwrap().len() == before + 1
                    && peer
                        .methods
                        .lock()
                        .unwrap()
                        .iter()
                        .filter(|m| **m == Method::Ack)
                        .count()
                        == acks + 1
            })
            .await;
            assert_eq!(peer.unique(), 1, "refresh retained the original call");
            sip_native_duplex(
                &peer,
                &mut peers,
                payload,
                "telephone-after-established-refresh",
            )
            .await;
            let before = peer.calls.lock().unwrap().len();
            let acks = peer
                .methods
                .lock()
                .unwrap()
                .iter()
                .filter(|m| **m == Method::Ack)
                .count();
            let offer = peer.dialog.lock().unwrap().as_ref().unwrap().offer.clone();
            peer.reject_refresh
                .store(true, std::sync::atomic::Ordering::Release);
            session.reinvite().with_sdp(offer).send().await.unwrap();
            until(|| {
                peer.calls.lock().unwrap().len() == before + 1
                    && peer
                        .methods
                        .lock()
                        .unwrap()
                        .iter()
                        .filter(|m| **m == Method::Ack)
                        .count()
                        == acks + 1
            })
            .await;
            assert_eq!(peer.unique(), 1, "rejected refresh created another call");
            sip_native_duplex(
                &peer,
                &mut peers,
                payload,
                "telephone-after-rejected-refresh-ack",
            )
            .await;
            Some(session)
        } else {
            None
        };
        if matches!(stop, Stop::CommittedRestart | Stop::CommittedDrop) {
            let before = status(&f, &reader.id, &command.operation_id).await;
            drop(peers);
            restart::without_redial(
                f,
                command,
                &reader.token,
                &peer,
                sip_bind,
                before,
                Some(payload),
                matches!(stop, Stop::CommittedDrop),
            )
            .await;
            return;
        }
        let store = f.server.store.clone();
        let admin = store.authenticate(&f.admin).unwrap();
        let key = route_key.id.clone();
        tokio::time::timeout(
            Duration::from_secs(2),
            tokio::task::spawn_blocking(move || store.revoke(&admin, &key)),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        // Without its route account the phone is hung up, once.
        until(|| peer.methods.lock().unwrap().contains(&Method::Bye)).await;
        if matches!(stop, Stop::AnsweredPcmu | Stop::AnsweredPcma) {
            line_ended(&mut peers, &peer, payload).await;
            phone_gone(&f, &reader.id, &cid, &peers).await;
        }
        if let Some(session) = refresh_session {
            let before = peer.calls.lock().unwrap().len();
            let _ = session.reinvite().as_session_timer_refresh().send().await;
            tokio::time::sleep(Duration::from_millis(350)).await;
            assert_eq!(
                peer.calls.lock().unwrap().len(),
                before,
                "revoked route emitted a refresh"
            );
        }
        assert_eq!(
            status(&f, &reader.id, &command.operation_id).await.state,
            OperationState::Completed
        );
        probe(
            &mut peers,
            0,
            &[],
            "telephone-stop-preserves-retained-native",
        )
        .await;
        assert_eq!(peer.unique(), 1);
        drop(peers);
        f.server.shutdown().await.unwrap();
        if let Some(adapter) = &adapter {
            adapter.drain().await.unwrap();
        }
        if let Some(coordinator) = &coordinator {
            coordinator
                .shutdown_gracefully(Some(Duration::from_secs(3)))
                .await
                .unwrap();
        }
        if configured {
            assert_sip_listener_released(sip_bind);
        }
        return;
    }
    // The phone rings. What an application reads: the move is under way and
    // has no result. What is saved: the request and one call, with the
    // Call-ID that the phone received.
    let during = wire_until(&mut controller, &command, &["accepted", "preparing"]).await;
    assert!(during.result.is_none(), "ringing move: {during:?}");
    let call = peer.calls.lock().unwrap()[0].clone();
    assert!(
        submitting_move(&saved(&f), &call),
        "the call was not saved before it was sent: {:?}",
        movement(&saved(&f), &command.operation_id)
    );
    assert_ne!(route_owner, f.client.identity_id);
    match stop {
        Stop::RouteCredential | Stop::AnsweredPcmu | Stop::AnsweredPcma => {
            // A ringing call retains metadata, never a route-owner permission reader.
            let store = f.server.store.clone();
            let admin = store.authenticate(&f.admin).unwrap();
            let key = route_key.id.clone();
            tokio::time::timeout(
                Duration::from_secs(2),
                tokio::task::spawn_blocking(move || store.revoke(&admin, &key)),
            )
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        }
        Stop::PublicCancel => {
            controller
                .request_value(
                    "operation.cancel",
                    json!({"operation_id":command.operation_id}),
                    CommandScope {
                        conversation_id: Some(cid.clone()),
                        session_id: Some("native-session".into()),
                        connection_id: command.connection_id.clone(),
                        operation_id: Some("cancel-ringing-telephone".into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap()
                .ack()
                .unwrap();
        }
        Stop::Endpoint => {
            let store = f.server.store.clone();
            let key = route_key.id.clone();
            tokio::time::timeout(
                Duration::from_secs(2),
                tokio::task::spawn_blocking(move || {
                    store.execute_provisioning(
                        &key,
                        ProvisioningCommand::RevokeEndpoint {
                            operation_id: "revoke-ringing-endpoint".into(),
                            endpoint_id: endpoint,
                            expected_revision: 1,
                        },
                    )
                }),
            )
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        }
        Stop::ProgrammePcmu
        | Stop::CredentialProgramme
        | Stop::ProgrammePcma
        | Stop::RevokedProgrammePcma
        | Stop::RevokedRosterPcma
        | Stop::ProjectionRecovery
        | Stop::ProjectionRevocation
        | Stop::Voicemail
        | Stop::RejectedConfirmation
        | Stop::EarlyPrivateProgramme
        | Stop::PrivateCancel
        | Stop::PrivateRestart
        | Stop::CommittedRestart
        | Stop::PrivateDrop
        | Stop::CommittedDrop
        | Stop::StreamControl
        | Stop::Dtmf
        | Stop::DtmfReceive
        | Stop::DtmfToSilentKeys
        | Stop::DtmfFromSilentKeys
        | Stop::DtmfRefresh
        | Stop::DtmfPrivacy
        | Stop::DtmfRetained
        | Stop::DtmfPrimary
        | Stop::ReturnNative
        | Stop::ReturnObserver
        | Stop::Rejoin
        | Stop::Refresh => {
            unreachable!("answered refusal cases end before ordinary cancellation")
        }
        Stop::Deadline | Stop::LostReply => {}
        Stop::Shutdown => unreachable!("shutdown case ends before ordinary cancellation"),
    }
    let terminal = if answered.is_some() {
        Method::Bye
    } else {
        Method::Cancel
    };
    until(|| peer.methods.lock().unwrap().contains(&terminal)).await;
    let end = wire_end(&mut controller, &command).await;
    assert!(
        end.result.is_none(),
        "a stopped move has no result: {end:?}"
    );
    assert_eq!(
        said(&end),
        match stop {
            Stop::PublicCancel => "cancelled",
            _ => "failed",
        },
        "{end:?}"
    );
    until(|| peer.methods.lock().unwrap().contains(&Method::Ack)).await;
    let again = controller.transition(command.clone()).await.unwrap();
    assert_eq!(
        serde_json::to_value(again.state).unwrap(),
        serde_json::to_value(end.state).unwrap()
    );
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(peer.unique(), 1);
    probe(&mut peers, 0, &[1], "telephone-after-stop-original-remote").await;
    probe(&mut peers, 1, &[0], "telephone-after-stop-original-source").await;
    drop(peers);
    f.server.shutdown().await.unwrap();
    if let Some(adapter) = &adapter {
        adapter.drain().await.unwrap();
    }
    if let Some(coordinator) = &coordinator {
        coordinator
            .shutdown_gracefully(Some(Duration::from_secs(3)))
            .await
            .unwrap();
    }
    if configured {
        assert_sip_listener_released(sip_bind);
    }
}

fn assert_sip_listener_released(address: std::net::SocketAddr) {
    let _udp = std::net::UdpSocket::bind(address).expect("configured SIP UDP listener released");
    let _tcp = std::net::TcpListener::bind(address).expect("configured SIP TCP listener released");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_telephone_established_refresh_uses_current_route_after_original_authority_expires(
) {
    telephone_case(Stop::Refresh, false).await;
}
