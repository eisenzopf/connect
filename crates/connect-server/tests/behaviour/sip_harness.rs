//! Behaviour harness for the SIP/telephone paths.
//!
//! The phone is a plain SIP user agent on loopback UDP: it answers (or only
//! rings), sends and receives RTP, confirms with DTMF over SIP INFO and can
//! hang up with BYE. The server is configured through its public telephone
//! configuration; nothing here opens the database or names a table.
#![allow(dead_code)]

use super::replace_harness::*;
use connect_protocol::provisioning::*;
use connect_server::{
    canonical::CanonicalServerConfig,
    canonical_telephone::{CanonicalTelephoneConfig, CanonicalTelephoneRoute},
};
use connect_store::{InitialTelephonePolicy, Scope, TelephoneReplacementPolicy};
use rvoip_sip_core::{
    parser::parse_message,
    prelude::{HeaderName, Message, Method, StatusCode},
    types::headers::HeaderAccess,
};
use std::{
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, AtomicU16, AtomicU32, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UdpSocket,
    time::Instant,
};

pub const PHONE_NUMBER: &str = "+14155550123";
pub const ROUTE_REFERENCE: &str = "behaviour_phone_route";
pub const CONFIRMATION: [&str; 3] = ["5", "5", "#"];

#[derive(Clone)]
struct Dialog {
    remote: SocketAddr,
    /// The server's From header (with its tag): our To on requests we send.
    their_from: String,
    /// Our To header with our tag: our From on requests we send.
    our_to: String,
    call_id: String,
}

/// The `Min-SE` in a carrier's 422, in seconds.
pub const CARRIER_MINIMUM: u32 = 3600;

/// What the carrier does while a call is running.
#[derive(Clone, Copy)]
pub struct Carrier {
    /// The session time in its answer, with us as the one who refreshes.
    pub session_expires: Option<u32>,
    /// The carrier says that it refreshes the call itself.
    pub refreshes_itself: bool,
    /// Its answer to a refresh of ours. 0 is no answer at all.
    pub update: u16,
    pub reinvite: u16,
    /// How many of our re-INVITEs get that answer; the rest get a 200.
    pub refusals: usize,
    /// How many dials it refuses with 422, because it wants a session time of
    /// at least [`CARRIER_MINIMUM`].
    pub too_small: usize,
    /// It answers every dial with this status, when set.
    pub declines: Option<u16>,
    /// How often we ask it about a call without a session time, in seconds.
    pub asked_every: u32,
    /// Its Contact is another address than the one we dialled.
    pub contact_at: Option<&'static str>,
    /// Its SDP names an audio address on another machine.
    pub audio_at: Option<&'static str>,
    /// The networks that the server lists for this carrier.
    pub networks: &'static [&'static str],
}
impl Default for Carrier {
    fn default() -> Self {
        Self {
            session_expires: None,
            refreshes_itself: false,
            update: 200,
            reinvite: 200,
            refusals: usize::MAX,
            too_small: 0,
            declines: None,
            asked_every: 900,
            contact_at: None,
            audio_at: None,
            networks: &[],
        }
    }
}

/// A loopback SIP phone.
pub struct Phone {
    socket: Arc<UdpSocket>,
    pub address: SocketAddr,
    dialog: Arc<Mutex<Option<Dialog>>>,
    /// Methods received from the server, in order.
    pub methods: Arc<Mutex<Vec<Method>>>,
    /// Call-IDs of every INVITE received (re-INVITEs included).
    pub invites: Arc<Mutex<Vec<String>>>,
    /// Final responses the server sent to our own requests: (CSeq method, status).
    pub responses: Arc<Mutex<Vec<(String, u16)>>>,
    /// Audio port in each successful answer to a refresh INVITE of ours.
    pub refresh_ports: Arc<Mutex<Vec<u16>>>,
    pub answered: Arc<tokio::sync::Notify>,
    /// Methods that arrived at another address than the one the server dialled.
    pub strayed: Arc<Mutex<Vec<Method>>>,
    elsewhere: Arc<UdpSocket>,
    /// The media direction in each INVITE of the server.
    pub offered: Arc<Mutex<Vec<String>>>,
    /// `Session-Expires`, `Min-SE` and `Supported` of each INVITE of the server.
    pub timers: Arc<Mutex<Vec<[Option<String>; 3]>>>,
    /// Final statuses we gave to the server's own refreshes, in order.
    pub refreshed: Arc<Mutex<Vec<(Method, u16)>>>,
    answer: Arc<AtomicBool>,
    session_expires: u32,
    asked_every: u32,
    cseq: AtomicU32,
    rtp_sequence: AtomicU16,
    clock: Instant,
    pub media: UdpSocket,
    media_target: Arc<Mutex<Option<SocketAddr>>>,
    networks: &'static [&'static str],
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Phone {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Phone {
    /// A phone that answers with PCMU when `answer` is true, or only rings.
    pub async fn new(answer: bool) -> Self {
        Self::behind(answer, Carrier::default()).await
    }

    /// A phone behind a carrier with its own rules for a running call.
    pub async fn behind(answer: bool, carrier: Carrier) -> Self {
        let elsewhere = carrier.contact_at.unwrap_or("127.0.0.1");
        let elsewhere = Arc::new(UdpSocket::bind((elsewhere, 0)).await.unwrap());
        let media = carrier.audio_at.unwrap_or("127.0.0.1");
        let media = UdpSocket::bind((media, 0)).await.unwrap();
        let media_at = media.local_addr().unwrap();
        let media_target = Arc::new(Mutex::new(None));
        let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let address = socket.local_addr().unwrap();
        let dialog = Arc::new(Mutex::new(None::<Dialog>));
        let methods = Arc::new(Mutex::new(Vec::new()));
        let invites = Arc::new(Mutex::new(Vec::new()));
        let responses = Arc::new(Mutex::new(Vec::new()));
        let refresh_ports = Arc::new(Mutex::new(Vec::new()));
        let refreshed = Arc::new(Mutex::new(Vec::new()));
        let offered = Arc::new(Mutex::new(Vec::new()));
        let timers = Arc::new(Mutex::new(Vec::new()));
        let strayed = Arc::new(Mutex::new(Vec::new()));
        let answer = Arc::new(AtomicBool::new(answer));
        let answered = Arc::new(tokio::sync::Notify::new());
        let task = {
            let answered = answered.clone();
            let refreshed = refreshed.clone();
            let offered = offered.clone();
            let timers = timers.clone();
            let strayed = strayed.clone();
            let elsewhere = elsewhere.clone();
            let main = socket.clone();
            let contact = if carrier.contact_at.is_some() {
                elsewhere.local_addr().unwrap()
            } else {
                address
            };
            let dialog = dialog.clone();
            let methods = methods.clone();
            let invites = invites.clone();
            let responses = responses.clone();
            let refresh_ports = refresh_ports.clone();
            let answer = answer.clone();
            let media_target = media_target.clone();
            tokio::spawn(async move {
                let mut data = [0; 16384];
                let mut other = [0; 16384];
                let mut original = None;
                let mut too_small = carrier.too_small;
                loop {
                    // The carrier's Contact may be another address of its own.
                    let (wire, received) = tokio::select! {
                        received = main.recv_from(&mut data) => (&main, received),
                        received = elsewhere.recv_from(&mut other) => {
                            data = other;
                            (&elsewhere, received)
                        }
                    };
                    let Ok((n, from)) = received else {
                        return;
                    };
                    let Ok(message) = parse_message(&data[..n]) else {
                        continue;
                    };
                    let request = match message {
                        Message::Request(request) => request,
                        Message::Response(response) => {
                            if let Some(value) = response.raw_header_value(&HeaderName::CSeq) {
                                let method =
                                    value.split_whitespace().nth(1).unwrap_or("").to_owned();
                                if method == "INVITE" && response.status.is_success() {
                                    let sdp = std::str::from_utf8(&response.body).unwrap_or("");
                                    if let Some(port) = audio_port(sdp) {
                                        refresh_ports.lock().unwrap().push(port);
                                    }
                                    let ack = acknowledgment(&response, address, media_at);
                                    let _ = wire.send_to(ack.as_bytes(), from).await;
                                }
                                responses
                                    .lock()
                                    .unwrap()
                                    .push((method, response.status.as_u16()));
                            }
                            continue;
                        }
                    };
                    methods.lock().unwrap().push(request.method());
                    if Arc::ptr_eq(wire, &elsewhere) {
                        strayed.lock().unwrap().push(request.method());
                    }
                    let answering = answer.load(Ordering::Acquire);
                    if request.method() == Method::Invite {
                        let sdp = String::from_utf8_lossy(&request.body);
                        let direction = ["sendrecv", "sendonly", "recvonly", "inactive"]
                            .into_iter()
                            .find(|direction| sdp.contains(&format!("a={direction}")))
                            .unwrap_or("none");
                        offered.lock().unwrap().push(direction.into());
                        timers.lock().unwrap().push(
                            [
                                HeaderName::SessionExpires,
                                HeaderName::MinSE,
                                HeaderName::Supported,
                            ]
                            .map(|name| request.raw_header_value(&name)),
                        );
                    }
                    let running = request.to().and_then(|to| to.tag()).is_some();
                    let refusal = match request.method() {
                        Method::Update => Some(carrier.update),
                        Method::Invite if running => {
                            let earlier = refreshed
                                .lock()
                                .unwrap()
                                .iter()
                                .filter(|(method, _)| *method == Method::Invite)
                                .count();
                            Some(if earlier < carrier.refusals {
                                carrier.reinvite
                            } else {
                                200
                            })
                        }
                        _ => None,
                    };
                    if request.method() == Method::Invite && !running && too_small > 0 {
                        too_small -= 1;
                        invites
                            .lock()
                            .unwrap()
                            .push(request.call_id().unwrap().value());
                        let mut response = rvoip_sip_dialog::transaction::utils::response_builders::create_response(
                            &request,
                            StatusCode::from_u16(422).unwrap(),
                        );
                        response.headers.push(rvoip_sip_core::TypedHeader::MinSE(
                            rvoip_sip_core::types::min_se::MinSE::new(CARRIER_MINIMUM),
                        ));
                        let _ = wire
                            .send_to(&Message::Response(response).to_bytes(), from)
                            .await;
                        continue;
                    }
                    if let (Method::Invite, false, Some(status)) =
                        (request.method(), running, carrier.declines)
                    {
                        let response = rvoip_sip_dialog::transaction::utils::response_builders::create_response(
                            &request,
                            StatusCode::from_u16(status).unwrap(),
                        );
                        let _ = wire
                            .send_to(&Message::Response(response).to_bytes(), from)
                            .await;
                        continue;
                    }
                    if let Some(status) = refusal {
                        refreshed.lock().unwrap().push((request.method(), status));
                        if status == 0 {
                            continue;
                        }
                        if status != 200 {
                            if request.method() == Method::Invite {
                                invites
                                    .lock()
                                    .unwrap()
                                    .push(request.call_id().unwrap().value());
                            }
                            let response = rvoip_sip_dialog::transaction::utils::response_builders::create_response(
                                &request,
                                StatusCode::from_u16(status).unwrap(),
                            );
                            let _ = wire
                                .send_to(&Message::Response(response).to_bytes(), from)
                                .await;
                            continue;
                        }
                    }
                    let mut response = match request.method() {
                        Method::Invite => {
                            invites
                                .lock()
                                .unwrap()
                                .push(request.call_id().unwrap().value());
                            if request.to().and_then(|to| to.tag()).is_none() {
                                original = Some(request.clone());
                            }
                            rvoip_sip_dialog::transaction::utils::response_builders::create_response(
                                &request,
                                if answering {
                                    StatusCode::Ok
                                } else {
                                    StatusCode::Ringing
                                },
                            )
                        }
                        Method::Info
                        | Method::Cancel
                        | Method::Bye
                        | Method::Options
                        | Method::Update => {
                            rvoip_sip_dialog::transaction::utils::response_builders::create_response(
                                &request,
                                StatusCode::Ok,
                            )
                        }
                        Method::Ack => continue,
                        _ => continue,
                    };
                    if answering && matches!(request.method(), Method::Invite | Method::Update) {
                        if let Some(seconds) = carrier.session_expires {
                            response
                                .headers
                                .push(rvoip_sip_core::TypedHeader::SessionExpires(
                                    rvoip_sip_core::types::session_expires::SessionExpires::new(
                                        seconds,
                                        Some(if carrier.refreshes_itself {
                                            rvoip_sip_core::types::session_expires::Refresher::Uas
                                        } else {
                                            rvoip_sip_core::types::session_expires::Refresher::Uac
                                        }),
                                    ),
                                ));
                        }
                    }
                    if request.method() == Method::Invite && answering {
                        let offer = std::str::from_utf8(&request.body).unwrap();
                        if let Some(port) = audio_port(offer) {
                            *media_target.lock().unwrap() = Some(SocketAddr::new(from.ip(), port));
                        }
                        if let Some(rvoip_sip_core::TypedHeader::To(to)) = response
                            .headers
                            .iter_mut()
                            .find(|h| matches!(h, rvoip_sip_core::TypedHeader::To(_)))
                        {
                            if to.tag().is_none() {
                                to.set_tag("behaviour-phone");
                            }
                        }
                        *dialog.lock().unwrap() = Some(Dialog {
                            remote: from,
                            their_from: request.raw_header_value(&HeaderName::From).unwrap(),
                            our_to: response.raw_header_value(&HeaderName::To).unwrap(),
                            call_id: request.call_id().unwrap().value(),
                        });
                        response.headers.push(rvoip_sip_core::TypedHeader::Contact(
                            format!("<sip:phone@{contact}>").parse().unwrap(),
                        ));
                        response
                            .headers
                            .push(rvoip_sip_core::TypedHeader::ContentType(
                                rvoip_sip_core::types::ContentType::sdp(),
                            ));
                        response.body = phone_sdp(media_at).into();
                        response.headers.retain(|h| {
                            !matches!(h, rvoip_sip_core::TypedHeader::ContentLength(_))
                        });
                        response
                            .headers
                            .push(rvoip_sip_core::TypedHeader::ContentLength(
                                rvoip_sip_core::types::ContentLength::new(
                                    response.body.len() as u32
                                ),
                            ));
                    }
                    let _ = wire
                        .send_to(&Message::Response(response).to_bytes(), from)
                        .await;
                    if request.method() == Method::Invite && answering {
                        answered.notify_one();
                    }
                    if request.method() == Method::Cancel {
                        if let Some(original) = original.as_ref() {
                            let terminated = rvoip_sip_dialog::transaction::utils::response_builders::create_response(
                                original,
                                StatusCode::RequestTerminated,
                            );
                            let _ = wire
                                .send_to(&Message::Response(terminated).to_bytes(), from)
                                .await;
                        }
                    }
                }
            })
        };
        Self {
            socket,
            address,
            dialog,
            methods,
            invites,
            responses,
            refresh_ports,
            refreshed,
            offered,
            timers,
            strayed,
            elsewhere,
            answer,
            answered,
            session_expires: carrier.session_expires.unwrap_or(1800),
            asked_every: carrier.asked_every,
            cseq: AtomicU32::new(2),
            rtp_sequence: AtomicU16::new(1),
            clock: Instant::now(),
            media,
            media_target,
            networks: carrier.networks,
            task,
        }
    }

    pub fn received(&self, method: Method) -> bool {
        self.methods.lock().unwrap().contains(&method)
    }
    /// How many requests of this kind reached the phone, repeats included.
    pub fn count(&self, method: Method) -> usize {
        let seen = self.methods.lock().unwrap();
        seen.iter().filter(|m| **m == method).count()
    }
    /// Distinct calls placed to this phone.
    pub fn calls(&self) -> usize {
        self.invites
            .lock()
            .unwrap()
            .iter()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>()
            .len()
    }
    pub async fn wait_for(&self, method: Method, within: Duration) -> bool {
        let until = Instant::now() + within;
        while Instant::now() < until {
            if self.received(method.clone()) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        self.received(method)
    }
    pub async fn wait_for_call(&self, within: Duration) {
        let until = Instant::now() + within;
        while self.calls() == 0 {
            assert!(Instant::now() < until, "the server never called the phone");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    fn in_dialog(
        &self,
        method: &str,
        body: &str,
        content_type: Option<&str>,
    ) -> (SocketAddr, String) {
        let d = self
            .dialog
            .lock()
            .unwrap()
            .clone()
            .expect("an answered call");
        let sequence = self.cseq.fetch_add(1, Ordering::Relaxed);
        let content = content_type
            .map(|t| format!("Content-Type: {t}\r\n"))
            .unwrap_or_default();
        let message = format!(
            "{method} sip:connect@{remote} SIP/2.0\r\nVia: SIP/2.0/UDP {me};branch=z9hG4bK-behaviour-{branch};rport\r\nMax-Forwards: 70\r\nFrom: {from}\r\nTo: {to}\r\nCall-ID: {call}\r\nCSeq: {sequence} {method}\r\n{content}Content-Length: {len}\r\n\r\n{body}",
            remote = d.remote,
            me = self.address,
            branch = uuid::Uuid::new_v4().simple(),
            from = d.our_to,
            to = d.their_from,
            call = d.call_id,
            len = body.len(),
        );
        (d.remote, message)
    }
    /// Refresh the call the way a carrier with session timers does. Asks for
    /// the media with `Refresh::Offerless`, and names another Contact with
    /// `Refresh::MovedContact`. Returns the final status.
    pub async fn refresh(&self, kind: Refresh) -> Option<u16> {
        let (method, body) = match kind {
            Refresh::Update => ("UPDATE", String::new()),
            Refresh::Offerless => ("INVITE", String::new()),
            Refresh::Hold => (
                "INVITE",
                phone_sdp(self.media.local_addr().unwrap())
                    .replace("a=sendrecv", "a=sendonly")
                    .replace("behaviour-phone 1 1", "behaviour-phone 1 2"),
            ),
            Refresh::SameMedia | Refresh::MovedContact => {
                ("INVITE", phone_sdp(self.media.local_addr().unwrap()))
            }
        };
        let content_type = (!body.is_empty()).then_some("application/sdp");
        let (remote, message) = self.in_dialog(method, &body, content_type);
        let contact = match kind {
            Refresh::MovedContact => format!("127.0.0.2:{}", self.address.port()),
            _ => self.address.to_string(),
        };
        let message = message.replacen(
            "Max-Forwards: 70\r\n",
            &format!("Max-Forwards: 70\r\nContact: <sip:phone@{contact}>\r\nSupported: timer\r\nSession-Expires: {{seconds}};refresher=uac\r\n"),
            1,
        );
        let message = message.replace("{seconds}", &self.session_expires.to_string());
        let before = self.finals(method);
        let until = Instant::now() + Duration::from_secs(10);
        while Instant::now() < until {
            // UDP: repeat the same request until the server has answered it.
            self.socket
                .send_to(message.as_bytes(), remote)
                .await
                .unwrap();
            for _ in 0..25 {
                tokio::time::sleep(Duration::from_millis(20)).await;
                if self.finals(method) > before {
                    return self.final_response(method);
                }
            }
        }
        None
    }
    /// Somebody else sends an UPDATE or INVITE that belongs to this call, from
    /// another address, and names that address as the Contact.
    pub async fn forge(&self, method: &str) -> Option<u16> {
        let (remote, message) = self.in_dialog(method, "", None);
        let own = self.elsewhere.local_addr().unwrap();
        let message = message
            .replace(&format!("UDP {}", self.address), &format!("UDP {own}"))
            .replacen(
                "Max-Forwards: 70\r\n",
                &format!("Max-Forwards: 70\r\nContact: <sip:phone@{own}>\r\n"),
                1,
            );
        let before = self.finals(method);
        for _ in 0..10 {
            self.elsewhere
                .send_to(message.as_bytes(), remote)
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(300)).await;
            if self.finals(method) > before {
                return self.final_response(method);
            }
        }
        None
    }
    fn finals(&self, method: &str) -> usize {
        self.responses
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, status)| m == method && *status >= 200)
            .count()
    }
    /// Send one DTMF digit as SIP INFO (application/dtmf-relay).
    pub async fn digit(&self, digit: &str) {
        let body = format!("Signal={digit}\r\nDuration=160\r\n");
        let (remote, message) = self.in_dialog("INFO", &body, Some("application/dtmf-relay"));
        self.socket
            .send_to(message.as_bytes(), remote)
            .await
            .unwrap();
    }
    /// The person on the phone hangs up.
    pub async fn hang_up(&self) {
        self.hanging_up().await
    }
    /// The same, to run while a test holds the rest of the call.
    pub fn hanging_up(&self) -> impl std::future::Future<Output = ()> {
        let (remote, message) = self.in_dialog("BYE", "", None);
        let socket = self.socket.clone();
        async move {
            socket.send_to(message.as_bytes(), remote).await.unwrap();
        }
    }
    pub fn final_response(&self, method: &str) -> Option<u16> {
        self.responses
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|(m, status)| m == method && *status >= 200)
            .map(|(_, status)| *status)
    }
    /// Send one audible 20 ms PCMU frame to the server.
    pub async fn speak(&self) {
        let Some(target) = *self.media_target.lock().unwrap() else {
            return;
        };
        let sequence = self.rtp_sequence.fetch_add(1, Ordering::Relaxed);
        let mut packet = vec![0x80, 0];
        packet.extend_from_slice(&sequence.to_be_bytes());
        packet.extend_from_slice(
            &((self.clock.elapsed().as_micros() * 8 / 1000) as u32).to_be_bytes(),
        );
        packet.extend_from_slice(&0x7068_6f6eu32.to_be_bytes());
        packet.extend_from_slice(&marked_frame());
        let _ = self.media.send_to(&packet, target).await;
    }
    /// Count audible PCMU frames the phone receives within `duration`.
    pub async fn listen(&self, duration: Duration) -> usize {
        let until = Instant::now() + duration;
        let mut bytes = [0; 4096];
        let mut audible_frames = 0;
        while let Ok(Ok((n, _))) =
            tokio::time::timeout_at(until, self.media.recv_from(&mut bytes)).await
        {
            if let Some(payload) = rtp_payload(&bytes[..n]) {
                if audible(payload) {
                    audible_frames += 1;
                }
            }
        }
        audible_frames
    }
    /// Drop queued media so a later probe only sees fresh packets.
    pub async fn drain(&self) {
        let mut bytes = [0; 4096];
        while let Ok(Ok(_)) =
            tokio::time::timeout(Duration::from_millis(5), self.media.recv_from(&mut bytes)).await
        {
        }
    }
}

/// A carrier that is reached over TCP, in front of a phone. Dropping it closes
/// its connection and its port, as a carrier does that breaks down.
pub struct Trunk {
    pub address: SocketAddr,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Trunk {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Trunk {
    pub async fn to(phone: SocketAddr) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let wire = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let (mut received, mut data) = (Vec::new(), [0; 16384]);
            loop {
                let (mut read, mut write) = stream.split();
                tokio::select! {
                    n = read.read_buf(&mut received) => {
                        if !matches!(n, Ok(1..)) {
                            return;
                        }
                        while let Some(length) = framed(&received) {
                            let message: Vec<_> = received.drain(..length).collect();
                            let _ = wire.send_to(&message, phone).await;
                        }
                    }
                    Ok((n, _)) = wire.recv_from(&mut data) => {
                        // The phone knows only its own address over UDP.
                        let message = String::from_utf8_lossy(&data[..n])
                            .replace(
                                &format!("<sip:phone@{phone}>"),
                                &format!("<sip:phone@{address};transport=tcp>"),
                            )
                            .replace("SIP/2.0/UDP", "SIP/2.0/TCP");
                        if write.write_all(message.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                }
            }
        });
        Self { address, task }
    }
    /// The route to it. Its account is never asked for.
    pub fn outbound(&self) -> connect_server::config::SipOutboundConfig {
        const PASSWORD: &str = "CONNECT_BEHAVIOUR_TRUNK_PASSWORD";
        std::env::set_var(PASSWORD, "loopback-only");
        connect_server::config::SipOutboundConfig {
            registrar_uri: None,
            proxy_uri: format!("sip:{};transport=tcp;lr", self.address),
            identity_uri: "sip:connect@127.0.0.1".into(),
            auth_username: "connect".into(),
            auth_password_env: PASSWORD.into(),
        }
    }
}

/// The length of the first complete SIP message in a stream.
fn framed(received: &[u8]) -> Option<usize> {
    let head = received.windows(4).position(|end| end == b"\r\n\r\n")? + 4;
    let body = std::str::from_utf8(&received[..head])
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("Content-Length:"))
        .map_or(0, |length| length.trim().parse().unwrap());
    (received.len() >= head + body).then_some(head + body)
}

/// How a carrier refreshes a call that is still up.
#[derive(Clone, Copy, Debug)]
pub enum Refresh {
    Update,
    SameMedia,
    Offerless,
    MovedContact,
    /// The phone puts the call on hold.
    Hold,
}

fn phone_sdp(audio: SocketAddr) -> String {
    let (ip, port) = (audio.ip(), audio.port());
    format!("v=0\r\no=behaviour-phone 1 1 IN IP4 127.0.0.1\r\ns=behaviour-phone\r\nc=IN IP4 {ip}\r\nt=0 0\r\nm=audio {port} RTP/AVP 0 101\r\na=rtpmap:0 PCMU/8000\r\na=rtpmap:101 telephone-event/8000\r\na=fmtp:101 0-15\r\na=sendrecv\r\n")
}

fn audio_port(sdp: &str) -> Option<u16> {
    sdp.lines()
        .find_map(|l| l.strip_prefix("m=audio "))?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

/// Our ACK for the server's 2xx. It always carries the phone's media, which
/// answers an offer in the 2xx and repeats what is agreed otherwise.
fn acknowledgment(
    response: &rvoip_sip_core::Response,
    me: SocketAddr,
    media_at: SocketAddr,
) -> String {
    let header = |name: HeaderName| response.raw_header_value(&name).unwrap_or_default();
    let cseq = header(HeaderName::CSeq);
    let sequence = cseq.split_whitespace().next().unwrap_or("1").to_owned();
    let body = phone_sdp(media_at);
    format!(
        "ACK sip:connect@{me} SIP/2.0\r\nVia: SIP/2.0/UDP {me};branch=z9hG4bK-behaviour-{branch};rport\r\nMax-Forwards: 70\r\nFrom: {from}\r\nTo: {to}\r\nCall-ID: {call}\r\nCSeq: {sequence} ACK\r\nContent-Type: application/sdp\r\nContent-Length: {len}\r\n\r\n{body}",
        branch = uuid::Uuid::new_v4().simple(),
        from = header(HeaderName::From),
        to = header(HeaderName::To),
        call = header(HeaderName::CallId),
        len = body.len(),
    )
}

fn rtp_payload(packet: &[u8]) -> Option<&[u8]> {
    if packet.len() < 12 || packet[0] >> 6 != 2 || (200..=211).contains(&packet[1]) {
        return None;
    }
    if packet[1] & 0x7f != 0 {
        return None;
    }
    let mut header = 12 + usize::from(packet[0] & 15) * 4;
    if packet[0] & 0x10 != 0 {
        if packet.len() < header + 4 {
            return None;
        }
        header += 4 + 4 * usize::from(u16::from_be_bytes([packet[header + 2], packet[header + 3]]));
    }
    let end = if packet[0] & 0x20 != 0 {
        packet.len().checked_sub(usize::from(*packet.last()?))?
    } else {
        packet.len()
    };
    packet.get(header..end)
}

/// The configured telephone route and the phone it reaches.
pub struct PhoneRoute {
    pub phone: Phone,
    pub endpoint: String,
    /// Operator credential the route acts under.
    pub route_token: String,
    pub sip_bind: SocketAddr,
}

/// Provision a verified telephone endpoint for the owner and configure the
/// server's telephone listener with one replacement route to `phone`, then
/// restart the server so it loads the configuration. Call before
/// `establish_call`: a restart ends live calls.
pub async fn configure_phone(host: &mut Host, phone: Phone) -> PhoneRoute {
    configure_phone_as(host, phone, Scope::operator()).await
}

/// As above, for a phone that is reached through a carrier over TCP.
pub async fn configure_phone_behind(host: &mut Host, phone: Phone, trunk: &Trunk) -> PhoneRoute {
    let owner = host.owner.identity_id.clone();
    let (endpoint, route_key) = provision_phone(host, &owner, Scope::operator());
    let route = replacement_route(&route_key.id, trunk.address);
    let outbound = Some(trunk.outbound());
    let sip_bind = load_telephone(
        host,
        vec![route],
        vec![],
        outbound,
        phone.networks,
        phone.asked_every,
    )
    .await;
    PhoneRoute {
        phone,
        endpoint,
        route_token: route_key.token,
        sip_bind,
    }
}

/// As above, with the exact permissions of the route's own account.
pub async fn configure_phone_as(host: &mut Host, phone: Phone, account: Scope) -> PhoneRoute {
    let owner = host.owner.identity_id.clone();
    let (endpoint, route_key) = provision_phone(host, &owner, account);
    let route = replacement_route(&route_key.id, phone.address);
    let sip_bind = load_telephone(
        host,
        vec![route],
        vec![],
        None,
        phone.networks,
        phone.asked_every,
    )
    .await;
    PhoneRoute {
        phone,
        endpoint,
        route_token: route_key.token,
        sip_bind,
    }
}

/// A verified telephone endpoint for `identity`, and the account that dials it.
pub fn provision_phone(
    host: &Host,
    identity: &str,
    account: Scope,
) -> (String, connect_store::IssuedCredential) {
    let store = host.server().store.clone();
    let admin = store.authenticate(&host.admin).unwrap();
    let ProvisioningOutcome::Identity {
        identity_id: route_owner,
        ..
    } = store
        .execute_provisioning(
            &admin.credential_id,
            ProvisioningCommand::Identity {
                operation_id: "behaviour-telephone-route-owner".into(),
                alias: "behaviour-telephone-route-owner".into(),
                kind: IdentityKind::System,
                display_name: None,
            },
        )
        .unwrap()
    else {
        panic!("route owner")
    };
    let route_key = store
        .issue(&route_owner, account, chrono::Utc::now().timestamp() + 600)
        .unwrap();
    let ProvisioningOutcome::Endpoint { endpoint_id, .. } = store
        .execute_provisioning(
            &route_key.id,
            ProvisioningCommand::Endpoint {
                operation_id: "behaviour-telephone-endpoint".into(),
                identity_id: identity.into(),
                device: DeviceSpec {
                    id: "behaviour-phone".into(),
                    kind: "telephone".into(),
                    platform: "behaviour-test".into(),
                },
                transport: EndpointTransport::Telephone,
                address: PHONE_NUMBER.into(),
                capabilities: vec!["audio".into()],
                secret_ref: Some(ROUTE_REFERENCE.into()),
            },
        )
        .unwrap()
    else {
        panic!("telephone endpoint")
    };
    store
        .execute_provisioning(
            &route_key.id,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: "behaviour-telephone-verified".into(),
                endpoint_id: endpoint_id.clone(),
                expected_revision: 0,
                evidence_ref: "behaviour-test".into(),
            },
        )
        .unwrap();
    (endpoint_id, route_key)
}

/// The route that moves a call to the phone at `address`.
pub fn replacement_route(credential_id: &str, address: SocketAddr) -> CanonicalTelephoneRoute {
    CanonicalTelephoneRoute {
        credential_id: credential_id.into(),
        policy: TelephoneReplacementPolicy {
            route_reference: ROUTE_REFERENCE.into(),
            sip_authority: address.to_string(),
            confirmation_digits: CONFIRMATION.concat(),
            timeout_seconds: 10,
        },
    }
}

/// Restart the server with a telephone listener of its own.
pub async fn load_telephone(
    host: &mut Host,
    routes: Vec<CanonicalTelephoneRoute>,
    initial: Vec<InitialTelephonePolicy>,
    outbound: Option<connect_server::config::SipOutboundConfig>,
    networks: &[&str],
    session_check_seconds: u32,
) -> SocketAddr {
    let sip_bind = std::net::UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    // A media range of its own per test, so parallel runs do not collide.
    let base = 20000 + (sip_bind.port() % 600) * 64;
    host.config.telephone = Some(CanonicalTelephoneConfig {
        carrier_networks: if networks.is_empty() {
            Default::default()
        } else {
            [(
                ROUTE_REFERENCE.into(),
                networks
                    .iter()
                    .map(|network| network.parse().unwrap())
                    .collect(),
            )]
            .into()
        },
        media_bind_ip: None,
        advertised: None,
        media_public_ip: None,
        bind: sip_bind,
        media_port_start: base,
        media_port_end: base + 63,
        session_interval_seconds: 1800,
        session_check_seconds,
        outbound,
        initial,
        routes,
    });
    // Load it the way an operator would: through the configuration file.
    let path = host.temp.path().join("behaviour-telephone.toml");
    std::fs::write(&path, toml::to_string(&host.config).unwrap()).unwrap();
    host.config = CanonicalServerConfig::load(&path).unwrap();
    host.restart().await;
    sip_bind
}

/// While the replace to the phone is pending, behave like a person who picks
/// up, talks and keys the confirmation digits. Repeats the full confirmation
/// once a second (a correct sequence each time) until the original reaches a
/// terminal state.
pub async fn answer_and_confirm(
    phone: &Phone,
    controller: &mut Controller,
    command: &connect_protocol::transitions::TransitionCommand,
) -> rvoip_uctp::v2::payloads::OperationUpdated {
    phone.wait_for_call(Duration::from_secs(10)).await;
    let until = Instant::now() + Duration::from_secs(25);
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    let mut frame = 0u64;
    loop {
        tick.tick().await;
        phone.speak().await;
        frame += 1;
        // Keep the downlink queue short; content is checked by later probes.
        let mut sink = [0; 4096];
        while let Ok(Ok(_)) =
            tokio::time::timeout(Duration::from_millis(1), phone.media.recv_from(&mut sink)).await
        {
        }
        // After ~1 s of talking, key "55#" (one digit per 100 ms), every second.
        let slot = frame % 50;
        if frame >= 50 && (slot == 0 || slot == 5 || slot == 10) {
            phone.digit(CONFIRMATION[(slot / 5) as usize]).await;
        }
        if frame.is_multiple_of(10) {
            let current = controller.status(command).await.unwrap();
            let state = state_of(&current);
            if matches!(
                state.as_str(),
                "completed" | "failed" | "cancelled" | "unknown" | "expired" | "rejected"
            ) {
                return current;
            }
            assert!(
                Instant::now() < until,
                "transfer to the phone stayed in {state}"
            );
        }
    }
}

/// Remote native party speaks for ~1.2 s; returns audible frames at the phone.
pub async fn phone_hears(remote: &mut Party, phone: &Phone) -> usize {
    phone.drain().await;
    let speaking = async {
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        for _ in 0..60 {
            tick.tick().await;
            let _ = remote.speak();
        }
    };
    let (_, heard) = tokio::join!(speaking, phone.listen(Duration::from_millis(1500)));
    heard
}

/// The phone speaks for ~1.2 s; returns audible frames at the remote party.
pub async fn hears_phone(phone: &Phone, listener: &mut Party) -> usize {
    drain(listener).await;
    let speaking = async {
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        for _ in 0..60 {
            tick.tick().await;
            phone.speak().await;
        }
    };
    let listening = async {
        let until = Instant::now() + Duration::from_millis(1500);
        let mut heard = 0;
        while let Ok(Ok(bytes)) =
            tokio::time::timeout_at(until, listener.client.receive_native_media_datagram()).await
        {
            if let Some((_, payload)) = pcmu(&bytes) {
                if audible(&payload) {
                    heard += 1;
                }
            }
        }
        heard
    };
    let (_, heard) = tokio::join!(speaking, listening);
    heard
}

fn pcmu(bytes: &[u8]) -> Option<(u16, Vec<u8>)> {
    use rvoip_uctp::substrate::{observe_native_media_datagram, ObservedNativeMediaDatagram};
    match observe_native_media_datagram(bytes).ok()? {
        ObservedNativeMediaDatagram::Rtp(packet) => {
            let stream = packet.stream_local_id;
            let p = packet.rtp.into_packet();
            (p.header.payload_type == 0).then(|| (stream, p.payload.to_vec()))
        }
        _ => None,
    }
}
