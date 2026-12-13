//! A loopback SIP phone: a plain SIP user agent on loopback UDP. It answers
//! (or only rings), sends and receives PCMU RTP, sends DTMF as SIP INFO and
//! can hang up with BYE. Shared by the behaviour harness and other test
//! binaries; it needs `marked_frame()` and `audible()` from its parent.
#![allow(dead_code)]

use super::*;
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
use tokio::{net::UdpSocket, time::Instant};

#[derive(Clone)]
struct Dialog {
    remote: SocketAddr,
    /// The server's From header (with its tag): our To on requests we send.
    their_from: String,
    /// Our To header with our tag: our From on requests we send.
    our_to: String,
    call_id: String,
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
    answer: Arc<AtomicBool>,
    cseq: AtomicU32,
    rtp_sequence: AtomicU16,
    clock: Instant,
    pub media: UdpSocket,
    media_target: Arc<Mutex<Option<SocketAddr>>>,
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
        let media = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let media_port = media.local_addr().unwrap().port();
        let media_target = Arc::new(Mutex::new(None));
        let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let address = socket.local_addr().unwrap();
        let dialog = Arc::new(Mutex::new(None::<Dialog>));
        let methods = Arc::new(Mutex::new(Vec::new()));
        let invites = Arc::new(Mutex::new(Vec::new()));
        let responses = Arc::new(Mutex::new(Vec::new()));
        let answer = Arc::new(AtomicBool::new(answer));
        let task = {
            let wire = socket.clone();
            let dialog = dialog.clone();
            let methods = methods.clone();
            let invites = invites.clone();
            let responses = responses.clone();
            let answer = answer.clone();
            let media_target = media_target.clone();
            tokio::spawn(async move {
                let mut data = [0; 16384];
                let mut original = None;
                loop {
                    let Ok((n, from)) = wire.recv_from(&mut data).await else {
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
                                responses
                                    .lock()
                                    .unwrap()
                                    .push((method, response.status.as_u16()));
                            }
                            continue;
                        }
                    };
                    methods.lock().unwrap().push(request.method());
                    let answering = answer.load(Ordering::Acquire);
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
                        Method::Info | Method::Cancel | Method::Bye | Method::Options => {
                            rvoip_sip_dialog::transaction::utils::response_builders::create_response(
                                &request,
                                StatusCode::Ok,
                            )
                        }
                        Method::Ack => continue,
                        _ => continue,
                    };
                    if request.method() == Method::Invite && answering {
                        let port = std::str::from_utf8(&request.body)
                            .unwrap()
                            .lines()
                            .find_map(|l| l.strip_prefix("m=audio "))
                            .and_then(|l| l.split_whitespace().next())
                            .and_then(|p| p.parse::<u16>().ok());
                        if let Some(port) = port {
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
                            format!("<sip:phone@{address}>").parse().unwrap(),
                        ));
                        response
                            .headers
                            .push(rvoip_sip_core::TypedHeader::ContentType(
                                rvoip_sip_core::types::ContentType::sdp(),
                            ));
                        response.body = format!("v=0\r\no=behaviour-phone 1 1 IN IP4 127.0.0.1\r\ns=behaviour-phone\r\nc=IN IP4 127.0.0.1\r\nt=0 0\r\nm=audio {media_port} RTP/AVP 0 101\r\na=rtpmap:0 PCMU/8000\r\na=rtpmap:101 telephone-event/8000\r\na=fmtp:101 0-15\r\na=sendrecv\r\n").into();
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
            answer,
            cseq: AtomicU32::new(2),
            rtp_sequence: AtomicU16::new(1),
            clock: Instant::now(),
            media,
            media_target,
            task,
        }
    }

    pub fn received(&self, method: Method) -> bool {
        self.methods.lock().unwrap().contains(&method)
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
        let (remote, message) = self.in_dialog("BYE", "", None);
        self.socket
            .send_to(message.as_bytes(), remote)
            .await
            .unwrap();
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
        self.listen_with(duration, audible)
            .await
            .into_iter()
            .filter(|heard| *heard)
            .count()
    }
    /// Apply `check` to each PCMU payload the phone receives within
    /// `duration`, in arrival order.
    pub async fn listen_with<T>(&self, duration: Duration, check: impl Fn(&[u8]) -> T) -> Vec<T> {
        let until = Instant::now() + duration;
        let mut bytes = [0; 4096];
        let mut heard = Vec::new();
        while let Ok(Ok((n, _))) =
            tokio::time::timeout_at(until, self.media.recv_from(&mut bytes)).await
        {
            if let Some(payload) = rtp_payload(&bytes[..n]) {
                heard.push(check(payload));
            }
        }
        heard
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
