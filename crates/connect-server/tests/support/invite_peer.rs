#![allow(clippy::unwrap_used, dead_code)] // Shared loopback fixture; each lane uses a subset.
//! A loopback SIP user agent that asks for authentication and then only rings.
//! It leaves the first INVITE unanswered for three seconds, so UDP repeats it
//! and the authenticated retry comes measurably later.
use rvoip_sip_core::{
    parser::parse_message,
    prelude::{HeaderName, Message, Method, StatusCode, TypedHeader},
    types::{header::HeaderValue, headers::HeaderAccess},
};
use rvoip_sip_dialog::transaction::utils::response_builders::create_response;
use std::{net::SocketAddr, time::Duration};
use tokio::{net::UdpSocket, sync::watch, time::Instant};

const SILENCE: Duration = Duration::from_secs(3);
const PASSWORD: &str = "CONNECT_LOOPBACK_SIP_PASSWORD";

/// One INVITE datagram, exactly as it arrived.
#[derive(Clone, Debug, PartialEq)]
pub struct Invite {
    pub call_id: String,
    pub cseq: u32,
    pub expires: Vec<String>,
    pub authenticated: bool,
    /// The request carries the SDP offer.
    pub offer: bool,
}

pub struct InvitePeer {
    pub address: SocketAddr,
    invites: watch::Receiver<Vec<Invite>>,
    cancelled: watch::Receiver<bool>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for InvitePeer {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl InvitePeer {
    pub async fn start(challenge: StatusCode) -> Self {
        let header = match challenge {
            StatusCode::Unauthorized => HeaderName::WwwAuthenticate,
            StatusCode::ProxyAuthenticationRequired => HeaderName::ProxyAuthenticate,
            _ => panic!("not an authentication challenge"),
        };
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let address = socket.local_addr().unwrap();
        let (seen, invites) = watch::channel(Vec::<Invite>::new());
        let (ended, cancelled) = watch::channel(false);
        let task = tokio::spawn(async move {
            let mut bytes = vec![0u8; 16384];
            let mut started = None;
            let mut latest = None;
            loop {
                let Ok((n, from)) = socket.recv_from(&mut bytes).await else {
                    return;
                };
                let Ok(Message::Request(request)) = parse_message(&bytes[..n]) else {
                    continue;
                };
                let mut replies = Vec::new();
                match request.method() {
                    Method::Invite => {
                        let wire = String::from_utf8_lossy(&bytes[..n]).into_owned();
                        let values = |name: &str| {
                            wire.lines()
                                .take_while(|line| !line.is_empty())
                                .filter_map(|line| line.split_once(':'))
                                .filter(|(key, _)| key.eq_ignore_ascii_case(name))
                                .map(|(_, value)| value.trim().to_owned())
                                .collect::<Vec<_>>()
                        };
                        let authenticated = !values("Authorization").is_empty()
                            || !values("Proxy-Authorization").is_empty();
                        seen.send_modify(|all| {
                            all.push(Invite {
                                call_id: request.call_id().unwrap().value(),
                                cseq: request.cseq().unwrap().seq,
                                expires: values("Expires"),
                                authenticated,
                                offer: values("Content-Type") == ["application/sdp"]
                                    && wire
                                        .split_once("\r\n\r\n")
                                        .is_some_and(|(_, body)| body.starts_with("v=0")),
                            });
                        });
                        let started = *started.get_or_insert_with(Instant::now);
                        if authenticated {
                            replies.push(create_response(&request, StatusCode::Ringing));
                        } else if started.elapsed() >= SILENCE {
                            let mut refusal = create_response(&request, challenge);
                            refusal.headers.push(TypedHeader::Other(
                                header.clone(),
                                HeaderValue::Raw(
                                    br#"Digest realm="loopback", nonce="one", algorithm=MD5, qop="auth""#
                                        .to_vec(),
                                ),
                            ));
                            replies.push(refusal);
                        }
                        latest = Some(request);
                    }
                    Method::Cancel => {
                        replies.push(create_response(&request, StatusCode::Ok));
                        if let Some(invite) = &latest {
                            replies.push(create_response(invite, StatusCode::RequestTerminated));
                        }
                        ended.send_replace(true);
                    }
                    Method::Ack => {}
                    _ => replies.push(create_response(&request, StatusCode::Ok)),
                }
                for mut reply in replies {
                    for header in &mut reply.headers {
                        if let TypedHeader::To(to) = header {
                            if to.tag().is_none() {
                                to.set_tag("invite-peer");
                            }
                        }
                    }
                    let _ = socket
                        .send_to(&Message::Response(reply).to_bytes(), from)
                        .await;
                }
            }
        });
        Self {
            address,
            invites,
            cancelled,
            task,
        }
    }

    /// The server's outbound trunk, with this peer as its proxy.
    pub fn trunk(&self) -> connect_server::config::SipOutboundConfig {
        std::env::set_var(PASSWORD, "loopback-only");
        connect_server::config::SipOutboundConfig {
            registrar_uri: None,
            proxy_uri: format!("sip:{};lr", self.address),
            identity_uri: "sip:connect@127.0.0.1".into(),
            auth_username: "connect".into(),
            auth_password_env: PASSWORD.into(),
        }
    }

    /// Wait for the authenticated retry, then check what each INVITE said.
    /// Returns the seconds stated by the first request.
    pub async fn retried(&mut self) -> u64 {
        let seen = tokio::time::timeout(
            Duration::from_secs(15),
            self.invites
                .wait_for(|all| all.last().is_some_and(|last| last.authenticated)),
        )
        .await
        .expect("an authenticated INVITE")
        .unwrap()
        .clone();
        let (retry, first) = seen.split_last().unwrap();
        assert!(first.len() >= 2, "UDP repeats the first INVITE: {seen:?}");
        for repeat in first {
            assert_eq!(repeat, &first[0], "a repeat is the same request");
        }
        assert_eq!(retry.call_id, first[0].call_id);
        assert!(retry.cseq > first[0].cseq);
        assert!(
            seen.iter().all(|invite| invite.offer),
            "every INVITE carries the offer: {seen:?}"
        );
        let stated = |invite: &Invite| {
            assert_eq!(invite.expires.len(), 1, "exactly one Expires: {seen:?}");
            invite.expires[0].parse::<u64>().unwrap()
        };
        let (before, after) = (stated(&first[0]), stated(retry));
        assert!(
            after + SILENCE.as_secs() <= before && after + 6 >= before,
            "the retry states the time still left: {seen:?}"
        );
        before
    }

    pub async fn cancelled(&mut self) {
        tokio::time::timeout(
            Duration::from_secs(20),
            self.cancelled.wait_for(|cancelled| *cancelled),
        )
        .await
        .expect("a CANCEL")
        .unwrap();
    }
}
