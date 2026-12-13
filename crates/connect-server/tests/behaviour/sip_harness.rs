//! Behaviour harness for the SIP/telephone paths.
//!
//! The phone is a plain SIP user agent on loopback UDP: it answers (or only
//! rings), sends and receives RTP, confirms with DTMF over SIP INFO and can
//! hang up with BYE. The server is configured through its public telephone
//! configuration; nothing here opens the database or names a table.
#![allow(dead_code)]

use super::replace_harness::*;
use connect_protocol::provisioning::*;
use connect_server::canonical::CanonicalServerConfig;
use connect_store::{Scope, TelephoneReplacementPolicy};
use std::{net::SocketAddr, time::Duration};
use tokio::time::Instant;

pub const PHONE_NUMBER: &str = "+14155550123";
pub const CONFIRMATION: [&str; 3] = ["5", "5", "#"];

#[path = "sip_phone.rs"]
mod sip_phone;
pub use sip_phone::Phone;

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
        .issue(
            &route_owner,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let ProvisioningOutcome::Endpoint { endpoint_id, .. } = store
        .execute_provisioning(
            &route_key.id,
            ProvisioningCommand::Endpoint {
                operation_id: "behaviour-telephone-endpoint".into(),
                identity_id: host.owner.identity_id.clone(),
                device: DeviceSpec {
                    id: "behaviour-phone".into(),
                    kind: "telephone".into(),
                    platform: "behaviour-test".into(),
                },
                transport: EndpointTransport::Telephone,
                address: PHONE_NUMBER.into(),
                capabilities: vec!["audio".into()],
                secret_ref: Some("behaviour_phone_route".into()),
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
    let sip_bind = std::net::UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    // A media range of its own per test, so parallel runs do not collide.
    let base = 20000 + (sip_bind.port() % 600) * 64;
    host.config.telephone = Some(
        connect_server::canonical_telephone::CanonicalTelephoneConfig {
            media_bind_ip: None,
            advertised: None,
            media_public_ip: None,
            bind: sip_bind,
            media_port_start: base,
            media_port_end: base + 63,
            outbound: None,
            initial: vec![],
            routes: vec![
                connect_server::canonical_telephone::CanonicalTelephoneRoute {
                    credential_id: route_key.id.clone(),
                    policy: TelephoneReplacementPolicy {
                        route_reference: "behaviour_phone_route".into(),
                        sip_authority: phone.address.to_string(),
                        confirmation_digits: CONFIRMATION.concat(),
                        timeout_seconds: 10,
                    },
                },
            ],
        },
    );
    // Load it the way an operator would: through the configuration file.
    let path = host.temp.path().join("behaviour-telephone.toml");
    std::fs::write(&path, toml::to_string(&host.config).unwrap()).unwrap();
    host.config = CanonicalServerConfig::load(&path).unwrap();
    host.restart().await;
    PhoneRoute {
        phone,
        endpoint: endpoint_id,
        route_token: route_key.token,
        sip_bind,
    }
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
