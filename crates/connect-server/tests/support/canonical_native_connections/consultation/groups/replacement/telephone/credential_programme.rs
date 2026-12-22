//! Refresh while the original moved SIP programme awaits ordinary enrollment.
use super::*;
use connect_client::canonical::NativeDatagrams;
use connect_service::canonical_media_projection_fixture::ReplacementProjectionPause;
use rvoip_uctp::substrate::{pack_rtp_datagram, unpack_rtp_datagram, RtpDatagram, RtpMediaPayload};
use tokio::time::{self, Instant};

use crate::canonical_native_connections::cleanup::pcmu_marker;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_moved_sip_programme_refuses_credential_before_begin_then_refreshes_after_enrollment(
) {
    ringing_case(Stop::CredentialProgramme).await;
}

pub(super) struct Prepared {
    previous: String,
    next_id: String,
    next_token: String,
    original_stream_revision: u64,
}

impl Prepared {
    pub(super) fn new(f: &Fixture, source: &CanonicalClientConfig) -> Self {
        let store = &f.server.store;
        let previous = store.authenticate(&source.credential).unwrap();
        let next = store
            .issue(
                &previous.identity_id,
                previous.scope.clone(),
                previous.expires_at,
            )
            .unwrap();
        crate::canonical_native_connections::dtmf::bind_fixture_successor(
            f,
            source,
            &next.id,
            "bind-retained-sip-programme-refresh",
        );
        Self {
            previous: previous.credential_id,
            next_id: next.id,
            next_token: next.token,
            original_stream_revision: stream_revision(f, "codec-source"),
        }
    }

    pub(super) async fn while_unenrolled(
        &self,
        f: &Fixture,
        pause: &ReplacementProjectionPause,
        phone: &PeerSip,
        native: &mut Peer,
    ) {
        let store = &f.server.store;
        let original = store
            .held_origin_for_test("native-session", "codec-source")
            .unwrap();
        assert_eq!(original.credential_epoch(), 0);
        assert_eq!(pause.sip_readers("codec-source"), Some((true, true)));
        let Peer {
            client,
            handle,
            sequence,
            clock,
            ..
        } = native;
        let mut packets = client.claim_native_datagrams().unwrap();
        let refresh = time::timeout(
            Duration::from_secs(2),
            client.refresh_credential(self.next_token.clone()),
        );
        let media = duplex(phone, &mut packets, *handle, sequence, *clock, [4, 16]);
        let (refused, ()) = tokio::join!(refresh, media);
        match refused.expect("pre-Begin refresh must refuse promptly") {
            // The signed reply carries authorization/authority_unavailable.
            // Its exact SDK code distinguishes this busy owner from a 503
            // with no problem details or a failed journal append.
            Err(ClientError::Application(problem)) => assert_eq!(
                problem.code, "authority-busy",
                "only the pending SIP cut may defer this signed refresh before Begin"
            ),
            Err(error) => panic!("pre-Begin credential refusal was not correlated: {error}"),
            Ok(_) => panic!("credential changed before SIP successor enrollment"),
        }
        assert!(Arc::ptr_eq(
            &original,
            &store
                .held_origin_for_test("native-session", "codec-source")
                .unwrap()
        ));
        assert_eq!(original.credential_epoch(), 0);
        assert!(store.revalidate(&self.previous).is_ok());
        assert_eq!(
            store.authenticate(&self.next_token).unwrap().credential_id,
            self.next_id
        );
        duplex(phone, &mut packets, *handle, sequence, *clock, [8, 32]).await;
        assert_eq!(pause.sip_readers("codec-source"), Some((true, true)));
        assert_eq!(phone.unique(), 1);
        assert!(!phone.methods.lock().unwrap().contains(&Method::Bye));
    }

    pub(super) async fn after_settlement(&self, f: &Fixture, phone: &PeerSip, native: &mut Peer) {
        let origin = || {
            f.server
                .store
                .held_origin_for_test("native-session", "codec-source")
                .unwrap()
        };
        let before = origin();
        assert_eq!(before.credential_epoch(), 0);
        let revision = stream_revision(f, "codec-source");
        assert_eq!(revision, self.original_stream_revision + 1);
        let Peer {
            client,
            handle,
            sequence,
            clock,
            ..
        } = native;
        // The actual preflight failed before any effect. Keep the same
        // signed peer and the same successor for one post-enrollment retry.
        let refreshed = client
            .refresh_credential(self.next_token.clone())
            .await
            .unwrap();
        assert_eq!(refreshed.identity_id, f.peer.identity_id);
        let after = origin();
        assert_eq!(after.credential_epoch(), 1);
        assert_eq!(after.generation(), before.generation());
        assert_eq!(after.offer_record_id(), before.offer_record_id());
        assert_eq!(
            after.runtime_connection_id(),
            before.runtime_connection_id()
        );
        assert_eq!(after.membership_epoch(), before.membership_epoch());
        assert_eq!(stream_revision(f, "codec-source"), revision);
        let mut packets = client.claim_native_datagrams().unwrap();
        duplex(phone, &mut packets, *handle, sequence, *clock, [16, 4]).await;
        assert_eq!(phone.unique(), 1);
        assert!(!phone.methods.lock().unwrap().contains(&Method::Bye));
    }
}

async fn duplex(
    phone: &PeerSip,
    packets: &mut NativeDatagrams,
    handle: u16,
    sequence: &mut u32,
    clock: Instant,
    [to_native, to_phone]: [usize; 2],
) {
    let until = Instant::now() + Duration::from_millis(820);
    let mut tick = time::interval(Duration::from_millis(20));
    tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut udp = [0; 4096];
    let mut at_phone = Vec::new();
    let mut at_native = Vec::new();
    loop {
        tokio::select! { biased;
            _ = time::sleep_until(until) => break,
            _ = tick.tick() => {
                *sequence += 1;
                let payload = (0..160).map(|i| if i % to_phone < to_phone / 2 { 0x80 } else { 0 }).collect::<Vec<_>>();
                let wire = pack_rtp_datagram(&RtpDatagram {
                    flags:0, stream_local_id:handle, seq:*sequence,
                    rtp:RtpMediaPayload {payload:payload.into(), payload_type:0, sequence_number:*sequence as u16,
                        timestamp:(clock.elapsed().as_micros()*8/1000) as u32, ssrc:0x47368000},
                }).unwrap();
                packets.send(&wire).unwrap();
                time::timeout_at(until, phone.send_rtp_marker(0, to_native)).await
                    .expect("original duplex source cutoff; release the held programme on failure");
            },
            received = packets.receive() => {
                let bytes = received.unwrap();
                let frame = unpack_rtp_datagram(&bytes).unwrap();
                assert_eq!(frame.stream_local_id,handle);
                if pcmu_marker::payload_has_tone(&frame.rtp.payload,to_native) {at_native.push(Instant::now());}
            },
            received = phone.media.recv_from(&mut udp) => {
                let (n,_) = received.unwrap();
                if sip_rtp_payload(&udp[..n],0).is_some_and(|bytes|pcmu_marker::payload_has_tone(bytes,to_phone)) {
                    at_phone.push(Instant::now());
                }
            }
        }
    }
    for (direction, arrivals) in [("native-to-SIP", at_phone), ("SIP-to-native", at_native)] {
        assert!(
            arrivals.len() >= 12,
            "fresh {direction} source must decode throughout the held programme"
        );
        assert!(
            arrivals
                .windows(2)
                .all(|w| w[1] - w[0] <= Duration::from_millis(220)),
            "{direction} exceeded existing local clean-gap limit"
        );
        assert!(
            until.saturating_duration_since(*arrivals.last().unwrap())
                <= Duration::from_millis(220)
        );
    }
}
