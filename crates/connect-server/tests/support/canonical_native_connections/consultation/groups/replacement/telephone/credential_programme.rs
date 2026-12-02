//! Refresh while the original moved SIP programme awaits ordinary enrollment.
use super::*;
use connect_client::canonical::NativeDatagrams;
use connect_service::canonical_media_projection_fixture::ReplacementProjectionPause;
use connect_store::{AuthorityMode, AuthorityScope};
use futures_util::FutureExt;
use rusqlite::OptionalExtension;
use rvoip_uctp::substrate::{pack_rtp_datagram, unpack_rtp_datagram, RtpDatagram, RtpMediaPayload};
use std::panic::{self, AssertUnwindSafe};
use tokio::time::{self, Instant};

use crate::canonical_native_connections::cleanup::pcmu_marker;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_moved_sip_programme_refuses_credential_before_begin_then_refreshes_after_enrollment(
) {
    ringing_case(Stop::CredentialProgramme).await;
}

pub(super) struct Prepared {
    hold: Option<(String, ReplacementProjectionPause)>,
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
            hold: None,
            previous: previous.credential_id,
            next_id: next.id,
            next_token: next.token,
            original_stream_revision: stream_revision(f, "codec-source"),
        }
    }

    pub(super) fn arm(&mut self, f: &Fixture, record: &str) {
        assert!(
            self.hold.is_none(),
            "original programme proof is armed once"
        );
        let pause = f
            .server
            .service
            .pause_canonical_telephone_programme_enrollment_for_test(record)
            .unwrap();
        self.hold = Some((record.to_owned(), pause));
    }

    pub(super) async fn while_unenrolled(
        &self,
        f: &Fixture,
        sql: &rusqlite::Connection,
        phone: &PeerSip,
        native: &mut Peer,
        command: &TransitionCommand,
    ) {
        let (record, pause) = self
            .hold
            .as_ref()
            .expect("accepted programme's original durable record");
        let proof = AssertUnwindSafe(async {
            let marker = time::timeout(Duration::from_secs(3), pause.entered()).await;
            if marker.is_err() {
                let original: rusqlite::Result<Option<(String, String, bool, u64)>> = sql.query_row(
                    "SELECT o.record_id,o.state,o.result_json IS NOT NULL,
                       (SELECT count(*) FROM telephone_route_publications p WHERE p.operation_record_id=o.record_id)
                     FROM operations o WHERE o.record_id=?1 AND o.operation_id=?2 AND o.conversation_id=?3 AND o.command_type='connection.replace'",
                    [record, &command.operation_id, &command.conversation_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                ).optional();
                eprintln!("SIP credential programme phase=awaiting-original-enrollment operation={} original_record_state_result_publications={original:?}", command.operation_id);
            }
            marker.expect("actual durable programme has not reached ordinary enrollment");
            assert!(f.server.service.original_sip_cut_observation_for_test(record).unwrap().committed());
            assert_eq!(stream_revision(f, "codec-source"), self.original_stream_revision + 1);
            let pending = movement(sql, record);
            assert!(pending.1.is_none(), "the original move cannot finish before enrollment");
            assert_eq!(pending.2, 1, "one original durable programme publication");
            assert_eq!(refresh_rows(sql), 0);
            f.server.store.try_primary_sql_read_for_test().unwrap();
            let scope = AuthorityScope::conversation(&command.conversation_id, AuthorityMode::Write).unwrap();
            drop(f.server.store.try_acquire_authority(&[scope]).unwrap());

            let Peer { client, handle, sequence, clock, .. } = native;
            let mut packets = client.claim_native_datagrams().unwrap();
            let refresh = time::timeout(Duration::from_secs(2), client.refresh_credential(self.next_token.clone()));
            let media = AssertUnwindSafe(duplex(phone, &mut packets, *handle, sequence, *clock, [4, 16])).catch_unwind();
            let (refused, media) = tokio::join!(refresh, media);
            let reply = match refused.as_ref() {
                Ok(Ok(_)) => "authenticated".into(),
                Ok(Err(ClientError::Application(problem))) => format!("signed-refusal:{}", problem.code),
                Ok(Err(error)) => error.to_string(),
                Err(_) => "original exchange cutoff elapsed".into(),
            };
            eprintln!("SIP credential programme phase=before-begin original_record={record} reply={reply:?} checkpoint_passed={}", media.is_ok());
            media.unwrap_or_else(|failure| panic::resume_unwind(failure));
            assert!(matches!(refused.expect("pre-Begin refresh must refuse promptly"),
                Err(ClientError::Application(problem)) if problem.code == "storage-unavailable"),
                "the actual correlated signed refresh must report retryable refusal");
            assert_eq!(refresh_rows(sql), 0, "preflight refusal must not reserve or begin a credential effect");
            assert_eq!(movement(sql, record), pending, "the paused original move did not settle or restart");
            assert!(f.server.store.revalidate(&self.previous).is_ok());
            assert!(f.server.store.authenticate(&self.next_token).is_ok());
            duplex(phone, &mut packets, *handle, sequence, *clock, [8, 32]).await;
            assert_eq!(refresh_rows(sql), 0);
            assert_eq!(movement(sql, record), pending);
            assert_eq!(phone.unique(), 1);
            assert!(!phone.methods.lock().unwrap().contains(&Method::Bye));
        }).catch_unwind().await;
        pause.release();
        let left = time::timeout(Duration::from_secs(2), pause.left()).await;
        if let Err(failure) = proof {
            panic::resume_unwind(failure);
        }
        left.expect("the original programme pause must be joined");
    }

    pub(super) async fn after_settlement(
        &self,
        f: &Fixture,
        sql: &rusqlite::Connection,
        phone: &PeerSip,
        native: &mut Peer,
        command: &TransitionCommand,
        record: &str,
    ) {
        assert_eq!(self.hold.as_ref().unwrap().0, record);
        let original = movement(sql, record);
        assert_eq!(original.0, "completed");
        assert!(original.1.is_some());
        assert_eq!(original.2, 1);
        assert_eq!(refresh_rows(sql), 0);
        let port = physical(sql);
        let Peer {
            client,
            handle,
            sequence,
            clock,
            ..
        } = native;
        // The first attempt was definitely refused before any effect. This is
        // one fresh signed retry, after the original handoff has settled.
        let refreshed = client
            .refresh_credential(self.next_token.clone())
            .await
            .unwrap();
        assert_eq!(refreshed.identity_id, f.peer.identity_id);
        assert_eq!(refresh_rows(sql), 1);
        let observed: (String, String, bool, u64, u64) = sql
            .query_row(
                "SELECT previous_credential_id,credential_id,started,epoch,core_credential_revision
             FROM native_media_credential_bindings WHERE state='applied'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .unwrap();
        assert_eq!(
            observed,
            (self.previous.clone(), self.next_id.clone(), true, 1, 2)
        );
        assert_eq!(
            physical(sql),
            port,
            "credential retry kept original physical and stream bindings"
        );
        assert_eq!(movement(sql, record), original);
        let mut packets = client.claim_native_datagrams().unwrap();
        duplex(phone, &mut packets, *handle, sequence, *clock, [16, 4]).await;
        assert_eq!(movement(sql, record), original);
        assert_eq!(phone.unique(), 1);
        assert!(!phone.methods.lock().unwrap().contains(&Method::Bye));
        assert_eq!(command.operation_id, "production-telephone-replacement");
    }
}

fn refresh_rows(sql: &rusqlite::Connection) -> u64 {
    sql.query_row(
        "SELECT count(*) FROM native_media_credential_bindings",
        [],
        |r| r.get(0),
    )
    .unwrap()
}

fn movement(sql: &rusqlite::Connection, record: &str) -> (String, Option<String>, u64) {
    sql.query_row(
        "SELECT state,result_json,(SELECT count(*) FROM telephone_route_publications p
         WHERE p.operation_record_id=o.record_id) FROM operations o WHERE record_id=?1",
        [record],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )
    .unwrap()
}

fn physical(sql: &rusqlite::Connection) -> (u64, String, u64) {
    sql.query_row(
        "SELECT generation,observed_runtime_id,json_extract(readiness_json,'$.stream_revision')
         FROM connections WHERE id='codec-source'",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )
    .unwrap()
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
