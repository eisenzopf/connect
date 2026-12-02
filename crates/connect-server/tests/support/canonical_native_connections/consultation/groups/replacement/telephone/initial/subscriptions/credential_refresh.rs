//! The signed native controller refreshes on the original duplex SIP call.
use super::*;
use connect_client::canonical::{CanonicalAuthentication, NativeDatagrams};
use connect_store::{AuthorityMode, AuthorityScope};
use futures_util::FutureExt;
use rusqlite::OptionalExtension;
use rvoip_uctp::substrate::{pack_rtp_datagram, RtpDatagram, RtpMediaPayload};
use std::{
    panic::{self, AssertUnwindSafe},
    sync::atomic::{AtomicBool, Ordering},
};
use tokio::time::{self, Instant};

use crate::canonical_native_connections::cleanup::pcmu_marker;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_sip_native_credential_cut_preserves_decoded_duplex_under_sql() {
    run("mixed-credential-refresh").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_sip_native_credential_cut_revokes_only_native_subscription() {
    run("mixed-credential-reduced").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_sip_native_credential_begin_busy_keeps_the_original_media() {
    run("mixed-credential-begin-busy").await;
}

async fn run(signal: &str) {
    initial_selected_signal_case(
        false,
        "ES256",
        EndpointTransport::Telephone,
        "participant",
        false,
        Some(signal),
    )
    .await;
}

#[derive(Debug, PartialEq, Eq)]
struct Receipt(String, String, bool, Option<u64>);

fn read_receipt(
    sql: &rusqlite::Connection,
    previous: &str,
    next: &str,
) -> rusqlite::Result<Option<Receipt>> {
    sql.query_row(
        "SELECT b.refresh_id,b.state,b.started,b.core_credential_revision
         FROM native_media_credential_bindings b JOIN operations o ON o.record_id=b.parent_record_id
         WHERE o.connection_id='initial-native' AND b.previous_credential_id=?1 AND b.credential_id=?2",
        [previous, next],
        |r| Ok(Receipt(r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    ).optional()
}

fn receipt(sql: &rusqlite::Connection, previous: &str, next: &str) -> Receipt {
    read_receipt(sql, previous, next)
        .unwrap()
        .expect("original credential receipt")
}

fn report_exchange(
    sql: &rusqlite::Connection,
    previous: &str,
    next: &str,
    phase: &str,
    exchange: &connect_client::Result<CanonicalAuthentication>,
    checkpoint: &std::thread::Result<Receipt>,
) {
    let reply = match exchange {
        Ok(_) => "authenticated".into(),
        Err(ClientError::Application(problem)) => format!("signed-refusal:{}", problem.code),
        Err(error) => error.to_string(),
    };
    eprintln!(
        "Mixed SIP original credential exchange connection=initial-native phase={phase} checkpoint_passed={} reply={reply:?} exact_durable_receipt={:?}",
        checkpoint.is_ok(), read_receipt(sql, previous, next)
    );
}

fn issue_successor(
    f: &Fixture,
    remove_subscription: bool,
) -> (connect_store::Actor, connect_store::IssuedCredential) {
    let store = &f.server.store;
    let old = store.authenticate(&f.client.credential).unwrap();
    let mut scope = old.scope.clone();
    assert!(old.permits("stream.subscribe"));
    if remove_subscription {
        scope
            .operations
            .retain(|operation| operation != "stream.subscribe");
    }
    let next = store
        .issue(&old.identity_id, scope, old.expires_at)
        .unwrap();
    assert_eq!(
        store
            .authenticate(&next.token)
            .unwrap()
            .permits("stream.subscribe"),
        !remove_subscription
    );
    crate::canonical_native_connections::dtmf::bind_fixture_successor(
        f,
        &f.client,
        &next.id,
        "initial-sip-credential-refresh",
    );
    (old, next)
}

pub(in super::super) async fn exercise(
    f: &Fixture,
    phone: &PeerSip,
    native: &mut Peer,
    conversation: &str,
    phone_credential: &str,
    remove_subscription: bool,
) {
    let sql = rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let phone_id: String = sql.query_row(
        "SELECT runtime_connection_id FROM initial_telephone_operations WHERE parent_kind='invitation'",
        [],
        |r| r.get(0),
    ).unwrap();
    let store = f.server.store.clone();
    let (old, next) = issue_successor(f, remove_subscription);
    let Peer {
        client,
        handle,
        sequence,
        clock,
        ..
    } = native;
    let mut packets = client.claim_native_datagrams().unwrap();
    let pause = f
        .server
        .service
        .pause_canonical_native_credential_refresh_projection_for_test("initial-native")
        .unwrap();
    let recorder_busy = f
        .server
        .service
        .pause_canonical_native_credential_refresh_applied_busy_for_test("initial-native")
        .unwrap();
    let writer = AuthorityScope::conversation(conversation, AuthorityMode::Write).unwrap();
    let expected = [(false, true), (false, !remove_subscription)];
    let epochs = || {
        f.server
            .service
            .canonical_sip_credential_epochs_for_test("initial-native", &phone_id)
            .unwrap()
    };

    let finished = AtomicBool::new(false);
    let credential = next.token.clone();
    let exchange = async {
        let result = client.refresh_credential(credential).await;
        finished.store(true, Ordering::Release);
        result
    };
    let witness = async {
        let verification = AssertUnwindSafe(async {
            time::timeout(Duration::from_secs(3), pause.entered())
                .await
                .expect("actual Core credential publication");
            assert!(!finished.load(Ordering::Acquire));
            assert_eq!(
                store
                    .try_acquire_authority(std::slice::from_ref(&writer))
                    .unwrap_err()
                    .code,
                "authority-busy"
            );
            let (locked, locked_rx) = tokio::sync::oneshot::channel();
            let (release, released) = std::sync::mpsc::channel();
            let holding_store = store.clone();
            let holder = tokio::task::spawn_blocking(move || {
                holding_store
                    .with_exclusive_sql_held_for_test(|| {
                        locked.send(()).unwrap();
                        released
                            .recv_timeout(Duration::from_secs(4))
                            .expect("fixture joined actual SQLite holder");
                    })
                    .unwrap();
            });
            let captured = AssertUnwindSafe(async {
                time::timeout(Duration::from_secs(1), locked_rx)
                    .await
                    .unwrap()
                    .unwrap();
                assert!(store.try_primary_sql_read_for_test().is_err());
                pause.release();
                time::timeout(Duration::from_secs(1), recorder_busy.entered())
                    .await
                    .expect("the actual original Applied recorder was refused by held SQL");
                let before = receipt(&sql, &old.credential_id, &next.id);
                assert!(!before.0.is_empty());
                assert_eq!((&*before.1, before.2, before.3), ("prepared", true, None));
                assert_eq!(
                    epochs(),
                    expected,
                    "same physical ports with only successor permission"
                );
                observe(
                    phone,
                    &mut packets,
                    *handle,
                    sequence,
                    *clock,
                    [8, 32],
                    if remove_subscription {
                        Playback::NativeSendOnly
                    } else {
                        Playback::Duplex
                    },
                )
                .await;
                assert_eq!(phone.unique(), 1, "no redial or second SIP physical leg");
                assert_eq!(epochs(), expected);
                assert_eq!(receipt(&sql, &old.credential_id, &next.id), before);
                assert_eq!(
                    store
                        .try_acquire_authority(std::slice::from_ref(&writer))
                        .unwrap_err()
                        .code,
                    "authority-busy"
                );
                assert!(store.try_primary_sql_read_for_test().is_err());
                assert!(
                    !finished.load(Ordering::Acquire),
                    "signed result must still await its durable projection"
                );
                before
            })
            .catch_unwind()
            .await;
            let _ = release.send(());
            if captured.is_err() {
                pause.release();
                recorder_busy.release();
            }
            let joined = holder.await;
            let before = captured.unwrap_or_else(|failure| panic::resume_unwind(failure));
            joined.unwrap();
            before
        })
        .catch_unwind()
        .await;
        pause.release();
        recorder_busy.release();
        verification
    };
    let (authentication, pending) = tokio::join!(exchange, witness);
    report_exchange(
        &sql,
        &old.credential_id,
        &next.id,
        "post-core-applied",
        &authentication,
        &pending,
    );
    let mut expected_receipt = pending.unwrap_or_else(|failure| panic::resume_unwind(failure));
    time::timeout(Duration::from_secs(1), async {
        tokio::join!(pause.left(), recorder_busy.left())
    })
    .await
    .unwrap();
    assert_eq!(authentication.unwrap().identity_id, old.identity_id);
    expected_receipt.1 = "applied".into();
    expected_receipt.3 = Some(2);
    assert_eq!(
        receipt(&sql, &old.credential_id, &next.id),
        expected_receipt
    );
    assert_eq!(phone.unique(), 1);
    assert!(!phone.methods.lock().unwrap().contains(&Method::Bye));
    assert_eq!(
        sql.query_row(
            "SELECT count(*) FROM native_media_credential_bindings",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        1
    );
    if !remove_subscription {
        // Reclaim only the same physical IO now owned by the signed successor.
        drop(packets);
        let mut packets = client.claim_native_datagrams().unwrap();
        observe(
            phone,
            &mut packets,
            *handle,
            sequence,
            *clock,
            [4, 16],
            Playback::Duplex,
        )
        .await;
        let admin = store.authenticate(&f.admin).unwrap();
        store.revoke(&admin, &next.id).unwrap();
        assert!(store.authenticate(&next.token).is_err());
        assert!(store.revalidate(&old.credential_id).is_ok());
        assert!(store.revalidate(phone_credential).is_ok());
        observe(
            phone,
            &mut packets,
            *handle,
            sequence,
            *clock,
            [8, 32],
            Playback::Revoked,
        )
        .await;
        let connected: bool = sql
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM initial_telephone_answers a
             JOIN initial_telephone_operations o ON o.operation_record_id=a.operation_record_id
             WHERE o.runtime_connection_id=?1 AND a.accepted=1
               AND a.connected_at IS NOT NULL AND a.retired_at IS NULL)",
                [&phone_id],
                |row| row.get(0),
            )
            .unwrap();
        assert!(
            connected,
            "exact native revoke keeps the independently admitted SIP leg"
        );
        assert_eq!(phone.unique(), 1);
        assert!(!phone.methods.lock().unwrap().contains(&Method::Bye));
        assert_eq!(
            receipt(&sql, &old.credential_id, &next.id),
            expected_receipt
        );
    }
}

pub(in super::super) async fn begin_busy(f: &Fixture, phone: &PeerSip, native: &mut Peer) {
    let sql = rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let phone_id: String = sql.query_row(
        "SELECT runtime_connection_id FROM initial_telephone_operations WHERE parent_kind='invitation'",
        [], |r| r.get(0),
    ).unwrap();
    let store = f.server.store.clone();
    let (old, next) = issue_successor(f, false);
    let pause = f
        .server
        .service
        .pause_canonical_native_credential_refresh_begin_for_test("initial-native")
        .unwrap();
    let Peer {
        client,
        handle,
        sequence,
        clock,
        ..
    } = native;
    let mut packets = client.claim_native_datagrams().unwrap();
    let (returned, reply_seen) = tokio::sync::oneshot::channel();
    let exchange = async {
        let result = client.refresh_credential(next.token.clone()).await;
        let refused = matches!(result, Err(ClientError::Application(ref problem)) if problem.code == "storage-unavailable");
        let _ = returned.send(refused);
        result
    };
    let witness = async {
        let proof = AssertUnwindSafe(async {
            time::timeout(Duration::from_secs(3), pause.entered()).await.unwrap();
            assert_eq!(f.server.service.canonical_sip_credential_epochs_for_test("initial-native", &phone_id).unwrap(),
                [(true, false), (true, false)], "private staging cannot activate SIP routes");
            let (locked, locked_rx) = tokio::sync::oneshot::channel();
            let (release, released) = std::sync::mpsc::channel();
            let holding_store = store.clone();
            let holder = tokio::task::spawn_blocking(move || {
                holding_store.with_exclusive_sql_held_for_test(|| {
                    locked.send(()).unwrap();
                    released.recv_timeout(Duration::from_secs(4)).unwrap();
                }).unwrap();
            });
            let captured = AssertUnwindSafe(async {
                time::timeout(Duration::from_secs(1), locked_rx).await.unwrap().unwrap();
                let expected = receipt(&sql, &old.credential_id, &next.id);
                assert_eq!((&*expected.1, expected.2, expected.3), ("prepared", false, None));
                pause.release();
                assert!(time::timeout(Duration::from_secs(1), reply_seen).await.unwrap().unwrap(),
                    "normal signed refresh reported a definite refusal without retiring the original peer");
                observe(phone, &mut packets, *handle, sequence, *clock, [8, 32], Playback::Duplex).await;
                assert!(store.try_primary_sql_read_for_test().is_err());
                assert_eq!(receipt(&sql, &old.credential_id, &next.id), expected);
                expected
            }).catch_unwind().await;
            let _ = release.send(());
            if captured.is_err() { pause.release(); }
            let joined = holder.await;
            let expected = captured.unwrap_or_else(|failure| panic::resume_unwind(failure));
            joined.unwrap();
            expected
        }).catch_unwind().await;
        pause.release();
        proof
    };
    let (refused, proof) = tokio::join!(exchange, witness);
    report_exchange(
        &sql,
        &old.credential_id,
        &next.id,
        "pre-begin-busy",
        &refused,
        &proof,
    );
    let mut expected = proof.unwrap_or_else(|failure| panic::resume_unwind(failure));
    assert!(matches!(refused, Err(ClientError::Application(e)) if e.code == "storage-unavailable"));
    expected.1 = "refused".into();
    time::timeout(Duration::from_secs(2), async {
        while receipt(&sql, &old.credential_id, &next.id) != expected {
            time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let keepalive = client.keepalive().await.unwrap();
    let ack = client.receive_control().await.unwrap();
    assert_eq!(ack.kind(), "ack");
    assert_eq!(ack.original()["in_reply_to"], keepalive);
    assert_eq!(phone.unique(), 1);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Playback {
    Duplex,
    NativeSendOnly,
    Revoked,
}

fn marker(period: usize) -> Vec<u8> {
    (0..160)
        .map(|index| {
            if index % period < period / 2 {
                0x80
            } else {
                0x00
            }
        })
        .collect()
}

fn native_wire(handle: u16, sequence: u32, clock: Instant, marker: &[u8]) -> Vec<u8> {
    pack_rtp_datagram(&RtpDatagram {
        flags: 0,
        stream_local_id: handle,
        seq: sequence,
        rtp: RtpMediaPayload {
            payload: marker.to_vec().into(),
            payload_type: 0,
            sequence_number: sequence as u16,
            timestamp: (clock.elapsed().as_micros() * 8 / 1000) as u32,
            ssrc: 0x4736_8000,
        },
    })
    .unwrap()
    .to_vec()
}

async fn observe(
    phone: &PeerSip,
    packets: &mut NativeDatagrams,
    handle: u16,
    sequence: &mut u32,
    clock: Instant,
    [to_native, to_phone]: [usize; 2],
    expected: Playback,
) {
    let until = Instant::now() + Duration::from_millis(820);
    let phone_source = phone.rtp_pattern(0, to_native);
    let phone_sink = async {
        let mut buffer = [0; 4096];
        let mut count = 0;
        while let Ok(packet) = time::timeout_at(until, phone.media.recv_from(&mut buffer)).await {
            let (n, _) = packet.unwrap();
            if sip_rtp_payload(&buffer[..n], 0)
                .is_some_and(|audio| pcmu_marker::payload_has_tone(audio, to_phone))
            {
                count += 1;
            }
        }
        count
    };
    let native = async {
        let mut tick = time::interval(Duration::from_millis(20));
        tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        let mut count = 0;
        let marker = marker(to_phone);
        loop {
            tokio::select! {
                biased;
                _ = time::sleep_until(until) => break,
                _ = tick.tick() => {
                    *sequence += 1;
                    match packets.send(&native_wire(handle, *sequence, clock, &marker)) {
                        Ok(()) => {},
                        Err(ClientError::Authentication | ClientError::Transport) if expected == Playback::Revoked => break,
                        Err(error) => panic!("unexpected native send error: {error:?}"),
                    }
                },
                next = packets.receive() => match next {
                    Ok(bytes) => {
                        if pcmu_marker::tone_decoded(&bytes, handle, to_native) {
                            count += 1;
                        }
                    },
                    Err(ClientError::Authentication | ClientError::Transport) if expected == Playback::Revoked => break,
                    Err(error) => panic!("unexpected native receive error: {error:?}"),
                }
            }
        }
        count
    };
    let (_, at_phone, at_native) = tokio::join!(phone_source, phone_sink, native);
    eprintln!("signed native credential cut decoded RTP: Native→SIP={at_phone}, SIP→Native={at_native}, expected={expected:?}");
    match expected {
        Playback::Duplex => assert!(
            at_phone >= 3 && at_native >= 3,
            "same physical pair must decode both fresh sources"
        ),
        Playback::NativeSendOnly => {
            assert!(
                at_phone >= 3,
                "the successor's unaffected send right still carries fresh decoded audio"
            );
            assert_eq!(
                at_native, 0,
                "reduced credential cannot receive on the original route"
            );
        }
        Playback::Revoked => assert_eq!(
            (at_phone, at_native),
            (0, 0),
            "revoked successor must neither send to nor receive from the original phone"
        ),
    }
}
