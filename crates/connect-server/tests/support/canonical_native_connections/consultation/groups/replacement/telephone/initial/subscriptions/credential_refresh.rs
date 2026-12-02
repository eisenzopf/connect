//! The signed native controller refreshes on the original duplex SIP call.
use super::*;
use connect_client::canonical::NativeDatagrams;
use connect_store::{AuthorityMode, AuthorityScope};
use futures_util::FutureExt;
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

fn receipt(sql: &rusqlite::Connection, previous: &str, next: &str) -> Receipt {
    sql.query_row(
        "SELECT b.refresh_id,b.state,b.started,b.core_credential_revision
         FROM native_media_credential_bindings b JOIN operations o ON o.record_id=b.parent_record_id
         WHERE o.connection_id='initial-native' AND b.previous_credential_id=?1 AND b.credential_id=?2",
        [previous, next],
        |r| Ok(Receipt(r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    ).unwrap()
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
                    remove_subscription,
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
                observe(phone, &mut packets, *handle, sequence, *clock, false).await;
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

async fn observe(
    phone: &PeerSip,
    packets: &mut NativeDatagrams,
    handle: u16,
    sequence: &mut u32,
    clock: Instant,
    remove_subscription: bool,
) {
    let until = Instant::now() + Duration::from_millis(820);
    let phone_source = phone.rtp_pattern(0, 8);
    let phone_sink = async {
        let mut buffer = [0; 4096];
        let mut count = 0;
        while let Ok(packet) = time::timeout_at(until, phone.media.recv_from(&mut buffer)).await {
            let (n, _) = packet.unwrap();
            if sip_rtp_payload(&buffer[..n], 0)
                .is_some_and(|audio| pcmu_marker::payload_has_tone(audio, 32))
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
        let marker = (0..160)
            .map(|index| if index % 32 < 16 { 0x80 } else { 0x00 })
            .collect::<Vec<_>>();
        loop {
            tokio::select! {
                biased;
                _ = time::sleep_until(until) => break,
                _ = tick.tick() => {
                    *sequence += 1;
                    let wire = pack_rtp_datagram(&RtpDatagram {
                        flags: 0,
                        stream_local_id: handle,
                        seq: *sequence,
                        rtp: RtpMediaPayload {
                            payload: marker.clone().into(),
                            payload_type: 0,
                            sequence_number: *sequence as u16,
                            timestamp: (clock.elapsed().as_micros() * 8 / 1000) as u32,
                            ssrc: 0x4736_8000,
                        },
                    }).unwrap();
                    packets.send(&wire).unwrap();
                },
                next = packets.receive() => {
                    let bytes = next.unwrap();
                    if pcmu_marker::tone_decoded(&bytes, handle, 8) {
                        count += 1;
                    }
                }
            }
        }
        count
    };
    let (_, at_phone, at_native) = tokio::join!(phone_source, phone_sink, native);
    eprintln!("signed native credential cut decoded RTP: Native→SIP={at_phone}, SIP→Native={at_native}, removed_subscription={remove_subscription}");
    assert!(
        at_phone >= 3,
        "same SIP peer receives successor's fresh decode"
    );
    if remove_subscription {
        assert_eq!(
            at_native, 0,
            "reduced credential cannot receive on the original route"
        );
    } else {
        assert!(
            at_native >= 3,
            "same signed peer receives fresh SIP audio before durable Applied"
        );
    }
}
