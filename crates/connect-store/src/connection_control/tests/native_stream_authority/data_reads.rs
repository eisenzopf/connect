//! Controlled source/target states qualify Store authority, not native IO.
use super::*;
use std::sync::Arc;
pub(super) struct Data {
    pub(super) f: Fixture,
    request: PeerAuthorityRequest,
    pub(super) source: Arc<crate::NativeMediaOrigin>,
    pub(super) target: Arc<crate::NativeMediaOrigin>,
}
pub(super) fn fixture(actor: usize, receive: bool) -> Data {
    let (mut f, mut request, _, source) = parent_permissions_origin(false, true, false, true, true);
    if receive {
        let identity = f.store.revalidate(&f.keys[actor]).unwrap().identity_id;
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.push("stream.subscribe".into());
        f.keys[actor] = f
            .store
            .issue(&identity, scope, crate::now() + 600)
            .unwrap()
            .id;
    }
    let mut target = f.native_request_for(actor, 600, "data-receiver");
    let PeerCommand::NativeConnectionOffer(offer) = &mut target.command else {
        panic!()
    };
    offer.offer = json!({"substrate":"quic","capabilities":{"data_protocols":["json"],"max_streams_per_connection":8,"identity_assurance_offered":"identified"},"streams_offered":[{"id":"application-in","kind":"data","direction":"recvonly","codec_preferences":["json"]}]});
    let (_, target) = f.observed_offer(actor, &target);
    let PeerCommand::NativeStream(wire) = &mut request.command else {
        panic!()
    };
    wire.command = Command::Data;
    wire.operation_id = "publish-application".into();
    wire.expected_revision = None;
    wire.by_participant = Some(f.pids[0].clone());
    wire.payload = json!({"from":f.pids[0],"msg_id":"application-message","label":"application","to":[f.pids[1]],"content_type":"application/json","body":"{\"hello\":true}"});
    Data {
        f,
        request,
        source,
        target,
    }
}
impl Data {
    fn wire(&self) -> &Intent {
        let PeerCommand::NativeStream(w) = &self.request.command else {
            panic!()
        };
        w
    }
    fn begin(&self) -> (crate::NativeStreamLease, crate::PeerAuthorityGuard) {
        let proof = admit(&self.f, &self.request).unwrap();
        self.f
            .store
            .accept_native_stream_with_peer(&self.f.keys[0], &proof)
            .unwrap();
        (
            self.f
                .store
                .begin_native_stream_with_peer(&self.f.keys[0], &proof)
                .unwrap()
                .unwrap()
                .0,
            proof,
        )
    }
    fn fresh(&self) -> crate::Result<crate::NativeDataRead> {
        self.f
            .store
            .try_native_data_read(&self.target, &self.source, self.wire())
    }
}
#[test]
fn native_data_read_requires_one_begun_original_message_and_has_no_writer_effect() {
    let d = fixture(1, true);
    let before = d.f.count("native_data_writes");
    assert!(d.fresh().is_err());
    let (lease, proof) = d.begin();
    let read =
        d.f.store
            .native_data_read_with_peer(&d.source, &proof, &lease)
            .unwrap();
    assert!(read.current());
    assert_eq!(read.media().target().connection.participant_id, d.f.pids[0]);
    drop(read);
    drop(proof);
    let read = d.fresh().unwrap();
    assert!(read.current());
    assert_eq!(read.media().target().connection.participant_id, d.f.pids[1]);
    assert_eq!(d.f.count("native_data_writes"), before);
}
/// Withdrawing Data leaves the people connected. A message in delivery and
/// the next one both stop, whoever lost the right.
#[test]
fn native_data_read_ends_when_data_is_withdrawn_while_both_people_stay_connected() {
    for lost in ["session", "offer", "sender", "receiver"] {
        let d = fixture(1, true);
        let (_, proof) = d.begin();
        drop(proof);
        let read = d.fresh().unwrap();
        assert!(read.current());
        publish_session(&d.f, |r| match lost {
            "session" => r.session.media.retain(|medium| medium != "data"),
            "offer" => {
                let offered = r.session.capabilities_offer.as_mut().unwrap();
                offered.as_object_mut().unwrap().remove("data").unwrap();
            }
            person => {
                let person = if person == "sender" {
                    &d.source
                } else {
                    &d.target
                };
                let answer = accepted(r, person.participant_id());
                answer.as_object_mut().unwrap().remove("data").unwrap();
            }
        });
        assert!(!read.current(), "{lost}");
        assert!(read.media().current(), "{lost} also ended the connection");
        drop(read);
        assert!(d.fresh().is_err(), "{lost}");
    }
}
#[test]
fn native_data_read_connection_creation_does_not_grant_subscription_permission() {
    let d = fixture(1, false);
    let (_, proof) = d.begin();
    drop(proof);
    // A refused read that crosses the policy second deliberately reports
    // authority-busy rather than a definitive denial. Require the exact code
    // only after observing one unchanged-clock interval; every attempt must
    // still refuse and no new operation or permission is introduced.
    for _ in 0..8 {
        let before = crate::now();
        let error = d.fresh().unwrap_err();
        if crate::now() == before {
            assert_eq!(error.code, "forbidden");
            return;
        }
        assert!(matches!(
            error.code.as_str(),
            "authority-busy" | "forbidden"
        ));
    }
    panic!("No unchanged clock interval for the subscription refusal");
}
#[test]
fn native_data_read_exact_intent_and_original_audience_cannot_be_substituted() {
    let d = fixture(1, true);
    let (_, proof) = d.begin();
    drop(proof);
    for (field, value) in [
        ("body", json!("changed")),
        ("msg_id", json!("changed")),
        ("label", json!("changed")),
        ("to", json!([d.f.pids[2]])),
        ("extra", json!(true)),
    ] {
        let mut wire = d.wire().clone();
        wire.payload[field] = value;
        assert!(d
            .f
            .store
            .try_native_data_read(&d.target, &d.source, &wire)
            .is_err());
    }
    let d = fixture(2, true);
    let (_, proof) = d.begin();
    drop(proof);
    // A policy-clock rollover invalidates the read snapshot and deliberately
    // returns authority-busy. Every attempt must refuse; an unchanged-clock
    // attempt must also establish the exact audience refusal.
    for _ in 0..8 {
        let before = crate::now();
        let error = d.fresh().unwrap_err();
        if crate::now() == before {
            assert_eq!(error.code, "not-recipient");
            return;
        }
        assert!(matches!(
            error.code.as_str(),
            "authority-busy" | "not-recipient"
        ));
    }
    panic!("No unchanged clock interval for the audience refusal");
}
#[test]
fn native_data_read_current_target_permission_presence_and_data_floor_are_independent() {
    for mode in 0..4 {
        let d = fixture(1, true);
        let (_, proof) = d.begin();
        drop(proof);
        assert!(d.fresh().is_ok());
        if mode == 1 {
            // Session presence belongs to the runtime host.
            d.f.leave_session(1);
            assert!(d.fresh().is_err(), "case {mode}");
            continue;
        }
        match mode {
            0 => d.f.revoke_key(&d.f.keys[1]),
            2 => {
                publish_session(&d.f, |r| *accepted(r, &d.f.pids[1]) = json!({}));
            }
            _ => d.f.drop_operation(&d.f.keys[1], "history"),
        }
        assert!(d.fresh().is_err(), "case {mode}");
    }
}
#[test]
fn native_data_read_cancellation_and_source_revocation_stop_queued_delivery_without_new_identity() {
    for cancelled in [false, true] {
        let d = fixture(1, true);
        let (_, proof) = d.begin();
        drop(proof);
        if cancelled {
            d.f.store
                .execute_operation_action(
                    &d.f.admin,
                    connect_protocol::transitions::OperationAction::Cancel {
                        operation_id: "cancel-data-read".into(),
                        target_operation_id: d.wire().operation_id.clone(),
                        reason: None,
                    },
                )
                .unwrap();
        } else {
            d.f.revoke_key(&d.f.keys[0]);
        }
        assert!(d.fresh().is_err());
        assert_eq!(d.f.count("native_data_messages"), 1);
        assert_eq!(d.f.count("native_data_writes"), 0);
    }
}
#[test]
fn native_data_read_held_current_check_uses_no_store_lock_and_fresh_contention_refuses() {
    let d = fixture(1, true);
    let (lease, proof) = d.begin();
    let read =
        d.f.store
            .native_data_read_with_peer(&d.source, &proof, &lease)
            .unwrap();
    let held = d.f.store.connection().unwrap();
    assert!(read.current());
    assert!(
        d.fresh().is_ok(),
        "unrelated command SQL is not packet authority"
    );
    let observers =
        d.f.store
            .packet_connections
            .iter()
            .map(|c| c.lock().unwrap())
            .collect::<Vec<_>>();
    assert_eq!(d.fresh().unwrap_err().code, "authority-busy");
    assert!(
        read.current(),
        "an already owned interval needs no SQL read"
    );
    drop(observers);
    drop(held);
    drop(read);
    drop(proof);
    assert!(d.fresh().is_ok());
}

#[test]
fn original_publication_metadata_does_not_queue_behind_unrelated_command_sql() {
    let d = fixture(1, true);
    let (lease, proof) = d.begin();
    let store = &d.f.store;
    let source = d.source.clone();
    let primary = d.f.store.connection().unwrap();
    let (started, entered) = std::sync::mpsc::channel();
    let (sender, receiver) = std::sync::mpsc::channel();
    let observed = std::thread::scope(|threads| {
        let worker = threads.spawn(move || {
            started.send(()).unwrap();
            let result = store.native_data_read_with_peer(&source, &proof, &lease);
            sender.send(result.map(|read| read.current())).unwrap();
        });
        entered
            .recv_timeout(std::time::Duration::from_secs(1))
            .unwrap();
        let observed = receiver.recv_timeout(std::time::Duration::from_millis(500));
        // Release and join even in the historical negative phase.
        drop(primary);
        worker.join().unwrap();
        observed
    });
    assert!(
        observed.is_ok(),
        "owned publication metadata queued behind unrelated SQL custody: {observed:?}"
    );
    assert!(
        observed.unwrap().unwrap(),
        "original current proof lost its authority"
    );
    assert_eq!(
        d.f.count("native_data_writes"),
        0,
        "metadata made an IO effect"
    );
}
