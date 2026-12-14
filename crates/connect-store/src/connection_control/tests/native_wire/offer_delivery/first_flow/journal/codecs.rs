//! Real Session control publication between the first and last observed flow.
use super::*;
use crate::connection_control::tests::control_receipt::Attempt;
use connect_protocol::native_streams::{CodecBinding, CodecObservation, Command, Intent};
use serde_json::json;
use std::time::Duration;

async fn change_codec(
    f: &Fixture,
    db: &Arc<d::Durable>,
    lease: &crate::SessionOfferLease,
    signed: &mut crate::PeerAuthorityRequest,
) {
    let origin = lease.origin();
    signed.command = crate::PeerCommand::NativeStream(Intent {
        command: Command::Update,
        operation_id: "activation-codec".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: origin.connection_id().into(),
        by_participant: None,
        expected_revision: Some(5),
        payload: json!({"action":"codec-renegotiate","streams":["audio"],"codec_preferences":["opus"]}),
    });
    let proof = f
        .store
        .admit_session_control_peer(
            signed,
            &crate::AuthorityWait::new(Duration::from_secs(1)),
            None,
        )
        .unwrap()
        .unwrap();
    let control = f.store.prepare_session_control(&proof).unwrap();
    let mut slot = control.reserve(&f.store, &proof).unwrap();
    let issued = Attempt::begin(db, &control).await;
    let changed = CodecObservation {
        connection_id: origin.connection_id().into(),
        stream_revision: 6,
        resources_changed: true,
        codec_bindings: vec![CodecBinding {
            stream_id: "audio".into(),
            medium: "audio".into(),
            direction: "sendrecv".into(),
            codec: json!({"name":"opus","params":{"sample_rate":48000,"channels":1,"payload_type":111}}),
            stream_local_id: 9,
            stream_generation: 2,
            connection_generation: origin.generation(),
        }],
    };
    let (failed, mut bad) = issued.finish(&changed, true).await;
    assert!(slot.publish(&control, &mut bad, &failed).is_err());
    let offers = f
        .store
        .observed_session_offers(&f.cid, "session", None)
        .unwrap();
    assert_eq!(offers.len(), 1);
    assert_eq!(
        offers[0].1.capabilities,
        observed(lease).negotiated_capabilities
    );
    assert!(offers[0].0.current());
    issued.dispatch(&mut slot, &control).unwrap();
    let (row, mut receipt) = issued.finish(&changed, false).await;
    slot.publish(&control, &mut receipt, &row).unwrap();
    assert!(
        !offers[0].0.current(),
        "Pre-change projection cannot commit after confirmation"
    );
}

#[tokio::test]
async fn started_uses_latest_confirmed_bindings_and_preserves_first_observation() {
    let f = Fixture::new();
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let (db, mut signed) = roster(&f).await;
    f.store.endpoint_directory().unwrap();
    let before = cursor(&f, &f.keys[0]);
    let mut leases = Vec::new();
    for (i, (owner, request)) in signed.iter_mut().enumerate() {
        let (_, audience, handle, effect, lease) =
            issuer::dispatch(&f, db.clone(), i, *owner, request).await;
        collision::confirm(&f, &db, audience, handle, effect, &lease).await;
        let first = flow(&f, &lease).unwrap();
        if i == 0 {
            change_codec(&f, &db, &lease, request).await;
            assert!(flow(&f, &lease).is_err());
            let mut next = first.clone();
            next.stream_revision = 6;
            next.negotiated_capabilities = json!({"audio_codecs":[{"name":"opus"}]});
            let read = f.store.try_native_media_read(lease.origin(), None).unwrap();
            assert!(
                first
                    == f.store
                        .record_native_connection_flow(
                            lease.origin(),
                            &read,
                            &Observation(|| next.clone())
                        )
                        .unwrap()
            );
        }
        leases.push(lease);
    }
    let events = lifecycle(&f, &before);
    let started = events
        .iter()
        .find_map(|event| match event {
            JournalData::SessionStarted(start) => Some(start),
            _ => None,
        })
        .unwrap();
    assert_ne!(
        started.negotiated_capabilities,
        observed(&leases[0]).negotiated_capabilities,
        "The changed codec cannot be projected globally as the first observed agreement"
    );
    let connections = started.negotiated_capabilities["connections"]
        .as_array()
        .unwrap();
    assert_eq!(connections.len(), 4);
    for lease in &leases {
        let item = connections
            .iter()
            .find(|c| c["connid"] == lease.origin().connection_id())
            .unwrap();
        if lease.origin().participant_id() == f.pids[0] {
            assert_eq!(
                item["capabilities"]["audio_codecs"][0],
                json!({"name":"opus","params":{"channels":1,"sample_rate":48000,"fmtp":null}})
            );
        } else {
            assert_eq!(
                item["capabilities"],
                observed(lease).negotiated_capabilities
            );
        }
    }
    assert_eq!(f.count("connections"), 0);
    drop(leases);
    Arc::try_unwrap(db).ok().unwrap().close();
}
