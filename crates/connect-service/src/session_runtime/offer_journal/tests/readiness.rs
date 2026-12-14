use super::*;
use crate::session_runtime::durable_sink::OperationKey;
use connect_protocol::native_streams::CodecBinding;
use connect_store::NativeReadyObservation;
use tokio_util::sync::CancellationToken;

pub(super) fn observation(open: &Open) -> NativeReadyObservation {
    let actor = open.request.source.offer().unwrap();
    NativeReadyObservation {
        private_consultation: None,
        handoff_preparation: false,
        conversation_id: open.request.source.conversation_id.clone(),
        session_id: open.request.source.session_id.clone(),
        runtime_connection_id: "runtime-1".into(),
        participant_id: actor.actor_participant_id.clone(),
        membership_epoch: actor.actor_epoch,
        endpoint_id: "endpoint-1".into(),
        device_id: "device-1".into(),
        generation: 1,
        stream_revision: 2,
        participant_revision: 4,
        streams: vec!["mic".into()],
    }
}

pub(super) fn bindings() -> Vec<CodecBinding> {
    vec![CodecBinding {
        stream_id: "mic".into(),
        medium: "audio".into(),
        direction: "sendrecv".into(),
        codec: serde_json::json!({"name":"opus","params":{}}),
        stream_local_id: 3,
        stream_generation: 1,
        connection_generation: 1,
    }]
}

pub(super) fn register(open: &Open) -> Registered {
    let request = &open.request;
    let key = OperationKey {
        tenant: "tnt".into(),
        owner: request.identity.clone(),
        operation: request.operation.clone(),
        keys: crate::session_runtime::durable_sink::DurableKeys {
            tenant: request.owner.tenant().get(),
            principal: request.owner.get(),
        },
    };
    Operations::default()
        .register(key, open, CancellationToken::new())
        .unwrap()
}

pub(super) fn claim(db: &durable::Durable, open: &Open) {
    let (handle, effect) = open.begun().unwrap();
    let dispatch = db.claim_offer(handle, effect).unwrap();
    assert_eq!(dispatch.source(), &open.request.source);
    assert_eq!(dispatch.owner(), open.request.owner);
    assert_eq!(dispatch.record_id(), db.ids().encode(open.op()));
    assert!(db.claim_offer(handle, effect).is_err());
}

pub(super) async fn activate(db: &durable::Durable, open: &Open) -> Registered {
    let active = register(open);
    assert!(open.begun().is_err());
    assert!(active.committing().is_err());
    let receipt = open.begin().wait().await.unwrap();
    eprintln!(
        "offer begin data statements={}",
        receipt.cost.data_statements()
    );
    claim(db, open);
    active.committing().unwrap();
    active
}
