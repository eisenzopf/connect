//! Signed handoff and original recovery shared by the multi-operation fixtures.
use super::*;

pub(super) struct Handoff {
    pub(super) scene: setup::Scene,
    pub(super) room: String,
    pub(super) config: CanonicalClientConfig,
    pub(super) consult_record: String,
    pub(super) offer: String,
    pub(super) from: String,
    pub(super) to: String,
}

impl Handoff {
    pub(super) fn new(scene: setup::Scene, consultation: &setup::Consultation) -> Self {
        Self {
            scene,
            room: consultation.conversation.clone(),
            config: consultation.control_config.clone(),
            consult_record: consultation.original.clone(),
            offer: consultation.offer_record.clone(),
            from: consultation.outgoing_pid.clone(),
            to: consultation.incoming_pid.clone(),
        }
    }

    pub(super) async fn input(&self) -> HandoffInput {
        let client = Client::connect(self.config.clone(), "tnt_default".parse().unwrap())
            .await
            .unwrap();
        let [retained, outgoing, candidate] = self.scene.connections;
        let saved = json!({"schema":"connect-operation-reference/1","operation_id":self.scene.consult,
            "command":"session.consult","scope":{"conversation_id":self.room,"session_id":self.scene.session,
            "connection_id":outgoing},"continuation":{"kind":"consultation","retained_connection_id":retained,
            "record_id":self.consult_record}});
        let parent = client
            .restore(saved, client.operation_kinds().session_consult)
            .unwrap();
        let ready = parent
            .wait(options())
            .await
            .expect("signed private consultation must complete");
        assert_eq!(
            ready.snapshot.record_id.unwrap().as_str(),
            self.consult_record
        );
        let input = HandoffInput {
            via: outgoing.parse().unwrap(),
            from_participant: self.from.parse().unwrap(),
            to: self.to.parse().unwrap(),
            retain: retained.parse().unwrap(),
            outgoing: Outgoing::Observe,
            role: HandoffRole::Session,
            expected_topology_revision: ready.value.topology.topology_revision,
            candidate: Some(candidate.parse().unwrap()),
            consultation: Some(parent.reference()),
        };
        client.close(options()).await.unwrap();
        input
    }

    pub(super) async fn submit(&self, input: HandoffInput) -> Value {
        let client = Client::connect(self.config.clone(), "tnt_default".parse().unwrap())
            .await
            .unwrap();
        let session = client
            .conversation_by_id(self.room.parse().unwrap())
            .session_by_id(self.scene.session.parse().unwrap());
        let op = session
            .handoff(
                input,
                MutationOptions {
                    operation_id: self.scene.handoff.parse().unwrap(),
                    request: options(),
                    extensions: Some(BTreeMap::from([("policy_ref".into(), json!(self.offer))])),
                },
            )
            .await
            .expect("signed handoff must be admitted");
        let reference = op.reference_json();
        client.close(options()).await.unwrap();
        reference
    }

    pub(super) async fn recover(&self, reference: Value) -> String {
        let client = Client::connect(self.config.clone(), "tnt_default".parse().unwrap())
            .await
            .unwrap();
        let original = client
            .restore(reference, client.operation_kinds().session_handoff)
            .unwrap();
        let first = original
            .wait(options())
            .await
            .expect("fresh signed client recovers original");
        let second = original
            .wait(options())
            .await
            .expect("repeated recovery on same original");
        assert_eq!(first.snapshot.record_id, second.snapshot.record_id);
        assert_eq!(
            first.value.topology.topology_revision,
            second.value.topology.topology_revision
        );
        assert_eq!(
            first.value.topology.retained[0].id().as_str(),
            self.scene.connections[0]
        );
        assert_eq!(
            first.value.topology.admitted[0].id().as_str(),
            self.scene.connections[2]
        );
        client.close(options()).await.unwrap();
        first.snapshot.record_id.unwrap().as_str().to_owned()
    }
}

pub(super) fn original(
    f: &Fixture,
    credential: &str,
    id: &str,
) -> connect_protocol::transitions::OperationRecord {
    f.server
        .store
        .execute_operation_action(
            credential,
            OperationAction::Get {
                operation_id: id.into(),
            },
        )
        .unwrap()
}

pub(super) async fn installed(
    f: &Fixture,
    scene: setup::Scene,
) -> std::sync::Arc<connect_store::NativeSessionOwner> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(owner) = f.server.store.native_session_owner(scene.session) {
                return owner;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("same-Conversation Session must enroll after its own consultation")
}
