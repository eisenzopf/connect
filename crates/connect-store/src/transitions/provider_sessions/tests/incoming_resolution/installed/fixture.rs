use super::*;
use connect_protocol::provisioning::{
    DeviceSpec, EndpointTransport, IdentityKind, ProvisioningCommand, ProvisioningOutcome,
};
use std::path::Path;

pub(super) struct Mounted {
    pub store: Arc<Store>,
    pub worker: Arc<ProviderSessionVoiceWorker>,
    pub routes: Vec<ProviderVoiceIngressPolicy>,
    _writer: Arc<connect_durable::Durable>,
}

impl Mounted {
    pub fn new(path: &Path, count: usize) -> Self {
        let store = Arc::new(Store::initialize_owned_for_test(path, Default::default()).unwrap());
        let issue = |id: &str| {
            store
                .issue(id, Scope::operator(), crate::now() + 3600)
                .unwrap()
                .id
        };
        let admin = store.create_identity("administrator").unwrap().id;
        let ProvisioningOutcome::Identity {
            identity_id: ai, ..
        } = store
            .execute_provisioning(
                &issue(&admin),
                ProvisioningCommand::Identity {
                    operation_id: "provider-caller".into(),
                    alias: "caller".into(),
                    kind: IdentityKind::Ai,
                    display_name: None,
                },
            )
            .unwrap()
        else {
            panic!()
        };
        let phone = store.create_identity("phone").unwrap().id;
        let route_key = issue(&ai);
        let phone_key = issue(&phone);
        let writer = crate::artifacts::bind_test_writer(&store, &[&admin, &ai, &phone]);
        store.load_runtime_memberships().unwrap();
        let endpoint = |identity: &str, kind: &str, transport, address: &str| {
            let ProvisioningOutcome::Endpoint {
                endpoint_id,
                revision,
                ..
            } = store
                .execute_provisioning(
                    &route_key,
                    ProvisioningCommand::Endpoint {
                        operation_id: format!("new-{kind}"),
                        identity_id: identity.into(),
                        device: DeviceSpec {
                            id: format!("{kind}-device"),
                            kind: kind.into(),
                            platform: "isolated-fixture".into(),
                        },
                        transport,
                        address: address.into(),
                        capabilities: vec!["audio".into()],
                        secret_ref: Some("initial-trunk".into()),
                    },
                )
                .unwrap()
            else {
                panic!()
            };
            store
                .execute_provisioning(
                    &route_key,
                    ProvisioningCommand::VerifyEndpoint {
                        operation_id: format!("verify-{kind}"),
                        endpoint_id: endpoint_id.clone(),
                        expected_revision: revision,
                        evidence_ref: "controlled-store-fixture".into(),
                    },
                )
                .unwrap();
            endpoint_id
        };
        let assistant = "12345678-1234-1234-1234-123456789012";
        let policy = ProviderSessionVoicePolicy {
            endpoint_id: endpoint(
                &phone,
                "telephone",
                EndpointTransport::Telephone,
                "+15555550111",
            ),
            endpoint_credential_id: phone_key,
            route_credential_id: route_key.clone(),
            route_reference: "initial-trunk".into(),
            provider: "vapi-telephone".into(),
            assistant_id: assistant.into(),
            assistant_endpoint_id: endpoint(
                &ai,
                "ai-provider",
                EndpointTransport::VapiVoice,
                assistant,
            ),
            assistant_credential_id: route_key.clone(),
            phone_number_id: "12345678-1234-1234-1234-123456789013".into(),
            timeout_seconds: 30,
        };
        let routes = (0..count)
            .map(|i| {
                let Outcome::Conversation(room) = store
                    .execute(
                        &route_key,
                        &Operation::Create {
                            request_id: format!("create-{i}"),
                            request: connect_protocol::conversations::CreateRequest::persistent(
                                vec![phone.clone()],
                            ),
                        },
                    )
                    .unwrap()
                else {
                    panic!()
                };
                ProviderVoiceIngressPolicy {
                    id: format!("inbound-{i}"),
                    conversation_id: room.id,
                    policy: policy.clone(),
                }
            })
            .collect();
        Self::attach(store, writer, routes)
    }

    fn attach(
        store: Arc<Store>,
        writer: Arc<connect_durable::Durable>,
        routes: Vec<ProviderVoiceIngressPolicy>,
    ) -> Self {
        let worker = store.acquire_provider_session_voice_worker().unwrap();
        store.recover_provider_session_voice(&worker).unwrap();
        for route in &routes {
            store
                .configure_provider_voice_ingress(&worker, route.clone())
                .unwrap();
        }
        let mounted = Self {
            store,
            worker,
            routes,
            _writer: writer,
        };
        mounted.trace_writes();
        mounted
    }

    pub fn reopen(self, path: &Path) -> Self {
        let routes = self.routes.clone();
        drop(self);
        let store = Arc::new(Store::open_owned_for_test(path, Default::default()).unwrap());
        let writer = crate::artifacts::bind_test_writer(&store, &[]);
        store.load_runtime_memberships().unwrap();
        Self::attach(store, writer, routes)
    }

    pub fn key(&self) -> &str {
        &self.routes[0].policy.route_credential_id
    }

    pub fn revoke_phone(&self) {
        self.store
            .revoke(
                &self.store.revalidate(self.key()).unwrap(),
                &self.routes[0].policy.endpoint_credential_id,
            )
            .unwrap();
    }

    pub fn scan(&self, route: usize) -> ProviderVoiceScan {
        self.store
            .begin_provider_voice_scan(&self.worker, &self.routes[route], &manifest())
            .unwrap()
    }

    pub fn capture_scan(&self, resources: &[&str]) -> ProviderVoiceScanCapture {
        let created = (0..self.routes.len())
            .map(|i| self.scan(i).query().unwrap().since)
            .max()
            .unwrap();
        let scan = self.scan(0);
        assert!(created * 1000 <= scan.query().unwrap().scan_until);
        scan.capture(
            resources
                .iter()
                .map(|id| incoming_receipt(created, id, "in-progress"))
                .collect(),
        )
        .unwrap()
    }

    pub fn contacts(&self) -> Vec<IncomingContact> {
        self.store
            .incoming_contacts(self.key(), None, 32)
            .unwrap()
            .contacts
    }

    pub fn ambiguous(&self) -> IncomingContact {
        let imported = self
            .store
            .record_provider_voice_scan(&self.capture_scan(&[RESOURCE]))
            .unwrap();
        assert!(imported.calls.is_empty());
        assert_eq!(imported.imported, 0);
        let mut contacts = self.contacts();
        assert_eq!(contacts.len(), 1);
        let contact = contacts.remove(0);
        assert_eq!(contact.reason, IncomingContactReason::AmbiguousRoute);
        assert_eq!(contact.state, IncomingContactState::Held);
        assert_eq!(contact.candidates.len(), 2);
        contact
    }

    pub fn resolution(
        &self,
        choice: &IncomingContactSelection,
    ) -> ProviderIncomingVoiceResolutionCapture {
        let ProviderIncomingVoiceResolutionPreparation::Query(query) = self
            .store
            .prepare_incoming_voice_resolution(
                &self.worker,
                self.key(),
                choice.clone(),
                &manifest(),
            )
            .unwrap()
        else {
            panic!("first decision needs a fresh authenticated report")
        };
        capture(query, "in-progress")
    }
}
