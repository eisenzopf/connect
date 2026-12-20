//! Endpoints for tests, issued and withdrawn by the real commands. The
//! installed owner assigns their IDs and keeps them, so SQL has no row to edit.
use crate::Store;
use connect_protocol::provisioning::{
    DeviceSpec, EndpointTransport, ProvisioningCommand, ProvisioningOutcome,
};

/// One verified endpoint. The caller of the command owns its provider route.
pub(crate) fn verified(
    store: &Store,
    key: &str,
    identity: &str,
    name: &str,
    kind: &str,
    transport: EndpointTransport,
    address: &str,
) -> String {
    let ProvisioningOutcome::Endpoint {
        endpoint_id,
        revision,
        ..
    } = store
        .execute_provisioning(
            key,
            ProvisioningCommand::Endpoint {
                operation_id: format!("issue-{name}"),
                identity_id: identity.into(),
                device: DeviceSpec {
                    id: format!("device-{name}"),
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
        panic!("endpoint outcome")
    };
    store
        .execute_provisioning(
            key,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: format!("verify-{name}"),
                endpoint_id: endpoint_id.clone(),
                expected_revision: revision,
                evidence_ref: "isolated-fixture".into(),
            },
        )
        .unwrap();
    endpoint_id
}

/// Withdraw an endpoint issued by `verified`. This also advances its revision,
/// so it invalidates every earlier capture of it.
pub(crate) fn withdraw(store: &Store, key: &str, endpoint: &str) {
    store
        .execute_provisioning(
            key,
            ProvisioningCommand::RevokeEndpoint {
                operation_id: format!("withdraw-{endpoint}"),
                endpoint_id: endpoint.into(),
                expected_revision: 1,
            },
        )
        .unwrap();
}
