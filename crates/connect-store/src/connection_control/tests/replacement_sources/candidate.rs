//! Actual Store admission/retirement APIs with controlled absence observations.
//! No Core ticket, socket or physical media qualification is inferred here.
use super::*;
use crate::{
    NativeMediaOrigin, NativeOfferLease, NativeOfferObservation, NativeOfferRuntimeObservation,
    NativeReplacementCandidate, NativeReplacementOrigin, NativeReplacementPrepared,
    PeerAuthorityGuard, PeerAuthorityRequest,
};
use std::sync::Arc;

pub(super) struct Pending {
    pub f: Fixture,
    pub key: String,
    pub command: TransitionCommand,
    pub origin: NativeReplacementOrigin,
    pub sources: Vec<Arc<NativeMediaOrigin>>,
    pub request: PeerAuthorityRequest,
    pub proof: Option<PeerAuthorityGuard>,
    pub original: NativeOfferLease,
}
pub(super) struct Absent(pub String, pub u64);
impl NativeOfferRuntimeObservation for Absent {
    fn observe(&self) -> connect_protocol::Result<NativeOfferObservation> {
        Ok(NativeOfferObservation::Retired {
            runtime_connection_id: self.0.clone(),
            generation: self.1,
        })
    }
}
pub(super) fn pending() -> Pending {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    use ring::signature::{Ed25519KeyPair, KeyPair};
    let (f, key, target, mut command, sources) = fixture_with_sources();
    let identity = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let target_key = f
        .store
        .issue(
            &identity,
            Scope::collaboration(vec!["*".into()]),
            crate::now() + 600,
        )
        .unwrap();
    let bytes = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let pair = Ed25519KeyPair::from_pkcs8(bytes.as_ref()).unwrap();
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::SigningKey {
                operation_id: "candidate-target-key".into(),
                identity_id: identity,
                credential_id: target_key.id.clone(),
                device_id: "device-replacement".into(),
                key_id: "candidate-key".into(),
                algorithm: SigningAlgorithm::EdDSA,
                public_key: URL_SAFE_NO_PAD.encode(pair.public_key().as_ref()),
                not_before: crate::now() - 1,
                expires_at: crate::now() + 600,
                expected_revision: None,
            },
        )
        .unwrap();
    let mut intent = f.request(0, "candidate").intent;
    intent.connection_id = "replacement-next".into();
    let request = PeerAuthorityRequest {
        credentials: vec![target_key.id],
        device: crate::PeerDeviceClaim {
            id: "device-replacement".into(),
            kind: "desktop".into(),
            platform: "isolated-store-fixture".into(),
        },
        key_id: "candidate-key".into(),
        algorithm: "EdDSA".into(),
        command: crate::PeerCommand::NativeConnectionOffer(intent),
    };
    let proof = f.admit(&request);
    f.store
        .prepare_native_offer_with_peer(
            &request.credentials[0],
            &proof,
            Some(EndpointTransport::Quic),
        )
        .unwrap();
    let (original, _) = f
        .store
        .begin_native_offer_with_peer(&request.credentials[0], &proof)
        .unwrap()
        .unwrap();
    command.intent = TransitionIntent::Replace {
        endpoint_id: None,
        candidate_connid: Some("replacement-next".into()),
        retained_connid: sources[1].connection_id().into(),
        video: None,
    };
    // Production releases the original domain proof when entering independent
    // quarantined resource preparation. The original offer lease remains owned.
    drop(proof);
    f.store
        .admit_transition_command(&key, command.clone())
        .unwrap();
    let origin = f
        .store
        .native_replacement_origin(&key, command.clone())
        .unwrap();
    assert_eq!(
        f.store
            .native_replacement_context(&origin)
            .unwrap()
            .target_endpoint_id,
        target
    );
    Pending {
        f,
        key,
        command,
        origin,
        sources,
        request,
        proof: None,
        original,
    }
}
impl Pending {
    pub fn claim(&self) -> NativeReplacementCandidate {
        let read = self
            .f
            .store
            .try_native_replacement_preparation_read(
                &self.origin,
                &crate::NativeReplacementSourceOrigin::Native(self.sources[0].clone()),
                &self.sources[1],
            )
            .unwrap();
        self.f
            .store
            .claim_native_replacement_candidate(read)
            .unwrap()
    }
    pub fn absent(&self) -> Absent {
        Absent(
            self.original.runtime_connection_id().into(),
            self.original.generation(),
        )
    }
    pub fn settle_original(&mut self) {
        drop(self.proof.take());
        self.f
            .store
            .settle_native_offer_cleanup(&self.original, &self.absent())
            .unwrap();
    }
}
pub(super) fn prepared_scene() -> (
    Fixture,
    String,
    TransitionCommand,
    NativeReplacementPrepared,
    PeerAuthorityRequest,
    Vec<Arc<NativeMediaOrigin>>,
    NativeOfferLease,
) {
    let mut p = pending();
    let claim = p.claim();
    let attempt =
        p.f.store
            .begin_native_candidate_retirement(&claim)
            .unwrap()
            .unwrap();
    p.settle_original();
    p.f.store
        .complete_native_candidate_retirement(&attempt, &p.absent())
        .unwrap();
    let lease = custody::prepare(&p.f, &p.origin, &p.sources);
    let plan = lease.plan().unwrap();
    assert_ne!(
        plan["candidate_runtime_id"],
        p.original.runtime_connection_id()
    );
    let receipt = custody::begin(&p.f, lease)
        .prepared(plan["expected_preparation"].clone())
        .unwrap();
    p.f.store
        .record_native_replacement_prepared(&receipt)
        .unwrap();
    let crate::PeerCommand::NativeConnectionOffer(intent) = &mut p.request.command else {
        panic!()
    };
    intent.operation_id = p.command.operation_id.clone();
    intent.offer["replacement_preparation"] = json!({"profile":"connect-replacement-preparation-v1","operation_record_id":p.origin.record_id()});
    (
        p.f, p.key, p.command, receipt, p.request, p.sources, p.original,
    )
}
