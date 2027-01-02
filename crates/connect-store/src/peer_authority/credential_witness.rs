//! Negative liveness hints for a pending native move. Never an authorization
//! to send, dispatch a command, recover a result, or admit a different peer.
use super::*;
use crate::media_authorization::established::Key;
use std::collections::BTreeSet;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Weak,
};

mod index;
mod operation;
pub(crate) use index::Index;
pub use operation::OperationDelivery;

#[derive(Clone)]
pub struct RuntimeCredentialWitness {
    pins: Arc<index::Pins>,
    until: i64,
}

/// Retains every non-endpoint dependency during one verification. This
/// value can only veto publication, and cannot authorize an admission.
pub(crate) struct EndpointContinuity(RuntimeCredentialWitness);
impl EndpointContinuity {
    pub(crate) fn current(&self) -> bool {
        self.0.current()
    }
}

impl RuntimeCredentialWitness {
    /// An installed, directly signed listener can outlive an operation-list
    /// change. Copy the exact identity, signing key, device and expiry pins.
    /// Only its own credential uses the physical loss boundary, never an
    /// issuer, delegated grant or another credential in the invocation.
    pub(super) fn native_physical(
        &self,
        owner: &Arc<InstallationOwnership>,
        actor: &crate::Actor,
    ) -> Result<Option<Self>> {
        if !actor.permits("dtmf.receive") && !actor.permits("dtmf.send") {
            return Ok(None);
        }
        if !self.current() || self.pins.owner.as_ptr() != Arc::as_ptr(owner) {
            return Err(Error::forbidden());
        }
        let mut keys: BTreeSet<_> = self.dependencies().cloned().collect();
        if !keys.remove(&Key::new("credential", &actor.credential_id, None)) {
            return Err(Error::forbidden());
        }
        // Resident offers also pin the signed operation list. Keeping that
        // command pin on the listener would turn an operation-only reduction
        // into a physical disconnect. Each signal direction must reauthorize
        // against the current operation list, independently of media.
        keys.remove(&Key::new("signed-credential", &actor.credential_id, None));
        keys.insert(Key::native_physical_credential(&actor.credential_id));
        Sources(keys).pin(owner, self.until)
    }

    /// Narrower than physical custody. The caller supplies the direct
    /// listener witness, which keeps every issuer, endpoint and expiry pin.
    pub(super) fn native_media(
        &self,
        owner: &Arc<InstallationOwnership>,
        actor: &crate::Actor,
    ) -> Result<Self> {
        let mut keys: BTreeSet<_> = self.dependencies().cloned().collect();
        if !keys.contains(&Key::native_physical_credential(&actor.credential_id)) {
            return Err(Error::forbidden());
        }
        keys.insert(Key::native_media_credential(&actor.credential_id));
        Sources(keys)
            .pin(owner, self.until)?
            .ok_or_else(Error::forbidden)
    }

    /// Two admissions for the same credential still have distinct pins.
    pub(super) fn dependencies(&self) -> impl Iterator<Item = &Key> {
        self.pins.dependencies()
    }

    pub(super) fn same_admission(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.pins, &other.pins)
    }

    /// For the writer verifying this exact endpoint only. This is a
    /// retirement guard for the other dependencies, never an admission.
    pub(crate) fn during_endpoint_verification(
        &self,
        owner: &Arc<InstallationOwnership>,
        endpoint: &str,
    ) -> Result<Option<EndpointContinuity>> {
        let mut keys: BTreeSet<_> = self.dependencies().cloned().collect();
        if self.pins.owner.as_ptr() != Arc::as_ptr(owner)
            || !keys.remove(&Key::new("endpoint", endpoint, None))
        {
            return Ok(None);
        }
        let kept = Sources(keys)
            .pin(owner, self.until)?
            .map(EndpointContinuity);
        Ok(if self.current() { kept } else { None })
    }

    pub(super) fn limit_expiry(&mut self, expires_at: i64) {
        self.until = self.until.min(expires_at);
    }

    /// Unix seconds. Consumers arm their own expiry deadline separately.
    pub fn deadline(&self) -> i64 {
        self.until
    }

    /// Wake only for a change to this admission's exact dependencies.
    /// A wake cannot authorize any action. Shutdown and expiry are separate.
    pub async fn invalidated(&self) {
        self.pins.invalidated().await;
    }

    /// Something this admission depends on was withdrawn. Expiry is separate.
    pub(super) fn revoked(&self) -> bool {
        !self.pins.current()
    }

    pub fn current(&self) -> bool {
        crate::now() < self.until && !self.revoked()
    }

    pub fn current_in(&self, store: &Store) -> bool {
        use crate::installation_ownership::Binding;
        self.current()
            && match &store.runtime_ownership {
                Binding::Owned(owner) => self.pins.owner.as_ptr() == Arc::as_ptr(owner),
                Binding::Runtime(owner) => self.pins.owner.ptr_eq(owner),
                Binding::Administration => false,
            }
    }
}

#[derive(Default)]
pub(super) struct Sources(BTreeSet<Key>);

impl Sources {
    pub(super) fn include(&mut self, meta: &CredentialMetadata) {
        self.include_with(
            meta,
            Key::new("credential", &meta.actor.credential_id, None),
        );
    }
    pub(super) fn include_telephone_route(&mut self, meta: &CredentialMetadata) {
        self.include_with(meta, Key::telephone_credential(&meta.actor.credential_id));
    }
    /// The old phone can veto preparation only. Its original route epoch
    /// must match the account just checked, even after a revoke/regrant.
    pub(super) fn installed_route(
        &mut self,
        store: &Store,
        phone: &crate::InstalledTelephoneOrigin,
        tenant: &str,
        identity: &str,
        retained: &str,
        retained_connection: &str,
    ) -> Result<i64> {
        let prior = phone.move_authority(store, tenant, identity, retained, retained_connection)?;
        let expected = Key::telephone_credential(&phone.facts().route_credential_id);
        if !prior.dependencies().any(|key| key == &expected) {
            return Err(Error::forbidden());
        }
        self.0.extend(prior.dependencies().cloned());
        Ok(prior.deadline())
    }
    fn include_with(&mut self, meta: &CredentialMetadata, direct: Key) {
        self.add("identity", &meta.actor.identity_id);
        self.0.insert(direct);
        if let Some(delegation) = &meta.user_authorization {
            self.add("identity", &delegation.user_id);
            self.add("credential", &delegation.issuer_credential_id);
        }
        if let Some(enrolled) = &meta.enrollment {
            self.add("enrollment", &enrolled.enrollment_id);
            self.add("offer", &enrolled.completion_record_id);
            self.add("endpoint", &enrolled.endpoint_id);
            self.add("signing-key", &enrolled.key_id);
            self.add("device", &enrolled.device_id);
        }
    }
    /// A non-enrolled signed controller's key and Device are known only
    /// from its original signed grant. Preserve both and its shorter expiry
    /// when admitting the target under the same identity fence.
    pub(super) fn include_controller(
        &mut self,
        store: &Store,
        meta: &CredentialMetadata,
        signed: Option<&RuntimeCredentialWitness>,
    ) -> Result<i64> {
        self.include(meta);
        let Some(prior) = signed else {
            return Ok(meta.actor.expires_at);
        };
        let credential = Key::new("credential", &meta.actor.credential_id, None);
        if !prior.current_in(store) || !prior.pins.dependencies().any(|k| k == &credential) {
            return Err(Error::forbidden());
        }
        self.0.extend(prior.pins.dependencies().cloned());
        Ok(prior.until.min(meta.actor.expires_at))
    }
    pub(super) fn signed(&mut self, meta: &CredentialMetadata, req: &PeerAuthorityRequest) {
        self.include(meta);
        self.add("signing-key", &req.key_id);
        self.add("device", &req.device.id);
    }
    /// Supplement the media loss pins when the exact data (including
    /// extensions) must still be current for a new signed command.
    /// Signing key and device fields are immutable (migration 028).
    /// Their revocations already withdraw the media witness.
    pub(super) fn exact_metadata(&mut self, actor: &crate::Actor) {
        self.add("signed-credential", &actor.credential_id);
        self.add("signed-principal", &actor.identity_id);
    }
    /// The two surviving dependencies of a closed consultation. Only
    /// revocations matter here. The primary's retirement is the cut itself.
    pub(super) fn private_member(&mut self, selected: &serde_json::Value) -> Result<()> {
        for (kind, field) in [
            ("credential", "credential_id"),
            ("signing-key", "key_id"),
            ("device", "device_id"),
            ("endpoint", "endpoint_id"),
        ] {
            let id = selected[field]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(Error::forbidden)?;
            self.add(kind, id);
        }
        Ok(())
    }
    /// A held public SIP call has no native signing key. Preserve the
    /// validated endpoint and route authorities, including the original
    /// endpoint credential only for an initially dialled SIP leg.
    pub(super) fn private_held_remote(
        &mut self,
        selected: &serde_json::Value,
        metadata: impl FnOnce(&str) -> Result<CredentialMetadata>,
    ) -> Result<()> {
        if selected.get("source_kind").is_none() {
            self.private_member(selected)?;
            // The original signed selection names the held peer's credential.
            // Follow its own issuer or enrollment, never the moving device's.
            let id = selected["credential_id"]
                .as_str()
                .ok_or_else(Error::forbidden)?;
            let original = metadata(id)?;
            if original.actor.credential_id != id {
                return Err(Error::forbidden());
            }
            self.include(&original);
            return Ok(());
        }
        use crate::peer_authority::SipSnapshot;
        match serde_json::from_value::<SipSnapshot>(selected.clone())
            .map_err(|_| Error::forbidden())?
        {
            SipSnapshot::PrivateInitialSip { .. } => return Err(Error::forbidden()),
            SipSnapshot::InitialSip {
                endpoint_credential_id,
                ..
            } => {
                self.add("credential", &endpoint_credential_id);
            }
            SipSnapshot::EstablishedSip { .. } | SipSnapshot::InstalledSip { .. } => {}
        }
        let field = |key: &str| {
            selected[key]
                .as_str()
                .filter(|v| !v.is_empty())
                .ok_or_else(Error::forbidden)
        };
        self.0
            .insert(Key::telephone_credential(field("route_credential_id")?));
        self.add("identity", field("route_owner_id")?);
        self.add("identity", field("identity_id")?);
        self.add("device", field("device_id")?);
        self.add("endpoint", field("endpoint_id")?);
        Ok(())
    }
    fn add(&mut self, relation: &str, id: &str) {
        self.0.insert(Key::new(relation, id, None));
    }
    pub(super) fn pin(
        self,
        owner: &Arc<InstallationOwnership>,
        until: i64,
    ) -> Result<Option<RuntimeCredentialWitness>> {
        if self.0.is_empty() {
            return Ok(None);
        }
        let pins = owner.credential_generations.observe(owner, self.0)?;
        Ok(Some(RuntimeCredentialWitness { pins, until }))
    }
}

pub(super) fn controller(cmd: &PeerCommand) -> bool {
    matches!(cmd,PeerCommand::Transition(command)
        if matches!(command.intent,connect_protocol::transitions::TransitionIntent::Replace{..}))
}

impl PeerAuthorityGuard {
    fn witness(&self) -> Option<RuntimeCredentialWitness> {
        let mut witness = self.credential_witness.clone()?;
        witness.until = witness.until.min(self.expires_at());
        (self.current() && witness.current()).then_some(witness)
    }

    /// Captured by the accepting transaction, before the signed grant is
    /// released. A replacement or a cleanup cannot issue an ordinary offer.
    pub(crate) fn runtime_offer_witness(&self) -> Option<RuntimeCredentialWitness> {
        if self.replacement_record().is_some()
            || !matches!(&self.request.command, PeerCommand::NativeConnectionOffer(_))
        {
            return None;
        }
        self.witness()
    }

    /// The original signed controller was checked under this exact grant.
    pub fn runtime_controller_witness(&self) -> Option<RuntimeCredentialWitness> {
        if !controller(&self.request.command) {
            return None;
        }
        self.witness()
    }
}

impl Store {
    /// The target's signed grant also validated the exact controller credential.
    /// Both were indexed under the same final owner and identity fences.
    pub fn runtime_target_witness(
        &self,
        proof: &PeerAuthorityGuard,
    ) -> Result<RuntimeCredentialWitness> {
        if proof.replacement_record().is_none()
            || !matches!(proof.request.command, PeerCommand::NativeConnectionOffer(_))
        {
            return Err(Error::forbidden());
        }
        proof
            .witness()
            .filter(|pin| pin.current_in(self))
            .ok_or_else(Error::forbidden)
    }

    /// HTTP has no signed peer guard. Read the controller once under its
    /// own identity fence, capture only revocation dependencies, and drop
    /// all readers before the caller may wait on media.
    pub fn observe_runtime_controller(
        &self,
        expected: &crate::Actor,
        until: i64,
        wait: &AuthorityWait,
    ) -> Result<(CredentialMetadata, RuntimeCredentialWitness)> {
        let owner = self.require_runtime_owner()?;
        let scope = AuthorityScope::identity(&expected.identity_id, AuthorityMode::Read)?;
        let _held = self.acquire_authority(&[scope], wait)?;
        let meta = self.runtime_credential_metadata(&expected.credential_id, wait)?;
        let actual = &meta.actor;
        actual.require("connection.replace")?;
        if actual.identity_id != expected.identity_id
            || actual.expires_at != expected.expires_at
            || actual.scope.operations != expected.scope.operations
            || actual.scope.recipients != expected.scope.recipients
        {
            return Err(Error::forbidden());
        }
        let mut sources = Sources::default();
        sources.include(&meta);
        let witness = sources
            .pin(&owner, until.min(actual.expires_at))?
            .ok_or_else(Error::forbidden)?;
        wait.check()?;
        if !witness.current() {
            return Err(Error::forbidden());
        }
        Ok((meta, witness))
    }
}

/// Observe only the provisioning dependencies that can invalidate this
/// conversation. Their writer retires the pins before committing the change.
pub(crate) fn session_provisioning(
    owner: &Arc<InstallationOwnership>,
    conversation: &str,
    members: &[crate::RuntimeSessionMember],
) -> Result<RuntimeCredentialWitness> {
    let mut sources = Sources::default();
    sources.add("conversation", conversation);
    sources.add("conversation-view", conversation);
    for row in members {
        sources.add("participant", &row.member.participant_id);
        sources.add("identity", &row.member.identity_id);
        sources.add("signed-principal", &row.member.identity_id);
    }
    sources.pin(owner, i64::MAX)?.ok_or_else(Error::forbidden)
}

pub(crate) fn session_http(
    owner: &Arc<InstallationOwnership>,
    metadata: &CredentialMetadata,
) -> Result<RuntimeCredentialWitness> {
    session_task(owner, metadata, None)
}

/// A renewed owner credential may operate a Task only while the original
/// delegation is live. Keep both sets of revocation pins through commit.
pub(crate) fn session_task(
    owner: &Arc<InstallationOwnership>,
    metadata: &CredentialMetadata,
    issuer: Option<&CredentialMetadata>,
) -> Result<RuntimeCredentialWitness> {
    let mut sources = Sources::default();
    sources.include(metadata);
    sources.exact_metadata(&metadata.actor);
    let mut until = metadata.actor.expires_at;
    if let Some(issuer) = issuer {
        if issuer.actor.identity_id != metadata.actor.identity_id
            || issuer.tenant_id != metadata.tenant_id
        {
            return Err(Error::forbidden());
        }
        sources.include(issuer);
        sources.exact_metadata(&issuer.actor);
        until = until.min(issuer.actor.expires_at);
    }
    sources.pin(owner, until)?.ok_or_else(Error::forbidden)
}

pub(crate) fn gateway(
    owner: &Arc<InstallationOwnership>,
    endpoint: &str,
    device: &str,
    endpoint_meta: &CredentialMetadata,
    route_meta: &CredentialMetadata,
) -> Result<RuntimeCredentialWitness> {
    let mut sources = Sources::default();
    sources.include(endpoint_meta);
    sources.include(route_meta);
    sources.exact_metadata(&endpoint_meta.actor);
    sources.exact_metadata(&route_meta.actor);
    sources.add("endpoint", endpoint);
    sources.add("device", device);
    sources
        .pin(
            owner,
            endpoint_meta
                .actor
                .expires_at
                .min(route_meta.actor.expires_at),
        )?
        .ok_or_else(Error::forbidden)
}

pub(crate) fn issued_key(
    owner: &Arc<InstallationOwnership>,
    credential: &str,
    id: &str,
    device: &str,
    identity: &str,
    until: i64,
) -> Result<RuntimeCredentialWitness> {
    let mut sources = Sources::default();
    sources.add("credential", credential);
    sources.add("signed-credential", credential);
    sources.add("identity", identity);
    sources.add("signed-principal", identity);
    sources.add("signing-key", id);
    sources.add("device", device);
    sources.pin(owner, until)?.ok_or_else(Error::forbidden)
}

/// Negative-only hint for an installed provider call. Include any backing
/// issuer and enrollment dependencies, without manufacturing another grant.
pub(crate) fn provider_changes(
    owner: &Arc<InstallationOwnership>,
    mut keys: BTreeSet<Key>,
    credentials: &[RuntimeCredentialWitness],
) -> Result<impl std::future::Future<Output = ()> + Send + 'static> {
    for credential in credentials {
        keys.extend(credential.dependencies().cloned());
    }
    let pins = owner.credential_generations.observe(owner, keys)?;
    // A loss between reading the grant and installing this subscription
    // cannot be hidden by a new grant with the same ID.
    if credentials.iter().any(|credential| !credential.current()) {
        return Err(Error::forbidden());
    }
    Ok(async move { pins.invalidated().await })
}

#[cfg(test)]
mod private_custody_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn held_native_remote_pins_its_original_identity_and_delegating_issuer() {
        let leg = json!({
            "credential_id": "held", "key_id": "key", "device_id": "device", "endpoint_id": "endpoint"
        });
        let delegated = |id: &str| CredentialMetadata {
            actor: crate::Actor {
                credential_id: id.into(),
                identity_id: "listener".into(),
                scope: crate::Scope::operator(),
                expires_at: 987,
            },
            tenant_id: "tenant".into(),
            installation_id: "installation".into(),
            issued_at: 1,
            user_authorization: Some(crate::UserAuthorization {
                issuer_credential_id: "issuer".into(),
                user_id: "user".into(),
                scopes: vec![],
            }),
            enrollment: None,
            durable_keys: None,
        };
        let mut sources = Sources::default();
        sources
            .private_held_remote(&leg, |id| {
                assert_eq!(id, "held");
                Ok(delegated(id))
            })
            .unwrap();
        assert_eq!(
            sources.0,
            BTreeSet::from([
                Key::new("credential", "held", None),
                Key::new("identity", "listener", None),
                Key::new("identity", "user", None),
                Key::new("credential", "issuer", None),
                Key::new("signing-key", "key", None),
                Key::new("device", "device", None),
                Key::new("endpoint", "endpoint", None),
            ])
        );
        assert!(Sources::default()
            .private_held_remote(&leg, |_| Ok(delegated("different")))
            .is_err());
    }

    #[test]
    fn only_the_original_public_sip_authorities_can_fence_a_held_remote() {
        let no_native = |_: &str| -> Result<CredentialMetadata> {
            panic!("SIP has no native credential lookup")
        };
        let mut leg = json!({
            "source_kind":"initial-sip", "record_id":"dial", "connection_id":"phone",
            "runtime_connection_id":"physical", "sip_call_id":"call", "generation":1,
            "participant_id":"member", "membership_epoch":1, "identity_id":"listener",
            "endpoint_id":"endpoint", "endpoint_revision":1, "device_id":"device",
            "route_credential_id":"route", "route_owner_id":"gateway",
            "physical_expires_at":987, "endpoint_credential_id":"destination"
        });
        let mut initial = Sources::default();
        initial.private_held_remote(&leg, no_native).unwrap();
        assert_eq!(
            initial.0,
            BTreeSet::from([
                Key::new("identity", "listener", None),
                Key::new("identity", "gateway", None),
                Key::new("credential", "destination", None),
                Key::new("endpoint", "endpoint", None),
                Key::new("device", "device", None),
                Key::telephone_credential("route"),
            ])
        );
        leg["source_kind"] = json!("private-initial-sip");
        leg["consultation_record_id"] = json!("private");
        assert!(Sources::default()
            .private_held_remote(&leg, no_native)
            .is_err());
        leg["source_kind"] = json!("established-sip");
        leg.as_object_mut()
            .unwrap()
            .remove("consultation_record_id");
        assert!(Sources::default()
            .private_held_remote(&leg, no_native)
            .is_err());
        leg.as_object_mut()
            .unwrap()
            .remove("endpoint_credential_id");
        let mut established = Sources::default();
        established.private_held_remote(&leg, no_native).unwrap();
        initial
            .0
            .remove(&Key::new("credential", "destination", None));
        assert_eq!(initial.0, established.0);
        leg.as_object_mut().unwrap().remove("route_credential_id");
        assert!(Sources::default()
            .private_held_remote(&leg, no_native)
            .is_err());
    }
}
