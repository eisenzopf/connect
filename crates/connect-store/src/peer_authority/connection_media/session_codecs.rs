//! A current Session policy and the independently current actual native source
//! are both required. A codec preference, copied job or origin is never a grant.
use super::*;

pub struct NativeSessionCodecRead {
    pub(super) policy_generation: crate::runtime_membership::Generation,
    pub(super) manager: crate::RuntimeCredentialWitness,
    pub(crate) media: NativeMediaRead,
    pub(crate) origin: NativeMediaOrigin,
    pub(super) operation: String,
    pub(super) preferences: Vec<String>,
    pub(crate) key: String,
    pub(crate) revision: u64,
    pub(crate) expires_at: i64,
    pub(super) metadata: CredentialMetadata,
    pub(super) signing_key: PeerSigningKey,
    pub(super) peer_device: crate::PeerDeviceClaim,
}
impl NativeSessionCodecRead {
    pub fn current(&self) -> bool {
        self.media.current()
            && self.policy_generation.current()
            && self.manager.current()
            && crate::now() < self.expires_at
    }
    pub fn media(&self) -> &NativeMediaRead {
        &self.media
    }
    pub fn stream_revision(&self) -> u64 {
        self.revision
    }
    pub fn credential_metadata(&self) -> &CredentialMetadata {
        &self.metadata
    }
    pub fn signing_key(&self) -> &PeerSigningKey {
        &self.signing_key
    }
    pub fn signing_key_id(&self) -> &str {
        &self.key
    }
    pub fn peer_device(&self) -> &crate::PeerDeviceClaim {
        &self.peer_device
    }
    pub(crate) fn require(&self, store: &Store) -> Result<()> {
        let owner = store.require_runtime_owner()?;
        if !Arc::ptr_eq(&owner, &self.media.owner)
            || !store.authority_covers(&self.media._scopes, &[])
            || !self.current()
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
}
