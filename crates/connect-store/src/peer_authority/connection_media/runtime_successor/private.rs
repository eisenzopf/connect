//! A private device change can inherit only an applied consultation's primary.
//! No reader, retired credential grant or live media owner survives in the seal.
use super::*;
use crate::connection_control::private_consultation::{active, replacement_lineage};
use crate::runtime_membership::topology::attempts::media;
use crate::transitions::private_execution::links;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

/// Issued from the original signed pair on the installed Store. Possession
/// alone grants neither publication nor media.
pub struct NativePrivateReplacement {
    owner: Weak<InstallationOwnership>,
    record: String,
    pub(in crate::peer_authority::connection_media) primary: String,
    retained: String,
    selection: String,
    predecessor_record: String,
    predecessor_capture: Option<String>,
    predecessor: Value,
    held_native: Option<Value>,
    pub(crate) receivers: Vec<media::PrivateReceiver>,
    custody: RuntimeCredentialWitness,
    expires: i64,
}

fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

impl NativePrivateReplacement {
    pub fn consultation(&self) -> &str {
        &self.record
    }
    pub fn expires_at(&self) -> i64 {
        self.expires
    }
    /// This is the held observer of the consultation, never a selected
    /// replacement source. A telephone leg has no native control identity.
    pub fn held_native_runtime_id(&self) -> Option<&str> {
        self.held_native.as_ref()?["runtime_connection_id"].as_str()
    }
    pub fn matches_held_native(&self, remote: &NativeMediaOrigin) -> bool {
        self.custody_current()
            && self
                .held_native
                .as_ref()
                .is_some_and(|selected| selected == &returns::describe(remote))
    }
    /// Negative fence only. A live witness cannot select a private pair.
    pub fn custody_current(&self) -> bool {
        self.custody.current()
    }
    /// Latched notification for the pending owner, never a media grant.
    /// The caller also observes the original absolute expiry.
    pub async fn custody_invalidated(&self) {
        self.custody.invalidated().await;
    }
    pub(super) fn matches(
        &self,
        owner: &Arc<InstallationOwnership>,
        previous: &NativeMediaOrigin,
        retained: &str,
    ) -> bool {
        self.owner.ptr_eq(&Arc::downgrade(owner))
            && owner.current()
            && self.retained == retained
            && self.predecessor_record == previous.offer_record_id()
            && self.predecessor == returns::describe(previous)
            && self.custody_current()
    }

    fn capture(&self, target: &NativeMediaOrigin) -> Value {
        json!({
            "consultation_record_id": self.record,
            "original_primary_connection_id": self.primary,
            "original_selection_sha256": self.selection,
            "private_expires_at": self.expires.min(target.expires_at),
            "predecessor_record_id": self.predecessor_record,
            "predecessor_capture_sha256": self.predecessor_capture,
            "predecessor": self.predecessor,
            "target": returns::describe(target)
        })
    }
}

impl Store {
    /// The caller has resolved the exact physical members of Core's selected
    /// group. Verify it independently against the sealed, decoded original.
    pub fn native_private_replacement(
        &self,
        seal: &NativePrivateConsultationSeal,
        source: &NativeMediaOrigin,
        retained: &NativeMediaOrigin,
    ) -> Result<Arc<NativePrivateReplacement>> {
        let owner = current_owner(self, source)?;
        let record = seal.record_id();
        if !Arc::ptr_eq(&owner, &seal.installation_owner()?)
            || !Arc::ptr_eq(&owner, &current_owner(self, retained)?)
            || source.session_id() != retained.session_id()
            || source.conversation_id() != retained.conversation_id()
        {
            return Err(Error::forbidden());
        }
        let c = self.connection()?;
        let pair = links::applied_lifetime(&c, record, true)?.ok_or_else(Error::forbidden)?;
        // Subscribe before revalidating the selected grant. A revocation
        // racing the read must invalidate these exact generations, even
        // when Core has already removed the incumbent from its own roster.
        let mut selection_facts: Value =
            serde_json::from_str(&pair.selection).map_err(|_| Error::storage())?;
        let mut dependencies = crate::peer_authority::credential_witness::Sources::default();
        dependencies.private_member(&returns::describe(retained))?;
        // An invited peer may use delegated or enrolled credentials. Pin
        // their issuers and identity under this same admission before the
        // selected pair is checked. Packet IO never reopens a Presence read.
        for id in &retained.binding.credentials {
            dependencies.include(&crate::peer_credentials::credential_metadata(&c, id)?);
        }
        dependencies.private_held_remote(&selection_facts["remote"], |id| {
            crate::peer_credentials::credential_metadata(&c, id)
        })?;
        let mut custody = dependencies
            .pin(&owner, source.expires_at.min(retained.expires_at))?
            .ok_or_else(Error::forbidden)?;
        let current = active::current_installed(self, &c, record)?.ok_or_else(Error::forbidden)?;
        custody.limit_expiry(current.expires_at);
        if !custody.current()
            || pair.restored
            || pair.runtime != self.runtime_epoch()
            || !seal.binds_pair(&pair.selection, &pair.audience)
            || !seal.selected_pair(&pair.primary, Some(retained.connection_id()))
            || current.primary != source.connection_id()
            || current.candidate != retained.connection_id()
            || current.session != source.session_id()
        {
            return Err(Error::forbidden());
        }
        let selection = digest(pair.selection.as_bytes());
        let prior = if source.connection_id() == pair.primary {
            None
        } else {
            let capture = source
                .private_successor_capture()
                .ok_or_else(Error::forbidden)?;
            if source.session_active().is_none()
                || capture["consultation_record_id"] != record
                || capture["original_primary_connection_id"] != pair.primary
                || capture["original_selection_sha256"] != selection
                || capture["target"] != returns::describe(source)
            {
                return Err(Error::forbidden());
            }
            Some(digest(capture.to_string().as_bytes()))
        };
        let resolved = replacement_lineage::resolve(
            &c,
            record,
            &pair.selection,
            &pair.primary,
            &pair.runtime,
        )?;
        let slots = resolved.selection["private"]
            .as_array()
            .ok_or_else(Error::forbidden)?;
        let predecessor = returns::describe(source);
        let partner = returns::describe(retained);
        if !slots.contains(&predecessor) || !slots.contains(&partner) {
            return Err(Error::forbidden());
        }
        // Pin only the surviving receivers in the original closed group.
        // The held native remote is outside the pair but still participates
        // in the atomic Core routing change.
        let held_native = selection_facts["remote"]
            .get("source_kind")
            .is_none()
            .then(|| selection_facts["remote"].take());
        let receivers = {
            let streams = media::directory(&owner)?
                .read()
                .map_err(|_| Error::storage())?;
            std::iter::once(&partner)
                .chain(held_native.iter())
                .map(|binding| media::PrivateReceiver::pin(&streams, binding, &pair.runtime))
                .collect::<Result<Vec<_>>>()?
        };
        Ok(Arc::new(NativePrivateReplacement {
            owner: Arc::downgrade(&owner),
            record: record.to_owned(),
            primary: pair.primary,
            retained: retained.connection_id().to_owned(),
            selection,
            predecessor_record: source.offer_record_id().to_owned(),
            predecessor_capture: prior,
            predecessor,
            held_native,
            receivers,
            custody,
            expires: current
                .expires_at
                .min(source.expires_at)
                .min(retained.expires_at),
        }))
    }
}

impl NativeMediaOrigin {
    /// A private packet may never survive withdrawal of the original
    /// partner or held remote. Ordinary media uses its own authority.
    pub fn private_custody_current(&self) -> bool {
        matches!(&self.attempt, NativeMediaAdmission::Runtime(runtime)
            if runtime.private.as_ref().is_some_and(|grant| grant.custody_current()))
    }
    /// Only for the authenticated movement fact. This is withheld from the
    /// public operation result. The proof is matched again after COMMIT.
    pub fn private_successor_capture(&self) -> Option<Value> {
        let NativeMediaAdmission::Runtime(runtime) = &self.attempt else {
            return None;
        };
        Some(runtime.private.as_ref()?.capture(self))
    }
}
