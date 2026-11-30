//! Programme for the exact confirmed SIP cut while its durable projection settles.
use super::media::Policy;
use crate::canonical_media::Connection;
use connect_protocol::{Error, Result};
use connect_store::{
    TelephoneProgrammeCut, TelephoneProgrammeLease, TelephoneProgrammePreparation,
};
use rvoip_core::ids::ConnectionId;
use rvoip_core::{
    orchestrator::participant_control::DeviceReplacementPreparation,
    relationships::BindingState,
    staged_streams::{
        reliable_data::same_credential, ControlResult, MediaActivation, MediaAuthorityLease, MediaOwner,
        MediaPurpose, MediaScope, MediaSource, PacketEpoch, PreparedMediaObservation,
        StreamControlError,
    },
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Weak};

/// Only Core publishes this original handle's irreversible commit bit.
pub(super) struct OriginalCut(pub Weak<DeviceReplacementPreparation>);
impl TelephoneProgrammeCut for OriginalCut {
    fn committed(&self) -> bool {
        self.0.upgrade().is_some_and(|cut| cut.is_committed())
    }
}

pub(super) struct SelectedPeer {
    origin: Arc<connect_store::NativeMediaOrigin>,
    native_receives: bool,
    telephone_receives: bool,
}
impl SelectedPeer {
    pub(super) fn request(&self) -> connect_store::TelephoneProgrammePeer<'_> {
        connect_store::TelephoneProgrammePeer {
            origin: &self.origin,
            native_receives: self.native_receives,
            telephone_receives: self.telephone_receives,
        }
    }
}

/// The sealed Core plan records receiver/source edges. Never infer a grant
/// from a shared participant, a registered endpoint or a retained old route.
pub(super) fn selected_peers(
    candidate: &ConnectionId,
    retiring: &ConnectionId,
    edges: &BTreeSet<(ConnectionId, ConnectionId)>,
    entries: &BTreeMap<ConnectionId, Arc<Connection>>,
) -> Result<Vec<SelectedPeer>> {
    let mut peers = BTreeMap::new();
    for (target, source) in edges {
        let (peer, native_receives) = if source == candidate && target != candidate {
            (target, true)
        } else if target == candidate && source != candidate {
            (source, false)
        } else {
            return Err(Error::forbidden());
        };
        if peer == retiring {
            return Err(Error::forbidden());
        }
        let (receives_native, receives_telephone) = peers.entry(peer).or_insert((false, false));
        if native_receives {
            *receives_native = true;
        } else {
            *receives_telephone = true;
        }
    }
    peers
        .into_iter()
        .map(|(peer, (native, telephone))| {
            let origin = entries
                .get(peer)
                .ok_or_else(Error::forbidden)?
                .origin
                .clone();
            Ok(SelectedPeer {
                origin,
                native_receives: native,
                telephone_receives: telephone,
            })
        })
        .collect()
}

pub(super) struct Programme {
    prepared: Arc<TelephoneProgrammePreparation>,
    owner: MediaOwner,
    proof: Arc<PreparedMediaObservation>,
    physical: Weak<Policy>,
    incumbent_offer_record: String,
}

impl Programme {
    pub(super) fn preparation(&self) -> &Arc<TelephoneProgrammePreparation> {
        &self.prepared
    }

    pub(super) fn bind(
        policy: &Arc<Policy>,
        prepared: Arc<TelephoneProgrammePreparation>,
        owner: MediaOwner,
        attempt: (&str, &str, &str),
    ) -> ControlResult<Arc<Self>> {
        let snapshot = prepared.snapshot();
        let incumbent = policy.base()?.entry(&policy.pending.intent().source)?;
        if snapshot.source_connection_id != incumbent.origin.connection_id()
            || snapshot.source_generation != incumbent.origin.generation()
            || snapshot.session_id != incumbent.origin.session_id()
            || snapshot.participant_id != incumbent.origin.participant_id()
            || snapshot.membership_epoch != incumbent.origin.membership_epoch()
            || prepared.attempt_binding() != attempt
            || snapshot.runtime_connection_id != owner.connection.connection().as_str()
            || snapshot.generation != owner.connection.generation()
            || snapshot.conversation_id != owner.member.conversation().as_str()
            || snapshot.session_id != owner.presence.session().as_str()
            || snapshot.participant_id != owner.member.participant().as_str()
            || snapshot.membership_epoch != owner.member.epoch()
            || owner.connection.state() != BindingState::Active
            || !owner.connection.same_incarnation(policy.pending.binding())
        {
            return Err(StreamControlError::Authority);
        }
        let proof = policy
            .proof
            .get()
            .cloned()
            .ok_or(StreamControlError::NotReady)?;
        Ok(Arc::new(Self {
            prepared,
            owner,
            proof,
            physical: Arc::downgrade(policy),
            incumbent_offer_record: incumbent.origin.offer_record_id().to_owned(),
        }))
    }

    /// The lease enforces the exact committed cut, programme epoch, original
    /// direction and credential. The physical binding is independently revocable.
    fn actual_owner(
        &self,
        policy: &Policy,
        read: &TelephoneProgrammeLease,
    ) -> ControlResult<MediaOwner> {
        if !read.current()
            || !policy.physical_current()
            || policy.principal()?.is_expired_at(chrono::Utc::now())
        {
            return Err(StreamControlError::Authority);
        }
        self.proof.current(self.owner.clone())
    }

    pub(super) fn telephone_packet(
        &self,
        policy: &Policy,
        scope: &MediaScope<'_>,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        if scope.connection != self.owner.connection.connection()
            || scope.session != self.owner.presence.session()
            || scope.conversation != self.owner.member.conversation()
            || !same_credential(scope.principal, &policy.principal()?)
        {
            return Err(StreamControlError::Authority);
        }
        let (read, mut owner) = match scope.purpose {
            MediaPurpose::Publish => {
                let read = self
                    .prepared
                    .admit(None)
                    .map_err(|error| crate::canonical_media::packet_authority_error(error))?;
                if !read.may_publish() {
                    return Err(StreamControlError::Authority);
                }
                let owner = self.actual_owner(policy, &read)?;
                (read, owner)
            }
            MediaPurpose::Receive { source } => {
                let source_entry = policy.base()?.entry(&source.connection)?;
                let read = self
                    .prepared
                    .admit(Some(&source_entry.origin))
                    .map_err(|error| crate::canonical_media::packet_authority_error(error))?;
                if !read.permits_telephone_receive() {
                    return Err(StreamControlError::Authority);
                }
                crate::canonical_media::source_matches(
                    source,
                    &source_entry,
                    read.native_target().ok_or(StreamControlError::Authority)?,
                )?;
                let owner = self.actual_owner(policy, &read)?;
                (read, owner)
            }
            MediaPurpose::Control => return Err(StreamControlError::Authority),
        };
        owner.may_control = false;
        owner.may_route_source = matches!(scope.purpose, MediaPurpose::Receive { .. });
        Ok(Box::new(Packet {
            owner,
            read,
            physical: self.physical.clone(),
        }))
    }

    pub(super) fn native_packet(
        &self,
        policy: &Policy,
        scope: &MediaScope<'_>,
        source: &MediaSource,
        native: &Arc<Connection>,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        let read = self
            .prepared
            .admit(Some(&native.origin))
            .map_err(|error| crate::canonical_media::packet_authority_error(error))?;
        if !read.permits_native_receive() || !read.may_publish() {
            return Err(StreamControlError::Authority);
        }
        policy.source_matches(source)?;
        self.actual_owner(policy, &read)?;
        let native_owner = native.owner(
            read.native_target().ok_or(StreamControlError::Authority)?,
            scope.principal,
            true,
        )?;
        let mut owner = native
            .activation()?
            .ok_or(StreamControlError::NotReady)?
            .current(native_owner)?;
        owner.may_control = false;
        Ok(Box::new(Packet {
            owner,
            read,
            physical: self.physical.clone(),
        }))
    }
}

impl Policy {
    /// Release the original custodian when the same movement projects its
    /// appearance or exits. This control observation authorizes no media.
    pub(crate) fn incumbent_projection_for(
        &self,
        original: &connect_store::NativeOfferLease,
    ) -> Option<tokio_util::sync::CancellationToken> {
        let selected = self.programme.load();
        let programme = selected.as_ref()?;
        let snapshot = programme.preparation().snapshot();
        if self.incumbent_projection.is_cancelled()
            || programme.incumbent_offer_record != original.record_id()
            || self.pending.intent().source.as_str() != original.runtime_connection_id()
            || snapshot.source_connection_id != original.connection_id()
            || snapshot.source_generation != original.generation()
            || self.root.upgrade().is_none_or(|root| !root.handle.is_committed())
            || !self.physical_current()
        {
            return None;
        }
        Some(self.incumbent_projection.clone())
    }
}

struct Packet {
    owner: MediaOwner,
    read: TelephoneProgrammeLease,
    physical: Weak<Policy>,
}
impl MediaAuthorityLease for Packet {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn expires_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        chrono::DateTime::from_timestamp(self.read.expires_at(), 0)
    }
    fn packet_epoch(&self) -> Option<Arc<dyn PacketEpoch>> {
        Some(Arc::new(ProgrammeEpoch {
            grant: self.read.packet_epoch(),
            physical: self.physical.clone(),
        }))
    }
}

struct ProgrammeEpoch {
    grant: connect_store::TelephoneProgrammeEpoch,
    physical: Weak<Policy>,
}
impl PacketEpoch for ProgrammeEpoch {
    fn current(&self) -> bool {
        self.grant.current()
            && self
                .physical
                .upgrade()
                .is_some_and(|policy| policy.physical_current())
    }
}

/// Return a read-only handle to the real original cut; no SQLite or registry
/// polling participates in the fixture's media timeline.
#[cfg(feature = "test-support")]
impl crate::Service {
    pub fn original_sip_cut_observation_for_test(
        &self,
        record: &str,
    ) -> connect_protocol::Result<Arc<dyn TelephoneProgrammeCut>> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        let entries = runtime.replacements.lock().map_err(|_| Error::storage())?;
        let original = entries.get(record).ok_or_else(Error::forbidden)?;
        Ok(Arc::new(OriginalCut(Arc::downgrade(&original.handle))))
    }
}
