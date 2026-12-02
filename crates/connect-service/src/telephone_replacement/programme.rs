//! Programme for the exact confirmed SIP cut while its durable projection settles.
use super::media::Policy;
use crate::canonical_media::Connection;
use connect_protocol::{Error, Result};
use connect_store::{
    EstablishedRtpFormat, TelephoneProgrammeCut, TelephoneProgrammeLease,
    TelephoneProgrammePreparation,
};
use rvoip_core::ids::ConnectionId;
use rvoip_core::{
    orchestrator::participant_control::DeviceReplacementPreparation,
    relationships::BindingState,
    staged_streams::{
        reliable_data::same_credential, ControlResult, MediaActivation, MediaAuthorityLease,
        MediaOwner, MediaPurpose, MediaScope, PacketEpoch, SelectedRtpEdge, SelectedRtpPort,
        StreamControlError,
    },
    stream_lifecycle::ReadyMediaBinding,
    AuthenticatedPrincipal, Transport,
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
    native_audio: BTreeSet<EstablishedRtpFormat>,
}
impl SelectedPeer {
    pub(super) fn request(&self) -> connect_store::TelephoneProgrammePeer<'_> {
        connect_store::TelephoneProgrammePeer {
            origin: &self.origin,
            native_receives: self.native_receives,
            telephone_receives: self.telephone_receives,
            native_audio: self.native_audio.clone(),
        }
    }
}

/// The sealed Core plan records receiver/source edges. Never infer a grant
/// from a shared participant, a registered endpoint or a retained old route.
pub(super) fn selected_peers(
    candidate: &ConnectionId,
    retiring: &ConnectionId,
    edges: &BTreeSet<(ConnectionId, ConnectionId)>,
    selected_ports: &[SelectedRtpEdge],
    entries: &BTreeMap<ConnectionId, Arc<Connection>>,
) -> Result<Vec<SelectedPeer>> {
    let selected_pairs = selected_ports
        .iter()
        .map(|edge| {
            (
                edge.target.connection.clone(),
                edge.source.connection.clone(),
            )
        })
        .collect::<BTreeSet<_>>();
    if &selected_pairs != edges || selected_pairs.len() != selected_ports.len() {
        return Err(Error::forbidden());
    }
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
            let mut native_audio = BTreeSet::new();
            for edge in selected_ports {
                let port = match (&edge.target.connection, &edge.source.connection) {
                    (target, source) if target == peer && source == candidate && native => {
                        &edge.target
                    }
                    (target, source) if target == candidate && source == peer && telephone => {
                        &edge.source
                    }
                    _ => continue,
                };
                native_audio.insert(crate::canonical_media::sip_installed::audio(port)?);
            }
            if native_audio.is_empty() {
                return Err(Error::forbidden());
            }
            Ok(SelectedPeer {
                origin,
                native_receives: native,
                telephone_receives: telephone,
                native_audio,
            })
        })
        .collect()
}

pub(super) struct Programme {
    prepared: Arc<TelephoneProgrammePreparation>,
    publisher: Option<Arc<Packet>>,
    receive: BTreeMap<ConnectionId, Arc<Packet>>,
    send: BTreeMap<ConnectionId, Arc<Packet>>,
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
        publisher: Option<SelectedRtpPort>,
        edges: &[SelectedRtpEdge],
        entries: &BTreeMap<ConnectionId, Arc<Connection>>,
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
        let proof = policy.proof.get().ok_or(StreamControlError::NotReady)?;
        let mut phone = proof.current(owner)?;
        phone.may_control = false;
        let principal = policy.principal()?;
        let stop = policy
            .runtime
            .upgrade()
            .ok_or(StreamControlError::Cancelled)?
            .stop
            .clone();
        let format = EstablishedRtpFormat::new("audio", &snapshot.media.codec)
            .map_err(crate::canonical_media::packet_authority_error)?;
        let check_phone = |port: &SelectedRtpPort| {
            port.transport == Transport::Sip
                && port.connection == *phone.connection.connection()
                && port.binding.connection_generation == snapshot.generation
                && crate::canonical_media::sip_installed::audio(port)
                    .is_ok_and(|audio| audio == format)
        };
        let unary = prepared
            .staged(None)
            .map_err(crate::canonical_media::packet_authority_error)?;
        let publisher = publisher
            .filter(|_| unary.staged_permissions().0)
            .map(|port| {
                if !check_phone(&port) {
                    return Err(StreamControlError::Authority);
                }
                Packet::new(phone.clone(), principal.clone(), port, None, &unary, &stop)
            })
            .transpose()?;
        let mut receive = BTreeMap::new();
        let mut send = BTreeMap::new();
        for edge in edges {
            let into_phone = check_phone(&edge.target);
            let native_port = if into_phone && edge.source.transport != Transport::Sip {
                &edge.source
            } else if check_phone(&edge.source) && edge.target.transport != Transport::Sip {
                &edge.target
            } else {
                return Err(StreamControlError::Authority);
            };
            let native = entries
                .get(&native_port.connection)
                .ok_or(StreamControlError::Authority)?;
            if native_port.binding.connection_generation != native.origin.generation() {
                return Err(StreamControlError::Authority);
            }
            let read = prepared
                .staged(Some(&native.origin))
                .map_err(crate::canonical_media::packet_authority_error)?;
            let (may_publish, native_receives, phone_receives) = read.staged_permissions();
            if (into_phone && !phone_receives)
                || (!into_phone && (!native_receives || !may_publish))
            {
                return Err(StreamControlError::Authority);
            }
            let native_owner = native.owner(
                read.native_target().ok_or(StreamControlError::Authority)?,
                &native.principal,
                !into_phone,
            )?;
            let mut native_owner = native
                .activation()?
                .ok_or(StreamControlError::NotReady)?
                .current(native_owner)?;
            native_owner.may_control = false;
            let (paths, target_owner, target_principal, source_owner) = if into_phone {
                let mut receiver = phone.clone();
                receiver.may_route_source = true;
                (&mut receive, receiver, principal.clone(), native_owner)
            } else {
                (
                    &mut send,
                    native_owner,
                    native.principal.clone(),
                    phone.clone(),
                )
            };
            let route = Packet::new(
                target_owner,
                target_principal,
                edge.target.clone(),
                Some((source_owner.member, edge.source.clone())),
                &read,
                &stop,
            )?;
            if paths
                .insert(native_port.connection.clone(), route)
                .is_some()
            {
                return Err(StreamControlError::Authority);
            }
        }
        Ok(Arc::new(Self {
            prepared,
            publisher,
            receive,
            send,
            incumbent_offer_record: incumbent.origin.offer_record_id().to_owned(),
        }))
    }

    fn packet(&self, scope: &MediaScope<'_>) -> ControlResult<&Arc<Packet>> {
        let route = match scope.purpose {
            MediaPurpose::Publish => self.publisher.as_ref(),
            MediaPurpose::Receive { source }
                if scope.connection.as_str() == self.prepared.snapshot().runtime_connection_id =>
            {
                self.receive.get(&source.connection)
            }
            MediaPurpose::Receive { .. } => self.send.get(scope.connection),
            MediaPurpose::Control => None,
        }
        .ok_or(StreamControlError::Authority)?;
        if !route.matches_scope(scope) || !route.epoch.current() {
            return Err(StreamControlError::Authority);
        }
        Ok(route)
    }

    fn has_credential_edge(&self, edge: &SelectedRtpEdge) -> bool {
        let phone = self.prepared.snapshot().runtime_connection_id.as_str();
        let route = if edge.target.connection.as_str() == phone {
            self.receive.get(&edge.source.connection)
        } else if edge.source.connection.as_str() == phone {
            self.send.get(&edge.target.connection)
        } else {
            None
        };
        route.is_some_and(|packet| {
            packet.epoch.target.connection == edge.target.connection
                && packet
                    .epoch
                    .target
                    .matches(edge.target.transport, &edge.target.binding)
                && packet.epoch.source.as_ref().is_some_and(|source| {
                    source.connection == edge.source.connection
                        && source.matches(edge.source.transport, &edge.source.binding)
                })
        })
    }

    pub(super) fn selected_packet(
        &self,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> ControlResult<Arc<dyn MediaAuthorityLease + Sync>> {
        let packet = self.packet(scope)?;
        if !packet.epoch.target.matches(transport, binding) {
            return Err(StreamControlError::Authority);
        }
        Ok(packet.clone())
    }

    pub(super) fn boxed_packet(
        &self,
        scope: &MediaScope<'_>,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        Ok(Box::new(self.packet(scope)?.as_ref().clone()))
    }
}

fn require_no_programme_credential_overlap(
    cut: Option<&dyn TelephoneProgrammeCut>,
    overlaps: impl FnOnce() -> Result<bool>,
) -> Result<()> {
    if cut.is_some_and(|cut| cut.committed()) && overlaps()? {
        return Err(Error::new(
            "authority-busy",
            "Original SIP programme is still installing its selected RTP routes",
        ));
    }
    Ok(())
}

impl Policy {
    /// Preserve either direction of the physically selected programme while
    /// its original movement installs ordinary grants. The rotating peer owns
    /// the same Store scope that any new programme cut would require.
    pub(crate) fn require_no_programme_credential_overlap(
        &self,
        selected: impl FnOnce() -> Result<Vec<SelectedRtpEdge>>,
    ) -> Result<()> {
        let programme = self.programme.load();
        let Some(programme) = programme.as_ref() else {
            return Ok(());
        };
        let cut = self
            .root
            .upgrade()
            .map(|root| OriginalCut(Arc::downgrade(&root.handle)));
        require_no_programme_credential_overlap(
            cut.as_ref().map(|cut| cut as &dyn TelephoneProgrammeCut),
            || {
                Ok(selected()?
                    .iter()
                    .any(|edge| programme.has_credential_edge(edge)))
            },
        )
    }

    pub(crate) fn selected_programme_packet(
        &self,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> Option<ControlResult<Arc<dyn MediaAuthorityLease + Sync>>> {
        self.programme
            .load()
            .as_ref()
            .map(|routes| routes.selected_packet(scope, transport, binding))
    }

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
            || self
                .root
                .upgrade()
                .is_none_or(|root| !root.handle.is_committed())
            || !self.physical_current()
        {
            return None;
        }
        Some(self.incumbent_projection.clone())
    }
}

#[derive(Clone)]
struct Packet {
    owner: MediaOwner,
    principal: AuthenticatedPrincipal,
    source: Option<rvoip_core::relationships::Membership>,
    epoch: Arc<ProgrammeEpoch>,
    expires: chrono::DateTime<chrono::Utc>,
}

impl Packet {
    fn new(
        owner: MediaOwner,
        principal: AuthenticatedPrincipal,
        target: SelectedRtpPort,
        source: Option<(rvoip_core::relationships::Membership, SelectedRtpPort)>,
        read: &TelephoneProgrammeLease,
        stop: &tokio_util::sync::CancellationToken,
    ) -> ControlResult<Arc<Self>> {
        let (source_member, source_port) = source.unzip();
        Ok(Arc::new(Self {
            owner,
            principal,
            source: source_member,
            epoch: Arc::new(ProgrammeEpoch {
                grant: read.packet_epoch(),
                target,
                source: source_port,
                stop: stop.clone(),
            }),
            expires: chrono::DateTime::from_timestamp(read.expires_at(), 0)
                .ok_or(StreamControlError::Authority)?,
        }))
    }

    fn matches_scope(&self, scope: &MediaScope<'_>) -> bool {
        self.owner.connection.connection() == scope.connection
            && self.owner.member.conversation() == scope.conversation
            && self.owner.presence.session() == scope.session
            && same_credential(scope.principal, &self.principal)
            && match (&self.source, &scope.purpose, &self.epoch.source) {
                (None, MediaPurpose::Publish, None) => true,
                (Some(member), MediaPurpose::Receive { source }, Some(port)) => {
                    port.matches_source(source)
                        && source.conversation == *member.conversation()
                        && source.session == *scope.session
                        && source.participant == *member.participant()
                        && source.membership_epoch == member.epoch()
                }
                _ => false,
            }
    }
}

impl MediaAuthorityLease for Packet {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn expires_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        Some(self.expires)
    }
    fn packet_epoch(&self) -> Option<Arc<dyn PacketEpoch>> {
        Some(self.epoch.clone())
    }
}

struct ProgrammeEpoch {
    grant: connect_store::TelephoneProgrammeEpoch,
    target: SelectedRtpPort,
    source: Option<SelectedRtpPort>,
    stop: tokio_util::sync::CancellationToken,
}

impl PacketEpoch for ProgrammeEpoch {
    fn current(&self) -> bool {
        self.grant.current()
            && !self.stop.is_cancelled()
            && !self.target.is_retired()
            && self
                .source
                .as_ref()
                .is_none_or(|source| !source.is_retired())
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

#[cfg(test)]
mod credential_tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct Cut(AtomicBool);
    impl TelephoneProgrammeCut for Cut {
        fn committed(&self) -> bool {
            self.0.load(Ordering::Acquire)
        }
    }

    #[test]
    fn only_the_published_selected_programme_pair_defers_credential_rotation() {
        let cut = Cut(AtomicBool::new(false));
        require_no_programme_credential_overlap(Some(&cut), || {
            panic!("private preparation must not inspect or defer the original rotation")
        })
        .unwrap();
        cut.0.store(true, Ordering::Release);
        assert_eq!(
            require_no_programme_credential_overlap(Some(&cut), || Ok(true))
                .unwrap_err()
                .code,
            "authority-busy"
        );
        require_no_programme_credential_overlap(Some(&cut), || Ok(false)).unwrap();
        require_no_programme_credential_overlap(None, || {
            panic!("ordinary installed route must not inspect a released programme")
        })
        .unwrap();
    }
}
