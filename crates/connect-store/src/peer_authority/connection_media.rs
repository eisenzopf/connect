//! Reacquire current packet authority without retaining a command's domain grant.
use super::*;
use connect_protocol::connection_control::{OfferIntent, PrepareRequest};
use std::sync::Weak;
mod admission;
mod credential_refresh;
mod established;
pub(crate) use established::handoff_cut::{
    HandoffSeal as NativeInstalledHandoffSeal, OwnerSealFacts,
};
pub(crate) use established::CutRoutes;
pub(crate) use established::{
    attach_credential_keys, attach_physical_bindings, same_origin, EstablishedSipPeer,
};
mod retired_source;
pub use established::{
    EstablishedRtpFootprint, EstablishedRtpFormat, NativeEstablishedMedia,
    NativeEstablishedMediaFacts, NativeEstablishedReplacementPermit, NativeEstablishedRouteRequest,
    NativePrivateConsultationSeal, PublicAudienceClosed,
};
mod webrtc;
pub use credential_refresh::{
    NativeCredentialRefreshApplied, NativeCredentialRefreshAttempt, NativeCredentialRefreshPlan,
    NativeCredentialRefreshTarget,
};
pub use webrtc::PendingOfferActivation;
mod assistant;
pub(crate) use assistant::register_assistant_ready;
pub use assistant::{
    AssistantContextFailure, AssistantProviderApplied, AssistantProviderAttempt,
    AssistantProviderClosed, AssistantProviderContext, AssistantProviderCreated,
    AssistantProviderEnd, AssistantProviderExport, AssistantProviderInitialization,
    AssistantProviderMediaRoute, AssistantProviderRead, AssistantProviderRejected,
    AssistantProviderTiming, AssistantProviderUpdate, AssistantProviderUpdateApplied,
    AssistantProviderUpdateExport, AssistantProviderUpdateRejected, AssistantProviderUpdateStatus,
    NativeAssistantContextRead,
};
mod consultation;
mod consultation_successor;
use consultation_successor::ConsultationPredecessor;
mod consultation_origin;
pub use consultation_origin::ConsultationMediaOrigin;
pub(crate) mod consultation_sip;
use admission::NativeMediaAdmission;
pub(crate) use consultation_sip::{is_phone, moved_telephone_stays};
pub use consultation_sip::{SipAudienceOrigin, SipAudienceRead};
pub use handoff::{NativeSessionOwner, NativeSessionReservation};
mod handoff;
mod handoff_lifetime;
pub(crate) use handoff_lifetime::handed_phone_pair;
mod lifetime_snapshot;
pub use lifetime_snapshot::{NativeConnectionLifetimeSnapshot, NativeConnectionLifetimeStamp};
mod replacement;
pub(crate) use replacement::NativeReplacementPacketFacts;
mod lease_rule;
mod registry;
mod replacement_activation;
mod runtime_successor;
pub use runtime_successor::NativePrivateReplacement;
mod session_offer;
pub(crate) use registry::Registry as SessionOffers;
pub(super) use runtime_successor::SignedSuccessor;
pub(in crate::peer_authority) use session_offer::session_owned;
pub(crate) use session_offer::{
    appearance, connection_participant, held_by, held_connection, held_port_ended, held_port_live,
    held_port_took_part, hidden_preparation,
};
use session_offer::{
    attach_audience_keys, attach_private_key, attach_private_keys, held_occupant, held_slot,
    installed_roster, receiver_revision, require_private_scope, require_signal_scope,
};
pub use session_offer::{
    AnsweredOffer, ControlSlot, PreparedControl, RuntimeCodecTarget, SessionLifetime,
    SessionOfferLease,
};
mod replacement_continuation;
pub(crate) use replacement_activation::ReplacementActivationInput;
pub use replacement_activation::{
    NativeReplacementActivation, NativeReplacementInstallationGuard,
    NativeReplacementInstallationObservation,
};
pub use replacement_continuation::{
    NativeCommittedSuccessorProjection, NativeReplacementPacketProjection,
};
mod video_restore;
pub use video_restore::NativeVideoRestoreRead;
mod roles;
pub(crate) use roles::legacy_connection_counts;
pub use roles::SessionRoleMediaRead;
mod returns;
pub use consultation::{NativeConsultationRead, NativeConsultationSelection};
pub use handoff::{NativeHandoffRead, NativeHandoffSelection};
pub use replacement::{
    NativeReplacementPreparationRead, NativeReplacementSelection, NativeReplacementSourceOrigin,
    NativeReplacementSourceRead,
};
pub use returns::{NativeReturnRead, NativeReturnSelection};
mod capabilities;
mod flow_facts;
pub use flow_facts::{NativeConnectionFlowFact, NativeConnectionFlowObservation};
mod candidate;
pub use candidate::RuntimeCandidate;
mod data_reads;
mod data_writes;
mod reconciliation;
mod session_codecs;
mod snapshot;
pub use data_reads::NativeDataRead;
pub use data_writes::NativeDataWriter;
pub use reconciliation::NativeReconciliationRead;
pub use session_codecs::NativeSessionCodecRead;

/// Store-issued immutable origin, not a grant. No command/SQL/domain grant is
/// retained here; each future use must acquire and resolve current authority.
#[derive(Clone)]
pub struct NativeMediaOrigin {
    attempt: NativeMediaAdmission,
    owner: Weak<InstallationOwnership>,
    binding: PeerAuthorityRequest,
    intent: OfferIntent,
    endpoint_id: String,
    participant_id: String,
    membership_epoch: u64,
    generation: u64,
    runtime_connection_id: String,
    public_key: Vec<u8>,
    expires_at: i64,
    credential_epoch: u64,
    // Present only in an internal established RTP seal derived from an exact
    // reserved refresh. Public successor origins still require Applied.
    rtp_credential_projection: Option<Arc<credential_refresh::RtpCredentialProjection>>,
    // Shared physical origin identity. Replacing the credential gives it a fresh token.
    metadata: snapshot::MetadataToken,
    snapshot_hints: Arc<[AuthorityScope]>,
}
fn native_snapshot_hints(
    conversation: &str,
    identity: &str,
    connection: &str,
) -> Result<Arc<[AuthorityScope]>> {
    Ok(vec![
        AuthorityScope::identity(identity, AuthorityMode::Read)?,
        AuthorityScope::conversation(conversation, AuthorityMode::Read)?,
        AuthorityScope::connection(connection, AuthorityMode::Read)?,
    ]
    .into())
}
impl NativeMediaOrigin {
    pub(crate) fn is_same_rtp_incarnation(&self, original: &Self) -> bool {
        Arc::ptr_eq(&self.metadata, &original.metadata)
            || self
                .rtp_credential_projection
                .as_ref()
                .is_some_and(|projection| {
                    Arc::ptr_eq(&projection.predecessor().metadata, &original.metadata)
                })
    }

    pub(crate) fn require_runtime(&self, store: &Store) -> Result<()> {
        current_owner(store, self).map(|_| ())
    }
    pub(crate) fn require_checked_runtime(
        &self,
        store: &Store,
        checked: &crate::installation_ownership::CheckedRuntimeOwner<'_>,
    ) -> Result<()> {
        let owner = checked.owner(store)?;
        if !self.session_offer_current()
            || crate::runtime_membership::topology::withdrawn(
                owner,
                self.connection_id(),
                self.generation(),
            )?
            || self.runtime_successor_current() == Some(false)
            || !self
                .owner
                .upgrade()
                .is_some_and(|old| Arc::ptr_eq(&old, owner))
            || crate::now() >= self.expires_at
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    pub(super) fn bound_endpoint(&self) -> &str {
        &self.endpoint_id
    }
    pub fn credential_epoch(&self) -> u64 {
        self.credential_epoch
    }
    pub fn offer_record_id(&self) -> &str {
        self.attempt.record_id()
    }
    pub fn connection_id(&self) -> &str {
        &self.intent.connection_id
    }
    pub fn runtime_connection_id(&self) -> &str {
        &self.runtime_connection_id
    }
    pub fn conversation_id(&self) -> &str {
        &self.intent.conversation_id
    }
    pub fn session_id(&self) -> &str {
        &self.intent.session_id
    }
    pub fn participant_id(&self) -> &str {
        &self.participant_id
    }
    pub fn membership_epoch(&self) -> u64 {
        self.membership_epoch
    }
    pub fn generation(&self) -> u64 {
        self.generation
    }
}
impl std::fmt::Debug for NativeMediaOrigin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeMediaOrigin(redacted)")
    }
}
/// Keep this actual owned fence through the bounded engine operation/delivery.
/// The views themselves are facts; copying them does not copy current authority.
#[derive(Clone)]
pub struct NativeMediaRead {
    target: PeerConnectionProjection,
    source: Option<PeerConnectionProjection>,
    _scopes: Arc<AuthorityGuardSet>,
    owner: Arc<InstallationOwnership>,
    expires_at: i64,
    may_subscribe: bool,
    _live: Option<crate::media_authorization::CustodyLease>,
    _source_live: Option<crate::media_authorization::CustodyLease>,
    established: Option<Arc<established::Seal>>,
}
impl NativeMediaRead {
    /// Captured at original admission; queued IO must never borrow a newer stamp.
    pub fn snapshot_stamp(&self) -> Option<NativeMediaSnapshotStamp> {
        self._live
            .as_ref()
            .map(|lease| NativeMediaSnapshotStamp(lease.stamp()))
    }
    /// Queue metadata, not an IO grant; it owns no authority fences.
    pub fn packet_epoch(&self) -> Option<NativeMediaSnapshotEpoch> {
        self._live.as_ref().map(|lease| NativeMediaSnapshotEpoch {
            route: lease.packet_epoch(),
            sessions: [
                self.target.session_lifetime.clone(),
                self.source
                    .as_ref()
                    .map(|s| s.session_lifetime.clone())
                    .unwrap_or_default(),
            ],
            source_may_publish: connect_protocol::session_control::role_permits_rtp_source(
                &self.source().unwrap_or(self.target()).presence_role,
            ),
            source: self._source_live.as_ref().map(|lease| lease.packet_epoch()),
        })
    }
    /// Epoch for silence the server itself sends to a connection that is only
    /// being prepared for a handoff. Refused for every other read.
    pub fn handoff_silence_epoch(&self) -> Result<HandoffSilenceEpoch> {
        if !self.target.handoff_preparation || self.source.is_some() {
            return Err(Error::forbidden());
        }
        let route = self._live.as_ref().ok_or_else(Error::forbidden)?;
        Ok(HandoffSilenceEpoch {
            route: route.packet_epoch(),
            session: self.target.session_lifetime.clone(),
        })
    }
    /// Bind this published pair to the exact original source admission. All
    /// comparisons are immutable facts/atomic currentness; no SQL or OS calls.
    pub fn bound_to_original_source(
        self,
        original: &NativeMediaRead,
        source: &NativeMediaOrigin,
    ) -> Result<Self> {
        self.bound_to_original_source_with(original, source, None)
    }
    fn bound_to_original_source_with(
        mut self,
        original: &NativeMediaRead,
        source: &NativeMediaOrigin,
        previous: Option<&NativeMediaSnapshot>,
    ) -> Result<Self> {
        if !self._scopes.covers_original_interval(&original._scopes) {
            // A queued source can retain a broader interval than new source
            // packets. Use only the same earlier, independently current pair.
            self = previous.ok_or_else(Error::forbidden)?.admit()?;
            if !self._scopes.covers_original_interval(&original._scopes) {
                return Err(Error::forbidden());
            }
        }
        let view = &original.target;
        // Retained source publication is unary; recipient delivery selects a
        // source projection. Both must name this same original source exactly.
        let selected = self.source.as_ref().unwrap_or(&self.target);
        if !self.current()
            || !original.current()
            || !Arc::ptr_eq(&self.owner, &original.owner)
            || !source
                .owner
                .upgrade()
                .is_some_and(|owner| Arc::ptr_eq(&owner, &self.owner))
            || original._source_live.is_some()
            || view.runtime_connection_id != source.runtime_connection_id
            || view.connection.connection_id != source.intent.connection_id
            || view.connection.conversation_id != source.intent.conversation_id
            || view.connection.session_id != source.intent.session_id
            || view.connection.participant_id != source.participant_id
            || view.connection.membership_epoch != source.membership_epoch
            || view.connection.generation != source.generation
            || view.connection.endpoint_id != source.endpoint_id
            || view.device_id != source.binding.device.id
            || selected.runtime_connection_id != view.runtime_connection_id
            || selected.connection.connection_id != view.connection.connection_id
            || selected.connection.conversation_id != view.connection.conversation_id
            || selected.connection.session_id != view.connection.session_id
            || selected.connection.participant_id != view.connection.participant_id
            || selected.connection.membership_epoch != view.connection.membership_epoch
            || selected.connection.generation != view.connection.generation
            || selected.connection.endpoint_id != view.connection.endpoint_id
            || selected.device_id != view.device_id
        {
            return Err(Error::forbidden());
        }
        // The ordinary fallback may bind only original live IO. It may never
        // manufacture an atomic epoch for a legacy/re-derived source grant.
        self._source_live = Some(
            original
                ._live
                .as_ref()
                .ok_or_else(Error::forbidden)?
                .clone(),
        );
        self.expires_at = self
            .expires_at
            .min(original.expires_at)
            .min(source.expires_at);
        if !self.current() {
            return Err(Error::forbidden());
        }
        Ok(self)
    }
    pub(crate) fn interval(&self) -> &Arc<AuthorityGuardSet> {
        &self._scopes
    }
    pub fn expires_at(&self) -> i64 {
        self.expires_at
    }
    pub fn target(&self) -> &PeerConnectionProjection {
        &self.target
    }
    pub fn source(&self) -> Option<&PeerConnectionProjection> {
        self.source.as_ref()
    }
    pub fn current(&self) -> bool {
        self.current_with(SessionLifetime::current)
    }
    fn current_with(&self, live: fn(&SessionLifetime) -> bool) -> bool {
        live(&self.target.session_lifetime)
            && self
                .source
                .as_ref()
                .is_none_or(|view| live(&view.session_lifetime))
            && self.owner.current()
            && crate::now() < self.expires_at
            && self
                ._live
                .as_ref()
                .is_none_or(crate::media_authorization::CustodyLease::current)
            && self
                ._source_live
                .as_ref()
                .is_none_or(crate::media_authorization::CustodyLease::current)
    }
    /// Separate current named permission; Connection creation alone never
    /// authorizes receipt of another publisher's selected media.
    pub fn permits_subscriptions(&self) -> bool {
        self.current() && self.may_subscribe
    }
}
/// Immutable live authorization publication. Construction/refresh is trusted
/// backend work; media admission performs no SQL or file admission.
#[derive(Clone)]
pub struct NativeMediaSnapshot {
    handle: crate::media_authorization::Handle<NativeMediaRead>,
}
#[derive(Clone)]
pub struct NativeMediaSnapshotEpoch {
    sessions: [SessionLifetime; 2],
    route: crate::media_authorization::Epoch,
    source: Option<crate::media_authorization::Epoch>,
    source_may_publish: bool,
}
/// The receiver of the server's own silence publishes nothing, so this epoch
/// asks nothing of its role: a handoff can prepare a person who is still an
/// observer. It cannot stand in for `NativeMediaSnapshotEpoch`, which guards
/// media from a person, phone or assistant. Any new publication of the route
/// ends it, as does the end of the connection or Session.
#[derive(Clone)]
pub struct HandoffSilenceEpoch {
    session: SessionLifetime,
    route: crate::media_authorization::Epoch,
}
impl HandoffSilenceEpoch {
    pub fn current(&self) -> bool {
        self.route.current() && self.session.current()
    }
}
impl NativeMediaSnapshotEpoch {
    pub fn current(&self) -> bool {
        self.source_may_publish
            && self.route.current()
            && self.sessions.iter().all(SessionLifetime::current)
            && self.source.as_ref().is_none_or(|epoch| epoch.current())
    }
    /// Ended for good. A route that is neither current nor terminal is paused
    /// while a change of its Session is saved, and may return unchanged.
    pub fn is_terminal(&self) -> bool {
        !self.source_may_publish
            || self.route.is_terminal()
            || self.sessions.iter().any(SessionLifetime::terminal)
            || self
                .source
                .as_ref()
                .is_some_and(|epoch| epoch.is_terminal())
    }
    #[cfg(test)]
    pub(crate) fn sample_at_for_test(
        &self,
        sampled: std::time::Instant,
    ) -> (
        crate::media_authorization::EpochSample,
        Option<crate::media_authorization::EpochSample>,
    ) {
        (
            self.route.sample_at_for_test(sampled),
            self.source
                .as_ref()
                .map(|epoch| epoch.sample_at_for_test(sampled)),
        )
    }
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct NativeMediaSnapshotStamp(crate::media_authorization::Stamp);
impl NativeMediaSnapshot {
    /// The next publication, refusal or revocation of this one route. Listen
    /// before reading, or a change in between is missed.
    pub fn changes(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        self.handle.changes()
    }
    pub fn admit(&self) -> Result<NativeMediaRead> {
        self.materialize(self.handle.admit()?)
    }
    pub fn admit_original(&self, stamp: NativeMediaSnapshotStamp) -> Result<NativeMediaRead> {
        self.materialize(self.handle.admit_original(stamp.0)?)
    }
    /// Read the fresh ordinary publication, or the exact retained proof during
    /// enrollment. A queued source can keep its original scoped custody if the
    /// ordinary reader has a narrower footprint. Neither old proof is renewed.
    pub fn admit_after_replacement(
        &self,
        previous: &Self,
        original: Option<(&NativeMediaRead, &NativeMediaOrigin)>,
    ) -> Result<NativeMediaRead> {
        let (read, fallback) = match self.admit() {
            Ok(read) => (read, Some(previous)),
            Err(error)
                if error.code == "authority-busy"
                    && self.handle.waiting_for_first_publication() =>
            {
                (previous.admit()?, None)
            }
            Err(error) => return Err(error),
        };
        if let Some((source, origin)) = original {
            read.bound_to_original_source_with(source, origin, fallback)
        } else {
            Ok(read)
        }
    }
    fn materialize(
        &self,
        lease: crate::media_authorization::Lease<NativeMediaRead>,
    ) -> Result<NativeMediaRead> {
        let mut read = lease.facts().clone();
        read._live = Some(lease.into_custody());
        if !read.current() {
            return Err(Error::forbidden());
        }
        Ok(read)
    }
}
impl crate::media_authorization::SnapshotFacts for NativeMediaRead {
    fn watch(&self, watch: &mut crate::media_authorization::Watch) {
        self.target.session_lifetime.watch(watch);
        if let Some(source) = &self.source {
            source.session_lifetime.watch(watch);
        }
    }
    fn current(&self) -> bool {
        // Refresh factories may not recursively retain an older live publication.
        self._live.is_none() && self._source_live.is_none() && NativeMediaRead::current(self)
    }

    fn diagnostic_route(&self) -> Option<(&str, Option<&str>)> {
        Some((
            self.target.connection.connection_id.as_str(),
            self.source
                .as_ref()
                .map(|source| source.connection.connection_id.as_str()),
        ))
    }
}
impl Store {
    /// Trusted backend factory; callers capture only Weak<Store> and immutable
    /// origins/continuation identities, never the runtime's OwnedWatcher.
    pub fn register_native_media_snapshot(
        &self,
        refresh: impl Fn() -> Result<NativeMediaRead> + Send + Sync + 'static,
    ) -> Result<NativeMediaSnapshot> {
        self.register_native_media_snapshot_hints(&[], refresh, false, false)
    }
    pub fn register_native_media_snapshot_for(
        &self,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        refresh: impl Fn() -> Result<NativeMediaRead> + Send + Sync + 'static,
    ) -> Result<NativeMediaSnapshot> {
        let mut hints = target.snapshot_hints.to_vec();
        if let Some(source) = source {
            hints.extend(source.snapshot_hints.iter().cloned());
        }
        self.register_native_media_snapshot_hints(&hints, refresh, false, false)
    }
    /// Immediate route-miss enrollment only. It schedules guarded refresh on
    /// the owned worker and never calls the factory or waits for its registry.
    pub fn try_register_native_media_snapshot_for(
        &self,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        refresh: impl Fn() -> Result<NativeMediaRead> + Send + Sync + 'static,
    ) -> Result<NativeMediaSnapshot> {
        let mut hints = target.snapshot_hints.to_vec();
        if let Some(source) = source {
            hints.extend(source.snapshot_hints.iter().cloned());
        }
        self.register_native_media_snapshot_hints(&hints, refresh, true, false)
    }
    /// Trusted backend cold descriptor only: no factory or denial is evaluated
    /// until exact-handle activation. This is not permission or readiness.
    pub fn try_register_dormant_native_media_snapshot_for(
        &self,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        refresh: impl Fn() -> Result<NativeMediaRead> + Send + Sync + 'static,
    ) -> Result<NativeMediaSnapshot> {
        let mut hints = target.snapshot_hints.to_vec();
        if let Some(source) = source {
            hints.extend(source.snapshot_hints.iter().cloned());
        }
        self.register_native_media_snapshot_hints(&hints, refresh, true, true)
    }
    /// Off-media job activation only, for this Store's exact dormant handle.
    /// The factory remains responsible for the actual current Core/Store phase.
    /// No IO lease, renewed stamp, positive projection, or success is returned.
    pub fn try_activate_dormant_native_media_snapshot(
        &self,
        snapshot: &NativeMediaSnapshot,
    ) -> Result<()> {
        self.media_authorization_registry()
            .try_activate_dormant(&snapshot.handle)
    }
    /// Bounded control-plane preparation of this Store's exact registration.
    /// Runs its existing current-authority factory once off media; no retry,
    /// retained lease, IO permission or queued-packet epoch renewal is returned.
    pub fn try_prepare_native_media_snapshot(&self, snapshot: &NativeMediaSnapshot) -> Result<()> {
        self.media_authorization_registry()
            .try_prepare_current(&snapshot.handle)
    }

    /// Control-only half of a make-before-break publication. A fresh ordinary
    /// registration owns every future admission once it has published.
    pub fn try_stop_native_media_snapshot_refresh(
        &self,
        original: &NativeMediaSnapshot,
    ) -> Result<()> {
        self.media_authorization_registry()
            .try_stop_refresh(&original.handle)
    }

    fn register_native_media_snapshot_hints(
        &self,
        hints: &[AuthorityScope],
        refresh: impl Fn() -> Result<NativeMediaRead> + Send + Sync + 'static,
        immediate: bool,
        dormant: bool,
    ) -> Result<NativeMediaSnapshot> {
        let manager = Arc::downgrade(&self.authority);
        let prepare = move || {
            let read = refresh()?;
            if read._live.is_some()
                || read._source_live.is_some()
                || !read.current()
                || !manager
                    .upgrade()
                    .is_some_and(|manager| manager.owns(&read._scopes))
            {
                return Err(Error::forbidden());
            }
            let now = std::time::Instant::now();
            let expires = chrono::DateTime::from_timestamp(read.expires_at, 0)
                .ok_or_else(Error::forbidden)?;
            let remaining = (expires - chrono::Utc::now())
                .to_std()
                .map_err(|_| Error::forbidden())?;
            let until = now.checked_add(remaining).ok_or_else(Error::forbidden)?;
            let guards = read._scopes.clone();
            crate::media_authorization::Prepared::new(Arc::new(read), guards, until)
        };
        let registry = self.media_authorization_registry();
        let handle = if dormant {
            registry.try_register_dormant_with_hints(hints, prepare)
        } else if immediate {
            registry.try_register_with_hints(hints, prepare)
        } else {
            registry.register_with_hints(hints, prepare)
        }?;
        Ok(NativeMediaSnapshot { handle })
    }
}

/// Named-signal metadata and current readers. This cannot be used as an RTP
/// publication/subscription grant or converted into NativeMediaRead.
pub struct NativeSignalRead(NativeMediaRead);
impl NativeSignalRead {
    pub fn target(&self) -> &PeerConnectionProjection {
        self.0.target()
    }
    pub fn source(&self) -> Option<&PeerConnectionProjection> {
        self.0.source()
    }
    pub fn current(&self) -> bool {
        self.0.current_with(SessionLifetime::signal_current)
    }
    pub(crate) fn interval(&self) -> &Arc<AuthorityGuardSet> {
        self.0.interval()
    }
}
#[derive(Clone, Copy)]
enum ReadPurpose {
    Media,
    InstalledPrivateMedia,
    Signal,
    Presence,
}
fn subscription_actor(c: &Connection, target: &NativeMediaOrigin) -> Result<crate::Actor> {
    if let Some(active) = target.session_active() {
        if !active.current() {
            return Err(Error::forbidden());
        }
        return Ok(active.actor().clone());
    }
    let credential = target
        .binding
        .credentials
        .last()
        .ok_or_else(Error::forbidden)?;
    crate::identity::actor_from_connection(c, credential)
}
fn subscription_permission(c: &Connection, target: &NativeMediaOrigin) -> Result<bool> {
    Ok(subscription_actor(c, target)?.permits("stream.subscribe"))
}
fn current_owner(store: &Store, origin: &NativeMediaOrigin) -> Result<Arc<InstallationOwnership>> {
    let owner = store.require_runtime_owner()?;
    check_original_runtime(origin, &owner)?;
    Ok(owner)
}
fn check_original_runtime(
    origin: &NativeMediaOrigin,
    owner: &Arc<InstallationOwnership>,
) -> Result<()> {
    if !origin.session_offer_current() {
        return Err(Error::forbidden());
    }
    check_installation(origin, owner)
}

fn signal_owner(store: &Store, origin: &NativeMediaOrigin) -> Result<Arc<InstallationOwnership>> {
    if !matches!(origin.attempt, NativeMediaAdmission::Session(_)) {
        return current_owner(store, origin);
    }
    let owner = store.require_runtime_owner()?;
    if origin.rtp_credential_projection.is_some() || origin.session_offer_custody() != Some(true) {
        return Err(Error::forbidden());
    }
    check_installation(origin, &owner)?;
    Ok(owner)
}

fn check_installation(
    origin: &NativeMediaOrigin,
    owner: &Arc<InstallationOwnership>,
) -> Result<()> {
    if origin.runtime_successor_current() == Some(false)
        || crate::runtime_membership::topology::withdrawn(
            owner,
            origin.connection_id(),
            origin.generation(),
        )?
        || !origin
            .owner
            .upgrade()
            .is_some_and(|o| Arc::ptr_eq(owner, &o))
        || !owner.current()
        || crate::now() >= origin.expires_at
    {
        return Err(Error::forbidden());
    }
    Ok(())
}
fn facts(
    store: &Store,
    c: &Connection,
    origin: &NativeMediaOrigin,
) -> Result<(PeerConnectionProjection, Vec<AuthorityScope>, i64)> {
    facts_for(store, c, origin, ReadPurpose::Media)
}
fn native_view_error(name: &str, mut error: Error) -> Error {
    error.message = format!("Native media {name}: {}", error.message);
    error
}
fn facts_for(
    store: &Store,
    c: &Connection,
    origin: &NativeMediaOrigin,
    purpose: ReadPurpose,
) -> Result<(PeerConnectionProjection, Vec<AuthorityScope>, i64)> {
    facts_for_with_runtime(store, c, origin, purpose, None)
}
fn facts_for_with_runtime(
    store: &Store,
    c: &Connection,
    origin: &NativeMediaOrigin,
    purpose: ReadPurpose,
    writer_owner: Option<&Arc<InstallationOwnership>>,
) -> Result<(PeerConnectionProjection, Vec<AuthorityScope>, i64)> {
    let (projection, mut scopes, expiry) =
        facts_for_without_connection_dependency_in(store, c, origin, purpose, None, writer_owner)?;
    scopes.push(AuthorityScope::connection(
        origin.connection_id(),
        AuthorityMode::Read,
    )?);
    Ok((projection, AuthorityScope::merged(&scopes)?, expiry))
}
fn facts_for_without_connection_dependency(
    store: &Store,
    c: &Connection,
    origin: &NativeMediaOrigin,
    purpose: ReadPurpose,
) -> Result<(PeerConnectionProjection, Vec<AuthorityScope>, i64)> {
    facts_for_without_connection_dependency_in(store, c, origin, purpose, None, None)
}
fn facts_for_handoff_cut(
    store: &Store,
    c: &Connection,
    origin: &NativeMediaOrigin,
    attempt: &crate::NativeHandoffAdmission,
) -> Result<(PeerConnectionProjection, Vec<AuthorityScope>, i64)> {
    attempt.require_unpublished(store, c)?;
    let (view, mut scopes, until) = facts_for_without_connection_dependency_in(
        store,
        c,
        origin,
        ReadPurpose::Media,
        Some(attempt.record_id()),
        None,
    )?;
    scopes.push(AuthorityScope::connection(
        origin.connection_id(),
        AuthorityMode::Read,
    )?);
    Ok((
        view,
        AuthorityScope::merged(&scopes)?,
        until.min(attempt.expires_at()),
    ))
}
fn facts_for_without_connection_dependency_in(
    store: &Store,
    c: &Connection,
    origin: &NativeMediaOrigin,
    purpose: ReadPurpose,
    own_unpublished_handoff: Option<&str>,
    writer_owner: Option<&Arc<InstallationOwnership>>,
) -> Result<(PeerConnectionProjection, Vec<AuthorityScope>, i64)> {
    match writer_owner {
        Some(owner) => check_original_runtime(origin, owner),
        None => current_owner(store, origin).map(|_| ()),
    }
    .map_err(|e| native_view_error("owner", e))?;
    // Runtime successors expose an active Session only after committed
    // publication. They have no original mutable offer lifetime to consult.
    if let Some(active) = origin.session_active() {
        crate::authority_facts::used_process_state();
        if !origin.credential_matches() {
            return Err(Error::forbidden());
        }
        // The handoff may read its own ports again after a busy switch. Its
        // caller has checked that exact attempt. No other may be unfinished.
        if let Some(own) = own_unpublished_handoff {
            handoff_lifetime::require_no_other(store, c, origin, Some(own))?;
        }
        return match purpose {
            ReadPurpose::Media | ReadPurpose::InstalledPrivateMedia => active.facts(),
            ReadPurpose::Signal | ReadPurpose::Presence => active.presence_facts(),
        };
    }
    if origin.rtp_credential_projection.is_some() {
        crate::authority_facts::used_process_state();
    }
    resolve_facts(store, c, origin, purpose, own_unpublished_handoff)
}
/// Everything here follows from committed rows, the immutable origin and the
/// current second. Checks on process state belong in the caller above.
fn resolve_facts(
    store: &Store,
    c: &Connection,
    origin: &NativeMediaOrigin,
    purpose: ReadPurpose,
    own_unpublished_handoff: Option<&str>,
) -> Result<(PeerConnectionProjection, Vec<AuthorityScope>, i64)> {
    credential_refresh::require_epoch(store, c, origin)
        .map_err(|e| native_view_error("credential epoch", e))?;
    let handoff_use = match purpose {
        ReadPurpose::Presence => handoff_lifetime::Use::Presence,
        _ => handoff_lifetime::Use::Programme,
    };
    if let Some(life) =
        handoff_lifetime::current_except(store, c, origin, own_unpublished_handoff, handoff_use)?
    {
        let (mut view, mut scopes, expiry) = match purpose {
            ReadPurpose::Media | ReadPurpose::InstalledPrivateMedia => {
                returns::handoff_facts(store, c, origin)?
            }
            ReadPurpose::Signal | ReadPurpose::Presence => returns::signal_facts(store, c, origin)?,
        };
        if let Some(role) = life.role {
            view.session_lifetime = view.session_lifetime.given(&role);
            view.presence_role = role;
        }
        scopes.extend(life.scopes);
        return Ok((
            view,
            AuthorityScope::merged(&scopes)?,
            expiry.min(life.expires_at),
        ));
    }
    if matches!(
        purpose,
        ReadPurpose::Media | ReadPurpose::InstalledPrivateMedia
    ) && replacement_activation::pending_current(store, c, origin)?
    {
        return Err(Error::new(
            "authority-busy",
            "Exact replacement activation is awaiting durable projection",
        ));
    }
    let attempt_expiry = origin
        .attempt
        .current(c, store)
        .map_err(|e| native_view_error("admission", e))?;
    let (meta, key, mut scopes, mut expires_at) =
        checked(store, c, &origin.binding).map_err(|e| native_view_error("peer binding", e))?;
    let private_purpose = match purpose {
        ReadPurpose::Media => crate::connection_control::private_consultation::Purpose::Media,
        ReadPurpose::InstalledPrivateMedia => {
            crate::connection_control::private_consultation::Purpose::InstalledMedia
        }
        ReadPurpose::Signal => crate::connection_control::private_consultation::Purpose::Signal,
        ReadPurpose::Presence => crate::connection_control::private_consultation::Purpose::Presence,
    };
    let context = crate::connection_control::private_consultation::current_for(
        store,
        c,
        &origin.intent,
        Some(&origin.endpoint_id),
        private_purpose,
    )
    .map_err(|e| native_view_error("private invitation context", e))?;
    let context = match context {
        Some(context) => Some(context),
        None => crate::connection_control::private_consultation::for_connection(
            store,
            c,
            origin.connection_id(),
            private_purpose,
        )
        .map_err(|e| native_view_error("private floor context", e))?,
    };
    if let Some(context) = context {
        expires_at = expires_at.min(context.expires_at);
        scopes.extend(context.scopes);
    }
    if key.public_key != origin.public_key {
        return Err(Error::forbidden());
    }
    if matches!(purpose, ReadPurpose::Signal | ReadPurpose::Presence) {
        crate::audience::require_original(
            c,
            &meta.actor,
            &origin.intent.conversation_id,
            connect_protocol::membership::ContentKind::Session,
            &origin.intent.session_id,
        )?;
    }
    if matches!(
        purpose,
        ReadPurpose::Media | ReadPurpose::InstalledPrivateMedia
    ) {
        meta.actor.require("connection.offer")?;
        let recipients =
            crate::connection_control::intent_resources(c, &meta.actor, &origin.intent)
                .map_err(|e| native_view_error("resources", e))?;
        if recipients
            .iter()
            .any(|id| !meta.actor.permits_recipient(id))
        {
            return Err(Error::forbidden());
        }
    }
    scopes.extend(crate::authority_admission::conversation_scopes(
        c,
        &origin.intent.conversation_id,
        AuthorityMode::Read,
    )?);
    let projection = super::connection_projection::current_projection(
        c,
        &meta.actor,
        &origin.intent,
        &origin.endpoint_id,
        &origin.binding.device.id,
        store.runtime_epoch(),
        false,
    )
    .map_err(|e| native_view_error("projection", e))?;
    if projection.runtime_connection_id != origin.runtime_connection_id
        || projection.connection.participant_id != origin.participant_id
        || projection.connection.membership_epoch != origin.membership_epoch
        || projection.connection.generation != origin.generation
    {
        return Err(Error::forbidden());
    }
    Ok((
        projection,
        scopes,
        expires_at
            .min(origin.expires_at)
            .min(attempt_expiry.unwrap_or(i64::MAX)),
    ))
}
pub(crate) fn views(
    store: &Store,
    c: &Connection,
    target: &NativeMediaOrigin,
    source: Option<&NativeMediaOrigin>,
) -> Result<(
    PeerConnectionProjection,
    Option<PeerConnectionProjection>,
    Vec<AuthorityScope>,
    i64,
)> {
    views_for(store, c, target, source, ReadPurpose::Media)
}
fn views_for(
    store: &Store,
    c: &Connection,
    target: &NativeMediaOrigin,
    source: Option<&NativeMediaOrigin>,
    purpose: ReadPurpose,
) -> Result<(
    PeerConnectionProjection,
    Option<PeerConnectionProjection>,
    Vec<AuthorityScope>,
    i64,
)> {
    views_for_with_runtime(store, c, target, source, purpose, None)
}
fn views_for_with_runtime(
    store: &Store,
    c: &Connection,
    target: &NativeMediaOrigin,
    source: Option<&NativeMediaOrigin>,
    purpose: ReadPurpose,
    writer_owner: Option<&Arc<InstallationOwnership>>,
) -> Result<(
    PeerConnectionProjection,
    Option<PeerConnectionProjection>,
    Vec<AuthorityScope>,
    i64,
)> {
    let (view, mut scopes, mut expires) =
        facts_for_with_runtime(store, c, target, purpose, writer_owner)?;
    let source = if let Some(source) = source {
        if target.intent.conversation_id != source.intent.conversation_id
            || target.intent.session_id != source.intent.session_id
        {
            return Err(Error::forbidden());
        }
        let (source_view, source_scopes, source_expiry) =
            facts_for_with_runtime(store, c, source, purpose, writer_owner)?;
        // Only a private seal reads for this purpose, never an ordinary reader.
        if matches!(purpose, ReadPurpose::InstalledPrivateMedia) {
            require_installed_pair(store, c, target, source, &view, &source_view)?;
        } else {
            require_current_pair(store, c, target, source, &view, &source_view)?;
        }
        scopes.extend(source_scopes);
        expires = expires.min(source_expiry);
        Some(source_view)
    } else {
        None
    };
    Ok((view, source, AuthorityScope::merged(&scopes)?, expires))
}
/// An ordinary read. A prospective credential grants none until Core selects it.
fn require_current_pair(
    store: &Store,
    c: &Connection,
    target: &NativeMediaOrigin,
    source: &NativeMediaOrigin,
    view: &PeerConnectionProjection,
    source_view: &PeerConnectionProjection,
) -> Result<()> {
    if target.session_active().is_some()
        && source.session_active().is_some()
        && (target.rtp_credential_projection.is_some()
            || source.rtp_credential_projection.is_some())
    {
        return Err(Error::forbidden());
    }
    require_installed_pair(store, c, target, source, view, source_view)
}
/// A sealed route may also hold the exact credential that its own rotation
/// staged, as an ordinary Session route does in `Capture::session`.
/// `credential_matches` ends that right with a failed or later rotation.
fn require_installed_pair(
    store: &Store,
    c: &Connection,
    target: &NativeMediaOrigin,
    source: &NativeMediaOrigin,
    view: &PeerConnectionProjection,
    source_view: &PeerConnectionProjection,
) -> Result<()> {
    if let (Some(to), Some(from)) = (target.session_active(), source.session_active()) {
        if !to.current()
            || !from.current()
            || !target.credential_matches()
            || !source.credential_matches()
            || view.handoff_preparation
            || source_view.handoff_preparation
        {
            return Err(Error::forbidden());
        }
        let owner = target.owner.upgrade().ok_or_else(Error::forbidden)?;
        require_private_scope(&owner, target, source)?;
        return require_pair_recipient_ceilings(to.actor(), from.actor(), view, source_view);
    }
    require_current_pair_domain(store, c, target, source, view, source_view)?;
    let target_actor = crate::identity::actor_from_connection(
        c,
        target
            .binding
            .credentials
            .last()
            .ok_or_else(Error::forbidden)?,
    )?;
    let source_actor = crate::identity::actor_from_connection(
        c,
        source
            .binding
            .credentials
            .last()
            .ok_or_else(Error::forbidden)?,
    )?;
    require_pair_recipient_ceilings(&target_actor, &source_actor, view, source_view)
}
// Current pair provenance remains independently checked for every ordered pair,
// even when one invocation already decoded its current credential actors.
fn require_current_pair_domain(
    store: &Store,
    c: &Connection,
    target: &NativeMediaOrigin,
    source: &NativeMediaOrigin,
    view: &PeerConnectionProjection,
    source_view: &PeerConnectionProjection,
) -> Result<()> {
    let target_handoff = handoff_lifetime::current(store, c, target)?;
    let source_handoff = handoff_lifetime::current(store, c, source)?;
    if target_handoff.is_some() || source_handoff.is_some() {
        match (&target_handoff, &source_handoff) {
            (Some(t), Some(s))
                if t.record == s.record
                    && t.pairs.contains(&(
                        target.connection_id().into(),
                        source.connection_id().into(),
                    )) =>
            {
                ()
            }
            _ => return Err(Error::forbidden()),
        }
    } else {
        if view.handoff_preparation || source_view.handoff_preparation {
            return Err(Error::forbidden());
        }
        if target.session_active().is_some() || source.session_active().is_some() {
            let owner = target.owner.upgrade().ok_or_else(Error::forbidden)?;
            require_private_scope(&owner, target, source)?;
        }
        for (private, other) in [(target, source), (source, target)] {
            if let Some(partner) = crate::connection_control::private_consultation::private_partner(
                c,
                private.connection_id(),
            )? {
                if other.connection_id() != partner {
                    return Err(Error::forbidden());
                }
            }
        }
    }
    Ok(())
}
fn require_pair_recipient_ceilings(
    target_actor: &crate::Actor,
    source_actor: &crate::Actor,
    view: &PeerConnectionProjection,
    source_view: &PeerConnectionProjection,
) -> Result<()> {
    if !target_actor.permits_recipient(&source_view.session.actor.identity_id)
        || !source_actor.permits_recipient(&view.session.actor.identity_id)
    {
        return Err(Error::forbidden());
    }
    Ok(())
}

impl Store {
    pub(crate) fn native_signal_facts_at(
        &self,
        c: &Connection,
        origin: &NativeMediaOrigin,
    ) -> Result<(PeerConnectionProjection, Vec<AuthorityScope>, i64)> {
        if let NativeMediaAdmission::Session(active) = &origin.attempt {
            if !active.exact_credential_current() {
                crate::authority_facts::used_process_state();
                signal_owner(self, origin)?;
                let (projection, mut scopes, expiry) = active.signal_facts()?;
                scopes.push(AuthorityScope::connection(
                    origin.connection_id(),
                    AuthorityMode::Read,
                )?);
                return Ok((projection, AuthorityScope::merged(&scopes)?, expiry));
            }
        }
        facts_for(self, c, origin, ReadPurpose::Signal)
    }
    pub(crate) fn native_signal_read_in(
        &self,
        c: &Connection,
        origin: &NativeMediaOrigin,
        interval: Arc<AuthorityGuardSet>,
        until: i64,
    ) -> Result<NativeSignalRead> {
        let (target, scopes, expiry) = self.native_signal_facts_at(c, origin)?;
        let expires_at = expiry.min(until);
        if !self.authority_covers(&interval, &scopes) || crate::now() >= expires_at {
            return Err(Error::forbidden());
        }
        Ok(NativeSignalRead(NativeMediaRead {
            _live: None,
            _source_live: None,
            established: None,
            target,
            source: None,
            _scopes: interval,
            owner: signal_owner(self, origin)?,
            expires_at,
            may_subscribe: false,
        }))
    }
    pub(crate) fn native_dtmf_pair_at(
        &self,
        c: &Connection,
        source: &NativeMediaOrigin,
        target: &NativeMediaOrigin,
    ) -> Result<(Vec<AuthorityScope>, i64)> {
        self.dtmf_pair_views(c, source, target)
            .map(|(_, _, scopes, expires)| (scopes, expires))
    }

    fn dtmf_pair_views(
        &self,
        c: &Connection,
        source: &NativeMediaOrigin,
        target: &NativeMediaOrigin,
    ) -> Result<(
        PeerConnectionProjection,
        PeerConnectionProjection,
        Vec<AuthorityScope>,
        i64,
    )> {
        if source.runtime_connection_id() == target.runtime_connection_id()
            || source.session_id() != target.session_id()
            || source.conversation_id() != target.conversation_id()
        {
            return Err(Error::forbidden());
        }
        let sender = self.native_signal_actor(c, source)?;
        let receiver = self.native_signal_actor(c, target)?;
        sender.require("dtmf.send")?;
        receiver.require("dtmf.receive")?;
        let (to, from, scopes, expires) =
            if matches!(source.attempt, NativeMediaAdmission::Session(_))
                && matches!(target.attempt, NativeMediaAdmission::Session(_))
            {
                // Only original Session registrations have independent signed
                // physical lifetimes. Keep the exact private route and both
                // recipient ceilings even when RTP permission has been removed.
                let owner = signal_owner(self, target)?;
                let (to, mut scopes, until) = self.native_signal_facts_at(c, target)?;
                let (from, dependencies, source_until) = self.native_signal_facts_at(c, source)?;
                if to.handoff_preparation || from.handoff_preparation {
                    return Err(Error::forbidden());
                }
                require_signal_scope(c, &owner, target, source)?;
                require_pair_recipient_ceilings(&receiver, &sender, &to, &from)?;
                scopes.extend(dependencies);
                (
                    to,
                    from,
                    AuthorityScope::merged(&scopes)?,
                    until.min(source_until),
                )
            } else {
                let (to, from, scopes, expires) =
                    views_for(self, c, target, Some(source), ReadPurpose::Signal)?;
                (to, from.ok_or_else(Error::forbidden)?, scopes, expires)
            };
        for view in [&to, &from] {
            if !view.session.session.media.iter().any(|m| m == "audio")
                || !view.endpoint_capabilities.iter().any(|m| m == "audio")
            {
                return Err(Error::new(
                    "unsupported-media-profile",
                    "DTMF requires a current audio Connection",
                ));
            }
        }
        Ok((to, from, scopes, expires))
    }
    /// Fresh signal readers preserve the same physical/audience fences while
    /// requiring independent send/receive permissions at the named boundary.
    pub(crate) fn try_native_signal_read(
        &self,
        target: &NativeMediaOrigin,
        source: &NativeMediaOrigin,
        wake: &mut crate::NativeRecoveryWait,
    ) -> Result<NativeSignalRead> {
        let scopes = {
            let c = wake.signal_sql(self)?;
            self.native_dtmf_pair_at(&c, source, target)?.0
        };
        let held = wake.signal_authority(self, &scopes)?;
        let c = wake.signal_sql(self)?;
        let (target_view, source_view, scopes, expires_at) =
            self.dtmf_pair_views(&c, source, target)?;
        if !self.authority_covers(&held, &scopes) || crate::now() >= expires_at {
            return Err(Error::forbidden());
        }
        Ok(NativeSignalRead(NativeMediaRead {
            _live: None,
            _source_live: None,
            established: None,
            target: target_view,
            source: Some(source_view),
            _scopes: held,
            owner: signal_owner(self, target)?,
            expires_at,
            may_subscribe: false,
        }))
    }
    /// `take` is `try_connection` for a caller on a thread that also serves
    /// sound. Only a caller with a worker of its own may block for it.
    pub(crate) fn validate_native_dtmf_source_with_peer<'a>(
        &'a self,
        target: &NativeMediaOrigin,
        proof: &PeerAuthorityGuard,
        lease: &crate::NativeStreamLease,
        take: impl FnOnce(&'a Self) -> Result<crate::installation_ownership::ConnectionGuard<'a>>,
    ) -> Result<()> {
        let credential = proof
            .request
            .credentials
            .last()
            .ok_or_else(Error::forbidden)?;
        let PeerCommand::NativeStream(intent) = &proof.request.command else {
            return Err(Error::forbidden());
        };
        if intent.command != connect_protocol::native_streams::Command::Dtmf {
            return Err(Error::forbidden());
        }
        let projected = self.validate_native_stream_attempt(credential, proof, lease)?;
        let c = take(self)?;
        self.native_signal_actor(&c, target)?.require("dtmf.send")?;
        let (view, scopes, expiry) = self.native_signal_facts_at(&c, target)?;
        if projected.connection.runtime_connection_id != view.runtime_connection_id
            || projected.connection.connection != view.connection
            || view.runtime_connection_id != lease.runtime_connection_id()
            || view.connection.generation != lease.generation()
            || !self.authority_covers(&proof._scopes, &scopes)
            || crate::now() >= expiry.min(proof.expires_at()).min(lease.expires_at())
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    pub(crate) fn native_dtmf_origin_snapshot(
        &self,
        c: &Connection,
        origin: &NativeMediaOrigin,
    ) -> Result<serde_json::Value> {
        // This records immutable participant/credential IDs only. The named
        // direction is checked independently under the held identity reader.
        let actor = if let NativeMediaAdmission::Session(active) = &origin.attempt {
            signal_owner(self, origin)?;
            active.actor().clone()
        } else {
            self.native_media_route_actor(c, origin)?
        };
        Ok(
            serde_json::json!({"connection_id":origin.connection_id(),"runtime_connection_id":origin.runtime_connection_id(),"participant_id":origin.participant_id(),"membership_epoch":origin.membership_epoch(),"generation":origin.generation(),"credential_epoch":origin.credential_epoch,"credential_id":actor.credential_id,"identity_id":actor.identity_id,"endpoint_id":origin.endpoint_id,"device_id":origin.binding.device.id,"key_id":origin.binding.key_id}),
        )
    }
    /// Named signals use this boundary after acquiring the identity
    /// interval. An operations edit cannot grant a new direction to an old port.
    pub(crate) fn native_signal_actor(
        &self,
        c: &Connection,
        origin: &NativeMediaOrigin,
    ) -> Result<crate::Actor> {
        if let NativeMediaAdmission::Session(active) = &origin.attempt {
            if !active.exact_credential_current() {
                signal_owner(self, origin)?;
                let original = active.actor();
                let mut actor = crate::identity::actor_from_connection(c, &original.credential_id)?;
                if actor.credential_id != original.credential_id
                    || actor.identity_id != original.identity_id
                    || actor.scope.recipients != original.scope.recipients
                {
                    return Err(Error::forbidden());
                }
                actor.scope.operations = ["dtmf.send", "dtmf.receive"]
                    .into_iter()
                    .filter(|op| original.permits(op) && actor.permits(op))
                    .map(str::to_owned)
                    .collect();
                return Ok(actor);
            }
        }
        self.native_media_route_actor(c, origin)
    }

    pub(crate) fn native_media_route_actor(
        &self,
        c: &Connection,
        origin: &NativeMediaOrigin,
    ) -> Result<crate::Actor> {
        if let Some(active) = origin.session_active() {
            current_owner(self, origin)?;
            if !origin.credential_matches()
                || origin.rtp_credential_projection.is_some()
                || !active.current()
            {
                return Err(Error::forbidden());
            }
            let mut actor = active.actor().clone();
            if !active.exact_credential_current() {
                // A retained media route can never supply a current signal grant.
                actor.scope.operations.retain(|operation| {
                    !matches!(operation.as_str(), "dtmf.send" | "dtmf.receive")
                });
            }
            return Ok(actor);
        }
        credential_refresh::require_epoch(self, c, origin)?;
        crate::identity::actor_from_connection(
            c,
            origin
                .binding
                .credentials
                .last()
                .ok_or_else(Error::forbidden)?,
        )
    }
    /// The caller has just completed the exact private preparation under this
    /// signed invocation. Pending private source intervals are rechecked in
    /// facts(); established contexts follow their own current physical lifetime.
    pub fn native_media_origin_with_peer(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
        lease: &crate::NativeOfferLease,
    ) -> Result<Arc<NativeMediaOrigin>> {
        self.validate_native_offer_attempt(credential, lease, proof)?;
        let projection = self.project_connection_with_peer(credential, proof)?;
        let PeerCommand::NativeConnectionOffer(intent) = &proof.request.command else {
            return Err(Error::forbidden());
        };
        if !proof.current() {
            return Err(Error::forbidden());
        }
        let mut binding = proof.request.clone();
        binding.credentials = vec![credential.into()];
        binding.command = PeerCommand::Binding;
        let expires_at =
            if projection.private_consultation.is_some() || projection.handoff_preparation {
                let c = self.connection()?;
                checked(self, &c, &binding)?.3
            } else {
                proof.expires_at.min(lease.source_expires_at())
            };
        Ok(Arc::new(NativeMediaOrigin {
            attempt: NativeMediaAdmission::Offer(lease.media_binding()),
            owner: Arc::downgrade(&proof._owner),
            binding,
            intent: intent.clone(),
            endpoint_id: projection.connection.endpoint_id,
            participant_id: projection.connection.participant_id,
            membership_epoch: projection.connection.membership_epoch,
            generation: projection.connection.generation,
            runtime_connection_id: projection.runtime_connection_id,
            public_key: proof.key.public_key.clone(),
            expires_at,
            credential_epoch: 0,
            rtp_credential_projection: None,
            metadata: snapshot::new_metadata(),
            snapshot_hints: native_snapshot_hints(
                &intent.conversation_id,
                &proof.metadata.actor.identity_id,
                &intent.connection_id,
            )?,
        }))
    }
    /// A transient physical-lifetime observation, never a media or signal IO
    /// grant. Current ownership/access can survive loss of an independent named
    /// operation permission. All readers are released before the caller idles.
    pub fn try_native_connection_current(&self, origin: &NativeMediaOrigin) -> Result<bool> {
        current_owner(self, origin)?;
        if let Some(active) = origin.session_active() {
            return Ok(active.current());
        }
        let (expiry, _held) = snapshot::acquire(self, |c| {
            let (_, scopes, expiry) = facts_for(self, c, origin, ReadPurpose::Presence)?;
            Ok((expiry, scopes))
        })?;
        Ok(current_owner(self, origin)?.current() && crate::now() < expiry)
    }
    /// Metadata hint for skipping an unchanged disposable role projection only.
    /// This is not permission to apply a role, publish media or deliver signals.
    /// Changed/missing hints require the caller's normal complete current read.
    pub fn try_native_session_role_hint(
        &self,
        origin: &NativeMediaOrigin,
    ) -> Result<Option<String>> {
        current_owner(self, origin)?;
        if let Some(active) = origin.session_active() {
            return Ok(Some(active.presence_facts()?.0.presence_role));
        }
        // The Session owner is the only live role source. A legacy origin
        // requires normal fenced projection, even after a successful read.
        Ok(None)
    }
    /// Resolve metadata with the same current origin checks as native IO.
    /// No authority reader or executable media handle is returned.
    pub(crate) fn native_session_readiness_projection(
        &self,
        c: &Connection,
        origin: &NativeMediaOrigin,
    ) -> Result<(PeerConnectionProjection, i64, bool)> {
        let (view, _, expiry) = facts(self, c, origin)?;
        // Keep private provenance for every other use. Public readiness may
        // use an actually attributed, completed handoff only after the same
        // lifetime validator has checked its current independent participants.
        let public_handoff = if let Some(life) = handoff_lifetime::current(self, c, origin)? {
            crate::runtime_membership::topology::settled(c, &life.record)?.is_some()
        } else {
            false
        };
        Ok((view, expiry, public_handoff))
    }
    /// The grant of one port as handoff `own` reads it again at its cut. The
    /// Store never admits two unfinished handoffs in one Session, so a test
    /// names the second one here.
    #[cfg(test)]
    pub(crate) fn handoff_cut_port_for_test(
        &self,
        c: &Connection,
        origin: &NativeMediaOrigin,
        own: &str,
    ) -> Result<()> {
        facts_for_without_connection_dependency_in(
            self,
            c,
            origin,
            ReadPurpose::Media,
            Some(own),
            None,
        )
        .map(drop)
    }
    #[cfg(test)]
    pub(crate) fn native_media_derivations_for_test(
        &self,
        origin: &NativeMediaOrigin,
        paired: bool,
    ) -> u64 {
        origin.metadata.reads[paired as usize].load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Immediate fresh packet admission. Refuse contention instead of waiting
    /// under engine fences. Capture fresh facts through immediate scope admission;
    /// refuse any concurrent external commit rather than reuse a mixed snapshot.
    pub fn try_native_media_read(
        &self,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
    ) -> Result<NativeMediaRead> {
        self.native_media_read_at(target, source, None)
    }
    /// Derive this exact pair's current policy using an already-active packet
    /// reader's file custody. The complete current scope set must be covered;
    /// a foreign, expired or insufficient interval never falls back to admission.
    /// The caller must keep the original frame's age/cancellation bound. The
    /// holder contributes no target permission, credential or resource binding.
    pub fn try_native_media_read_under(
        &self,
        target: &NativeMediaOrigin,
        source: &NativeMediaOrigin,
        held: &NativeMediaRead,
    ) -> Result<NativeMediaRead> {
        if !held.current()
            || !self.authority.owns(held.interval())
            || !Arc::ptr_eq(&self.require_runtime_owner()?, &held.owner)
        {
            return Err(Error::forbidden());
        }
        let mut read = self.native_media_read_at(target, Some(source), Some(held.interval()))?;
        read.expires_at = read.expires_at.min(held.expires_at);
        if !held.current() || !read.current() {
            return Err(Error::forbidden());
        }
        Ok(read)
    }
    /// Exact active source packet custody only. This returns the same file
    /// interval, not source facts or target permission; callers must freshly
    /// derive and seal every requested fact under complete current coverage.
    pub(crate) fn native_media_packet_custody(
        &self,
        source: &NativeMediaOrigin,
        held: &NativeMediaRead,
    ) -> Result<Arc<AuthorityGuardSet>> {
        current_owner(self, source)?;
        if !held.current()
            || !self.authority.owns(held.interval())
            || !Arc::ptr_eq(&self.require_runtime_owner()?, &held.owner)
            || held.target.runtime_connection_id != source.runtime_connection_id()
            || held.target.connection.connection_id != source.connection_id()
            || held.target.connection.session_id != source.session_id()
            || held.target.connection.conversation_id != source.conversation_id()
            || held.target.connection.participant_id != source.participant_id()
            || held.target.connection.membership_epoch != source.membership_epoch()
            || held.target.connection.generation != source.generation()
            || held.target.connection.endpoint_id != source.endpoint_id
            || held.target.device_id != source.binding.device.id
        {
            return Err(Error::forbidden());
        }
        Ok(held.interval().clone())
    }
    /// Recheck the original publisher for another concurrent copy of the same
    /// bounded packet. Only its exact live source read can supply file custody;
    /// the full current scope set and SQL version seals are revalidated.
    pub fn try_native_media_source_read_under(
        &self,
        source: &NativeMediaOrigin,
        held: &NativeMediaRead,
    ) -> Result<NativeMediaRead> {
        if !held.current()
            || !self.authority.owns(held.interval())
            || !Arc::ptr_eq(&self.require_runtime_owner()?, &held.owner)
            || held.target.runtime_connection_id != source.runtime_connection_id()
            || held.target.connection.participant_id != source.participant_id()
            || held.target.connection.membership_epoch != source.membership_epoch()
            || held.target.connection.generation != source.generation()
        {
            return Err(Error::forbidden());
        }
        let mut read = self.native_media_read_at(source, None, Some(held.interval()))?;
        read.expires_at = read.expires_at.min(held.expires_at);
        if !held.current() || !read.current() {
            return Err(Error::forbidden());
        }
        Ok(read)
    }
    fn native_media_read_at(
        &self,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        held: Option<&Arc<AuthorityGuardSet>>,
    ) -> Result<NativeMediaRead> {
        #[cfg(feature = "test-support")]
        crate::packet_policy_probe::note_projection();
        // A Session owns both ends of a runtime pair. A missing or unpublished
        // peer cannot borrow a standalone Store admission by changing readers.
        let session_owned = |origin: &NativeMediaOrigin| {
            matches!(
                origin.attempt,
                NativeMediaAdmission::Session(_) | NativeMediaAdmission::Runtime(_)
            )
        };
        if session_owned(target) || source.is_some_and(session_owned) {
            return self.session_media_read(target, source, held);
        }
        current_owner(self, target)?;
        if let Some(source) = source {
            current_owner(self, source)?;
        }
        let derive = |c: &Connection| {
            #[cfg(test)]
            target.metadata.reads[source.is_some() as usize]
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let (target_view, source_view, scopes, expires_at) = views(self, c, target, source)?;
            Ok((
                (
                    target_view,
                    source_view,
                    expires_at,
                    subscription_permission(c, target)?,
                ),
                scopes,
            ))
        };
        let finish = |_: &Connection| Ok(());
        let ((target_view, source_view, expires_at, may_subscribe), held) =
            snapshot::project(self, held, derive, finish)?;
        if let Some(source) = source {
            current_owner(self, source)?;
        }
        let owner = current_owner(self, target)?;
        if crate::now() >= expires_at {
            return Err(Error::forbidden());
        }
        Ok(NativeMediaRead {
            _live: None,
            _source_live: None,
            established: None,
            target: target_view,
            source: source_view,
            _scopes: held,
            owner,
            expires_at,
            may_subscribe,
        })
    }
    /// Initial control derives the same admitted grant, with no reader reentry
    /// or fallback when a foreign/insufficient/different intent proof is supplied.
    /// Seal committed WAL metadata under that same proof, independently of
    /// unrelated command SQL custody. Observer contention remains immediate.
    /// As `native_media_read_with_peer`; a busy refusal also leaves the exact
    /// contended release in `wake`, armed and rechecked.
    pub fn native_media_read_with_peer_recovering(
        &self,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        proof: &PeerAuthorityGuard,
        wake: &mut crate::NativeRecoveryWait,
    ) -> Result<NativeMediaRead> {
        wake.recording(|| self.native_media_read_with_peer(target, source, proof))
    }
    pub fn native_media_read_with_peer(
        &self,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        proof: &PeerAuthorityGuard,
    ) -> Result<NativeMediaRead> {
        if let Some(active) = target.session_active() {
            active.require_peer(self, target, proof)?;
            let mut read = self.session_media_read(target, source, Some(&proof._scopes))?;
            read.expires_at = read.expires_at.min(proof.expires_at);
            return Ok(read);
        }
        snapshot::current_under(self, &proof._scopes, |c| {
            let credential = target
                .binding
                .credentials
                .last()
                .ok_or_else(Error::forbidden)?;
            self.require_peer_control(
                c,
                proof,
                credential,
                &connect_protocol::Operation::ConnectionPrepare {
                    request: PrepareRequest::new(target.intent.clone(), target.endpoint_id.clone()),
                },
            )?;
            let (target_view, source_view, scopes, expires_at) = views(self, c, target, source)?;
            let owner = current_owner(self, target)?;
            let expires_at = expires_at.min(proof.expires_at);
            if crate::now() >= expires_at {
                return Err(Error::forbidden());
            }
            Ok((
                NativeMediaRead {
                    _live: None,
                    _source_live: None,
                    established: None,
                    target: target_view,
                    source: source_view,
                    _scopes: proof._scopes.clone(),
                    owner,
                    expires_at,
                    may_subscribe: subscription_permission(c, target)?,
                },
                scopes,
            ))
        })
    }
}

impl Store {
    /// Capture the exact current stream command's target/source readers outside
    /// engine fences. Callbacks retain this bounded view without SQL reentry.
    pub fn native_stream_media_read_with_peer(
        &self,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        proof: &PeerAuthorityGuard,
        lease: &crate::NativeStreamLease,
    ) -> Result<NativeMediaRead> {
        let credential = proof
            .request
            .credentials
            .last()
            .ok_or_else(Error::forbidden)?;
        let projected = self.validate_native_stream_attempt(credential, proof, lease)?;
        let c = self.try_connection()?;
        self.native_stream_media_read_at(&c, target, source, proof, lease.expires_at(), &projected)
    }
    fn native_stream_media_read_at(
        &self,
        c: &Connection,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        proof: &PeerAuthorityGuard,
        command_expires_at: i64,
        projected: &crate::NativeStreamProjection,
    ) -> Result<NativeMediaRead> {
        let credential = proof
            .request
            .credentials
            .last()
            .ok_or_else(Error::forbidden)?;
        self.require_peer_source(c, proof, credential)?;
        let (target_view, source_view, scopes, expires_at) = views(self, c, target, source)?;
        if projected.connection.runtime_connection_id != target_view.runtime_connection_id
            || projected.connection.connection != target_view.connection
            || projected.connection.connection.generation != target_view.connection.generation
            || !self.authority_covers(&proof._scopes, &scopes)
        {
            return Err(Error::forbidden());
        }
        let owner = current_owner(self, target)?;
        let expires_at = expires_at.min(proof.expires_at()).min(command_expires_at);
        if crate::now() >= expires_at {
            return Err(Error::forbidden());
        }
        Ok(NativeMediaRead {
            _live: None,
            _source_live: None,
            established: None,
            target: target_view,
            source: source_view,
            _scopes: proof._scopes.clone(),
            owner,
            expires_at,
            may_subscribe: subscription_permission(c, target)?,
        })
    }
    /// Source privacy preflight under the accepted command's original readers.
    /// No durable attempt or IO authority is created by this bounded capture.
    pub fn native_stream_preflight_media_reads_with_peer(
        &self,
        target: &NativeMediaOrigin,
        sources: &[&NativeMediaOrigin],
        proof: &PeerAuthorityGuard,
    ) -> Result<(NativeMediaRead, Vec<Option<NativeMediaRead>>)> {
        if sources.len() > self.limits.connections {
            return Err(Error::new(
                "capacity-exceeded",
                "Native metadata scene exceeds Connection limit",
            ));
        }
        let credential = proof
            .request
            .credentials
            .last()
            .ok_or_else(Error::forbidden)?;
        let c = self.try_connection()?;
        let (projected, expires) =
            self.validate_native_stream_preflight_at(&c, credential, proof)?;
        let mut target_read =
            self.native_stream_media_read_at(&c, target, None, proof, expires, &projected)?;
        self.seal_native_establishment(&c, target, None, &mut target_read)?;
        let reads = sources
            .iter()
            .map(|source| {
                match self.native_stream_media_read_at(
                    &c,
                    target,
                    Some(source),
                    proof,
                    expires,
                    &projected,
                ) {
                    Ok(mut read) => {
                        self.seal_native_establishment(&c, target, Some(source), &mut read)?;
                        Ok(Some(read))
                    }
                    Err(error) if error.code == "forbidden" => Ok(None),
                    Err(error) => Err(error),
                }
            })
            .collect::<Result<Vec<_>>>()?;
        self.validate_native_stream_preflight_at(&c, credential, proof)?;
        if !target_read.current() {
            return Err(Error::forbidden());
        }
        Ok((target_read, reads))
    }
    /// Capture one bounded command's current native target/source metadata under
    /// one Store connection interval. No Core call, IO or new authority reader
    /// occurs here. Source refusal remains absent, exactly as individual reads;
    /// any other error refuses the whole capture before returning any views.
    pub fn native_stream_media_reads_with_peer(
        &self,
        target: &NativeMediaOrigin,
        sources: &[&NativeMediaOrigin],
        proof: &PeerAuthorityGuard,
        lease: &crate::NativeStreamLease,
    ) -> Result<(NativeMediaRead, Vec<Option<NativeMediaRead>>)> {
        if sources.len() > self.limits.connections {
            return Err(Error::new(
                "capacity-exceeded",
                "Native metadata scene exceeds Connection limit",
            ));
        }
        let credential = proof
            .request
            .credentials
            .last()
            .ok_or_else(Error::forbidden)?;
        let c = self.try_connection()?;
        let projected = self.validate_native_stream_attempt_at(&c, credential, proof, lease)?;
        let mut target_read = self.native_stream_media_read_at(
            &c,
            target,
            None,
            proof,
            lease.expires_at(),
            &projected,
        )?;
        self.seal_native_establishment(&c, target, None, &mut target_read)?;
        let reads = sources
            .iter()
            .map(|source| {
                match self.native_stream_media_read_at(
                    &c,
                    target,
                    Some(source),
                    proof,
                    lease.expires_at(),
                    &projected,
                ) {
                    Ok(mut read) => {
                        self.seal_native_establishment(&c, target, Some(source), &mut read)?;
                        Ok(Some(read))
                    }
                    Err(error) if error.code == "forbidden" => Ok(None),
                    Err(error) => Err(error),
                }
            })
            .collect::<Result<Vec<_>>>()?;
        self.validate_native_stream_attempt_at(&c, credential, proof, lease)?;
        if !target_read.current() {
            return Err(Error::forbidden());
        }
        Ok((target_read, reads))
    }
}

/// Resolve existing scene routes without acquiring a nested authority interval.
/// A continuation first merges these scopes with its independent target/operator
/// footprint, acquires once, then resolves them again under that complete grant.
pub(crate) type SceneFacts = std::collections::BTreeMap<
    (String, Option<String>),
    (
        PeerConnectionProjection,
        Option<PeerConnectionProjection>,
        bool,
    ),
>;
impl Store {
    /// Exact retained peer facts for cold SIP successor enrollment. Keep the
    /// actual native expiry instead of the temporary scene-observation bound.
    pub(crate) fn telephone_programme_native_facts(
        &self,
        c: &Connection,
        origin: &NativeMediaOrigin,
    ) -> Result<(PeerConnectionProjection, Vec<AuthorityScope>, i64)> {
        let (target, _, scopes, expires) = views(self, c, origin, None)?;
        // Native-only private handoff audiences have exact directed pairs.
        // A SIP successor has no Native incarnation in that private domain.
        if target.handoff_preparation || handoff_lifetime::current(self, c, origin)?.is_some() {
            return Err(Error::forbidden());
        }
        Ok((target, scopes, expires))
    }

    pub(crate) fn native_scene_facts(
        &self,
        c: &Connection,
        sources: &[Arc<NativeMediaOrigin>],
        conversation: &str,
        session: &str,
    ) -> Result<(SceneFacts, Vec<AuthorityScope>, i64)> {
        let mut rows = SceneFacts::new();
        let mut scopes = Vec::new();
        let mut expiry = crate::now() + 5;
        let mut seen = std::collections::BTreeSet::new();
        for target in sources {
            if target.conversation_id() != conversation
                || target.session_id() != session
                || !seen.insert(target.runtime_connection_id())
            {
                return Err(Error::forbidden());
            }
            let (view, _, required, until) = views(self, c, target, None)?;
            let may = subscription_permission(c, target)?;
            rows.insert(
                (target.runtime_connection_id().into(), None),
                (view, None, may),
            );
            scopes.extend(required);
            expiry = expiry.min(until);
            for source in sources {
                if Arc::ptr_eq(target, source) {
                    continue;
                }
                match views(self, c, target, Some(source)) {
                    Ok((view, other, required, until)) => {
                        scopes.extend(required);
                        expiry = expiry.min(until);
                        rows.insert(
                            (
                                target.runtime_connection_id().into(),
                                Some(source.runtime_connection_id().into()),
                            ),
                            (view, other, may),
                        );
                    }
                    Err(e) if e.code == "forbidden" => {}
                    Err(e) => return Err(e),
                }
            }
        }
        Ok((rows, AuthorityScope::merged(&scopes)?, expiry))
    }
    /// Invocation-local capture for the exact-version packet projection only.
    /// Generic primary-SQL callers must continue using native_scene_facts.
    pub(crate) fn native_scene_facts_in_packet_projection(
        &self,
        c: &Connection,
        sources: &[Arc<NativeMediaOrigin>],
        conversation: &str,
        session: &str,
    ) -> Result<(SceneFacts, Vec<AuthorityScope>, i64)> {
        let mut rows = SceneFacts::new();
        let mut scopes = Vec::new();
        let mut expiry = crate::now() + 5;
        let mut seen = std::collections::BTreeSet::new();
        // Invocation-local immutable SQL facts only. The enclosing projection
        // checks the exact observer/version before and after this whole capture,
        // admits the complete current scope set, and seals that same version.
        // Nothing here survives another call or carries an authority reader.
        let mut unary = std::collections::BTreeMap::new();
        for target in sources {
            if target.conversation_id() != conversation
                || target.session_id() != session
                || !seen.insert(target.runtime_connection_id())
            {
                return Err(Error::forbidden());
            }
            let (view, _, required, until) = views(self, c, target, None)?;
            // This is the same current actor read that previously supplied
            // subscription_permission. Keep its immutable decoded ceilings only
            // in this invocation, never in origin metadata or an IO grant.
            let actor = subscription_actor(c, target)?;
            let may = actor.permits("stream.subscribe");
            expiry = expiry.min(actor.expires_at);
            unary.insert(target.runtime_connection_id(), (view.clone(), may, actor));
            rows.insert(
                (target.runtime_connection_id().into(), None),
                (view, None, may),
            );
            scopes.extend(required);
            expiry = expiry.min(until);
        }
        for target in sources {
            let (view, may, target_actor) = &unary[target.runtime_connection_id()];
            for source in sources {
                if Arc::ptr_eq(target, source) {
                    continue;
                }
                let (other, _, source_actor) = &unary[source.runtime_connection_id()];
                // These pair-specific checks remain current for EVERY ordered
                // pair. Only repeated unary reconstruction under this same
                // sealed SQL observation is removed. Both originals' scopes
                // and minimum expiries were already included above.
                // One Connection is not a transaction snapshot. The enclosing
                // packet projection still rejects external/schema/clock changes
                // and independently resolves finish under the original expiry.
                // Preserve every pair's handoff/private-partner checks here.
                let pair = require_current_pair_domain(self, c, target, source, view, other)
                    .and_then(|()| {
                        require_pair_recipient_ceilings(target_actor, source_actor, view, other)
                    });
                match pair {
                    Ok(()) => {
                        rows.insert(
                            (
                                target.runtime_connection_id().into(),
                                Some(source.runtime_connection_id().into()),
                            ),
                            (view.clone(), Some(other.clone()), *may),
                        );
                    }
                    Err(e) if e.code == "forbidden" => {}
                    Err(e) => return Err(e),
                }
            }
        }
        Ok((rows, AuthorityScope::merged(&scopes)?, expiry))
    }
    pub(crate) fn native_scene_reads(
        &self,
        facts: SceneFacts,
        held: Arc<AuthorityGuardSet>,
        expiry: i64,
    ) -> Result<std::collections::BTreeMap<(String, Option<String>), NativeMediaRead>> {
        native_scene_reads_with_owner(facts, held, expiry, self.require_runtime_owner()?)
    }
    pub(crate) fn native_scene_reads_checked(
        &self,
        facts: SceneFacts,
        held: Arc<AuthorityGuardSet>,
        expiry: i64,
        checked: &crate::installation_ownership::CheckedRuntimeOwner<'_>,
    ) -> Result<std::collections::BTreeMap<(String, Option<String>), NativeMediaRead>> {
        native_scene_reads_with_owner(facts, held, expiry, checked.owner(self)?.clone())
    }
}

fn native_scene_reads_with_owner(
    facts: SceneFacts,
    held: Arc<AuthorityGuardSet>,
    expiry: i64,
    owner: Arc<InstallationOwnership>,
) -> Result<std::collections::BTreeMap<(String, Option<String>), NativeMediaRead>> {
    Ok(facts
        .into_iter()
        .map(|(id, (target, source, may_subscribe))| {
            (
                id,
                NativeMediaRead {
                    _live: None,
                    _source_live: None,
                    established: None,
                    target,
                    source,
                    _scopes: held.clone(),
                    owner: owner.clone(),
                    expires_at: expiry,
                    may_subscribe,
                },
            )
        })
        .collect())
}

impl Store {
    /// Retarget only already-authorized source pairs. The candidate supplies its
    /// own current named receive permission and both peers' recipient ceilings;
    /// the old connection's permission never becomes the new peer's permission.
    pub(crate) fn native_replacement_scene_pairs(
        &self,
        c: &Connection,
        sources: &[Arc<NativeMediaOrigin>],
        facts: &mut SceneFacts,
        old: &str,
        telephone: Option<&crate::TelephoneMediaRead>,
        target: &PeerConnectionProjection,
        target_credential: &str,
    ) -> Result<()> {
        let actor = crate::identity::actor_from_connection(c, target_credential)?;
        if actor.identity_id != target.session.actor.identity_id {
            return Err(Error::forbidden());
        }
        let candidate = &target.runtime_connection_id;
        let may = actor.permits("stream.subscribe");
        facts.insert((candidate.clone(), None), (target.clone(), None, may));
        for other in sources {
            if other.runtime_connection_id() == old {
                continue;
            }
            let peer = crate::identity::actor_from_connection(
                c,
                other
                    .binding
                    .credentials
                    .last()
                    .ok_or_else(Error::forbidden)?,
            )?;
            let Some((view, _, other_may)) = facts
                .get(&(other.runtime_connection_id().into(), None))
                .cloned()
            else {
                return Err(Error::forbidden());
            };
            if !actor.permits_recipient(&view.session.actor.identity_id)
                || !peer.permits_recipient(&actor.identity_id)
            {
                continue;
            }
            let telephone_pair = telephone.is_some_and(|phone| {
                phone.current()
                    && phone
                        .route_actor()
                        .permits_recipient(&view.session.actor.identity_id)
                    && peer.permits_recipient(&phone.member().identity_id)
            });
            if telephone_pair
                || facts.contains_key(&(old.into(), Some(other.runtime_connection_id().into())))
            {
                facts.insert(
                    (
                        candidate.clone(),
                        Some(other.runtime_connection_id().into()),
                    ),
                    (target.clone(), Some(view.clone()), may),
                );
            }
            if telephone_pair
                || facts.contains_key(&(other.runtime_connection_id().into(), Some(old.into())))
            {
                facts.insert(
                    (
                        other.runtime_connection_id().into(),
                        Some(candidate.clone()),
                    ),
                    (view, Some(target.clone()), other_may),
                );
            }
        }
        Ok(())
    }
}
