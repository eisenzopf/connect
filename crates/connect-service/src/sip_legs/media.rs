//! Media permission for a runtime SIP leg (ruling 2026-12-13 (a)).
//!
//! The member facts (membership, appearance, endpoint and connection
//! bindings, codec capabilities) are taken once, when the leg is placed, from
//! the read admission already did; they become an immutable [`LegFacts`].
//! After that no check reads storage. Each packet and control check asks only:
//!
//! * is the leg live ([`LegLive`], flipped by [`super::SipLegHost`] in the
//!   owner turn that answers or ends it), and
//! * does the runtime Session gate's published [`RouteTable`] let this
//!   attachment send (uplink into the Session) or receive (delivery to the
//!   phone)? The table reflects the R2 permit by direction and every fence
//!   (revoked permit, withdrawn direction, credential fence, lease) from the
//!   turn that decided it, so a revocation stops media within that turn.
//!
//! Both questions are lock-free loads. The positive questions
//! ([`RouteTable::sends`], [`RouteTable::receives`]) are asked rather than the
//! fence questions, because the table does not fence an attachment it does
//! not know (never attached, or removed).
//!
//! Core's [`MediaOwner`] is session-relative: `receive_media` is what the
//! Session takes from the endpoint (the phone sends), `send_media` is what
//! the Session delivers to it (the phone receives).
use connect_session_runtime::{RouteTable, RouteView};
use rvoip_core::ids::StreamId;
use rvoip_core::ids::{ConnectionId, ConversationId, SessionId};
use rvoip_core::orchestrator::participant_control::{
    ParticipantAuthority, ParticipantControl, ParticipantControlError, ParticipantControlLease,
    ParticipantScope,
};
use rvoip_core::participant_transitions::ParticipantChange;
use rvoip_core::staged_streams::{
    reliable_data, ControlResult, MediaAuthorityLease, MediaControl, MediaControlIntent,
    MediaOwner, MediaParticipantSource, MediaPolicy, MediaPurpose, MediaScope, MediaSource,
    PacketEpoch, PreparedMediaObservation, StreamControlError,
};
use rvoip_core::stream_lifecycle::{DesiredStream, Medium, ReadyMediaBinding, StreamDirection};
use rvoip_core::{AuthenticatedPrincipal, Transport};
use std::any::Any;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

const PENDING: u8 = 0;
const LIVE: u8 = 1;
const DEAD: u8 = 2;

/// Whether a leg may carry media: only between its answer and its end. Once
/// dead it never comes back.
#[derive(Debug, Default)]
pub(crate) struct LegLive(AtomicU8);

impl LegLive {
    pub(crate) fn answered(&self) {
        let _ = self
            .0
            .compare_exchange(PENDING, LIVE, Ordering::AcqRel, Ordering::Acquire);
    }
    pub(crate) fn end(&self) {
        self.0.store(DEAD, Ordering::Release);
    }
    pub(crate) fn is_live(&self) -> bool {
        self.0.load(Ordering::Acquire) == LIVE
    }
    pub(crate) fn is_dead(&self) -> bool {
        self.0.load(Ordering::Acquire) == DEAD
    }
}

/// What admission established about the phone member, once, at placement.
#[derive(Clone)]
pub(crate) struct LegFacts {
    pub(crate) conversation: ConversationId,
    pub(crate) session: SessionId,
    /// The Core connection the adapter and Core know the leg by.
    pub(crate) connection: ConnectionId,
    /// The leg's attachment in the runtime Session.
    pub(crate) attachment: connect_session_runtime::ConnectionId,
    pub(crate) principal: AuthenticatedPrincipal,
    pub(crate) operation: String,
    /// Media owner with both directions; narrowed per check by the gate.
    pub(crate) owner: MediaOwner,
}

/// One leg's media and participant policy. Holds no store handle.
pub(crate) struct RuntimeLegPolicy {
    facts: Arc<LegFacts>,
    view: Arc<RouteView>,
    live: Arc<LegLive>,
    /// Set when Core commits the leg's prepared media; shared with leases.
    proof: Arc<arc_swap::ArcSwapOption<PreparedMediaObservation>>,
    /// The leg's committed media controller (DTMF audience fences need it).
    controller: std::sync::OnceLock<Arc<rvoip_core::staged_streams::StreamController>>,
}

/// The gate's answer for one leg at one instant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Gate {
    /// The phone may send into the Session.
    uplink: bool,
    /// The Session may deliver to the phone.
    downlink: bool,
}

impl RuntimeLegPolicy {
    pub(crate) fn new(facts: LegFacts, view: Arc<RouteView>, live: Arc<LegLive>) -> Arc<Self> {
        Arc::new(Self {
            facts: Arc::new(facts),
            view,
            live,
            proof: Default::default(),
            controller: std::sync::OnceLock::new(),
        })
    }

    /// Record the committed controller once.
    pub(crate) fn set_controller(
        &self,
        controller: &Arc<rvoip_core::staged_streams::StreamController>,
    ) {
        let _ = self.controller.set(controller.clone());
    }

    /// The committed controller while the leg is not dead.
    pub(crate) fn controller(&self) -> Option<Arc<rvoip_core::staged_streams::StreamController>> {
        (!self.live.is_dead())
            .then(|| self.controller.get().cloned())
            .flatten()
    }

    /// The leg is live and its attachment is a current (not retired) member
    /// of the Session owner's published snapshot.
    pub(crate) fn in_owner_snapshot(&self) -> bool {
        self.live.is_live() && self.view.current().receives(self.facts.attachment.as_str())
    }

    /// The Session lets the phone receive now (DTMF toward the phone).
    pub(crate) fn may_receive(&self) -> bool {
        self.gate().downlink
    }

    /// The phone may send into the Session now (its DTMF is forwarded only
    /// while this holds).
    pub(crate) fn may_send(&self) -> bool {
        self.gate().uplink
    }

    /// The leg's owner principal.
    pub(crate) fn principal(&self) -> &AuthenticatedPrincipal {
        &self.facts.principal
    }

    fn gate_of(&self, table: &RouteTable) -> Gate {
        let a = &self.facts.attachment;
        let live = self.live.is_live();
        Gate {
            uplink: live && table.sends(a),
            downlink: live && table.receives(a.as_str()),
        }
    }

    fn gate(&self) -> Gate {
        self.gate_of(&self.view.current())
    }

    /// Admission into the Core conference happens before the answer, so a
    /// pending leg is admitted by the Session gate alone; a dead one never.
    fn admission_gate(&self) -> Gate {
        let table = self.view.current();
        let a = &self.facts.attachment;
        let open = !self.live.is_dead();
        Gate {
            uplink: open && table.sends(a),
            downlink: open && table.receives(a.as_str()),
        }
    }

    fn scope(&self, scope: &MediaScope<'_>) -> ControlResult<()> {
        let f = &self.facts;
        if scope.connection != &f.connection
            || scope.conversation != &f.conversation
            || scope.session != &f.session
            || !reliable_data::same_credential(scope.principal, &f.principal)
        {
            tracing::debug!(target: "connect_service::sip_legs",
                connection = scope.connection == &f.connection,
                conversation = scope.conversation == &f.conversation,
                session = scope.session == &f.session,
                credential = reliable_data::same_credential(scope.principal, &f.principal),
                "Runtime leg media: scope refused");
            return Err(StreamControlError::Authority);
        }
        Ok(())
    }

    /// The template narrowed to what the gate allows now; refused when the
    /// leg is dead or the gate allows nothing.
    fn owner(&self, gate: Gate) -> ControlResult<MediaOwner> {
        if !gate.uplink && !gate.downlink {
            tracing::debug!(target: "connect_service::sip_legs", live = self.live.is_live(), "Runtime leg media: owner gate closed");
            return Err(StreamControlError::Authority);
        }
        let audio = |on: bool| {
            if on {
                BTreeSet::from([Medium::Audio])
            } else {
                BTreeSet::new()
            }
        };
        let mut owner = self.facts.owner.clone();
        owner.receive_media = audio(gate.uplink);
        owner.send_media = audio(gate.downlink);
        if let Some(proof) = self.proof.load_full().filter(|p| p.is_committed()) {
            owner = proof.current(owner).map_err(|error| {
                tracing::debug!(target: "connect_service::sip_legs", ?error, "Runtime leg media: committed proof refused");
                error
            })?;
        }
        Ok(owner)
    }

    /// The direction a purpose needs.
    fn direction(&self, scope: &MediaScope<'_>) -> ControlResult<Gate> {
        let gate = self.gate();
        let allowed = match scope.purpose {
            MediaPurpose::Publish => gate.uplink,
            MediaPurpose::Receive { source } => {
                gate.downlink
                    && source.session == self.facts.session
                    && source.conversation == self.facts.conversation
            }
            MediaPurpose::Control => gate.uplink || gate.downlink,
        };
        if !allowed {
            tracing::debug!(target: "connect_service::sip_legs", ?gate, purpose = match scope.purpose { MediaPurpose::Publish => "publish", MediaPurpose::Receive { .. } => "receive", MediaPurpose::Control => "control" },
                live = self.live.is_live(), "Runtime leg media: direction refused");
            return Err(StreamControlError::Authority);
        }
        Ok(gate)
    }

    fn lease(&self, scope: &MediaScope<'_>) -> ControlResult<Lease> {
        self.scope(scope)?;
        let gate = self.direction(scope)?;
        let epoch = Arc::new(LegEpoch {
            live: self.live.clone(),
            view: self.view.clone(),
            attachment: self.facts.attachment.clone(),
            uplink: matches!(scope.purpose, MediaPurpose::Publish),
        });
        Ok(Lease {
            policy: PolicyRef {
                facts: self.facts.clone(),
                view: self.view.clone(),
                live: self.live.clone(),
                proof: self.proof.load_full(),
                slot: self.proof.clone(),
            },
            owner: self.owner(gate)?,
            epoch,
        })
    }

    /// Another participant's receive of this leg's audio: the source must be
    /// exactly this leg's member and connection, and the Session gate must
    /// let the leg send now. The receiver's own side is decided by its policy.
    pub(crate) fn admits_source(&self, source: &MediaParticipantSource) -> ControlResult<()> {
        let f = &self.facts;
        let gate = self.gate();
        if source.connection != f.connection
            || source.session != f.session
            || source.conversation != f.conversation
            || source.participant != *f.owner.member.participant()
            || source.membership_epoch != f.owner.member.epoch()
            || source.medium != Medium::Audio
            || !gate.uplink
        {
            return Err(StreamControlError::Authority);
        }
        Ok(())
    }

    /// A receiver's physical source naming this leg: same connection,
    /// Session, conversation and member, and the Session gate lets the leg
    /// send now.
    pub(crate) fn admits_physical_source(&self, source: &MediaSource) -> ControlResult<()> {
        let f = &self.facts;
        if source.connection != f.connection
            || source.session != f.session
            || source.conversation != f.conversation
            || source.participant != *f.owner.member.participant()
            || source.membership_epoch != f.owner.member.epoch()
            || !self.gate().uplink
        {
            return Err(StreamControlError::Authority);
        }
        Ok(())
    }

    /// The leg's live facts, for source descriptors and registries.
    pub(crate) fn facts(&self) -> &LegFacts {
        &self.facts
    }

    /// The one audio stream a telephone leg carries.
    pub(crate) fn desired() -> DesiredStream {
        DesiredStream {
            logical_id: StreamId::from_string("telephone-audio"),
            medium: Medium::Audio,
            direction: StreamDirection::Both,
        }
    }

    /// The leg's own control invocation, held by Core across its initial
    /// stream change (`prepare_media_controller`, `change_with_held`).
    pub(crate) fn invocation(
        self: &Arc<Self>,
        cancel: CancellationToken,
        deadline: tokio::time::Instant,
    ) -> LegInvocation {
        LegInvocation {
            policy: self.clone(),
            cancel,
            deadline,
        }
    }

    /// Participant control for the leg's own admission.
    pub(crate) fn control(self: &Arc<Self>) -> LegControl {
        LegControl {
            policy: self.clone(),
        }
    }
}

/// The packet epoch of one lease: the leg is live and the direction the lease
/// was granted for is still open in the Session gate. Atomic loads only.
struct LegEpoch {
    live: Arc<LegLive>,
    view: Arc<RouteView>,
    attachment: connect_session_runtime::ConnectionId,
    uplink: bool,
}

impl PacketEpoch for LegEpoch {
    fn current(&self) -> bool {
        if !self.live.is_live() {
            return false;
        }
        let table = self.view.current();
        if self.uplink {
            table.sends(&self.attachment)
        } else {
            table.receives(self.attachment.as_str())
        }
    }
}

/// What a lease needs to re-derive its owner without the policy's `Arc`.
struct PolicyRef {
    facts: Arc<LegFacts>,
    view: Arc<RouteView>,
    live: Arc<LegLive>,
    proof: Option<Arc<PreparedMediaObservation>>,
    /// The policy's own proof slot, filled by `control_prepared`.
    slot: Arc<arc_swap::ArcSwapOption<PreparedMediaObservation>>,
}

impl PolicyRef {
    fn rederive(&self) -> ControlResult<MediaOwner> {
        let policy = RuntimeLegPolicy {
            facts: self.facts.clone(),
            view: self.view.clone(),
            live: self.live.clone(),
            proof: Arc::new(arc_swap::ArcSwapOption::new(self.proof.clone())),
            controller: std::sync::OnceLock::new(),
        };
        policy.owner(policy.gate())
    }
}

struct Lease {
    policy: PolicyRef,
    owner: MediaOwner,
    epoch: Arc<LegEpoch>,
}

impl MediaAuthorityLease for Lease {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn expires_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        self.policy.facts.principal.expires_at
    }
    fn packet_epoch(&self) -> Option<Arc<dyn PacketEpoch>> {
        Some(self.epoch.clone())
    }
    fn control_owner(&self) -> ControlResult<Box<MediaOwner>> {
        Ok(Box::new(self.policy.rederive()?))
    }
    fn control_prepared(
        &self,
        prepared: &Arc<PreparedMediaObservation>,
    ) -> ControlResult<Box<MediaOwner>> {
        let owner = prepared
            .activate_for_commit(self.policy.rederive()?)
            .map_err(|error| {
                tracing::debug!(target: "connect_service::sip_legs", ?error, "Runtime leg media: commit activation refused");
                error
            })?;
        // Later owners carry the committed observation (as the old leg did).
        self.policy.slot.store(Some(prepared.clone()));
        Ok(Box::new(owner))
    }
}

impl RuntimeLegPolicy {
    /// A consultation's audience change as it touches this leg, decided
    /// against the runtime owner's route table and the Session gate, never
    /// connect-store rows (boundary entry 14 (e)). A runtime leg is never a
    /// private or muted-on-activation member here; a changed programme for
    /// it may name only current senders of its own Session, and only while
    /// the gate lets the leg receive.
    pub(crate) fn audience_admits(
        &self,
        request: &rvoip_core::staged_streams::audience::AudioAudienceRequest,
    ) -> ControlResult<()> {
        let table = self.view.current();
        let gate = self.gate_of(&table);
        let me = &self.facts.connection;
        if !self.in_owner_snapshot()
            || request.private_connections.contains(me)
            || request.activate_muted.as_ref() == Some(me)
        {
            return Err(StreamControlError::Authority);
        }
        if let Some(sources) = request.receivers.get(me) {
            let members = sources.iter().all(|source| match source {
                rvoip_core::staged_streams::audio_subscriptions::AudioSubscription::Connection(id) => {
                    connect_session_runtime::ConnectionId::new(id.as_str())
                        .is_ok_and(|c| table.sends(&c))
                }
                _ => false,
            });
            if !gate.downlink || !members {
                tracing::debug!(target: "connect_service::sip_legs", members, ?gate,
                    "Runtime leg audience change refused");
                return Err(StreamControlError::Authority);
            }
        }
        Ok(())
    }

    /// The control lease for an admitted audience change: every later
    /// owner is re-derived from the gate, and receive sources must still be
    /// senders of the leg's Session.
    pub(crate) fn audience_lease(
        &self,
        scope: &MediaScope<'_>,
        cancel: CancellationToken,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        Ok(Box::new(AudienceLease {
            lease: self.lease(scope)?,
            cancel,
        }))
    }

    /// Core committed the leg's prepared media: later owners carry the
    /// active connection binding.
    pub(crate) fn committed(&self, prepared: Arc<PreparedMediaObservation>) {
        self.proof.store(Some(prepared));
    }
}

struct AudienceLease {
    lease: Lease,
    cancel: CancellationToken,
}

impl AudienceLease {
    fn receiving(
        &self,
        connection: &ConnectionId,
        session: &SessionId,
        conversation: &ConversationId,
    ) -> ControlResult<Box<MediaOwner>> {
        let p = &self.lease.policy;
        let table = p.view.current();
        let sends = connect_session_runtime::ConnectionId::new(connection.as_str())
            .is_ok_and(|c| table.sends(&c));
        if self.cancel.is_cancelled()
            || !sends
            || !p.live.is_live()
            || !table.receives(p.facts.attachment.as_str())
            || *session != p.facts.session
            || *conversation != p.facts.conversation
        {
            return Err(StreamControlError::Authority);
        }
        let mut owner = p.rederive()?;
        owner.may_route_source = true;
        Ok(Box::new(owner))
    }
}

impl MediaAuthorityLease for AudienceLease {
    fn authority(&self) -> &MediaOwner {
        self.lease.authority()
    }
    fn expires_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        self.lease.expires_at()
    }
    fn control_owner(&self) -> ControlResult<Box<MediaOwner>> {
        if self.cancel.is_cancelled() {
            return Err(StreamControlError::Authority);
        }
        self.lease.control_owner()
    }
    fn control_receive(&self, source: &MediaSource) -> ControlResult<Box<MediaOwner>> {
        self.receiving(&source.connection, &source.session, &source.conversation)
    }
    fn control_participant_receive(
        &self,
        source: &MediaParticipantSource,
    ) -> ControlResult<Box<MediaOwner>> {
        if source.medium != Medium::Audio {
            return Err(StreamControlError::Authority);
        }
        self.receiving(&source.connection, &source.session, &source.conversation)
    }
}

impl MediaPolicy for RuntimeLegPolicy {
    fn current(&self, scope: &MediaScope<'_>) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        Ok(Box::new(self.lease(scope)?))
    }

    /// The leg opts in to installed packet routes for both media directions.
    fn current_established_packet(
        &self,
        scope: &MediaScope<'_>,
    ) -> Option<ControlResult<Arc<dyn MediaAuthorityLease + Sync>>> {
        if matches!(scope.purpose, MediaPurpose::Control) {
            return None;
        }
        Some(
            self.lease(scope)
                .map(|l| Arc::new(l) as Arc<dyn MediaAuthorityLease + Sync>),
        )
    }

    fn current_established_rtp_packet(
        &self,
        scope: &MediaScope<'_>,
        transport: Transport,
        _binding: &ReadyMediaBinding,
    ) -> Option<ControlResult<Arc<dyn MediaAuthorityLease + Sync>>> {
        if transport != Transport::Sip {
            tracing::debug!(target: "connect_service::sip_legs", "Runtime leg media: non-SIP packet lane refused");
            return Some(Err(StreamControlError::Authority));
        }
        self.current_established_packet(scope)
    }

    fn current_queued(
        &self,
        scope: &MediaScope<'_>,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        self.current(scope)
    }

    fn current_original_ingress(
        &self,
        scope: &MediaScope<'_>,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        self.current(scope)
    }

    fn current_packet(
        &self,
        scope: &MediaScope<'_>,
        _context: &(dyn Any + Send + Sync),
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        self.current(scope)
    }

    /// Delivery intent to the phone from a participant without a stream yet:
    /// the phone must be able to receive and the source must be a sender in
    /// the same Session gate.
    fn current_participant_receive(
        &self,
        scope: &MediaScope<'_>,
        source: &MediaParticipantSource,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        self.scope(scope)?;
        let table = self.view.current();
        let gate = self.gate_of(&table);
        let source_sends = connect_session_runtime::ConnectionId::new(source.connection.as_str())
            .is_ok_and(|c| table.sends(&c));
        if !gate.downlink
            || !source_sends
            || source.session != self.facts.session
            || source.conversation != self.facts.conversation
        {
            tracing::debug!(target: "connect_service::sip_legs", ?gate, source_sends,
                session = source.session == self.facts.session,
                "Runtime leg media: participant receive refused");
            return Err(StreamControlError::Authority);
        }
        let mut owner = self.owner(gate)?;
        owner.receive_media.clear();
        Ok(Box::new(Lease {
            policy: PolicyRef {
                facts: self.facts.clone(),
                view: self.view.clone(),
                live: self.live.clone(),
                proof: self.proof.load_full(),
                slot: self.proof.clone(),
            },
            owner,
            epoch: Arc::new(LegEpoch {
                live: self.live.clone(),
                view: self.view.clone(),
                attachment: self.facts.attachment.clone(),
                uplink: false,
            }),
        }))
    }

    /// Control under the leg's own held invocation: only its initial
    /// stream setup (initialize, then the one audio stream from nothing).
    fn current_control(
        &self,
        scope: &MediaScope<'_>,
        intent: &MediaControlIntent<'_>,
        held: &(dyn Any + Send + Sync),
    ) -> ControlResult<MediaControl> {
        let invocation = held
            .downcast_ref::<LegInvocation>()
            .filter(|i| std::ptr::eq(self, Arc::as_ptr(&i.policy)))
            .ok_or_else(|| {
                tracing::debug!(target: "connect_service::sip_legs",
                    leg_invocation = held.is::<LegInvocation>(), "Runtime leg media: held refused");
                StreamControlError::Authority
            })?;
        let allowed = match intent {
            MediaControlIntent::Initialize => true,
            MediaControlIntent::Change {
                expected,
                desired,
                replace,
            } => *expected == 0 && **desired == [Self::desired()] && replace.is_empty(),
            _ => false,
        };
        if !allowed {
            tracing::debug!(target: "connect_service::sip_legs", initialize = matches!(intent, MediaControlIntent::Initialize), "Runtime leg media: control intent refused");
            return Err(StreamControlError::Authority);
        }
        MediaControl::new(
            Box::new(self.lease(scope)?),
            invocation.cancel.clone(),
            invocation.deadline,
        )
    }

    /// A SIP leg has no reliable data channel.
    fn current_data(
        &self,
        _scope: &MediaScope<'_>,
        _data: &rvoip_core::staged_streams::reliable_data::StagedData,
        _held: Option<&(dyn Any + Send + Sync)>,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        Err(StreamControlError::Unsupported)
    }
}

/// The held invocation for a leg's own media control.
#[derive(Clone)]
pub(crate) struct LegInvocation {
    policy: Arc<RuntimeLegPolicy>,
    cancel: CancellationToken,
    deadline: tokio::time::Instant,
}

/// Participant control for the leg's admission into the Core conference.
#[derive(Clone)]
pub(crate) struct LegControl {
    policy: Arc<RuntimeLegPolicy>,
}

impl ParticipantControlLease for LegControl {
    fn current(
        &self,
        scope: &ParticipantScope<'_>,
    ) -> Result<ParticipantAuthority, ParticipantControlError> {
        let p = &self.policy;
        let f = &p.facts;
        let admits_leg = matches!(
            &scope.mutation.change,
            ParticipantChange::Admit { connection, role_override }
                if connection == &f.connection
                    && role_override.as_ref().is_none_or(|r| r == f.owner.member.default_role())
        );
        if scope.session != &f.session
            || scope.conversation != &f.conversation
            || scope.mutation.operation_id != f.operation
            || scope.mutation.participant != *f.owner.member.participant()
            || !admits_leg
            || scope.connection_generation.is_some_and(|g| g != 1)
            || !reliable_data::same_credential(scope.principal, &f.principal)
        {
            tracing::debug!(target: "connect_service::sip_legs",
                session = scope.session == &f.session,
                conversation = scope.conversation == &f.conversation,
                operation = scope.mutation.operation_id == f.operation,
                participant = scope.mutation.participant == *f.owner.member.participant(),
                admits_leg, generation = ?scope.connection_generation,
                credential = reliable_data::same_credential(scope.principal, &f.principal),
                "Runtime leg control: scope refused");
            return Err(ParticipantControlError::Authority);
        }
        let gate = p.admission_gate();
        if !gate.uplink && !gate.downlink {
            tracing::debug!(target: "connect_service::sip_legs", "Runtime leg control: gate closed");
            return Err(ParticipantControlError::Authority);
        }
        Ok(ParticipantAuthority {
            actor: f.owner.member.clone(),
            target: f.owner.member.clone(),
            endpoint: Some(f.owner.endpoint.clone()),
            may_send_audio: gate.uplink,
            may_receive_audio: gate.downlink,
            confirmation_required: false,
            confirmed_generation: None,
        })
    }
}

/// The held invocation for a leg's admission into the Core conference
/// (`activate_initial_participant_with_held`,
/// `commit_staged_participant_with_held`), dispatched by the canonical
/// participant policy.
#[derive(Clone)]
pub(crate) struct LegAdmission {
    pub(crate) control: LegControl,
    pub(crate) cancel: CancellationToken,
    pub(crate) deadline: tokio::time::Instant,
}

impl LegInvocation {
    /// Participant control for Core's final admission step, which holds the
    /// invocation the media setup returned (the old leg's `MediaInvocation`).
    pub(crate) fn control(
        &self,
        scope: &ParticipantScope<'_>,
    ) -> Result<ParticipantControl, ParticipantControlError> {
        let control = self.policy.control();
        control.current(scope)?;
        ParticipantControl::new(Box::new(control), self.cancel.clone(), self.deadline)
    }
}

impl LegAdmission {
    pub(crate) fn control(
        &self,
        scope: &ParticipantScope<'_>,
    ) -> Result<ParticipantControl, ParticipantControlError> {
        self.control.current(scope)?;
        ParticipantControl::new(
            Box::new(self.control.clone()),
            self.cancel.clone(),
            self.deadline,
        )
    }
}

#[cfg(test)]
#[path = "media_tests.rs"]
mod tests;
