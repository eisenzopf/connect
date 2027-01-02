//! Only a signed fresh preparation AND a committed device signal can
//! create this lease. Neither history nor a caller-supplied record can.
use super::*;
use crate::peer_authority::connection_projection::PreparedSource;
use crate::{Actor, PreparedOffer, VerifiedEndpoint};
use connect_durable::{OfferDispatch, OperationRecord, OperationState};
use connect_protocol::provisioning::EndpointTransport;
use std::sync::atomic::{AtomicU8, Ordering};

mod audience;
mod successor;
use audience::Audience;
mod catalog;
mod control;
mod control_origin;
mod credential;
mod flow;
mod held;
pub(crate) use held::{
    connection_participant, held_by, held_connection, held_port_ended, held_port_live,
    held_port_was_ready, hidden_preparation,
};
pub(super) use held::{held_occupant, held_slot, installed_roster, receiver_revision};
mod private_scope;
pub(super) use private_scope::{
    attach_audience_keys, attach_private_key, attach_private_keys, require_private_scope,
    require_signal_scope,
};
mod selection;
pub(crate) use selection::appearance;
mod selector;
mod signed;
mod streams;
mod transport;
pub(in crate::peer_authority) use transport::session_owned;
mod wake;
pub use control::{PreparedControl, RuntimeCodecTarget};
pub(super) use selector::Selector;
mod control_slot;
pub use control_slot::{AnsweredOffer, ControlSlot};
pub(super) use successor::{SignedRole, Successor};

const PENDING: u8 = 0;
const READY: u8 = 1;
const RETIRED: u8 = 2;

pub(super) struct Active {
    installation: Weak<InstallationOwnership>,
    pub(super) record: String,
    // This connection first, then each one the same person replaced with it.
    slot: Arc<[String]>,
    // Frozen by publication, never reconstructed from an operation lookup.
    ready_sequence: std::sync::OnceLock<i64>,
    ready_streams: std::sync::OnceLock<Arc<[String]>>,
    actor: Actor,
    signed: Option<Box<signed::Live>>,
    view: PeerConnectionProjection,
    endpoint: Arc<VerifiedEndpoint>,
    credentials: RuntimeCredentialWitness,
    generation: crate::runtime_membership::Generation,
    presence: Arc<crate::runtime_membership::Presence>,
    scopes: Arc<[AuthorityScope]>,
    until: i64,
    phase: Arc<AtomicU8>,
    phase_changed: Arc<event_listener::Event>,
    credential_epoch: u64,
    credential_phase: AtomicU8,
    // The original physical registration may still be reporting a cut after
    // a signer refresh and even after removal from the connection registry.
    // Only a committed renewal replaces its negative liveness witness.
    renewed_physical: Arc<std::sync::Mutex<Option<RuntimeCredentialWitness>>>,
    admission: crate::runtime_membership::Generation,
    // The consultation controller can veto a pending negotiation. Once the
    // slot is confirmed the current pair or handoff authorizes media.
    pending_controller: Option<RuntimeCredentialWitness>,
    stream_revision: std::sync::atomic::AtomicU64,
    revision_changed: Arc<event_listener::Event>,
    catalog: arc_swap::ArcSwapOption<catalog::Current>,
    control: std::sync::Mutex<control_slot::ControlState>,
    // The same physical streams under every later credential. Changed only
    // while `control` is held, together with the stream revision.
    streams: Arc<std::sync::Mutex<streams::Ledger>>,
    audience: Audience,
    // The topology in which this member first offered publicly. Every later
    // device keeps it, because a move doesn't make anybody a newcomer.
    joined: Option<u64>,
    topology_floor: std::sync::OnceLock<u64>,
    first_flow: std::sync::OnceLock<Box<NativeConnectionFlowFact>>,
}

impl Drop for Active {
    fn drop(&mut self) {
        // Negative observers deliberately hold only Weak<Active>.
        self.phase_changed.notify(usize::MAX);
    }
}

/// The streams a device itself reported ready, as its saved result holds
/// them. One rule for a connection that was offered and for one that took a
/// call over: only these can be the source of a data message.
pub(super) fn reported_streams(readiness: &serde_json::Value) -> Result<Vec<String>> {
    serde_json::from_value(readiness["streams"].clone()).map_err(|_| Error::storage())
}

impl Active {
    pub(super) fn data_ready(&self) -> bool {
        self.phase.load(Ordering::Acquire) == READY && self.current() && self.presence.active()
    }
    pub(super) fn ready_sequence(&self) -> Result<i64> {
        self.ready_sequence
            .get()
            .copied()
            .filter(|_| {
                self.phase.load(Ordering::Acquire) == READY
                    && self.current()
                    && self.presence.active()
            })
            .ok_or_else(Error::forbidden)
    }
    pub(super) fn actor(&self) -> &Actor {
        &self.actor
    }
    pub(super) fn keys(
        &self,
    ) -> impl Iterator<Item = &crate::media_authorization::established::Key> {
        self.credentials.dependencies()
    }
    pub(super) fn lifetime(&self) -> (&[AuthorityScope], i64) {
        (&self.scopes, self.credentials.deadline())
    }
    pub(super) fn current(&self) -> bool {
        self.valid(self.media_credential())
    }
    /// It was published as ready, whatever became of it since.
    fn was_ready(&self) -> bool {
        self.ready_streams.get().is_some()
    }
    /// This connection was ended or withdrawn. It never comes back.
    pub(super) fn retired(&self) -> bool {
        self.phase.load(Ordering::Acquire) == RETIRED
    }
    /// The person, device or credential behind this connection lost its
    /// authority. An ordinary disconnect alone does not make this true.
    fn fenced(&self) -> bool {
        !self.custody_credential(READY).current()
            || !self.generation.current()
            || self.endpoint.withdrawn()
    }
    pub(super) fn exact_credential_current(&self) -> bool {
        self.valid(&self.credentials)
    }
    fn media_credential(&self) -> &RuntimeCredentialWitness {
        if self.phase.load(Ordering::Acquire) == READY
            && self.credential_phase.load(Ordering::Acquire) == READY
        {
            if let Some(media) = self.signed.as_ref().and_then(|s| s.media.as_ref()) {
                return media;
            }
        }
        &self.credentials
    }
    // A pending negotiation is always fenced by its whole admission. Only a
    // published, directly signed listener has a separate physical lifetime.
    fn custody_credential(&self, phase: u8) -> &RuntimeCredentialWitness {
        if phase == READY && self.credential_phase.load(Ordering::Acquire) == READY {
            if let Some(credential) = self.signed.as_ref().and_then(|s| s.physical.as_ref()) {
                return credential;
            }
        }
        &self.credentials
    }
    fn physical_current(&self) -> bool {
        self.valid(self.custody_credential(self.phase.load(Ordering::Acquire)))
    }
    fn valid(&self, credential: &RuntimeCredentialWitness) -> bool {
        self.credential_phase.load(Ordering::Acquire) != RETIRED
            && credential.current()
            && self.generation.current()
            && !self.endpoint.withdrawn()
            && match self.phase.load(Ordering::Acquire) {
                PENDING => {
                    self.admission.current()
                        && crate::now() < self.until
                        && self
                            .pending_controller
                            .as_ref()
                            .is_none_or(RuntimeCredentialWitness::current)
                }
                READY => true,
                _ => false,
            }
    }

    fn view(self: &Arc<Self>) -> Result<PeerConnectionProjection> {
        if !self.current() {
            return Err(Error::forbidden());
        }
        self.project_view()
    }

    pub(super) fn signal_facts(
        self: &Arc<Self>,
    ) -> Result<(PeerConnectionProjection, Vec<AuthorityScope>, i64)> {
        if self.phase.load(Ordering::Acquire) != READY || !self.physical_current() {
            return Err(Error::forbidden());
        }
        Ok((
            self.project_view()?,
            self.scopes.to_vec(),
            self.credentials.deadline(),
        ))
    }

    fn project_view(self: &Arc<Self>) -> Result<PeerConnectionProjection> {
        let mut view = self.view.clone();
        let role = self.presence.project(&mut view)?;
        view.session_lifetime = SessionLifetime(Some(Arc::downgrade(self)), Some(role));
        // The signed profile isolates this port until a handoff gives it the
        // call. From then on it is in a call like any other port.
        view.handoff_preparation &= !self.seated()?;
        if self.phase.load(Ordering::Acquire) == READY {
            view.connection.state = "ready".into();
            view.connection.revision = view.connection.revision.max(1);
            if let Some(floor) = self.topology_floor.get() {
                view.session.session.topology_revision =
                    view.session.session.topology_revision.max(*floor);
            }
        } else {
            // It is completed as it was offered. A medium or a codec chosen
            // for the call since then is for later offers.
            let offered = &self.view.session.session;
            let now = &mut view.session.session;
            now.media.clone_from(&offered.media);
            now.codec_preferences.clone_from(&offered.codec_preferences);
        }
        Ok(view)
    }

    fn seated(&self) -> Result<bool> {
        if !self.view.handoff_preparation {
            return Ok(false);
        }
        let owner = self.installation.upgrade().ok_or_else(Error::forbidden)?;
        crate::runtime_membership::topology::attempts::occupancy::seated(
            &owner,
            &self.view.connection.session_id,
            &self.view.runtime_connection_id,
        )
    }

    /// Facts for media. Its signer must hold the right to media now: a renewal
    /// or a step-up may have left the connection a credential for signals only.
    pub(super) fn facts(
        self: &Arc<Self>,
    ) -> Result<(PeerConnectionProjection, Vec<AuthorityScope>, i64)> {
        self.actor.require("connection.offer")?;
        self.presence_facts()
    }

    /// Facts of the connection itself, never a grant for media.
    pub(super) fn presence_facts(
        self: &Arc<Self>,
    ) -> Result<(PeerConnectionProjection, Vec<AuthorityScope>, i64)> {
        let view = self.view()?;
        let expires = self.credentials.deadline();
        let deadline = if view.connection.state == "preparing" {
            expires.min(self.until)
        } else {
            expires
        };
        Ok((view, self.scopes.to_vec(), deadline))
    }
}

/// Physical custody. The operation's journal result remains available after
/// release. Keeping an old origin cannot prolong an abandoned negotiation.
pub struct SessionOfferLease {
    active: Arc<Active>,
    origin: Arc<NativeMediaOrigin>,
    op: connect_durable::OpKey,
    digest: [u8; 32],
    principal: connect_durable::PrincipalKey,
    confirmation: connect_durable::OfferPublication,
}
impl Drop for SessionOfferLease {
    fn drop(&mut self) {
        self.retire();
    }
}

impl SessionOfferLease {
    pub fn origin(&self) -> &Arc<NativeMediaOrigin> {
        &self.origin
    }
    pub fn operation_id(&self) -> &str {
        &self.origin.intent.operation_id
    }
    pub fn expires_at(&self) -> i64 {
        self.active.until
    }
    pub fn credentials(&self) -> &RuntimeCredentialWitness {
        &self.active.credentials
    }
    pub fn retire(&self) {
        let mut changed = false;
        let mut retire = || {
            changed = self.active.phase.swap(RETIRED, Ordering::AcqRel) != RETIRED;
        };
        if let Some(owner) = self.origin.owner.upgrade() {
            owner.session_offers.remove(&self.origin, retire)
        } else {
            retire()
        }
        // Never run a dependent waker under the Session roster lock.
        if changed {
            self.announced();
            self.active.phase_changed.notify(usize::MAX);
        }
    }

    /// How each stream ended, for the one record of this release. Call it
    /// after `retire`, when no later control can be dispatched.
    pub fn ended_streams(&self) -> Result<Vec<connect_durable::device_ledger::EndedStream>> {
        let _control = self.active.control.lock().map_err(|_| Error::storage())?;
        Ok(self.active.streams()?.ended())
    }

    pub fn current(&self) -> bool {
        self.active.current()
            && self
                .origin
                .owner
                .upgrade()
                .is_some_and(|owner| owner.current())
    }

    pub fn candidate(&self) -> Result<Arc<RuntimeCandidate>> {
        if !self.current()
            || self.active.phase.load(Ordering::Acquire) != PENDING
            || !session_owned(&self.active.endpoint.transport)
        {
            return Err(Error::forbidden());
        }
        let mut credentials = self.active.credentials.clone();
        credentials.limit_expiry(self.active.until);
        Ok(Arc::new(RuntimeCandidate {
            origin: self.origin.clone(),
            endpoint: self.active.endpoint.clone(),
            credentials,
        }))
    }

    /// Caller has observed actual Core readiness and joined the exact
    /// successful writer job. No public command may set a physical phase.
    pub fn publish_ready(&self, record: &OperationRecord) -> Result<()> {
        self.publish_ready_with(record, None)
    }

    /// The bindings come from the same Core commit as the readiness. Without
    /// them the connection is ready, but its streams stay undescribed.
    pub fn publish_ready_with(
        &self,
        record: &OperationRecord,
        bindings: Option<&[connect_protocol::native_streams::CodecBinding]>,
    ) -> Result<()> {
        if !self.current()
            || record.op != self.op
            || record.owner != self.principal
            || record.operation_id != self.origin.intent.operation_id.as_bytes()
            || record.digest != self.digest
            || record.state != OperationState::Succeeded
            || record.command != connect_durable::Command::ConnectionOffer
            || record.source.as_deref().is_none_or(|source| {
                source.connection_id.as_deref() != Some(self.origin.connection_id())
            })
            || record.outcome.is_none()
        {
            return Err(Error::forbidden());
        }
        let ready_sequence = self
            .confirmation
            .consume_with_ready(record)
            .map_err(|_| Error::forbidden())?;
        let details = record
            .outcome
            .as_deref()
            .and_then(|data| serde_json::from_slice::<serde_json::Value>(data).ok())
            .ok_or_else(Error::storage)?;
        require_private_readiness(self.active.view.private_consultation.as_deref(), &details)?;
        let streams = reported_streams(&details)?;
        let stream_revision = details["stream_revision"]
            .as_u64()
            .filter(|v| *v > 0)
            .ok_or_else(Error::storage)?;
        let owner = self.origin.owner.upgrade().ok_or_else(Error::forbidden)?;
        if let Some(parent) = self.active.view.private_consultation.as_deref() {
            crate::transitions::private_execution::candidate::bind(
                &owner,
                parent,
                &self.origin,
                self.op,
            )?;
        }
        owner.session_offers.publish(&self.origin, None, || {
            if !self.current() {
                return Err(Error::forbidden());
            }
            if let Some(seq) = ready_sequence {
                self.active
                    .ready_sequence
                    .set(seq)
                    .map_err(|_| Error::forbidden())?;
            }
            self.active
                .ready_streams
                .set(streams.into())
                .map_err(|_| Error::forbidden())?;
            self.active
                .stream_revision
                .compare_exchange(0, stream_revision, Ordering::AcqRel, Ordering::Acquire)
                .map_err(|_| Error::forbidden())?;
            if let Some(bindings) = bindings {
                self.active
                    .streams()?
                    .start(stream_revision, self.origin.generation(), bindings);
            }
            self.active
                .phase
                .compare_exchange(PENDING, READY, Ordering::AcqRel, Ordering::Acquire)
                .map(|_| ())
                .map_err(|_| Error::forbidden())
        })?;
        self.announced();
        self.active.phase_changed.notify(usize::MAX);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn settle_elsewhere_for_test(&self, others: &[String]) {
        let owner = self.origin.owner.upgrade().unwrap();
        let cid = self.origin.conversation_id();
        let offers = &owner.session_offers;
        offers.settle_elsewhere_for_test(cid, others, &self.active);
    }

    fn announced(&self) {
        if let Some(owner) = self.origin.owner.upgrade() {
            let cid = self.origin.conversation_id();
            owner.session_offers.announced(cid, &self.active);
        }
    }
}

fn require_signal(
    store: &Store,
    prepared: &PreparedOffer,
    proof: &PeerAuthorityGuard,
    signal: &OfferDispatch<'_>,
) -> Result<()> {
    let source = signal.source();
    let original = source.offer().ok_or_else(Error::forbidden)?;
    let view = prepared.view();
    let signed = prepared.intent();
    let actor = &view.session.actor;
    let until = signal.expires_at();
    let mut request = [0u8; 32];
    hex::decode_to_slice(prepared.digest()?, &mut request).map_err(|_| Error::storage())?;
    let matched = proof
        ._owner
        .session_writer
        .get()
        .and_then(|bound| bound.durable.upgrade())
        .is_some_and(|w| signal.issued_by(&w));
    if !matched
        || !signal.open()
        || signal.operation_id() != signed.operation_id.as_bytes()
        || signal.journal() != view.session.conversation_k
        || prepared.keys() != Some((signal.owner().tenant().get(), signal.owner().get()))
        || source.conversation_id != signed.conversation_id
        || source.session_id != signed.session_id
        || source.expected_revision != signed.expected_revision
        || source.connection_id.as_deref() != Some(&signed.connection_id)
        || original.actor_participant_id != actor.participant_id
        || original.actor_epoch != actor.membership_epoch
        || original.initiator_identity != actor.identity_id
        || *signal.digest()
            != connect_durable::offer_audience_digest(&request, prepared.recipients())
        || until % 1000 != 0
        || until / 1000 > proof.expires_at()
        || until / 1000 <= crate::now()
    {
        return Err(Error::forbidden());
    }
    prepared.check_session_admission(store, proof)
}

impl Store {
    pub fn session_offer_lease(
        &self,
        prepared: &PreparedOffer,
        proof: &PeerAuthorityGuard,
        signal: OfferDispatch<'_>,
    ) -> Result<SessionOfferLease> {
        require_signal(self, prepared, proof, &signal)?;
        let PreparedSource::Session(plan) = &prepared.preparation else {
            return Err(Error::forbidden());
        };
        let issuer = proof.offer_issuer.as_deref().ok_or_else(Error::forbidden)?;
        let view = prepared.view();
        let scopes = proof._scopes.read_scopes();
        let active = Arc::new(Active {
            installation: Arc::downgrade(&proof._owner),
            record: signal.record_id(),
            slot: [view.connection.connection_id.clone()].into(),
            ready_sequence: Default::default(),
            ready_streams: Default::default(),
            actor: issuer.actor.clone(),
            signed: signed::Live::capture(issuer, proof, &plan.credentials)?,
            view: view.clone(),
            endpoint: plan.endpoint.clone(),
            credentials: plan.credentials.clone(),
            generation: plan.presence.life.clone(),
            presence: plan.presence.clone(),
            scopes: scopes.into(),
            until: signal.expires_at() / 1000,
            phase: Arc::new(AtomicU8::new(PENDING)),
            phase_changed: Arc::new(event_listener::Event::new()),
            credential_epoch: 0,
            credential_phase: AtomicU8::new(READY),
            renewed_physical: Default::default(),
            admission: plan.generation.clone(),
            pending_controller: plan.controller.clone(),
            stream_revision: Default::default(),
            revision_changed: Default::default(),
            catalog: Default::default(),
            control: Default::default(),
            streams: Default::default(),
            audience: Audience::Offer(prepared.audience()?),
            joined: Some(view.session.session.topology_revision),
            topology_floor: Default::default(),
            first_flow: Default::default(),
        });
        if view.handoff_preparation {
            proof._owner.session_offers.hide(
                &view.connection.connection_id,
                registry::HiddenPreparation {
                    session: view.connection.session_id.clone(),
                    participant: view.connection.participant_id.clone(),
                    epoch: view.connection.membership_epoch,
                    runtime: view.runtime_connection_id.clone(),
                },
            )?;
        }
        let binding = PeerAuthorityRequest {
            credentials: vec![active.actor.credential_id.clone()],
            device: proof.request.device.clone(),
            key_id: proof.request.key_id.clone(),
            algorithm: proof.request.algorithm.clone(),
            command: PeerCommand::Binding,
        };
        let origin = Arc::new(NativeMediaOrigin {
            attempt: NativeMediaAdmission::Session(active.clone()),
            owner: Arc::downgrade(&proof._owner),
            binding,
            intent: prepared.intent().clone(),
            endpoint_id: view.connection.endpoint_id.clone(),
            participant_id: view.connection.participant_id.clone(),
            membership_epoch: view.connection.membership_epoch,
            generation: view.connection.generation,
            runtime_connection_id: view.runtime_connection_id.clone(),
            public_key: plan.public_key.clone(),
            expires_at: prepared.expires_at(),
            credential_epoch: 0,
            rtp_credential_projection: None,
            metadata: snapshot::new_metadata(),
            snapshot_hints: native_snapshot_hints(
                &view.connection.conversation_id,
                &active.actor.identity_id,
                &view.connection.connection_id,
            )?,
        });
        if !signal.open() || !active.current() {
            return Err(Error::forbidden());
        }
        let lease = SessionOfferLease {
            active,
            origin,
            op: signal.op(),
            principal: signal.owner(),
            confirmation: signal.publication(),
            digest: *signal.digest(),
        };
        proof._owner.session_offers.expect(
            lease.origin.conversation_id(),
            &lease.active,
            signal.publication(),
        )?;
        Ok(lease)
    }
}

mod read;
pub use read::SessionLifetime;
impl NativeMediaOrigin {
    /// Liveness for teardown and named-signal reauthorization only. Never
    /// use this as a media, stream control, or publication grant.
    pub fn session_offer_custody(&self) -> Option<bool> {
        self.session_active()
            .map(|a| self.credential_matches() && a.physical_current())
    }
    pub fn session_offer_live(&self) -> Option<bool> {
        self.session_active()
            .map(|a| self.credential_matches() && a.current())
    }
    /// Whether revocation, not a disconnect, took this connection's authority.
    /// It stays readable after the connection retired.
    pub fn session_offer_fenced(&self) -> bool {
        self.session_active().is_some_and(|active| active.fenced())
    }
    /// Negative evidence only, for a handoff whose physical switch has
    /// already happened. A transport close or membership change alone is
    /// not a withdrawal of this device's signing authority.
    pub fn handoff_credential_fenced(&self) -> bool {
        let Some(active) = self.session_active() else {
            return false;
        };
        if self.rtp_credential_projection.is_some() {
            return false;
        }
        let renewed = active
            .renewed_physical
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let physical = renewed
            .as_ref()
            .unwrap_or_else(|| active.custody_credential(READY));
        !physical.current() || active.endpoint.withdrawn()
    }

    pub(super) fn session_lifetime(&self) -> SessionLifetime {
        SessionLifetime(self.session_active().map(Arc::downgrade), None)
    }
    pub(super) fn session_offer_current(&self) -> bool {
        match &self.attempt {
            NativeMediaAdmission::Session(active) => self.credential_matches() && active.current(),
            NativeMediaAdmission::Runtime(runtime) => {
                self.credential_matches() && runtime.activated.current()
            }
            _ => true,
        }
    }
}

/// Bind the actual confirmed outcome to the registered private offer
/// before publishing READY. The held lifetime then proves this exact mute
/// without retaining or rereading the journal payload at completion.
fn require_private_readiness(parent: Option<&str>, details: &serde_json::Value) -> Result<()> {
    match (parent, details.get("private_consultation")) {
        (None, None) => Ok(()),
        (Some(parent), Some(receipt))
            if details.get("handoff_preparation").is_none()
                && receipt.as_object().is_some_and(|fields| fields.len() == 3)
                && receipt["profile"] == "connect-private-audio-v1"
                && receipt["operation_record_id"] == parent
                && receipt["prepared_muted"] == true =>
        {
            Ok(())
        }
        _ => Err(Error::forbidden()),
    }
}

#[test]
fn private_publication_requires_the_exact_muted_parent_before_completion() {
    use serde_json::json;
    let valid = json!({"private_consultation": {
        "profile":"connect-private-audio-v1", "operation_record_id":"consult", "prepared_muted":true
    }});
    let check = |v: &serde_json::Value| require_private_readiness(Some("consult"), v);
    assert!(check(&valid).is_ok());
    assert!(require_private_readiness(None, &valid).is_err());
    assert!(check(&json!({})).is_err());
    assert!(require_private_readiness(Some("other"), &valid).is_err());
    let mut invalid = valid.clone();
    invalid["private_consultation"]["prepared_muted"] = false.into();
    assert!(check(&invalid).is_err());
    let mut invalid = valid;
    invalid["handoff_preparation"] = json!({"prepared_muted": true});
    assert!(check(&invalid).is_err());
}
