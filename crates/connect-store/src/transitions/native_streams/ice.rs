//! Exact private ICE negotiation custody. This module never calls an engine.
use super::*;
use crate::protected_sdp::{
    ice::{evidence, proposal_scope, protect_proposal, Binding, Evidence},
    journal::{Address, Change, Origin, Receipt, Source, State},
    offer_scope, Vault,
};
use connect_protocol::{provisioning::EndpointTransport, webrtc_ice_restart as wire};

pub struct NativeIceRestart {
    expected: u64,
    previous: String,
    proposed: String,
    local: Option<String>,
    answer: Option<String>,
}
impl std::fmt::Debug for NativeIceRestart {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeIceRestart(redacted)")
    }
}
impl NativeIceRestart {
    pub fn expected_generation(&self) -> u64 {
        self.expected
    }
    pub fn previous_remote_offer(&self) -> &str {
        &self.previous
    }
    pub fn proposed_remote_offer(&self) -> &str {
        &self.proposed
    }
    pub fn previous_local_answer(&self) -> Option<&str> {
        self.local.as_deref()
    }
    pub fn answer(&self) -> Option<&str> {
        self.answer.as_deref()
    }
}
impl NativeStreamLease {
    pub fn ice_restart(&self) -> Option<&NativeIceRestart> {
        self.ice_restart.as_ref()
    }
}
fn sdp(value: &str) -> Result<()> {
    if !value.starts_with("v=0\r\n") || value.len() > wire::MAX_SDP_BYTES || value.contains('\0') {
        return Err(invalid());
    }
    Ok(())
}
use crate::runtime_membership::Generation;
use std::sync::Arc;

impl From<Evidence> for NativeIceRestart {
    fn from(held: Evidence) -> Self {
        Self {
            expected: held.expected,
            previous: held.previous,
            proposed: held.proposed,
            local: held.local,
            answer: held.answer,
        }
    }
}

fn verify(proof: &PeerAuthorityGuard, membership: &Generation) -> Result<()> {
    if !proof.current() || !membership.current() {
        return Err(Error::forbidden());
    }
    Ok(())
}

fn lookup(
    c: &Connection,
    store: &Store,
    credential: &str,
    proof: &PeerAuthorityGuard,
    objects: &Vault,
) -> Result<Option<(Arc<Receipt>, Generation)>> {
    store.require_peer_source(c, proof, credential)?;
    let actor = actor_from_connection(c, credential)?;
    let wire = intent(proof)?;
    if !wire.is_ice_restart() {
        return Err(Error::forbidden());
    }
    let Some(r) = objects.ice.find(&actor.identity_id, &wire.operation_id)? else {
        return Ok(None);
    };
    let b = &r.source.binding;
    let (scopes, membership) = r.authorize(c, &actor)?;
    if !store.authority_covers(Store::peer_scopes(proof), &scopes)
        || objects.ice_peer(credential, proof)? != r.source.peer
    {
        return Err(Error::forbidden());
    }
    if stored_intent(store, &b.tenant, &b.owner, wire)?.0 != b.digest {
        return Err(conflict());
    }
    verify(proof, &membership)?;
    Ok(Some((r, membership)))
}

pub(super) fn record(
    c: &Connection,
    store: &Store,
    credential: &str,
    proof: &PeerAuthorityGuard,
) -> Result<Option<OperationRecord>> {
    let objects = store.ice_vault()?;
    let Some((r, membership)) = lookup(c, store, credential, proof, &objects)? else {
        return Ok(None);
    };
    let view = r.view()?;
    verify(proof, &membership)?;
    Ok(Some(view))
}

fn announce(store: &Store, r: &Receipt, view: &OperationRecord) {
    store.announce_runtime_operation(
        &r.source.binding.owner,
        &view.operation_id,
        &view.record_id,
        view.state.as_str(),
        view.revision,
        false,
    );
}

pub(super) fn admit(
    store: &Store,
    credential: &str,
    proof: &PeerAuthorityGuard,
) -> Result<OperationRecord> {
    let objects = store.ice_vault()?;
    let wire = intent(proof)?;
    let c = store.connection()?;
    if let Some(view) = record(&c, store, credential, proof)? {
        return Ok(view);
    }
    let actor = actor_from_connection(&c, credential)?;
    let tenant = authority::tenant(&c, &actor)?;
    let owner = actor.identity_id.clone();
    if rows::find(&c, &tenant, &owner, &wire.operation_id)?.is_some() {
        return Err(conflict());
    }
    crate::operations::reject_control_id(&c, &actor, &wire.operation_id)?;
    let parent = store.native_stream_projection_at(&c, &actor, proof)?;
    if parent.connection.endpoint_transport != EndpointTransport::Webrtc {
        return Err(Error::new(
            "unsupported-media-profile",
            "ICE restart requires the original WebRTC peer",
        ));
    }
    if wire.expected_revision != Some(parent.stream_revision) {
        return Err(conflict());
    }
    let lifetime = parent.connection.session_lifetime.clone();
    let (resources, parent_expiry, origin) =
        if let Some((resources, expiry)) = lifetime.ice_parent()? {
            (resources, expiry, Origin::Session)
        } else {
            let (resources, expiry, anchor) =
                crate::transitions::native_command::parent::ice(&c, &parent.parent_record_id)?;
            (resources, expiry, Origin::Direct(anchor))
        };
    let runtime = store.require_runtime_owner()?;
    let d = runtime
        .session_directories
        .live(&wire.conversation_id)?
        .filter(|d| d.current() && !d.closed && d.tenant == tenant)
        .ok_or_else(Error::forbidden)?;
    let m = d.resolve(&owner)?;
    let connection = &parent.connection.connection;
    if m.member.identity_id != owner
        || m.member.participant_id != connection.participant_id
        || m.member.membership_epoch != connection.membership_epoch
        || !m.member.active
    {
        return Err(Error::forbidden());
    }
    let membership = runtime.memberships.signal_issuer(
        &actor,
        &wire.conversation_id,
        &wire.session_id,
        &connection.participant_id,
        connection.membership_epoch,
    )?;
    let address = Address {
        tenant: d.tenant_k,
        actor: m.principal_k,
        conversation: d.conversation_k,
    };
    let created = crate::now();
    let expires = (created + 30).min(proof.expires_at()).min(parent_expiry);
    if expires <= created {
        return Err(Error::forbidden());
    }
    let record = format!("opr_{}", uuid::Uuid::new_v4());
    let hash = stored_intent(store, &tenant, &owner, wire)?.0;
    let generation = connection.generation;
    let update = wire::parse_update(&wire.payload)?;
    let expected = update.details.expected_ice_generation;
    let (previous_scope, previous) = match objects.ice.head(&parent.parent_record_id)? {
        Some(last) => {
            let prior = &last.source.binding;
            if prior.expected + 1 != expected
                || prior.generation != generation
                || prior.connection != wire.connection_id
                || last.source.peer != objects.ice_peer(credential, proof)?
                || last.source.runtime != store.runtime_epoch()
                || last.source.core_connection != parent.connection.runtime_connection_id
            {
                return Err(conflict());
            }
            let held = last.evidence(&objects)?;
            if held.answer.is_none() {
                return Err(Error::storage());
            }
            wire::validate_restart_candidate(&held.proposed, &update.details.setup.sdp)?;
            (prior.scope(), prior.proposed.clone())
        }
        None => {
            if expected != 0 {
                return Err(conflict());
            }
            let remote = parent.connection.offer["substrate_setup"]["sdp"]
                .as_str()
                .ok_or_else(Error::storage)?;
            wire::validate_restart_candidate(remote, &update.details.setup.sdp)?;
            let scope = offer_scope(
                &owner,
                &parent.parent_operation_id,
                &wire.conversation_id,
                &wire.session_id,
                &wire.connection_id,
            );
            let reference = crate::protected_sdp::parent::Object::ice_original(
                &objects,
                &scope,
                remote,
                matches!(origin, Origin::Direct(_)),
            )?;
            (scope, reference)
        }
    };
    let scope = proposal_scope(
        &tenant,
        &owner,
        &record,
        &hash,
        &parent.parent_record_id,
        generation,
    );
    let (retained, proposed) = protect_proposal(&objects, &scope, wire)?;
    let source = Source {
        origin,
        binding: Binding {
            tenant,
            owner,
            record,
            digest: hash,
            parent: parent.parent_record_id,
            generation,
            operation: wire.operation_id.clone(),
            conversation: wire.conversation_id.clone(),
            session: wire.session_id.clone(),
            connection: wire.connection_id.clone(),
            revision: parent.stream_revision,
            intent: serde_json::from_str(&retained).map_err(|_| Error::storage())?,
            attempt: None,
            effect: None,
            runtime: None,
            expected,
            previous,
            proposed,
            local: None,
            answer: None,
        },
        parent_operation: parent.parent_operation_id,
        previous_scope,
        participant: connection.participant_id.clone(),
        epoch: connection.membership_epoch,
        resources,
        runtime: store.runtime_epoch().into(),
        core_connection: parent.connection.runtime_connection_id,
        peer: objects.ice_peer(credential, proof)?,
        created,
        expires,
    };
    verify(proof, &membership)?;
    objects
        .ice
        .reserve(&source, &lifetime, store.limits().operation_receipts)?;
    drop(c);
    let live = membership.clone();
    let slot = lifetime.clone();
    let r = objects
        .ice
        .admit(store, &objects, source, address, lifetime, move || {
            live.current() && slot.ice_current() && d.current() && crate::now() < expires
        })?;
    let view = r.view()?;
    announce(store, &r, &view);
    verify(proof, &membership)?;
    Ok(view)
}

fn live(
    store: &Store,
    c: &Connection,
    credential: &str,
    proof: &PeerAuthorityGuard,
    r: &Receipt,
) -> Result<crate::NativeStreamProjection> {
    let actor = actor_from_connection(c, credential)?;
    let p = store.native_stream_projection_at(c, &actor, proof)?;
    let s = &r.source;
    let b = &s.binding;
    if s.runtime != store.runtime_epoch()
        || crate::now() >= s.expires
        || p.parent_record_id != b.parent
        || p.parent_operation_id != s.parent_operation
        || p.connection.endpoint_transport != EndpointTransport::Webrtc
        || p.connection.connection.connection_id != b.connection
        || p.connection.connection.conversation_id != b.conversation
        || p.connection.connection.session_id != b.session
        || p.connection.connection.participant_id != s.participant
        || p.connection.connection.membership_epoch != s.epoch
        || p.connection.connection.generation != b.generation
        || p.connection.runtime_connection_id != s.core_connection
        || p.stream_revision != b.revision
        || p.connection.session_lifetime != r.lifetime
    {
        return Err(Error::forbidden());
    }
    Ok(p)
}

pub(super) fn begin(
    store: &Store,
    credential: &str,
    proof: &PeerAuthorityGuard,
) -> Result<Option<(NativeStreamLease, OperationRecord)>> {
    let objects = store.ice_vault()?;
    let c = store.connection()?;
    let (r, membership) =
        lookup(&c, store, credential, proof, &objects)?.ok_or_else(Error::forbidden)?;
    if r.view()?.state != OperationState::Accepted {
        return Ok(None);
    }
    live(store, &c, credential, proof, &r)?;
    drop(c);
    let mut state = r.lock()?;
    if state.status != OperationState::Accepted {
        return Ok(None);
    }
    let s = &r.source;
    let b = &s.binding;
    // The pending lease may leave this function only after the generated
    // v3 repair effect is selected and its Start fact is confirmed.
    let attempt = format!("sattempt_{}", uuid::Uuid::new_v4().simple());
    let effect = format!("seffect_{}", uuid::Uuid::new_v4().simple());
    let held = evidence(&objects, b, &s.previous_scope)?;
    let expires = s.expires.min(proof.expires_at());
    let pin = membership.clone();
    let slot = r.lifetime.clone();
    r.advance(
        store,
        &objects,
        &mut state,
        Change::Start {
            attempt: attempt.clone(),
            effect: effect.clone(),
        },
        move || pin.current() && slot.ice_current() && crate::now() < expires,
    )?;
    let view = r.record(&state)?;
    let lease = NativeStreamLease {
        record: b.record.clone(),
        attempt,
        effect,
        runtime: s.runtime.clone(),
        parent: b.parent.clone(),
        connection: b.connection.clone(),
        core_connection: s.core_connection.clone(),
        generation: b.generation,
        expected_revision: b.revision,
        expires_at: s.expires,
        command: Command::Update,
        requested_revision: Some(b.revision),
        data_message: None,
        quality_interval_ms: None,
        gate_payload: None,
        capability_payload: None,
        ice_restart: Some(held.into()),
    };
    drop(state);
    announce(store, &r, &view);
    verify(proof, &membership)?;
    Ok(Some((lease, view)))
}

fn exact(store: &Store, lease: &NativeStreamLease, state: &State) -> Result<()> {
    let b = &state.binding;
    if lease.ice_restart.is_none()
        || store.runtime_epoch() != lease.runtime
        || b.record != lease.record
        || b.attempt.as_ref() != Some(&lease.attempt)
        || b.effect.as_ref() != Some(&lease.effect)
        || b.runtime.as_ref() != Some(&lease.runtime)
        || b.parent != lease.parent
        || b.connection != lease.connection
        || b.generation != lease.generation
        || b.revision != lease.expected_revision
        || state.blocked
    {
        return Err(Error::forbidden());
    }
    Ok(())
}

pub(super) fn validate(
    store: &Store,
    c: &Connection,
    credential: &str,
    proof: &PeerAuthorityGuard,
    lease: Option<&NativeStreamLease>,
) -> Result<(crate::NativeStreamProjection, i64)> {
    let objects = store.ice_vault()?;
    let (r, membership) =
        lookup(c, store, credential, proof, &objects)?.ok_or_else(Error::forbidden)?;
    let source = live(store, c, credential, proof, &r)?;
    let state = r.lock()?;
    if let Some(lease) = lease {
        exact(store, lease, &state)?;
        if state.status != OperationState::Preparing
            || source.connection.runtime_connection_id != lease.core_connection
        {
            return Err(Error::forbidden());
        }
    } else if state.status != OperationState::Accepted || state.blocked {
        return Err(Error::forbidden());
    }
    verify(proof, &membership)?;
    Ok((source, r.source.expires))
}

pub(super) fn refuse(
    store: &Store,
    credential: &str,
    proof: &PeerAuthorityGuard,
) -> Result<OperationRecord> {
    let objects = store.ice_vault()?;
    let c = store.connection()?;
    let (r, membership) =
        lookup(&c, store, credential, proof, &objects)?.ok_or_else(Error::forbidden)?;
    if r.view()?.state == OperationState::Failed && r.lock()?.attempt_seq.is_none() {
        return r.view();
    }
    live(store, &c, credential, proof, &r)?;
    drop(c);
    let mut state = r.lock()?;
    let pin = membership.clone();
    let expires = r.source.expires.min(proof.expires_at());
    r.advance(store, &objects, &mut state, Change::Refused, move || {
        pin.current() && crate::now() < expires
    })?;
    let view = r.record(&state)?;
    drop(state);
    announce(store, &r, &view);
    verify(proof, &membership)?;
    Ok(view)
}

pub(super) fn settle(
    store: &Store,
    lease: &NativeStreamLease,
    generation: Option<u64>,
    uncertain: bool,
    slot: Option<connect_durable::worker::WriteSlot>,
) -> Result<OperationRecord> {
    let objects = store.ice_vault()?;
    let r = objects.ice.by_record(&lease.record)?;
    let mut state = r.lock()?;
    exact(store, lease, &state)?;
    let change = if uncertain {
        if state.status.terminal() || state.status == OperationState::Unknown {
            return r.record(&state);
        }
        Change::Uncertain
    } else if let Some(generation) = generation {
        let ice = lease.ice_restart.as_ref().ok_or_else(conflict)?;
        let saved = evidence(&objects, &state.binding, &r.source.previous_scope)?;
        if saved.answer.is_none()
            || saved.answer != ice.answer
            || saved.local != ice.local
            || saved.proposed != ice.proposed
            || saved.previous != ice.previous
            || saved.expected + 1 != generation
        {
            return Err(conflict());
        }
        if state.status == OperationState::Completed {
            return r.record(&state);
        }
        Change::Committed(generation)
    } else {
        if state.status == OperationState::Failed {
            return r.record(&state);
        }
        Change::NoEffect
    };
    r.advance_in(store, &objects, &mut state, change, slot, || true)?;
    let view = r.record(&state)?;
    drop(state);
    announce(store, &r, &view);
    Ok(view)
}

impl Store {
    pub fn capture_native_ice_baseline(
        &self,
        lease: &mut NativeStreamLease,
        local: &str,
        remote: &str,
    ) -> Result<()> {
        sdp(local)?;
        sdp(remote)?;
        let ice = lease.ice_restart.as_ref().ok_or_else(conflict)?;
        if remote != ice.previous || ice.local.as_deref().is_some_and(|v| v != local) {
            return Err(conflict());
        }
        wire::validate_negotiated_offer_change(&ice.previous, local, &ice.proposed)?;
        self.capture_ice(lease, local, false)
    }
    pub fn capture_native_ice_answer(
        &self,
        lease: &mut NativeStreamLease,
        answer: &str,
    ) -> Result<()> {
        sdp(answer)?;
        let ice = lease.ice_restart.as_ref().ok_or_else(conflict)?;
        wire::validate_offer_change(ice.local.as_deref().ok_or_else(conflict)?, answer)?;
        if ice.answer.as_deref().is_some_and(|v| v != answer) {
            return Err(conflict());
        }
        self.capture_ice(lease, answer, true)
    }
    fn capture_ice(&self, lease: &mut NativeStreamLease, text: &str, answer: bool) -> Result<()> {
        let objects = self.ice_vault()?;
        let r = objects.ice.by_record(&lease.record)?;
        let mut state = r.lock()?;
        exact(self, lease, &state)?;
        if !matches!(
            state.status,
            OperationState::Preparing | OperationState::Unknown
        ) {
            return Err(conflict());
        }
        let ice = lease.ice_restart.as_ref().ok_or_else(conflict)?;
        let mut held = evidence(&objects, &state.binding, &r.source.previous_scope)?;
        if held.previous != ice.previous
            || held.proposed != ice.proposed
            || (answer && held.local != ice.local)
        {
            return Err(conflict());
        }
        if !answer {
            if let Some(prior) = objects.ice.head(&lease.parent)? {
                if prior.evidence(&objects)?.answer.as_deref() != Some(text) {
                    return Err(conflict());
                }
            }
        }
        let (saved, scope) = if answer {
            (&held.answer, &held.answer_scope)
        } else {
            (&held.local, &held.local_scope)
        };
        if let Some(prior) = saved {
            if prior != text {
                return Err(conflict());
            }
        } else {
            let reference = objects.stage(scope, text)?;
            let change = if answer {
                Change::Answer(reference)
            } else {
                Change::Baseline(reference)
            };
            r.advance(self, &objects, &mut state, change, || true)?;
            held = evidence(&objects, &state.binding, &r.source.previous_scope)?;
        }
        lease.ice_restart = Some(held.into());
        Ok(())
    }
    /// Successful disclosure requires the same signed owner, exact request,
    /// current credential and original membership through the read.
    pub fn native_ice_answer_with_peer(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<Option<String>> {
        let objects = self.ice_vault()?;
        let c = self.connection()?;
        let (r, membership) =
            lookup(&c, self, credential, proof, &objects)?.ok_or_else(Error::forbidden)?;
        drop(c);
        let answer = r.evidence(&objects)?.answer;
        verify(proof, &membership)?;
        Ok(answer)
    }
}
