//! A name can have one invitation. A marker only asserts which registered
//! invitation the signed peer expects. It cannot create one or widen it.
use super::*;
use crate::runtime_membership::topology::attempts::control::{self, Parent};
use crate::transitions::private_execution::{links, sip};
use connect_protocol::transitions::OperationState;
use std::sync::Arc;

pub(crate) enum Audience {
    Public,
    Target,
    Private(Context, crate::RuntimeCredentialWitness),
}

impl Audience {
    pub(crate) fn includes(&self, actor: &Actor, identity: &str, id: &str, epoch: u64) -> bool {
        match self {
            Self::Public => true,
            Self::Target => actor.identity_id == identity,
            Self::Private(ctx, _) => ctx
                .audience
                .iter()
                .any(|(who, pid, e)| who == identity && pid == id && *e == epoch),
        }
    }
    pub(crate) fn require_complete(&self, count: usize) -> Result<()> {
        match self {
            Self::Public => Ok(()),
            Self::Target if count == 1 => Ok(()),
            Self::Private(..) if count == 2 => Ok(()),
            _ => Err(Error::forbidden()),
        }
    }
}

struct NativeSlot {
    id: String,
    runtime: String,
    participant: String,
    identity: String,
    epoch: u64,
    endpoint: String,
    generation: u64,
}

fn native_slot(
    owner: &Arc<crate::InstallationOwnership>,
    parent: &Parent,
    id: &str,
) -> Result<Option<NativeSlot>> {
    let p = &parent.progress;
    if let Some(held) = crate::peer_authority::held_by(owner, &p.session, id)? {
        let origin = held.origin();
        return Ok(Some(NativeSlot {
            id: id.into(),
            runtime: origin.runtime_connection_id().into(),
            participant: origin.participant_id().into(),
            identity: held.identity()?.into(),
            epoch: origin.membership_epoch(),
            endpoint: held.endpoint().into(),
            generation: origin.generation(),
        }));
    }
    let installed = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    let Some(issued) = installed.sdp.preparations.named(id)? else {
        return Ok(None);
    };
    let a = &parent.admission;
    let slot = crate::transitions::native_command::issued_by_owner(owner, &issued, &a.runtime)?;
    if !slot.retained
        || slot.tenant != a.tenant
        || slot.session != p.session
        || issued.value.conversation_id != p.conversation
        || issued.value.connection_id != id
    {
        return Err(Error::forbidden());
    }
    Ok(Some(NativeSlot {
        id: id.into(),
        runtime: issued.runtime_connection_id.clone(),
        participant: slot.participant,
        identity: slot.identity,
        epoch: slot.epoch,
        endpoint: slot.endpoint,
        generation: slot.generation,
    }))
}

pub(crate) fn current_parent(
    store: &Store,
    record: &str,
    digest: &str,
    credential: &str,
    intent: &OfferIntent,
) -> Result<(
    Parent,
    Vec<AuthorityScope>,
    i64,
    crate::RuntimeCredentialWitness,
)> {
    let owner = store.require_runtime_owner()?;
    let installed = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    let parent = control::session_parent(&owner, record)?.ok_or_else(Error::forbidden)?;
    let a = &parent.admission;
    let p = &parent.progress;
    let (meta, pin) = installed.direct.session_caller(store, credential)?;
    let actor = &meta.actor;
    actor.require("session.consult")?;
    if p.record != record
        || p.original_digest != digest
        || p.command != "session.consult"
        || p.cancelled_by.is_some()
        || p.issuer != actor.identity_id
        || p.session != intent.session_id
        || p.conversation != intent.conversation_id
        // Preparing here records a cancelled or stopped original.
        || !matches!(p.state, OperationState::Accepted | OperationState::Ready)
        || a.tenant != meta.tenant_id
        || a.runtime != store.runtime_epoch()
        || a.expires <= crate::now()
        || a.connection.is_none()
        || !a
            .members
            .get(&p.participant)
            .is_some_and(|(who, epoch)| who == &p.issuer && *epoch == p.epoch)
    {
        return Err(Error::forbidden());
    }
    let revision = links::joined_revision(&owner, &parent)?;
    owner
        .memberships
        .require_offer_topology(&p.session, &a.tenant, &p.conversation, revision)?;
    let directory = owner
        .session_directories
        .live(&p.conversation)?
        .ok_or_else(Error::forbidden)?;
    if directory.closed || directory.tenant != a.tenant {
        return Err(Error::forbidden());
    }
    let mut scopes = vec![
        AuthorityScope::record(record, AuthorityMode::Read)?,
        AuthorityScope::conversation(&p.conversation, AuthorityMode::Read)?,
    ];
    for (pid, (identity, epoch)) in &a.members {
        let m = &directory.resolve(identity)?.member;
        if !m.active
            || m.identity_id != *identity
            || m.participant_id != *pid
            || m.membership_epoch != *epoch
            || !actor.permits_recipient(identity)
        {
            return Err(Error::forbidden());
        }
        scopes.push(AuthorityScope::identity(identity, AuthorityMode::Read)?);
    }
    let endpoints = store.endpoint_directory()?;
    for (id, revision) in &a.endpoints {
        let endpoint = endpoints.verified(id).ok_or_else(Error::forbidden)?;
        if endpoint.withdrawn()
            || endpoint.tenant != a.tenant
            || endpoint.revision != *revision
            || !actor.permits_recipient(&endpoint.identity)
        {
            return Err(Error::forbidden());
        }
    }
    for (id, generation) in &a.connections {
        scopes.push(AuthorityScope::connection(id, AuthorityMode::Read)?);
        let (pid, identity, epoch, endpoint, current) =
            if let Some(slot) = native_slot(&owner, &parent, id)? {
                (
                    slot.participant,
                    slot.identity,
                    slot.epoch,
                    slot.endpoint,
                    slot.generation,
                )
            } else {
                let slot = sip::issued_by_owner(&owner, id, store.runtime_epoch())?
                    .ok_or_else(Error::forbidden)?;
                if !slot.retained || slot.tenant != a.tenant || slot.session != p.session {
                    return Err(Error::forbidden());
                }
                (
                    slot.participant,
                    slot.identity,
                    slot.epoch,
                    slot.endpoint,
                    slot.generation,
                )
            };
        if current != *generation
            || !a.endpoints.contains_key(&endpoint)
            || a.members.get(&pid) != Some(&(identity, epoch))
        {
            return Err(Error::forbidden());
        }
    }
    if !directory.current() || !pin.current_in(store) || !owner.current() {
        return Err(Error::forbidden());
    }
    let until = actor.expires_at.min(a.expires);
    Ok((parent, scopes, until, pin))
}

pub(crate) fn audience(
    store: &Store,
    actor: &Actor,
    tenant: &str,
    device: &str,
    intent: &OfferIntent,
) -> Result<Audience> {
    let handoff = crate::connection_control::handoff_preparation::validate(actor, intent)?;
    let private = marker(intent)?;
    if intent.offer.get("replacement_preparation").is_some() {
        return Err(Error::forbidden());
    }
    let owner = store.require_runtime_owner()?;
    let Some((record, registration)) =
        private_media::session_invitation(&owner, store.runtime_epoch(), &intent.connection_id)?
    else {
        if private.is_some() {
            return Err(Error::new(
                "not-ready",
                "Private native invitation is not registered",
            ));
        }
        return Ok(if handoff {
            Audience::Target
        } else {
            Audience::Public
        });
    };
    audio_only(intent)?;
    let leg = registration.candidate;
    let saved: OfferIntent =
        serde_json::from_str(leg.offer.as_deref().ok_or_else(Error::forbidden)?)
            .map_err(|_| Error::storage())?;
    let audience: Vec<(String, String, u64)> =
        serde_json::from_str(&leg.audience).map_err(|_| Error::storage())?;
    let endpoint = store.endpoint_directory()?.native(
        tenant,
        &actor.identity_id,
        device,
        &intent.endpoint_transport()?,
    )?;
    if private != Some(&record)
        || saved != *intent
        || leg.device != device
        || endpoint.id != leg.endpoint
        || endpoint.revision != leg.revision
        || endpoint.withdrawn()
        || audience.len() != 2
        || !audience.iter().any(|(who, id, e)| {
            who == &actor.identity_id && id == &leg.participant && *e == leg.epoch
        })
    {
        return Err(Error::forbidden());
    }
    let (parent, scopes, expires_at, pin) = current_parent(
        store,
        &record,
        &registration.digest,
        &leg.credential,
        intent,
    )?;
    if parent.admission.tenant != tenant
        || parent.admission.connection.as_ref() != Some(&leg.primary)
        || audience
            .iter()
            .any(|(who, id, e)| parent.admission.members.get(id) != Some(&(who.clone(), *e)))
    {
        return Err(Error::forbidden());
    }
    Ok(Audience::Private(
        Context {
            record,
            audience,
            scopes,
            expires_at,
        },
        pin,
    ))
}

/// The coordinator reserves the future name but never a live transport.
/// The only database work is the signed Candidate journal append.
pub(super) fn register(
    store: &Store,
    origin: &NativeConsultationOrigin,
    intent: &OfferIntent,
    endpoint: &str,
    primary: &str,
) -> Result<()> {
    let owner = store.require_runtime_owner()?;
    let installed = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    if !origin
        .owner
        .upgrade()
        .is_some_and(|o| Arc::ptr_eq(&owner, &o))
        || origin.runtime != store.runtime_epoch()
        || intent.offer.get("handoff_preparation").is_some()
        || intent.offer.get("replacement_preparation").is_some()
    {
        return Err(Error::forbidden());
    }
    let TransitionIntent::Consult {
        private_participants,
        ..
    } = &origin.request().intent
    else {
        return Err(Error::forbidden());
    };
    if private_participants.len() != 2 {
        return Err(Error::new(
            "unsupported-media-profile",
            "Native private preparation requires two private Participants",
        ));
    }
    let resolve = || {
        current_parent(
            store,
            origin.record_id(),
            &origin.digest,
            &origin.credential,
            intent,
        )
    };
    let (first, mut scopes, _, _) = resolve()?;
    scopes.extend([
        AuthorityScope::conversation(&intent.conversation_id, AuthorityMode::Write)?,
        AuthorityScope::identity(&first.progress.issuer, AuthorityMode::Write)?,
        AuthorityScope::connection(&intent.connection_id, AuthorityMode::Write)?,
    ]);
    let wait = crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
    let held = store.acquire_authority(&AuthorityScope::merged(&scopes)?, &wait)?;
    let (parent, current, until, pin) = resolve()?;
    let admission = &parent.admission;
    if !store.authority_covers(&held, &current)
        || parent.progress.operation != origin.request().operation_id
        || admission.connection.as_deref() != Some(primary)
        || primary == intent.connection_id
    {
        return Err(Error::forbidden());
    }
    let target = store
        .endpoint_directory()?
        .verified(endpoint)
        .ok_or_else(Error::forbidden)?;
    if target.withdrawn()
        || target.tenant != admission.tenant
        || target.transport != intent.endpoint_transport()?
        || !matches!(target.transport.as_str(), "quic" | "webtransport")
    {
        return Err(Error::forbidden());
    }
    let source = native_slot(&owner, &parent, primary)?.ok_or_else(Error::forbidden)?;
    let mut audience = Vec::new();
    for pid in private_participants {
        let (who, epoch) = admission.members.get(pid).ok_or_else(Error::forbidden)?;
        audience.push((who.clone(), pid.clone(), *epoch));
    }
    audience.sort();
    let (_, pid, epoch) = audience
        .iter()
        .find(|(who, _, _)| who == &target.identity)
        .ok_or_else(Error::forbidden)?;
    if pid == source.participant.as_str()
        || intent.by_participant.as_ref().is_some_and(|by| by != pid)
        || !audience
            .iter()
            .any(|(_, id, e)| id == source.participant.as_str() && *e == source.epoch)
    {
        return Err(Error::forbidden());
    }
    let leg = Candidate {
        connection: intent.connection_id.clone(),
        tenant: None,
        credential: origin.credential.clone(),
        primary: primary.to_owned(),
        endpoint: endpoint.to_owned(),
        revision: target.revision,
        device: target.device.clone(),
        participant: pid.clone(),
        epoch: *epoch,
        audience: serde_json::to_string(&audience).map_err(|_| Error::storage())?,
        offer: Some(crate::provisioning::canonical_json(
            &serde_json::to_value(intent).map_err(|_| Error::storage())?,
        )?),
        sip_policy: None,
    };
    if let Some((record, prior)) =
        private_media::session_invitation(&owner, store.runtime_epoch(), &intent.connection_id)?
    {
        if record != origin.record
            || prior.digest != origin.digest
            || serde_json::to_value(&prior.candidate).map_err(|_| Error::storage())?
                != serde_json::to_value(&leg).map_err(|_| Error::storage())?
        {
            return Err(conflict());
        }
        return Ok(());
    }
    if parent.progress.state != OperationState::Accepted
        || installed
            .sdp
            .preparations
            .contains_name(&intent.connection_id)?
        || installed
            .prior_operations
            .prior_connection(&intent.connection_id)
        || crate::peer_authority::held_by(&owner, &intent.session_id, &intent.connection_id)?
            .is_some()
        || sip::issued_by_owner(&owner, &intent.connection_id, store.runtime_epoch())?.is_some()
    {
        return Err(conflict());
    }
    // A candidate may become the next primary only after the confirmed
    // directed handoff of that exact pair consumed its previous floor.
    if let Some(floor) =
        crate::transitions::private_execution::floor::registration_floor(&owner, primary)?
    {
        if !floor.candidate {
            return Err(conflict());
        }
        let retained = origin.request().intent.retained();
        let other = native_slot(&owner, &parent, retained)?.ok_or_else(conflict)?;
        let cut = crate::runtime_membership::topology::attempts::occupancy::session_pair(
            &owner,
            &intent.session_id,
            &[primary.to_owned()],
            &[retained.to_owned()],
            |to, selected| {
                let slot = if to { &source } else { &other };
                selected["connection_id"] == slot.id
                    && selected["runtime_connection_id"] == slot.runtime
                    && selected["participant_id"] == slot.participant
                    && selected["membership_epoch"] == slot.epoch
                    && selected["generation"] == slot.generation
                    && selected["endpoint_id"] == slot.endpoint
            },
        )?;
        if !cut.is_some_and(|c| c.consultation.as_deref() == Some(floor.record.as_str())) {
            return Err(conflict());
        }
    }
    let pending = links::stage_mounted(store, &parent, links::Link::Candidate(leg))?;
    let mut writer = store.connection_with_authority(&held)?;
    let tx = writer
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|_| Error::storage())?;
    if crate::now() >= until || target.withdrawn() || !pending.current() || !pin.current_in(store) {
        return Err(Error::forbidden());
    }
    links::commit(tx, Some(pending))
}
