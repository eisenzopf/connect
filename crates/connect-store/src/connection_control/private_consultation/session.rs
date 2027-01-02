//! The accepted `session.consult` is the invitation. A name can have one, and a
//! marker only names which one the signed peer expects. It grants nothing and
//! cannot widen it: the audience, the primary and both rights come from the
//! original, while the Session still waits for the person who was asked.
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

/// Who is on a connection that the original names.
struct Place {
    participant: String,
    identity: String,
    epoch: u64,
    endpoint: String,
    generation: u64,
}

/// Admission, the consultant's answer and the private leg ask here, so they
/// cannot disagree about who may be on which kind of connection. A telephone
/// that the server called can be either of the agent and the one who waits. A
/// telephone that a move put on the call can only wait, so `place` finds none.
fn place(
    store: &Store,
    owner: &Arc<crate::InstallationOwnership>,
    parent: &Parent,
    id: &str,
) -> Result<Option<Place>> {
    if let Some(slot) = native_slot(owner, parent, id)? {
        return Ok(Some(Place {
            participant: slot.participant,
            identity: slot.identity,
            epoch: slot.epoch,
            endpoint: slot.endpoint,
            generation: slot.generation,
        }));
    }
    let Some(slot) = sip::issued_by_owner(owner, id, store.runtime_epoch())? else {
        return Ok(None);
    };
    if !slot.retained
        || slot.tenant != parent.admission.tenant
        || slot.session != parent.progress.session
    {
        return Err(Error::forbidden());
    }
    Ok(Some(Place {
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
        let (at, route) = party(store, &owner, &parent, actor, id)?;
        scopes.extend(route);
        if at.generation != *generation
            || !a.endpoints.contains_key(&at.endpoint)
            || a.members.get(&at.participant) != Some(&(at.identity, at.epoch))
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

/// The one who asks or the one who waits. A moved telephone is on no slot of
/// the Store, so the live Session names it, and its route account is read too.
fn party(
    store: &Store,
    owner: &Arc<crate::InstallationOwnership>,
    parent: &Parent,
    actor: &crate::Actor,
    id: &str,
) -> Result<(Place, Option<AuthorityScope>)> {
    if let Some(at) = place(store, owner, parent, id)? {
        return Ok((at, None));
    }
    let a = &parent.admission;
    if a.connection.as_deref() != Some(id) && asked(parent)?.retained != id {
        return Err(Error::forbidden());
    }
    let phone = crate::transitions::waiting_telephone::live(
        store,
        &a.tenant,
        actor,
        &parent.progress.conversation,
        &parent.progress.session,
        id,
    )?
    .ok_or_else(Error::forbidden)?;
    let line = phone.facts();
    let at = Place {
        participant: line.participant_id.clone(),
        identity: line.identity_id.clone(),
        epoch: line.membership_epoch,
        endpoint: phone.endpoint().into(),
        generation: line.generation,
    };
    Ok((at, Some(phone.route_scope()?)))
}

/// The original request, as far as it says who talks in private.
struct Asked {
    private: Vec<String>,
    retained: String,
}

fn asked(parent: &Parent) -> Result<Asked> {
    let value: serde_json::Value =
        serde_json::from_str(&parent.admission.intent).map_err(|_| Error::storage())?;
    let intent = &value["intent"];
    let private: Vec<String> = serde_json::from_value(intent["private_participants"].clone())
        .map_err(|_| Error::storage())?;
    if private.len() != 2 {
        return Err(Error::new(
            "unsupported-media-profile",
            "Native private preparation requires two private Participants",
        ));
    }
    Ok(Asked {
        private,
        retained: intent["retained_connid"]
            .as_str()
            .ok_or_else(Error::storage)?
            .into(),
    })
}

/// The one candidate that this original allows on this Endpoint.
fn leg(
    store: &Store,
    owner: &Arc<crate::InstallationOwnership>,
    parent: &Parent,
    credential: &str,
    intent: &OfferIntent,
    target: &crate::VerifiedEndpoint,
) -> Result<(Candidate, Vec<(String, String, u64)>)> {
    let admission = &parent.admission;
    let primary = admission
        .connection
        .as_deref()
        .ok_or_else(Error::forbidden)?;
    if primary == intent.connection_id
        || target.withdrawn()
        || target.tenant != admission.tenant
        || target.transport != intent.endpoint_transport()?
        || !matches!(target.transport.as_str(), "quic" | "webtransport")
    {
        return Err(Error::forbidden());
    }
    let installed = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    let (asker, _) = installed.direct.session_caller(store, credential)?;
    let (source, _) = party(store, owner, parent, &asker.actor, primary)?;
    let mut audience = Vec::new();
    for pid in &asked(parent)?.private {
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
        credential: credential.to_owned(),
        primary: primary.to_owned(),
        endpoint: target.id.clone(),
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
    Ok((leg, audience))
}

/// Nothing has used this name, and the primary may start another private talk.
fn require_free(
    store: &Store,
    owner: &Arc<crate::InstallationOwnership>,
    parent: &Parent,
    leg: &Candidate,
) -> Result<()> {
    let installed = owner.session_writer.get().ok_or_else(Error::forbidden)?;
    let session = &parent.progress.session;
    if parent.progress.state != OperationState::Accepted
        || installed.sdp.preparations.contains_name(&leg.connection)?
        || installed.prior_operations.prior_connection(&leg.connection)
        || crate::peer_authority::held_by(owner, session, &leg.connection)?.is_some()
        || sip::issued_by_owner(owner, &leg.connection, store.runtime_epoch())?.is_some()
    {
        return Err(conflict());
    }
    // A candidate may become the next primary only after the confirmed
    // directed handoff of that exact pair consumed its previous floor.
    let primary = leg.primary.as_str();
    if let Some(floor) =
        crate::transitions::private_execution::floor::registration_floor(owner, primary)?
    {
        if !floor.candidate {
            return Err(conflict());
        }
        // Only a device can be the consultant of an earlier talk here.
        let source = native_slot(owner, parent, primary)?.ok_or_else(conflict)?;
        let retained = asked(parent)?.retained;
        let other = native_slot(owner, parent, &retained)?.ok_or_else(conflict)?;
        let cut = crate::runtime_membership::topology::attempts::occupancy::session_pair(
            owner,
            session,
            &[primary.to_owned()],
            &[retained],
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
    Ok(())
}

/// An open consultation as the person whom it asks for sees it.
struct Invited {
    parent: Parent,
    leg: Candidate,
    context: Context,
    pin: crate::RuntimeCredentialWitness,
    target: Arc<crate::VerifiedEndpoint>,
}

/// Everybody else gets the same answer, whether there is such a consultation,
/// it is over, or it asks for another person.
fn invited(
    store: &Store,
    actor: &Actor,
    tenant: &str,
    device: &str,
    intent: &OfferIntent,
    record: &str,
) -> Result<Invited> {
    let find = || -> Result<Invited> {
        let owner = store.require_runtime_owner()?;
        // The live Session answers. It waits only from the confirmed record
        // until the leg is ready, the original ends or somebody is lost.
        let credential = owner
            .consultation_owner
            .get()
            .and_then(|live| live.invitation(&intent.session_id, record, &actor.identity_id))
            .ok_or_else(Error::forbidden)?;
        let digest = control::session_parent(&owner, record)?
            .ok_or_else(Error::forbidden)?
            .progress
            .original_digest;
        let (parent, scopes, expires_at, pin) =
            current_parent(store, record, &digest, &credential, intent)?;
        let target = store.endpoint_directory()?.native(
            tenant,
            &actor.identity_id,
            device,
            &intent.endpoint_transport()?,
        )?;
        let (leg, audience) = leg(store, &owner, &parent, &credential, intent, &target)?;
        let directory = owner
            .session_directories
            .live(&parent.progress.conversation)?
            .ok_or_else(Error::forbidden)?;
        // An assistant is reached only through its configured provider, which
        // gives it a fresh private context.
        if parent.admission.tenant != tenant
            || target.identity != actor.identity_id
            || target.device != device
            || directory.resolve(&actor.identity_id)?.member.kind
                != connect_protocol::provisioning::IdentityKind::Human
        {
            return Err(Error::forbidden());
        }
        Ok(Invited {
            parent,
            leg,
            context: Context {
                record: record.into(),
                audience,
                scopes,
                expires_at,
            },
            pin,
            target,
        })
    };
    let found = find().map_err(|error| match error.code.as_str() {
        // Only a lock that is in use. Whoever was not asked never gets here:
        // the live Session refused them before anything was read for them.
        "authority-busy" => error,
        _ => Error::forbidden(),
    })?;
    // A device that may not hear the talk would only use the place up.
    actor.require("stream.subscribe")?;
    // This person knows that they were asked, so they may learn the reason.
    let owner = store.require_runtime_owner()?;
    if links::candidate_registered(&owner, record)? {
        return Err(conflict());
    }
    require_free(store, &owner, &found.parent, &found.leg)?;
    Ok(found)
}

impl Store {
    /// The person who was asked answers with this signed and fully checked
    /// offer. The caller still holds the readers of its admission, which cover
    /// the original, both people and the Conversation, so nothing here waits:
    /// a lock or a journal turn in use is `authority-busy`, and nothing is
    /// taken then. The one journal entry decides between two devices. `None`
    /// for an offer that has no invitation to answer or answers one that it
    /// holds already.
    pub fn answer_private_consultation(
        &self,
        proof: &crate::PeerAuthorityGuard,
    ) -> Result<Option<String>> {
        let crate::PeerCommand::NativeConnectionOffer(intent) = &proof.request.command else {
            return Err(Error::forbidden());
        };
        let Some(record) = marker(intent)? else {
            return Ok(None);
        };
        let owner = self.require_runtime_owner()?;
        if private_media::session_invitation(&owner, self.runtime_epoch(), &intent.connection_id)?
            .is_some()
        {
            return Ok(None);
        }
        audio_only(intent)?;
        let actor = &proof.metadata.actor;
        let found = invited(
            self,
            actor,
            &proof.metadata.tenant_id,
            &proof.request.device.id,
            intent,
            record,
        )?;
        if !proof.current() || !proof.covers(self, &found.context.scopes) {
            return Err(Error::forbidden());
        }
        let until = found.context.expires_at.min(proof.expires_at());
        // Another device of this person was first.
        let pending = links::stage_mounted(self, &found.parent, links::Link::Candidate(found.leg))
            .map_err(|_| conflict())?;
        let mut writer = self.try_connection()?;
        let tx = self.recording_immediate_transaction(&mut writer)?;
        if crate::now() >= until
            || found.target.withdrawn()
            || !pending.current()
            || !found.pin.current_in(self)
            || !proof.current()
            || crate::identity::directory::lookup(&tx, &actor.identity_id)?.kind != "human"
        {
            return Err(Error::forbidden());
        }
        links::commit(tx, Some(pending))?;
        Ok(Some(record.to_owned()))
    }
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
        if let Some(record) = private {
            if handoff {
                return Err(Error::forbidden());
            }
            audio_only(intent)?;
            let found = invited(store, actor, tenant, device, intent, record)?;
            return Ok(Audience::Private(found.context, found.pin));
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
    {
        return Err(Error::forbidden());
    }
    let target = store
        .endpoint_directory()?
        .verified(endpoint)
        .ok_or_else(Error::forbidden)?;
    let (leg, _) = leg(store, &owner, &parent, &origin.credential, intent, &target)?;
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
    require_free(store, &owner, &parent, &leg)?;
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
