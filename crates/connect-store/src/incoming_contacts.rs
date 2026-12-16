//! Private account-scoped incoming custody. Adapters authenticate and validate
//! their exact source/candidate policy before entering this transactional layer.
use crate::transitions::provider_sessions::journal::incoming;
use crate::{
    identity::actor_from_connection, Actor, AuthorityMode, AuthorityScope, AuthorityWait, Store,
};
use connect_protocol::{incoming_contacts::*, Error, Result};
#[cfg(test)]
use rusqlite::params;
use rusqlite::{Connection, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
mod sms;
pub(crate) mod voice;
pub(crate) use sms::receive as sms_receive;
pub use sms::SmsObservation;

pub(crate) fn has_sms_event(c: &Connection, event_id: &str) -> Result<bool> {
    Ok(incoming::with_contacts(c, |base| Ok(base.has_sms_event(event_id)))?.unwrap_or(false))
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Candidate {
    pub view: IncomingContactCandidate,
    pub identity_id: String,
    pub source: Value,
}
impl Candidate {
    pub(crate) fn seal(mut self) -> Result<Self> {
        self.view.id.clear();
        self.view.id = format!("icc_{}", digest(encoded(&self)?.as_bytes()));
        Ok(self)
    }
}
/// These fields come from protected configured adapter composition, never from
/// the provider's caller-ID or principal-looking payload fields.
pub(crate) struct Source<'a> {
    pub kind: IncomingContactKind,
    pub provider: &'a str,
    pub account_reference: &'a str,
    pub credential_id: &'a str,
    pub binding: Value,
}
pub(crate) struct Capture<'a> {
    pub source: Source<'a>,
    pub provider_id: &'a str,
    pub event_id: &'a str,
    pub event_digest: &'a str,
    pub payload: Value,
    pub candidates: Vec<Candidate>,
    pub reason: IncomingContactReason,
}
fn invalid() -> Error {
    Error::new("invalid-request", "Invalid incoming contact custody")
}
fn conflict() -> Error {
    Error::new(
        "conflict",
        "Incoming contact requires attributed reconciliation",
    )
}
fn digest(raw: &[u8]) -> String {
    hex::encode(Sha256::digest(raw))
}
pub(crate) fn encoded<T: Serialize>(value: &T) -> Result<String> {
    crate::provisioning::canonical_json(&serde_json::to_value(value).map_err(|_| Error::storage())?)
}
fn bounded(v: &str, max: usize) -> bool {
    !v.is_empty() && v.len() <= max && !v.chars().any(char::is_control)
}
fn tenant(c: &Connection, owner: &str) -> Result<String> {
    let owner = crate::identity::directory::lookup(c, owner)?;
    if owner.revoked {
        return Err(Error::forbidden());
    }
    Ok(owner.tenant_id)
}
pub(crate) fn admin(c: &Connection, key: &str) -> Result<(Actor, String)> {
    let actor = actor_from_connection(c, key)?;
    if actor.credential_id != key {
        return Err(Error::unauthorized());
    }
    actor.require("admin")?;
    let tenant = tenant(c, &actor.identity_id)?;
    Ok((actor, tenant))
}
/// A private contact is account-scoped. An operator cannot inspect a
/// subset of the original candidates after losing a recipient grant.
pub(crate) fn visible(
    c: &Connection,
    actor: &Actor,
    tenant: &str,
    id: &str,
) -> Result<voice::Hold> {
    let hold = incoming::with_contacts(c, |base| base.hold(id).ok_or_else(Error::forbidden))?
        .ok_or_else(Error::forbidden)?;
    if hold.owner != actor.identity_id
        || hold.tenant != tenant
        || hold
            .candidates
            .iter()
            .any(|p| !actor.permits_recipient(&p.identity_id))
    {
        return Err(Error::forbidden());
    }
    Ok(hold)
}

/// Check this account's original first. The final INSERT also enforces
/// global principal/operation uniqueness under the ordered writer fence.
pub(crate) fn replay(
    c: &Connection,
    actor: &Actor,
    tenant: &str,
    operation: &str,
    kind: &str,
    intent: &str,
) -> Result<bool> {
    let replay = incoming::with_contacts(c, |base| {
        base.replay(tenant, &actor.identity_id, operation, kind, intent)
    })?
    .ok_or_else(Error::forbidden)?;
    if !replay
        && crate::operations::application::find(c, tenant, &actor.identity_id, operation)?.is_some()
    {
        return Err(conflict());
    }
    Ok(replay)
}

pub(crate) fn capture_voice(
    c: &Connection,
    capture: &Capture<'_>,
    store: &Store,
    batch: &mut incoming::Batch,
) -> Result<String> {
    if capture.source.kind != IncomingContactKind::Voice {
        return Err(invalid());
    }
    capture_inner(c, capture, store, batch)
}

fn capture_inner(
    c: &Connection,
    capture: &Capture<'_>,
    store: &Store,
    batch: &mut incoming::Batch,
) -> Result<String> {
    let runtime = store.require_runtime_owner()?;
    let source = &capture.source;
    let actor = actor_from_connection(c, source.credential_id)?;
    if actor.credential_id != source.credential_id {
        return Err(Error::unauthorized());
    }
    let tenant = tenant(c, &actor.identity_id)?;
    for id in [source.provider, source.account_reference] {
        connect_protocol::transitions::id(id)?;
    }
    if !bounded(capture.provider_id, 256)
        || !bounded(capture.event_id, 256)
        || !bounded(capture.event_digest, 128)
        || capture.candidates.is_empty()
        || capture.candidates.len() > 64
    {
        return Err(invalid());
    }
    let namespace = digest(
        encoded(&(
            source.kind,
            source.provider,
            source.account_reference,
            &tenant,
            &actor.identity_id,
        ))?
        .as_bytes(),
    );
    let payload = encoded(&capture.payload)?;
    if let Some(id) = incoming::with_contacts(c, |base| {
        let receipt =
            batch
                .contacts
                .receipt(base, &namespace, capture.event_id, capture.event_digest)?;
        if let Some(id) = &receipt {
            let prior = batch.contacts.hold(base, id).ok_or_else(Error::storage)?;
            if prior.provider_id != capture.provider_id || prior.payload != payload {
                return Err(conflict());
            }
        }
        Ok(receipt)
    })?
    .ok_or_else(Error::forbidden)?
    {
        return Ok(id);
    }
    let mut candidates = capture.candidates.clone();
    for candidate in &mut candidates {
        for id in [
            &candidate.view.route_id,
            &candidate.view.conversation_id,
            &candidate.view.endpoint_id,
            &candidate.view.participant_id,
            &candidate.identity_id,
        ] {
            connect_protocol::transitions::id(id)?;
        }
        let member = crate::audience::member(
            c,
            &candidate.identity_id,
            &candidate.view.conversation_id,
            true,
        )?;
        let room = crate::membership::journal::room(c, &candidate.view.conversation_id)?;
        let same = room.tenant == tenant && !room.closed;
        if !same
            || crate::session_media::fenced(c, &candidate.view.conversation_id)?
            || !actor.permits_recipient(&candidate.identity_id)
            || member.participant_id != candidate.view.participant_id
            || member.membership_epoch != candidate.view.membership_epoch
        {
            return Err(Error::forbidden());
        }
        *candidate = candidate.clone().seal()?;
        if encoded(candidate)?.len() > 32768 {
            return Err(invalid());
        }
    }
    candidates.sort_by(|a, b| a.view.id.cmp(&b.view.id));
    if candidates.windows(2).any(|p| p[0].view.id == p[1].view.id) {
        return Err(invalid());
    }
    let candidate_json = encoded(&candidates)?;
    let binding = encoded(&source.binding)?;
    if payload.len() > 65536 || candidate_json.len() > 262144 || binding.len() > 32768 {
        return Err(invalid());
    }
    let content = digest(payload.as_bytes());
    let resource = format!(
        "icr_{}",
        digest(encoded(&(&namespace, capture.provider_id))?.as_bytes())
    );
    let old = incoming::with_contacts(c, |base| Ok(batch.contacts.content(base, &resource)))?
        .ok_or_else(Error::forbidden)?;
    let reason = if old.as_ref().is_some_and(|p| p != &content) {
        "resource_conflict"
    } else {
        match capture.reason {
            IncomingContactReason::AmbiguousRoute => "ambiguous_route",
            IncomingContactReason::HistoricalOverlap => "historical_overlap",
            IncomingContactReason::Routed => "routed",
            IncomingContactReason::Ineligible => "ineligible",
            IncomingContactReason::ResourceConflict => return Err(invalid()),
        }
    };
    let hold = format!(
        "ich_{}",
        digest(encoded(&(&resource, &content))?.as_bytes())
    );
    let at = crate::now();
    if !runtime.current() || actor.expires_at <= at {
        return Err(Error::unauthorized());
    }
    let new = voice::NewCapture {
        channel: source.kind,
        namespace,
        tenant,
        owner: actor.identity_id,
        credential: actor.credential_id,
        provider: source.provider.into(),
        provider_id: capture.provider_id.into(),
        binding,
        event_id: capture.event_id.into(),
        event_digest: capture.event_digest.into(),
        resource,
        id: hold,
        payload,
        content,
        reason: reason.into(),
        candidates,
        at,
    };
    incoming::with_contacts(c, |base| {
        batch
            .contacts
            .capture(base, new, store.limits().operation_receipts)
    })?
    .ok_or_else(Error::forbidden)
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Position {
    purpose: String,
    owner: String,
    tenant: String,
    scope: String,
    sequence: i64,
}
impl Store {
    pub fn incoming_contact(&self, credential: &str, id: &str) -> Result<IncomingContact> {
        connect_protocol::transitions::id(id)?;
        let owner = self.credential_owner(credential)?;
        let _held = self.acquire_authority(
            &[AuthorityScope::identity(&owner, AuthorityMode::Read)?],
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
        )?;
        let c = self.connection()?;
        let (actor, tenant) = admin(&c, credential)?;
        if actor.identity_id != owner {
            return Err(Error::forbidden());
        }
        visible(&c, &actor, &tenant, id)?.view()
    }
    pub fn incoming_contacts(
        &self,
        credential: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<IncomingContactPage> {
        if !(1..=32).contains(&limit) {
            return Err(invalid());
        }
        let owner = self.credential_owner(credential)?;
        let _held = self.acquire_authority(
            &[AuthorityScope::identity(&owner, AuthorityMode::Read)?],
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
        )?;
        let c = self.connection()?;
        let (actor, tenant) = admin(&c, credential)?;
        if actor.identity_id != owner {
            return Err(Error::forbidden());
        }
        let scope = digest(encoded(&actor.scope)?.as_bytes());
        let sequence = if let Some(token) = after {
            let p: Position = crate::cursor::open(&c, token)?;
            if p.purpose != "incoming_contacts"
                || p.owner != actor.identity_id
                || p.tenant != tenant
                || p.scope != scope
                || p.sequence < 0
            {
                return Err(invalid());
            }
            p.sequence
        } else {
            0
        };
        // Installed SMS and voice share the same monotonic account order.
        let rows = incoming::with_contacts(&c, |base| {
            base.list(&actor, &tenant, sequence, limit as usize + 1)
        })?
        .ok_or_else(Error::forbidden)?;
        let mut contacts = vec![];
        let mut next = None;
        let mut last = sequence;
        let mut bytes = 0;
        for (position, id) in rows {
            let contact = visible(&c, &actor, &tenant, &id)?.view()?;
            let size = serde_json::to_vec(&contact)
                .map_err(|_| Error::storage())?
                .len();
            if contacts.len() >= limit as usize || bytes + size > connect_protocol::MAX_PAGE_BYTES {
                next = Some(crate::cursor::seal(
                    &c,
                    &Position {
                        purpose: "incoming_contacts".into(),
                        owner: actor.identity_id.clone(),
                        tenant: tenant.clone(),
                        scope: scope.clone(),
                        sequence: last,
                    },
                )?);
                break;
            }
            bytes += size;
            last = position;
            contacts.push(contact);
        }
        Ok(IncomingContactPage { contacts, next })
    }
    /// Explicit rejection never delivers content or modifies a Conversation.
    /// The same logical ID is current-authority replay, not another decision.
    pub fn reject_incoming_contact(
        &self,
        credential: &str,
        operation_id: &str,
        id: &str,
        expected_revision: u64,
        reason: &str,
    ) -> Result<IncomingContact> {
        for key in [operation_id, id] {
            connect_protocol::transitions::id(key)?;
        }
        if expected_revision > 1 || !bounded(reason, 256) {
            return Err(invalid());
        }
        let owner = self.credential_owner(credential)?;
        let _held = self.acquire_authority(
            &[AuthorityScope::identity(&owner, AuthorityMode::Read)?],
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
        )?;
        let mut c = self.connection()?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let (actor, tenant) = admin(&tx, credential)?;
        if actor.identity_id != owner {
            return Err(Error::forbidden());
        }
        let current = visible(&tx, &actor, &tenant, id)?.view()?;
        let intent = encoded(&(id, expected_revision, reason))?;
        const KIND: &str = "incoming-contact.reject";
        if replay(&tx, &actor, &tenant, operation_id, KIND, &intent)? {
            if current.state != IncomingContactState::Rejected
                || current.decision.as_ref().is_none_or(|d| {
                    d.operation_id != operation_id || d.actor_identity_id != actor.identity_id
                })
            {
                return Err(conflict());
            }
            return Ok(current);
        }
        if current.state != IncomingContactState::Held || current.revision != expected_revision {
            return Err(conflict());
        }
        let _selection = incoming::reserve_selection(&tx, id)?;
        let mut batch = incoming::Batch::decisions(&tx)?;
        let result = incoming::with_contacts(&tx, |base| {
            batch.contacts.decide(
                base,
                id,
                &actor,
                operation_id,
                KIND,
                &intent,
                None,
                crate::now(),
                self.limits().operation_receipts,
            )
        })?
        .ok_or_else(Error::storage)?;
        batch.commit(self, tx, || actor.expires_at > crate::now())?;
        Ok(result)
    }
}
#[cfg(test)]
mod tests;
