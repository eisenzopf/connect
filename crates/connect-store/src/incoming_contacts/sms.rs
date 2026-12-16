//! Verified SMS admission uses configured account/Endpoint policy, never caller
//! numbers as authentication. All message/journal/custody effects are atomic.
use super::*;
use crate::participant_routes::bindings;
pub(super) const RESOLVE: &str = "incoming-contact.resolve-sms";
pub(super) const AUTO: &str = "incoming-contact.route";
mod validation;
use crate::{
    conversations::authorized_conversation, providers::route, ProviderMessageEndpoint, Route,
};
use connect_protocol::membership::MemberView;
pub(super) use validation::validate;

/// Protected adapter input after exact raw-body/timestamp verification. Resource
/// identity is separate from callback event identity and retry metadata.
pub struct SmsObservation<'a> {
    pub event_id: &'a str,
    pub event_digest: &'a str,
    pub provider_id: &'a str,
    pub from: &'a str,
    pub to: &'a str,
    pub body: &'a str,
    pub occurred_at: Option<i64>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    route: Route,
    policy: ProviderMessageEndpoint,
    binding: Value,
    audience: Vec<MemberView>,
    consent: Option<String>,
}
struct Selection {
    candidates: Vec<Candidate>,
    source: Snapshot,
    historical: usize,
}
fn snapshot(c: &Connection, r: Route) -> Result<Snapshot> {
    let p = crate::provider_message_endpoints::current(c, &r)?.ok_or_else(Error::forbidden)?;
    let actor = actor_from_connection(c, &r.credential_id)?;
    actor.require("send")?;
    let account = actor_from_connection(c, &p.account_credential_id)?;
    account.require("admin")?;
    let audience = crate::audience::select_members(c, &actor, &r.conversation_id, &r.incoming_to)?;
    if audience
        .iter()
        .any(|m| !account.permits_recipient(&m.identity_id))
    {
        return Err(Error::forbidden());
    }
    let binding = bindings::source(c, &r.id)?;
    let consent = crate::sms_eligibility::eligible(
        c,
        &r.target,
        r.source.as_deref().unwrap_or_default(),
        &r.conversation_id,
    )?
    .ok();
    Ok(Snapshot {
        route: r,
        policy: p,
        binding: serde_json::from_str(&binding).map_err(|_| Error::storage())?,
        audience,
        consent,
    })
}
fn candidate(s: Snapshot) -> Result<Candidate> {
    let member = s
        .audience
        .iter()
        .find(|m| m.identity_id == s.route.identity_id)
        .ok_or_else(Error::forbidden)?;
    Candidate {
        view: IncomingContactCandidate {
            id: String::new(),
            route_id: s.route.id.clone(),
            conversation_id: s.route.conversation_id.clone(),
            endpoint_id: s.policy.endpoint_id.clone(),
            participant_id: member.participant_id.clone(),
            membership_epoch: member.membership_epoch,
        },
        identity_id: s.route.identity_id.clone(),
        source: serde_json::to_value(s).map_err(|_| Error::storage())?,
    }
    .seal()
}
fn select(c: &Connection, input: &SmsObservation<'_>, scope: &Option<String>) -> Result<Selection> {
    let ids = bindings::sms_ids(c, input.from, input.to, scope)?;
    if ids.len() > 64 {
        return Err(Error::new(
            "capacity-exceeded",
            "Incoming SMS candidate budget exhausted",
        ));
    }
    let mut snapshots = vec![];
    for id in ids {
        match snapshot(c, route(c, &id)?) {
            Ok(s) => snapshots.push(s),
            Err(e)
                if matches!(
                    e.code.as_str(),
                    "forbidden" | "unauthorized" | "conversation-closed"
                ) =>
            {
                ()
            }
            Err(e) => return Err(e),
        }
    }
    let source = snapshots.first().cloned().ok_or_else(Error::forbidden)?;
    let source_owner = source.binding["account_owner"]
        .as_str()
        .ok_or_else(Error::storage)?;
    for s in &snapshots {
        if s.binding["account_owner"] != source_owner
            || s.policy.secret_reference != source.policy.secret_reference
        {
            return Err(conflict());
        }
    }
    // Disabled/unmounted/closed original policies still make a late reply
    // ambiguous. Count only this configured account's retained routing facts.
    let historical = bindings::historical(
        c,
        input.from,
        input.to,
        &source.policy.secret_reference,
        source_owner,
    )?;
    let mut candidates = vec![];
    for mut s in snapshots {
        if let Some(at) = input.occurred_at {
            let created = bindings::created(c, &s.route.conversation_id)?;
            if at < created {
                s.consent = None;
            }
        }
        candidates.push(candidate(s)?);
    }
    Ok(Selection {
        source,
        candidates,
        historical: historical as usize,
    })
}
fn scopes(c: &Connection, selected: &Selection) -> Result<Vec<AuthorityScope>> {
    let mut scopes = vec![];
    for candidate in &selected.candidates {
        scopes.extend(crate::authority_admission::conversation_scopes(
            c,
            &candidate.view.conversation_id,
            AuthorityMode::Write,
        )?);
    }
    scopes.extend(crate::provider_message_endpoints::account(c, &selected.source.policy)?.1);
    Ok(scopes)
}
struct Authorized {
    saved: Snapshot,
    sender: Actor,
    until: i64,
}

fn checked(c: &Connection, candidate: &Candidate, consent: bool) -> Result<Authorized> {
    let saved: Snapshot =
        serde_json::from_value(candidate.source.clone()).map_err(|_| invalid())?;
    let r = route(c, &saved.route.id)?;
    let p = crate::provider_message_endpoints::current(c, &r)?.ok_or_else(Error::forbidden)?;
    let actual = bindings::source(c, &r.id)?;
    if r != saved.route
        || p != saved.policy
        || serde_json::from_str::<Value>(&actual).map_err(|_| Error::storage())? != saved.binding
    {
        return Err(Error::forbidden());
    }
    let actor = actor_from_connection(c, &r.credential_id)?;
    actor.require("send")?;
    let account = actor_from_connection(c, &p.account_credential_id)?;
    if authorized_conversation(c, &actor, &r.conversation_id)?.closed {
        return Err(Error::forbidden());
    }
    for m in &saved.audience {
        if crate::audience::member(c, &m.identity_id, &r.conversation_id, true)? != *m
            || !actor.permits_recipient(&m.identity_id)
            || !account.permits_recipient(&m.identity_id)
        {
            return Err(Error::forbidden());
        }
    }
    let mut until = account.expires_at.min(actor.expires_at);
    if consent {
        let current = crate::sms_eligibility::eligible(
            c,
            &r.target,
            r.source.as_deref().unwrap_or_default(),
            &r.conversation_id,
        )?
        .ok();
        if saved.consent.is_none() || current != saved.consent {
            return Err(Error::forbidden());
        }
        let grant = current.as_deref().ok_or_else(Error::forbidden)?;
        let index = bindings::installed(c).ok_or_else(Error::forbidden)?;
        until = until.min(index.routing.dispatch_deadline(
            grant,
            &r.target,
            r.source.as_deref().unwrap_or_default(),
            &r.conversation_id,
        )?);
    }
    Ok(Authorized {
        saved,
        sender: actor,
        until,
    })
}
fn deliver(
    c: &Connection,
    batch: &mut incoming::Batch,
    hold: &voice::Hold,
    candidate: &Candidate,
    admission: Authorized,
    actor: &Actor,
    operation: &str,
    command: &str,
    store: &Store,
) -> Result<IncomingContact> {
    let Authorized {
        saved,
        sender,
        until,
    } = admission;
    if saved
        .audience
        .iter()
        .any(|m| !actor.permits_recipient(&m.identity_id))
    {
        return Err(Error::forbidden());
    }
    let decided = incoming::with_contacts(c, |base| {
        batch.contacts.message(
            base,
            &hold.id,
            actor,
            operation,
            command,
            candidate,
            store.limits().operation_receipts,
        )
    })?
    .ok_or_else(Error::forbidden)?;
    batch.address_sms(c, store, &sender, &decided, &saved.audience, until)?;
    decided.view()
}
pub(crate) fn receive(
    store: &Store,
    input: &SmsObservation<'_>,
    routes: Option<&[String]>,
) -> Result<bool> {
    if !bounded(input.provider_id, 256)
        || !bounded(input.event_id, 256)
        || !bounded(input.event_digest, 128)
        || input.body.is_empty()
        || input.body.len() > store.limits().message_bytes
        || crate::sms_eligibility::control_kind(input.body).is_some()
        || input
            .occurred_at
            .is_some_and(|at| at <= 0 || at > crate::now() + 60)
    {
        return Err(invalid());
    }
    store.require_runtime_owner()?;
    let scope = routes
        .map(serde_json::to_string)
        .transpose()
        .map_err(|_| Error::storage())?;
    let held = store.stable_authority(
        &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
        || {
            let c = store.connection()?;
            scopes(&c, &select(&c, input, &scope)?)
        },
    )?;
    let mut c = store.connection()?;
    let tx = c
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|_| Error::storage())?;
    let selection = select(&tx, input, &scope)?;
    if !store.authority_covers(&held, &scopes(&tx, &selection)?) {
        return Err(Error::forbidden());
    }
    if crate::sms_eligibility::has_control_event(&tx, input.event_id)? {
        return Err(conflict());
    }
    let mut batch = incoming::Batch::decisions(&tx)?;
    let actor = actor_from_connection(&tx, &selection.source.policy.account_credential_id)?;
    let eligible: Vec<_> = selection
        .candidates
        .iter()
        .filter(|candidate| candidate.source["consent"].is_string())
        .cloned()
        .collect();
    let (reason, candidates) = if eligible.is_empty() {
        (
            IncomingContactReason::Ineligible,
            selection.candidates.clone(),
        )
    } else if eligible.len() > 1 {
        (IncomingContactReason::AmbiguousRoute, eligible)
    } else if selection.historical > 1 {
        (IncomingContactReason::HistoricalOverlap, eligible)
    } else {
        (IncomingContactReason::Routed, eligible)
    };
    let payload = serde_json::json!({"kind":"sms","provider_id":input.provider_id,"from":input.from,"to":input.to,"body":input.body,"occurred_at":input.occurred_at});
    let id = capture_inner(
        &tx,
        &Capture {
            source: Source {
                kind: IncomingContactKind::Sms,
                provider: "telnyx",
                account_reference: &selection.source.policy.secret_reference,
                credential_id: &selection.source.policy.account_credential_id,
                binding: serde_json::json!({"route_owner_id":actor.identity_id, "account_reference":selection.source.policy.secret_reference}),
            },
            provider_id: input.provider_id,
            event_id: input.event_id,
            event_digest: input.event_digest,
            payload,
            candidates,
            reason,
        },
        store,
        &mut batch,
    )?;
    let tenant = tenant(&tx, &actor.identity_id)?;
    let original = incoming::with_contacts(&tx, |base| {
        batch.contacts.hold(base, &id).ok_or_else(Error::forbidden)
    })?
    .ok_or_else(Error::forbidden)?;
    if original.owner != actor.identity_id
        || original.tenant != tenant
        || original.channel != IncomingContactKind::Sms
        || original
            .candidates
            .iter()
            .any(|v| !actor.permits_recipient(&v.identity_id))
    {
        return Err(Error::forbidden());
    }
    let mut delivered = false;
    if let Some((chosen, _)) = &original.delivered {
        // Accept another authenticated receipt only against the old route.
        // A duplicate never publishes a second message or changes its audience.
        let saved = checked(&tx, chosen, false)?.saved;
        if saved
            .audience
            .iter()
            .any(|m| !actor.permits_recipient(&m.identity_id))
        {
            return Err(Error::forbidden());
        }
    } else if !original.rejected {
        match original.reason.as_str() {
            "routed" => {
                let [chosen] = original.candidates.as_slice() else {
                    return Err(conflict());
                };
                let operation = format!("icauto_{}", digest(id.as_bytes()));
                let admission = checked(&tx, chosen, true)?;
                deliver(
                    &tx, &mut batch, &original, chosen, admission, &actor, &operation, AUTO, store,
                )?;
                delivered = true;
            }
            "ineligible" => {
                let operation = format!("icignore_{}", digest(id.as_bytes()));
                let intent = encoded(&(&id, 0, "No original current enrollment"))?;
                incoming::with_contacts(&tx, |base| {
                    batch.contacts.decide(
                        base,
                        &id,
                        &actor,
                        &operation,
                        "incoming-contact.reject",
                        &intent,
                        None,
                        crate::now(),
                        store.limits().operation_receipts,
                    )
                })?
                .ok_or_else(Error::forbidden)?;
            }
            _ => (),
        }
    }
    batch.commit(store, tx, || actor.expires_at > crate::now())?;
    Ok(delivered)
}
impl Store {
    /// Resolve only an original SMS candidate. Voice uses its own authenticated
    /// observation/owned Session import and cannot be coerced into this path.
    pub fn resolve_incoming_sms_contact(
        &self,
        credential: &str,
        operation: &str,
        id: &str,
        expected_revision: u64,
        candidate_id: &str,
    ) -> Result<IncomingContact> {
        for value in [operation, id, candidate_id] {
            connect_protocol::transitions::id(value)?;
        }
        let derive = |c: &Connection| -> Result<(Vec<AuthorityScope>,Actor,String,voice::Hold,Authorized)> {
            let (actor, tenant) = admin(c, credential)?;
            let original = visible(c, &actor, &tenant, id)?;
            if original.channel != IncomingContactKind::Sms { return Err(conflict()); }
            let chosen = original.candidates
                .iter()
                .find(|p| p.view.id == candidate_id)
                .ok_or_else(Error::forbidden)?;
            let admission = checked(c, chosen, true)?;
            let mut scopes = crate::authority_admission::conversation_scopes(
                c,
                &chosen.view.conversation_id,
                AuthorityMode::Write,
            )?;
            scopes.extend(crate::provider_message_endpoints::account(c, &admission.saved.policy)?.1);
            scopes.push(AuthorityScope::identity(
                &actor.identity_id,
                AuthorityMode::Read,
            )?);
            Ok((scopes,actor,tenant,original,admission))
        };
        let held = self.stable_authority(
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || derive(&*self.connection()?).map(|v| v.0),
        )?;
        let mut c = self.connection()?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let (scopes, actor, tenant, original, admission) = derive(&tx)?;
        if !self.authority_covers(&held, &scopes) {
            return Err(Error::forbidden());
        }
        let current = original.view()?;
        if current.kind != IncomingContactKind::Sms
            || matches!(
                current.reason,
                IncomingContactReason::ResourceConflict | IncomingContactReason::Ineligible
            )
        {
            return Err(conflict());
        }
        let intent = encoded(&(id, expected_revision, candidate_id))?;
        if replay(&tx, &actor, &tenant, operation, RESOLVE, &intent)? {
            if current.state != IncomingContactState::Resolved
                || current.decision.as_ref().is_none_or(|d| {
                    d.operation_id != operation
                        || d.actor_identity_id != actor.identity_id
                        || d.candidate_id.as_deref() != Some(candidate_id)
                        || d.message_id.is_none()
                })
            {
                return Err(conflict());
            }
            return Ok(current);
        }
        if current.state != IncomingContactState::Held || current.revision != expected_revision {
            return Err(conflict());
        }
        let chosen = original
            .candidates
            .iter()
            .find(|p| p.view.id == candidate_id)
            .ok_or_else(Error::forbidden)?;
        let mut batch = incoming::Batch::decisions(&tx)?;
        let result = deliver(
            &tx, &mut batch, &original, chosen, admission, &actor, operation, RESOLVE, self,
        )?;
        batch.commit(self, tx, || actor.expires_at > crate::now())?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests;
