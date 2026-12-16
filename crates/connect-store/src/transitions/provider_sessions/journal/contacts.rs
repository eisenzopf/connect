//! Private account custody is a suffix of the provider append. The sealed
//! predecessor links bind the suffix to every observation through the original
//! call digest. No provider capability or public delivery is reconstructed.
use super::*;
use connect_durable::session_journal::{MAX_FACTS, SUBJECT_INCOMING_CONTACT};
use voice::Event;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SealedContact {
    installation: String,
    seq: i64,
    tenant: i64,
    actor: i64,
    previous: Option<[u8; 32]>,
    remaining: u32,
    event: Event,
}

impl SealedContact {
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        let (revision, mutation_id) = match self.event.operation() {
            Some(id) => (2, id.to_owned()),
            None => (
                1,
                format!(
                    "{}{}",
                    self.event.capture_prefix(),
                    hex::encode(Sha256::digest(&body))
                ),
            ),
        };
        Ok(Fact {
            tenant_k: self.tenant,
            actor_k: self.actor,
            session_k: None,
            conversation_k: None,
            subject_k: session_address(self.tenant, self.actor, self.event.id()),
            subject_kind: SUBJECT_INCOMING_CONTACT,
            revision: Some(revision),
            occurred_ms: self
                .event
                .at()
                .checked_mul(1000)
                .ok_or_else(Error::storage)?,
            phase: Phase::Immediate {
                mutation_id,
                digest: Sha256::digest(&body).into(),
            },
            body,
            deliveries: vec![],
        })
    }
}
impl Store {
    pub fn check_incoming_contact(entry: &Entry) -> Result<()> {
        let f = &entry.fact;
        let Phase::Immediate {
            mutation_id,
            digest,
        } = &f.phase
        else {
            return Err(Error::storage());
        };
        if entry.seq <= 0
            || f.subject_kind != SUBJECT_INCOMING_CONTACT
            || f.actor_k <= 0
            || f.tenant_k <= 0
            || f.conversation_k.is_some()
            || f.session_k.is_some()
            || !f.deliveries.is_empty()
            || f.body.len() <= 28
            || mutation_id.is_empty()
            || !matches!(f.revision, Some(1 | 2))
            || (f.revision == Some(1)
                && !["voice_capture_", "sms_capture_"]
                    .iter()
                    .any(|prefix| *mutation_id == format!("{prefix}{}", hex::encode(digest))))
            || <[u8; 32]>::from(Sha256::digest(&f.body)) != *digest
        {
            return Err(Error::storage());
        }
        Ok(())
    }
}

fn verify_binding(e: &Event, call: &Call, tenant: i64) -> Result<()> {
    let source = &call.admission.source;
    if e.call() != Some(&call.id)
        || call.tenant != tenant
        || e.owner() != source.route_owner_id
        || e.room() != source.request.conversation_id
        || e.binding()
            != Some((
                call.ingress.as_deref().ok_or_else(Error::storage)?,
                call.provider.as_deref().ok_or_else(Error::storage)?,
                source.request.session_id.as_str(),
            ))
    {
        return Err(Error::storage());
    }
    Ok(())
}

/// Resolve each distinct account and credential once while the authority
/// guard and writer are held. Account decisions have no room delivery.
pub(super) fn stage(
    tx: &Connection,
    vault: &Vault,
    planned: &BTreeMap<String, Call>,
    facts: &mut Vec<Fact>,
    head: &(String, i64, i64),
    events: &[Event],
) -> Result<i64> {
    if facts.len().saturating_add(events.len()) > MAX_FACTS {
        return Err(Error::new(
            "capacity-exceeded",
            "Incoming contact scan exceeds journal capacity",
        ));
    }
    let mut issued = BTreeSet::new();
    let mut until = i64::MAX;
    let mut principals = BTreeMap::new();
    let mut grants = BTreeSet::new();
    for (pos, e) in events.iter().enumerate() {
        if grants.insert((e.owner(), e.credential())) {
            let actor = crate::identity::actor_from_connection(tx, e.credential())?;
            if actor.identity_id != e.owner() {
                return Err(Error::forbidden());
            }
            until = until.min(actor.expires_at);
        }
        let (tenant, actor) = match principals.entry((e.tenant(), e.owner())) {
            std::collections::btree_map::Entry::Occupied(v) => *v.get(),
            std::collections::btree_map::Entry::Vacant(v) => {
                let owner = crate::identity::directory::lookup(tx, e.owner())?;
                if owner.revoked || owner.tenant_id != e.tenant() {
                    return Err(Error::forbidden());
                }
                let keys = owner.keys.ok_or_else(Error::forbidden)?;
                *v.insert(keys)
            }
        };
        if let Some(id) = e.call() {
            if !issued.insert(id) {
                return Err(conflict());
            }
            verify_binding(e, planned.get(id).ok_or_else(Error::storage)?, tenant)?;
        }
        let sealed = SealedContact {
            installation: head.0.clone(),
            seq: head
                .1
                .checked_add(i64::try_from(facts.len()).map_err(err)?)
                .ok_or_else(Error::storage)?,
            tenant,
            actor,
            previous: facts.last().map(|f| Sha256::digest(&f.body).into()),
            remaining: u32::try_from(events.len() - pos).map_err(err)?,
            event: e.clone(),
        };
        let body = vault.seal_provider(serde_json::to_vec(&sealed).map_err(err)?)?;
        facts.push(sealed.fact(body)?);
    }
    if issued.len() != planned.len() {
        return Err(Error::storage());
    }
    Ok(until)
}

#[derive(Default)]
pub(super) struct Replay {
    pending: BTreeSet<String>,
    sms: Option<(i64, [u8; 32], String, i64, i64)>,
    next: Option<(i64, [u8; 32])>,
    remaining: Option<u32>,
}
impl Replay {
    pub(super) fn finish(&self) -> Result<()> {
        if self.pending.is_empty()
            && self.sms.is_none()
            && self.next.is_none()
            && self.remaining.is_none()
        {
            Ok(())
        } else {
            Err(Error::storage())
        }
    }
    pub(super) fn observe(&mut self, d: &Decision, body: &[u8]) -> Result<()> {
        if self.remaining.is_some() || self.next.is_some_and(|(seq, _)| seq != d.seq) {
            return Err(Error::storage());
        }
        match &d.change {
            Change::Scanned { contacts, .. } if *contacts != 0 && self.pending.is_empty() => {
                self.remaining = Some(*contacts)
            }
            Change::Import { .. } => {
                if !self.pending.insert(d.id.clone()) || self.pending.len() >= MAX_FACTS {
                    return Err(Error::storage());
                }
            }
            _ => return self.finish(),
        }
        self.next = Some((
            d.seq.checked_add(1).ok_or_else(Error::storage)?,
            Sha256::digest(body).into(),
        ));
        Ok(())
    }
    pub(super) fn contact(
        &mut self,
        rows: &mut Calls,
        entry: &Entry,
        installation: &str,
        vault: &Vault,
    ) -> Result<()> {
        let mut bytes = entry.fact.body.clone();
        let contact: SealedContact =
            serde_json::from_slice(vault.open_provider(&mut bytes)?).map_err(err)?;
        if self.next.is_none() {
            if let Some(hash) = contact.previous {
                // A signed SMS immediately precedes its private suffix. Keep
                // its required sequence and hash for the signed message fold.
                self.finish()?;
                if !matches!(contact.remaining, 1 | 2)
                    || contact.seq <= 1
                    || (contact.remaining == 2 && contact.event.capture_prefix() != "sms_capture_")
                {
                    return Err(Error::storage());
                }
                self.sms = Some((
                    contact.seq - 1,
                    hash,
                    contact.event.id().into(),
                    contact.tenant,
                    contact.actor,
                ));
                self.next = Some((contact.seq, hash));
            }
        }
        if contact.installation != installation
            || contact.seq != entry.seq
            || self.next != contact.previous.map(|hash| (contact.seq, hash))
            || self.remaining.is_some_and(|n| n != contact.remaining)
            || contact.remaining == 0
            || contact.remaining as usize > MAX_FACTS
            || entry.fact != contact.fact(entry.fact.body.clone())?
        {
            return Err(Error::storage());
        }
        if let Some(id) = contact.event.call() {
            if !self.pending.remove(id) {
                return Err(Error::storage());
            }
            verify_binding(
                &contact.event,
                rows.by_id.get(id).ok_or_else(Error::storage)?,
                contact.tenant,
            )?;
        }
        if contact.event.message() != (self.sms.is_some() && contact.remaining == 1) {
            return Err(Error::storage());
        }
        if let Some((seq, hash, id, tenant, actor)) = &self.sms {
            if contact.event.id() != id || contact.tenant != *tenant || contact.actor != *actor {
                return Err(Error::storage());
            }
            if contact.remaining == 1 {
                if rows
                    .sms_links
                    .insert(*seq, (*hash, id.clone(), *tenant))
                    .is_some()
                {
                    return Err(Error::storage());
                }
                self.sms = None;
            }
        }
        rows.contacts.apply(contact.event)?;
        if contact.remaining == 1 {
            self.next = None;
            self.remaining = None;
            self.finish()
        } else {
            self.next = Some((
                entry.seq.checked_add(1).ok_or_else(Error::storage)?,
                Sha256::digest(&entry.fact.body).into(),
            ));
            self.remaining = Some(contact.remaining - 1);
            Ok(())
        }
    }
}
