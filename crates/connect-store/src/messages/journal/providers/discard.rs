//! A discard acknowledges one known rejection. It does not delete the
//! failed selection or establish that an uncertain send failed.
use super::*;
use connect_protocol::events::{EventSource, JournalData, JournalEvent};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Discard {
    pub(super) principal: i64,
    pub(super) recipients: Vec<Address>,
}
impl Discard {
    pub(super) fn matches(&self, j: &Job, p: &Progress) -> bool {
        j.state == "failed"
            && j.external.is_none()
            && !j.replied
            && j.claim.as_ref().is_none_or(|c| c.conversational)
            && p.state == "cancelled"
            && !p.admit
            && p.claim.is_none()
            && p.observation.is_none()
            && p.external.is_none()
            && p.denied.is_none()
            && !p.replied
            && !p.remember
            && self.principal > 0
            && self
                .recipients
                .windows(2)
                .all(|w| w[0].principal < w[1].principal)
            && self
                .recipients
                .iter()
                .all(|recipient| j.audience.contains(recipient))
    }
}
pub(crate) fn discard(store: &Store, operator: &Actor, id: &str) -> Result<bool> {
    let before = {
        let c = store.connection()?;
        if index(&c).is_none() {
            return Ok(false);
        }
        job(&c, id)?.ok_or_else(Error::forbidden)?
    };
    let guard = store.runtime_conversation_authority(|_| Ok(vec![before.cid.clone()]))?;
    let mut c = store.connection_with_authority(&guard)?;
    let tx = c
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(storage)?;
    let tx = crate::artifacts::Transaction::new(store, tx);
    let j = job(&tx, id)?.ok_or_else(Error::forbidden)?;
    store.require_runtime_conversations(&tx, &guard, std::slice::from_ref(&j.cid))?;
    let actor = crate::identity::actor_from_connection(&tx, &operator.credential_id)?;
    actor.require("admin")?;
    if j.state != "failed" || j.external.is_some() || !store.connector(&j.connector)?.conversational
    {
        return Err(Error::forbidden());
    }
    let person = crate::identity::directory::lookup(&tx, &actor.identity_id)?;
    let (tenant, principal) = person.keys.ok_or_else(Error::forbidden)?;
    if person.revoked || tenant != j.tenant {
        return Err(Error::forbidden());
    }
    let roster = crate::membership::journal::active(&tx, &j.cid)?.ok_or_else(Error::storage)?;
    if roster.is_empty()
        || roster
            .iter()
            .any(|(m, _)| !actor.permits_recipient(&m.identity_id))
        || j.audience
            .iter()
            .any(|a| !actor.permits_recipient(&a.identity))
    {
        return Err(Error::forbidden());
    }
    // Address only unchanged appearances. Revocation and rejoin cannot
    // expand the immutable audience of the original message.
    let mut recipients: Vec<_> = j
        .audience
        .iter()
        .filter(|a| {
            roster
                .iter()
                .any(|(m, k)| a.matches(m) && *k == a.principal)
        })
        .cloned()
        .collect();
    recipients.sort_unstable_by_key(|a| a.principal);
    let mut p = j.next("cancelled")?;
    p.discard = Some(Discard {
        principal,
        recipients,
    });
    stage(&tx, store, p, actor.expires_at)?;
    tx.commit()?;
    Ok(true)
}

pub(crate) fn discard_event(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    seq: i64,
    body: &[u8],
) -> Result<Option<JournalEvent>> {
    if !actor.permits("history") || member.identity_id != actor.identity_id || !member.active {
        return Ok(None);
    }
    let p = serde_json::from_slice::<Signed>(body)
        .map_err(storage)?
        .progress;
    let receipt = p.discard.ok_or_else(Error::storage)?;
    let j = job(c, &p.id)?.ok_or_else(Error::storage)?;
    if j.state != "cancelled"
        || p.revision != j.revision
        || member.conversation_id != j.cid
        || !receipt.recipients.iter().any(|a| a.matches(member))
        || !actor.permits_recipient(&j.sender.identity)
        || !audience::visible(c, actor, &j.cid, ContentKind::Message, &j.message)?
    {
        return Ok(None);
    }
    let message = crate::messages::project(c, actor, &j.cid, &j.message, None, None)?;
    let name = serde_json::to_vec(&(
        "provider-discard/v1",
        &j.cid,
        seq,
        &member.participant_id,
        member.membership_epoch,
    ))
    .map_err(storage)?;
    let event_id = format!("evt_{}", hex::encode(Sha256::digest(name)));
    Ok(Some(JournalEvent {
        source: EventSource {
            kind: "connect-message".into(),
            correlation_id: event_id.clone(),
        },
        event_id,
        cursor: String::new(),
        conversation_id: j.cid,
        session_id: None,
        connection_id: None,
        participant_id: None,
        operation_id: None,
        kind: "provider_job_discarded".into(),
        revision: 1,
        observed_at: p.at,
        audience: vec![MessageRecipient {
            participant_id: member.participant_id.clone(),
            membership_epoch: member.membership_epoch,
        }],
        data: JournalData::Message(message),
    }))
}
