//! Resync from committed, addressed lifetimes. The durable fold checks the
//! original, owner and delivery set on write and replay. Current authority is
//! checked here, with the same disclosure rules as an event cursor.
use super::*;
use crate::events::device_inbox;
use connect_durable::{device_ledger::Recipient, PrincipalKey, TenantKey};
use connect_protocol::membership::MemberView;

pub(super) fn retired(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    bound: &crate::ephemeral_journal::SessionWriter,
    items: &[SnapshotItem],
    bytes: &mut usize,
) -> Result<BTreeMap<String, SnapshotItem>> {
    let sessions: HashSet<_> = items
        .iter()
        .filter_map(|item| match item {
            SnapshotItem::Session(s) => Some(s.id.as_str()),
            _ => None,
        })
        .collect();
    let mut result = BTreeMap::new();
    if sessions.is_empty() || !member.active || member.identity_id != actor.identity_id {
        return Ok(result);
    }
    let cid = &member.conversation_id;
    let (principal, room, tenant) = crate::events::delivery_address(c, &member.identity_id, cid)?;
    let recipient = Recipient {
        principal: PrincipalKey::new(TenantKey::new(tenant), principal),
        identity: member.identity_id.clone(),
        participant: member.participant_id.clone(),
        epoch: member.membership_epoch,
    };
    let writer = bound.durable.upgrade().ok_or_else(Error::storage)?;
    // Pin one committed sequence for the bounded walk. No commit can
    // displace an older delivery while a reader is checking permissions.
    let mut through = crate::events::order::cut(c, 0)?.sessions;
    loop {
        let page = writer
            .retired_device_offers(&recipient, room, cid, bound.previous, through)
            .map_err(|_| Error::storage())?;
        for offer in page.offers {
            if !sessions.contains(offer.session.as_str()) || result.contains_key(&offer.connection)
            {
                continue;
            }
            let state = ConnectionState {
                connection_id: offer.connection,
                session_id: offer.session,
                participant_id: offer.participant,
                membership_epoch: offer.epoch,
                endpoint_id: offer.endpoint,
                device_id: offer.device,
                generation: 2,
                revision: offer.revision,
                stream_revision: None,
                state: "retired".into(),
                replaces: None,
            };
            if !device_inbox::authorized(c, actor, member, offer.owner, &offer.issuer, &state)?
                || !crate::connection_control::private_consultation::visible(
                    c,
                    actor,
                    &state.connection_id,
                )?
            {
                continue;
            }
            let id = state.connection_id.clone();
            let item = SnapshotItem::Connection(state);
            snapshots::charge(bytes, &item)?;
            result.insert(id, item);
        }
        let Some(earlier) = page.earlier else { break };
        through = earlier;
    }
    Ok(result)
}
