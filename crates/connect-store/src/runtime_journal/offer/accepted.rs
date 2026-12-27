//! Installed readers use the exact published acceptance revision.
//! Reopening an interrupted, definitely unissued offer keeps its original.
use super::*;

const ACCEPTED: &str = "
SELECT f.body, d.recipient_k
FROM identities i
JOIN conversations c ON c.tenant_id=i.tenant_id
JOIN durable_journal_facts o ON o.tenant_k=i.durable_tenant_k
   AND o.actor_k=i.durable_principal_k AND o.mutation_id=?3
JOIN durable_journal_facts f ON f.original_seq=o.seq AND f.subject_k=o.subject_k
   AND f.tenant_k=o.tenant_k AND f.actor_k=o.actor_k AND f.conversation_k=o.conversation_k
   AND f.session_k IS o.session_k AND f.subject_kind=o.subject_kind
JOIN durable_journal_deliveries d ON d.seq=f.seq AND d.recipient_k=f.actor_k
WHERE i.id=?1 AND i.revoked=0 AND c.id=?2 AND c.conversation_k=o.conversation_k
  AND o.seq=o.original_seq AND o.kind=2 AND o.subject_kind=13 AND o.format_version=1
  AND o.digest IS NOT NULL AND length(o.digest)=32 AND o.terminal=0
  AND f.format_version=1 AND f.revision=?4 AND f.terminal=0
  AND ((f.kind=2 AND f.seq=o.seq) OR (f.kind=7 AND f.seq>o.seq))
  AND d.projection=1 AND d.membership_epoch=?5 AND (?6 IS NULL OR o.seq=?6)
LIMIT 2";

impl Acceptance<'_> {
    pub(super) fn device_acceptance(
        &self,
        c: &Connection,
        actor: &crate::Actor,
        original: Option<i64>,
    ) -> Result<Option<String>> {
        if let Some(owner) = crate::authority_facts::active_owner(c) {
            if let Some(binding) = owner.session_writer.get() {
                let writer = binding.durable.upgrade().ok_or_else(Error::storage)?;
                let room = crate::membership::journal::room(c, self.conversation)?;
                let (tenant, principal) =
                    crate::identity::directory::keys(c, &actor.identity_id, &room.tenant)?;
                let address = connect_durable::PrincipalKey::new(
                    connect_durable::TenantKey::new(tenant),
                    principal,
                );
                let id = format!("rt-{}-{}-0", self.record, self.accepted_revision);
                crate::authority_facts::used_process_state();
                let Some(event) = writer
                    .device_acceptance(address, room.key, &id, original)
                    .map_err(|_| Error::storage())?
                else {
                    return Ok(None);
                };
                if !owner.current() {
                    return Err(Error::forbidden());
                }
                return self.validate_event(actor, &event);
            }
        }
        self.cold_acceptance(c, actor, original)
    }
    fn cold_acceptance(
        &self,
        c: &Connection,
        actor: &crate::Actor,
        original: Option<i64>,
    ) -> Result<Option<String>> {
        let mut stmt = c.prepare_cached(ACCEPTED).map_err(|_| Error::storage())?;
        let mut rows = stmt
            .query(params![
                actor.identity_id,
                self.conversation,
                self.operation,
                self.accepted_revision,
                self.epoch,
                original
            ])
            .map_err(|_| Error::storage())?;
        let Some(row) = rows.next().map_err(|_| Error::storage())? else {
            return Ok(None);
        };
        let body = row
            .get_ref(0)
            .map_err(|_| Error::storage())?
            .as_blob()
            .map_err(|_| Error::storage())?;
        let recipient = row.get(1).map_err(|_| Error::storage())?;
        let event = connect_durable::device_ledger::projection(body, recipient)
            .map_err(|_| Error::storage())?
            .ok_or_else(Error::storage)?;
        if rows.next().map_err(|_| Error::storage())?.is_some() {
            return Err(Error::storage());
        }
        self.validate_event(actor, &event)
    }
    fn validate_event(
        &self,
        actor: &crate::Actor,
        event: &connect_durable::device_ledger::Projection,
    ) -> Result<Option<String>> {
        let source: connect_protocol::events::EventSource =
            serde_json::from_str(&event.source_json).map_err(|_| Error::storage())?;
        if source.kind != "operation-ledger"
            || source.correlation_id != self.operation
            || event.kind != "operation_accepted"
            || event.recipient != actor.identity_id
            || event.conversation_id != self.conversation
            || event.participant != self.participant
            || event.epoch != self.epoch
            || event.revision != self.accepted_revision
            || event.event_id != format!("rt-{}-{}-0", self.record, self.accepted_revision)
        {
            return Ok(None);
        }
        Ok(Some(event.data_json.clone()))
    }
}
