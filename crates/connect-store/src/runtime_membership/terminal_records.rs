//! A terminal Session fact implies one record obligation. Projection queues
//! it without touching SQLite. The record worker owns durable record writes,
//! including restart deduplication under the original Session id.
use super::*;
use connect_protocol::record_retention::Policy;
use rusqlite::{params, Connection};
use serde_json::json;

pub(super) fn policy(c: &Connection) -> Result<Policy> {
    if let Some(owner) = crate::authority_facts::active_owner(c) {
        if let Some(binding) = owner.session_writer.get() {
            return binding.records.policy.current();
        }
        if let Some(policy) = owner
            .startup_record_policy
            .lock()
            .map_err(|_| Error::storage())?
            .clone()
        {
            return Ok(policy);
        }
    }
    let bytes: String = c
        .query_row(
            "SELECT policy_json FROM record_retention_settings WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .map_err(|_| Error::storage())?;
    let policy: Policy = serde_json::from_str(&bytes).map_err(|_| Error::storage())?;
    policy.validate()?;
    Ok(policy)
}

impl Installed {
    fn retention_policy(&self) -> Result<Policy> {
        let owner = self
            .owner
            .upgrade()
            .filter(|o| o.current())
            .ok_or_else(Error::storage)?;
        if let Some(binding) = owner.session_writer.get() {
            return binding.records.policy.current();
        }
        Ok(self
            .standalone_retention
            .read()
            .map_err(|_| Error::storage())?
            .clone())
    }
}

pub(super) struct Pending {
    tenant: String,
    conversation: String,
    snapshot: serde_json::Value,
}
impl Pending {
    pub(super) fn capture(roster: &RuntimeRoster, index: &Installed) -> Result<Option<Self>> {
        let session = &roster.session;
        if !matches!(
            session.state.as_str(),
            "ended" | "cancelled" | "failed" | "rejected"
        ) {
            return Ok(None);
        }
        let retention = match &roster.record_retention {
            Some(policy) => policy.clone(),
            None => index.retention_policy()?,
        };
        retention.validate()?;
        let mut members = roster.members.iter().collect::<Vec<_>>();
        members.sort_unstable_by(|a, b| a.member.participant_id.cmp(&b.member.participant_id));
        let appearances=members.iter().take(256).map(|m|json!({
            "participant_id":m.member.participant_id,"membership_epoch":m.member.membership_epoch,
            "role":m.role,"state":m.state,
        })).collect::<Vec<_>>();
        let audience=members.iter().take(256).map(|m|json!({
            "participant_id":m.member.participant_id,"membership_epoch":m.member.membership_epoch,
        })).collect::<Vec<_>>();
        let connections = &roster.record_connections;
        Ok(Some(Self {
            tenant: roster.tenant.clone(),
            conversation: session.conversation_id.clone(),
            snapshot: json!({
                "version":1,"state":session.state,"started_at":session.created_at,
                "ended_at":session.updated_at,"reason":session.ended_reason,
                "reason_code":roster.terminal_reason_code,"reason_truncated":0,
                "media":session.media,"retention":retention,
                "appearance_count":members.len(),"appearances":appearances,
                "connection_count":connections.len(),"connections":&connections[..connections.len().min(512)],
                "audience_count":members.len(),"audience":audience,
            }),
        }))
    }
}

impl Store {
    pub fn runtime_record_retention(&self) -> Result<Policy> {
        let owner = self.require_runtime_owner()?;
        owner
            .memberships
            .0
            .get()
            .ok_or_else(Error::storage)?
            .retention_policy()
    }

    pub(crate) fn refresh_runtime_record_retention(&self, c: &Connection) -> Result<()> {
        if let Some(owner) = crate::authority_facts::active_owner(c) {
            if let Some(index) = owner.memberships.0.get() {
                let current = policy(c)?;
                *index
                    .standalone_retention
                    .write()
                    .map_err(|_| Error::storage())? = current;
            }
        }
        Ok(())
    }

    pub(crate) fn has_terminal_records(&self) -> Result<bool> {
        let owner = self.require_runtime_owner()?;
        let Some(index) = owner.memberships.0.get() else {
            return Ok(false);
        };
        let entries = index.directory.read().map_err(|_| Error::storage())?;
        Ok(!entries.records.is_empty())
    }

    pub(crate) fn stage_terminal_records(&self, limit: usize) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let Some(index) = owner.memberships.0.get() else {
            return Ok(());
        };
        let records = index
            .directory
            .read()
            .map_err(|_| Error::storage())?
            .records
            .iter()
            .take(limit)
            .map(|(sid, item)| (sid.clone(), item.clone()))
            .collect::<Vec<_>>();
        for (sid, pending) in records {
            let held =
                self.runtime_conversation_authority(|_| Ok(vec![pending.conversation.clone()]))?;
            let mut c = self.connection_with_authority(&held)?;
            let tx = c.transaction().map_err(|_| Error::storage())?;
            self.require_runtime_conversations(
                &tx,
                &held,
                std::slice::from_ref(&pending.conversation),
            )?;
            if let Some(binding) = owner.session_writer.get() {
                let writer = binding.durable.upgrade().ok_or_else(Error::storage)?;
                let scope = crate::records::RecordScope {
                    tenant_id: pending.tenant.clone(),
                    conversation_id: pending.conversation.clone(),
                    session_id: sid.clone(),
                };
                binding
                    .records
                    .vault
                    .enqueue(&writer, scope, pending.snapshot.clone())?;
            } else {
                let body =
                    serde_json::to_string(&pending.snapshot).map_err(|_| Error::storage())?;
                tx.execute("INSERT INTO session_record_intents(session_id,tenant_id,conversation_id,policy,snapshot_json)
                VALUES(?1,?2,?3,'connect-session-metadata-v1',?4) ON CONFLICT(session_id) DO NOTHING",
                params![sid,pending.tenant,pending.conversation,body]).map_err(|_|Error::storage())?;
            }
            tx.commit().map_err(|_| Error::storage())?;
            drop(c);
            let mut entries = index.directory.write().map_err(|_| Error::storage())?;
            if entries
                .records
                .get(&sid)
                .is_some_and(|old| Arc::ptr_eq(old, &pending))
            {
                entries.records.remove(&sid);
            }
        }
        Ok(())
    }
}
