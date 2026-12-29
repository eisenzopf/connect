//! Frozen terminal Session intent and one atomic original-record commit.
use super::*;

#[derive(Clone)]
pub struct RecordIntent {
    pub uuid: String,
    pub scope: RecordScope,
    pub policy: String,
    pub retention: connect_protocol::record_retention::Policy,
    pub snapshot: serde_json::Value,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordSourceEpoch {
    pub source_group: String,
    pub participant_id: String,
    pub membership_epoch: u64,
}
/// Trusted local worker totals. Never retain the order of refusals, record
/// identifiers, diagnostic messages or arbitrary strings from a transform.
#[derive(Clone, Default, Debug, PartialEq, Eq)]
pub struct RecordIntentBatch {
    pub examined: usize,
    pub stored: usize,
    pub failed: usize,
    pub refusal_codes: std::collections::BTreeMap<&'static str, usize>,
}
impl RecordIntentBatch {
    /// Count a single attempted item. An already resolved intent is a no-op.
    pub fn observe(&mut self, outcome: Result<bool>) {
        self.examined += 1;
        match outcome {
            Ok(true) => self.stored += 1,
            Ok(false) => (),
            Err(error) => {
                const CODES: &[&str] = &[
                    "authority-busy",
                    "authority-unavailable",
                    "cancelled",
                    "capacity-exceeded",
                    "conflict",
                    "forbidden",
                    "invalid-request",
                    "storage-unavailable",
                    "unauthorized",
                ];
                let code = CODES
                    .iter()
                    .copied()
                    .find(|code| *code == error.code.as_str())
                    .unwrap_or("other");
                self.failed += 1;
                *self.refusal_codes.entry(code).or_default() += 1;
            }
        }
    }

    /// A mixed refusal must never be mistaken for transient contention.
    pub fn only_authority_busy(&self) -> bool {
        self.failed > 0
            && self.refusal_codes.len() == 1
            && self.refusal_codes.get("authority-busy") == Some(&self.failed)
    }
}
pub(super) fn intent(c: &Connection, uuid: &str) -> Result<Option<RecordIntent>> {
    if objects::installed(c).is_some() {
        return objects::intent(c, uuid);
    }
    let value:Option<(String,String,String,String,String)>=c.query_row("SELECT tenant_id,conversation_id,session_id,policy,snapshot_json FROM session_record_intents WHERE uuid=?1 AND state='pending'",[uuid],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional().map_err(|_|Error::storage())?;
    value
        .map(
            |(tenant_id, conversation_id, session_id, policy, snapshot)| {
                Ok(RecordIntent {
                    uuid: uuid.into(),
                    scope: RecordScope {
                        tenant_id,
                        conversation_id,
                        session_id,
                    },
                    policy,
                    retention: {
                        let text: String = c
                            .query_row(
                                "SELECT policy_json FROM session_record_retention WHERE uuid=?1",
                                [uuid],
                                |r| r.get(0),
                            )
                            .map_err(|_| Error::storage())?;
                        let policy: connect_protocol::record_retention::Policy =
                            serde_json::from_str(&text).map_err(|_| Error::storage())?;
                        policy.validate()?;
                        policy
                    },
                    snapshot: serde_json::from_str(&snapshot).map_err(|_| Error::storage())?,
                })
            },
        )
        .transpose()
}
impl Store {
    /// Trusted bounded work discovery. Pending means storage is unconfirmed;
    /// neither cancellation nor a failed response proves that no write committed.
    pub fn pending_record_intents(&self, limit: usize) -> Result<Vec<String>> {
        if !(1..=32).contains(&limit) {
            return Err(Error::new(
                "invalid-request",
                "Record work batch must contain one to 32 items",
            ));
        }
        self.stage_terminal_records(limit)?;
        let c = self.connection()?;
        let pending = objects::pending(&c, limit)?;
        if objects::installed(&c).is_some() {
            return Ok(pending);
        }
        let mut q=c.prepare("SELECT uuid FROM session_record_intents WHERE state='pending' ORDER BY session_id LIMIT ?1").map_err(|_|Error::storage())?;
        let rows = q
            .query_map([limit], |r| r.get(0))
            .map_err(|_| Error::storage())?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| Error::storage());
        rows
    }
    /// The callback is bounded, synchronous and performs no IO. It converts the
    /// exact frozen metadata to canonical record bytes and original source epochs.
    /// Snapshot release, record and source index commit together. A lost response
    /// recovers the completed state without recreating a redacted/deleted record.
    pub fn finalize_record_intent(
        &self,
        uuid: &str,
        transform: impl FnOnce(&RecordIntent) -> Result<(RecordBytes, Vec<RecordSourceEpoch>)>,
    ) -> Result<bool> {
        let id = uuid::Uuid::parse_str(uuid).map_err(|_| Error::forbidden())?;
        if id.to_string() != uuid {
            return Err(Error::forbidden());
        }
        let needed = {
            let c = self.connection()?;
            let Some(intent) = intent(&c, uuid)? else {
                return Ok(false);
            };
            crate::authority_admission::conversation_scopes(
                &c,
                &intent.scope.conversation_id,
                AuthorityMode::Write,
            )?
        };
        let held = self
            .authority
            .acquire(&needed, &AuthorityWait::new(Duration::from_secs(2)))?;
        let _held = self.record_reservation(uuid, AuthorityMode::Write)?;
        let mut c = self.connection()?;
        c.bind_available_mutation_authority(self, &held)?;
        let tx = c
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let tx = crate::artifacts::Transaction::new(self, tx);
        let Some(intent) = intent(&tx, uuid)? else {
            return Ok(false);
        };
        let current = crate::authority_admission::conversation_scopes(
            &tx,
            &intent.scope.conversation_id,
            AuthorityMode::Write,
        )?;
        if !self.authority_covers(&held, &current) {
            return Err(Error::forbidden());
        }
        let (bytes, epochs) = transform(&intent)?;
        bytes.validate()?;
        if bytes.uuid != intent.uuid || epochs.len() > 4096 {
            return Err(conflict());
        }
        let managed = objects::intent(&tx, uuid)?.is_some();
        if !managed {
            crate::authority_facts::refuse_retired_write(&tx)?;
            put(self, &tx, &intent.scope, &bytes, true)?;
        }
        for epoch in &epochs {
            if !valid_id(&epoch.source_group)
                || !valid_id(&epoch.participant_id)
                || epoch.membership_epoch == 0
                || epoch.membership_epoch > MAX_REVISION
            {
                return Err(conflict());
            }
        }
        if managed {
            crate::membership::journal::validate_record_epochs(
                &tx,
                &intent.scope.conversation_id,
                &intent.scope.tenant_id,
                &epochs,
            )?;
        } else if !epochs.is_empty() {
            let original:bool=tx.query_row("SELECT NOT EXISTS(
                SELECT 1 FROM json_each(?1) e WHERE NOT EXISTS(
                    SELECT 1 FROM participants p WHERE p.participant_id=json_extract(e.value,'$.participant_id')
                        AND p.conversation_id=?2 AND p.tenant_id=?3
                        AND p.membership_epoch>=json_extract(e.value,'$.membership_epoch')))",
                params![serde_json::to_string(&epochs).map_err(|_|Error::storage())?,intent.scope.conversation_id,intent.scope.tenant_id],|r|r.get(0))
                .map_err(|_|Error::storage())?;
            if !original {
                return Err(Error::forbidden());
            }
        }
        if managed {
            objects::create(self, &tx, &intent.scope, bytes, Some(epochs))?;
            tx.commit()?;
            return Ok(true);
        }
        for epoch in &epochs {
            tx.execute(
                "INSERT OR IGNORE INTO session_record_audiences VALUES(?1,?2,?3,?4)",
                params![
                    uuid,
                    epoch.source_group,
                    epoch.participant_id,
                    epoch.membership_epoch
                ],
            )
            .map_err(|_| Error::storage())?;
        }
        let owner = crate::audience::source_owner(
            &tx,
            &intent.scope.conversation_id,
            connect_protocol::membership::ContentKind::Session,
            &intent.scope.session_id,
        )?
        .ok_or_else(Error::forbidden)?;
        tx.execute(
            "INSERT INTO audience_resources(kind,id,conversation_id,owner_id)
            VALUES('record',?1,?2,?3)",
            params![uuid, intent.scope.conversation_id, owner],
        )
        .map_err(|_| Error::storage())?;
        tx.execute("UPDATE session_record_intents SET state='ready',snapshot_json=NULL WHERE uuid=?1 AND state='pending'",[uuid]).map_err(|_|Error::storage())?;
        // The readiness hint and canonical bytes commit together. This is
        // metadata only; projection checks record_get and current source access.
        let recipients = crate::audience::source_members(
            &tx,
            &intent.scope.conversation_id,
            connect_protocol::membership::ContentKind::Session,
            &intent.scope.session_id,
        )?;
        if !crate::conversations::capacity(&tx, recipients.len() as u64, 0, self)? {
            return Err(Error::new(
                "capacity-exceeded",
                "Record readiness journal capacity exceeded",
            ));
        }
        let data = serde_json::json!({"source_kind":"record","source_id":uuid,"record":connect_protocol::events::RecordAvailability::Ready {session_id:intent.scope.session_id.clone(),uuid:uuid.into(),revision:1}});
        let provenance = serde_json::json!({"kind":"connect-record-outcome","correlation_id":uuid});
        let data = serde_json::to_string(&data).map_err(|_| Error::storage())?;
        let provenance = serde_json::to_string(&provenance).map_err(|_| Error::storage())?;
        let revision = super::mutations::session_revision(&tx, &intent.scope.session_id)?;
        let rows: Vec<_> = recipients
            .iter()
            .map(|recipient| crate::journal_append::JournalRow {
                data_json: Some(data.clone()),
                resource_revision: revision,
                source_json: Some(provenance.clone()),
                ..crate::journal_append::JournalRow::new(
                    format!("evt_{}", uuid::Uuid::new_v4().simple()),
                    recipient,
                    &intent.scope.conversation_id,
                    "record_ready",
                )
            })
            .collect();
        crate::journal_append::append_all(&tx, &rows)?;
        super::readiness::capture(&tx, &intent.scope, uuid)?;
        tx.commit()?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
