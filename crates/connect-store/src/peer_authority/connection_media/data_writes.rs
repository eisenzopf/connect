//! Trusted writer attribution and reserved historical facts, never IO authority.
use super::*;
use connect_protocol::native_data::{WriteDisposition, WriteObservation, WriteProvenance};
use rusqlite::TransactionBehavior;

// Attribution must not keep an active Session credential or media lease alive.
// A Session receipt cannot satisfy any legacy data reservation or observation.
enum Target {
    Session { record: String },
    Ledger(NativeMediaAdmission),
}

impl Target {
    fn record_id(&self) -> &str {
        match self {
            Self::Session { record } => record,
            Self::Ledger(attempt) => attempt.record_id(),
        }
    }

    fn ledger(&self) -> Result<&NativeMediaAdmission> {
        match self {
            Self::Session { .. } => Err(Error::forbidden()),
            Self::Ledger(attempt) => Ok(attempt),
        }
    }
}

/// Issued only for an actual native offer attempt. No credential, idle reader,
/// or strong installation ownership is retained by this token.
pub struct NativeDataWriter {
    attempt: Target,
    owner: Weak<InstallationOwnership>,
    conversation: String,
    session: String,
    connection: String,
    runtime_connection: String,
    participant: String,
    epoch: u64,
    generation: u64,
}
impl std::fmt::Debug for NativeDataWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeDataWriter(redacted)")
    }
}
impl NativeDataWriter {
    pub(super) fn from_origin(origin: &NativeMediaOrigin) -> Self {
        Self {
            attempt: match &origin.attempt {
                NativeMediaAdmission::Session(_) | NativeMediaAdmission::Runtime(_) => {
                    Target::Session {
                        record: origin.offer_record_id().to_owned(),
                    }
                }
                other => Target::Ledger(other.clone()),
            },
            owner: origin.owner.clone(),
            conversation: origin.conversation_id().into(),
            session: origin.session_id().into(),
            connection: origin.connection_id().into(),
            runtime_connection: origin.runtime_connection_id().into(),
            participant: origin.participant_id().into(),
            epoch: origin.membership_epoch(),
            generation: origin.generation(),
        }
    }

    fn owner(&self, store: &Store) -> Result<Arc<InstallationOwnership>> {
        let owner = store.require_runtime_owner()?;
        if !self
            .owner
            .upgrade()
            .is_some_and(|o| Arc::ptr_eq(&o, &owner))
            || !owner.current()
        {
            return Err(Error::forbidden());
        }
        Ok(owner)
    }
    fn journal(
        &self,
        store: &Store,
        owner: &Arc<InstallationOwnership>,
        operation: &str,
        message: &str,
        source: &str,
        disposition: Option<WriteDisposition>,
    ) -> Result<()> {
        use crate::transitions::native_command::writes;
        let mut c = store.try_connection()?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let active = match &self.attempt {
            Target::Ledger(attempt) => {
                if disposition.is_none() {
                    attempt.current(&tx, store)?;
                } else {
                    attempt.historical(&tx, store)?;
                }
                None
            }
            Target::Session { record } if disposition.is_none() => {
                let origin = store
                    .session_origins(&self.conversation, &self.session)?
                    .into_iter()
                    .find(|o| {
                        o.offer_record_id() == record
                            && o.connection_id() == self.connection
                            && o.runtime_connection_id() == self.runtime_connection
                            && o.participant_id() == self.participant
                            && o.membership_epoch() == self.epoch
                            && o.generation() == self.generation
                    })
                    .ok_or_else(Error::forbidden)?;
                if !origin.session_active().is_some_and(|a| a.data_ready()) {
                    return Err(Error::forbidden());
                }
                Some(origin)
            }
            Target::Session { .. } => None,
        };
        let target = writes::Target {
            record: self.attempt.record_id().into(),
            connection: self.connection.clone(),
            core: self.runtime_connection.clone(),
            participant: self.participant.clone(),
            epoch: self.epoch,
            generation: self.generation,
        };
        writes::observe(
            store,
            tx,
            owner,
            target,
            &self.conversation,
            &self.session,
            operation,
            message,
            source,
            disposition,
            || {
                active.as_ref().is_none_or(|o| {
                    o.session_offer_live() == Some(true)
                        && o.session_active().is_some_and(|a| a.data_ready())
                })
            },
        )
    }
    /// Exact historical source message and target incarnation; do not check
    /// today's credentials, membership or connection lifecycle here.
    fn source(
        &self,
        c: &Connection,
        store: &Store,
        operation: &str,
        message: &str,
        source: &str,
    ) -> Result<(String, bool)> {
        self.attempt.ledger()?.historical(c, store)?;
        let record: Option<(String,bool)> = c.query_row("SELECT o.record_id,EXISTS(SELECT 1 FROM current_native_data_recipients r WHERE r.operation_record_id=o.record_id AND r.participant_id=?9 AND r.membership_epoch=?10) FROM current_native_operations o JOIN current_native_stream_ops n ON n.operation_record_id=o.record_id JOIN current_native_data_messages d ON d.operation_record_id=o.record_id JOIN current_native_effects e ON e.id=n.effect_id AND e.operation_record_id=o.record_id JOIN current_native_offers m ON m.connection_id=o.connection_id JOIN current_native_sources target ON target.record_id=?1 JOIN current_native_sources t ON t.operation_record_id=target.record_id WHERE o.operation_id=?2 AND d.message_id=?3 AND m.runtime_connection_id=?4 AND o.conversation_id=?5 AND o.session_id=?6 AND n.effect_started=1 AND n.attempt_runtime=?7 AND e.state IN ('submitting','confirmed','unknown') AND o.state IN ('preparing','committing','completed','unknown') AND target.conversation_id=o.conversation_id AND target.session_id=o.session_id AND target.connection_id=?8 AND t.participant_id=?9 AND t.membership_epoch=?10 AND t.generation=?11 AND t.attempt_runtime=n.attempt_runtime", params![self.attempt.record_id(),operation,message,source,self.conversation,self.session,store.runtime_epoch(),self.connection,self.participant,self.epoch,self.generation], |r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(|_|Error::storage())?;
        record.ok_or_else(Error::forbidden)
    }
}
fn reserve(c: &Connection, store: &Store, record: &str, target: &str) -> Result<()> {
    let exists: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM native_data_writes WHERE operation_record_id=?1 AND target_record_id=?2)", params![record,target], |r|r.get(0)).map_err(|_|Error::storage())?;
    if exists {
        return Ok(());
    }
    // The supported native runtime has at most 512 Connections. This also
    // bounds repeated cancelled/replaced target incarnations for one message.
    let count: u64 = c
        .query_row(
            "SELECT COUNT(*) FROM native_data_writes WHERE operation_record_id=?1",
            [record],
            |r| r.get(0),
        )
        .map_err(|_| Error::storage())?;
    if count >= 512 || !crate::conversations::capacity(c, 1, 0, store)? {
        return Err(Error::new(
            "capacity-exceeded",
            "Native data writer journal capacity exhausted",
        ));
    }
    c.execute("INSERT INTO native_data_writes(operation_record_id,target_record_id,runtime_epoch) VALUES(?1,?2,?3)", params![record,target,store.runtime_epoch()]).map_err(|_|Error::storage())?;
    crate::operations::budget::promised(c, 1)?;
    Ok(())
}
fn finish(
    c: &Connection,
    store: &Store,
    record: &str,
    target: &str,
    disposition: WriteDisposition,
    provenance: WriteProvenance,
) -> Result<()> {
    let existing: Option<String> = c.query_row("SELECT disposition FROM native_data_writes WHERE operation_record_id=?1 AND target_record_id=?2", params![record,target], |r|r.get(0)).map_err(|_|Error::storage())?;
    if let Some(existing) = existing {
        return if existing == disposition.as_str() {
            Ok(())
        } else {
            Err(Error::new(
                "conflict",
                "Native writer outcome already recorded",
            ))
        };
    }
    let (owner,cid,sid,operation,message,source,connection,pid,epoch,generation): (String,String,String,String,String,String,String,String,u64,u64) = c.query_row("SELECT o.owner_id,o.conversation_id,o.session_id,o.operation_id,d.message_id,o.connection_id,target.connection_id,t.participant_id,t.membership_epoch,t.generation FROM current_native_operations o JOIN current_native_data_messages d ON d.operation_record_id=o.record_id JOIN current_native_sources target ON target.record_id=?2 JOIN current_native_sources t ON t.operation_record_id=target.record_id WHERE o.record_id=?1", params![record,target], |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?,r.get(8)?,r.get(9)?))).map_err(|_|Error::storage())?;
    let event = format!("evt_{}", uuid::Uuid::new_v4().simple());
    let (sender, sender_epoch): (String, u64) = c.query_row("SELECT participant_id,membership_epoch FROM current_native_stream_ops WHERE operation_record_id=?1", [record], |r|Ok((r.get(0)?,r.get(1)?))).map_err(|_|Error::storage())?;
    let observed_at = crate::now();
    let value = WriteObservation {
        message_id: message.clone(),
        source_connection_id: source,
        target_connection_id: connection.clone(),
        participant_id: pid.clone(),
        membership_epoch: epoch,
        generation,
        disposition,
        provenance,
        observed_at,
    };
    // Consume precisely this reservation before inserting its one owner-only
    // journal fact. Both changes roll back together on storage refusal.
    let settled = c.execute("UPDATE native_data_writes SET disposition=?3,provenance=?4,observed_at=?5,journal_id=?6 WHERE operation_record_id=?1 AND target_record_id=?2 AND disposition IS NULL", params![record,target,disposition.as_str(),if provenance==WriteProvenance::LocalWriter {"local_writer"} else {"runtime_recovery"},observed_at,event]).map_err(|_|Error::storage())?;
    crate::operations::budget::promised(c, -i64::try_from(settled).map_err(|_| Error::storage())?)?;
    if !crate::conversations::capacity(c, 1, 0, store)? {
        return Err(Error::new(
            "capacity-exceeded",
            "Native writer reservation unavailable",
        ));
    }
    let data = serde_json::json!({"source_kind":"message","source_id":message,"session_id":sid,"operation_id":operation,"connection_id":connection,"participant_id":pid,"native_data_write":value});
    crate::journal_append::append(
        c,
        crate::journal_append::JournalRow {
            operation_record_id: Some(record),
            resource_revision: Some(1),
            data_json: Some(data.to_string()),
            source_json: Some(serde_json::json!({"kind":if provenance==WriteProvenance::LocalWriter {"connect-native-writer"} else {"connect-native-recovery"},"correlation_id":connection}).to_string()),
            observed_at: Some(observed_at),
            recipient_participant_id: Some(&sender),
            recipient_epoch: Some(sender_epoch),
            ..crate::journal_append::JournalRow::new(event.clone(), &owner, &cid, "native_data_write")
        },
    )
}
impl Store {
    /// Bind attribution to a dormant, owner-backed successor after Core has
    /// switched the pair. It has no SQL lifetime. As with an ordinary Session
    /// writer, reservation still requires the exact *published* data route.
    pub fn pending_runtime_data_writer(
        &self,
        origin: &NativeMediaOrigin,
    ) -> Result<NativeDataWriter> {
        current_owner(self, origin)?;
        if origin.runtime_successor_current() != Some(true) || origin.session_active().is_some() {
            return Err(Error::forbidden());
        }
        Ok(NativeDataWriter::from_origin(origin))
    }

    pub fn native_data_writer(&self, origin: &NativeMediaOrigin) -> Result<NativeDataWriter> {
        current_owner(self, origin)?;
        // The signed Session attempt has already been checked by current_owner.
        // Only an original ledger admission has a SQL lifetime to validate.
        if origin.session_active().is_none() {
            let c = self.try_connection()?;
            origin.attempt.current(&c, self)?;
        }
        Ok(NativeDataWriter::from_origin(origin))
    }
    /// Trusted delivery-policy boundary, after fresh source/target/message
    /// readers are acquired and before possible IO. This grants no permission.
    /// Refuse contention immediately; retries reserve the same original slot.
    pub fn try_reserve_native_data_write(
        &self,
        writer: &NativeDataWriter,
        operation: &str,
        message: &str,
        source: &str,
    ) -> Result<()> {
        let owner = writer.owner(self)?;
        if owner.session_writer.get().is_some() {
            return writer.journal(self, &owner, operation, message, source, None);
        }
        writer.attempt.ledger()?;
        let mut c = self.try_connection()?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let (record, addressed) = writer.source(&tx, self, operation, message, source)?;
        if !addressed {
            return Err(Error::forbidden());
        }
        writer.attempt.ledger()?.current(&tx, self)?;
        let live: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM current_native_operations o JOIN current_native_stream_ops n ON n.operation_record_id=o.record_id JOIN current_native_connections c ON c.id=?2 JOIN current_native_lifetimes life ON life.operation_record_id=?3 WHERE o.record_id=?1 AND o.cancel_requested=0 AND o.expires_at>?4 AND o.state IN ('preparing','committing','completed') AND c.generation=?5 AND c.observed_runtime_id=?6 AND c.state IN ('ready','active') AND life.retired=0)", params![record,writer.connection,writer.attempt.record_id(),crate::now(),writer.generation,self.runtime_epoch()], |r|r.get(0)).map_err(|_|Error::storage())?;
        if !live {
            return Err(Error::forbidden());
        }
        let finished: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM native_data_writes WHERE operation_record_id=?1 AND target_record_id=?2 AND disposition IS NOT NULL)", params![record,writer.attempt.record_id()], |r|r.get(0)).map_err(|_|Error::storage())?;
        if finished {
            return Err(Error::forbidden());
        }
        reserve(&tx, self, &record, writer.attempt.record_id())?;
        if !owner.current() {
            return Err(Error::forbidden());
        }
        tx.commit().map_err(|_| Error::storage())
    }
    /// Trusted observer only: map the actual native writer disposition, never
    /// a request field. Historical recording survives revocation/retirement and
    /// cannot revive a route, authorize a write, or complete source queue work.
    pub fn try_record_native_data_write(
        &self,
        writer: &NativeDataWriter,
        operation: &str,
        message: &str,
        source: &str,
        target: &str,
        disposition: WriteDisposition,
    ) -> Result<()> {
        let owner = writer.owner(self)?;
        if target != writer.runtime_connection {
            return Err(Error::forbidden());
        }
        if owner.session_writer.get().is_some() {
            return writer.journal(self, &owner, operation, message, source, Some(disposition));
        }
        writer.attempt.ledger()?;
        let mut c = self.try_connection()?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let (record, addressed) = writer.source(&tx, self, operation, message, source)?;
        if !addressed {
            // Static audience exclusion produced no IO and no recipient effect.
            // Acknowledge only the actual refusal so the native resource can
            // release cleanup custody; expose no fact about an excluded route.
            return if disposition == WriteDisposition::NotStarted && owner.current() {
                Ok(())
            } else {
                Err(Error::forbidden())
            };
        }
        let reserved: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM native_data_writes WHERE operation_record_id=?1 AND target_record_id=?2)", params![record,writer.attempt.record_id()], |r|r.get(0)).map_err(|_|Error::storage())?;
        if !reserved {
            // A queued item can be refused before reaching current_data. It
            // made no IO attempt; record only this refusal when room exists.
            if disposition != WriteDisposition::NotStarted {
                return Err(Error::forbidden());
            }
            reserve(&tx, self, &record, writer.attempt.record_id())?;
        }
        finish(
            &tx,
            self,
            &record,
            writer.attempt.record_id(),
            disposition,
            WriteProvenance::LocalWriter,
        )?;
        if !owner.current() {
            return Err(Error::forbidden());
        }
        tx.commit().map_err(|_| Error::storage())
    }
    /// A predecessor reservation proves only that IO might have started. Never
    /// infer success, reissue the publication, or borrow its observer token.
    pub fn recover_native_data_writes(&self, limit: u32) -> Result<u32> {
        if !(1..=256).contains(&limit) {
            return Err(Error::new(
                "invalid-request",
                "Invalid native writer recovery limit",
            ));
        }
        let owner = self.require_runtime_owner()?;
        if owner.session_writer.get().is_some() {
            return crate::transitions::native_command::writes::recover(self, &owner, limit);
        }
        let mut c = self.connection()?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let ids = {
            let mut q = tx.prepare("SELECT operation_record_id,target_record_id FROM native_data_writes WHERE disposition IS NULL AND runtime_epoch!=?1 ORDER BY operation_record_id,target_record_id LIMIT ?2").map_err(|_|Error::storage())?;
            let rows = q
                .query_map(params![self.runtime_epoch(), limit], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })
                .map_err(|_| Error::storage())?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|_| Error::storage())?
        };
        for (record, target) in &ids {
            finish(
                &tx,
                self,
                record,
                target,
                WriteDisposition::SubmissionUnknown,
                WriteProvenance::RuntimeRecovery,
            )?;
        }
        if !owner.current() {
            return Err(Error::forbidden());
        }
        tx.commit().map_err(|_| Error::storage())?;
        Ok(ids.len() as u32)
    }
}
