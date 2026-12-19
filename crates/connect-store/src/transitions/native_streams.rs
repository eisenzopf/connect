//! Durable custody for native stream controls. No transport or route is changed
//! here; an engine attempt is marked uncertain before the runtime may touch it.
mod data;
pub(crate) mod dtmf;
pub(crate) mod witness;
pub use dtmf::{NativeDtmfBatch, NativeDtmfRead, NativeDtmfRecipient, NativeDtmfTarget};
pub use dtmf::{NativeDtmfGatewayRead, NativeDtmfGatewayRecipient, NativeDtmfGatewayTarget};
mod ice;
mod outcomes;
pub use ice::NativeIceRestart;
mod reconciliation;
use super::*;
use crate::{AuthorityMode, AuthorityScope, PeerAuthorityGuard, PeerCommand};
use connect_protocol::native_streams::{Command, Intent};
pub use outcomes::{
    NativeDataSubscriptionObservation, NativeDataSubscriptionScope, NativeStreamCommitted,
    NativeStreamNoEffect,
};

/// One local attempt, never reconstructed from a signed request or a retry.
/// Completion must later carry an attributed outcome from the owned engine job.
pub struct NativeStreamLease {
    record: String,
    attempt: String,
    effect: String,
    runtime: String,
    parent: String,
    connection: String,
    core_connection: String,
    generation: u64,
    expected_revision: u64,
    expires_at: i64,
    command: Command,
    requested_revision: Option<u64>,
    data_message: Option<String>,
    quality_interval_ms: Option<u64>,
    gate_payload: Option<serde_json::Value>,
    capability_payload: Option<serde_json::Value>,
    ice_restart: Option<NativeIceRestart>,
}
impl std::fmt::Debug for NativeStreamLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeStreamLease(redacted)")
    }
}
impl NativeStreamLease {
    pub fn parent_record_id(&self) -> &str {
        &self.parent
    }
    pub fn record_id(&self) -> &str {
        &self.record
    }
    pub fn effect_id(&self) -> &str {
        &self.effect
    }
    pub fn connection_id(&self) -> &str {
        &self.connection
    }
    pub fn runtime_connection_id(&self) -> &str {
        &self.core_connection
    }
    pub fn generation(&self) -> u64 {
        self.generation
    }
    pub fn expected_revision(&self) -> u64 {
        self.expected_revision
    }
    pub fn expires_at(&self) -> i64 {
        self.expires_at
    }
}
fn intent(proof: &PeerAuthorityGuard) -> Result<&Intent> {
    match &proof.request.command {
        PeerCommand::NativeStream(intent) => {
            if intent.command == Command::Reconcile {
                return Err(Error::forbidden());
            }
            intent.validate()?;
            Ok(intent)
        }
        _ => Err(Error::forbidden()),
    }
}
pub(super) fn read(c: &Connection, actor: &Actor, row: &rows::Saved) -> Result<()> {
    actor.require(match row.record.command_type.as_str() {
        "message.send" => "send",
        "stream.reconcile" => "stream.subscribe",
        other => other,
    })?;
    let (pid, epoch, resources): (String, u64, String) = if let Some(cmd) =
        native_command::get(c, &row.record.record_id)?
    {
        (
            cmd.base.participant.clone(),
            cmd.base.epoch,
            serde_json::to_string(&cmd.base.resources).map_err(|_| Error::storage())?,
        )
    } else {
        crate::authority_facts::one(c, "SELECT /*rows of operation ?1*/ participant_id,membership_epoch,resources_json FROM current_native_stream_ops WHERE operation_record_id=?1", rusqlite::params![&row.record.record_id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?
    };
    let cid = row
        .record
        .conversation_id
        .as_deref()
        .ok_or_else(Error::storage)?;
    let sid = row
        .record
        .session_id
        .as_deref()
        .ok_or_else(Error::storage)?;
    let current = crate::audience::member(c, &actor.identity_id, cid, true)?;
    if current.participant_id != pid || current.membership_epoch != epoch {
        return Err(Error::forbidden());
    }
    crate::audience::require_original(
        c,
        actor,
        cid,
        connect_protocol::membership::ContentKind::Session,
        sid,
    )?;
    let resources: Vec<String> = serde_json::from_str(&resources).map_err(|_| Error::storage())?;
    // DTMF's frozen recipients carry its content audience. Original offer
    // resources are only a locking footprint for this independent signal.
    if row.record.command_type != "dtmf.send"
        && resources.iter().any(|id| !actor.permits_recipient(id))
    {
        return Err(Error::forbidden());
    }
    if row.record.command_type == "message.send" {
        data::read(c, actor, row)?;
    }
    if row.record.command_type == "dtmf.send" {
        dtmf::recipient_scopes(c, actor, &row.record.record_id)?;
    }
    Ok(())
}
/// Retry/status admission uses retained original provenance even after the real
/// parent retires. This grants metadata only; a new attempt needs a live source.
pub(crate) fn retained_scopes(
    recover_due: Option<&Store>,
    c: &Connection,
    actor: &Actor,
    wire: &Intent,
) -> Result<Option<Vec<AuthorityScope>>> {
    let Some(row) = rows::find(
        c,
        &authority::tenant(c, actor)?,
        &actor.identity_id,
        &wire.operation_id,
    )?
    else {
        return Ok(None);
    };
    authority::read(c, actor, &row)?;
    if !row.native_stream
        || row.record.command_type != wire.command.name()
        || row.record.conversation_id.as_deref() != Some(wire.conversation_id.as_str())
        || row.record.session_id.as_deref() != Some(wire.session_id.as_str())
        || row.record.connection_id.as_deref() != Some(wire.connection_id.as_str())
    {
        return Err(conflict());
    }
    let member = crate::audience::member(c, &actor.identity_id, &wire.conversation_id, true)?;
    if wire
        .by_participant
        .as_ref()
        .is_some_and(|p| p != &member.participant_id)
    {
        return Err(Error::forbidden());
    }
    let mut scopes = admission::row_scopes(&row)?;
    if let Some(store) = recover_due {
        if recovery_disposition(c, &row, store)?.is_some() {
            let (hash, _) = stored_intent(store, &row.tenant, &row.owner, wire)?;
            if row.digest != hash {
                return Err(conflict());
            }
            scopes.push(admission::native_recovery_scope(&row)?);
        }
    }
    if wire.command == Command::Dtmf {
        scopes.extend(dtmf::recipient_scopes(c, actor, &row.record.record_id)?);
    }
    scopes.extend(crate::authority_admission::conversation_scopes(
        c,
        &wire.conversation_id,
        AuthorityMode::Read,
    )?);
    let resources: String = c
        .query_row(
            "SELECT resources_json FROM current_native_stream_ops WHERE operation_record_id=?1",
            [&row.record.record_id],
            |r| r.get(0),
        )
        .map_err(|_| Error::storage())?;
    if wire.command == Command::Data {
        if let Some(members) = crate::peer_authority::native_data::frozen(c, actor, wire)? {
            for member in members {
                scopes.push(AuthorityScope::identity(
                    &member.identity_id,
                    AuthorityMode::Read,
                )?);
            }
        }
    }
    for resource in serde_json::from_str::<Vec<String>>(&resources).map_err(|_| Error::storage())? {
        scopes.push(AuthorityScope::identity(&resource, AuthorityMode::Read)?);
    }
    Ok(Some(AuthorityScope::merged(&scopes)?))
}
fn close(c: &Connection, row: &rows::Saved) -> Result<()> {
    c.execute(
        "UPDATE native_stream_operations SET closed=1 WHERE operation_record_id=?1",
        [&row.record.record_id],
    )
    .map_err(|_| Error::storage())?;
    Ok(())
}
fn fail_before_effect(
    c: &Connection,
    row: &rows::Saved,
    problem: &Error,
    store: &Store,
) -> Result<()> {
    c.execute(
        "UPDATE operations SET problem_json=?2 WHERE record_id=?1",
        params![
            row.record.record_id,
            serde_json::to_string(problem).map_err(|_| Error::storage())?
        ],
    )
    .map_err(|_| Error::storage())?;
    rows::change(c, row, OperationState::Failed, None, store)?;
    close(c, row)
}
pub(super) fn recovery_disposition(
    c: &Connection,
    row: &rows::Saved,
    store: &Store,
) -> Result<Option<OperationState>> {
    if row.record.state.terminal() || row.record.state == OperationState::Unknown {
        return Ok(None);
    }
    let (started, runtime) = if let Some(issued) = native_command::get(c, &row.record.record_id)? {
        (
            issued.dispatch.is_some(),
            issued.dispatch.as_ref().map(|v| v.runtime.clone()),
        )
    } else {
        let (started,runtime): (bool,Option<String>) = c.query_row("SELECT effect_started,attempt_runtime FROM current_native_stream_ops WHERE operation_record_id=?1",[&row.record.record_id],|r|Ok((r.get(0)?,r.get(1)?))).map_err(|_|Error::storage())?;
        (started, runtime)
    };
    let now = crate::now();
    let expired = row.record.expires_at.is_none_or(|t| t <= now);
    let abandoned = started
        && (runtime.as_deref() != Some(store.runtime_epoch())
            || row.lease_until.is_none_or(|t| t <= now));
    Ok((expired || abandoned).then_some(if started {
        OperationState::Unknown
    } else {
        OperationState::Failed
    }))
}
pub(super) fn recover_one(
    c: &Connection,
    row: &rows::Saved,
    store: &Store,
    authority: &crate::AuthorityGuardSet,
) -> Result<bool> {
    let Some(next) = recovery_disposition(c, row, store)? else {
        return Ok(false);
    };
    admission::require_native_recovery(store, authority, row)?;
    if next == OperationState::Unknown {
        c.execute("UPDATE operation_effects SET state='unknown' WHERE operation_record_id=?1 AND state='submitting'",[&row.record.record_id]).map_err(|_|Error::storage())?;
        rows::change(c, row, next, None, store)?;
    } else {
        fail_before_effect(
            c,
            row,
            &Error::new("expired", "Native stream command expired before its effect"),
            store,
        )?;
    }
    workers::invalidate(c, &row.record.record_id)?;
    Ok(true)
}
pub(super) fn cancel(
    c: &Connection,
    row: &rows::Saved,
    store: &Store,
    decision: &str,
) -> Result<&'static str> {
    let started: bool = c
        .query_row(
            "SELECT effect_started FROM current_native_stream_ops WHERE operation_record_id=?1",
            [&row.record.record_id],
            |r| r.get(0),
        )
        .map_err(|_| Error::storage())?;
    c.execute(
        "UPDATE operations SET cancel_requested=1 WHERE record_id=?1",
        [&row.record.record_id],
    )
    .map_err(|_| Error::storage())?;
    if started {
        c.execute("UPDATE operation_effects SET state='unknown' WHERE operation_record_id=?1 AND state='submitting'",[&row.record.record_id]).map_err(|_|Error::storage())?;
        if row.record.state == OperationState::Unknown {
            effects::touch_linked(
                c,
                &row.record.record_id,
                store,
                crate::now(),
                Some(decision),
            )?;
        } else {
            rows::change_linked(c, row, OperationState::Unknown, None, store, Some(decision))?;
        }
        workers::invalidate(c, &row.record.record_id)?;
        // Until actual local reconciliation, this connection's control slot
        // remains reserved. Cancellation cannot prove a route was unchanged.
        Ok("reconciliation_required")
    } else {
        rows::change_linked(
            c,
            row,
            OperationState::Cancelled,
            None,
            store,
            Some(decision),
        )?;
        close(c, row)?;
        Ok("cancelled_before_commit")
    }
}
fn stored_intent(
    store: &Store,
    tenant: &str,
    principal: &str,
    wire: &Intent,
) -> Result<(String, String)> {
    if wire.command == Command::Dtmf {
        let writer = witness::writer(store)?;
        return Ok((
            witness::signed(writer.ids(), tenant, principal, wire)?,
            witness::SIGNED.to_owned(),
        ));
    }
    digest(&serde_json::to_value(wire).map_err(|_| Error::storage())?)
}

fn check_original(
    store: &Store,
    c: &Connection,
    actor: &Actor,
    proof: &PeerAuthorityGuard,
    wire: &Intent,
    row: &rows::Saved,
) -> Result<()> {
    authority::read(c, actor, row)?;
    let (hash, _) = stored_intent(store, &row.tenant, &row.owner, wire)?;
    if !row.native_stream || row.digest != hash {
        return Err(conflict());
    }
    admission::require_row(store, Store::peer_scopes(proof), row)
}

fn checked_row(
    c: &Connection,
    store: &Store,
    credential: &str,
    proof: &PeerAuthorityGuard,
) -> Result<rows::Saved> {
    store.require_peer_source(c, proof, credential)?;
    let actor = actor_from_connection(c, credential)?;
    let wire = intent(proof)?;
    let row = rows::find(
        c,
        &authority::tenant(c, &actor)?,
        &actor.identity_id,
        &wire.operation_id,
    )?
    .ok_or_else(Error::forbidden)?;
    check_original(store, c, &actor, proof, wire, &row)?;
    Ok(row)
}
impl Store {
    /// Pure authorized replay lookup. A foreign physical caller must not turn
    /// failed preflight into failure/cancellation of an already admitted root.
    pub fn native_stream_record_with_peer(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<Option<OperationRecord>> {
        if intent(proof)?.command == Command::Dtmf && self.signal_index()?.is_some() {
            return self.session_signal_record(credential, proof);
        }
        let c = self.connection()?;
        self.native_stream_record_at(&c, credential, proof)
    }

    /// An async control worker can retry a busy original lookup without
    /// occupying a signaling worker or resubmitting the operation.
    pub fn try_native_stream_record_with_peer(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<Option<OperationRecord>> {
        if intent(proof)?.command == Command::Dtmf && self.signal_index()?.is_some() {
            return self.session_signal_record(credential, proof);
        }
        let owner = self.runtime_ownership.permit(&self.path)?;
        let mut reader = self.native_data_reader.take(None)?;
        // Bind the reader to this installation's Rust projections: the
        // Session projection and audience checks read them.
        let installed = self.require_runtime_owner()?;
        let _facts = crate::authority_facts::Interval::begin(&reader, Some(&installed));
        let snapshot = reader.transaction().map_err(|_| Error::storage())?;
        let record = self.native_stream_record_at(&snapshot, credential, proof)?;
        if let Some(owner) = &owner {
            owner.check(&self.path)?;
        }
        if !proof.current() {
            return Err(Error::forbidden());
        }
        Ok(record)
    }

    fn native_stream_record_at(
        &self,
        c: &rusqlite::Connection,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<Option<OperationRecord>> {
        self.require_peer_source(c, proof, credential)?;
        let actor = actor_from_connection(c, credential)?;
        let wire = intent(proof)?;
        if wire.is_ice_restart() {
            return ice::record(c, self, credential, proof);
        }
        let Some(row) = rows::find(
            c,
            &authority::tenant(c, &actor)?,
            &actor.identity_id,
            &wire.operation_id,
        )?
        else {
            return Ok(None);
        };
        check_original(self, c, &actor, proof, wire, &row)?;
        Ok(Some(rows::view(c, &actor, row)?))
    }
    /// Retain exact stream intent in the common operation namespace before
    /// any engine action. Replay never creates a replacement effect or expiry.
    pub fn accept_native_stream_with_peer(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<OperationRecord> {
        self.accept_native_stream_at(credential, proof, false)?
            .ok_or_else(conflict)
    }
    /// None is a read-only refusal before admission: only an internal managed
    /// reconciliation occupies the original connection. The caller may wait
    /// within its original deadline, retaining this exact terminal or data intent.
    /// Only End/Data use this wait; revision-sensitive controls keep their
    /// ordinary admission. Errors and accepted operations leave this mechanism.
    pub fn try_accept_native_control_with_peer(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<Option<OperationRecord>> {
        if !matches!(intent(proof)?.command, Command::End | Command::Data) {
            return Err(Error::forbidden());
        }
        self.accept_native_stream_at(credential, proof, true)
    }
    fn accept_native_stream_at(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
        wait_managed: bool,
    ) -> Result<Option<OperationRecord>> {
        let wire = intent(proof)?;
        // DTMF admission is inseparable from the signed physical source
        // observation and its frozen audience. This generic API has neither.
        if wire.command == Command::Dtmf && self.signal_index()?.is_some() {
            return self
                .session_signal_record(credential, proof)?
                .map(Some)
                .ok_or_else(Error::forbidden);
        }
        if wire.is_ice_restart() {
            return ice::admit(self, credential, proof).map(Some);
        }
        let authority = Self::peer_scopes(proof);
        let mut c = self.connection_with_authority(authority)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        self.require_peer_source(&tx, proof, credential)?;
        let actor = actor_from_connection(&tx, credential)?;
        let tenant = authority::tenant(&tx, &actor)?;
        if let Some(row) = rows::find(&tx, &tenant, &actor.identity_id, &wire.operation_id)? {
            check_original(self, &tx, &actor, proof, wire, &row)?;
            if native_command::get(&tx, &row.record.record_id)?.is_some()
                && recovery_disposition(&tx, &row, self)?.is_some()
            {
                return native_command::recover(self, tx, &row, authority, || {
                    native_command::authorize(proof)
                })
                .map(Some);
            }
            let current = if recover_one(&tx, &row, self, authority)? {
                rows::by_record(&tx, &row.record.record_id)?
            } else {
                row
            };
            let result = rows::view(&tx, &actor, current)?;
            self.require_peer_source(&tx, proof, credential)?;
            tx.commit().map_err(|_| Error::storage())?;
            return Ok(Some(result));
        }
        crate::operations::reject_control_id(&tx, &actor, &wire.operation_id)?;
        let source = self.native_stream_projection_at(&tx, &actor, proof)?;
        if let Some(owner) = crate::authority_facts::active_owner(&tx) {
            if let Some(writer) = owner.session_writer.get() {
                if writer.sdp.ice.occupied(&source.parent_record_id)? {
                    return Err(conflict());
                }
            }
        }
        if let Some(command) = native_command::occupied(&tx, &source.parent_record_id)? {
            if wait_managed && command == "stream.reconcile" {
                return Ok(None);
            }
            return Err(conflict());
        }
        let occupied:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM native_stream_operations WHERE parent_record_id=?1 AND closed=0)",[&source.parent_record_id],|r|r.get(0)).map_err(|_|Error::storage())?;
        if occupied {
            if wait_managed {
                let competing: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM current_native_stream_ops n JOIN current_native_operations o ON o.record_id=n.operation_record_id WHERE n.parent_record_id=?1 AND n.closed=0 AND o.command_type!='stream.reconcile')", [&source.parent_record_id], |r|r.get(0)).map_err(|_|Error::storage())?;
                if !competing {
                    // No ledger/effect/event has been written. Drop this SQL
                    // transaction before the caller waits for reconciliation.
                    return Ok(None);
                }
            }
            return Err(conflict());
        }
        let parent = match source.connection.session_lifetime.ice_parent()? {
            Some(grant) => Some(grant),
            None => native_command::resources(&tx, &source.parent_record_id)?,
        };
        let (resources, parent_expiry): (String, i64) = if let Some((members, expiry)) = parent {
            (
                serde_json::to_string(&members).map_err(|_| Error::storage())?,
                expiry,
            )
        } else {
            tx.query_row("SELECT resources_json,source_expires_at FROM current_native_sources WHERE operation_record_id=?1",[&source.parent_record_id],|r|Ok((r.get(0)?,r.get(1)?))).map_err(|_|Error::storage())?
        };
        let source_expiry = proof.expires_at().min(parent_expiry);
        // A valid DTMF sequence itself may consume the full 30 seconds.
        // Admission, metadata capture and terminal packet redundancy need
        // their own bounded margin, still inside the original source expiry.
        let budget = if wire.command == Command::Dtmf {
            40
        } else {
            30
        };
        // The reservation's budget and creation time share one clock sample.
        // Capacity checks can cross a wall-clock second before the insert;
        // sampling again there would make the recorded budget inconsistent.
        let created = crate::now();
        let expires = (created + budget).min(source_expiry);
        if expires <= crate::now() {
            return Err(Error::forbidden());
        }
        capacity(&tx, self, 2)?;
        if !native_command::installed(&tx) && !crate::conversations::capacity(&tx, 6, 0, self)? {
            return Err(Error::new(
                "capacity-exceeded",
                "Native stream journal capacity exhausted",
            ));
        }
        let (hash, json) = stored_intent(self, &tenant, &actor.identity_id, wire)?;
        let record = format!("opr_{}", uuid::Uuid::new_v4());
        if native_command::installed(&tx) {
            let (data, history) = if wire.command == Command::Data {
                let (data, history) = data::stage(&tx, self, &actor, wire, &record, &source)?;
                (Some(data), Some(history))
            } else {
                (None, None)
            };
            let connection = &source.connection.connection;
            let admission = native_command::Admission {
                tenant,
                issuer: actor.identity_id.clone(),
                operation: wire.operation_id.clone(),
                command: wire.command.name().into(),
                session: wire.session_id.clone(),
                conversation: wire.conversation_id.clone(),
                connection: wire.connection_id.clone(),
                participant: connection.participant_id.clone(),
                epoch: connection.membership_epoch,
                generation: connection.generation,
                expected: wire.expected_revision,
                digest: hash,
                intent: json,
                credential: credential.to_owned(),
                key: proof.request.key_id.clone(),
                device: proof.key.device_id.clone(),
                runtime: self.runtime_epoch().into(),
                source_expires: source_expiry,
                expires,
                resources: serde_json::from_str(&resources).map_err(|_| Error::storage())?,
                source: native_command::Source::Stream {
                    parent: source.parent_record_id,
                    data,
                    core: source.connection.runtime_connection_id,
                },
            };
            let problem = wire
                .expected_revision
                .is_some_and(|v| v != source.stream_revision)
                .then(|| serde_json::to_value(conflict()).map_err(|_| Error::storage()))
                .transpose()?;
            return native_command::commit_with_history(
                self,
                tx,
                &record,
                native_command::Change::Admit {
                    admission: Box::new(admission),
                    dispatch: None,
                    problem,
                },
                None,
                None,
                history,
                || {
                    if !source.connection.session_lifetime.ice_current() {
                        return Err(Error::forbidden());
                    }
                    native_command::authorize(proof)
                },
            )
            .map(Some);
        }
        crate::operations::namespace::insert!(
            tx,
            "digest,command_type,conversation_id,session_id,connection_id,expected_revision,intent_json,state,created_at,updated_at,expires_at",
            "?5,?6,?7,?8,?9,?10,?11,'accepted',?12,?12,?13",
            params![record,tenant,actor.identity_id,wire.operation_id,hash,wire.command.name(),wire.conversation_id,wire.session_id,wire.connection_id,wire.expected_revision,json,created,expires],
        )?;
        let connection = &source.connection.connection;
        tx.execute("INSERT INTO native_stream_operations(operation_record_id,parent_record_id,credential_id,key_id,device_id,participant_id,membership_epoch,generation,resources_json,source_expires_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",params![record,source.parent_record_id,credential,proof.request.key_id,proof.key.device_id,connection.participant_id,connection.membership_epoch,connection.generation,resources,source_expiry]).map_err(|_|Error::storage())?;
        tx.execute("INSERT INTO operation_members(operation_record_id,participant_id,identity_id,membership_epoch) VALUES(?1,?2,?3,?4)",params![record,connection.participant_id,actor.identity_id,connection.membership_epoch]).map_err(|_|Error::storage())?;
        if wire.command == Command::Data {
            data::accept(&tx, self, &actor, wire, &record, &source)?;
        }
        rows::event(&tx, &record, "operation_accepted", self)?;
        if wire
            .expected_revision
            .is_some_and(|r| r != source.stream_revision)
        {
            fail_before_effect(&tx, &rows::by_record(&tx, &record)?, &conflict(), self)?;
        }
        self.require_peer_source(&tx, proof, credential)?;
        let result = rows::view(&tx, &actor, rows::by_record(&tx, &record)?)?;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(Some(result))
    }
    /// Mark the one local attempt before calling Core. Only the same current
    /// native owner can execute; a metadata retry under another key cannot.
    pub fn begin_native_stream_with_peer(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<Option<(NativeStreamLease, OperationRecord)>> {
        if intent(proof)?.command == Command::Dtmf && self.signal_index()?.is_some() {
            self.session_signal_record(credential, proof)?
                .ok_or_else(Error::forbidden)?;
            return Ok(None);
        }
        if intent(proof)?.is_ice_restart() {
            return ice::begin(self, credential, proof);
        }
        let authority = Self::peer_scopes(proof);
        let mut c = self.connection_with_authority(authority)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = checked_row(&tx, self, credential, proof)?;
        let issued = native_command::get(&tx, &row.record.record_id)?;
        if issued.is_some() && recovery_disposition(&tx, &row, self)?.is_some() {
            native_command::recover(self, tx, &row, authority, || {
                native_command::authorize(proof)
            })?;
            return Ok(None);
        }
        recover_one(&tx, &row, self, authority)?;
        let row = rows::by_record(&tx, &row.record.record_id)?;
        if row.record.state != OperationState::Accepted {
            tx.commit().map_err(|_| Error::storage())?;
            return Ok(None);
        }
        let actor = actor_from_connection(&tx, credential)?;
        let source = self.native_stream_projection_at(&tx, &actor, proof)?;
        let (parent, original, key, device, started): (String, String, String, String, bool) =
            if let Some(cmd) = &issued {
                let native_command::Source::Stream { parent, .. } = &cmd.base.source else {
                    return Err(Error::forbidden());
                };
                (
                    parent.clone(),
                    cmd.base.credential.clone(),
                    cmd.base.key.clone(),
                    cmd.base.device.clone(),
                    cmd.dispatch.is_some(),
                )
            } else {
                tx.query_row("SELECT parent_record_id,credential_id,key_id,device_id,effect_started FROM current_native_stream_ops WHERE operation_record_id=?1",[&row.record.record_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).map_err(|_|Error::storage())?
            };
        if original != credential
            || key != proof.request.key_id
            || device != proof.key.device_id
            || parent != source.parent_record_id
            || started
        {
            return Err(Error::forbidden());
        }
        let wire = intent(proof)?;
        if issued
            .as_ref()
            .and_then(|v| v.base.data())
            .is_some_and(|data| data.revision != source.stream_revision)
            || wire
                .expected_revision
                .is_some_and(|r| r != source.stream_revision)
        {
            if issued.is_some() {
                native_command::commit(
                    self,
                    tx,
                    &row.record.record_id,
                    native_command::Change::Finish {
                        state: OperationState::Failed,
                        effect: None,
                        problem: Some(
                            serde_json::to_value(conflict()).map_err(|_| Error::storage())?,
                        ),
                        result: None,
                    },
                    None,
                    None,
                    || native_command::authorize(proof),
                )?;
                return Ok(None);
            }
            fail_before_effect(&tx, &row, &conflict(), self)?;
            tx.commit().map_err(|_| Error::storage())?;
            return Ok(None);
        }
        let attempt = format!("sattempt_{}", uuid::Uuid::new_v4().simple());
        let effect = format!("seffect_{}", uuid::Uuid::new_v4().simple());
        let expires = row.record.expires_at.ok_or_else(Error::storage)?;
        let lease = NativeStreamLease {
            record: row.record.record_id.clone(),
            attempt,
            effect,
            runtime: self.runtime_epoch().into(),
            parent,
            connection: wire.connection_id.clone(),
            core_connection: source.connection.runtime_connection_id,
            generation: source.connection.connection.generation,
            expected_revision: source.stream_revision,
            command: wire.command,
            requested_revision: wire.expected_revision,
            quality_interval_ms: wire.quality_interval_ms(),
            gate_payload: (wire.command == Command::Update
                && connect_protocol::native_gates::is_gate(&wire.payload))
            .then(|| wire.payload.clone()),
            capability_payload: (wire.command == Command::Advertise).then(|| wire.payload.clone()),
            ice_restart: None,
            data_message: if let Some(cmd) = &issued {
                cmd.base.data().map(|d| d.message.clone())
            } else if wire.command == Command::Data {
                Some(
                    tx.query_row(
                        "SELECT message_id FROM native_data_messages WHERE operation_record_id=?1",
                        [&row.record.record_id],
                        |r| r.get(0),
                    )
                    .map_err(|_| Error::storage())?,
                )
            } else {
                None
            },
            expires_at: expires,
        };
        let record = if let Some(cmd) = issued {
            if !matches!(&cmd.base.source,native_command::Source::Stream{core,..} if core==&lease.core_connection)
                || cmd.base.generation != lease.generation
            {
                return Err(Error::forbidden());
            }
            let step = native_command::Dispatch {
                effect: lease.effect.clone(),
                attempt: lease.attempt.clone(),
                runtime: self.runtime_epoch().into(),
            };
            native_command::commit(
                self,
                tx,
                &row.record.record_id,
                native_command::Change::Begin(step),
                None,
                None,
                || {
                    if !source.connection.session_lifetime.ice_current() {
                        return Err(Error::forbidden());
                    }
                    native_command::authorize(proof)
                },
            )?
        } else {
            let effect = &lease.effect;
            let attempt = &lease.attempt;
            // Independent owners may choose the same logical operation ID.
            tx.execute("INSERT INTO operation_effects(id,operation_record_id,provider,correlation_key,idempotency_mode,state,attempt,submission_generation) VALUES(?1,?2,'native-stream',?2,'none','submitting',1,1)",params![effect,row.record.record_id]).map_err(|_|Error::storage())?;
            tx.execute("UPDATE native_stream_operations SET effect_started=1,effect_id=?2,attempt_id=?3,attempt_runtime=?4 WHERE operation_record_id=?1 AND effect_started=0 AND closed=0",params![row.record.record_id,effect,attempt,self.runtime_epoch()]).map_err(|_|Error::storage())?;
            tx.execute("UPDATE operations SET worker_generation=worker_generation+1,lease_owner=?2,lease_expires_at=?3,worker_runtime=?4 WHERE record_id=?1",params![row.record.record_id,attempt,expires,self.runtime_epoch()]).map_err(|_|Error::storage())?;
            rows::change(&tx, &row, OperationState::Preparing, None, self)?;
            self.require_peer_source(&tx, proof, credential)?;
            let record = rows::view(&tx, &actor, rows::by_record(&tx, &row.record.record_id)?)?;
            tx.commit().map_err(|_| Error::storage())?;
            record
        };
        Ok(Some((lease, record)))
    }
    /// Reject a known preflight failure without ever marking an engine effect.
    pub fn refuse_native_stream_before_effect_with_peer(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
        problem: Error,
    ) -> Result<OperationRecord> {
        if problem.code.is_empty() || problem.code.len() > 128 || problem.message.len() > 1024 {
            return Err(invalid());
        }
        if intent(proof)?.is_ice_restart() {
            return ice::refuse(self, credential, proof);
        }
        let mut c = self.connection()?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = checked_row(&tx, self, credential, proof)?;
        let exact: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM current_native_stream_ops WHERE operation_record_id=?1 AND credential_id=?2 AND key_id=?3 AND device_id=?4 AND effect_started=0)",params![row.record.record_id,credential,proof.request.key_id,proof.key.device_id],|r|r.get(0)).map_err(|_|Error::storage())?;
        if !exact {
            return Err(Error::forbidden());
        }
        if row.record.state == OperationState::Failed {
            let saved: Option<String> = tx
                .query_row(
                    "SELECT problem_json FROM current_native_operations WHERE record_id=?1",
                    [&row.record.record_id],
                    |r| r.get(0),
                )
                .map_err(|_| Error::storage())?;
            if saved.as_deref()
                != Some(
                    serde_json::to_string(&problem)
                        .map_err(|_| Error::storage())?
                        .as_str(),
                )
            {
                return Err(conflict());
            }
        } else {
            if row.record.state != OperationState::Accepted
                || row.record.cancel_requested
                || row.record.expires_at.is_none_or(|t| t <= crate::now())
            {
                return Err(Error::forbidden());
            }
            let actor = actor_from_connection(&tx, credential)?;
            self.native_stream_projection_at(&tx, &actor, proof)?;
            if native_command::get(&tx, &row.record.record_id)?.is_some() {
                return native_command::commit(
                    self,
                    tx,
                    &row.record.record_id,
                    native_command::Change::Finish {
                        state: OperationState::Failed,
                        effect: None,
                        result: None,
                        problem: Some(
                            serde_json::to_value(&problem).map_err(|_| Error::storage())?,
                        ),
                    },
                    None,
                    None,
                    || native_command::authorize(proof),
                );
            }
            fail_before_effect(&tx, &row, &problem, self)?;
        }
        let actor = actor_from_connection(&tx, credential)?;
        let result = rows::view(&tx, &actor, rows::by_record(&tx, &row.record.record_id)?)?;
        self.require_peer_source(&tx, proof, credential)?;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(result)
    }
    /// Check outside engine fences. This never creates or reuses an attempt.
    pub fn validate_native_stream_attempt(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
        lease: &NativeStreamLease,
    ) -> Result<crate::NativeStreamProjection> {
        if lease.command == Command::Dtmf {
            return self.signal_attempt(credential, proof, lease);
        }
        let c = self.connection()?;
        self.validate_native_stream_attempt_at(&c, credential, proof, lease)
    }
    /// Read-only source planning for the exact accepted command. This does not
    /// mint an attempt lease or allow any media effect.
    pub(crate) fn validate_native_stream_preflight_at(
        &self,
        c: &Connection,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<(crate::NativeStreamProjection, i64)> {
        if intent(proof)?.is_ice_restart() {
            return ice::validate(self, c, credential, proof, None);
        }
        let row = checked_row(c, self, credential, proof)?;
        let expires = row.record.expires_at.ok_or_else(Error::storage)?;
        if row.record.state != OperationState::Accepted
            || row.record.cancel_requested
            || crate::now() >= expires
        {
            return Err(Error::forbidden());
        }
        let actor = actor_from_connection(c, credential)?;
        let source = self.native_stream_projection_at(c, &actor, proof)?;
        let exact: bool = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM current_native_stream_ops WHERE operation_record_id=?1 AND parent_record_id=?2 AND credential_id=?3 AND key_id=?4 AND device_id=?5 AND generation=?6 AND source_expires_at>?7 AND effect_started=0 AND effect_id IS NULL AND attempt_id IS NULL AND closed=0)",
            params![row.record.record_id, source.parent_record_id, credential, proof.request.key_id, proof.key.device_id, source.connection.connection.generation, crate::now()],
            |r| r.get(0),
        ).map_err(|_| Error::storage())?;
        if !exact
            || intent(proof)?
                .expected_revision
                .is_some_and(|r| r != source.stream_revision)
        {
            return Err(conflict());
        }
        self.require_peer_source(c, proof, credential)?;
        Ok((source, expires))
    }
    pub(crate) fn validate_native_stream_attempt_at(
        &self,
        c: &Connection,
        credential: &str,
        proof: &PeerAuthorityGuard,
        lease: &NativeStreamLease,
    ) -> Result<crate::NativeStreamProjection> {
        if lease.ice_restart.is_some() {
            return ice::validate(self, c, credential, proof, Some(lease)).map(|v| v.0);
        }
        let row = checked_row(c, self, credential, proof)?;
        if lease.runtime != self.runtime_epoch()
            || row.record.record_id != lease.record
            || row.record.state != OperationState::Preparing
            || row.record.cancel_requested
            || crate::now() >= lease.expires_at
        {
            return Err(Error::forbidden());
        }
        let exact:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM current_native_stream_ops n JOIN current_native_operations o ON o.record_id=n.operation_record_id JOIN current_native_effects e ON e.id=n.effect_id WHERE n.operation_record_id=?1 AND n.parent_record_id=?2 AND n.attempt_id=?3 AND n.effect_id=?4 AND n.attempt_runtime=?5 AND n.generation=?6 AND n.closed=0 AND n.credential_id=?7 AND n.key_id=?8 AND n.device_id=?9 AND n.source_expires_at>?10 AND o.lease_owner=n.attempt_id AND o.worker_runtime=n.attempt_runtime AND o.lease_expires_at=?11 AND e.state='submitting')",params![lease.record,lease.parent,lease.attempt,lease.effect,lease.runtime,lease.generation,credential,proof.request.key_id,proof.key.device_id,crate::now(),lease.expires_at],|r|r.get(0)).map_err(|_|Error::storage())?;
        if !exact {
            return Err(Error::forbidden());
        }
        let actor = actor_from_connection(c, credential)?;
        let source = self.native_stream_projection_at(c, &actor, proof)?;
        if source.parent_record_id != lease.parent
            || source.connection.runtime_connection_id != lease.core_connection
            || source.connection.connection.generation != lease.generation
            || source.stream_revision != lease.expected_revision
        {
            return Err(conflict());
        }
        self.require_peer_source(c, proof, credential)?;
        Ok(source)
    }
}

impl Store {
    /// Bounded metadata recovery only. A started command stays unknown until
    /// attributed local engine evidence settles it; it is never resubmitted.
    pub fn recover_native_streams(&self, limit: u32) -> Result<u32> {
        self.recover_native_streams_waiting(limit, &mut crate::NativeRecoveryWait::default())
    }

    /// Preserve the release edge when the coordinator outwaits its bounded
    /// admission budget. Subsequent attempts still acquire all scopes afresh.
    pub fn recover_native_streams_waiting(
        &self,
        limit: u32,
        wake: &mut crate::NativeRecoveryWait,
    ) -> Result<u32> {
        *wake = crate::NativeRecoveryWait::default();
        if !(1..=256).contains(&limit) {
            return Err(invalid());
        }
        let owner = self.require_runtime_owner()?;
        let (ids, scopes) = {
            let c = self.connection()?;
            let mut statement = c
                .prepare(super::native_recovery::STREAMS)
                .map_err(|_| Error::storage())?;
            let ids = statement
                .query_map(params![crate::now(), self.runtime_epoch(), limit], |r| {
                    r.get::<_, String>(0)
                })
                .map_err(|_| Error::storage())?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|_| Error::storage())?;
            let mut ids = ids;
            ids.extend(native_command::due(
                &c,
                self.runtime_epoch(),
                (limit as usize).saturating_sub(ids.len()),
            )?);
            let mut scopes = vec![];
            for id in &ids {
                scopes.push(admission::native_recovery_scope(&rows::by_record(&c, id)?)?);
            }
            (ids, scopes)
        };
        // No candidates means no authority scopes or SQL writes to recover.
        // The work cursor retains changes committed after this read.
        if ids.is_empty() {
            if !owner.current() {
                return Err(Error::forbidden());
            }
            return Ok(0);
        }
        let held = wake.acquire(self, &scopes)?;
        let mut c = self.connection_with_authority(&held)?;
        let mut count = 0;
        for id in ids {
            let tx = c
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|_| Error::storage())?;
            let row = rows::by_record(&tx, &id)?;
            if native_command::get(&tx, &id)?.is_some() {
                if recovery_disposition(&tx, &row, self)?.is_some() {
                    native_command::recover(self, tx, &row, &held, || Ok(()))?;
                    count += 1;
                }
                continue;
            }
            if recover_one(&tx, &row, self, &held)? {
                count += 1;
            }
            if !owner.current() {
                return Err(Error::forbidden());
            }
            tx.commit().map_err(|_| Error::storage())?;
        }
        Ok(count)
    }
}
