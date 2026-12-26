use super::*;
use crate::cached_sql::CachedSql as _;
mod authority_row;
pub(super) use authority_row::{
    operation_source_scopes as authority_operation_scopes, read_chain, AuthoritySaved,
};
#[derive(Clone)]
pub(crate) struct Saved {
    pub record: OperationRecord,
    pub tenant: String,
    pub owner: String,
    pub digest: String,
    pub intent: Option<String>,
    pub ledger: bool,
    pub control: bool,
    pub initial_telephone: bool,
    pub native: bool,
    pub native_stream: bool,
    pub received_dtmf: bool,
    pub native_consultation: bool,
    pub native_provider: bool,
    pub native_return: bool,
    pub native_handoff: bool,
    pub unsupported_handoff_model: bool,
    pub native_replacement: bool,
    pub telephone_commit_attempt: bool,
    pub native_decision: bool,
    pub tombstoned: bool,
    pub generation: u64,
    pub worker: Option<String>,
    pub lease_until: Option<i64>,
    pub runtime: Option<String>,
    pub cleanup: bool,
}
impl Saved {
    pub(super) fn historical(mut self, c: &Connection) -> Result<OperationRecord> {
        if self.unsupported_handoff_model && !self.record.state.terminal() {
            // A reader cannot settle a model it cannot interpret. Preserve the durable
            // revision, individual effect states and original for a compatible reader.
            self.record.state = OperationState::Unknown;
            self.record.problem = Some(serde_json::json!({
                "source":"native-handoff","code":connect_protocol::transitions::UNSUPPORTED_ORCHESTRATION_MODEL
            }));
        } else if !self.record.state.terminal()
            && self.record.state != OperationState::Unknown
            && workers::mounted_history(c, &self)?
        {
            // No signed worker can resume or settle the imported generation.
            // Retain the original revision, attempt and causal facts. Never
            // present a stale lease as a currently executing operation.
            self.record.state = OperationState::Unknown;
            self.record.problem = Some(serde_json::json!({
                "source":"movement","code":"reconciliation-required"
            }));
        }
        Ok(self.record)
    }
    pub(super) fn require_handoff_model(&self) -> Result<()> {
        if self.unsupported_handoff_model {
            return Err(handoff_model::unsupported());
        }
        Ok(())
    }
}
// Cache compiled SQL only. Each invocation rebinds every argument and executes
// against its caller's current connection/transaction; no row or grant is kept.
fn cached_row<T>(
    c: &Connection,
    sql: &str,
    params: impl rusqlite::Params,
    read: impl FnOnce(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    c.prepare_cached(sql)?.query_row(params, read)
}
fn find_record(c: &Connection, tenant: &str, owner: &str, id: &str) -> Result<Option<String>> {
    if let Some(name) = native_command::find(c, tenant, owner, id)? {
        return Ok(Some(name));
    }
    if let Some(name) = private_execution::sip::find(c, tenant, owner, id)? {
        return Ok(Some(name));
    }
    if let Some(name) = native_control::find(c, tenant, owner, id)? {
        return Ok(Some(name));
    }
    if let Some(name) = crate::operations::application::find(c, tenant, owner, id)? {
        return Ok(Some(name));
    }
    if let Some(names) = crate::operations::application::history::installed(c)? {
        return Ok(names.record(tenant, owner, id).map(str::to_owned));
    }
    crate::authority_facts::row(
        c,
        "SELECT /*rows of operation ?3*/ record_id FROM operations WHERE tenant_id=?1 AND owner_id=?2 AND operation_id=?3",
        params![tenant, owner, id],
        |r| r.get(0),
    )
}
pub(super) fn find(c: &Connection, tenant: &str, owner: &str, id: &str) -> Result<Option<Saved>> {
    find_record(c, tenant, owner, id)?
        .map(|r| by_record(c, &r))
        .transpose()
}
pub(super) fn find_for_authority(
    c: &Connection,
    tenant: &str,
    owner: &str,
    id: &str,
) -> Result<Option<AuthoritySaved>> {
    find_record(c, tenant, owner, id)?
        .map(|r| for_authority(c, &r))
        .transpose()
}
pub(crate) fn by_record(c: &Connection, id: &str) -> Result<Saved> {
    load(c, id, true)
}
/// Without the events that mention it, so never to be shown as a record: for a
/// step that checks the operation and answers nothing.
pub(super) fn unlisted(c: &Connection, id: &str) -> Result<Saved> {
    load(c, id, false)
}

/// Same fresh authority facts/effects/kind dispatch, without public causal-page
/// rendering. The opaque wrapper cannot be returned as a public operation view.
pub(super) fn for_authority(c: &Connection, id: &str) -> Result<AuthoritySaved> {
    load(c, id, false).map(AuthoritySaved::new)
}

/// Routing facts of one operation, for a notice about its progress.
pub(crate) fn operation_notice(c: &Connection, id: &str) -> Result<crate::OperationStateChange> {
    let row = load(c, id, false)?;
    let state = serde_json::to_value(row.record.state).map_err(|_| Error::storage())?;
    Ok(crate::OperationStateChange {
        owner_id: row.owner,
        operation_id: row.record.operation_id,
        record_id: row.record.record_id,
        state: state.as_str().ok_or_else(Error::storage)?.into(),
        revision: row.record.revision,
        conversation_id: row.record.conversation_id,
        session_id: row.record.session_id,
        progress: true,
    })
}

/// One statement reads the operation and every marker of its kind, so both come
/// from the same state of the database and a status read costs one lookup.
const ROW: &str = "SELECT /*rows of operation ?1*/ tenant_id,owner_id,digest,intent_json,ledger_version,tombstoned,worker_generation,lease_owner,lease_expires_at,worker_runtime,operation_id,command_type,conversation_id,session_id,connection_id,expected_revision,state,revision,expires_at,created_at,updated_at,cancel_requested,result_json,problem_json,worker_cleanup,
        EXISTS(SELECT 1 FROM operation_decisions WHERE operation_record_id=?1),
        EXISTS(SELECT 1 FROM issued_initial_telephone_operations WHERE operation_record_id=?1),
        EXISTS(SELECT 1 FROM private_provider_contexts WHERE operation_record_id=?1),
        EXISTS(SELECT 1 FROM issued_native_consultations WHERE operation_record_id=?1),
        EXISTS(SELECT 1 FROM issued_native_returns WHERE operation_record_id=?1),
        connect_attempt_steps_v1(?1)>0 OR EXISTS(SELECT 1 FROM native_handoffs WHERE operation_record_id=?1),
        EXISTS(SELECT 1 FROM received_dtmf_sources WHERE operation_record_id=?1),
        EXISTS(SELECT 1 FROM native_stream_operations WHERE operation_record_id=?1),
        EXISTS(SELECT 1 FROM native_offer_operations WHERE operation_record_id=?1) OR EXISTS(SELECT 1 FROM native_offer_rejections WHERE operation_record_id=?1),
        EXISTS(SELECT 1 FROM operation_control_receipts WHERE operation_record_id=?1),
        EXISTS(SELECT 1 FROM native_replacements WHERE operation_record_id=?1),
        EXISTS(SELECT 1 FROM native_replacements n JOIN telephone_replacement_commits t ON t.operation_record_id=n.operation_record_id WHERE n.operation_record_id=?1)
    FROM private_execution_operations WHERE record_id=?1";
/// Whether a decision is about one of these. It uses rows of that other
/// operation too, so few facts depend on it.
const NATIVE_DECISION: &str = "SELECT EXISTS(SELECT 1 FROM operation_decisions d WHERE d.operation_record_id=?1 AND (EXISTS(SELECT 1 FROM native_offer_operations n WHERE n.operation_record_id=d.target_record_id) OR EXISTS(SELECT 1 FROM native_offer_rejections n WHERE n.operation_record_id=d.target_record_id) OR EXISTS(SELECT 1 FROM native_stream_operations n WHERE n.operation_record_id=d.target_record_id) OR EXISTS(SELECT 1 FROM issued_native_consultations n WHERE n.operation_record_id=d.target_record_id) OR EXISTS(SELECT 1 FROM issued_native_returns n WHERE n.operation_record_id=d.target_record_id) OR EXISTS(SELECT 1 FROM issued_native_handoffs n WHERE n.operation_record_id=d.target_record_id) OR EXISTS(SELECT 1 FROM native_replacements n WHERE n.operation_record_id=d.target_record_id) OR EXISTS(SELECT 1 FROM operations target WHERE target.record_id=d.target_record_id AND target.command_type='connection.replace' AND json_type(target.intent_json,'$.intent.candidate_connid')='text') OR EXISTS(SELECT 1 FROM private_provider_contexts n WHERE n.operation_record_id=d.target_record_id) OR EXISTS(SELECT 1 FROM received_dtmf_sources n WHERE n.operation_record_id=d.target_record_id)))";
#[derive(Clone)]
struct Kinds {
    native_decision: bool,
    initial_telephone: bool,
    native_provider: bool,
    native_consultation: bool,
    native_return: bool,
    native_handoff: bool,
    received_dtmf: bool,
    native_stream: bool,
    native: bool,
    control: bool,
    native_replacement: bool,
    telephone_commit_attempt: bool,
}
impl Kinds {
    fn read(r: &rusqlite::Row<'_>, first: usize) -> rusqlite::Result<Self> {
        Ok(Self {
            // So far only that it is a decision.
            native_decision: r.get(first)?,
            initial_telephone: r.get(first + 1)?,
            native_provider: r.get(first + 2)?,
            native_consultation: r.get(first + 3)?,
            native_return: r.get(first + 4)?,
            native_handoff: r.get(first + 5)?,
            received_dtmf: r.get(first + 6)?,
            native_stream: r.get(first + 7)?,
            native: r.get(first + 8)?,
            control: r.get(first + 9)?,
            native_replacement: r.get(first + 10)?,
            telephone_commit_attempt: r.get(first + 11)?,
        })
    }
}
/// One operation and its optional causal page in the current snapshot.
fn load(c: &Connection, id: &str, render_causal_page: bool) -> Result<Saved> {
    if let Some(row) = private_execution::sip::decision_row(c, id, render_causal_page)? {
        return Ok(row);
    }
    if let Some(row) = native_command::row(c, id, render_causal_page)? {
        return Ok(row);
    }
    if let Some(row) = crate::operations::application::row(c, id)? {
        return Ok(row);
    }
    let issued = native_control::row(c, id, render_causal_page)?;
    let physical = issued.is_some();
    let mut row = match issued {
        Some(row) => row,
        None => load_row(c, id)?,
    };
    if row.native_handoff {
        if let Some((worker, until, runtime)) =
            crate::runtime_membership::topology::attempts::project(c, &mut row.record)?
        {
            if row.generation != 0 || row.worker.is_some() {
                return Err(Error::storage());
            }
            row.worker = Some(worker);
            row.lease_until = Some(until);
            row.runtime = Some(runtime);
            row.generation = 1;
        }
    }
    if !physical && (row.native_consultation || row.native_return) {
        super::private_execution::project(c, &mut row.record)?;
    }
    let completed = if row.native_consultation || row.native_return || row.native_handoff {
        crate::runtime_membership::topology::settled(c, id)?
    } else {
        None
    };
    if let Some(done) = &completed {
        done.apply(&mut row.record, &row.owner, &row.digest)?;
        row.generation = row.generation.saturating_add(1).min(9_007_199_254_740_991);
        row.worker = None;
        row.lease_until = None;
        row.runtime = None;
    }
    row.record.custody = private_execution::sip::custody::state(c, id)?;
    if render_causal_page {
        let record = &mut row.record;
        if let Some(ids) = if row.initial_telephone {
            private_execution::sip::events(c, id)?
        } else {
            None
        } {
            (record.causal_event_ids, record.events_omitted) = ids;
        } else if !physical {
            let key = [
                &*row.owner,
                id,
                &*record.operation_id,
                record.conversation_id.as_deref().unwrap_or_default(),
            ];
            (record.causal_event_ids, record.events_omitted) =
                causal_page(c, key, row.native_consultation || row.native_return)?;
        }
        if !physical && row.native_handoff {
            crate::runtime_membership::topology::attempts::events(c, record)?;
        }
        if let Some(done) = completed {
            done.events(record);
        }
    }
    Ok(row)
}

/// The first 100 causal IDs in presentation order and the exact excess.
fn causal_page(c: &Connection, key: [&str; 4], private: bool) -> Result<(Vec<String>, u64)> {
    let mut events = crate::authority_facts::all(
        c,
        crate::runtime_sql_indexes::CAUSAL_PAGE,
        params![key[0], key[1], key[2], key[3]],
        |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, u64>(1)?,
                row.get::<_, Option<i64>>(2)?,
            ))
        },
    )?;
    let mut total = events.last().map_or(0, |(_, total, _)| *total);
    if private {
        // The anchor is the last ordinary allocation before this append.
        // Insert after equal anchors to preserve private version order.
        // Observations have no journal position and remain at the end.
        for (anchor, id) in super::private_execution::events(c, key[1])? {
            let at =
                events.partition_point(|(_, _, position)| position.is_some_and(|n| n <= anchor));
            total = total.checked_add(1).ok_or_else(Error::storage)?;
            if at < 100 {
                events.insert(at, (id, 0, Some(anchor)));
                events.truncate(100);
            }
        }
    }
    let omitted = total.saturating_sub(events.len() as u64);
    Ok((events.into_iter().map(|(id, _, _)| id).collect(), omitted))
}
fn load_row(c: &Connection, id: &str) -> Result<Saved> {
    let row = crate::authority_facts::row(c, ROW, params![id], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, Option<String>>(3)?,
            r.get::<_, bool>(4)?,
            r.get::<_, bool>(5)?,
            r.get::<_, u64>(6)?,
            r.get::<_, Option<String>>(7)?,
            r.get::<_, Option<i64>>(8)?,
            r.get::<_, Option<String>>(9)?,
            r.get::<_, String>(10)?,
            r.get::<_, String>(11)?,
            r.get::<_, Option<String>>(12)?,
            r.get::<_, Option<String>>(13)?,
            r.get::<_, Option<String>>(14)?,
            r.get::<_, Option<u64>>(15)?,
            r.get::<_, String>(16)?,
            r.get::<_, u64>(17)?,
            r.get::<_, Option<i64>>(18)?,
            r.get::<_, i64>(19)?,
            r.get::<_, i64>(20)?,
            r.get::<_, bool>(21)?,
            r.get::<_, Option<String>>(22)?,
            r.get::<_, Option<String>>(23)?,
            r.get::<_, bool>(24)?,
            Kinds::read(r, 25)?,
        ))
    })?
    .ok_or_else(Error::forbidden)?;
    let (
        tenant,
        owner,
        digest,
        intent,
        ledger,
        tombstoned,
        generation,
        worker,
        lease_until,
        runtime,
        operation_id,
        command_type,
        conversation_id,
        session_id,
        connection_id,
        expected_revision,
        state,
        revision,
        expires_at,
        created_at,
        updated_at,
        cancel_requested,
        result,
        problem,
        cleanup,
        mut kinds,
    ) = row;
    if kinds.native_decision {
        kinds.native_decision =
            crate::authority_facts::one(c, NATIVE_DECISION, params![id], |r| r.get(0))?;
    }
    // Expose only the original selector's stable record identity. The private
    // engine plan stays in the journal and never becomes a client authority.
    let subscription_record_id = if command_type == "stream.reconcile" {
        let wire: connect_protocol::native_streams::Intent =
            serde_json::from_str(intent.as_deref().ok_or_else(Error::storage)?)
                .map_err(|_| Error::storage())?;
        wire.validate().map_err(|_| Error::storage())?;
        if wire.command != connect_protocol::native_streams::Command::Reconcile
            || wire.operation_id != operation_id
            || Some(&wire.conversation_id) != conversation_id.as_ref()
            || Some(&wire.session_id) != session_id.as_ref()
            || Some(&wire.connection_id) != connection_id.as_ref()
            || wire.expected_revision != expected_revision
        {
            return Err(Error::storage());
        }
        Some(
            wire.payload["subscription_record_id"]
                .as_str()
                .ok_or_else(Error::storage)?
                .to_owned(),
        )
    } else {
        None
    };
    let state =
        serde_json::from_value(serde_json::Value::String(state)).map_err(|_| Error::storage())?;
    let result = result
        .map(|v| serde_json::from_str(&v).map_err(|_| Error::storage()))
        .transpose()?;
    let problem = problem
        .map(|v| serde_json::from_str(&v).map_err(|_| Error::storage()))
        .transpose()?;
    let mut effects = crate::authority_facts::all(c, "SELECT /*rows of operation ?1*/ id,provider,correlation_key,idempotency_mode,state,attempt,compensates_effect_id,submission_generation FROM issued_consultation_effects WHERE operation_record_id=?1 UNION ALL SELECT id,provider,correlation_key,idempotency_mode,state,attempt,compensates_effect_id,submission_generation FROM issued_private_external_effects WHERE operation_record_id=?1 ORDER BY id", rusqlite::params![id], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, u64>(5)?,
                r.get::<_, Option<String>>(6)?,
                r.get::<_, u64>(7)?,
            ))
        })?
        .into_iter()
        .map(
            |(
                id,
                provider,
                correlation_key,
                mode,
                state,
                attempt,
                compensates_effect_id,
                submission_generation,
            )| {
                Ok(OperationEffect {
                    id,
                    provider,
                    correlation_key,
                    idempotency: serde_json::from_value(serde_json::Value::String(mode))
                        .map_err(|_| Error::storage())?,
                    state: serde_json::from_value(serde_json::Value::String(state))
                        .map_err(|_| Error::storage())?,
                    attempt,
                    compensates_effect_id,
                    submission_generation,
                })
            },
        )
        .collect::<Result<Vec<_>>>()?;
    if command_type == "connection.replace" {
        for (effect, provider) in crate::protected_sdp::capture::effects(c, id)? {
            effects.push(OperationEffect {
                correlation_key: effect.clone(),
                id: effect,
                provider,
                idempotency: serde_json::from_value(serde_json::json!("none"))
                    .map_err(|_| Error::storage())?,
                state: serde_json::from_value(serde_json::json!("confirmed"))
                    .map_err(|_| Error::storage())?,
                attempt: 1,
                compensates_effect_id: None,
                submission_generation: 1,
            });
        }
        effects.sort_by(|a, b| a.id.cmp(&b.id));
        if effects.windows(2).any(|s| s[0].id == s[1].id) {
            return Err(Error::storage());
        }
    }
    let unsupported_handoff_model = if command_type == "session.handoff" {
        let model: Option<(String, String)> = crate::authority_facts::row(
            c,
            "SELECT /*rows of operation ?1*/ digest,data_json FROM operation_observations
             WHERE source='native-session-owner-admission' AND source_event_id=?1 AND operation_record_id=?1",
            params![id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        // No model: the original was admitted on the SQL lane.
        model.is_some_and(|(hash, data)| handoff_model::incarnation(&hash, &data).is_none())
    } else {
        false
    };
    Ok(Saved {
        record: OperationRecord {
            operation_id,
            record_id: id.into(),
            command_type,
            conversation_id,
            session_id,
            connection_id,
            expected_revision,
            subscription_record_id,
            state,
            revision,
            expires_at,
            created_at,
            updated_at,
            cancel_requested,
            result,
            problem,
            effects,
            causal_event_ids: Vec::new(),
            custody: None,
            events_omitted: 0,
        },
        tenant,
        owner,
        digest,
        intent,
        ledger,
        native_decision: kinds.native_decision,
        initial_telephone: kinds.initial_telephone,
        native_provider: kinds.native_provider,
        native_consultation: kinds.native_consultation,
        native_return: kinds.native_return,
        native_replacement: kinds.native_replacement,
        unsupported_handoff_model,
        telephone_commit_attempt: kinds.telephone_commit_attempt,
        native_handoff: kinds.native_handoff,
        received_dtmf: kinds.received_dtmf,
        native_stream: kinds.native_stream,
        native: kinds.native,
        control: kinds.control,
        tombstoned,
        generation,
        worker,
        lease_until,
        runtime,
        cleanup,
    })
}
pub(super) fn request(row: &Saved) -> Result<TransitionRequest> {
    let mut value: serde_json::Value = serde_json::from_str(
        row.intent
            .as_deref()
            .ok_or_else(|| Error::new("gone", "Operation intent has expired"))?,
    )
    .map_err(|_| Error::storage())?;
    value.as_object_mut().ok_or_else(Error::storage)?.insert(
        "operation_id".into(),
        serde_json::json!(row.record.operation_id),
    );
    serde_json::from_value(value).map_err(|_| Error::storage())
}
/// The caller includes the active Conversation roster in the same transaction.
/// Never return a private authority row or retain its receipt for a later read.
pub(crate) fn snapshot_source(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    record: &str,
    members: Option<&[connect_protocol::membership::MemberView]>,
) -> Result<Option<(OperationRecord, Vec<crate::AuthorityScope>)>> {
    actor.require("operation.get")?;
    let render = || {
        let row = by_record(c, record)?;
        if row.tombstoned {
            return Err(Error::new("gone", "Operation result expired"));
        }
        // Match the typed dispatch order in authority::read. For an ordinary
        // receipt one current read supplies provenance, projection and scopes.
        if row.control
            && !row.ledger
            && !row.initial_telephone
            && !row.received_dtmf
            && !row.native_stream
            && !row.native
        {
            authority::require_owner(c, actor, &row)?;
            let receipt = crate::operations::receipts::by_record(c, record)?;
            let result = match (&receipt.result, members) {
                (Ok(connect_protocol::Outcome::Conversation(room)), Some(members))
                    if room.id == cid =>
                {
                    crate::operations::receipts::check_receipt_authority(c, actor, &receipt, None)?;
                    let mut current =
                        crate::conversation_control::view_in_phase(c, actor, cid, Some(members))?;
                    current.receipt = room.receipt.clone();
                    Some(
                        serde_json::to_value(connect_protocol::Outcome::Conversation(current))
                            .map_err(|_| Error::storage())?,
                    )
                }
                _ => authority::control_result(c, actor, &receipt)?,
            };
            return Ok((row, Some(receipt), result));
        }
        authority::read(c, actor, &row)?;
        let result = if row.ledger {
            None
        } else {
            authority::local_result(c, actor, &row)?
        };
        Ok((row, None, result))
    };
    let (mut row, receipt, result) = match render() {
        Ok(projected) => projected,
        Err(e) if matches!(e.code.as_str(), "forbidden" | "gone") => return Ok(None),
        Err(e) => return Err(e),
    };
    let scopes = authority_row::snapshot_scopes(c, cid, &row, receipt.as_ref())?;
    if !row.ledger {
        row.record.result = result;
    }
    Ok(Some((row.historical(c)?, scopes)))
}

pub(super) fn view(c: &Connection, actor: &Actor, mut row: Saved) -> Result<OperationRecord> {
    authority::read(c, actor, &row)?;
    if row.tombstoned {
        return Err(Error::new(
            "gone",
            "Operation full result has expired; ID remains reserved",
        ));
    }
    if !row.ledger {
        row.record.result = authority::local_result(c, actor, &row)?;
    }
    row.historical(c)
}
pub(super) fn change(
    c: &Connection,
    row: &Saved,
    next: OperationState,
    result: Option<serde_json::Value>,
    store: &Store,
) -> Result<()> {
    change_linked(c, row, next, result, store, None)
}

/// Only the final target revision carries a decision. Preparation and
/// intermediate interruption events are immutable, independent observations.
pub(super) fn change_linked(
    c: &Connection,
    row: &Saved,
    next: OperationState,
    result: Option<serde_json::Value>,
    store: &Store,
    decision: Option<&str>,
) -> Result<()> {
    change_with_reason(c, row, next, result, store, false, decision)?;
    if row.record.state != next
        && row.native_stream
        && (next == OperationState::Unknown || next.terminal() || next == OperationState::Preparing)
    {
        store.authority_writer_boundary.schedule_native_recovery()?;
    }
    Ok(())
}

/// A successor confirmed the old runtime's local transport is absent.
/// Keep the interruption reason in the terminal update's transaction.
pub(super) fn interrupted_offer(c: &Connection, row: &Saved, store: &Store) -> Result<()> {
    if !row.native || row.record.cancel_requested || row.record.state.terminal() {
        return Err(conflict());
    }
    change_with_reason(c, row, OperationState::Failed, None, store, true, None)
}

fn change_with_reason(
    c: &Connection,
    row: &Saved,
    next: OperationState,
    result: Option<serde_json::Value>,
    store: &Store,
    interrupted: bool,
    decision: Option<&str>,
) -> Result<()> {
    if !row.record.state.permits(next) {
        return Err(conflict());
    }
    if row.record.state == next {
        return Ok(());
    }
    if row.record.revision >= 9007199254740990 {
        return Err(conflict());
    }
    let result = result
        .map(|v| serde_json::to_string(&v).map_err(|_| Error::storage()))
        .transpose()?;
    let sql = if interrupted {
        r#"UPDATE operations SET state=?2,revision=revision+1,result_json=?3,updated_at=?4,
          problem_json='{"code":"interrupted"}' WHERE record_id=?1"#
    } else {
        "UPDATE operations SET state=?2,revision=revision+1,result_json=?3,updated_at=?4 WHERE record_id=?1"
    };
    crate::operations::update_operation(
        c,
        crate::operations::Prior::state(row.record.state),
        sql,
        params![row.record.record_id, next.as_str(), result, crate::now()],
    )?;
    event_linked(
        c,
        &row.record.record_id,
        "operation_updated",
        store,
        decision,
    )
}
pub(super) fn event(c: &Connection, record: &str, kind: &str, store: &Store) -> Result<()> {
    event_linked(c, record, kind, store, None)
}

pub(super) fn event_linked(
    c: &Connection,
    record: &str,
    kind: &str,
    store: &Store,
    decision: Option<&str>,
) -> Result<()> {
    let (owner, cid, sid, operation, revision, command, state) = cached_row(
        c,
        "SELECT /*rows of operation ?1*/ owner_id, conversation_id, session_id, operation_id, revision+connect_attempt_steps_v1(record_id)+COALESCE(connect_private_execution_v1(record_id,'steps'),0), command_type, state
         FROM private_execution_operations WHERE record_id=?1",
        [record],
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, u64>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
            ))
        },
    )
    .map_err(|_| Error::storage())?;
    if command == "session.handoff" {
        crate::runtime_membership::topology::attempts::recovery_notice(
            c, store, record, revision, &state,
        )?;
    }
    if let Some(cid) = cid {
        if let Some(sid) = &sid {
            let reason = if command == "session.handoff" {
                Some(("*", "transferred-out"))
            } else {
                None
            };
            crate::session_participant_lifecycle::reconcile(c, store, &cid, sid, reason)?;
        }
        if !crate::conversations::capacity(c, 1, 0, store)? {
            return Err(Error::new(
                "capacity-exceeded",
                "Durable operation journal capacity exceeded",
            ));
        }
        let mut data = serde_json::json!({"source_kind":if sid.is_some(){Some("session")}else{None},"source_id":sid,"operation_id":operation,"state":state});
        if let Some(id) = decision {
            data["decision_record_id"] = serde_json::Value::String(id.to_owned());
        }
        crate::journal_append::append(
            c,
            crate::journal_append::JournalRow {
                operation_record_id: Some(record),
                resource_revision: Some(revision),
                data_json: Some(data.to_string()),
                ..crate::journal_append::JournalRow::new(
                    uuid::Uuid::new_v4().to_string(),
                    &owner,
                    &cid,
                    kind,
                )
            },
        )?;
    }
    Ok(())
}
pub(super) fn unsettled(c: &Connection, record: &str) -> Result<bool> {
    c.query_row_cached(
        "SELECT EXISTS(SELECT 1 FROM unsettled_transition_operations WHERE operation_record_id=?1)",
        [record],
        |r| r.get(0),
    )
    .map_err(|_| Error::storage())
}
