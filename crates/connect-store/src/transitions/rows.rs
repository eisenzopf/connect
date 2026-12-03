use super::*;
mod authority_row;
pub(super) use authority_row::{
    operation_source_scopes as authority_operation_scopes, AuthoritySaved,
};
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
    pub session_codecs: bool,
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
    pub(super) fn historical(mut self) -> OperationRecord {
        if self.unsupported_handoff_model && !self.record.state.terminal() {
            // A reader cannot settle a model it cannot interpret. Preserve the durable
            // revision, individual effect states and original for a compatible reader.
            self.record.state = OperationState::Unknown;
            self.record.problem = Some(serde_json::json!({
                "source":"native-handoff","code":connect_protocol::transitions::UNSUPPORTED_ORCHESTRATION_MODEL
            }));
        }
        self.record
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
    let record: Option<String> = cached_row(
        c,
        "SELECT record_id FROM operations WHERE tenant_id=?1 AND owner_id=?2 AND operation_id=?3",
        params![tenant, owner, id],
        |r| r.get(0),
    )
    .optional()
    .map_err(|_| Error::storage())?;
    Ok(record)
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
pub(super) fn by_record(c: &Connection, id: &str) -> Result<Saved> {
    load(c, id, true)
}

/// Same fresh authority facts/effects/kind dispatch, without public causal-page
/// rendering. The opaque wrapper cannot be returned as a public operation view.
pub(super) fn for_authority(c: &Connection, id: &str) -> Result<AuthoritySaved> {
    load(c, id, false).map(AuthoritySaved::new)
}

fn load(c: &Connection, id: &str, render_causal_page: bool) -> Result<Saved> {
    let row=cached_row(c, "SELECT tenant_id,owner_id,digest,intent_json,ledger_version,tombstoned,worker_generation,lease_owner,lease_expires_at,worker_runtime,operation_id,command_type,conversation_id,session_id,connection_id,expected_revision,state,revision,expires_at,created_at,updated_at,cancel_requested,result_json,problem_json FROM operations WHERE record_id=?1",[id],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,Option<String>>(3)?,r.get::<_,bool>(4)?,r.get::<_,bool>(5)?,r.get::<_,u64>(6)?,r.get::<_,Option<String>>(7)?,r.get::<_,Option<i64>>(8)?,r.get::<_,Option<String>>(9)?,r.get::<_,String>(10)?,r.get::<_,String>(11)?,r.get::<_,Option<String>>(12)?,r.get::<_,Option<String>>(13)?,r.get::<_,Option<String>>(14)?,r.get::<_,Option<u64>>(15)?,r.get::<_,String>(16)?,r.get::<_,u64>(17)?,r.get::<_,Option<i64>>(18)?,r.get::<_,i64>(19)?,r.get::<_,i64>(20)?,r.get::<_,bool>(21)?,r.get::<_,Option<String>>(22)?,r.get::<_,Option<String>>(23)?))).optional().map_err(|_|Error::storage())?.ok_or_else(Error::forbidden)?;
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
    ) = row;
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
    let mut st=c.prepare_cached("SELECT id,provider,correlation_key,idempotency_mode,state,attempt,compensates_effect_id,submission_generation FROM operation_effects WHERE operation_record_id=?1 ORDER BY id").map_err(|_|Error::storage())?;
    let effects = st
        .query_map([id], |r| {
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
        })
        .map_err(|_| Error::storage())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| Error::storage())?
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
    let (cleanup,unsupported_handoff_model) = if command_type == "session.handoff" {
        cached_row(c, "SELECT o.worker_cleanup,b.digest,b.data_json FROM operations o
            LEFT JOIN operation_observations b ON b.source='native-session-owner-admission'
              AND b.source_event_id=o.record_id AND b.operation_record_id=o.record_id WHERE o.record_id=?1",
            [id], |r| {
                let hash: Option<String> = r.get(1)?;
                let data: Option<String> = r.get(2)?;
                let unsupported = match (hash,data) {
                    (None,None) => false, // Original admitted on the SQL lane.
                    (Some(hash),Some(data)) => handoff_model::incarnation(&hash,&data).is_none(),
                    _ => true,
                };
                Ok((r.get(0)?,unsupported))
            })
    } else {
        cached_row(c, "SELECT worker_cleanup FROM operations WHERE record_id=?1", [id], |r| Ok((r.get(0)?,false)))
    }.map_err(|_| Error::storage())?;
    let (causal_event_ids, events_omitted) = if render_causal_page {
        let mut events = c.prepare_cached(crate::runtime_sql_indexes::CAUSAL_PAGE)
            .map_err(|_| Error::storage())?;
        let mut causal_event_ids = Vec::new();
        let mut total = 0u64;
        let mut rows = events.query(params![owner, id, operation_id]).map_err(|_| Error::storage())?;
        while let Some(row) = rows.next().map_err(|_| Error::storage())? {
            causal_event_ids.push(row.get(0).map_err(|_| Error::storage())?);
            total = row.get(1).map_err(|_| Error::storage())?;
        }
        let events_omitted = total.saturating_sub(causal_event_ids.len() as u64);
        (causal_event_ids, events_omitted)
    } else {
        (Vec::new(), 0)
    };
    let (native_replacement, telephone_commit_attempt) = cached_row(
        c,
        "SELECT count(n.operation_record_id)>0, count(t.operation_record_id)>0
         FROM native_replacements n LEFT JOIN telephone_replacement_commits t
           ON t.operation_record_id=n.operation_record_id WHERE n.operation_record_id=?1",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    ).map_err(|_| Error::storage())?;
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
            causal_event_ids,
            events_omitted,
        },
        tenant,
        owner,
        digest,
        intent,
        ledger,
        native_decision: cached_row(c, "SELECT EXISTS(SELECT 1 FROM operation_decisions d WHERE d.operation_record_id=?1 AND (EXISTS(SELECT 1 FROM native_offer_operations n WHERE n.operation_record_id=d.target_record_id) OR EXISTS(SELECT 1 FROM native_offer_rejections n WHERE n.operation_record_id=d.target_record_id) OR EXISTS(SELECT 1 FROM native_stream_operations n WHERE n.operation_record_id=d.target_record_id) OR EXISTS(SELECT 1 FROM native_consultation_attempts n WHERE n.operation_record_id=d.target_record_id) OR EXISTS(SELECT 1 FROM native_consultation_returns n WHERE n.operation_record_id=d.target_record_id) OR EXISTS(SELECT 1 FROM native_handoffs n WHERE n.operation_record_id=d.target_record_id) OR EXISTS(SELECT 1 FROM native_replacements n WHERE n.operation_record_id=d.target_record_id) OR EXISTS(SELECT 1 FROM operations target WHERE target.record_id=d.target_record_id AND target.command_type='connection.replace' AND json_type(target.intent_json,'$.intent.candidate_connid')='text') OR EXISTS(SELECT 1 FROM private_provider_contexts n WHERE n.operation_record_id=d.target_record_id) OR EXISTS(SELECT 1 FROM session_codec_batches n WHERE n.operation_record_id=d.target_record_id) OR EXISTS(SELECT 1 FROM received_dtmf_sources n WHERE n.operation_record_id=d.target_record_id)))", [id], |r|r.get(0)).map_err(|_|Error::storage())?,
        initial_telephone:cached_row(c, "SELECT EXISTS(SELECT 1 FROM initial_telephone_operations WHERE operation_record_id=?1)",[id],|r|r.get(0)).map_err(|_|Error::storage())?,
        native_provider:cached_row(c, "SELECT EXISTS(SELECT 1 FROM private_provider_contexts WHERE operation_record_id=?1)",[id],|r|r.get(0)).map_err(|_|Error::storage())?,
        native_consultation:cached_row(c, "SELECT EXISTS(SELECT 1 FROM native_consultation_attempts WHERE operation_record_id=?1)",[id],|r|r.get(0)).map_err(|_|Error::storage())?,
        native_return:cached_row(c, "SELECT EXISTS(SELECT 1 FROM native_consultation_returns WHERE operation_record_id=?1)",[id],|r|r.get(0)).map_err(|_|Error::storage())?,
        native_replacement,
        unsupported_handoff_model,
        telephone_commit_attempt,
        native_handoff:cached_row(c, "SELECT EXISTS(SELECT 1 FROM native_handoffs WHERE operation_record_id=?1)",[id],|r|r.get(0)).map_err(|_|Error::storage())?,
        session_codecs: cached_row(c, "SELECT EXISTS(SELECT 1 FROM session_codec_batches WHERE operation_record_id=?1)",[id],|r|r.get(0)).map_err(|_|Error::storage())?,
        received_dtmf: cached_row(c, "SELECT EXISTS(SELECT 1 FROM received_dtmf_sources WHERE operation_record_id=?1)", [id], |r|r.get(0)).map_err(|_|Error::storage())?,
        native_stream: cached_row(c, "SELECT EXISTS(SELECT 1 FROM native_stream_operations WHERE operation_record_id=?1)", [id], |r|r.get(0)).map_err(|_|Error::storage())?,
        native: cached_row(c, "SELECT EXISTS(SELECT 1 FROM native_offer_operations WHERE operation_record_id=?1) OR EXISTS(SELECT 1 FROM native_offer_rejections WHERE operation_record_id=?1)", [id], |r|r.get(0)).map_err(|_|Error::storage())?,
        control: cached_row(c, "SELECT EXISTS(SELECT 1 FROM operation_control_receipts WHERE operation_record_id=?1)", [id], |r|r.get(0)).map_err(|_|Error::storage())?,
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
    Ok(row.historical())
}
pub(super) fn change(
    c: &Connection,
    row: &Saved,
    next: OperationState,
    result: Option<serde_json::Value>,
    store: &Store,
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
    c.execute("UPDATE operations SET state=?2,revision=revision+1,result_json=?3,updated_at=?4 WHERE record_id=?1",params![row.record.record_id,next.as_str(),result,crate::now()]).map_err(|_|Error::storage())?;
    event(c, &row.record.record_id, "operation_updated", store)
}
pub(super) fn event(c: &Connection, record: &str, kind: &str, store: &Store) -> Result<()> {
    let (owner, cid, sid, operation, revision, command, state) = cached_row(
        c,
        "SELECT owner_id, conversation_id, session_id, operation_id, revision, command_type, state
         FROM operations WHERE record_id=?1",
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
        let data = serde_json::json!({"source_kind":if sid.is_some(){Some("session")}else{None},"source_id":sid,"operation_id":operation,"state":state});
        c.execute("INSERT INTO journal(id,recipient,conversation_id,kind,operation_record_id,resource_revision,data_json) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![uuid::Uuid::new_v4().to_string(),owner,cid,kind,record,revision,data.to_string()]).map_err(|_|Error::storage())?;
    }
    Ok(())
}
pub(super) fn unsettled(c: &Connection, record: &str) -> Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM unsettled_transition_operations WHERE operation_record_id=?1)",
        [record],
        |r| r.get(0),
    )
    .map_err(|_| Error::storage())
}
