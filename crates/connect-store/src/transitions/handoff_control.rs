//! Original ownership and recovery for installed native movements.
//! The generic transition worker cannot claim these originals.
use super::*;
pub(super) mod chart;
use crate::runtime_membership::topology::Progress;

/// Pure cutoff for a publicly initiated commit. Replays and cancellations
/// keep their original read authority even if engagement has since ended.
pub(crate) fn current(
    expires: i64,
    peer: Option<&crate::PeerAuthorityGuard>,
    engagement: Option<&crate::runtime_membership::Generation>,
) -> Result<()> {
    if crate::now() >= expires
        || peer.is_some_and(|p| !p.current())
        || engagement.is_some_and(|g| !g.current())
    {
        return Err(Error::forbidden());
    }
    Ok(())
}

pub(super) fn identities(c: &Connection, record: &str) -> Result<Vec<String>> {
    if let Some(a) = native_control::admission(c, record)? {
        return Ok(a.members.values().map(|(i, _)| i.clone()).collect());
    }
    crate::authority_facts::all(c,"SELECT /*rows of operation ?1*/ identity_id FROM operation_members WHERE operation_record_id=?1 ORDER BY identity_id",
        params![record],|r|r.get(0))
}

pub(super) fn reservations(
    c: &Connection,
    tenant: &str,
    r: &TransitionRequest,
) -> Result<Vec<(String, String, u64)>> {
    let mut keys = vec![("session", r.session_id.as_str())];
    if let Some(id) = &r.connection_id {
        keys.push(("connection", id.as_str()));
    }
    keys.push(("connection", r.intent.retained()));
    if matches!(
        r.intent,
        TransitionIntent::Handoff {
            role_scope: RoleScope::Conversation,
            ..
        }
    ) {
        keys.push(("conversation", r.conversation_id.as_str()));
    }
    let mut result = Vec::new();
    for (kind, id) in keys {
        let historical:Option<(String,u64,String)>=c.query_row(
            "SELECT r.operation_record_id,r.fencing_generation,COALESCE(connect_topology_state_v1(o.record_id),o.state)
             FROM operation_resources r JOIN operations o ON o.record_id=r.operation_record_id
             WHERE r.tenant_id=?1 AND r.resource_kind=?2 AND r.resource_id=?3",
            params![tenant,kind,id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(|_|Error::storage())?;
        let latest = native_control::reservation(c, tenant, kind, id)?;
        let old = historical.into_iter().chain(latest).max_by_key(|x| x.1);
        let mut generation = 1;
        if let Some((prior, g, state)) = old {
            if g >= 9_007_199_254_740_991
                || (!matches!(state.as_str(), "completed" | "cancelled" | "failed")
                    && !matches!(&r.intent,TransitionIntent::ConsultReturn{consultation_record_id,..} if prior==*consultation_record_id))
            {
                return Err(conflict());
            }
            generation = g + 1;
        }
        result.push((kind.into(), id.into(), generation));
    }
    Ok(result)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn admit(
    store: &Store,
    c: &Connection,
    r: &TransitionRequest,
    tenant: String,
    actor: &Actor,
    record: String,
    hash: String,
    intent: String,
    a: authority::Sources,
    resources: Vec<(String, String, u64)>,
) -> Result<native_control::Pending> {
    chart::admission(r, &a, actor, crate::now())?;
    let issuer = actor.identity_id.as_str();
    let (participant, (_, epoch)) = a
        .members
        .iter()
        .find(|(_, v)| v.0 == issuer)
        .ok_or_else(Error::forbidden)?;
    let p = Progress {
        record,
        issuer: issuer.into(),
        operation: r.operation_id.clone(),
        session: r.session_id.clone(),
        conversation: r.conversation_id.clone(),
        participant: participant.clone(),
        epoch: *epoch,
        original_digest: hash,
        command: r.intent.required_scope().into(),
        previous: 0,
        revision: 1,
        state: OperationState::Accepted,
        result: None,
        preparing: false,
        cancelled_by: None,
        retirements: vec![],
    };
    let model = a
        .session_incarnation
        .as_ref()
        .map(|id| digest(&handoff_model::admission(id)))
        .transpose()?;
    let returning = private_execution::bind_return(store, c, r, actor, &p)?;
    native_control::admit(
        store,
        c,
        p,
        native_control::Admission {
            returning,
            tenant,
            runtime: store.runtime_epoch().into(),
            connection: r.connection_id.clone(),
            expected: r.expected_revision,
            expires: r.expires_at,
            intent,
            members: a.members,
            connections: a.connections,
            endpoints: a.endpoints,
            model,
            resources,
        },
    )
}

pub(super) fn due(
    c: &Connection,
    store: &Store,
    row: &rows::Saved,
) -> Result<Option<Option<serde_json::Value>>> {
    if row.unsupported_handoff_model
        || row.record.state.terminal()
        || row.record.state == OperationState::Unknown
    {
        return Ok(None);
    }
    if row.initial_telephone && private_execution::sip::due(c, store, &row.record.record_id)? {
        return Ok(Some(None));
    }
    let Some(original) = native_control::admission(c, &row.record.record_id)? else {
        return Ok(None);
    };
    if row.record.command_type != "session.handoff" {
        let interrupted =
            store.recover_foreign_runtime && original.runtime != store.runtime_epoch();
        let expired =
            original.expires <= crate::now() || row.lease_until.is_some_and(|t| t <= crate::now());
        let provider_due = row.native_provider
            && !row.native_consultation
            && crate::private_provider::recovery_disposition(c, row, store)?.is_some();
        return Ok((interrupted || expired || provider_due).then_some(None));
    }
    if row.native_handoff {
        return Ok(native_handoffs::recovery_started(c, row, store)?.map(|_| None));
    }
    if !admission::untouched_handoff(row) {
        return Err(Error::storage());
    }
    if original.model.is_some()
        && original.runtime != store.runtime_epoch()
        && store.recover_foreign_runtime
    {
        return Ok(Some(Some(
            serde_json::json!({"source":"native-handoff","code":"runtime-interrupted"}),
        )));
    }
    Ok((original.expires <= crate::now()).then_some(None))
}

/// Never mutate a nominally read-only Get when its lease crosses the
/// deadline. The same admission must already carry the original's writer.
pub(super) fn recover(
    c: &Connection,
    store: &Store,
    row: &mut rows::Saved,
    guard: &crate::AuthorityGuardSet,
) -> Result<Option<native_control::Pending>> {
    let Some(problem) = due(c, store, row)? else {
        return Ok(None);
    };
    if !store.authority_covers(guard, &admission::mutation_row_scopes(row)?) {
        return Err(admission::native_recovery_busy());
    }
    let pending = native_control::settle(store, c, row, problem, None)?;
    pending.apply_to(row)?;
    Ok(Some(pending))
}

/// Each selected original has its own terminal commit. Selection is only a
/// hint. Membership, the worker deadline and current custody are checked
/// again under the writer before any fact is allocated.
pub(crate) fn recover_batch(store: &Store, limit: u32) -> Result<u32> {
    let ids = {
        let c = store.connection()?;
        // Store opening precedes Durable activation. Only that writer may
        // authorize a journal settlement; bind_session_writer runs the fold.
        if !crate::runtime_membership::topology::attempts::installed(&c) {
            return Ok(0);
        }
        let mut ids = private_execution::sip::due_ids(&c, store, limit)?;
        ids.extend(native_control::open(&c)?);
        ids
    };
    let mut count = 0;
    for id in ids {
        if count >= limit {
            break;
        }
        let scopes = {
            let c = store.connection()?;
            let row = rows::unlisted(&c, &id)?;
            if due(&c, store, &row)?.is_none() {
                continue;
            }
            admission::mutation_row_scopes(&row)?
        };
        let guard = store.acquire_authority(
            &scopes,
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT).on_unlock(),
        )?;
        let mut c = store.connection_with_authority(&guard)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let mut current = rows::unlisted(&tx, &id)?;
        if let Some(parent) = private_execution::sip::parent(&tx, &id)? {
            if private_execution::sip::due(&tx, store, &id)? {
                private_execution::sip::commit(
                    store,
                    tx,
                    &parent,
                    private_execution::sip::Action::Fence,
                )?;
                count += 1;
            }
            continue;
        }
        if let Some(pending) = recover(&tx, store, &mut current, &guard)? {
            pending.commit(store, tx, || Ok(()))?;
            count += 1;
        }
    }
    Ok(count)
}
