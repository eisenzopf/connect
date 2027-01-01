//! Original ownership and recovery for installed native movements.
//! The generic transition worker cannot claim these originals.
use super::*;
pub(super) mod chart;
mod fences;
use crate::runtime_membership::topology::Progress;
pub(crate) use chart::admission as select_admission;
pub(super) use fences::reservations;
pub(crate) use fences::{footprint, InitialFences};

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

/// The signed command keeps its frozen recipient identities even after
/// retirement. A data send can address members beyond the offer's footprint.
/// Only a positive record lookup distinguishes these from imported history.
pub(super) fn journal_members(c: &Connection, record: &str) -> Result<Option<Vec<String>>> {
    if let Some(a) = native_control::admission(c, record)? {
        return Ok(Some(a.members.values().map(|(i, _)| i.clone()).collect()));
    }
    if let Some(cmd) = native_command::get(c, record)? {
        let mut identities = cmd.base.resources.clone();
        if let Some(data) = cmd.base.data() {
            identities.extend(data.members.iter().map(|member| member.identity_id.clone()));
        }
        return Ok(Some(identities));
    }
    Ok(None)
}

pub(super) fn identities(c: &Connection, record: &str) -> Result<Vec<String>> {
    match journal_members(c, record)? {
        Some(ids) => Ok(ids),
        None => historical_identities(c, record),
    }
}

pub(super) fn historical_identities(c: &Connection, record: &str) -> Result<Vec<String>> {
    crate::authority_facts::all(c,"SELECT /*rows of operation ?1*/ identity_id FROM operation_members WHERE operation_record_id=?1 ORDER BY identity_id",
        params![record],|r|r.get(0))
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
    if actor.expires_at <= crate::now() {
        return Err(Error::forbidden());
    }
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
        .map(|id| {
            let binding = handoff_model::admission(id);
            #[cfg(test)]
            let binding = unpinned_fixture::binding(&r.operation_id, binding);
            digest(&binding)
        })
        .transpose()?;
    let returning = private_execution::bind_return(store, c, r, actor, &p, a.returning.as_deref())?;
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
    if row.unsupported_handoff_model || row.record.state.terminal() {
        return Ok(None);
    }
    if row.record.state == OperationState::Unknown {
        // The owner reported an uncertain switch after the cancellation. No
        // confirmation is left to wait for.
        return Ok(native_control::cancelling(c, &row.record.record_id)?.then_some(None));
    }
    if row.initial_telephone && private_execution::sip::due(c, store, &row.record.record_id)? {
        return Ok(Some(None));
    }
    let Some(original) = native_control::admission(c, &row.record.record_id)? else {
        return Ok(None);
    };
    // A recorded switch needs nobody's confirmation at its deadline.
    if row.record.command_type == "session.consult"
        && original.expires <= crate::now()
        && private_execution::physical(c, &row.record.record_id)?.is_some_and(|p| p.switched)
    {
        return Ok(Some(None));
    }
    // The exact confirmation of a started switch can still arrive.
    if crate::runtime_membership::topology::attempts::reporter::awaited(c, &row.record.record_id)? {
        return Ok(None);
    }
    if row.record.command_type != "session.handoff" {
        let physical = private_execution::physical(c, &row.record.record_id)?;
        let unchanged = physical.is_some_and(|p| p.unchanged);
        if unchanged && !native_control::ending(c, &row.record.record_id)? {
            // The switch changed nothing. What the consultation started beside
            // it, a provider or a telephone leg, is all that can still be open.
            let spent = physical.is_some_and(|p| p.spent);
            return Ok(Some((!spent).then(|| {
                private_execution::not_applied(&row.record.command_type)
            })));
        }
        if native_control::ending(c, &row.record.record_id)? {
            // No deadline settles a cancelled or stopped original while the
            // provider's owner is still here to report its end.
            if private_execution::awaits_provider(c, store, &row.record.record_id)? {
                return Ok(None);
            }
            // The provider reported its end, and no switch was submitted.
            if physical.is_some_and(|p| !p.spent) {
                if row.record.cancel_requested {
                    return Ok(Some(None));
                }
                if unchanged {
                    return Ok(Some(Some(private_execution::not_applied(
                        &row.record.command_type,
                    ))));
                }
                return Ok(Some(
                    row.native_consultation
                        .then(native_consultations::preflight_stopped),
                ));
            }
        }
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
    // Nobody can carry on what a lost process admitted and never began: the
    // connections it named went with that process. This holds whoever asked,
    // also for a handoff that no consultation prepared (it has no model).
    if original.runtime != store.runtime_epoch() && store.recover_foreign_runtime {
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
        count += u32::from(recover_one(store, &id)?);
    }
    Ok(count)
}

/// Settle one original if it is due. Says whether it was.
fn recover_one(store: &Store, id: &str) -> Result<bool> {
    let scopes = {
        let c = store.connection()?;
        let row = rows::unlisted(&c, id)?;
        if due(&c, store, &row)?.is_none() {
            return Ok(false);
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
    let mut current = rows::unlisted(&tx, id)?;
    if let Some(parent) = private_execution::sip::parent(&tx, id)? {
        let due = private_execution::sip::due(&tx, store, id)?;
        if due {
            private_execution::sip::commit(
                store,
                tx,
                &parent,
                private_execution::sip::Action::Fence,
            )?;
        }
        return Ok(due);
    }
    let pending = recover(&tx, store, &mut current, &guard)?;
    let due = pending.is_some();
    if let Some(pending) = pending {
        pending.commit(store, tx, || Ok(()))?;
    }
    Ok(due)
}

impl Store {
    /// The live Session gave up waiting for this consultation. Settle its
    /// record now. A record that is already settled, or whose switch may have
    /// been asked for, stays as it is.
    pub fn settle_expired_consultation(&self, record: &str) -> Result<bool> {
        recover_one(self, record)
    }
}

// Construct one historical admission before the normal digest, seal, append
// and publication. No reader, recovery rule or durable fact is modified.
#[cfg(test)]
pub(crate) mod unpinned_fixture {
    use serde_json::{json, Value};
    use std::cell::RefCell;

    thread_local! {
        static OPERATION: RefCell<Option<String>> = const { RefCell::new(None) };
    }

    pub(crate) fn admit(operation: &str, f: impl FnOnce()) {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                OPERATION.set(None);
            }
        }
        assert!(OPERATION.replace(Some(operation.to_owned())).is_none());
        let _reset = Reset;
        f();
        assert!(
            OPERATION.take().is_none(),
            "the selected admission did not run"
        );
    }

    pub(super) fn binding(operation: &str, current: Value) -> Value {
        if !OPERATION.with_borrow(|id| id.as_deref() == Some(operation)) {
            return current;
        }
        OPERATION.set(None);
        assert_eq!(
            current["model_version"],
            connect_orchestration::compiler::MODEL_VERSION
        );
        assert_eq!(
            current["model_sha256"],
            connect_orchestration::compiler::MODEL_HASH
        );
        assert_eq!(current["store_schema_version"], crate::SCHEMA_VERSION);
        json!({"incarnation": current["incarnation"]})
    }
}
