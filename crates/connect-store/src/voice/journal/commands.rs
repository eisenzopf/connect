//! Stage a command in the transaction that owns its optional task effect.
//! Original authorization and the recipient epochs do not change on retries.
use super::*;
use crate::operations::refusals;
use connect_protocol::Outcome;
impl Rows {
    pub(super) fn register(
        &mut self,
        cmd: Command,
        scope: &Scope,
        at: i64,
        originals: &Originals,
    ) -> Result<()> {
        let id = cmd
            .operation
            .request_id()
            .ok_or_else(Error::storage)?
            .to_owned();
        let command = cmd.operation.required_scope().to_string();
        let saved = Saved {
            digest: cmd.digest,
            resources: cmd.resources,
            operation: cmd.operation,
            result: cmd.outcome.map(Outcome::Call),
            conversation_id: Some(scope.cid.clone()),
            task_id: cmd.task.as_ref().map(|v| v.task_id.clone()),
            grant_id: cmd.task.and_then(|v| v.grant_id),
            participant: Some(cmd.participant),
            authority: "member".into(),
        };
        if saved.task_id.is_none() {
            originals.install(Original {
                tenant: scope.tenant_id.clone(),
                owner: scope.owner.clone(),
                id: id.clone(),
                command,
                digest: saved.digest.clone(),
                conversation: Some(scope.cid.clone()),
                at,
                receipt: Some(Arc::new(saved.clone())),
                result: None,
            })?;
        }
        self.commands.insert((scope.owner.clone(), id), saved);
        Ok(())
    }
}
pub(crate) fn saved(c: &Connection, actor: &str, id: &str) -> Result<Option<Saved>> {
    let Some(index) = installed(c) else {
        return Ok(None);
    };
    let rows = index.read()?;
    Ok(rows.commands.get(&(actor.into(), id.into())).cloned())
}
fn prepare(
    c: &Connection,
    store: &Store,
    actor: &Actor,
    operation: &Operation,
    index: &Index,
) -> Result<(Row, bool)> {
    match operation {
        Operation::CallStart {
            conversation_id,
            route_id,
            destination,
            ..
        } => {
            if crate::membership::journal::room(c, conversation_id)?.closed
                || crate::session_media::fenced(c, conversation_id)?
            {
                return Err(Error::new(
                    "conversation-closed",
                    "Conversation no longer accepts calls",
                ));
            }
            let route = route(c, route_id)?;
            if !route.enabled
                || route.conversation_id != *conversation_id
                || !route.destinations.contains(destination)
            {
                return Err(Error::forbidden());
            }
            index.check_capacity(store)?;
            let row = Row::new(
                c,
                actor,
                Call {
                    id: uuid::Uuid::new_v4().to_string(),
                    conversation_id: conversation_id.clone(),
                    route_id: route_id.clone(),
                    destination: destination.clone(),
                    state: "pending".into(),
                    direction: "outbound".into(),
                    end_requested: false,
                    provider_id: None,
                    ended_reason: None,
                    custody: None,
                },
            )?;
            if !row.audience.iter().any(|m| m.identity == route.identity_id) {
                return Err(Error::forbidden());
            }
            Ok((row, true))
        }
        Operation::CallEnd {
            conversation_id,
            call_id,
            request_id,
        } => {
            let mut row = index.row(call_id)?;
            if row.scope.cid != *conversation_id {
                return Err(Error::forbidden());
            }
            if row.terminal() {
                return Ok((row, false));
            }
            // The original may still dial or be on this call, so this copy can
            // neither cancel it nor hang it up. After a takeover it can end a
            // call that the provider knows, once a fresh read finds it live.
            if row.call.state == "uncertain" || !index.may_end(&row) {
                return Err(Error::new(
                    "provider-uncertain",
                    "Reconcile the uncertain provider outcome before ending",
                ));
            }
            let dispatched = index.read()?.dispatched.contains_key(call_id);
            if row.call.state == "ending" {
                if dispatched {
                    return Err(Error::new(
                        "provider-uncertain",
                        "Wait for the current end result before issuing a new request",
                    ));
                }
                // The old claim has not crossed the transport boundary. Give
                // the new issuer a fresh claim against the last observed state.
                row.call.state = row.end.as_ref().ok_or_else(Error::storage)?.prior.clone();
            }
            let prior = row.call.state.clone();
            let cancel = prior == "pending" || (prior == "starting" && !dispatched);
            if cancel {
                row.call.state = "cancelled".into()
            }
            row.call.end_requested = !cancel;
            row.end = Some(Intent {
                id: uuid::Uuid::new_v4().to_string(),
                request: request_id.clone(),
                credential: actor.credential_id.clone(),
                prior,
                status: if cancel {
                    Status::Fulfilled
                } else {
                    Status::Pending
                },
            });
            Ok((row, true))
        }
        Operation::CallRelease {
            conversation_id,
            call_id,
            release,
            ..
        } => {
            let mut row = index.row(call_id)?;
            if row.scope.cid != *conversation_id {
                return Err(Error::forbidden());
            }
            // The original audience of the call was checked before this.
            crate::copied_calls::decide(actor, true, &row.copied(), &index.decider(), release)?;
            row.released = true;
            Ok((row, false))
        }
        _ => Err(Error::storage()),
    }
}
pub(crate) fn stage(
    c: &Connection,
    store: &Store,
    actor: &Actor,
    op: &Operation,
    resources: Vec<String>,
    digest: &str,
    task: Option<&crate::artifact_links::TaskLinkContext>,
) -> Result<OperationCommit> {
    let index = required(c)?;
    let releases = matches!(op, Operation::CallRelease { .. });
    if releases && task.is_some() {
        return Err(Error::forbidden());
    }
    let cid = op.conversation_id().ok_or_else(Error::storage)?;
    let member = crate::audience::member(c, &actor.identity_id, cid, true)?;
    let scope = Scope::new(c, cid, &actor.identity_id)?;
    let (change, outcome, announce) = match prepare(c, store, actor, op, &index) {
        Ok((mut row, announce)) => {
            if matches!(op, Operation::CallStart { .. }) {
                row.start_task = task.map(|t| t.task_id.clone());
            }
            let call = row.call.clone();
            (Change::Call(Box::new(row)), Ok(call), announce)
        }
        // An end that cannot be decided while the provider's outcome is
        // unknown stays recorded under its request.
        Err(e) if !releases && e.code == "provider-uncertain" => (Change::Rejection, Err(e), false),
        #[cfg(test)]
        Err(e) if !releases && refusals::before_dialling(&e) && refusals::recorded_for_test() => {
            (Change::Rejection, Err(e), false)
        }
        // Neither a refused release nor a refused start or end is recorded,
        // so the same request can be made again once it is right.
        Err(e) if !releases && refusals::before_dialling(&e) => return Ok(refusals::unrecorded(e)),
        Err(e) => return Err(e),
    };
    let command = Command {
        operation: op.clone(),
        digest: digest.into(),
        resources,
        task: task.cloned(),
        participant: (member.participant_id, member.membership_epoch),
        outcome: outcome.clone(),
        released_by: releases.then(|| Releaser {
            by: index.decider(),
            credential: actor.credential_id.clone(),
        }),
    };
    let originals = crate::operations::application::installed(c).ok_or_else(unavailable)?;
    let (decision, fact) = index.prepare(store, scope, change, Some(command), announce)?;
    let seal = Sha256::digest(&fact.body).into();
    store.stage_application(fact, actor.expires_at, move |seq| {
        index.publish(decision, seq, seal, &originals)
    })?;
    Ok(OperationCommit {
        outcome: outcome.map(Outcome::Call),
        new_receipt: true,
    })
}
pub(crate) fn source_revision(c: &Connection, cid: &str, id: &str) -> Result<i64> {
    let index = required(c)?;
    let state = index.read()?;
    Ok(state
        .calls
        .get(id)
        .filter(|r| r.scope.cid == cid)
        .ok_or_else(Error::forbidden)?
        .revision)
}
pub(crate) fn owner(c: &Connection, cid: &str, id: &str) -> Result<Option<String>> {
    let index = required(c)?;
    let rows = index.read()?;
    Ok(rows
        .calls
        .get(id)
        .filter(|r| r.scope.cid == cid)
        .map(|r| r.scope.owner.clone()))
}
pub(crate) fn members(c: &Connection, cid: &str, id: &str) -> Result<Vec<String>> {
    let index = required(c)?;
    let rows = index.read()?;
    let row = rows
        .calls
        .get(id)
        .filter(|r| r.scope.cid == cid)
        .ok_or_else(Error::forbidden)?;
    Ok(row.audience.iter().map(|m| m.identity.clone()).collect())
}
pub(crate) fn original(c: &Connection, cid: &str, id: &str, identity: &str) -> Result<bool> {
    let member = match crate::audience::member(c, identity, cid, true) {
        Ok(m) => m,
        Err(e) if e.code == "forbidden" => return Ok(false),
        Err(e) => return Err(e),
    };
    let index = required(c)?;
    let rows = index.read()?;
    Ok(rows
        .calls
        .get(id)
        .is_some_and(|r| r.scope.cid == cid && r.audience.iter().any(|m| m.matches(&member))))
}
pub(crate) fn event(
    c: &Connection,
    actor: &Actor,
    m: &MemberView,
    seq: i64,
) -> Result<Option<connect_protocol::events::JournalEvent>> {
    use connect_protocol::events::{EventSource, JournalData, JournalEvent};
    if !actor.permits("call_status") {
        return Ok(None);
    }
    let index = required(c)?;
    let rows = index.read()?;
    let (call, revision, at) = rows.events.get(&seq).ok_or_else(Error::storage)?;
    let row = rows.calls.get(&call.id).ok_or_else(Error::storage)?;
    if actor.identity_id != m.identity_id
        || m.conversation_id != row.scope.cid
        || !actor.permits_recipient(&row.scope.owner)
        || !row.audience.iter().any(|p| p.matches(m))
    {
        return Ok(None);
    }
    Ok(Some(JournalEvent {
        event_id: format!("telephone_{}_{}", call.id, revision),
        cursor: String::new(),
        conversation_id: row.scope.cid.clone(),
        session_id: None,
        connection_id: None,
        participant_id: None,
        operation_id: None,
        kind: "call_state".into(),
        revision: *revision as u64,
        source: EventSource {
            kind: "call".into(),
            correlation_id: call.id.clone(),
        },
        observed_at: *at,
        audience: row
            .audience
            .iter()
            .map(|p| connect_protocol::messages::MessageRecipient {
                participant_id: p.participant.clone(),
                membership_epoch: p.epoch,
            })
            .collect(),
        data: JournalData::Call(call.clone()),
    }))
}

/// Merge the original telephone deliveries into the compatibility inbox.
/// The installation rank includes hidden entries. Filter the current
/// appearance before publishing any call metadata.
pub(crate) fn inbox(
    c: &Connection,
    actor: &Actor,
    after: i64,
    limit: usize,
) -> Result<Vec<(i64, String, Call)>> {
    let mut out = Vec::new();
    if !actor.permits("call_status") {
        return Ok(out);
    }
    let index = required(c)?;
    let rows = index.read()?;
    let Some(items) = rows.addressed.get(&actor.identity_id) else {
        return Ok(out);
    };
    for seq in items
        .range((std::ops::Bound::Excluded(after), std::ops::Bound::Unbounded))
        .take(limit)
    {
        let (call, rev, _) = rows.events.get(seq).ok_or_else(Error::storage)?;
        out.push((*seq, format!("telephone_{}_{}", call.id, rev), call.clone()));
    }
    Ok(out)
}
