//! Claim, admission and settlement are separate decisions. Recovery never
//! issues a claimed request again. An admitted claim needs real evidence.
use super::*;
use crate::{identity::actor_from_connection, ProviderJob};
use rusqlite::TransactionBehavior;

fn candidate(c: &Connection, routes: Option<&[String]>) -> Result<Option<Job>> {
    let Some(i) = index(c) else { return Ok(None) };
    let s = i.0.read().map_err(storage)?;
    for (_, id) in &s.routes.pending {
        let j = s.routes.jobs.get(id).ok_or_else(Error::storage)?;
        if routes.is_some_and(|r| !r.contains(&j.route))
            || (!j.task && s.routes.busy.contains(&j.route))
        {
            continue;
        }
        if s.routes
            .unresolved
            .get(&j.route)
            .is_some_and(|x| !x.is_empty())
            && !j.task
        {
            // Non-conversational providers do not use chat memory.
            if s.routes.unresolved[&j.route].iter().any(|n| {
                s.routes
                    .jobs
                    .get(n)
                    .is_some_and(|j| j.claim.as_ref().is_some_and(|c| c.conversational))
            }) {
                continue;
            }
        }
        return Ok(Some(j.clone()));
    }
    Ok(None)
}
pub(crate) fn claim(
    store: &Store,
    routes: Option<&[String]>,
) -> Result<Option<Option<ProviderJob>>> {
    let selected = {
        let c = store.connection()?;
        let Some(selected) = candidate(&c, routes)? else {
            // An installed queue can legitimately be empty after STOP.
            // Never consult stale provider_jobs to refill it.
            return Ok(index(&c).map(|_| None));
        };
        selected
    };
    let guard = store.runtime_conversation_authority(|_| Ok(vec![selected.cid.clone()]))?;
    let mut c = store.connection_with_authority(&guard)?;
    let tx = c
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(storage)?;
    let tx = crate::artifacts::Transaction::new(store, tx);
    let Some(j) = candidate(&tx, routes)? else {
        return Ok(Some(None));
    };
    if j.id != selected.id {
        return Err(Error::new(
            "authority-unavailable",
            "Dispatch order changed",
        ));
    }
    store.require_runtime_conversations(&tx, &guard, std::slice::from_ref(&j.cid))?;
    let result = prepare(&tx, store, &j);
    let (progress, answer, deadline) = match result {
        Ok(value) => value,
        Err(e)
            if matches!(
                e.code.as_str(),
                "unauthorized" | "forbidden" | "conversation-closed"
            ) =>
        {
            (j.next("cancelled")?, None, i64::MAX)
        }
        Err(e) if e.code == "unsupported-connector-operation" => {
            (j.next("failed")?, None, i64::MAX)
        }
        Err(e) => return Err(e),
    };
    stage(&tx, store, progress, deadline)?;
    tx.commit()?;
    Ok(Some(answer))
}
fn prepare(c: &Connection, store: &Store, j: &Job) -> Result<(Progress, Option<ProviderJob>, i64)> {
    if j.installation != store.authority.state_identity() {
        return Ok((j.next("uncertain")?, None, i64::MAX));
    }
    if j.task
        && crate::tasks::effect_journal::installed(c)
            .ok_or_else(Error::storage)?
            .unique("provider_job", &j.id)?
            .is_none()
    {
        return Err(Error::storage());
    }
    let until = crate::tasks::effect_link_deadline(c, "provider_job", &j.id, crate::now())?;
    let (mut selected, _) = crate::connector_observations::authorized_job(c, &j.id, &j.connector)?;
    let route = &selected.route;
    let descriptor = store.connector(&j.connector)?;
    crate::connector_registry::require_operation(
        c,
        &j.connector,
        connect_connector_api::manifest::ConnectorOperation::MessageSend,
    )?;
    let grant = if descriptor.sms {
        let source = route.source.as_deref().unwrap_or_default();
        let decision =
            match crate::tasks::task_sms_decision(c, &j.id, &route.target, source, &j.cid)? {
                Some(decision) => decision,
                None => crate::sms_eligibility::eligible(c, &route.target, source, &j.cid)?,
            };
        match decision {
            Ok(value) => Some(value),
            Err(reason) => {
                let mut p = j.next("cancelled")?;
                p.denied = Some(reason.into());
                return Ok((p, None, i64::MAX));
            }
        }
    } else {
        None
    };
    let (context, task_origin) = crate::provider_chat_context::begin(
        c,
        &j.credential,
        route,
        &j.id,
        descriptor.conversational,
        store,
    )?;
    let policy = crate::provider_chat_context::authority_policy(store, c, &j.credential, route)?;
    let previous = if task_origin {
        None
    } else {
        let index = index(c).ok_or_else(Error::storage)?;
        let s = index.0.read().map_err(storage)?;
        s.routes
            .chats
            .get(&j.route)
            .and_then(|(_, owner, chat)| (*owner == policy).then(|| chat.clone()))
    };
    let token = uuid::Uuid::new_v4().to_string();
    let mut p = j.next("sending")?;
    let anchor = if context.is_some() {
        c.query_row(
            "SELECT COALESCE(MAX(sequence),0) FROM context_deliveries",
            [],
            |r| r.get(0),
        )
        .map_err(storage)?
    } else {
        0
    };
    let watermark = if let Some(value) = &context {
        serde_json::from_str::<serde_json::Value>(value).map_err(storage)?["watermark"]
            .as_u64()
            .unwrap_or(0)
    } else {
        0
    };
    p.claim = Some(Claim {
        at: p.at,
        anchor,
        watermark,
        runtime: store.runtime_epoch().to_owned(),
        token: token.clone(),
        previous: previous.clone(),
        context: context.clone(),
        policy,
        grant,
        task_origin,
        conversational: descriptor.conversational,
    });
    selected.context = context;
    selected.previous_chat_id = previous;
    selected.claim_token = Some(token);
    Ok((p, Some(selected), until))
}
pub(crate) fn recover(store: &Store) -> Result<usize> {
    let ids = {
        let Some(i) = index(&*store.connection()?) else {
            return Ok(0);
        };
        let state = i.0.read().map_err(storage)?;
        state.routes.sending.iter().cloned().collect::<Vec<_>>()
    };
    let mut count = 0;
    for id in ids {
        let guard = store
            .runtime_query_authority(crate::authority_admission::runtime::PROVIDER_JOB, &[&id])?;
        let mut c = store.connection_with_authority(&guard)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage)?;
        let tx = crate::artifacts::Transaction::new(store, tx);
        let j = job(&tx, &id)?.ok_or_else(Error::storage)?;
        store.require_runtime_conversations(&tx, &guard, std::slice::from_ref(&j.cid))?;
        if j.state != "sending" {
            continue;
        }
        let known_absent = !j.admitted && j.installation == store.authority.state_identity();
        stage(
            &tx,
            store,
            j.next(if known_absent {
                "cancelled"
            } else {
                "uncertain"
            })?,
            i64::MAX,
        )?;
        tx.commit()?;
        count += 1;
    }
    Ok(count)
}
pub(crate) fn finish(
    store: &Store,
    c: &Connection,
    j: &Job,
    job: &ProviderJob,
    state: &str,
    external: Option<&str>,
    body: Option<&str>,
) -> Result<()> {
    let claim = j.claim.as_ref().ok_or_else(Error::forbidden)?;
    if j.state != "sending"
        || job.route.id != j.route
        || job.claim_token.as_deref() != Some(claim.token.as_str())
        || claim.runtime != store.runtime_epoch()
        || (body.is_some() && state != "completed")
    {
        return Err(Error::new("conflict", "Mismatched provider completion"));
    }
    let mut p = j.next(state)?;
    p.external = external.map(str::to_owned);
    p.remember = state == "completed" && claim.conversational;
    if p.remember && external.is_none() {
        return Err(Error::new("invalid-request", "Missing provider chat ID"));
    }
    if body.is_some() {
        let (actual, _) = crate::connector_observations::authorized_job(c, &j.id, &j.connector)?;
        if actual.route != job.route || actual.body != job.body {
            return Err(Error::forbidden());
        }
    }
    settle(c, store, j, &job.route, p, body)
}
pub(crate) fn settle(
    c: &Connection,
    store: &Store,
    j: &Job,
    route: &crate::Route,
    mut p: Progress,
    body: Option<&str>,
) -> Result<()> {
    if j.connector == "telnyx" && p.state == "accepted" {
        if let Some(id) = &p.external {
            let retained = early::final_state(c, &j.route, id)?;
            for final_state in ["delivered", "failed"] {
                let (key, early) = if let Some((key, seen)) = &retained {
                    (key.clone(), seen == final_state)
                } else {
                    let key = crate::providers::sms_final_key(c, &j.route, id, final_state)?;
                    let seen: bool = c
                        .query_row(
                            "SELECT EXISTS(SELECT 1 FROM provider_events WHERE id=?1)",
                            [&key],
                            |r| r.get(0),
                        )
                        .map_err(storage)?;
                    (key, seen)
                };
                if early {
                    use connect_connector_api::lifecycle::{MessageState, Projection, State};
                    let receipt = crate::providers::sms_final_receipt(&j.id, id, &key, final_state);
                    let mut projection = match &p.observation {
                        Some(o) => serde_json::from_str(&o.projection).map_err(storage)?,
                        None => {
                            Projection::new(j.id.clone(), State::Message(MessageState::Accepted))
                                .map_err(storage)?
                        }
                    };
                    projection
                        .apply(receipt.observation.clone(), true)
                        .map_err(storage)?;
                    let latest = serde_json::to_string(&receipt).map_err(storage)?;
                    let (event, encoded) = p
                        .observation
                        .as_ref()
                        .map(|o| (o.event.clone(), o.encoded.clone()))
                        .unwrap_or((key, latest.clone()));
                    p.state = final_state.into();
                    p.observation = Some(Observation {
                        projection: serde_json::to_string(&projection).map_err(storage)?,
                        event,
                        encoded,
                        latest,
                        replied: false,
                        provenance: "provider_observation".into(),
                        rank: if final_state == "delivered" {
                            DeliveryState::Delivered
                        } else {
                            DeliveryState::Failed
                        },
                        sms_digest: None,
                    });
                    break;
                }
            }
        }
    }
    if let Some(body) = body {
        let actor = actor_from_connection(c, &route.credential_id)?;
        actor.require("send")?;
        p.replied = true;
        if crate::tasks::provider_task_reply(c, &actor, &j.id, body, store, Some(p.clone()))?
            .is_some()
        {
            return Ok(());
        }
        if j.task {
            return Err(Error::storage());
        }
        let mut draft = MessageDraft::text(
            MessageAudience::Participants(vec![j.sender.participant.clone()]),
            body,
        );
        draft.in_reply_to_msg = Some(j.message.clone());
        let op = Operation::Send {
            request_id: format!("provider_reply_{}", j.id),
            conversation_id: j.cid.clone(),
            message: draft,
        };
        store.stage_send(c, &actor, op, None, None, Some(p), None)?;
        return Ok(());
    }
    stage(c, store, p, i64::MAX)
}

pub(crate) fn delivery(
    store: &Store,
    selected: &Job,
    event_id: &str,
    digest: &str,
    external: &str,
    state: &str,
    pair: Option<(&str, &str)>,
) -> Result<bool> {
    if event_id.is_empty() || event_id.len() > 256 || digest.len() > 128 {
        return Err(Error::new("invalid-request", "Invalid event ID or digest"));
    }
    let guard = store.runtime_query_authority(
        crate::authority_admission::runtime::PROVIDER_JOB,
        &[&selected.id],
    )?;
    let mut c = store.connection_with_authority(&guard)?;
    let tx = c
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(storage)?;
    let tx = crate::artifacts::Transaction::new(store, tx);
    let j = job(&tx, &selected.id)?.ok_or_else(Error::storage)?;
    store.require_runtime_conversations(&tx, &guard, std::slice::from_ref(&j.cid))?;
    let route = crate::providers::route(&tx, &j.route)?;
    if j.external.as_deref() != Some(external)
        || j.connector != "telnyx"
        || pair.is_some_and(|(source, target)| {
            route.source.as_deref() != Some(source) || route.target != target
        })
    {
        return Err(Error::forbidden());
    }
    crate::connector_observations::authorized_job(&tx, &j.id, "telnyx")?;
    if early::prior(&tx, &j, event_id, digest, external, state)? {
        return Ok(false);
    }
    let i = index(&tx).ok_or_else(Error::storage)?;
    if let Some((id, old)) = i.0.read().map_err(storage)?.routes.sms_events.get(event_id) {
        return if id == &j.id && old == digest {
            Ok(false)
        } else {
            Err(conflict())
        };
    }
    if matches!(
        (j.state.as_str(), state),
        ("delivered", "failed") | ("failed", "delivered")
    ) {
        return Err(conflict());
    }
    let receipt = crate::providers::sms_final_receipt(&j.id, external, event_id, state);
    let applied = store.apply_receipt_with_digest(&tx, "telnyx", &receipt, Some(digest.into()))?;
    tx.commit()?;
    Ok(applied != connect_connector_api::lifecycle::Apply::Duplicate)
}
