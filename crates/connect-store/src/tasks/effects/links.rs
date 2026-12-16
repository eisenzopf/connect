//! Correlate the accepted local operation with provider-owned durable jobs.
use crate::Store;
use connect_protocol::{tasks::EffectState, Error, Operation, Outcome, Result};
use rusqlite::{params, Connection};

pub(super) fn register(
    c: &Connection,
    effect: &str,
    operation: &Operation,
    outcome: &Outcome,
) -> Result<()> {
    if super::journal::installed(c).is_some() {
        return Ok(());
    }
    let (kind, id) = match outcome {
        Outcome::Accepted { message_id, .. } => ("message", message_id.as_str()),
        Outcome::Call(call) => (
            if matches!(operation, Operation::CallEnd { .. }) {
                "call_end"
            } else {
                "call"
            },
            call.id.as_str(),
        ),
        Outcome::SipLeg(leg) => (
            if matches!(operation, Operation::SipEnd { .. }) {
                "sip_end"
            } else {
                "sip_leg"
            },
            leg.id.as_str(),
        ),
        Outcome::Session(session) => ("session", session.id.as_str()),
        _ => return Ok(()),
    };
    link(c, effect, kind, id)?;
    let end = match kind {
        "call_end" => Some(crate::media_end::Kind::Call),
        "sip_end" => Some(crate::media_end::Kind::Sip),
        _ => None,
    };
    if let Some(end) = end {
        let fulfilled = match outcome {
            Outcome::Call(v) => matches!(v.state.as_str(), "ended" | "cancelled"),
            Outcome::SipLeg(v) => matches!(v.state.as_str(), "ended" | "cancelled"),
            _ => false,
        };
        crate::media_end::protect(
            c,
            end,
            id,
            operation.request_id().ok_or_else(Error::storage)?,
            effect,
            fulfilled,
        )?;
    }
    if kind == "message" {
        let mut statement = c
            .prepare("SELECT id FROM provider_jobs WHERE message_id=?1")
            .map_err(|_| Error::storage())?;
        let ids = statement
            .query_map([id], |r| r.get::<_, String>(0))
            .map_err(|_| Error::storage())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|_| Error::storage())?;
        for id in ids {
            link(c, effect, "provider_job", &id)?;
        }
    }
    Ok(())
}
fn link(c: &Connection, effect: &str, kind: &str, id: &str) -> Result<()> {
    c.execute(
        "INSERT INTO task_effect_links(effect_id,kind,resource_id) VALUES(?1,?2,?3)",
        params![effect, kind, id],
    )
    .map_err(|_| Error::storage())?;
    Ok(())
}
/// Capture the exact job identities selected by the original Send. Missing
/// jobs or crossed resources cannot turn pending work into success on replay.
fn observations(
    c: &Connection,
    saved: &super::rows::StoredEffect,
    store: &Store,
) -> Result<Vec<(String, String, String)>> {
    let Some(Outcome::Accepted { message_id, .. }) = saved.effect.outcome.as_deref() else {
        return Ok(Vec::new());
    };
    let mut rows = match store.message_jobs(c, message_id)? {
        Some(rows) => rows,
        None => {
            let mut statement = c
                .prepare(
                    "SELECT j.id,j.state,r.connector FROM provider_jobs j
                JOIN connector_routes r ON r.id=j.route_id WHERE j.message_id=?1 ORDER BY j.id",
                )
                .map_err(|_| Error::storage())?;
            let jobs = statement
                .query_map([message_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                .map_err(|_| Error::storage())?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|_| Error::storage())?;
            jobs
        }
    };
    rows.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    let expected = if let Some(index) = super::journal::installed(c) {
        index.jobs(&saved.effect.id)?
    } else {
        let mut statement=c.prepare("SELECT resource_id FROM task_effect_links WHERE effect_id=?1 AND kind='provider_job' ORDER BY resource_id")
            .map_err(|_|Error::storage())?;
        let jobs = statement
            .query_map([&saved.effect.id], |r| r.get(0))
            .map_err(|_| Error::storage())?
            .collect::<rusqlite::Result<Vec<String>>>()
            .map_err(|_| Error::storage())?;
        Some(jobs)
    };
    if expected.is_some_and(|ids| ids.iter().ne(rows.iter().map(|r| &r.0))) {
        return Err(Error::storage());
    }
    Ok(rows)
}
pub(super) fn state(
    c: &Connection,
    saved: &mut super::rows::StoredEffect,
    store: &Store,
) -> Result<EffectState> {
    let jobs = observations(c, saved, store)?;
    saved.job_ids = jobs.iter().map(|job| job.0.clone()).collect();
    if !jobs.is_empty() {
        if jobs
            .iter()
            .any(|(_, s, _)| matches!(s.as_str(), "uncertain" | "sending"))
        {
            return Ok(EffectState::Uncertain);
        }
        if jobs.iter().any(|(_, s, _)| {
            matches!(
                s.as_str(),
                "failed" | "cancelled" | "blocked" | "unsupported"
            )
        }) {
            return Ok(EffectState::Failed);
        }
        let complete = jobs.iter().all(|(_, s, connector)| {
            s == "delivered"
                || (s == "completed"
                    && store
                        .connector(connector)
                        .is_ok_and(|descriptor| descriptor.conversational))
                || (s == "accepted"
                    && store
                        .connector(connector)
                        .is_ok_and(|descriptor| !descriptor.sms))
        });
        return Ok(if complete {
            EffectState::Succeeded
        } else {
            EffectState::Dispatched
        });
    }
    // Read the resource named by the accepted outcome. Missing provider
    // evidence must not promote a dispatched effect to a local success.
    let (kind, id) = match saved.effect.outcome.as_deref() {
        Some(Outcome::Call(v)) => (
            if matches!(saved.operation, Operation::CallEnd { .. }) {
                "call_end"
            } else {
                "call"
            },
            &v.id,
        ),
        Some(Outcome::SipLeg(v)) => (
            if matches!(saved.operation, Operation::SipEnd { .. }) {
                "sip_end"
            } else {
                "sip_leg"
            },
            &v.id,
        ),
        _ => return Ok(EffectState::Succeeded),
    };
    if matches!(kind, "call_end" | "sip_end") {
        if super::journal::installed(c).is_some() {
            let state:Option<String>=c.query_row("SELECT state FROM media_end_intents WHERE kind=?1 AND resource_id=?2 AND wire_request_id=?3",
                params![kind,id,saved.wire_request_id],|r|r.get(0)).optional().map_err(|_|Error::storage())?;
            match state.as_deref() {
                Some("blocked" | "superseded") => return Ok(EffectState::Failed),
                Some("fulfilled") => return Ok(EffectState::Succeeded),
                Some("pending" | "claimed" | "dispatching") => (),
                _ => {
                    let done = match saved.effect.outcome.as_deref() {
                        Some(Outcome::Call(v)) => matches!(v.state.as_str(), "ended" | "cancelled"),
                        Some(Outcome::SipLeg(v)) => {
                            matches!(v.state.as_str(), "ended" | "cancelled")
                        }
                        _ => false,
                    };
                    return Ok(if done {
                        EffectState::Succeeded
                    } else {
                        EffectState::Uncertain
                    });
                }
            }
        } else if let Some(state) = crate::media_end::observation(c, &saved.effect.id)? {
            return Ok(state);
        }
        let sql = if kind == "call_end" {
            "SELECT state FROM voice_calls WHERE id=?1"
        } else {
            "SELECT state FROM sip_legs WHERE id=?1"
        };
        let state: String = c
            .query_row(sql, [id], |r| r.get(0))
            .map_err(|_| Error::storage())?;
        return Ok(match state.as_str() {
            "ended" | "cancelled" => EffectState::Succeeded,
            "failed" | "forbidden" => EffectState::Failed,
            "uncertain" => EffectState::Uncertain,
            _ => EffectState::Dispatched,
        });
    }
    if kind == "call" {
        let (state, provider): (String, Option<String>) = c
            .query_row(
                "SELECT state,provider_id FROM voice_calls WHERE id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(|_| Error::storage())?;
        return Ok(if provider.is_some() {
            EffectState::Succeeded
        } else if matches!(
            state.as_str(),
            "failed" | "cancelled" | "ended" | "forbidden"
        ) {
            EffectState::Failed
        } else if state == "uncertain" {
            EffectState::Uncertain
        } else {
            EffectState::Dispatched
        });
    }
    let (state, connection): (String, Option<String>) = c
        .query_row(
            "SELECT state,connection_id FROM sip_legs WHERE id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(|_| Error::storage())?;
    Ok(if connection.is_some() {
        EffectState::Succeeded
    } else if matches!(state.as_str(), "failed" | "cancelled" | "ended") {
        EffectState::Failed
    } else if state == "uncertain" {
        EffectState::Uncertain
    } else {
        EffectState::Dispatched
    })
}
use rusqlite::OptionalExtension;
