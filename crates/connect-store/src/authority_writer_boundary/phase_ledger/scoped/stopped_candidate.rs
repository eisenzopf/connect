//! Exact historical compensation for a replacement that never became public.
use super::*;

pub(crate) struct Compensation {
    pub(crate) id: String,
    pub(crate) original: String,
    pub(crate) provider: String,
    pub(crate) mark_unknown: bool,
}

pub(crate) struct StoppedCandidate<'a> {
    pub(crate) key: Key,
    pub(crate) effects: &'a [Compensation],
    pub(crate) recorded_at: i64,
    pub(crate) phase: Phase,
}

#[derive(Clone, Copy)]
pub(crate) enum Phase {
    Allocation,
    Start,
}

impl Phase {
    pub(crate) fn outcome(self, cancelled: bool) -> (&'static str, Option<String>) {
        let code = match self {
            Self::Allocation => "allocation-stopped",
            Self::Start => "native-target-stopped",
        };
        if cancelled {
            ("cancelled", None)
        } else {
            (
                "failed",
                Some(serde_json::json!({"code":code,"source":"native-replacement"}).to_string()),
            )
        }
    }
}

pub(in super::super) fn capture(
    store: &Store,
    c: &Connection,
    proof: &Arc<AuthorityGuardSet>,
    change: StoppedCandidate<'_>,
) -> Result<(Key, Capture)> {
    let StoppedCandidate {
        key,
        effects,
        recorded_at,
        phase,
    } = change;
    let operation = row_snapshot(c, Table::Operations, &[Value::Text(key.record.clone())])?
        .ok_or_else(Error::forbidden)?;
    let conversation = text(&operation, "conversation_id")?;
    if key.runtime != store.runtime_epoch()
        || !store.authority_covers(
            proof,
            &[
                AuthorityScope::conversation(conversation, crate::AuthorityMode::Read)?,
                AuthorityScope::record(&key.record, crate::AuthorityMode::Write)?,
            ],
        )
        || text(&operation, "command_type")? != "connection.replace"
        || !matches!(text(&operation, "state")?, "preparing" | "unknown")
    {
        return Err(Error::forbidden());
    }
    let mut rows = Vec::new();
    for effect in effects {
        let original = row_snapshot(c, Table::Effects, &[Value::Text(effect.original.clone())])?
            .ok_or_else(Error::forbidden)?;
        if text(&original, "operation_record_id")? != key.record
            || text(&original, "provider")? != effect.provider
        {
            return Err(Error::forbidden());
        }
        if effect.mark_unknown && text(&original, "state")? == "submitting" {
            let mut unknown = original.clone();
            unknown.set("state", Value::Text("unknown".into()))?;
            rows.push(Transition::new(c, Some(&original), Some(&unknown))?);
        }
        let compensation = Row::new(
            Table::Effects,
            vec![
                Value::Text(effect.id.clone()),
                Value::Text(key.record.clone()),
                Value::Text(effect.provider.clone()),
                Value::Text(effect.id.clone()),
                Value::Text("none".into()),
                Value::Text("confirmed".into()),
                Value::Integer(1),
                Value::Null,
                Value::Null,
                Value::Integer(1),
                Value::Text(effect.original.clone()),
            ],
        )?;
        rows.push(Transition::new(c, None, Some(&compensation))?);
    }
    let mut stopped = operation.clone();
    let (state, problem) = phase.outcome(integer(&operation, "cancel_requested")? != 0);
    stopped.set("state", Value::Text(state.into()))?;
    stopped.set("problem_json", problem.map_or(Value::Null, Value::Text))?;
    let mut invalidated = stopped.clone();
    for column in ["lease_owner", "lease_expires_at", "worker_runtime"] {
        invalidated.set(column, Value::Null)?;
    }
    invalidated.set(
        "worker_generation",
        Value::Integer((integer(&stopped, "worker_generation")? + 1).min(9_007_199_254_740_991)),
    )?;
    let revision = integer(&invalidated, "revision")?;
    if revision >= 9_007_199_254_740_990 {
        return Err(Error::forbidden());
    }
    let mut published = invalidated.clone();
    published.set("revision", Value::Integer(revision + 1))?;
    published.set("updated_at", Value::Integer(recorded_at))?;
    rows.extend([
        Transition::new(c, Some(&operation), Some(&stopped))?,
        Transition::new(c, Some(&stopped), Some(&invalidated))?,
        Transition::new(c, Some(&invalidated), Some(&published))?,
    ]);
    Ok((key, Capture { rows, until: None }))
}
