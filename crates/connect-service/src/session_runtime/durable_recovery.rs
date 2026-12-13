//! Start-up recovery of connect-durable: close out what an earlier process
//! left unfinished. The service's one `Durable` is opened in
//! `session_runtime::durable_open`; this runs once on it before the assistant owner
//! path admits work.
//!
//! Recovery is the one start-up read of durable state (boundary exception 1):
//! the unfinished operations and effects go to the runtime's pure
//! `recovery::recover`, and each decision is applied as a conditional write.
//! Nothing is resubmitted.
use connect_durable as durable;
use connect_session_runtime::recovery::{
    self, EffectClose, EffectPhase, OperationClose, OperationPhase, Reach,
};
use connect_session_runtime::OriginalId;

/// What start-up recovery closed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Recovered {
    pub(crate) interrupted: u64,
    pub(crate) expired: u64,
    pub(crate) unknown: u64,
    pub(crate) effects_unknown: u64,
}

/// Close out every unfinished operation and effect of an earlier owner
/// epoch, in one transaction.
pub(crate) async fn recover(handle: &durable::Durable) -> durable::Result<Recovered> {
    let epoch = handle.owner_epoch();
    let now = u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap_or(0);
    Ok(handle
        .write(move |tx| close_out(tx, epoch, now))
        .await?
        .value)
}

fn close_out(tx: &mut durable::Tx<'_>, epoch: u64, now: u64) -> durable::Result<Recovered> {
    let operations = tx.reads().unfinished_operations()?;
    let effects = tx.reads().unfinished_effects()?;
    let ops: Vec<recovery::OperationRecord> = operations
        .iter()
        .filter_map(|o| {
            Some(recovery::OperationRecord {
                record: o.op.get().to_string().into(),
                original: OriginalId::new(String::from_utf8(o.operation_id.clone()).ok()?).ok()?,
                revision: o.revision,
                phase: match o.state {
                    durable::OperationState::Accepted => OperationPhase::Accepted,
                    durable::OperationState::Committing => OperationPhase::Committing,
                    durable::OperationState::Unknown => OperationPhase::Unknown,
                    _ => return None,
                },
                epoch: o.owner_epoch.to_string().into(),
                expires_at: o.expires_at.and_then(|at| u64::try_from(at).ok()),
                reservation: None,
            })
        })
        .collect();
    let efs: Vec<recovery::EffectRecord> = effects
        .iter()
        .filter_map(|e| {
            Some(recovery::EffectRecord {
                effect: e.effect.get().to_string().into(),
                attempt: e.effect.get().to_string().into(),
                record: e.op.get().to_string().into(),
                reach: Reach::External,
                phase: match e.state {
                    durable::EffectState::Submitting => EffectPhase::Submitting,
                    durable::EffectState::Unknown => EffectPhase::Unknown,
                    _ => return None,
                },
                epoch: e.owner_epoch.to_string().into(),
            })
        })
        .collect();
    let current = epoch.to_string();
    let plan = recovery::recover(&recovery::RecoveryInput {
        current_epoch: &current,
        now,
        operations: &ops,
        effects: &efs,
    })
    .map_err(|_| durable::Error::Invalid("recovery input"))?;
    let mut done = Recovered::default();
    for decision in plan.effects {
        if decision.to != EffectClose::Unknown {
            // A submitting attempt is committed only just before its send, so
            // every dead one is unknown; nothing else is expected here.
            continue;
        }
        let Some(row) = effects
            .iter()
            .find(|e| e.effect.get().to_string() == *decision.effect)
        else {
            continue;
        };
        if row.state == durable::EffectState::Submitting {
            tx.close_effect_unknown(row.effect, row.owner_epoch)?;
            done.effects_unknown += 1;
        }
    }
    for decision in plan.operations {
        let Some(row) = operations
            .iter()
            .find(|o| o.op.get().to_string() == *decision.record)
        else {
            continue;
        };
        let (from, close) = match (decision.from, decision.to) {
            (OperationPhase::Accepted, OperationClose::Interrupted) => {
                done.interrupted += 1;
                (
                    durable::OperationState::Accepted,
                    durable::Close::Interrupted,
                )
            }
            (OperationPhase::Accepted, OperationClose::Expired) => {
                done.expired += 1;
                (durable::OperationState::Accepted, durable::Close::Expired)
            }
            (OperationPhase::Committing, OperationClose::Unknown) => {
                done.unknown += 1;
                (durable::OperationState::Committing, durable::Close::Unknown)
            }
            // Already Unknown (or a phase durable does not store): leave it.
            _ => continue,
        };
        tx.close_operation(row.op, from, decision.from_revision, close)?;
    }
    Ok(done)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session_runtime::assistant_durable::{Accepted, AssistantDurable, Stored, TENANT};
    use connect_session_runtime::assistant::{
        Destination, EffectRef, Key, PROVIDER, SESSION_COMMAND,
    };

    fn key(op: &str) -> Key {
        Key {
            tenant: TENANT.into(),
            owner: "idn_owner".into(),
            operation: op.into(),
        }
    }
    fn destination() -> Destination {
        Destination {
            conversation: "cnv".into(),
            session: "ses".into(),
            connection: "con".into(),
            generation: 1,
        }
    }
    /// Each open is its own process: a distinct owner epoch.
    fn open(path: &std::path::Path, epoch: u64) -> durable::Durable {
        durable::Durable::open(
            path,
            crate::session_runtime::durable_open::test_config(epoch),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn a_restart_closes_unfinished_work_and_never_resubmits_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.sqlite3");
        let first = open(&path, 1);
        assert_eq!(recover(&first).await.unwrap(), Recovered::default());
        // One operation with a creation in flight, one accepted only, one
        // accepted past its deadline.
        let accept = |op: &'static str, expires: Option<u64>| {
            let first = &first;
            async move {
                first
                    .accept(&key(op), SESSION_COMMAND, "c", &destination(), expires)
                    .await
                    .unwrap()
            }
        };
        let Accepted::New(op) = accept("inflight", None).await else {
            panic!()
        };
        let create = EffectRef {
            id: "create_actx_1".into(),
            provider: PROVIDER,
            idempotency_key: "create_actx_1".into(),
        };
        let (_op, begun) = first.begin_effect(op, &create).await;
        begun.unwrap();
        accept("accepted", None).await;
        accept("late", Some(1)).await;
        first.close();
        let second = open(&path, 2);
        assert_eq!(
            recover(&second).await.unwrap(),
            Recovered {
                interrupted: 1,
                expired: 1,
                unknown: 1,
                effects_unknown: 1
            }
        );
        let state = |s: Option<Stored>| {
            let s = s.unwrap();
            (s.state, s.code)
        };
        assert_eq!(
            state(second.stored(&key("inflight")).await.unwrap()),
            (durable::OperationState::Unknown, None)
        );
        assert_eq!(
            state(second.stored(&key("accepted")).await.unwrap()),
            (
                durable::OperationState::Failed,
                Some(durable::FailureCode::Interrupted)
            )
        );
        assert_eq!(
            state(second.stored(&key("late")).await.unwrap()),
            (
                durable::OperationState::Failed,
                Some(durable::FailureCode::Expired)
            )
        );
        // Counter: the unknown creation cannot be submitted again.
        let Accepted::Replay(_) = second
            .accept(&key("inflight"), SESSION_COMMAND, "c", &destination(), None)
            .await
            .unwrap()
        else {
            panic!("an unknown operation answers with its record")
        };
        // Counter: work of the current process is never closed.
        let Accepted::New(_live) = second
            .accept(&key("live"), SESSION_COMMAND, "c", &destination(), None)
            .await
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(recover(&second).await.unwrap(), Recovered::default());
        second.close();
        // A later start-up closes the one left open by the second process.
        let third = open(&path, 3);
        assert_eq!(
            recover(&third).await.unwrap(),
            Recovered {
                interrupted: 1,
                ..Recovered::default()
            }
        );
    }
}
