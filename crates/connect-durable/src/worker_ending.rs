//! During the journal transition, a Session end also retires the Store
//! projections still consumed by other commands. Its scoped Store guard
//! must enclose BEGIN, the exact terminal operation and journal, COMMIT
//! and publication. No other queued job inherits this connection or guard.
use super::*;
use crate::{Accepted, ControlPublication, ControlSignal, Outcome, Settlement};
use std::sync::Weak;

type Run<'a> = Box<dyn FnOnce(&Connection) + 'a>;
struct Projection<P> {
    enter: fn(&P, &Weak<Durable>, Run<'_>) -> Result<()>,
    apply: fn(&P, &Connection, &Accepted) -> Result<Vec<u8>>,
}

impl TransitionJournal {
    /// Install the Store's typed terminal projection along with its journal.
    /// The Store checks the bound writer, original attempt and exact SQL
    /// unit. The service never receives a connection or supplies SQL.
    pub fn with_session_end<P: Send + Sync + 'static>(
        mut self,
        enter: fn(&P, &Weak<Durable>, Run<'_>) -> Result<()>,
        apply: fn(&P, &Connection, &Accepted) -> Result<Vec<u8>>,
    ) -> Self {
        self.ending = Some(Arc::new(Projection { enter, apply }));
        self
    }
}

impl Durable {
    /// Only an already issued original signal can reach this write. A lost
    /// reply is resolved by reading the committed operation, never by
    /// initiating another teardown. This connection is metered by the Store.
    pub async fn finish_session_end<P, E>(
        self: &Arc<Self>,
        handle: Arc<Accepted>,
        signal: &ControlSignal,
        projection: Arc<P>,
        event: impl FnOnce(&OperationRecord) -> Result<E> + Send + 'static,
    ) -> Result<(OperationRecord, ControlPublication)>
    where
        P: Send + Sync + 'static,
        E: 'static,
    {
        if handle.writer != self.writer {
            return Err(Error::Conflict("foreign Session end writer"));
        }
        let effect = signal.end_effect(&handle)?;
        let writer = Arc::downgrade(self);
        self.other(move |state| {
            let binding = state
                .transition
                .as_ref()
                .and_then(|j| j.ending.as_ref())
                .and_then(|p| p.downcast_ref::<Projection<P>>())
                .ok_or(Error::Invalid("unregistered Session end writer"))?;
            let (enter, apply) = (binding.enter, binding.apply);
            let plan = projection.clone();
            let (job, mut done) = write_run(move |tx| {
                if handle.control().is_none_or(|a| !a.dispatched()) {
                    return Err(Error::Conflict("Session end already closed"));
                }
                tx.settle_effect(effect, Settlement::Confirmed, None)?;
                let outcome = apply(&plan, tx.sql, &handle)?;
                let row = tx.finish_kept(&handle, Outcome::Succeeded(Some(&outcome)))?;
                let proof = tx.control_publication(&handle, &row)?;
                tx.append_transition_journal(&[event(&row)?])?;
                Ok((row, proof))
            });
            enter(
                &projection,
                &writer,
                Box::new(|db| {
                    state.run_group(vec![job], Some(db));
                }),
            )?;
            // The inner callback can only run synchronously. Do not expose
            // success until the Store releases its own post-commit guards.
            Ok(done.try_recv().map_err(|_| Error::Storage)??.value)
        })
        .await
    }
}
