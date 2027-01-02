//! Native preparation, allocation and media start each require a committed
//! original attempt. Never hold the Session shard or target lease map here.
use super::ServiceReplacer;
use crate::canonical_media::owner_move::NativeMove;
use connect_durable::movement_ledger::{Setup, Ticket};
use connect_protocol::{Error, Result};

impl ServiceReplacer {
    pub(crate) async fn begin_native_setup(
        &self,
        plan: &NativeMove,
        record_id: &str,
        setup: Setup,
    ) -> Result<Ticket> {
        let revision = plan.setup_revision(record_id)?;
        let guard = plan.intent_guard(None);
        let record = record_id.to_owned();
        let sink = &self.carriers.sink;
        let done = sink
            .durable()
            .write(move |tx| {
                let ticket = tx.begin_setup(&record, revision, setup)?;
                tx.guard_setup_commit(&ticket, guard)?;
                Ok(ticket)
            })
            .await
            .map_err(setup_error)?;
        Ok(sink.charge(done))
    }

    pub(crate) async fn confirm_native_setup(&self, ticket: Ticket) -> Result<()> {
        let sink = &self.carriers.sink;
        let done = sink
            .durable()
            .write(move |tx| tx.confirm_setup(ticket))
            .await
            .map_err(setup_error)?;
        Ok(sink.charge(done))
    }

    /// The preparation ended before it asked Core for anything.
    pub(crate) fn abandon_native_setup(&self, ticket: Ticket) -> Result<()> {
        let sink = &self.carriers.sink;
        let done = self
            .carriers
            .runtime
            .block_on(
                sink.durable()
                    .write(move |tx| tx.record_unstarted_setup(ticket)),
            )
            .map_err(setup_error)?;
        sink.charge(done);
        Ok(())
    }

    /// Only the exact Core preparation can prove the candidate was
    /// discarded before publication. Losing a route alone is insufficient.
    pub(crate) async fn cancel_native_start(
        &self,
        plan: &NativeMove,
        ticket: Ticket,
    ) -> Result<()> {
        let handle = plan.prepared.get().ok_or_else(Error::forbidden)?;
        let record = handle.intent().operation_id.clone();
        let revision = plan.setup_revision(&record)?;
        if !plan.native_setup() || !handle.cancel() {
            return Err(Error::forbidden());
        }
        let sink = &self.carriers.sink;
        let done = sink
            .durable()
            .write(move |tx| tx.record_cancelled_start(ticket, &record, revision))
            .await
            .map_err(setup_error)?;
        Ok(sink.charge(done))
    }

    // Allocation and Core reservation already run on blocking workers.
    pub(crate) fn reserve_native_setup(
        &self,
        plan: &NativeMove,
        record_id: &str,
        setup: Setup,
    ) -> Result<Ticket> {
        self.carriers
            .runtime
            .block_on(self.begin_native_setup(plan, record_id, setup))
    }
    pub(crate) fn record_native_setup(&self, ticket: Ticket) -> Result<()> {
        self.carriers
            .runtime
            .block_on(self.confirm_native_setup(ticket))
    }
}

fn setup_error(e: connect_durable::Error) -> Error {
    match e {
        connect_durable::Error::Forbidden(_) => Error::forbidden(),
        connect_durable::Error::Conflict(_) => Error::new("conflict", "Replacement setup changed"),
        _ => Error::new("unavailable", "Replacement setup is unconfirmed"),
    }
}
