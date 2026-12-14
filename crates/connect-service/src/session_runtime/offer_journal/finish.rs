//! A retained handle outlives a failed transaction. The writer owns the
//! journal guard until the whole group commits or rolls back.
use super::{durable, terminal, Arc, JournalWriter, Open};

impl Open {
    pub(crate) fn op(&self) -> durable::OpKey {
        self.handle.op()
    }

    pub(super) async fn finish(
        &self,
        writer: &Arc<durable::Durable>,
        journal: Arc<dyn JournalWriter>,
        outcome: durable::Outcome<'static>,
    ) -> durable::Result<durable::Done<durable::OperationRecord>> {
        if !self.writer.ptr_eq(&Arc::downgrade(writer)) {
            return Err(durable::Error::Conflict("foreign offer writer"));
        }
        let mut guard = journal.unit(0).map_err(|_| durable::Error::Storage)?;
        let id = writer.ids().encode(self.op());
        let open = self.clone();
        let done = writer
            .write_retained(move |tx| {
                let record = tx.finish_kept(&open.handle, outcome)?;
                let event = terminal(&record, &id, &open.request.identity)?;
                journal.append_in(tx, &[event])?;
                if let Some(unit) = guard.as_mut() {
                    unit.appended(1);
                }
                Ok((record, guard))
            })
            .await?;
        self.committed
            .set(done.value.0.clone())
            .map_err(|_| durable::Error::Conflict("offer already committed"))?;
        Ok(durable::Done {
            value: done.value.0,
            cost: done.cost,
            group: done.group,
        })
    }
}
