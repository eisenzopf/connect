//! A prior writer's registrations cannot be live in this process. Release
//! the exact old name and generation, never the current attachment. Each
//! commit has its own lifetime hold, so a crash between releases leaves a
//! smaller set for the next startup.
use super::{durable, Arc, JournalWriter};
use connect_durable::device_ledger::Retirement;
use connect_store::OfferAudience;

pub(super) async fn retire(
    writer: &durable::Durable,
    journal: Arc<dyn JournalWriter>,
) -> durable::Result<durable::Cost> {
    let mut cost = durable::Cost::default();
    let mut after = None;
    loop {
        let page = writer.prior_device_lifetimes(after).await?;
        cost = cost + page.cost;
        let Some(last) = page.value.last() else {
            return Ok(cost);
        };
        after = Some(last.record().op);
        // Queue a bounded page in key order so the worker can group commits.
        // Preserve the first refusal and join every job already enqueued.
        let mut jobs = Vec::with_capacity(page.value.len());
        let mut result = Ok(());
        for prior in page.value {
            let journal = journal.clone();
            let submit = async move {
                let unit = journal.unit().map_err(|_| durable::Error::Storage)?;
                let entries = OfferAudience::recovered_connection_events(writer.ids(), &prior)
                    .map_err(|_| durable::Error::Invalid("lost registration scope"))?;
                writer
                    .queue_write(move |tx| {
                        if prior.stage(tx, entries.len())? == Retirement::Append {
                            journal.append_in(tx, &entries)?;
                        }
                        Ok(unit)
                    })
                    .await
            };
            match submit.await {
                Ok(job) => jobs.push(job),
                Err(e) => {
                    result = Err(e);
                    break;
                }
            }
        }
        for job in jobs {
            match job.wait().await {
                Ok(done) => cost = cost + done.cost,
                Err(e) if result.is_ok() => result = Err(e),
                Err(_) => (),
            }
        }
        result?;
    }
}
