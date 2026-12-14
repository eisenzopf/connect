//! The job's private receipt carries the result. A wakeup only tells the
//! original worker to look. The writer publishes after the group commit,
//! never when a statement returns or a savepoint is released.
use super::{oneshot, write_to, Arc, Done, Durable, Error, Job, Result, Tx};
use std::sync::Mutex;

impl Durable {
    /// For an owner retaining its in-flight future across a request's
    /// cancellation. Losing the wakeup cannot discard an accepted handle or
    /// cause another write. A rollback still returns its actual error.
    pub async fn write_retained<R, F>(&self, body: F) -> Result<Done<R>>
    where
        F: for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        self.write_receipt(body, |wake| {
            let _ = wake.send(());
        })
        .await
    }

    async fn write_receipt<R, F>(
        &self,
        body: F,
        notify: impl FnOnce(oneshot::Sender<()>) + Send + 'static,
    ) -> Result<Done<R>>
    where
        F: for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        let receipt = Arc::new(Mutex::new(None));
        let issued = receipt.clone();
        let (wake, ready) = oneshot::channel();
        let run = write_to(body, move |answer| {
            *issued.lock().unwrap_or_else(|e| e.into_inner()) = Some(answer);
            notify(wake);
        });
        self.sender()?
            .send(Job::Write { run, solo: false })
            .await
            .map_err(|_| Error::Closed)?;
        // Also wakes on sender loss. With no post-commit receipt there is
        // no authority to issue an effect, even if the closure executed.
        let _ = ready.await;
        let result = receipt.lock().unwrap_or_else(|e| e.into_inner()).take();
        result.unwrap_or(Err(Error::Closed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn lost_wakeup_delivers_only_committed_work_and_preserves_the_meter() {
        let file = std::env::temp_dir().join(format!(
            "connect-receipt-{}-{}.sqlite",
            std::process::id(),
            crate::check::now_ms()
        ));
        let db = Durable::open(
            &file,
            crate::Config {
                installation_id: [1; 16],
                id_secret: [2; 32],
                meter: true,
                ..Default::default()
            },
        )
        .unwrap();
        let failed = db
            .write_receipt(
                |tx| {
                    tx.provision_tenant("rolled-back")?;
                    Err::<(), _>(Error::Storage)
                },
                drop,
            )
            .await;
        assert!(matches!(failed, Err(Error::Storage)));
        assert!(db
            .read(|r| r.tenant_by_id("rolled-back"))
            .await
            .unwrap()
            .value
            .is_none());
        let done = db
            .write_receipt(|tx| tx.provision_tenant("committed"), drop)
            .await
            .unwrap();
        assert_eq!(done.group, 1);
        assert!(done.cost.data_statements() > 0);
        assert_eq!(
            db.read(|r| r.tenant_by_id("committed"))
                .await
                .unwrap()
                .value,
            Some(done.value)
        );
        db.close();
        let _ = std::fs::remove_file(file);
    }
}
