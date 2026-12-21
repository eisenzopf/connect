//! The one worker owns each phase through publication or teardown.
//! A prepared leg cannot settle on a Session outcome alone.
use super::*;
use crate::canonical_media::owner_telephone::{line::Line, Outcome};
use connect_media::replace::telephone::Progress;
use std::future::Future;

/// Both futures belong to the original admitted worker. An unresponsive
/// OLD adapter must neither block the successor nor escape the worker join.
async fn drive_route(route: impl Future<Output = ()>, cleanup: impl Future<Output = ()>) {
    tokio::join!(biased; route, cleanup);
}

impl Call {
    pub(crate) fn launch(self) {
        if let Ok(runtime) = self.destination.current() {
            // A rejected submission drops this same call and its leases.
            if let Err(error) = runtime.spawn_native_control(Box::new(self).run()) {
                tracing::warn!(code=%error.code,"Telephone replacement worker refused");
            }
        }
    }

    async fn run(mut self: Box<Self>) {
        // The idle route holds neither the nested Core futures nor the
        // private call's storage for the rest of a long conversation.
        let transition = Box::pin(self.proceed()).await;
        match transition {
            Ok((line, cleanup)) => {
                // Release the old owners and private resources. The active
                // route owns no pending submission, private lease or timer.
                drop(self);
                drive_route(line.watch(), cleanup).await;
            }
            Err(_) if self.joined => {}
            Err(_) => {
                let _ = self
                    .owner
                    .owner
                    .prepare_refused(self.stamp.slot, &self.stamp.original);
                Box::pin((*self).close()).await;
            }
        }
    }

    async fn proceed(
        &mut self,
    ) -> Result<(Arc<Line>, impl Future<Output = ()> + Send + 'static + use<>)> {
        self.allocate()?;
        self.submit().await?;
        let ready = self.prepare().await?;
        // Core may retire the old port inside the SIP cut. Hold only its
        // Session detach until this exact attempt has returned to the
        // owner. Physical closure, revocation and the final live checks
        // still run immediately, including before any external attempt.
        let projection = self
            .destination
            .pair
            .source
            .physical_retirement
            .before_projection()
            .ok_or_else(Error::forbidden)?;
        let (mut issued, outcome) = self.publish(&ready).await?;
        let Outcome::Moved(publication) = outcome else {
            // Dropping the issued token returns Unpublished or Uncertain
            // according to the actual Core result, before closing the call.
            if issued.possible
                && self
                    .destination
                    .pair
                    .prepared
                    .get()
                    .is_some_and(|p| p.is_committed())
            {
                drop(issued);
                drop(projection);
                self.destination.retirement_failed();
                ready.line().end().await;
                self.joined = self
                    .owner
                    .carriers
                    .telephone_done(&self.stamp, Physical::Uncertain);
            }
            return Err(Error::forbidden());
        };
        let line = ready.line();
        let token = &issued.plan.attempt;
        let receipt = ready
            .observe(token, &publication, &mut self.leg)
            .and_then(|receipt| {
                self.dialog
                    .as_ref()
                    .ok_or_else(Error::forbidden)?
                    .establish(&line)?;
                if !matches!(
                    self.leg.publication_completed(line.current()),
                    Ok(Progress::RoutePublicationCompleted)
                ) {
                    return Err(Error::forbidden());
                }
                Ok(receipt)
            });
        let mut answered = false;
        let installed = receipt.is_ok_and(|receipt| {
            self.owner
                .published(self.stamp.slot, token, receipt.body.clone(), |session| {
                    // Only this closure proves the Session consumed the plan.
                    answered = true;
                    ready.project(self.owner.owner(), session, &receipt, &publication)
                })
        });
        issued.answered = answered;
        if !answered {
            // A lost observation or intervening closure cannot roll back
            // the physical cut, authorize another dial, or certify success.
            issued.unobserved(&self.stamp);
        }
        drop(projection);
        let cleanup = self.destination.pair.claim_source_retirement().await;
        if let Some(work) = cleanup {
            if installed
                && self
                    .owner
                    .carriers
                    .telephone_published(&self.stamp, &issued.plan.attempt)
            {
                // Publish the exact join before the first poll of OLD End.
                // Cancellation after this point cannot rewrite it to Uncertain.
                self.joined = true;
                return Ok((line, work));
            }
            drive_route(self.reject_publication(&line), work).await;
        } else {
            self.reject_publication(&line).await;
        }
        Err(Error::forbidden())
    }

    async fn reject_publication(&mut self, line: &Line) {
        self.destination.retirement_failed();
        line.end().await;
        self.owner
            .carriers
            .telephone_done(&self.stamp, Physical::Uncertain);
        self.joined = true;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_delayed_old_end_cannot_block_the_installed_route_or_escape_its_worker() {
        let (release, old) = tokio::sync::oneshot::channel::<()>();
        let (signal, mut observed) = tokio::sync::oneshot::channel();
        let watching = async move { signal.send(()).unwrap() };
        let cleanup = async move { old.await.unwrap() };
        let worker = drive_route(watching, cleanup);
        tokio::pin!(worker);
        tokio::select! {
            biased;
            _ = &mut worker => panic!("worker abandoned the original End"),
            _ = std::future::ready(()) => {}
        }
        assert_eq!(observed.try_recv(), Ok(()));
        release.send(()).unwrap();
        worker.await;
    }
}
