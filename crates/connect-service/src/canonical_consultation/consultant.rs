//! Ends a consultation whose consultant was revoked, and restores the call.
//! ORCH-CONSULT/consultant-fenced and handoff-unpublished-consultant-fenced.
use super::*;
use crate::canonical_media::Connection;

/// Follow credential successors of one physical connection until its worker
/// has recorded the end of it. Returns the last installed generation.
async fn retired(runtime: &Runtime, mut entry: Arc<Connection>) -> Option<Arc<Connection>> {
    let id = ConnectionId::from_string(entry.origin.runtime_connection_id().to_owned());
    let physical = entry.physical_retirement.clone();
    let notice = physical.notice()?;
    loop {
        let replaced = physical.changed.notified();
        tokio::pin!(replaced);
        replaced.as_mut().enable();
        if let Ok(latest) = runtime.media.entry(&id) {
            if Arc::ptr_eq(&latest.physical_retirement, &physical) {
                entry = latest;
            }
        }
        tokio::select! { biased;
            _ = runtime.stop.cancelled() => return None,
            _ = notice.cancelled() => return Some(entry),
            _ = replaced => {}
        }
    }
}

impl Runtime {
    /// One waiting task for as long as the consultant stays connected.
    pub(super) fn watch_consultant(
        self: &Arc<Self>,
        consultant: Arc<Connection>,
        credential: String,
        record: String,
    ) {
        let runtime = self.clone();
        if let Ok(mut work) = self.work.lock() {
            work.spawn(async move {
                let ended = runtime.end_fenced_consultation(consultant, credential, &record);
                if let Err(error) = ended.await {
                    tracing::warn!(target: "connect_service::canonical_consultation",
                        original = %record, phase = "consultant-fenced", code = %error.code,
                        "The call could not be restored after its consultant was revoked");
                }
            });
        }
    }
    async fn end_fenced_consultation(
        self: &Arc<Self>,
        consultant: Arc<Connection>,
        credential: String,
        record: &str,
    ) -> Result<()> {
        // The caller comes off hold only after this: the consultant's own
        // transport is gone, so no packet of the restored call can reach it.
        let Some(consultant) = retired(self, consultant).await else {
            return Ok(());
        };
        // An ordinary disconnect leaves the consultation private until
        // someone returns or ends it.
        if !consultant.origin.session_offer_fenced() {
            return Ok(());
        }
        let mut changes = MovementWait::new(&self.media.store);
        loop {
            changes.arm()?;
            let store = self.media.store.clone();
            let (key, original) = (credential.clone(), record.to_owned());
            let origin = consultant.origin.clone();
            let admitted = changes
                .turn(store_call(move || {
                    store.admit_consultation_fenced_return(&key, &original, &origin)
                }))
                .await;
            match admitted {
                Ok(Some((command, row))) => {
                    tracing::debug!(target: "connect_service::canonical_consultation",
                        original = %record, phase = "consultant-fenced",
                        "Restoring the call after its consultant was revoked");
                    self.queue_consultation_return(credential, command, row.record_id);
                    return Ok(());
                }
                Ok(None) => return Ok(()),
                // A handoff of this consultation may still have to be refused.
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "conflict" | "authority-busy" | "storage-unavailable"
                    ) =>
                {
                    tokio::select! { biased;
                        _ = self.stop.cancelled() => return Ok(()),
                        _ = changes.changed(error.code != "conflict") => {}
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }
}
