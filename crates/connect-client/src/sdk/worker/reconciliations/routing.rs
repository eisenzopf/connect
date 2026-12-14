//! A durable child observation parks on its exact native predecessor.
use super::*;
use connect_protocol::native_streams::SelectionObservation;
use tokio::sync::{futures::OwnedNotified, Notify};

#[derive(Default)]
pub(in crate::sdk) struct RoutingWaiters(Option<Arc<Notify>>);

impl RoutingWaiters {
    // Arm while holding NativeCache. notify_waiters covers a release that
    // precedes the first poll. No caller or historical observation is stored.
    fn arm(&mut self) -> OwnedNotified {
        self.0.get_or_insert_default().clone().notified_owned()
    }

    pub(in crate::sdk::worker) fn changed(&mut self) {
        if let Some(ready) = self.0.take() {
            ready.notify_waiters();
        }
    }
}

impl Drop for RoutingWaiters {
    fn drop(&mut self) {
        self.changed();
    }
}

impl NativeConnection {
    pub(in crate::sdk::worker) fn observe_revision(&mut self, revision: StreamRevision) {
        if revision.get() > self.known_revision.get() {
            self.routing_waiters.changed();
        }
        self.known_revision = revision;
    }
}

fn fail(kind: ErrorKind) -> Error {
    Error::request(kind, None, false)
}

impl Shared {
    /// Events only trigger discovery. Validate the signed original once,
    /// then resample the live selector, revision and binding after each wake.
    pub(in crate::sdk) async fn catch_up_routing(
        &self,
        key: &OperationKey,
        p: &Value,
        signal: &CancellationToken,
        until: Instant,
    ) -> Result<()> {
        let check = || {
            if signal.is_cancelled()
                || self.stop.is_cancelled()
                || self.closed.load(Ordering::Acquire)
            {
                return Err(fail(ErrorKind::Cancelled));
            }
            if Instant::now() >= until {
                return Err(fail(ErrorKind::Deadline));
            }
            Ok(())
        };
        check()?;
        let j = journal(key, p).map_err(|_| fail(ErrorKind::Protocol))?;
        let out = crate::sdk::selections::parse(&p["result"], key)
            .map_err(|_| fail(ErrorKind::Protocol))?;
        if j.state != OperationState::Completed
            || out.resources_changed
            || out.expected_revision != j.expected
            || out.connection_generation != 1
            || p["result"]["subscription_record_id"] != json!(j.parent)
        {
            return Err(fail(ErrorKind::Protocol));
        }

        loop {
            check()?;
            let Some(changed) = apply(&self.native, key, &j, &out)? else {
                return Ok(());
            };
            tokio::select! {biased;
                _ = signal.cancelled() => return Err(fail(ErrorKind::Cancelled)),
                _ = self.stop.cancelled() => return Err(fail(ErrorKind::Cancelled)),
                _ = tokio::time::sleep_until(until) => return Err(fail(ErrorKind::Deadline)),
                _ = changed => (),
            }
        }
    }
}

fn apply(
    cache: &std::sync::Mutex<NativeCache>,
    key: &OperationKey,
    j: &Journal,
    out: &SelectionObservation,
) -> Result<Option<OwnedNotified>> {
    let mut cache = cache.lock().map_err(|_| fail(ErrorKind::Protocol))?;
    let Some(entry) = exact(&mut cache, key).map_err(|_| fail(ErrorKind::Protocol))? else {
        return Ok(None);
    };
    if !entry
        .selectors
        .iter()
        .any(|o| o.completed && o.record.as_ref() == Some(&j.parent))
    {
        return Ok(entry
            .selectors
            .iter()
            .any(|o| !o.completed)
            .then(|| entry.routing_waiters.arm()));
    }
    if out.stream_revision < entry.known_revision.get() {
        return Ok(None);
    }
    if entry.prepared.is_some()
        || entry.reconciliation.as_ref().is_some_and(|s| {
            matches!(
                s.phase,
                NativeReconciliationPhase::Authorizing
                    | NativeReconciliationPhase::AwaitingCompletion
            )
        })
    {
        return Ok(Some(entry.routing_waiters.arm()));
    }
    let adopted = match &out.stream_bindings {
        Some(bindings) => {
            if bindings.len() != entry.selected.streams.len()
                || bindings.iter().any(|b| {
                    b.connection_generation != 1
                        || !codecs::matches(&entry.selected.streams, &entry.wire_handles, b)
                        || b.stream_id
                            .parse::<StreamId>()
                            .ok()
                            .and_then(|id| entry.generations.get(&id))
                            .copied()
                            != Some(b.stream_generation)
                })
            {
                return Err(fail(ErrorKind::ResyncRequired));
            }
            true
        }
        None => {
            if entry.selected.stream_revision.get() != out.expected_revision {
                return Err(fail(ErrorKind::ResyncRequired));
            }
            false
        }
    };
    identity(entry, key, j).map_err(|_| fail(ErrorKind::Protocol))?;
    let revision =
        StreamRevision::try_from(out.stream_revision).map_err(|_| fail(ErrorKind::Protocol))?;
    entry.observe_revision(revision);
    entry.selected.stream_revision = revision;
    entry.reconciliation = Some(NativeReconciliation {
        key: key.clone(),
        expected_revision: j.expected,
        record_id: Some(j.record.clone()),
        subscription_record_id: Some(j.parent.clone()),
        phase: NativeReconciliationPhase::Recorded,
        bindings_adopted: adopted,
        error: None,
    });
    Ok(None)
}

#[cfg(test)]
mod tests;
