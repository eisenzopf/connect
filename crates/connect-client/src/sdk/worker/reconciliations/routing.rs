//! A durable child observation parks on its exact native predecessor.
use super::*;
use connect_protocol::native_streams::SelectionObservation;
use tokio::sync::{futures::OwnedNotified, Notify};

pub(super) type Armed = std::pin::Pin<Box<OwnedNotified>>;

#[derive(Default)]
pub(in crate::sdk) struct RoutingWaiters(Option<Arc<Notify>>);

impl RoutingWaiters {
    // Arm while holding NativeCache. notify_waiters covers a release that
    // precedes the first poll. No caller or historical observation is stored.
    pub(super) fn arm(&mut self) -> OwnedNotified {
        self.0.get_or_insert_default().clone().notified_owned()
    }

    pub(in crate::sdk::worker) fn changed(&mut self) {
        if let Some(ready) = self.0.take() {
            ready.notify_waiters();
        }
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
            if signal.is_cancelled() {
                return Err(fail(ErrorKind::Cancelled));
            }
            if self.stop.is_cancelled() || self.closed.is_closed() {
                return Err(self.closed.error(Some(key), true));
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
                _ = self.stop.cancelled() => return Err(self.closed.error(Some(key), true)),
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
    // The revision can arrive before its recorded child. Publish both under
    // the cache lock and wake once, including when only the hint changed.
    let changed = revision.get() > entry.known_revision.get()
        || entry.reconciliation.as_ref().is_none_or(|prior| {
            prior.key != *key || prior.phase != NativeReconciliationPhase::Recorded
        });
    entry.known_revision = revision;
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
    if changed {
        entry.routing_waiters.changed();
    }
    Ok(None)
}

#[cfg(test)]
mod tests;

#[cfg(feature = "test-support")]
impl Connection {
    /// The caller supplies the deadline. The waiter is scoped to this exact
    /// connection and is armed under the same lock that publishes progress.
    pub async fn next_recorded_reconciliation_for_test(
        &self,
        prior: Option<&OperationKey>,
    ) -> Result<NativeReconciliation> {
        loop {
            let shared = &self.client().shared;
            let changed = {
                let mut cache = shared
                    .native
                    .lock()
                    .map_err(|_| fail(ErrorKind::Protocol))?;
                let entry = cache
                    .get_mut(self.id())
                    .filter(|entry| {
                        !entry.ended
                            && &entry.session == self.session_id()
                            && &entry.conversation == self.conversation_id()
                    })
                    .ok_or_else(|| fail(ErrorKind::Protocol))?;
                if let Some(hint) = entry.reconciliation.as_ref().filter(|hint| {
                    hint.phase == NativeReconciliationPhase::Recorded && Some(&hint.key) != prior
                }) {
                    return Ok(hint.clone());
                }
                entry.routing_waiters.arm()
            };
            tokio::select! {
                _ = shared.stop.cancelled() => return Err(fail(ErrorKind::Cancelled)),
                _ = changed => {}
            }
        }
    }
}
