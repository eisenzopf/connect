//! Hints can trigger a current signed read, never a local selection change.
use super::*;
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::task::Poll;
use tokio::sync::{futures::OwnedNotified, Notify};

pub(super) struct Hint {
    key: OperationKey,
    value: connect_protocol::native_streams::ReconciliationHint,
    deadline: Instant,
    waiting: Option<Pin<Box<OwnedNotified>>>,
}

// A routing-only commit can preserve the native revision. Observe that new
// journal identity only when its predecessor is still installed; older results
// and repeats of the current observation cannot replace progress.
fn current_hint(
    entry: &NativeConnection,
    key: &OperationKey,
    hint: &connect_protocol::native_streams::ReconciliationHint,
) -> bool {
    let installed = entry.selected.stream_revision.get();
    (hint.stream_revision > installed
        || hint.stream_revision == installed && hint.expected_revision == installed)
        && !entry.reconciliation.as_ref().is_some_and(|s| s.key == *key)
}

impl Driver {
    fn deadline(&self) -> Option<Instant> {
        self.jobs
            .iter()
            .map(|j| match &j.query {
                Some(query) => j.deadline.min(query.deadline),
                None if j.read => Instant::now(),
                None => j.deadline,
            })
            .chain(self.hints.values().map(|hint| hint.deadline))
            .min()
    }

    pub(in crate::sdk::worker) async fn wait(&mut self, slots: &Semaphore, abandoned: &Notify) {
        let Some(deadline) = self.deadline() else {
            return std::future::pending().await;
        };
        // Worker-owned permits may have returned during expiry or lease work.
        // Pre-queue abandonment wakes this same worker even if the grant was
        // still in transit. No permit is reserved while waiting.
        let capacity = self.waiting_slot;
        if capacity && slots.available_permits() > 0 {
            return;
        }
        let jobs = &mut self.jobs;
        let hints = &mut self.hints;
        let changed = poll_fn(|cx| {
            for job in jobs.iter_mut() {
                if job
                    .parent
                    .as_mut()
                    .is_some_and(|parent| parent.as_mut().poll(cx).is_ready())
                {
                    job.parent = None;
                    job.read = true;
                    return Poll::Ready(());
                }
            }
            for hint in hints.values_mut() {
                if hint
                    .waiting
                    .as_mut()
                    .is_some_and(|wait| wait.as_mut().poll(cx).is_ready())
                {
                    hint.waiting = None;
                    return Poll::Ready(());
                }
            }
            Poll::Pending
        });
        tokio::select! {
            _ = changed => (),
            _ = tokio::time::sleep_until(deadline) => (),
            _ = abandoned.notified(), if capacity => (),
        }
    }

    pub(super) fn admit_hint(
        &mut self,
        cache: &std::sync::Mutex<NativeCache>,
        slots: &Arc<Semaphore>,
    ) -> Result<()> {
        self.waiting_slot = false;
        if self.hints.is_empty() {
            return Ok(());
        }
        // Arm against the exact predecessor and promote at most one hint per
        // turn. The checks and Authorizing publication share one cache lock.
        let mut cache = cache
            .lock()
            .map_err(|_| Error::local(ErrorKind::Protocol))?;
        let mut ready = None;
        self.hints.retain(|id, hint| {
            let Ok(Some(entry)) = exact(&mut cache, &hint.key) else {
                return false;
            };
            if hint.deadline <= Instant::now() || !current_hint(entry, &hint.key, &hint.value) {
                return false;
            }
            let eligible = entry.prepared.is_none()
                && !self.jobs.iter().any(|job| job.key.scope == hint.key.scope)
                && entry.selectors.iter().any(|origin| {
                    origin.completed
                        && origin.record.as_ref().map(OperationRecordId::as_str)
                            == Some(hint.value.subscription_record_id.as_str())
                });
            if eligible {
                if ready.is_none() {
                    if let Ok(slot) = slots.clone().try_acquire_owned() {
                        ready = Some((id.clone(), slot));
                        return true;
                    }
                }
                self.waiting_slot = true;
            }
            hint.waiting
                .get_or_insert_with(|| Box::pin(entry.routing_waiters.arm()));
            true
        });
        if let Some((id, slot)) = ready {
            let hint = self.hints.remove(&id).expect("selected hint");
            let now = Instant::now();
            if now >= hint.deadline {
                return Ok(());
            }
            let entry = cache.get_mut(&id).expect("checked hint scope");
            entry.reconciliation = Some(NativeReconciliation {
                key: hint.key.clone(),
                expected_revision: hint.value.expected_revision,
                record_id: None,
                subscription_record_id: None,
                phase: NativeReconciliationPhase::Authorizing,
                bindings_adopted: false,
                error: None,
            });
            self.jobs.push(Job {
                key: hint.key,
                expected: hint.value.expected_revision,
                offer: None,
                announced: Some(hint.value),
                deadline: hint.deadline,
                read: true,
                parent: None,
                query: None,
                confirmed: true,
                _slot: slot,
            });
        }
        Ok(())
    }

    pub(in crate::sdk::worker) fn hint(
        &mut self,
        cache: &std::sync::Mutex<NativeCache>,
        frame: &Envelope,
    ) -> Result<bool> {
        if frame.kind() != "operation.updated"
            || frame.scope(Scope::Reply).is_some()
            || frame.original()["payload"]["journal_hint"] != true
        {
            return Ok(false);
        }
        let value = match serde_json::from_value::<
            connect_protocol::native_streams::ReconciliationHint,
        >(frame.original()["payload"].clone())
        {
            Ok(value) if value.validate().is_ok() => value,
            _ => return Ok(true),
        };
        if frame.scope(Scope::Operation) != Some(value.operation_id.as_str())
            || frame.expected_revision().is_some()
        {
            return Ok(true);
        }
        let parse = || {
            Some(OperationKey {
                operation_id: value.operation_id.parse().ok()?,
                command: "stream.reconcile".into(),
                scope: OperationScope {
                    conversation_id: Some(frame.scope(Scope::Conversation)?.parse().ok()?),
                    session_id: Some(frame.scope(Scope::Session)?.parse().ok()?),
                    connection_id: Some(frame.scope(Scope::Connection)?.parse().ok()?),
                },
            })
        };
        let Some(key) = parse() else { return Ok(true) };
        let mut cache = cache.lock().map_err(|_| bad(&key))?;
        let Some(entry) = key
            .scope
            .connection_id
            .as_ref()
            .and_then(|id| cache.get_mut(id))
            .filter(|e| {
                !e.ended
                    && Some(&e.session) == key.scope.session_id.as_ref()
                    && Some(&e.conversation) == key.scope.conversation_id.as_ref()
            })
        else {
            return Ok(false);
        };
        if !current_hint(entry, &key, &value) || self.jobs.iter().any(|job| job.key == key) {
            return Ok(true);
        }
        if !entry.selectors.iter().any(|o| {
            o.completed
                && o.record.as_ref().map(OperationRecordId::as_str)
                    == Some(value.subscription_record_id.as_str())
        }) && !entry.selectors.iter().any(|o| !o.completed)
        {
            return Ok(true);
        }
        let id = key
            .scope
            .connection_id
            .as_ref()
            .expect("hint connection")
            .clone();
        if self
            .hints
            .get(&id)
            .is_some_and(|h| h.value.stream_revision >= value.stream_revision)
        {
            return Ok(true);
        }
        if self.hints.len() >= NATIVE_CONNECTION_CAPACITY && !self.hints.contains_key(&id) {
            return Ok(true);
        }
        self.hints.insert(
            id,
            Hint {
                key,
                value,
                deadline: Instant::now() + Duration::from_secs(30),
                waiting: None,
            },
        );
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
