//! Each signed peer owns separate operation generations. A hint changes when
//! we read, never what we return. The signed operation.get remains authoritative.
use super::{ErrorKind, OperationState};
use crate::canonical::{Envelope, Scope};
use std::{collections::HashMap, sync::Mutex};
use tokio::sync::watch;

// Bound parked subscriptions independently of short-lived request slots. A
// waiter releases its slot on cancellation or drop, without waiting for traffic.
pub(super) const MAX_WAITERS: usize = 1024;

#[derive(Default)]
pub(super) struct Hints(Mutex<Registry>);

#[derive(Default)]
struct Registry {
    operations: HashMap<String, Signals>,
    count: usize,
    closed: Option<ErrorKind>,
}

struct Signals {
    ready: watch::Sender<Option<ErrorKind>>,
    done: watch::Sender<Option<ErrorKind>>,
    count: usize,
}

pub(super) struct Waiter<'a> {
    hints: &'a Hints,
    operation: &'a str,
    generation: watch::Receiver<Option<ErrorKind>>,
}

impl Waiter<'_> {
    /// Sample after registration and immediately before the authorized read.
    pub(super) fn begin_read(&mut self) -> Result<(), ErrorKind> {
        match *self.generation.borrow_and_update() {
            Some(failure) => Err(failure),
            None => Ok(()),
        }
    }

    /// watch atomically compares with the sampled generation before parking.
    /// A new notice during a read remains visible even at the same revision.
    pub(super) async fn changed(&mut self) -> Result<(), ErrorKind> {
        self.generation
            .changed()
            .await
            .map_err(|_| ErrorKind::TransportUncertain)
    }
}

impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        let mut registry = self.hints.0.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(signals) = registry.operations.get_mut(self.operation) {
            signals.count -= 1;
            if signals.count == 0 {
                registry.operations.remove(self.operation);
            }
            registry.count -= 1;
        }
    }
}

impl Hints {
    pub(super) fn wait<'a>(
        &'a self,
        operation: &'a str,
        ready: bool,
    ) -> Result<Waiter<'a>, ErrorKind> {
        let mut registry = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(failure) = registry.closed {
            return Err(failure);
        }
        if registry.count >= MAX_WAITERS {
            return Err(ErrorKind::Backpressure);
        }
        registry.count += 1;
        let signals = registry
            .operations
            .entry(operation.to_owned())
            .or_insert_with(|| Signals {
                ready: watch::channel(None).0,
                done: watch::channel(None).0,
                count: 0,
            });
        signals.count += 1;
        let generation = if ready { &signals.ready } else { &signals.done }.subscribe();
        Ok(Waiter {
            hints: self,
            operation,
            generation,
        })
    }

    /// Losing this physical reader requires a new authorized peer. Retain the
    /// failure for late registrations, including a race with local shutdown.
    pub(super) fn end(&self, failure: ErrorKind) {
        let mut registry = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if registry.closed.is_none() {
            registry.closed = Some(failure);
            for signals in registry.operations.values() {
                signals.ready.send_replace(Some(failure));
                signals.done.send_replace(Some(failure));
            }
        }
    }

    fn signal(&self, operation: &str, ready_only: bool) {
        let registry = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if registry.closed.is_none() {
            if let Some(signals) = registry.operations.get(operation) {
                signals.ready.send_replace(None);
                if !ready_only {
                    signals.done.send_replace(None);
                }
            }
        }
    }

    /// Consume only operation notices. An addressed event or reconciliation
    /// hint must also reach its normal reader, including all scope checks.
    pub(super) fn frame(&self, frame: &Envelope) -> bool {
        let payload = &frame.original()["payload"];
        let Some(operation) = frame.scope(Scope::Operation) else {
            return false;
        };
        if frame.kind() == "conversation.event" {
            if payload["data"]["operation_id"].as_str() == Some(operation) {
                self.signal(operation, false);
            }
            return false;
        }
        if frame.kind() != "operation.updated"
            || frame.scope(Scope::Reply).is_some()
            || payload["operation_id"].as_str() != Some(operation)
        {
            return false;
        }
        if payload["journal_hint"] == true {
            self.signal(operation, false);
            return false;
        }
        if !payload["record_id"].is_null() || !payload["journal_hint"].is_null() {
            return false;
        }
        let Ok(state) = serde_json::from_value::<OperationState>(payload["state"].clone()) else {
            return false;
        };
        // A pre-cut progress notice can leave both state and revision unchanged.
        self.signal(
            operation,
            matches!(state, OperationState::Ready | OperationState::Committing),
        );
        true
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use serde_json::{json, Value};
    use std::time::Duration;

    fn frame(payload: Value, reply: Option<&str>) -> Envelope {
        let mut value = json!({"v":2,"type":"operation.updated","id":"hint","ts":chrono::Utc::now(),"operation_id":"op","payload":payload});
        if let Some(reply) = reply {
            value["in_reply_to"] = json!(reply);
        }
        Envelope::from_value(value).unwrap()
    }
    async fn woken(waiter: &mut Waiter<'_>) -> bool {
        tokio::time::timeout(Duration::from_millis(20), waiter.changed())
            .await
            .is_ok_and(|result| result.is_ok())
    }

    #[tokio::test(start_paused = true)]
    async fn unknown_during_a_read_wakes_both_lanes_without_retiring_either() {
        let hints = Hints::default();
        let mut done = hints.wait("op", false).unwrap();
        let mut ready = hints.wait("op", true).unwrap();
        let mut other = hints.wait("other", false).unwrap();
        let unknown = json!({"operation_id":"op","state":"unknown","revision":4});
        done.begin_read().unwrap();
        ready.begin_read().unwrap();
        assert!(!hints.frame(&frame(unknown.clone(), Some("request"))));
        assert!(!woken(&mut done).await && !woken(&mut ready).await);
        assert!(hints.frame(&frame(unknown, None)));
        assert!(woken(&mut done).await && woken(&mut ready).await);
        assert!(!woken(&mut other).await);
        // No periodic reread, and reconciliation can still wake both lanes.
        done.begin_read().unwrap();
        ready.begin_read().unwrap();
        assert!(!woken(&mut done).await && !woken(&mut ready).await);
        let resolved = json!({"operation_id":"op","state":"failed","revision":5});
        assert!(hints.frame(&frame(resolved, None)));
        assert!(woken(&mut done).await && woken(&mut ready).await);
        assert!(!woken(&mut other).await);
    }

    #[tokio::test(start_paused = true)]
    async fn a_hint_wakes_only_the_waiters_whose_state_was_reached() {
        let hints = Hints::default();
        let (mut done, mut ready, mut other) = (
            hints.wait("op", false).unwrap(),
            hints.wait("op", true).unwrap(),
            hints.wait("other", true).unwrap(),
        );
        let state = |state: &str| json!({"operation_id":"op","state":state,"revision":2});
        assert!(hints.frame(&frame(state("ready"), None)));
        assert!(!woken(&mut done).await && woken(&mut ready).await && !woken(&mut other).await);
        // Delivered before anyone awaits it, the change is still remembered.
        assert!(hints.frame(&frame(state("completed"), None)));
        assert!(woken(&mut done).await && woken(&mut ready).await && !woken(&mut other).await);
        // A reply is never taken for a hint.
        assert!(!hints.frame(&frame(state("completed"), Some("request"))));
        assert!(!woken(&mut done).await);
    }

    #[tokio::test(start_paused = true)]
    async fn same_revision_during_read_survives_coalescing_and_reader_loss() {
        let hints = Hints::default();
        let mut first = hints.wait("op", true).unwrap();
        let mut second = hints.wait("op", true).unwrap();
        let progress = frame(
            json!({"operation_id":"op","state":"preparing","revision":7}),
            None,
        );
        first.begin_read().unwrap();
        second.begin_read().unwrap();
        assert!(hints.frame(&progress));
        assert!(hints.frame(&progress));
        assert!(woken(&mut first).await);
        assert!(woken(&mut second).await);
        first.begin_read().unwrap();
        assert!(!woken(&mut first).await);
        assert!(hints.frame(&progress));
        assert!(woken(&mut first).await);

        // Loss supersedes an unread hint and cannot be overwritten by a
        // delayed frame or by another waiter registering against the old peer.
        hints.end(ErrorKind::TransportUncertain);
        assert!(hints.frame(&progress));
        assert!(woken(&mut first).await);
        assert_eq!(first.begin_read(), Err(ErrorKind::TransportUncertain));
        assert_eq!(second.begin_read(), Err(ErrorKind::TransportUncertain));
        assert!(matches!(
            hints.wait("op", false),
            Err(ErrorKind::TransportUncertain)
        ));
    }

    #[test]
    fn parked_waits_are_bounded_and_drop_removes_the_last_registration() {
        let hints = Hints::default();
        let mut subscriptions = (0..MAX_WAITERS)
            .map(|_| hints.wait("op", false).unwrap())
            .collect::<Vec<_>>();
        assert!(matches!(
            hints.wait("other", true),
            Err(ErrorKind::Backpressure)
        ));
        subscriptions.pop();
        let other = hints.wait("other", true).unwrap();
        drop(subscriptions);
        assert!(!hints.0.lock().unwrap().operations.contains_key("op"));
        drop(other);
        let registry = hints.0.lock().unwrap();
        assert_eq!(registry.count, 0);
        assert!(registry.operations.is_empty());
    }
}
