//! Server notifications that an operation's state moved. A hint only decides
//! when to ask; the signed `operation.get` reply remains the answer.
use super::OperationState;
use crate::canonical::{Envelope, Scope};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::Notify;

#[derive(Default)]
pub(super) struct Hints(Mutex<HashMap<String, Vec<Weak<Waiter>>>>);

pub(super) struct Waiter {
    /// Wake on Ready or Committing as well as on a final state.
    ready: bool,
    pub(super) changed: Notify,
}

impl Hints {
    /// Register before the first status read, so no change falls in between.
    pub(super) fn wait(&self, operation: &str, ready: bool) -> Arc<Waiter> {
        let waiter = Arc::new(Waiter {
            ready,
            changed: Notify::new(),
        });
        let mut waiting = self.0.lock().unwrap_or_else(|p| p.into_inner());
        waiting.retain(|_, list| {
            list.retain(|w| w.strong_count() > 0);
            !list.is_empty()
        });
        waiting
            .entry(operation.to_owned())
            .or_default()
            .push(Arc::downgrade(&waiter));
        waiter
    }

    /// True when the frame was such a notification, whether or not anyone here
    /// waits for it. Replies and journal hints belong to their own handlers.
    pub(super) fn frame(&self, frame: &Envelope) -> bool {
        let payload = &frame.original()["payload"];
        if frame.kind() != "operation.updated"
            || frame.scope(Scope::Reply).is_some()
            || !payload["journal_hint"].is_null()
            || !payload["record_id"].is_null()
        {
            return false;
        }
        let (Some(operation), Ok(state)) = (
            frame.scope(Scope::Operation),
            serde_json::from_value::<OperationState>(payload["state"].clone()),
        ) else {
            return true;
        };
        let done = matches!(
            state,
            OperationState::Completed | OperationState::Cancelled | OperationState::Failed
        );
        let ready = matches!(state, OperationState::Ready | OperationState::Committing);
        let waiting = self.0.lock().unwrap_or_else(|p| p.into_inner());
        for waiter in waiting
            .get(operation)
            .into_iter()
            .flatten()
            .filter_map(Weak::upgrade)
        {
            if done || (ready && waiter.ready) {
                waiter.changed.notify_one();
            }
        }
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
    async fn woken(waiter: &Waiter) -> bool {
        tokio::time::timeout(Duration::from_millis(20), waiter.changed.notified())
            .await
            .is_ok()
    }

    #[tokio::test]
    async fn a_hint_wakes_only_the_waiters_whose_state_was_reached() {
        let hints = Hints::default();
        let (done, ready, other) = (
            hints.wait("op", false),
            hints.wait("op", true),
            hints.wait("other", true),
        );
        let state = |state: &str| json!({"operation_id":"op","state":state,"revision":2});
        assert!(hints.frame(&frame(state("ready"), None)));
        assert!(!woken(&done).await && woken(&ready).await && !woken(&other).await);
        // Delivered before anyone awaits it, the change is still remembered.
        assert!(hints.frame(&frame(state("completed"), None)));
        assert!(woken(&done).await && woken(&ready).await && !woken(&other).await);
        // A reply is never taken for a hint.
        assert!(!hints.frame(&frame(state("completed"), Some("request"))));
        assert!(!woken(&done).await);
    }
}
