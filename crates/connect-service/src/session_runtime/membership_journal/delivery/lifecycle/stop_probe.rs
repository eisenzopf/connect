//! Observe real last-route loss while a shared receipt lease keeps the
//! lifecycle writer queued. Neither synthesize a detach nor settle a move.
use super::*;
use connect_store::NativeMediaOrigin;
use std::future::{poll_fn, Future};

/// The real write future has joined Tokio's fair queue when it returns
/// Pending. Wake only observers. Never consume the lifecycle owner's wake.
pub(super) async fn observe_writer<F: Future>(turn: F, events: &Events, sid: &str) -> F::Output {
    let mut turn = std::pin::pin!(turn);
    poll_fn(|cx| {
        let result = turn.as_mut().poll(cx);
        if result.is_pending() {
            if let Some(live) = events.lock().sessions.get(sid) {
                live.receipt_changed.notify_waiters();
            }
        }
        result
    })
    .await
}

pub struct PendingDeparture {
    index: Arc<DeliveryIndex>,
    receipts: crate::session_runtime::membership_journal::counted::Receipts,
    _reader: crate::session_runtime::membership_journal::counted::ReceiptsRead,
    sibling: Arc<NativeMediaOrigin>,
    remote: Arc<NativeMediaOrigin>,
    published: i64,
}

impl crate::Service {
    pub async fn hold_retained_departure_for_test(
        &self,
        record: &str,
        participant: &str,
    ) -> PendingDeparture {
        let runtime = self.canonical_runtime.get().unwrap();
        let plan = runtime.replacer.get().unwrap().native_plan(record).unwrap();
        let index = runtime
            .session_owner
            .get()
            .unwrap()
            .membership
            .get()
            .unwrap()
            .delivery
            .clone();
        let sibling = plan.source.origin.device().unwrap().clone();
        let remote = plan.retained.origin.device().unwrap().clone();
        assert_eq!(remote.participant_id(), participant);
        assert_ne!(sibling.participant_id(), participant);
        assert_eq!(sibling.session_id(), remote.session_id());
        let sid = remote.session_id();
        let receipts = index.directory(sid).unwrap().receipts.clone();
        let reader = receipts.clone().read_owned().await;
        let published = {
            let queue = index.events.get().unwrap().lock();
            let live = queue.sessions.get(sid).unwrap();
            assert!(live.started && !live.terminal);
            for origin in [&remote, &sibling] {
                let flow = &live.flows[origin.runtime_connection_id()];
                assert_eq!(flow.connection.connid, origin.connection_id());
                assert_eq!(flow.connection.participant_id, origin.participant_id());
                assert_eq!(flow.epoch, origin.membership_epoch());
                assert_eq!(flow.physical, origin.generation());
                assert_eq!(live.joined[origin.participant_id()], flow.epoch);
            }
            assert_eq!(
                live.flows
                    .values()
                    .filter(|f| f.connection.participant_id == participant)
                    .count(),
                1
            );
            live.published_through
        };
        PendingDeparture {
            index,
            receipts,
            _reader: reader,
            sibling,
            remote,
            published,
        }
    }
}

impl PendingDeparture {
    /// Observe both the exact physical detach and a queued exclusive writer,
    /// in either order. Publication of both joined appearances must be intact.
    pub async fn pending(&self) {
        loop {
            let changed = {
                let queue = self.index.events.get().unwrap().lock();
                let live = &queue.sessions[self.remote.session_id()];
                assert_eq!(live.published_through, self.published);
                for origin in [&self.remote, &self.sibling] {
                    assert_eq!(
                        live.joined[origin.participant_id()],
                        origin.membership_epoch()
                    );
                }
                assert_eq!(
                    live.flows[self.sibling.runtime_connection_id()].physical,
                    self.sibling.generation()
                );
                if !live.flows.contains_key(self.remote.runtime_connection_id())
                    && self.receipts.try_read().is_err()
                {
                    // Our own shared read excludes an active writer. A new
                    // shared read can only be refused behind a queued writer.
                    assert!(!live.flows.values().chain(live.ending.values()).any(|f| f
                        .connection
                        .participant_id
                        == self.remote.participant_id()
                        && f.epoch == self.remote.membership_epoch()));
                    return;
                }
                live.receipt_changed.clone().notified_owned()
            };
            changed.await;
        }
    }
}
