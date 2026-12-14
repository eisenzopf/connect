//! Pause only the real answer for one completed selector at one physical
//! revision. No writer, authorization, negotiated parameter or deadline changes.
use super::*;
use std::sync::{atomic::AtomicUsize, Weak};

pub(super) struct Hold {
    revision: u64,
    offers: AtomicUsize,
    reached: CancellationToken,
    release: CancellationToken,
    pub(super) sent: CancellationToken,
}

pub struct ReconciliationAnswerProbe(Arc<Hold>);

impl ReconciliationAnswerProbe {
    pub async fn held(&self) {
        self.0.reached.cancelled().await;
    }

    pub fn offers(&self) -> usize {
        self.0.offers.load(Ordering::Acquire)
    }

    pub fn release(&self) {
        self.0.release.cancel();
    }

    pub async fn sent(&self) {
        self.0.sent.cancelled().await;
    }
}

impl Drop for ReconciliationAnswerProbe {
    fn drop(&mut self) {
        self.release();
    }
}

impl Connection {
    pub fn hold_reconciliation_answer_for_test(
        &self,
        selected: &OperationSnapshot,
    ) -> Result<ReconciliationAnswerProbe> {
        let key = &selected.key;
        if selected.state != OperationState::Completed
            || selected.record_id.is_none()
            || key.command != "stream.subscribe"
            || key.scope.connection_id.as_ref() != Some(self.id())
            || key.scope.session_id.as_ref() != Some(self.session_id())
            || key.scope.conversation_id.as_ref() != Some(self.conversation_id())
        {
            return Err(bad(key));
        }
        let mut cache = self.client().shared.native.lock().map_err(|_| bad(key))?;
        let entry = exact(&mut cache, key)?.ok_or_else(|| bad(key))?;
        let revision = entry.selected.stream_revision.get();
        let selector = entry
            .selectors
            .iter_mut()
            .find(|s| {
                s.key == *key
                    && s.completed
                    && s.record == selected.record_id
                    && s.answer_probe.as_ref().and_then(Weak::upgrade).is_none()
            })
            .ok_or_else(|| bad(key))?;
        let hold = Arc::new(Hold {
            revision,
            offers: AtomicUsize::new(0),
            reached: CancellationToken::new(),
            release: CancellationToken::new(),
            sent: CancellationToken::new(),
        });
        selector.answer_probe = Some(Arc::downgrade(&hold));
        Ok(ReconciliationAnswerProbe(hold))
    }
}

/// Count incoming signed requests before the normal duplicate filter runs.
pub(super) fn received(entry: &NativeConnection, revision: Option<u64>) {
    for hold in entry
        .selectors
        .iter()
        .filter_map(|s| s.answer_probe.as_ref()?.upgrade())
    {
        if Some(hold.revision) == revision {
            hold.offers.fetch_add(1, Ordering::AcqRel);
        }
    }
}

pub(super) async fn withhold(
    cache: &std::sync::Mutex<NativeCache>,
    key: &OperationKey,
    journal: &Journal,
    deadline: Instant,
) -> Result<Option<Arc<Hold>>> {
    let hold = {
        let mut cache = cache.lock().map_err(|_| bad(key))?;
        let entry = exact(&mut cache, key)?.ok_or_else(|| bad(key))?;
        entry
            .selectors
            .iter()
            .find(|s| s.record.as_ref() == Some(&journal.parent))
            .and_then(|s| s.answer_probe.as_ref()?.upgrade())
            .filter(|h| h.revision == journal.expected && !h.reached.is_cancelled())
    };
    if let Some(hold) = &hold {
        hold.reached.cancel();
        tokio::time::timeout_at(deadline, hold.release.cancelled())
            .await
            .map_err(|_| Error::request(ErrorKind::Deadline, Some(key), true))?;
    }
    Ok(hold)
}
