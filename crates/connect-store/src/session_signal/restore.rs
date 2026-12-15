//! One nonblocking recovery notification per installed writer. Captured
//! dispositions stay in their receipts, never in these notifications.
use super::*;
use connect_durable::worker::WriteSlot;

pub(super) struct Recovery {
    #[cfg(feature = "test-support")]
    pub(super) held: std::sync::OnceLock<Box<dyn Fn() + Send + Sync>>,
    pub(super) progress: Arc<connect_durable::worker::WriteProgress>,
    pub(super) arm: Box<dyn Fn(u64) + Send + Sync>,
    pub(super) space: Box<dyn Fn() + Send + Sync>,
}

impl Store {
    pub(super) fn resume_signal_capture(
        &self,
        index: &Index,
        (owner, operation): &Key,
        target: &str,
        slot: Option<WriteSlot>,
    ) -> Result<()> {
        let receipt = index
            .find_actor(owner, operation)?
            .ok_or_else(Error::storage)?;
        let disposition = receipt
            .lock()?
            .targets
            .get(target)
            .and_then(|t| t.captured)
            .ok_or_else(Error::storage)?;
        receipt.outcome_in(
            self,
            target,
            disposition,
            &mut crate::NativeRecoveryWait::default(),
            slot,
        )
    }

    /// Settle exactly one disposition that was refused before enqueue.
    /// Storage failures remain on the separate commit-progress path.
    pub fn signal_queue_space(&self, slot: WriteSlot) -> Result<()> {
        if !slot.belongs_to(&witness::writer(self)?) {
            return Err(Error::forbidden());
        }
        let index = self.signals()?;
        let (next, more) = {
            let mut queued = index.unqueued.lock().map_err(|_| Error::storage())?;
            (queued.pop_front(), !queued.is_empty())
        };
        if more {
            (index.recovery.get().ok_or_else(Error::storage)?.space)();
        }
        let Some((key, target)) = next else {
            return Ok(());
        };
        self.resume_signal_capture(&index, &key, &target, Some(slot))
    }

    #[cfg(feature = "test-support")]
    pub fn on_signal_outcome_held_for_test(
        &self,
        notice: impl Fn() + Send + Sync + 'static,
    ) -> Result<()> {
        self.signals()?
            .recovery
            .get()
            .ok_or_else(Error::storage)?
            .held
            .set(Box::new(notice))
            .map_err(|_| Error::storage())
    }

    /// Returns false when this installation already has a listener.
    pub fn bind_signal_recovery(
        &self,
        writer: &Arc<connect_durable::Durable>,
        arm: impl Fn(u64) + Send + Sync + 'static,
        space: impl Fn() + Send + Sync + 'static,
    ) -> Result<bool> {
        if !Arc::ptr_eq(&witness::writer(self)?, writer) {
            return Err(Error::forbidden());
        }
        Ok(self
            .signals()?
            .recovery
            .set(Recovery {
                #[cfg(feature = "test-support")]
                held: Default::default(),
                progress: writer.write_progress(),
                arm: Box::new(arm),
                space: Box::new(space),
            })
            .is_ok())
    }
}
