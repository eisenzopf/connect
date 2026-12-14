//! A committed movement leaves a single physical custodian. The original
//! command's deadline and controller cannot evict an installed successor.
use super::{owner_move::NativeMove, *};
use crate::canonical_runtime::{Physical, Runtime};
use connect_protocol::{Error, Result};
use rvoip_core::adapter::EndReason;
use std::sync::atomic::Ordering;
mod end;
pub(super) use end::End;

impl NativeMove {
    pub(super) fn follow_native_successor(&self, entry: Arc<Connection>) -> Result<()> {
        let runtime = self.runtime.upgrade().ok_or_else(Error::forbidden)?;
        let physical = self
            .allocated
            .get()
            .and_then(|a| a.physical.upgrade())
            .ok_or_else(Error::forbidden)?;
        let id = self.candidate.clone();
        let host = runtime.clone();
        runtime.spawn_native_control(async move {
            let explicit = host
                .await_successor_end(&id, &entry, &physical, std::future::pending())
                .await;
            // A replacement connection has a fresh physical id. Neither
            // delayed cleanup nor a failed observation may end another Arc.
            if !host
                .media
                .entry(&id)
                .is_ok_and(|live| Arc::ptr_eq(&live, &entry))
            {
                return;
            }
            entry.physical_retirement.before_detach(&host.stop).await;
            if let Some(positive) = explicit {
                positive.release(&host, &id, &entry);
                return;
            }
            if host.native_connection_live(&id)
                && host
                    .core
                    .end_connection(id.clone(), EndReason::Normal)
                    .await
                    .is_err()
                && host.native_connection_live(&id)
            {
                host.retirement_failed.store(true, Ordering::Release);
                return;
            }
            host.media.remove_incarnation(&id, &entry);
        })
    }
}

impl Runtime {
    pub(in crate::canonical_media) async fn follow_installed_successor(
        &self,
        id: &ConnectionId,
        entry: &Arc<Connection>,
        physical: &Physical,
    ) {
        // Core publishes before the outcome job commits. Wait for the
        // original receipt or a definitive loss without polling metadata.
        let original = &entry.origin;
        loop {
            let Some((deadline, wake)) = original.runtime_successor_change() else {
                return;
            };
            let removed = entry.physical_retirement.changed.notified();
            tokio::pin!(removed);
            removed.as_mut().enable();
            if original.runtime_successor_current() != Some(true)
                || !self
                    .media
                    .entry(id)
                    .is_ok_and(|live| Arc::ptr_eq(&live, entry))
            {
                return;
            }
            if original.session_offer_live() == Some(true) {
                break;
            }
            let remaining = deadline
                .saturating_mul(1000)
                .saturating_sub(chrono::Utc::now().timestamp_millis());
            if remaining <= 0 {
                return;
            }
            tokio::select! { biased;
                _=self.stop.cancelled()=>return,
                _=physical.lifetime.cancelled()=>return,
                _=&mut removed=>{},
                _=wake=>{},
                _=tokio::time::sleep(std::time::Duration::from_millis(remaining as u64))=>{},
            }
        }
        let native = self.native_adapter(physical.binding.transport()).ok();
        self.follow_live_offer(
            id,
            physical,
            None,
            &entry.physical_retirement,
            native.as_deref(),
            &|| {
                if !self.native_connection_live(id) {
                    return Ok(false);
                }
                entry.prepare_lifetime_snapshot(&self.media.store)?;
                Ok(true)
            },
        )
        .await;
    }
}
