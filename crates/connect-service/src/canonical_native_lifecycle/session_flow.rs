//! Capture the issued observation without a live reader. A queued journal
//! attempt must never hold up a role change or occupy a packet executor.
use super::*;

impl Policy {
    pub(super) async fn authorize_session_flow(
        &self,
        scope: &NativeLifecycleScope,
        event: &NativeLifecycleEvent,
    ) -> Result<AuthorityLease, DispatchError> {
        let runtime = self.runtime.clone();
        let physical = self.physical.clone();
        let entry: crate::back_reference::BackRef<Connection> = Arc::downgrade(&self.entry).into();
        let scope = NativeLifecycleScope {
            principal: scope.principal.clone(),
            media: scope.media.clone(),
            participant: scope.participant.clone(),
            membership_epoch: scope.membership_epoch,
            device: scope.device.clone(),
            endpoint: scope.endpoint.clone(),
            identity: scope.identity.clone(),
        };
        let event = event.clone();
        let pending = CancellationToken::new();
        let _cancel = pending.clone().drop_guard();
        tokio::task::spawn_blocking(move || {
            let host = runtime.upgrade().ok_or(DispatchError::Closed)?;
            let entry = entry.upgrade().ok_or(DispatchError::Closed)?;
            if pending.is_cancelled() || host.stop.is_cancelled() || physical.is_cancelled() {
                return Err(DispatchError::Closed);
            }
            let read = host
                .media
                .store
                .try_native_media_read(&entry.origin, None)
                .map_err(|e| match e.code.as_str() {
                    "authority-busy" | "storage-unavailable" => DispatchError::StorageUnavailable,
                    _ => DispatchError::Authority,
                })?;
            if pending.is_cancelled() || host.stop.is_cancelled() || physical.is_cancelled() {
                return Err(DispatchError::Closed);
            }
            // Keep all wire binding, ownership, observation and expiry
            // checks in the same path used for a synchronous policy read.
            Policy {
                runtime,
                physical,
                entry,
            }
            .authorize_read(&scope, &event, Arc::new(read), None, None)
        })
        .await
        .map_err(|_| DispatchError::StorageUnavailable)?
    }
}
