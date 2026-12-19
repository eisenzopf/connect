//! Old receiver cleanup after the Session has granted retirement. A
//! terminal Session can leave its slab before the adapter runs. The
//! physical owner is still identified by its exact registry incarnation.
use super::{owner_move::NativeMove, *};
use connect_session_runtime::{AttachmentState, RuntimeError};
use rvoip_core::adapter::EndReason;
use std::sync::atomic::Ordering;

#[derive(Debug, PartialEq, Eq)]
enum Target {
    Retired(u64),
    Closed,
}

impl Target {
    fn resolve(
        state: std::result::Result<Option<u64>, RuntimeError>,
        committed: bool,
    ) -> Option<Self> {
        // An owner retirement alone cannot prove that Core switched media.
        // A disconnect or a late withdrawal can also retire an attachment.
        if !committed {
            return None;
        }
        match state {
            Ok(Some(generation)) => Some(Self::Retired(generation)),
            Err(RuntimeError::Stale) => Some(Self::Closed),
            _ => None,
        }
    }
}

impl NativeMove {
    pub(crate) fn retire_source(self: &Arc<Self>) {
        let Some(runtime) = self.runtime.upgrade() else {
            return;
        };
        let Some(owner) = runtime.session_owner.get().cloned() else {
            return;
        };
        let id = ConnectionId::from_string(self.source.origin.runtime_connection_id());
        let Ok(old) = connect_session_runtime::ConnectionId::new(id.as_str()) else {
            return;
        };
        let slot = self.slot;
        if self
            .source
            .owner_attachment
            .get()
            .is_none_or(|(bound, _)| *bound != slot)
        {
            return;
        }
        let state = owner.read(slot, |session| {
            session
                .attachment(&old)
                .and_then(|a| matches!(a.state, AttachmentState::Retired).then_some(a.generation))
        });
        let Some(target) =
            Target::resolve(state, self.prepared.get().is_some_and(|h| h.is_committed()))
        else {
            return;
        };
        if self.retiring.swap(true, Ordering::AcqRel) {
            return;
        }
        let source = self.source.clone();
        let host = runtime.clone();
        let overlap = self.video.as_ref().and_then(|v| v.overlap());
        let work = async move {
            // Only an armed receive-only overlap has a deadline. All other
            // retired ports can be torn down on publication.
            if let Some(overlap) = overlap {
                overlap.wait(&host.stop).await;
            }
            let current = match host.media.entries.snapshot() {
                Ok(entries) => entries.get(&id).cloned(),
                Err(_) => {
                    host.retirement_failed.store(true, Ordering::Release);
                    return;
                }
            };
            // A credential refresh changes the view but shares this physical
            // retirement token. A different connection never shares it.
            if let Some(live) = current.filter(|live| {
                Arc::ptr_eq(&live.physical_retirement, &source.physical_retirement)
                    && live.owner_attachment.get() == source.owner_attachment.get()
            }) {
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
                host.media.remove_incarnation(&id, &live);
            }
            // The registry's disconnect names its admission generation.
            // Retirement advanced the generation, so complete this exact
            // owner unlink even if another custodian removed the old Arc.
            if let Target::Retired(generation) = target {
                let _ = owner.project_disconnect(slot, &old, generation);
            }
        };
        if runtime.spawn_native_control(work).is_err() {
            self.retiring.store(false, Ordering::Release);
            runtime.retirement_failed.store(true, Ordering::Release);
        } else {
            self.retirement_handed_off.store(true, Ordering::Release);
            if let Some(replacer) = runtime.replacer.get() {
                replacer.source_retirement_started(&self.original);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use connect_session_runtime::{Runtime, SessionId, SessionKey, TenantId};

    #[test]
    fn a_closed_session_only_permits_physical_cleanup_of_an_already_committed_move() {
        let runtime = Runtime::new(1, 4);
        let key = SessionKey {
            tenant: TenantId::new("tenant").unwrap(),
            session: SessionId::new("session").unwrap(),
        };
        let original = runtime.open(key.clone()).unwrap();
        runtime.close(original).unwrap();
        let replacement = runtime.open(key).unwrap();
        assert_ne!(original, replacement);
        let stale = runtime.read(original, |_| Some(1));
        assert_eq!(Target::resolve(stale, false), None);
        assert_eq!(Target::resolve(stale, true), Some(Target::Closed));
        assert_eq!(
            Target::resolve(runtime.read(replacement, |_| None), true),
            None
        );
        assert_eq!(Target::resolve(Err(RuntimeError::Poisoned), true), None);
        assert_eq!(Target::resolve(Ok(Some(9)), false), None);
        assert_eq!(Target::resolve(Ok(Some(9)), true), Some(Target::Retired(9)));
    }
}
