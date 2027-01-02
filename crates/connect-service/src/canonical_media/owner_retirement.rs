//! Old receiver cleanup after the Session has granted retirement. A
//! terminal Session can leave its slab before the adapter runs. The
//! physical owner is still identified by its exact registry incarnation.
use super::{owner_move::NativeMove, *};
use connect_session_runtime::{AttachmentState, RuntimeError};
use rvoip_core::adapter::EndReason;
use std::sync::{atomic::Ordering, OnceLock};
use tokio_util::sync::CancellationToken;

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

/// The issued cut already owns a control worker. Keep its admission until
/// physical cleanup finishes. Only a Session receive drain needs a wakeup.
#[derive(Default)]
pub(super) struct Retirement {
    granted: OnceLock<CancellationToken>,
    started: std::sync::atomic::AtomicBool,
}

impl Retirement {
    pub(super) fn started(&self) -> bool {
        self.started.load(Ordering::Acquire)
    }

    fn signal(&self) -> &CancellationToken {
        self.granted.get_or_init(CancellationToken::new)
    }

    async fn claim(
        &self,
        committed: bool,
        stop: &CancellationToken,
        read: impl Fn() -> std::result::Result<(Option<u64>, bool), RuntimeError>,
    ) -> Option<Target> {
        if !committed || self.started() {
            return None;
        }
        let mut state = read();
        if matches!(state, Ok((None, true))) {
            // RetireReceiver is a hint. Re-read the exact slot generation
            // after its event, including a signal that raced registration.
            tokio::select! {
                _ = self.signal().cancelled() => {}
                _ = stop.cancelled() => return None,
            }
            state = read();
        }
        let target = Target::resolve(state.map(|(generation, _)| generation), committed)?;
        (!self.started.swap(true, Ordering::AcqRel)).then_some(target)
    }
}

impl NativeMove {
    pub(crate) fn source_retirement_granted(&self) {
        self.retirement.signal().cancel();
    }

    pub(crate) async fn retire_source(self: &Arc<Self>) {
        if let Some(cleanup) = self.claim_source_retirement().await {
            cleanup.await;
        }
    }

    /// Capture one exact physical cleanup without polling the adapter.
    /// The caller must keep driving it on the original admitted worker.
    pub(crate) async fn claim_source_retirement(
        self: &Arc<Self>,
    ) -> Option<impl std::future::Future<Output = ()> + Send + 'static + use<>> {
        let Some(runtime) = self.runtime.upgrade() else {
            return None;
        };
        let Some(owner) = runtime.session_owner.get().cloned() else {
            return None;
        };
        let id = ConnectionId::from_string(self.source.origin.runtime_connection_id());
        let Ok(old) = connect_session_runtime::ConnectionId::new(id.as_str()) else {
            return None;
        };
        let slot = self.slot;
        let device = self.source.device().ok().cloned();
        let phone = self.source.phone().cloned();
        if phone.is_some() && std::env::var("PLANT").is_ok_and(|v| v == "phone-kept") { return None; }
        if let Some(source) = &device {
            if source
                .owner_attachment
                .get()
                .is_none_or(|bound| bound.slot != slot)
            {
                return None;
            }
        } else if phone.is_none() {
            return None;
        }
        let committed = self.prepared.get().is_some_and(|h| h.is_committed());
        let Some(target) = self.retirement.claim(committed, &runtime.stop, || {
            owner.read(slot, |session| match session.attachment(&old) {
                Some(a) if a.state == AttachmentState::Retired => (Some(a.generation), false),
                Some(a) if matches!(&a.state, AttachmentState::ReceiveOnly(id) if id == &self.original) => (None, true),
                _ => (None, false),
            })
        }).await else {
            return None;
        };
        let host = runtime.clone();
        // The issuing control worker has already joined any negotiated
        // physical drain before releasing this owner's source attachment.
        let work = async move {
            let Some(source) = device else {
                let Some(line) = phone else {
                    return;
                };
                // Join the same hangup, even if its first watcher ran between
                // Core retiring the route and the adapter starting cleanup.
                // Only the final, exact adapter witness decides absence.
                let _ = line.end().await;
                if !line.confirmed_absent().await {
                    host.retirement_failed.store(true, Ordering::Release);
                    return;
                }
                if let Target::Retired(generation) = target {
                    let _ = owner.project_disconnect(slot, &old, generation);
                }
                return;
            };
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
                    && live
                        .owner_attachment
                        .get()
                        .zip(source.owner_attachment.get())
                        .is_some_and(|(a, b)| Arc::ptr_eq(a, b))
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
        // The original worker owns all cleanup state before terminal
        // settlement can release private resources. No second admission.
        if let Some(replacer) = runtime.replacer.get() {
            replacer.source_retirement_started(&self.original);
        }
        Some(work)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use connect_session_runtime::{Runtime, SessionId, SessionKey, TenantId};

    #[tokio::test]
    async fn a_published_source_keeps_its_worker_when_the_control_queue_fills() {
        let directory = tempfile::tempdir().unwrap();
        let limits = connect_protocol::Limits {
            connections: 2,
            ..Default::default()
        };
        let store = Arc::new(
            connect_store::Store::initialize(&directory.path().join("state.sqlite3"), limits)
                .unwrap(),
        );
        let host = crate::canonical_runtime::Runtime::new(store.clone()).unwrap();
        let release = CancellationToken::new();
        for _ in 1..store.limits().connections * 2 {
            let until = release.clone();
            host.spawn_native_control(async move { until.cancelled().await })
                .unwrap();
        }
        let (report, received) = tokio::sync::oneshot::channel();
        let owner = host.clone();
        host.spawn_native_control(async move {
            // The issued cut occupies the last permit. No second physical
            // control can be dispatched, even after Session settlement.
            assert_eq!(
                owner.spawn_native_control(async {}).unwrap_err().code,
                "busy"
            );
            let retirement = Retirement::default();
            let eligible = || Ok((Some(7), false));
            assert_eq!(retirement.claim(false, &owner.stop, eligible).await, None);
            assert_eq!(
                retirement.claim(true, &owner.stop, eligible).await,
                Some(Target::Retired(7))
            );
            assert!(retirement.started());
            assert_eq!(retirement.claim(true, &owner.stop, eligible).await, None);
            assert!(retirement.granted.get().is_none());
            report.send(()).unwrap();
        })
        .unwrap();
        received.await.unwrap();
        release.cancel();
        let mut work = std::mem::take(&mut *host.work.lock().unwrap());
        while let Some(joined) = work.join_next().await {
            joined.unwrap();
        }
    }

    #[tokio::test]
    async fn a_drain_grant_rechecks_the_exact_old_source_even_if_the_wake_came_first() {
        let stop = CancellationToken::new();
        for retired in [false, true] {
            for early in [false, true] {
                let retirement = Retirement::default();
                let reads = std::cell::Cell::new(0);
                if early {
                    retirement.signal().cancel();
                }
                let pending = retirement.claim(true, &stop, || {
                    reads.set(reads.get() + 1);
                    if reads.get() == 1 {
                        Ok((None, true))
                    } else {
                        Ok((retired.then_some(9), false))
                    }
                });
                tokio::pin!(pending);
                if !early {
                    tokio::select! {
                        biased;
                        _ = &mut pending => panic!("receiver retired without a grant"),
                        _ = std::future::ready(()) => {}
                    }
                    assert_eq!(reads.get(), 1);
                    retirement.signal().cancel();
                }
                assert_eq!(pending.await, retired.then_some(Target::Retired(9)));
                assert_eq!(retirement.started(), retired);
                assert_eq!(reads.get(), 2);
            }
        }
    }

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
