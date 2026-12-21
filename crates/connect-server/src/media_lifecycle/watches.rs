//! Projection retirement is independent of socket lifetime. Core announces
//! new projections. The Session owner and invocation witnesses latch loss,
//! even while this worker is binding a leg or processing a different event.
use super::*;
use futures_util::{future::BoxFuture, stream::FuturesUnordered, StreamExt};
use std::future::{pending, Future};

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(super) enum Target {
    Projection(String),
    Binding(ConnectionId),
}

#[derive(Default)]
pub(super) struct Watches {
    active: HashMap<Target, CancellationToken>,
    waiting: FuturesUnordered<BoxFuture<'static, Option<Target>>>,
}

impl Watches {
    pub(super) fn forget(&mut self, target: &Target) {
        if let Some(old) = self.active.remove(target) {
            old.cancel();
        }
    }

    pub(super) fn arm(&mut self, target: Target, wake: impl Future<Output = ()> + Send + 'static) {
        let cancelled = CancellationToken::new();
        if let Some(old) = self.active.insert(target.clone(), cancelled.clone()) {
            old.cancel();
        }
        self.waiting.push(Box::pin(async move {
            tokio::select! {
                biased;
                _ = cancelled.cancelled() => None,
                _ = wake => Some(target),
            }
        }));
    }

    pub(super) async fn next(&mut self) -> Target {
        while let Some(result) = self.waiting.next().await {
            if let Some(target) = result {
                self.active.remove(&target);
                return target;
            }
        }
        // Adding a watch happens on this task, through another select arm.
        pending().await
    }
}

/// Unix seconds are authoritative. Reconstruct only the actual remaining
/// duration when a wall-clock correction moves a deadline into the future.
pub(super) async fn deadline(at: Option<i64>) {
    let Some(at) = at else { return pending().await };
    loop {
        let ms = at
            .saturating_mul(1000)
            .saturating_sub(chrono::Utc::now().timestamp_millis());
        if ms <= 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(ms as u64)).await;
    }
}

impl MediaState {
    /// Arm all dependency generations before checking the current Session
    /// and its configured browser route. A latch is only a reason to recheck.
    fn binding(
        &mut self,
        core: &Orchestrator,
        store: &Store,
        routes: &crate::media_ingress::InboundMediaRoutes,
        connection: &ConnectionId,
    ) -> connect_protocol::Result<()> {
        use connect_protocol::Error;
        let Some(session) = self.sessions.get(connection) else {
            return Ok(());
        };
        let credential = self
            .credentials
            .get(connection)
            .ok_or_else(Error::forbidden)?;
        let roster = store
            .media_projection_lifetime(session)?
            .ok_or_else(Error::forbidden)?;
        let subject = store.media_binding_lifetime(credential)?;
        let browser = if !roster.settling() {
            let current = if credential.starts_with(connect_protocol::tasks::TASK_PRINCIPAL_PREFIX)
            {
                store.authorize_native_task_session_binding(credential, session)?
            } else {
                store.authorize_session_binding(credential, session)?
            };
            if current.media == ["audio", "video"]
                && core
                    .connection_transport(connection)
                    .is_ok_and(|t| t == rvoip_core::connection::Transport::WebRtc)
            {
                let route = routes.webrtc.as_ref().ok_or_else(Error::forbidden)?;
                let configured = store.media_binding_lifetime(&route.credential_id)?;
                store.authorize_selected_browser_video(
                    credential,
                    &crate::media_ingress::browser_route(route),
                    &current.conversation_id,
                    &current.id,
                )?;
                Some(configured)
            } else {
                None
            }
        } else {
            None
        };
        self.watches
            .arm(Target::Binding(connection.clone()), async move {
                let mut at = subject.expires_at();
                if let Some(pin) = &browser {
                    at = at.min(pin.expires_at());
                }
                let route_loss = async {
                    if let Some(pin) = &browser {
                        pin.changed().await;
                    } else {
                        pending::<()>().await;
                    }
                };
                tokio::select! {
                    _ = roster.changed() => {},
                    _ = subject.changed() => {},
                    _ = route_loss => {},
                    _ = deadline(Some(at)) => {},
                }
            });
        Ok(())
    }

    pub(super) async fn supervise(
        &mut self,
        core: &Orchestrator,
        store: &Store,
        routes: &crate::media_ingress::InboundMediaRoutes,
        connection: &ConnectionId,
    ) -> bool {
        if self.sessions.contains_key(connection) && core.connection_transport(connection).is_ok() {
            self.visible_bindings.insert(connection.clone());
        }
        if self.cleanup.contains(&Target::Binding(connection.clone())) {
            return false;
        }
        if self.binding(core, store, routes, connection).is_err() {
            self.end_bound(
                core,
                connection,
                EndReason::Failed {
                    detail: "media-authority-ended".into(),
                },
            )
            .await;
            return false;
        }
        true
    }

    /// Core is already subscribed. Only startup and observed event loss
    /// need inventory recovery, including idle projections without sockets.
    pub(super) async fn recover(
        &mut self,
        core: &Arc<Orchestrator>,
        store: &Arc<Store>,
        prefix: &str,
        routes: &crate::media_ingress::InboundMediaRoutes,
    ) {
        self.watches = Watches::default();
        self.reconcile_pending(core, store, prefix).await;
        for id in core.externally_projected_session_ids() {
            if let Some(sid) = id.as_str().strip_prefix(prefix) {
                if !self.cleanup.contains(&Target::Projection(sid.to_owned())) {
                    self.projection(core, store, prefix, sid).await;
                }
            }
        }
        let ids: Vec<_> = self.sessions.keys().cloned().collect();
        for connection in ids {
            // A prepared outbound leg may not yet have a published route.
            // Only a previously visible route can prove a missed terminal.
            if self.visible_bindings.contains(&connection) && cleanup::absent(core, &connection) {
                finish_connection(core, store, self, &connection, SipConnectionEnd::Failed).await;
                continue;
            }
            self.supervise(core, store, routes, &connection).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;

    #[tokio::test]
    async fn idle_and_replaced_watches_do_not_wake_other_projections() {
        let mut watches = Watches::default();
        assert!(watches.next().now_or_never().is_none());
        assert!(deadline(None).now_or_never().is_none());
        let prior = Target::Projection("first".into());
        let live = Target::Projection("second".into());
        // An old incarnation was already ready when a replacement took over.
        watches.arm(prior.clone(), std::future::ready(()));
        watches.arm(prior.clone(), pending());
        watches.arm(live.clone(), std::future::ready(()));
        assert_eq!(watches.next().await, live);
        assert!(watches.next().now_or_never().is_none());
        assert!(watches.active.contains_key(&prior));
        watches.forget(&prior);
        assert!(watches.next().now_or_never().is_none());
        assert!(watches.active.is_empty());
        assert!(watches.waiting.is_empty());
    }

    #[tokio::test]
    async fn a_latched_withdrawal_before_first_poll_wakes_only_the_bound_connection() {
        let mut watches = Watches::default();
        let revoked = Target::Binding(ConnectionId::from_string("revoked".to_owned()));
        let other = Target::Binding(ConnectionId::from_string("other".to_owned()));
        let pin = CancellationToken::new();
        watches.arm(revoked.clone(), pin.clone().cancelled_owned());
        watches.arm(other.clone(), pending());
        pin.cancel();
        assert_eq!(watches.next().await, revoked);
        assert!(watches.next().now_or_never().is_none());
        assert!(watches.active.contains_key(&other));
        // Expiry wins even if the worker was busy when the deadline passed.
        watches.arm(
            other.clone(),
            deadline(Some(chrono::Utc::now().timestamp() - 1)),
        );
        assert_eq!(watches.next().await, other);
        assert!(watches.next().now_or_never().is_none());
    }
}
