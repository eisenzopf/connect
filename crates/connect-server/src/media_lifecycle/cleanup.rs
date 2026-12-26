//! Keep cleanup ownership across watcher consumption, cancellation and
//! broadcast lag. Never infer terminal state from an unavailable directory,
//! an accepted End request, or an omitted (possibly Ending) projection.
use super::*;
use rvoip_core::{ids::SessionId, RvoipError, SessionState};
use tokio::time::Instant;

#[derive(Clone)]
enum Action {
    Observe,
    EndSession,
    EndConnection { reason: EndReason, accepted: bool },
}
struct Obligation {
    action: Action,
    due: Instant,
}

#[derive(Default)]
pub(super) struct Cleanup(HashMap<Target, Obligation>);

impl Cleanup {
    fn retain(&mut self, target: Target, action: Action) -> Instant {
        let pending = self.0.entry(target).or_insert_with(|| Obligation {
            action: Action::Observe,
            due: Instant::now() + Duration::from_secs(5),
        });
        // Once retirement started it cannot become an ordinary live watch.
        if matches!(pending.action, Action::Observe) {
            pending.action = action;
        }
        pending.due
    }

    pub(super) fn contains(&self, target: &Target) -> bool {
        self.0.contains_key(target)
    }

    pub(super) fn expired(&self) -> bool {
        self.0.values().any(|item| item.due <= Instant::now())
    }

    pub(super) fn remaining(&self) -> usize {
        self.0.len()
    }
}

fn terminal(core: &Orchestrator, id: &SessionId) -> bool {
    core.session(id).is_none_or(|s| {
        s.read()
            .is_ok_and(|live| matches!(live.state, SessionState::Ended | SessionState::Failed))
    })
}

// A routed lookup alone cannot prove absence: Core also retains physically
// unresolved adapters in quarantine. A terminal event is stronger evidence.
pub(super) fn absent(core: &Orchestrator, id: &ConnectionId) -> bool {
    matches!(core.connection_transport(id), Err(RvoipError::ConnectionNotFound(missing)) if missing == *id)
        && core.adapter_cleanup_quarantine_count() == 0
}

impl MediaState {
    pub(super) fn released(&mut self, target: &Target) {
        self.cleanup.0.remove(target);
        self.watches.forget(target);
    }

    fn retain(&mut self, target: Target, action: Action) -> Instant {
        let due = self.cleanup.retain(target.clone(), action);
        // One final deadline, never reset by lag or repeated release hints.
        self.watches.arm(target, tokio::time::sleep_until(due));
        due
    }

    pub(super) fn retry_after_release(&mut self, target: Target) {
        if self.cleanup.contains(&target) {
            self.watches.arm(target, std::future::ready(()));
        }
    }

    pub(super) async fn projection(
        &mut self,
        core: &Orchestrator,
        store: &Store,
        prefix: &str,
        session: &str,
    ) {
        let target = Target::Projection(session.to_owned());
        let id = SessionId::from_string(format!("{prefix}{session}"));
        if terminal(core, &id) {
            self.released(&target);
            return;
        }
        if !matches!(
            self.cleanup.0.get(&target).map(|p| &p.action),
            Some(Action::EndSession)
        ) {
            match store.media_projection_lifetime(session) {
                Ok(Some(pin)) => {
                    // A suspended writer supplies its settlement latch.
                    self.released(&target);
                    self.watches.arm(target, async move { pin.changed().await });
                    return;
                }
                Ok(None) => {}
                Err(error) => {
                    self.retain(target, Action::Observe);
                    tracing::error!(code = error.code, "media projection recheck unresolved");
                    return;
                }
            }
        }
        // Register before suspension. An interrupted Core end remains
        // retryable on this exact ID even if it has entered Ending.
        let due = self.retain(target.clone(), Action::EndSession);
        match tokio::time::timeout_at(due, core.end_session(id.clone(), EndReason::Normal)).await {
            Ok(Ok(())) => self.released(&target),
            _ if terminal(core, &id) => self.released(&target),
            Ok(Err(error)) => tracing::warn!(%error, "media projection cleanup unresolved"),
            Err(_) => tracing::error!("media projection cleanup exceeded deadline"),
        }
    }

    pub(super) async fn end_bound(
        &mut self,
        core: &Orchestrator,
        id: &ConnectionId,
        reason: EndReason,
    ) {
        let target = Target::Binding(id.clone());
        let due = self.retain(
            target.clone(),
            Action::EndConnection {
                reason,
                accepted: false,
            },
        );
        let Some(Obligation {
            action: Action::EndConnection { reason, accepted },
            ..
        }) = self.cleanup.0.get_mut(&target)
        else {
            return;
        };
        if !*accepted {
            match tokio::time::timeout_at(due, core.end_connection(id.clone(), reason.clone()))
                .await
            {
                Ok(Ok(())) => *accepted = true,
                Ok(Err(error)) => tracing::warn!(%error, "media binding cleanup unresolved"),
                Err(_) => tracing::error!("media binding cleanup exceeded deadline"),
            }
        }
        if absent(core, id) {
            // Finish the original binding on the worker turn. This avoids
            // recursion when finishing a bridge also retires its peer.
            self.retry_after_release(target);
        }
    }

    pub(super) async fn reconcile(
        &mut self,
        core: &Arc<Orchestrator>,
        store: &Arc<Store>,
        prefix: &str,
        target: Target,
    ) {
        match target {
            Target::Projection(sid) => self.projection(core, store, prefix, &sid).await,
            Target::Binding(id) => {
                let target = Target::Binding(id.clone());
                if !absent(core, &id) {
                    if let Some(Obligation {
                        action: Action::EndConnection { reason, .. },
                        ..
                    }) = self.cleanup.0.get(&target)
                    {
                        self.end_bound(core, &id, reason.clone()).await;
                    }
                }
                if absent(core, &id) {
                    finish_connection(core, store, self, &id, SipConnectionEnd::Failed).await;
                }
            }
        }
    }

    pub(super) async fn reconcile_pending(
        &mut self,
        core: &Arc<Orchestrator>,
        store: &Arc<Store>,
        prefix: &str,
    ) {
        let pending: Vec<_> = self.cleanup.0.keys().cloned().collect();
        for target in pending {
            self.reconcile(core, store, prefix, target).await;
        }
    }

    /// Run under the caller's shutdown cutoff. The original subscription
    /// stays armed while the last explicit attempt is in flight.
    pub(super) async fn drain_pending(
        &mut self,
        core: &Arc<Orchestrator>,
        store: &Arc<Store>,
        prefix: &str,
        events: &mut tokio::sync::broadcast::Receiver<Event>,
    ) {
        use tokio::sync::broadcast::error::RecvError;
        self.reconcile_pending(core, store, prefix).await;
        while !self.cleanup.0.is_empty() {
            match events.recv().await {
                Ok(
                    Event::SessionEnded { session_id, .. }
                    | Event::SessionFailed { session_id, .. },
                ) => {
                    if let Some(sid) = session_id.as_str().strip_prefix(prefix) {
                        self.released(&Target::Projection(sid.to_owned()));
                    }
                }
                Ok(Event::ConnectionEnded {
                    connection_id,
                    reason,
                    ..
                }) => {
                    if self
                        .cleanup
                        .contains(&Target::Binding(connection_id.clone()))
                    {
                        let end = if matches!(reason, EndReason::Cancelled) {
                            SipConnectionEnd::Cancelled
                        } else {
                            SipConnectionEnd::Ended
                        };
                        finish_connection(core, store, self, &connection_id, end).await;
                    }
                }
                Ok(Event::ConnectionFailed { connection_id, .. }) => {
                    if self
                        .cleanup
                        .contains(&Target::Binding(connection_id.clone()))
                    {
                        finish_connection(
                            core,
                            store,
                            self,
                            &connection_id,
                            SipConnectionEnd::Failed,
                        )
                        .await;
                    }
                }
                Ok(Event::ParticipantLeft { session_id, .. }) => {
                    if let Some(sid) = session_id.as_str().strip_prefix(prefix) {
                        let target = Target::Projection(sid.to_owned());
                        if self.cleanup.contains(&target) {
                            self.reconcile(core, store, prefix, target).await;
                        }
                    }
                }
                Err(RecvError::Lagged(_)) => self.reconcile_pending(core, store, prefix).await,
                Err(RecvError::Closed) => break,
                Ok(_) => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;

    #[tokio::test]
    async fn pending_release_survives_lag_and_an_unrelated_release_cannot_acknowledge_it() {
        let mut state = MediaState::default();
        let first = Target::Projection("ending".into());
        let other = Target::Projection("active".into());
        let due = state.retain(first.clone(), Action::Observe);
        state.watches = watches::Watches::default();
        assert_eq!(state.retain(first.clone(), Action::EndSession), due);
        assert_eq!(state.retain(first.clone(), Action::Observe), due);
        assert!(matches!(state.cleanup.0[&first].action, Action::EndSession));
        state.retry_after_release(other.clone());
        state.released(&other);
        assert!(state.watches.next().now_or_never().is_none());
        state.retry_after_release(first.clone());
        assert_eq!(state.watches.next().await, first);
        assert!(state.cleanup.contains(&first));
        state.released(&first);
        assert_eq!(state.cleanup.remaining(), 0);
        assert!(state.watches.next().now_or_never().is_none());
    }

    #[tokio::test]
    async fn unavailable_directory_preserves_core_projection_through_lag_until_confirmed_absent() {
        use rvoip_core::ids::{ConversationId, TenantId};
        let directory = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::initialize(
                &directory.path().join("projection.sqlite3"),
                connect_protocol::Limits::default(),
            )
            .unwrap(),
        );
        let core = Orchestrator::new(Default::default());
        let id = SessionId::from_string("connect:test:held");
        core.project_external_session(
            ConversationId::from_string("connect:test:room"),
            id.clone(),
            TenantId::from_string("fixture"),
            rvoip_core::SessionMedium::Voice,
            [],
        )
        .unwrap();
        let mut state = MediaState::default();
        let key = Target::Projection("held".into());
        assert!(store.media_projection_lifetime("held").is_err());
        state
            .projection(&core, &store, "connect:test:", "held")
            .await;
        assert!(state.cleanup.contains(&key));
        assert!(!terminal(&core, &id));
        state
            .recover(&core, &store, "connect:test:", &Default::default())
            .await;
        assert!(state.cleanup.contains(&key));
        assert!(!terminal(&core, &id));
        store.load_runtime_memberships().unwrap();
        state
            .reconcile_pending(&core, &store, "connect:test:")
            .await;
        assert!(terminal(&core, &id));
        assert_eq!(state.cleanup.remaining(), 0);
    }

    #[tokio::test]
    async fn accepted_end_without_a_terminal_signal_remains_pending_at_deadline() {
        let mut state = MediaState::default();
        let target = Target::Binding(ConnectionId::from_string("acknowledged"));
        state.retain(
            target.clone(),
            Action::EndConnection {
                reason: EndReason::Normal,
                accepted: true,
            },
        );
        state.cleanup.0.get_mut(&target).unwrap().due = Instant::now();
        state.retain(target.clone(), Action::Observe);
        assert_eq!(state.watches.next().await, target);
        assert!(state.cleanup.expired());
        assert!(state.watches.next().now_or_never().is_none());
        state.released(&target);
        assert_eq!(state.cleanup.remaining(), 0);
    }
}
