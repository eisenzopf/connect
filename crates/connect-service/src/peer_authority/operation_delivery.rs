//! A signed Get arms only its own physical route. Check both the exact
//! submitted template and current read authority at the outbound writer,
//! with no idle guard or Store query.
use super::*;
use connect_store::{OperationDelivery, OperationStateChange};
use rvoip_uctp::v2::reachability::RouteHandle;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::watch;

#[derive(Clone)]
enum Status {
    Reading,
    Denied,
    Visible(Arc<Visibility>),
}

struct Visibility {
    grant: OperationDelivery,
    retired: Arc<AtomicBool>,
}

impl Visibility {
    fn current(&self) -> bool {
        !self.retired.load(Ordering::Acquire) && self.grant.current()
    }
}

pub(crate) struct Watch {
    status: watch::Sender<Status>,
}

impl Drop for Watch {
    fn drop(&mut self) {
        if let Status::Visible(current) = &*self.status.borrow() {
            current.retired.store(true, Ordering::Release);
        }
    }
}

impl Default for Watch {
    fn default() -> Self {
        Self {
            status: watch::channel(Status::Reading).0,
        }
    }
}

impl Watch {
    pub(crate) fn publish(&self, visibility: Option<OperationDelivery>) {
        self.status.send_modify(move |status| {
            let retired = match status {
                Status::Visible(previous) => previous.retired.clone(),
                _ => Arc::new(AtomicBool::new(false)),
            };
            *status = match visibility {
                Some(grant) => Status::Visible(Arc::new(Visibility { grant, retired })),
                None => {
                    // Denial retires a frame even when it is already queued.
                    retired.store(true, Ordering::Release);
                    Status::Denied
                }
            };
        });
    }

    pub(crate) fn subscribe(&self) -> Listener {
        Listener(self.status.subscribe())
    }
}

pub(crate) struct Listener(watch::Receiver<Status>);

impl Listener {
    async fn visible(mut self) -> Option<Arc<Visibility>> {
        loop {
            match self.0.borrow_and_update().clone() {
                Status::Visible(grant) => return Some(grant),
                Status::Denied => return None,
                Status::Reading => {}
            }
            self.0.changed().await.ok()?;
        }
    }
}

#[derive(Default)]
pub(crate) struct Registry {
    frames: Mutex<HashMap<String, Weak<Expected>>>,
}

struct Expected {
    frame: Envelope,
    route: RouteHandle,
    visibility: Arc<Visibility>,
}

pub(crate) struct Flight {
    registry: Arc<Registry>,
    source: Arc<Expected>,
}

impl Drop for Flight {
    fn drop(&mut self) {
        if let Ok(mut frames) = self.registry.frames.lock() {
            frames.remove(self.source.frame.id());
        }
    }
}

fn exact_template(frame: &Envelope, change: &OperationStateChange) -> bool {
    let raw = frame.original();
    matches!(frame.payload(), Payload::OperationUpdated(_))
        && frame.scope(Scope::Operation) == Some(change.operation_id.as_str())
        && frame.scope(Scope::Conversation) == change.conversation_id.as_deref()
        && frame.scope(Scope::Session) == change.session_id.as_deref()
        && raw["payload"]
            == serde_json::json!({
                "operation_id":change.operation_id,"state":change.state,"revision":change.revision
            })
        && raw.as_object().is_some_and(|fields| {
            fields.keys().all(|name| {
                matches!(
                    name.as_str(),
                    "v" | "type" | "id" | "ts" | "operation_id" | "cid" | "sid" | "payload"
                )
            })
        })
}

impl Registry {
    pub(crate) async fn flight(
        self: &Arc<Self>,
        listener: Listener,
        route: &RouteHandle,
        frame: &Envelope,
        change: &OperationStateChange,
    ) -> Option<Flight> {
        // The read that armed this listener settles its visibility. Losing the
        // route for a slow read would also cancel what the route is setting up.
        let visibility = tokio::time::timeout(MAX_DISPATCH_WAIT, listener.visible())
            .await
            .ok()??;
        if !visibility.grant.matches(change)
            || !visibility.current()
            || !route.is_current()
            || !exact_template(frame, change)
        {
            return None;
        }
        let source = Arc::new(Expected {
            frame: frame.clone(),
            route: route.clone(),
            visibility,
        });
        let mut frames = self.frames.lock().ok()?;
        if frames.contains_key(frame.id()) {
            return None;
        }
        frames.insert(frame.id().into(), Arc::downgrade(&source));
        Some(Flight {
            registry: self.clone(),
            source,
        })
    }

    pub(super) async fn authorize(
        &self,
        policy: &StorePeerAuthority,
        credential: &ValidatedBearer,
        identity: &Identifier,
        request: PeerAuthorityRequest,
        frame: &Envelope,
    ) -> Result<AuthorityLease, DispatchError> {
        let source = self
            .frames
            .lock()
            .map_err(|_| DispatchError::Authority)?
            .get(frame.id())
            .and_then(Weak::upgrade)
            .filter(|s| s.frame.original() == frame.original() && s.route.is_current())
            .ok_or(DispatchError::Authority)?;
        let expires = chrono::DateTime::from_timestamp(source.visibility.grant.expires_at(), 0)
            .ok_or(DispatchError::Authority)?
            .min(
                credential
                    .principal
                    .expires_at
                    .ok_or(DispatchError::Authority)?,
            );
        let store = policy.store.clone();
        let recipient = identity.as_str().to_owned();
        let stop = policy.stop.clone();
        let wait = AuthorityWait::new(Duration::from_millis(500));
        let _cancel = wait.cancel_on_drop();
        tokio::task::spawn_blocking(move || {
            let guard = source
                .visibility
                .grant
                .acquire(&store, &request, &recipient, &wait)
                .map_err(store_error)?;
            if stop.is_cancelled() || !source.route.is_current() || !source.visibility.current() {
                return Err(DispatchError::Authority);
            }
            let remaining = (expires - chrono::Utc::now())
                .to_std()
                .map_err(|_| DispatchError::Authority)?;
            let live = Arc::downgrade(&source);
            Ok(AuthorityLease::checking(
                guard,
                tokio::time::Instant::now() + remaining,
                move || {
                    !stop.is_cancelled()
                        && live
                            .upgrade()
                            .is_some_and(|s| s.route.is_current() && s.visibility.current())
                },
            ))
        })
        .await
        .map_err(|_| DispatchError::Authority)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::canonical_session_lifecycle::operation_hint;

    #[tokio::test]
    async fn denied_or_dropped_read_has_no_signed_delivery_authority() {
        let one = Watch::default();
        let two = Watch::default();
        let first = one.subscribe();
        let second = two.subscribe();
        one.publish(None);
        assert!(first.visible().await.is_none());
        assert!(one.subscribe().visible().await.is_none());
        // A different reader remains independent of the denied read.
        assert!(matches!(*second.0.borrow(), Status::Reading));
        drop(two);
        assert!(second.visible().await.is_none());
    }

    #[test]
    fn operation_delivery_accepts_only_the_exact_result_free_wake_template() {
        let mut change = OperationStateChange {
            owner_id: "owner".into(),
            record_id: "record".into(),
            operation_id: "operation".into(),
            state: "completed".into(),
            revision: 4,
            conversation_id: None,
            session_id: None,
            progress: false,
        };
        assert!(exact_template(&operation_hint(&change).unwrap(), &change));
        change.state = "unknown".into();
        let unresolved = operation_hint(&change).unwrap();
        assert!(exact_template(&unresolved, &change));
        assert!(unresolved.original()["payload"].get("result").is_none());
        assert_eq!(unresolved.original()["payload"]["state"], "unknown");
        let mut invalid = unresolved.original().clone();
        invalid["payload"]["result"] = serde_json::json!({"private": true});
        assert!(Envelope::from_value(invalid).is_err());
        // A completed result is valid on the wire but is never a wake hint.
        // Exercise the template check separately from UCTP shape validation.
        change.state = "completed".into();
        change.conversation_id = Some("room".into());
        change.session_id = Some("session".into());
        let frame = operation_hint(&change).unwrap();
        assert!(exact_template(&frame, &change));
        let mut with_result = frame.original().clone();
        with_result["payload"]["result"] = serde_json::json!({"private":true});
        let with_result = Envelope::from_value(with_result).unwrap();
        assert!(!exact_template(&with_result, &change));
        for field in 0..5 {
            let mut wrong = change.clone();
            match field {
                0 => wrong.operation_id = "other".into(),
                1 => wrong.session_id = None,
                2 => wrong.conversation_id = Some("foreign".into()),
                3 => wrong.revision += 1,
                _ => wrong.state = "failed".into(),
            }
            assert!(!exact_template(&frame, &wrong));
        }
    }
}
