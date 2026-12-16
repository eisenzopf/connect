//! Subscribe before testing the slot. Removal under the same lock on Drop
//! keeps the map bounded by live waiters, including cancellation and timeout.
use super::*;
use event_listener::Event;

#[derive(Default)]
pub(super) struct Releases(std::sync::Mutex<HashMap<String, (Arc<Event>, usize)>>);
struct Subscription {
    key: String,
    gates: Arc<Releases>,
}
impl Drop for Subscription {
    fn drop(&mut self) {
        if let Ok(mut gates) = self.gates.0.lock() {
            if let Some((_, n)) = gates.get_mut(&self.key) {
                *n -= 1;
                if *n == 0 {
                    gates.remove(&self.key);
                }
            }
        }
    }
}
impl Releases {
    pub(super) fn released(&self, key: &str) {
        let event = self
            .0
            .lock()
            .ok()
            .and_then(|g| g.get(key).map(|(e, _)| e.clone()));
        if let Some(e) = event {
            e.notify(usize::MAX);
        }
    }
    fn arm(
        self: &Arc<Self>,
        key: &str,
    ) -> Result<impl std::future::Future<Output = ()> + Send + 'static> {
        let mut gates = self.0.lock().map_err(err)?;
        let (event, n) = gates.entry(key.to_owned()).or_default();
        *n += 1;
        let listener = event.listen();
        let subscription = Subscription {
            key: key.to_owned(),
            gates: self.clone(),
        };
        Ok(async move {
            listener.await;
            drop(subscription);
        })
    }
}
impl Store {
    pub fn native_command_progress(
        &self,
        connection: &str,
    ) -> Result<impl std::future::Future<Output = ()> + Send + 'static> {
        let owner = self.require_runtime_owner()?;
        commands(&owner)
            .ok_or_else(Error::storage)?
            .progress
            .arm(connection)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    #[test]
    fn release_targets_only_armed_connection_and_latches_before_poll() {
        use std::task::{Context, Waker};
        let gates = Arc::new(Releases::default());
        let mut waiting = Box::pin(gates.arm("candidate").unwrap());
        let mut other = Box::pin(gates.arm("incumbent").unwrap());
        gates.released("candidate");
        let mut context = Context::from_waker(Waker::noop());
        assert!(waiting.as_mut().poll(&mut context).is_ready());
        assert!(other.as_mut().poll(&mut context).is_pending());
        drop(other);
        assert!(gates.0.lock().unwrap().is_empty());
    }
}
