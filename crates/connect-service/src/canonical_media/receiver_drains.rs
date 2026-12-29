//! Old receivers that are still served after their replacement. Server
//! shutdown ends them here first. Closing their transports would otherwise
//! be recorded as withdrawn permission.
use rvoip_core::staged_streams::receive_drain::{ReceiveDrainControl, ReceiveDrainEnd};
use std::sync::{Mutex, MutexGuard, PoisonError};

pub(crate) trait Drain {
    /// Synchronous. The first recorded reason always stays.
    fn shut_down(&self);
    fn is_finished(&self) -> bool;
}

impl Drain for ReceiveDrainControl {
    fn shut_down(&self) {
        let _ = self.stop(ReceiveDrainEnd::Shutdown);
    }
    fn is_finished(&self) -> bool {
        self.is_finished()
    }
}

pub(crate) struct ReceiverDrains<D = ReceiveDrainControl>(Mutex<Running<D>>);

struct Running<D> {
    stopping: bool,
    drains: Vec<D>,
}

impl<D> Default for ReceiverDrains<D> {
    fn default() -> Self {
        Self(Mutex::new(Running {
            stopping: false,
            drains: Vec::new(),
        }))
    }
}

impl<D: Drain> ReceiverDrains<D> {
    fn running(&self) -> MutexGuard<'_, Running<D>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Follow a drain that its publication has just armed.
    pub(crate) fn follow(&self, drain: D) {
        let mut running = self.running();
        if running.stopping {
            drain.shut_down();
        } else {
            running.drains.push(drain);
        }
    }

    pub(crate) fn release_finished(&self) {
        self.running().drains.retain(|drain| !drain.is_finished());
    }

    pub(crate) fn shut_down(&self) {
        let mut running = self.running();
        running.stopping = true;
        for drain in running.drains.drain(..) {
            drain.shut_down();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{cell::Cell, rc::Rc};

    #[derive(Clone, Default)]
    struct Probe(Rc<Cell<u32>>, Rc<Cell<bool>>);
    impl Drain for Probe {
        fn shut_down(&self) {
            self.0.set(self.0.get() + 1);
        }
        fn is_finished(&self) -> bool {
            self.1.get()
        }
    }

    #[test]
    fn shutdown_ends_running_and_late_drains_before_it_returns() {
        let drains = ReceiverDrains::default();
        let [done, running, late]: [Probe; 3] = Default::default();
        drains.follow(done.clone());
        drains.follow(running.clone());
        done.1.set(true);
        drains.release_finished();
        drains.shut_down();
        assert_eq!((done.0.get(), running.0.get()), (0, 1));
        drains.follow(late.clone());
        assert_eq!(late.0.get(), 1, "a cut that raced the shutdown");
        drains.shut_down();
        assert_eq!((running.0.get(), late.0.get()), (1, 1));
    }
}
