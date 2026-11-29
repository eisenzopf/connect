//! Test instrumentation for synchronous Store work called by real packet policies.
use crate::{packet_observation::OBSERVERS, Error, Result, Store};
use std::{
    cell::RefCell,
    marker::PhantomData,
    rc::Rc,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
};

#[derive(Default)]
pub(crate) struct Probe {
    active: AtomicBool,
    calls: AtomicU64,
    registrations: AtomicU64,
    sql: AtomicU64,
    projections: AtomicU64,
}
thread_local! {
    static CURRENT: RefCell<Option<Arc<Probe>>> = const { RefCell::new(None) };
}
pub struct PacketPolicyObservation {
    previous: Option<Arc<Probe>>,
    scoped: bool,
    // This token restores the calling thread's slot.
    thread: PhantomData<Rc<()>>,
}
impl Drop for PacketPolicyObservation {
    fn drop(&mut self) {
        if self.scoped {
            CURRENT.with_borrow_mut(|slot| *slot = self.previous.take());
        }
    }
}
pub(crate) fn note_projection() {
    CURRENT.with_borrow(|slot| {
        if let Some(probe) = slot {
            probe.projections.fetch_add(1, Ordering::Relaxed);
        }
    });
}
pub(crate) fn note_sql() {
    CURRENT.with_borrow(|slot| {
        if let Some(probe) = slot {
            probe.sql.fetch_add(1, Ordering::Relaxed);
        }
    });
}
impl Store {
    #[doc(hidden)]
    pub fn note_packet_registration_for_test() {
        CURRENT.with_borrow(|slot| {
            if let Some(probe) = slot {
                probe.registrations.fetch_add(1, Ordering::Relaxed);
            }
        });
    }
    #[doc(hidden)]
    pub fn observe_packet_policy_for_test(&self) -> PacketPolicyObservation {
        let scoped = self.packet_probe.active.load(Ordering::Acquire);
        let previous = if scoped {
            self.packet_probe.calls.fetch_add(1, Ordering::Relaxed);
            CURRENT.with_borrow_mut(|slot| slot.replace(self.packet_probe.clone()))
        } else {
            None
        };
        PacketPolicyObservation {
            previous,
            scoped,
            thread: PhantomData,
        }
    }
    #[doc(hidden)]
    pub fn packet_policy_counts_for_test(&self) -> (u64, u64, u64, u64) {
        let p = &self.packet_probe;
        (
            p.calls.load(Ordering::Acquire),
            p.registrations.load(Ordering::Acquire),
            p.sql.load(Ordering::Acquire),
            p.projections.load(Ordering::Acquire),
        )
    }
    /// Exclude both actual SQL entry paths after the watcher has acknowledged its pause.
    #[doc(hidden)]
    pub fn with_projection_sql_held_for_test<T>(&self, hold: impl FnOnce() -> T) -> Result<T> {
        let _primary = self.connection()?;
        let observation = self.packet_connections.observe()?;
        let observers = (0..OBSERVERS)
            .map(|_| self.try_packet_connection(&observation))
            .collect::<Result<Vec<_>>>()?;
        if self.try_packet_connection(&observation).is_ok() || self.try_connection().is_ok() {
            return Err(Error::storage());
        }
        struct Active<'a>(&'a AtomicBool);
        impl Drop for Active<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let active = &self.packet_probe.active;
        if active.swap(true, Ordering::AcqRel) {
            return Err(Error::storage());
        }
        let _active = Active(active);
        let result = self
            .media_authorization
            .with_registration_control_held_for_test(hold)?;
        drop(observers);
        Ok(result)
    }
}
