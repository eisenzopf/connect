//! Index physical listeners by Session. State changes touch one bucket,
//! and a delivery never walks unrelated Sessions or holds this mutex for IO.
//! Registration is only a candidate. The adapter and service must still
//! verify the current physical binding, conversation and original audience.
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
};

type Members<T> = BTreeMap<String, Weak<T>>;

pub(crate) struct Listeners<T>(Mutex<BTreeMap<String, Members<T>>>);

impl<T> Default for Listeners<T> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

impl<T> Listeners<T> {
    pub(crate) fn install(&self, session: &str, id: &str, listener: &Arc<T>) -> Result<(), ()> {
        let mut sessions = self.0.lock().map_err(|_| ())?;
        let members = match sessions.get_mut(session) {
            Some(members) => members,
            None => sessions.entry(session.into()).or_default(),
        };
        members.insert(id.into(), Arc::downgrade(listener));
        Ok(())
    }

    /// A delayed drop of the previous registration cannot remove its
    /// successor, even if both used the same public and physical IDs.
    pub(crate) fn remove(&self, session: &str, id: &str, listener: &T) {
        let mut sessions = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let Some(members) = sessions.get_mut(session) else {
            return;
        };
        if members
            .get(id)
            .is_some_and(|w| std::ptr::eq(w.as_ptr(), listener))
        {
            members.remove(id);
            if members.is_empty() {
                sessions.remove(session);
            }
        }
    }

    pub(crate) fn candidates(&self, session: &str) -> Result<Vec<Arc<T>>, ()> {
        let sessions = self.0.lock().map_err(|_| ())?;
        // Do not filter after upgrading under the lock. Dropping a last
        // strong reference would try to remove that same listener here.
        Ok(sessions
            .get(session)
            .into_iter()
            .flat_map(|members| members.values().filter_map(Weak::upgrade))
            .collect())
    }

    /// Only the explicit memory diagnostic inspects all registrations.
    pub(super) fn counts(&self) -> Option<(usize, usize)> {
        let sessions = self.0.try_lock().ok()?;
        Some(
            sessions
                .values()
                .flat_map(|members| members.values())
                .fold((0, 0), |(total, live), w| {
                    (total + 1, live + usize::from(w.strong_count() > 0))
                }),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lookup_subsets_and_retired_credentials_do_not_retarget_a_captured_audience() {
        let listeners = Listeners::default();
        let first = Arc::new(1);
        let second = Arc::new(2);
        let another = Arc::new(3);
        listeners.install("s", "a", &first).unwrap();
        listeners.install("s", "b", &another).unwrap();
        listeners.install("other", "a", &another).unwrap();
        let before = listeners.candidates("s").unwrap();
        assert_eq!(before.len(), 2);
        assert!(Arc::ptr_eq(&before[0], &first));
        listeners.install("s", "a", &second).unwrap();
        listeners.remove("s", "a", &first);
        let after = listeners.candidates("s").unwrap();
        assert!(Arc::ptr_eq(&after[0], &second));
        assert!(Arc::ptr_eq(&before[0], &first));
        listeners.remove("s", "a", &second);
        listeners.remove("s", "b", &another);
        assert!(listeners.candidates("s").unwrap().is_empty());
        assert_eq!(listeners.0.lock().unwrap().len(), 1);
        assert_eq!(listeners.counts(), Some((1, 1)));
        drop(after);
        drop(before);
        drop(another);
        assert!(listeners.candidates("other").unwrap().is_empty());
        assert_eq!(listeners.counts(), Some((1, 0)));
    }

    #[test]
    fn lookup_does_not_upgrade_or_retain_unrelated_registrations() {
        let listeners = Listeners::default();
        let held = Arc::new(7);
        for id in 0..100_000 {
            listeners.install(&id.to_string(), "member", &held).unwrap();
        }
        let target = Arc::new(9);
        listeners.install("selected", "member", &target).unwrap();
        let observed = listeners.candidates("selected").unwrap();
        assert_eq!(observed.len(), 1);
        assert!(Arc::ptr_eq(&observed[0], &target));
        assert_eq!(Arc::strong_count(&held), 1);
        assert!(listeners.candidates("absent").unwrap().is_empty());
    }
}
