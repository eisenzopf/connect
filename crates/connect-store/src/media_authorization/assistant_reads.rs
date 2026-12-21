//! A live assistant holds a media read only while the exact interval stays
//! usable. A writer that has acquired admission asks overlapping readers to
//! yield before it takes the resource. Registration and writer exclusion
//! share one lock, including when the writer arrived before registration.
use super::*;
use crate::runtime_membership::{Generation, Withdrawals};
use std::collections::BTreeMap;

#[derive(Default)]
pub(super) struct Readers(BTreeMap<AuthorityScope, Vec<Weak<Generation>>>);

pub(crate) struct Interest {
    registry: Weak<Registry>,
    scopes: Vec<AuthorityScope>,
    until: Arc<Generation>,
}

impl Interest {
    pub(crate) async fn requested(&self) {
        self.until.invalidated().await;
    }
}

impl Drop for Interest {
    fn drop(&mut self) {
        let Some(registry) = self.registry.upgrade() else {
            return;
        };
        let mut control = registry.control.lock().unwrap_or_else(|e| e.into_inner());
        let mine = Arc::downgrade(&self.until);
        for scope in &self.scopes {
            if let std::collections::btree_map::Entry::Occupied(mut entry) =
                control.assistants.0.entry(scope.clone())
            {
                let readers = entry.get_mut();
                readers.retain(|weak| !weak.ptr_eq(&mine) && weak.strong_count() != 0);
                if readers.is_empty() {
                    entry.remove();
                }
            }
        }
    }
}

impl Readers {
    pub(super) fn yield_to(&mut self, scopes: &[AuthorityScope], wake: &mut Withdrawals) {
        for scope in scopes {
            if let Some(readers) = self.0.remove(scope) {
                for reader in readers.into_iter().filter_map(|weak| weak.upgrade()) {
                    wake.invalidate(&reader);
                }
            }
        }
    }

    pub(super) fn drain(&mut self, wake: &mut Withdrawals) {
        for readers in std::mem::take(&mut self.0).into_values() {
            for reader in readers.into_iter().filter_map(|weak| weak.upgrade()) {
                wake.invalidate(&reader);
            }
        }
    }
}

impl Registry {
    pub(crate) fn watch_assistant(self: &Arc<Self>, held: &AuthorityGuardSet) -> Result<Interest> {
        self.watch_scopes(held.snapshot_read_scopes()?)
    }

    fn watch_scopes(self: &Arc<Self>, scopes: Vec<AuthorityScope>) -> Result<Interest> {
        if scopes.is_empty() {
            return Err(Error::forbidden());
        }
        let until = Arc::new(Generation::default());
        let mut wake = Withdrawals::default();
        let mut control = self.control.lock().map_err(|_| Error::storage())?;
        if control.external_failed || intersects(&control.external_scopes, &scopes) {
            return Err(Error::forbidden());
        }
        if let Some(retry) = control.writers.iter().find_map(|writer| {
            let retry = writer.retry.as_ref()?;
            intersects(&writer.scopes, &scopes).then(|| retry.clone())
        }) {
            drop(control);
            crate::installation_ownership::native_work_membership(|| Some(retry));
            return Err(busy());
        }
        if control.blocks(&scopes) {
            wake.invalidate(&until);
        } else {
            for scope in &scopes {
                control
                    .assistants
                    .0
                    .entry(scope.clone())
                    .or_default()
                    .push(Arc::downgrade(&until));
            }
        }
        drop(control);
        Ok(Interest {
            registry: Arc::downgrade(self),
            scopes,
            until,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::AuthorityMode;

    #[tokio::test]
    async fn scoped_yield_covers_both_registration_orders_and_no_unrelated_writes() {
        let registry = Registry::new(|_| Ok(()));
        let conversation = |id, mode| AuthorityScope::conversation(id, mode).unwrap();
        let register = || {
            registry
                .watch_scopes(vec![conversation("original", AuthorityMode::Read)])
                .unwrap()
        };
        let reader = register();
        let unrelated = registry
            .before_write(&[conversation("other", AuthorityMode::Write)])
            .unwrap();
        assert!(reader.until.current());
        drop(unrelated);
        let original = registry
            .before_write(&[conversation("original", AuthorityMode::Write)])
            .unwrap();
        let late = register();
        drop(original);
        // Neither listener was polled when the writer arrived or left.
        for interest in [reader, late] {
            tokio::time::timeout(Duration::from_secs(1), interest.requested())
                .await
                .unwrap();
        }
        let again = register();
        assert!(again.until.current());
        drop(again);
        assert!(registry.control.lock().unwrap().assistants.0.is_empty());
    }
}
