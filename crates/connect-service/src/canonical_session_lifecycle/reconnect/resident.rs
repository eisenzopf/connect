//! Rare recovery after bounded commit delivery lost a Session name.
//! No timer, subscriber, or SQL sweep is added to the idle path.
use super::*;
use connect_session_runtime::ResidentCursor;

/// Coalesce a second overflow without restarting the current page. Under
/// sustained pressure later shards still get their turn.
#[derive(Default)]
pub(super) struct Sweep {
    cursor: Option<ResidentCursor>,
    again: bool,
}

impl Sweep {
    pub(super) fn request(&mut self) -> bool {
        if self.cursor.is_some() {
            self.again = true;
            return false;
        }
        self.cursor = Some(ResidentCursor::default());
        true
    }

    fn advance(&mut self, next: Option<ResidentCursor>) -> bool {
        self.cursor = next;
        if next.is_none() && std::mem::take(&mut self.again) {
            self.cursor = Some(ResidentCursor::default());
        }
        self.cursor.is_some()
    }
}

impl Worker {
    pub(super) async fn recover_residents(&mut self, ready: &mut BTreeSet<String>) {
        let Some(cursor) = self.resident.cursor else {
            return;
        };
        let Some(runtime) = self.runtime.upgrade() else {
            self.resident = Default::default();
            return;
        };
        let Some(owner) = runtime.session_owner.get() else {
            self.resident = Default::default();
            return;
        };
        let Ok((page, next)) = owner.recovery_page(cursor) else {
            tracing::error!("Cannot recover Session owners on a poisoned shard");
            self.stop.cancel();
            return;
        };
        let mut ids: Vec<_> = page
            .into_iter()
            .filter(|key| key.tenant == runtime.session_namespace)
            .map(|key| key.session.as_str().to_owned())
            .collect();
        drop(runtime);
        if !ids.is_empty() {
            let store = self.store.clone();
            let result = spawn_blocking(Kind::ReconnectScan, move || {
                store.retain_unindexed_sessions(&mut ids)?;
                Result::Ok(ids)
            })
            .await;
            let Ok(Ok(ids)) = result else {
                self.agenda.arm(Job::ResidentRecovery, now() + 1000);
                return;
            };
            ready.extend(ids);
        }
        if self.resident.advance(next) {
            self.agenda.arm(Job::ResidentRecovery, now());
        }
    }
}

#[test]
fn another_overflow_makes_one_follow_up_without_starving_later_pages() {
    let mut sweep = Sweep::default();
    assert!(sweep.request());
    for _ in 0..2048 {
        assert!(!sweep.request());
        assert!(sweep.advance(Some(ResidentCursor::default())));
    }
    assert!(sweep.advance(None));
    assert!(!sweep.advance(None));
    assert!(sweep.request());
}
