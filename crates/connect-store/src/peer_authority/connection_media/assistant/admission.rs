//! Keep only the release event for a failed, nonblocking admission. One
//! synchronous worker can cross several Store and Service read boundaries.
//! Scope the listener to that attempt, including cancellation and unwinding.
//! Neither SQL results nor granted authority survive an attempt here.
use crate::{AuthorityGuardSet, AuthorityScope, NativeRecoveryWait, Store};
use connect_protocol::Result;
use std::{cell::RefCell, sync::Arc};

thread_local! {
    static ATTEMPT: RefCell<Option<NativeRecoveryWait>> = const { RefCell::new(None) };
}

struct Restore(Option<NativeRecoveryWait>);
impl Drop for Restore {
    fn drop(&mut self) {
        ATTEMPT.replace(self.0.take());
    }
}

impl Store {
    /// Run one blocking metadata operation. A retry is legal only for
    /// authority-busy when the exact admission retained a release listener.
    pub fn assistant_attempt<T>(
        work: impl FnOnce() -> Result<T>,
    ) -> (Result<T>, NativeRecoveryWait) {
        let _restore = Restore(ATTEMPT.replace(Some(NativeRecoveryWait::default())));
        let result = work();
        (result, ATTEMPT.take().unwrap_or_default())
    }

    pub(super) fn assistant_connection(
        &self,
    ) -> Result<crate::installation_ownership::ConnectionGuard<'_>> {
        ATTEMPT.with(|slot| match slot.borrow_mut().as_mut() {
            Some(wake) => wake.signal_sql(self),
            None => self.try_connection(),
        })
    }

    /// The Store mutex is independent of the ordered Session writer. A
    /// nonblocking BEGIN can lose to a journal append while both the Store
    /// mutex and the Conversation fence are held. Sample that writer first.
    /// Only a refused BEGIN can be deferred, never DML or a commit error.
    pub(super) fn assistant_recording_transaction<'a>(
        &self,
        connection: &'a mut rusqlite::Connection,
    ) -> Result<rusqlite::Transaction<'a>> {
        let activity = ATTEMPT.with(|slot| {
            slot.borrow().as_ref()?;
            let owner = self.require_runtime_owner().ok()?;
            let writer = owner.session_writer.get()?.durable.upgrade()?;
            Some(writer.write_progress().watch_turn())
        });
        connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|error| {
                if matches!(
                    error.sqlite_error_code(),
                    Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)
                ) {
                    if let Some(turn) = activity.filter(|turn| turn.overlapped()) {
                        ATTEMPT.with(|slot| {
                            if let Some(wake) = slot.borrow_mut().as_mut() {
                                wake.signal_journal(turn);
                            }
                        });
                        return connect_protocol::Error::new(
                            "authority-busy",
                            "Session writer is finishing a transaction",
                        );
                    }
                }
                connect_protocol::Error::storage()
            })
    }

    pub(super) fn assistant_authority(
        &self,
        scopes: &[AuthorityScope],
    ) -> Result<Arc<AuthorityGuardSet>> {
        ATTEMPT.with(|slot| match slot.borrow_mut().as_mut() {
            Some(wake) => wake.signal_authority(self, scopes),
            None => self.try_acquire_authority(scopes),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_an_overlapping_session_turn_can_defer_a_refused_assistant_begin() {
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize(&dir.path().join("state.sqlite3"), Default::default()).unwrap();
        let writer = Arc::new(
            connect_durable::Durable::open(
                store.path(),
                connect_durable::Config {
                    installation_id: [3; 16],
                    id_secret: [7; 32],
                    transition_journal: Some(crate::runtime_transition_journal()),
                    ..Default::default()
                },
            )
            .unwrap(),
        );
        store.bind_session_writer(&writer).unwrap();
        let begin = || {
            Store::assistant_attempt(|| {
                let mut c = store.assistant_connection()?;
                let tx = store.assistant_recording_transaction(&mut c)?;
                tx.rollback()
                    .map_err(|_| connect_protocol::Error::storage())
            })
        };
        for commit in [false, true] {
            let (entered, running) = tokio::sync::oneshot::channel();
            let (release, hold) = std::sync::mpsc::channel();
            let job = writer
                .try_write(move |_| {
                    entered.send(()).unwrap();
                    hold.recv_timeout(Duration::from_secs(5)).unwrap();
                    if commit {
                        Ok(())
                    } else {
                        Err(connect_durable::Error::Conflict("rollback witness"))
                    }
                })
                .unwrap();
            running.await.unwrap();
            let (result, mut wake) = begin();
            assert_eq!(result.unwrap_err().code, "authority-busy");
            assert!(wake.blocked());
            // The refused attempt released its own Store mutex. That release
            // cannot wake it while the ordered writer still owns SQLite.
            tokio::select! {
                biased;
                _ = wake.released() => panic!("own release woke a competing writer wait"),
                _ = std::future::ready(()) => {}
            }
            release.send(()).unwrap();
            assert_eq!(job.wait().await.is_ok(), commit);
            tokio::time::timeout(Duration::from_secs(1), wake.released())
                .await
                .unwrap();
            let (result, wake) = begin();
            result.unwrap();
            assert!(!wake.blocked());
        }
        // An arbitrary external writer supplies no reliable release event.
        let other = rusqlite::Connection::open(store.path()).unwrap();
        other.execute_batch("BEGIN IMMEDIATE").unwrap();
        let (result, wake) = begin();
        assert_eq!(result.unwrap_err().code, "storage-unavailable");
        assert!(!wake.blocked());
        other.execute_batch("ROLLBACK").unwrap();
    }

    #[tokio::test]
    async fn only_contended_admission_arms_a_retry_and_release_is_latched() {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize(&dir.path().join("state.sqlite3"), Default::default()).unwrap();
        let held = store.connection().unwrap();
        let (blocked, mut wake) =
            Store::assistant_attempt(|| store.assistant_connection().map(drop));
        assert_eq!(blocked.unwrap_err().code, "authority-busy");
        assert!(wake.blocked());
        drop(held);
        tokio::time::timeout(std::time::Duration::from_secs(1), wake.released())
            .await
            .unwrap();
        let (next, wake) = Store::assistant_attempt(|| store.assistant_connection().map(drop));
        next.unwrap();
        assert!(!wake.blocked());
        let (_, wake) = Store::assistant_attempt::<()>(|| Err(connect_protocol::Error::storage()));
        assert!(!wake.blocked());
    }
}
