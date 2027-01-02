//! Durable native attempts still need reconciliation while a Session is
//! migrating. Keep a single installation-wide cursor, independent of the
//! bounded general notification registry. A cursor conveys no authority.
use super::{Arc, Ordering, Result, Store};
use crate::release_wait::{StoreRelease, StoreReleaseWait};
use crate::runtime_membership::Generation;
use event_listener::{Event, EventListener};
use std::sync::atomic::AtomicU64;

#[derive(Default)]
pub(super) struct Source {
    generation: AtomicU64,
    wake: Event,
}

impl Source {
    pub(super) fn committed(&self) {
        self.generation.fetch_add(1, Ordering::Release);
        self.wake.notify(usize::MAX);
    }

    fn listen(self: &Arc<Self>) -> NativeWorkCursor {
        NativeWorkCursor {
            source: self.clone(),
            startup: false,
            waiting: None,
            observed: self.generation.load(Ordering::Acquire),
        }
    }
}

/// One recovery pass can be blocked by a local read guard that will
/// release without committing anything. A release is only a retry hint.
#[derive(Default)]
pub struct NativeRecoveryWait {
    release: Option<Release>,
    /// What a refused writer asked of media readers. They stay asked until
    /// its next try has ended, so keep this wait across the retries. Dropping
    /// it withdraws them. They hold no lock and do not hinder other writers.
    requests: Vec<crate::media_authorization::WriterNotice>,
}

enum Release {
    Local(EventListener),
    Exact(StoreReleaseWait),
    AssistantWriter {
        released: StoreReleaseWait,
        _notice: crate::media_authorization::WriterNotice,
    },
    Membership(Generation),
    Journal(connect_durable::worker::WriterActivity),
    /// The guarded state already changed during the refused attempt.
    Changed,
}

/// What a running attempt recorded. An exact lock keeps counting the
/// attempt's own later releases until the attempt returns.
enum Recorded {
    Exact(StoreRelease),
    AssistantWriter(StoreRelease, crate::media_authorization::WriterNotice),
    /// A refused writer, and what it asked of media readers.
    Writer(Box<Recorded>, Vec<crate::media_authorization::WriterNotice>),
    Membership(Generation),
    Journal(connect_durable::worker::WriterActivity),
    Changed,
}
impl Recorded {
    fn settle(self, requests: &mut Vec<crate::media_authorization::WriterNotice>) -> Release {
        match self {
            Self::Writer(release, asked) => {
                *requests = asked;
                release.settle(requests)
            }
            Self::Exact(release) => Release::Exact(release.busy()),
            Self::AssistantWriter(release, notice) => Release::AssistantWriter {
                released: release.busy(),
                _notice: notice,
            },
            Self::Journal(activity) => Release::Journal(activity),
            Self::Membership(settled) => Release::Membership(settled),
            Self::Changed => Release::Changed,
        }
    }
}

thread_local! {
    /// The release recorded by the busy points that one synchronous Store
    /// attempt crosses. Only `NativeRecoveryWait::recording` installs it.
    static RECORDING: std::cell::RefCell<Option<Option<Recorded>>> =
        const { std::cell::RefCell::new(None) };
}

fn is_busy<T>(result: &Result<T>) -> bool {
    result
        .as_ref()
        .is_err_and(|error| error.code == "authority-busy")
}

fn record(release: Option<Recorded>) {
    RECORDING.with(|slot| {
        if let Some(recorded) = slot.borrow_mut().as_mut() {
            *recorded = release;
        }
    });
}

fn recording() -> bool {
    RECORDING.with(|slot| slot.borrow().is_some())
}

/// An exact nonblocking lock refused a recording attempt: capture its
/// release count, then recheck that same lock once, so a release in between
/// is kept. The attempt's own later releases of that signal do not count.
/// Outside a recording attempt this returns `first` unchanged.
pub(crate) fn recheck<T>(
    first: Result<T>,
    signal: &Arc<crate::wake::Signal>,
    acquire: impl FnOnce() -> Result<T>,
) -> Result<T> {
    if !is_busy(&first) {
        return first;
    }
    crate::release_wait::note_refused(signal);
    if !recording() && !crate::release_wait::capturing(signal) {
        return first;
    }
    let released = StoreRelease::exact(signal);
    let seen = signal.seen();
    let result = acquire();
    if is_busy(&result) {
        crate::release_wait::note_exact(signal, signal, seen);
    }
    record(is_busy(&result).then_some(Recorded::Exact(released)));
    result
}

/// The same for an admission that crosses several locks. `store_wide` only
/// marks captures of this Store as refused by one of its locks. If the next
/// try is refused elsewhere, the first lock was released, so follow the new
/// one; after a few such moves the retry needs no further wait.
pub(crate) fn recheck_lock<T, R>(
    first: (Result<T>, Option<R>),
    store_wide: &crate::wake::Signal,
    signal: impl Fn(&R) -> Option<Arc<crate::wake::Signal>>,
    mut acquire: impl FnMut() -> (Result<T>, Option<R>),
) -> Result<T> {
    let (mut result, mut refused) = first;
    if !is_busy(&result) {
        return result;
    }
    crate::release_wait::note_refused(store_wide);
    if !recording() && !crate::release_wait::capturing(store_wide) {
        return result;
    }
    let mut current = refused.as_ref().and_then(&signal);
    for _ in 0..4 {
        let Some(refusing) = current.take() else {
            break;
        };
        let released = StoreRelease::exact(&refusing);
        let seen = refusing.seen();
        (result, refused) = acquire();
        if !is_busy(&result) {
            record(None);
            return result;
        }
        current = refused.as_ref().and_then(&signal);
        if current
            .as_ref()
            .is_some_and(|next| Arc::ptr_eq(next, &refusing))
        {
            crate::release_wait::note_exact(store_wide, &refusing, seen);
            record(Some(Recorded::Exact(released)));
            return result;
        }
    }
    crate::release_wait::note_changed(store_wide);
    changed();
    result
}

/// A blocking wait on `signal` ended busy at its deadline. Keep its release;
/// one that already happened after `seen` retries at once.
pub(crate) fn expired(signal: &Arc<crate::wake::Signal>, seen: u64) {
    crate::release_wait::note_refused(signal);
    crate::release_wait::note_expired(signal, seen);
    if recording() {
        record(Some(Recorded::Exact(StoreRelease::exact_since(
            signal, seen,
        ))));
    }
}

/// The state read by a recording attempt changed under it. The change has
/// already happened, so its retry needs no further wait.
pub(crate) fn changed() {
    record(Some(Recorded::Changed));
}

/// A membership write can still be publishing after all SQL guards were
/// released. Only a refused recording attempt needs a settlement latch.
/// None means that the observed change finished before we could subscribe.
pub(crate) fn membership(settlement: impl FnOnce() -> Option<Generation>) {
    if recording() {
        record(Some(
            settlement().map_or(Recorded::Changed, Recorded::Membership),
        ));
    }
}

/// A refused BEGIN lost to this journal turn.
pub(crate) fn journal(activity: connect_durable::worker::WriterActivity) {
    record(Some(Recorded::Journal(activity)));
}

impl Store {
    /// Run one nonblocking Store operation as a recording attempt. The caller
    /// may retry only an authority-busy refusal that is `blocked()`, after
    /// `released()`, its own cancellation or its real deadline.
    pub fn contended_attempt<T>(
        work: impl FnOnce() -> Result<T>,
    ) -> (Result<T>, NativeRecoveryWait) {
        let mut wake = NativeRecoveryWait::default();
        let result = wake.recording(work);
        (result, wake)
    }

    /// An idle media refresh can adopt a reader's shared descriptor before
    /// that reader finishes. Keep only the publication exclusion of the last
    /// refused resource while its release is armed, otherwise the descriptor
    /// may never be released. A cancelled wait drops the exclusion too.
    #[track_caller]
    pub(crate) fn try_assistant_recording_writer(
        &self,
        scopes: &[crate::AuthorityScope],
    ) -> Result<Arc<crate::AuthorityGuardSet>> {
        if !recording() {
            return self.try_acquire_authority(scopes);
        }
        let mut notice = None;
        let result = recheck_lock(
            self.authority.try_acquire_refused(scopes),
            self.authority.release_signal(),
            |refused| self.authority.refused_signal(refused),
            || {
                notice = None;
                self.authority
                    .try_acquire_with_notice(scopes, Some(&mut notice))
            },
        );
        if let Some(notice) = notice.filter(|_| is_busy(&result)) {
            RECORDING.with(|slot| {
                if let Some(recorded) = slot.borrow_mut().as_mut() {
                    *recorded = match recorded.take() {
                        Some(Recorded::Exact(release)) => {
                            Some(Recorded::AssistantWriter(release, notice))
                        }
                        other => other,
                    };
                }
            });
        }
        result
    }

    /// A writer that takes only what is free and never waits, so it holds
    /// nothing that audio needs. Media readers renew their reads all the time.
    /// In a recording attempt they are asked to let go, and stay asked while
    /// the caller keeps the returned wait.
    #[track_caller]
    pub(crate) fn try_recording_writer(
        &self,
        scopes: &[crate::AuthorityScope],
    ) -> Result<Arc<crate::AuthorityGuardSet>> {
        if !recording() {
            return self.try_acquire_authority(scopes);
        }
        let mut requests = Vec::new();
        let result = recheck_lock(
            self.authority.try_acquire_refused(scopes),
            self.authority.release_signal(),
            |refused| self.authority.refused_signal(refused),
            || self.authority.try_acquire_asking(scopes, &mut requests),
        );
        if is_busy(&result) {
            RECORDING.with(|slot| {
                if let Some(recorded) = slot.borrow_mut().as_mut() {
                    *recorded = recorded
                        .take()
                        .map(|release| Recorded::Writer(Box::new(release), requests));
                }
            });
        }
        result
    }

    /// The same writer for an attempt that waits through its `ReleaseScope`,
    /// such as a handoff. Media readers are asked to let go and stay asked
    /// while the caller keeps that scope. Outside a scope nobody waits, so
    /// nothing stays asked for.
    #[track_caller]
    pub(crate) fn try_scoped_writer(
        &self,
        scopes: &[crate::AuthorityScope],
    ) -> Result<Arc<crate::AuthorityGuardSet>> {
        let Some(scope) = crate::ReleaseScope::current().filter(|_| !recording()) else {
            return self.try_recording_writer(scopes);
        };
        let mut requests = Vec::new();
        let result = recheck_lock(
            self.authority.try_acquire_refused(scopes),
            self.authority.release_signal(),
            |refused| self.authority.refused_signal(refused),
            || self.authority.try_acquire_asking(scopes, &mut requests),
        );
        if !is_busy(&result) {
            requests.clear();
        }
        if result.is_ok() {
            scope.writer_admitted();
        }
        scope.ask(requests);
        result
    }

    /// The attempt `ended` is over and its caller will try again. Until now
    /// the attempt before it kept audio asked to let go. What becomes of
    /// those requests depends on how far `ended` came:
    ///
    /// - Its writer got its locks: they end. The wait is over.
    /// - It was stopped at the entry of a lock, as the writer or as a read
    ///   before it. A writer asks for a lock only once it stands in line for
    ///   it, so `ended` has not asked for that lock, and ending the earlier
    ///   request would let audio take the lock back before the next try. That
    ///   one request moves on to `ended`. The earlier requests for other
    ///   locks end, so that a caller stuck at an earlier lock does not keep
    ///   audio out for its whole wait.
    /// - No lock refused it: the database or its readers were busy, or it
    ///   gave up before it reached a lock. It has shown nothing about the locks, so the earlier
    ///   requests all move on unchanged.
    ///
    /// Requests only move; none is added. They end with the attempt that
    /// holds them, on success, or when the caller stops waiting.
    pub fn keep_asked(&self, ended: &crate::ReleaseScope, earlier: &crate::ReleaseScope) {
        if ended.admitted() {
            return;
        }
        // Only a lock tells where the attempt stood. A wait for a database
        // reader that ran out is no lock.
        let mut stopped_at = ended.stopped_at();
        stopped_at.retain(|signal| self.authority.lock_signal(signal));
        if stopped_at.is_empty() {
            return ended.take_over_all(earlier);
        }
        ended.take_over(earlier, |request| {
            request.scopes().iter().any(|scope| {
                self.authority
                    .entry_signal(scope)
                    .is_some_and(|entry| stopped_at.iter().any(|lock| Arc::ptr_eq(lock, &entry)))
            })
        });
    }

    /// Be the other user of this Store's connection while `work` runs.
    #[cfg(feature = "test-support")]
    pub fn occupied_for_test(&self, work: impl FnOnce()) -> Result<()> {
        let _connection = self.connection()?;
        work();
        Ok(())
    }

    /// One recorded BEGIN IMMEDIATE, rolled back. Lets a caller's tests make
    /// a recording attempt lose its BEGIN to a Session journal turn.
    #[cfg(any(test, feature = "test-positions"))]
    pub fn begin_recording_for_test(&self) -> Result<()> {
        let mut connection = self.try_connection()?;
        let transaction = self.recording_immediate_transaction(&mut connection)?;
        transaction
            .rollback()
            .map_err(|_| connect_protocol::Error::storage())
    }

    /// BEGIN IMMEDIATE for a recording attempt. A refusal that lost to an
    /// overlapping Session journal turn keeps that turn's release and is
    /// reported busy; every other refusal stays storage-unavailable, as
    /// outside a recording attempt.
    pub(crate) fn recording_immediate_transaction<'a>(
        &self,
        connection: &'a mut rusqlite::Connection,
    ) -> Result<rusqlite::Transaction<'a>> {
        let activity = recording()
            .then(|| {
                let owner = self.require_runtime_owner().ok()?;
                let writer = owner.session_writer.get()?.durable.upgrade()?;
                Some(writer.write_progress().watch_turn())
            })
            .flatten();
        connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|error| {
                if matches!(
                    error.sqlite_error_code(),
                    Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)
                ) {
                    if let Some(turn) = activity.filter(|turn| turn.overlapped()) {
                        journal(turn);
                        return connect_protocol::Error::new(
                            "authority-busy",
                            "Session writer is finishing a transaction",
                        );
                    }
                }
                connect_protocol::Error::storage()
            })
    }
}

impl super::ConnectionGuard<'_> {
    /// Reserve no new writer. Watch the existing worker before the single
    /// BEGIN so its release cannot fall between a busy response and parking.
    pub(crate) fn try_handoff_transaction(
        &mut self,
        nonblocking: bool,
    ) -> Result<Option<rusqlite::Transaction<'_>>> {
        let observed = nonblocking
            .then(crate::ReleaseScope::current)
            .flatten()
            .and_then(|scope| {
                // Reuse this connection's pinned installation. No new
                // ownership check, connection or transaction for the watch.
                let writer = self
                    ._owner
                    .as_ref()?
                    .session_writer
                    .get()?
                    .durable
                    .upgrade()?;
                Some((scope, writer.write_progress().watch_turn()))
            });
        match self.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate) {
            Ok(tx) => Ok(Some(tx)),
            Err(error)
                if nonblocking
                    && matches!(
                        error.sqlite_error_code(),
                        Some(
                            rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
                        )
                    ) =>
            {
                if let Some((scope, turn)) = observed {
                    scope.journal_busy(turn);
                }
                Ok(None)
            }
            Err(_) => Err(connect_protocol::Error::storage()),
        }
    }
}

impl NativeRecoveryWait {
    /// Run one synchronous Store attempt. If it ends authority-busy at an
    /// exact lock or a changed read, keep that release; otherwise keep none.
    /// The listener is armed and the lock rechecked before the attempt
    /// returns, so a release between the refusal and a park is never lost.
    pub fn recording<T>(&mut self, work: impl FnOnce() -> Result<T>) -> Result<T> {
        struct Restore(Option<Option<Option<Recorded>>>);
        impl Drop for Restore {
            fn drop(&mut self) {
                if let Some(previous) = self.0.take() {
                    RECORDING.with(|slot| *slot.borrow_mut() = previous);
                }
            }
        }
        let previous = RECORDING.with(|slot| slot.borrow_mut().replace(None));
        let mut restore = Restore(Some(previous));
        let result = work();
        let recorded = RECORDING.with(|slot| slot.borrow_mut().take()).flatten();
        RECORDING.with(|slot| *slot.borrow_mut() = restore.0.take().flatten());
        // What an earlier attempt asked for ends only now, after this one.
        let mut requests = Vec::new();
        self.release = recorded
            .filter(|_| is_busy(&result))
            .map(|recorded| recorded.settle(&mut requests));
        self.requests = requests;
        result
    }

    #[track_caller]
    pub(crate) fn acquire(
        &mut self,
        store: &Store,
        scopes: &[crate::AuthorityScope],
    ) -> Result<Arc<crate::AuthorityGuardSet>> {
        // Arm only around this admission, after any preceding stage
        // released its guards. Discard on success before doing SQL so
        // dropping our own guards can never rearm a failed scan.
        let released = store.release_notice();
        let result = store.acquire_authority(
            scopes,
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
        );
        self.release = is_busy(&result).then(|| Release::Exact(released.busy()));
        result
    }

    /// A failed nonblocking lock acquisition has no side effects. Subscribe
    /// only on contention, then recheck that exact lock to close the gap.
    /// Never repeat a SQL statement, a transaction or a physical write here.
    fn immediate<T>(
        &mut self,
        listen: impl FnOnce() -> EventListener,
        mut acquire: impl FnMut() -> Result<T>,
    ) -> Result<T> {
        self.release = None;
        let busy = |result: &Result<T>| result.as_ref().is_err_and(|e| e.code == "authority-busy");
        let first = acquire();
        if !busy(&first) {
            return first;
        }
        let released = listen();
        let result = acquire();
        self.release = busy(&result).then_some(Release::Local(released));
        result
    }

    /// The caller holds the exact attempt's last-release source until this
    /// listener is installed. A concurrent final release cannot slip past it.
    pub(crate) fn signal_held(&mut self, released: EventListener) {
        self.release = Some(Release::Local(released));
    }

    pub(crate) fn signal_sql<'a>(
        &mut self,
        store: &'a Store,
    ) -> Result<super::ConnectionGuard<'a>> {
        self.immediate(|| store.sql_released.listen(), || store.try_connection())
    }

    pub(crate) fn signal_authority(
        &mut self,
        store: &Store,
        scopes: &[crate::AuthorityScope],
    ) -> Result<Arc<crate::AuthorityGuardSet>> {
        let released = store.release_notice();
        let result = store.try_acquire_authority(scopes);
        self.release = is_busy(&result).then(|| Release::Exact(released.busy()));
        result
    }

    /// The same for a writer whose caller keeps this wait until the operation
    /// succeeds or gives up. Media readers let go of every scope it reached
    /// and cannot take one again before it has had its turn.
    pub(crate) fn signal_writer(
        &mut self,
        store: &Store,
        scopes: &[crate::AuthorityScope],
    ) -> Result<Arc<crate::AuthorityGuardSet>> {
        let released = store.release_notice();
        let mut requests = Vec::new();
        let (result, _) = store.authority.try_acquire_asking(scopes, &mut requests);
        self.release = is_busy(&result).then(|| Release::Exact(released.busy()));
        // The earlier requests end only now, after the new try has its own.
        self.requests = requests;
        result
    }

    /// Only an actual contention owner may wake a retry. Failed SQL, revoked
    /// rights and rolled-back transactions do not imply a future commit.
    pub fn blocked(&self) -> bool {
        self.release.is_some()
    }

    /// Cancellation during housekeeping keeps a signalled listener intact.
    pub async fn released(&mut self) {
        let Some(listener) = self.release.as_mut() else {
            return std::future::pending().await;
        };
        match listener {
            Release::Local(event) => event.await,
            Release::Exact(released) | Release::AssistantWriter { released, .. } => released.await,
            Release::Journal(activity) => activity.released().await,
            Release::Membership(settled) => settled.invalidated().await,
            Release::Changed => {}
        }
        self.release = None;
    }
}

/// A private position for one coordinator. Its bounded initial journal
/// check requests a full recovery scan whenever work cannot be excluded.
pub struct NativeWorkCursor {
    source: Arc<Source>,
    observed: u64,
    startup: bool,
    waiting: Option<EventListener>,
}

impl NativeWorkCursor {
    /// A scan must sample its lower bound before taking any writer or
    /// snapshot. Later work remains due even if the scan returns empty.
    pub fn begin_scan(&mut self) {
        self.observed = self.source.generation.load(Ordering::Acquire);
        self.startup = false;
        self.waiting = None;
    }

    pub fn pending(&self) -> bool {
        self.startup || self.observed != self.source.generation.load(Ordering::Acquire)
    }

    /// No await consumes the cursor. A cancelled waiter cannot eat the
    /// change, even across the release of the previous SQL unit.
    pub async fn changed(&mut self) {
        // Other owned tasks can interrupt this wait. Keep the same
        // listener parked until a scan, without touching its list on idle.
        self.waiting
            .get_or_insert_with(|| self.source.wake.listen());
        if !self.pending() {
            if let Some(ready) = self.waiting.as_mut() {
                ready.await;
            }
        }
        self.waiting = None;
    }
}

impl Store {
    /// Sample before reading the candidate or the original. No SQL scan or
    /// guard is needed. The cursor survives changes before the first await.
    pub fn movement_cursor(&self) -> Result<NativeWorkCursor> {
        Ok(self.require_runtime_owner()?.movement_work.listen())
    }

    /// The next release of this Store's own database connection. Arm it before
    /// a write by another connection to the same file, so that a release which
    /// races the refusal is kept. It is a retry hint, never evidence of a commit.
    pub fn connection_released(
        &self,
    ) -> impl std::future::Future<Output = ()> + Send + Unpin + 'static {
        self.sql_released.listen()
    }

    /// Only use after dropping the failed metadata reader and all partial
    /// grants. A command's own guard releases cannot wake its own retry.
    pub fn movement_released(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let sql = self.sql_released.listen();
        let authority = self.authority.native_recovery_release();
        async move {
            use std::{
                future::{poll_fn, Future},
                pin::pin,
                task::Poll,
            };
            let mut sql = pin!(sql);
            let mut authority = pin!(authority);
            poll_fn(|cx| {
                if sql.as_mut().poll(cx).is_ready() || authority.as_mut().poll(cx).is_ready() {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await
        }
    }

    pub fn native_work_cursor(&self) -> Result<NativeWorkCursor> {
        let owner = self.require_runtime_owner()?;
        // Listen before the initial read. This is installed once with the
        // worker. A busy startup reader still owes the full recovery scan.
        let mut cursor = owner.native_work.listen();
        cursor.startup = self.initial_native_media_work().unwrap_or(true);
        if !owner.current() {
            return Err(connect_protocol::Error::forbidden());
        }
        Ok(cursor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::Poll;

    #[tokio::test]
    async fn dtmf_wait_retains_only_the_contended_lock_release_before_first_poll() {
        let temp = tempfile::tempdir().unwrap();
        let store = Store::initialize_owned_for_test(
            &temp.path().join("state.sqlite3"),
            Default::default(),
        )
        .unwrap();
        let mut wake = NativeRecoveryWait::default();
        let until = std::time::Duration::from_secs(1);

        // The SQL mutex is released without writing a row or emitting a commit.
        let held = store.connection().unwrap();
        assert!(matches!(wake.signal_sql(&store), Err(error) if error.code == "authority-busy"));
        assert!(wake.blocked());
        drop(held);
        tokio::time::timeout(until, wake.released()).await.unwrap();
        assert!(!wake.blocked());
        drop(wake.signal_sql(&store).unwrap());

        let read =
            crate::AuthorityScope::identity("dtmf-owner", crate::AuthorityMode::Read).unwrap();
        let write =
            crate::AuthorityScope::identity("dtmf-owner", crate::AuthorityMode::Write).unwrap();
        let held = store.try_acquire_authority(&[read]).unwrap();
        let scopes = [write];
        assert!(
            matches!(wake.signal_authority(&store, &scopes), Err(error) if error.code == "authority-busy")
        );
        // Dropping our own unrelated SQL guard cannot wake an authority wait.
        drop(store.connection().unwrap());
        {
            let mut waiting = std::pin::pin!(wake.released());
            std::future::poll_fn(|cx| {
                assert!(std::future::Future::poll(waiting.as_mut(), cx).is_pending());
                Poll::Ready(())
            })
            .await;
        }
        drop(held);
        tokio::time::timeout(until, wake.released()).await.unwrap();
        assert!(!wake.blocked());
        drop(wake.signal_authority(&store, &scopes).unwrap());
    }

    fn poll_pending(wake: &mut NativeRecoveryWait) -> bool {
        let mut waiting = std::pin::pin!(wake.released());
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        std::future::Future::poll(waiting.as_mut(), &mut cx).is_pending()
    }

    #[tokio::test]
    async fn a_recording_attempt_keeps_the_exact_sql_and_authority_release() {
        let temp = tempfile::tempdir().unwrap();
        let store = Store::initialize_owned_for_test(
            &temp.path().join("state.sqlite3"),
            Default::default(),
        )
        .unwrap();
        let until = std::time::Duration::from_secs(5);
        let mut wake = NativeRecoveryWait::default();

        // SQL mutex: a busy attempt keeps its release; the release wakes it.
        let held = store.connection().unwrap();
        let refused = wake.recording(|| store.try_connection().map(drop));
        assert_eq!(refused.unwrap_err().code, "authority-busy");
        assert!(wake.blocked());
        assert!(poll_pending(&mut wake), "no wake without a release");
        drop(held);
        tokio::time::timeout(until, wake.released()).await.unwrap();

        // Authority: our own unrelated SQL release cannot wake it.
        let read =
            crate::AuthorityScope::identity("recording-owner", crate::AuthorityMode::Read).unwrap();
        let write = crate::AuthorityScope::identity("recording-owner", crate::AuthorityMode::Write)
            .unwrap();
        let held = store.try_acquire_authority(&[read]).unwrap();
        let refused = wake.recording(|| {
            drop(store.connection()?);
            store
                .try_acquire_authority(std::slice::from_ref(&write))
                .map(drop)
        });
        assert_eq!(refused.unwrap_err().code, "authority-busy");
        assert!(wake.blocked());
        drop(store.connection().unwrap());
        assert!(poll_pending(&mut wake), "own SQL release must not wake it");
        drop(held);
        tokio::time::timeout(until, wake.released()).await.unwrap();

        // A blocking wait that expired keeps the same release past its deadline.
        let read =
            crate::AuthorityScope::identity("recording-owner", crate::AuthorityMode::Read).unwrap();
        let held = store.try_acquire_authority(&[read]).unwrap();
        let wait = crate::AuthorityWait::new(std::time::Duration::from_millis(5));
        let refused = wake.recording(|| {
            store
                .acquire_authority(std::slice::from_ref(&write), &wait)
                .map(drop)
        });
        assert_eq!(refused.unwrap_err().code, "authority-busy");
        assert!(wake.blocked());
        assert!(poll_pending(&mut wake));
        drop(held);
        tokio::time::timeout(until, wake.released()).await.unwrap();

        // Success or a non-busy refusal keeps nothing; outside a recording
        // attempt a busy lock records nothing either.
        assert!(wake.recording(|| store.try_connection().map(drop)).is_ok());
        assert!(!wake.blocked());
        let refused: Result<()> = wake.recording(|| Err(connect_protocol::Error::storage()));
        assert!(refused.is_err() && !wake.blocked());
        let held = store.connection().unwrap();
        assert!(store.try_connection().is_err());
        assert!(!recording());
        drop(held);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn handoff_begin_waits_for_its_exact_journal_turn_including_release_before_arm() {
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
        let try_begin = |scope: &crate::ReleaseScope| {
            scope.enter(|| {
                let mut c = store.try_connection().unwrap();
                let tx = c.try_handoff_transaction(true).unwrap();
                tx.is_some()
            })
        };
        let (entered, running) = tokio::sync::oneshot::channel();
        let (release, hold) = std::sync::mpsc::channel();
        let job = writer
            .try_write(move |_| {
                entered.send(()).unwrap();
                hold.recv_timeout(Duration::from_secs(5)).unwrap();
                Ok(())
            })
            .unwrap();
        running.await.unwrap();
        let before = store.release_scope();
        let after = store.release_scope();
        assert!(!try_begin(&before) && before.refused());
        assert!(!try_begin(&after) && after.refused());
        let mut armed = before.busy();
        let pending = |wait: &mut crate::release_wait::StoreReleaseWait| {
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            std::future::Future::poll(std::pin::Pin::new(wait), &mut cx).is_pending()
        };
        assert!(pending(&mut armed));
        drop(store.try_connection().unwrap());
        assert!(pending(&mut armed), "unrelated connection release");
        release.send(()).unwrap();
        job.wait().await.unwrap();
        assert!(!pending(&mut armed));
        let mut late = after.busy();
        assert!(late.already_released());
        assert!(!pending(&mut late), "missed release before arm");
        let next = store.release_scope();
        assert!(try_begin(&next) && !next.refused());
        let other = rusqlite::Connection::open(store.path()).unwrap();
        other.execute_batch("BEGIN IMMEDIATE").unwrap();
        let outside = store.release_scope();
        assert!(!try_begin(&outside));
        assert!(
            !outside.refused(),
            "an external writer has no local release"
        );
        other.execute_batch("ROLLBACK").unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_recording_begin_keeps_only_an_overlapping_journal_turn() {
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
        let begin = |wake: &mut NativeRecoveryWait| {
            wake.recording(|| {
                let mut c = store.try_connection()?;
                let tx = store.recording_immediate_transaction(&mut c)?;
                tx.rollback()
                    .map_err(|_| connect_protocol::Error::storage())
            })
        };
        let mut wake = NativeRecoveryWait::default();
        let (entered, running) = tokio::sync::oneshot::channel();
        let (release, hold) = std::sync::mpsc::channel();
        let job = writer
            .try_write(move |_| {
                entered.send(()).unwrap();
                hold.recv_timeout(Duration::from_secs(5)).unwrap();
                Ok(())
            })
            .unwrap();
        running.await.unwrap();
        assert_eq!(begin(&mut wake).unwrap_err().code, "authority-busy");
        assert!(wake.blocked());
        // The attempt's own SQL release cannot end the journal turn's wait.
        assert!(poll_pending(&mut wake));
        release.send(()).unwrap();
        assert!(job.wait().await.is_ok());
        tokio::time::timeout(Duration::from_secs(5), wake.released())
            .await
            .unwrap();
        begin(&mut wake).unwrap();
        assert!(!wake.blocked());
        // Another writer gives no release event: still storage-unavailable.
        let other = rusqlite::Connection::open(store.path()).unwrap();
        other.execute_batch("BEGIN IMMEDIATE").unwrap();
        assert_eq!(begin(&mut wake).unwrap_err().code, "storage-unavailable");
        assert!(!wake.blocked());
        other.execute_batch("ROLLBACK").unwrap();
    }

    #[tokio::test]
    async fn an_attempts_own_later_release_never_wakes_it() {
        let signal = crate::wake::Signal::new();
        let busy = || Err::<(), _>(connect_protocol::Error::new("authority-busy", "held"));
        let mut wake = NativeRecoveryWait::default();
        for other in [false, true] {
            let refused = wake.recording(|| {
                let result = recheck(busy(), &signal, busy);
                if other {
                    std::thread::scope(|scope| scope.spawn(|| signal.notify()).join()).unwrap();
                }
                // Partial custody of the refused attempt is dropped last.
                signal.notify();
                signal.notify();
                result
            });
            assert!(refused.is_err() && wake.blocked());
            assert_eq!(poll_pending(&mut wake), !other);
        }
        // The wakeup its own releases consumed does not lose a later one.
        assert!(wake
            .recording(|| {
                let result = recheck(busy(), &signal, busy);
                signal.notify();
                result
            })
            .is_err());
        assert!(poll_pending(&mut wake));
        signal.notify();
        tokio::time::timeout(std::time::Duration::from_secs(5), wake.released())
            .await
            .unwrap();
        assert!(!wake.blocked());
    }

    #[test]
    fn a_release_between_the_refusal_and_the_recheck_is_kept() {
        let signal = crate::wake::Signal::new();
        let mut wake = NativeRecoveryWait::default();
        let refused: Result<()> = wake.recording(|| {
            recheck(
                Err(connect_protocol::Error::new("authority-busy", "held")),
                &signal,
                || {
                    // The holder releases after arming, before the park.
                    std::thread::scope(|s| {
                        s.spawn(|| signal.notify());
                    });
                    Err(connect_protocol::Error::new("authority-busy", "held again"))
                },
            )
        });
        assert!(refused.is_err());
        assert!(wake.blocked());
        assert!(
            !poll_pending(&mut wake),
            "the armed release must already be ready"
        );

        // An expired wait whose signal moved past `seen` retries at once.
        let seen = signal.seen();
        signal.notify();
        let refused: Result<()> = wake.recording(|| {
            expired(&signal, seen);
            Err(connect_protocol::Error::new("authority-busy", "expired"))
        });
        assert!(refused.is_err() && wake.blocked());
        assert!(!poll_pending(&mut wake));
        // A recording attempt nested in another restores the outer slot.
        let outer: Result<()> = wake.recording(|| {
            let mut inner = NativeRecoveryWait::default();
            let _ = inner.recording(|| Ok::<_, connect_protocol::Error>(()));
            changed();
            Err(connect_protocol::Error::new("authority-busy", "changed"))
        });
        assert!(outer.is_err() && wake.blocked());
        assert!(!recording());
    }

    #[test]
    fn dtmf_contention_closes_the_registration_gap_without_retrying_storage_failure() {
        let signal = crate::wake::Signal::new();
        let mut wake = NativeRecoveryWait::default();
        let mut attempts = 0;
        let acquired = wake
            .immediate(
                || signal.listen(),
                || {
                    attempts += 1;
                    if attempts == 1 {
                        signal.notify();
                        return Err(connect_protocol::Error::new("authority-busy", "held"));
                    }
                    Ok(42)
                },
            )
            .unwrap();
        assert_eq!(acquired, 42);
        assert_eq!(attempts, 2);
        assert!(!wake.blocked());

        let failure: Result<()> = wake.immediate(
            || panic!("unexpected subscription"),
            || {
                attempts += 1;
                Err(connect_protocol::Error::storage())
            },
        );
        assert_eq!(failure.unwrap_err(), connect_protocol::Error::storage());
        assert_eq!(attempts, 3);
        assert!(!wake.blocked());
    }

    #[tokio::test]
    async fn housekeeping_keeps_one_registration_parked_until_the_scan() {
        let owner = Arc::new(Source::default());
        let mut cursor = owner.listen();
        for _ in 0..1000 {
            {
                let mut waiting = std::pin::pin!(cursor.changed());
                std::future::poll_fn(|cx| {
                    assert!(std::future::Future::poll(waiting.as_mut(), cx).is_pending());
                    Poll::Ready(())
                })
                .await;
            }
            assert_eq!(owner.wake.total_listeners(), 1);
        }
        owner.committed();
        assert!(cursor.pending());
        cursor.begin_scan();
        assert_eq!(owner.wake.total_listeners(), 0);
        assert!(!cursor.pending());
    }

    #[tokio::test]
    async fn a_late_or_cancelled_waiter_cannot_consume_another_scans_work() {
        let owner = Arc::new(Source::default());
        let mut first = owner.listen();
        let mut other = owner.listen();
        let foreign = Arc::new(Source::default()).listen();
        first.begin_scan();
        {
            let mut waiting = std::pin::pin!(first.changed());
            std::future::poll_fn(|cx| {
                assert!(std::future::Future::poll(waiting.as_mut(), cx).is_pending());
                Poll::Ready(())
            })
            .await;
            owner.committed();
            // Drop this waiter while signalled. Neither cursor was advanced.
        }
        assert!(first.pending() && other.pending());
        assert!(!foreign.pending());
        let until = std::time::Duration::from_secs(1);
        tokio::time::timeout(until, first.changed()).await.unwrap();
        first.begin_scan();
        assert!(other.pending() && !first.pending());
        // Simulate a missed edge. Any later wait checks the generation
        // even when no listener observed an event.
        owner.generation.fetch_add(1, Ordering::Release);
        assert!(first.pending());
        other.begin_scan();
        assert!(!other.pending());
        assert!(first.pending());
    }

    #[tokio::test]
    async fn contended_sql_attempt_wakes_on_release_after_refusal_and_before_park() {
        let temp = tempfile::tempdir().unwrap();
        let store =
            Store::initialize(&temp.path().join("state.sqlite3"), Default::default()).unwrap();
        let held = store.connection().unwrap();
        let (result, mut wake) = Store::contended_attempt(|| store.try_connection().map(drop));
        assert_eq!(result.unwrap_err().code, "authority-busy");
        assert!(wake.blocked());
        assert!(poll_pending(&mut wake), "no release has happened yet");
        // Release between the refusal and the park: the armed listener keeps it.
        drop(held);
        tokio::time::timeout(std::time::Duration::from_secs(1), wake.released())
            .await
            .expect("a retained release wakes without reaching the deadline");
        let (result, wake) = Store::contended_attempt(|| store.try_connection().map(drop));
        result.unwrap();
        assert!(!wake.blocked());
        // Outside an attempt the nonblocking call is unchanged.
        let held = store.connection().unwrap();
        assert_eq!(store.try_connection().err().unwrap().code, "authority-busy");
        drop(held);
    }

    #[tokio::test]
    async fn contended_authority_attempt_ignores_its_own_earlier_sql_release() {
        let temp = tempfile::tempdir().unwrap();
        let store =
            Store::initialize(&temp.path().join("state.sqlite3"), Default::default()).unwrap();
        let read =
            crate::AuthorityScope::identity("contended", crate::AuthorityMode::Read).unwrap();
        let write =
            crate::AuthorityScope::identity("contended", crate::AuthorityMode::Write).unwrap();
        let held = store.try_acquire_authority(&[read]).unwrap();
        // Take and drop a SQL guard, then fail busy on authority: the attempt's
        // own release precedes the arm and is on another signal.
        let (result, mut wake) = Store::contended_attempt(|| {
            drop(store.try_connection()?);
            let granted = store.try_acquire_authority(std::slice::from_ref(&write))?;
            drop(store.try_connection()?);
            Ok(granted)
        });
        assert_eq!(result.unwrap_err().code, "authority-busy");
        assert!(wake.blocked());
        drop(store.connection().unwrap());
        assert!(
            poll_pending(&mut wake),
            "own SQL release must not wake an authority wait"
        );
        drop(held);
        tokio::time::timeout(std::time::Duration::from_secs(1), wake.released())
            .await
            .expect("the holder's release wakes the waiter");
        let (result, wake) =
            Store::contended_attempt(|| store.try_acquire_authority(std::slice::from_ref(&write)));
        drop(result.unwrap());
        assert!(!wake.blocked());
    }

    #[tokio::test]
    async fn contended_attempt_ignores_its_own_later_authority_release() {
        let temp = tempfile::tempdir().unwrap();
        let store =
            Store::initialize(&temp.path().join("state.sqlite3"), Default::default()).unwrap();
        let identity = |id, mode| crate::AuthorityScope::identity(id, mode).unwrap();
        let held = store
            .try_acquire_authority(&[identity("contended", crate::AuthorityMode::Read)])
            .unwrap();
        let mine = store
            .try_acquire_authority(&[identity("consumed", crate::AuthorityMode::Read)])
            .unwrap();
        let write = identity("contended", crate::AuthorityMode::Write);
        // A consumed read is dropped by the attempt after its refusal; that
        // guard release belongs to the attempt and must not wake its retry.
        let (result, mut wake) = Store::contended_attempt(|| {
            let consumed = mine;
            let granted = store.try_acquire_authority(std::slice::from_ref(&write));
            drop(consumed);
            granted
        });
        assert_eq!(result.unwrap_err().code, "authority-busy");
        assert!(wake.blocked());
        assert!(
            poll_pending(&mut wake),
            "own release must not wake the retry"
        );
        drop(held);
        tokio::time::timeout(std::time::Duration::from_secs(1), wake.released())
            .await
            .expect("the holder's release wakes the waiter");
    }

    /// Each refused attempt first takes and then drops a guard set of its own.
    /// Two waiters on one holder must not wake each other with those drops.
    #[tokio::test]
    async fn two_refused_waiters_never_wake_each_other_while_the_holder_stays() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let temp = tempfile::tempdir().unwrap();
        let store =
            Store::initialize(&temp.path().join("state.sqlite3"), Default::default()).unwrap();
        let identity = |id: &str, mode| crate::AuthorityScope::identity(id, mode).unwrap();
        let held = store
            .try_acquire_authority(&[identity("contended", crate::AuthorityMode::Read)])
            .unwrap();
        let attempts = [AtomicUsize::new(0), AtomicUsize::new(0)];
        let waiter = |index: usize| {
            let (store, attempts) = (&store, &attempts);
            let own = identity(["first", "second"][index], crate::AuthorityMode::Read);
            let wanted = identity("contended", crate::AuthorityMode::Write);
            async move {
                loop {
                    attempts[index].fetch_add(1, Ordering::Relaxed);
                    let (result, mut wake) = Store::contended_attempt(|| {
                        let _own = store.try_acquire_authority(std::slice::from_ref(&own))?;
                        store.try_acquire_authority(std::slice::from_ref(&wanted))
                    });
                    if result.map(drop).is_ok() {
                        return;
                    }
                    assert!(wake.blocked());
                    wake.released().await;
                    // Let the other waiter observe this wake before retrying.
                    tokio::task::yield_now().await;
                }
            }
        };
        let both = async { tokio::join!(waiter(0), waiter(1)) };
        tokio::pin!(both);
        tokio::select! { biased;
            _ = &mut both => panic!("admitted while the holder stayed"),
            _ = tokio::time::sleep(std::time::Duration::from_millis(300)) => {}
        }
        let spent = attempts
            .each_ref()
            .map(|count| count.load(Ordering::Relaxed));
        // Each waiter is woken only by the lock that refused it.
        assert_eq!(
            spent,
            [1, 1],
            "waiters woke each other: {spent:?} attempts under one holder"
        );
        drop(held);
        tokio::time::timeout(std::time::Duration::from_secs(5), &mut both)
            .await
            .expect("the holder's release admits both");
        // One retry each for the holder's release, and one more for the
        // waiter that the other's write then kept out.
        let spent = attempts.each_ref().map(|c| c.load(Ordering::Relaxed));
        assert!(spent.iter().sum::<usize>() <= 5, "{spent:?}");
    }

    #[test]
    fn contended_attempt_never_arms_for_a_failure_without_a_release_owner() {
        let (result, wake) =
            Store::contended_attempt::<()>(|| Err(connect_protocol::Error::storage()));
        assert_eq!(result.unwrap_err().code, "storage-unavailable");
        assert!(!wake.blocked());
        let (result, wake) = Store::contended_attempt::<()>(|| {
            Err(connect_protocol::Error::new(
                "authority-busy",
                "unowned refusal",
            ))
        });
        assert_eq!(result.unwrap_err().code, "authority-busy");
        assert!(!wake.blocked(), "only an exact lock can arm a wait");
    }
}
