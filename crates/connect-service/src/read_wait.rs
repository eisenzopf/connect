//! A read that was refused because its conversation is being changed waits
//! for the end of that change and is then taken again.
//!
//! Except in a signed read's handler (see `beside_lease`), the caller has
//! given back everything of the refused read: its Store
//! authority, its reader and its transaction. Nothing is held during the
//! wait, so no command and no save waits for a reader, and the next try
//! takes fresh rights. The wait is for a notice of the conversation, never
//! for a timer, and all tries share one limit. After the limit, or when
//! waiting cannot help, the caller answers the refusal it has.
use crate::canonical_runtime::Runtime;
use crate::session_runtime::membership_journal::host::ReadState;
use connect_store::ReadRefusal;
use tokio::time::Instant;

/// New plans of a read whose sources changed in a quiet conversation.
const PLANS: u8 = 3;
/// The whole wait of a signed read in its handler.
const BESIDE_LEASE: std::time::Duration = std::time::Duration::from_millis(250);

/// Who knows when a conversation's change ends.
pub(crate) trait Settles: Sync {
    /// The state of the conversation, at once when it is quiet or cannot
    /// be read here, and otherwise once the change under way has ended.
    fn read_settles(
        &self,
        conversation: &str,
    ) -> impl std::future::Future<Output = ReadState> + Send;

    /// Returns once no published cut of the conversation waits for the
    /// save of its outcome, at once when none does.
    fn publications_settle(
        &self,
        conversation: &str,
    ) -> impl std::future::Future<Output = ()> + Send;
}

impl Settles for Runtime {
    fn read_settles(
        &self,
        conversation: &str,
    ) -> impl std::future::Future<Output = ReadState> + Send {
        Runtime::read_settles(self, conversation)
    }

    fn publications_settle(
        &self,
        conversation: &str,
    ) -> impl std::future::Future<Output = ()> + Send {
        Runtime::publications_settle(self, conversation)
    }
}

/// A read that met a device move between its switch and the save of its
/// outcome. The Session's published connections are not readable then.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Publication {
    /// A cut waits for the save of its outcome.
    Uncommitted,
    /// A cut was staged or settled between the read's two looks.
    Changed,
}

impl Publication {
    fn of(error: &connect_protocol::Error) -> Option<Self> {
        use crate::session_runtime::publications::{CHANGED, UNCOMMITTED};
        match (error.code.as_str(), error.message.as_str()) {
            ("unavailable", UNCOMMITTED) => Some(Self::Uncommitted),
            ("unavailable", CHANGED) => Some(Self::Changed),
            _ => None,
        }
    }
}

pub(crate) struct ReadWait {
    began: Instant,
    limit: Instant,
    plans: u8,
    tries: u32,
    reader: Option<std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>>,
}

impl ReadWait {
    /// At most two seconds from the first try, or the request's own
    /// deadline if that is earlier.
    pub(crate) fn until(deadline: Instant) -> Self {
        let began = Instant::now();
        Self {
            began,
            limit: deadline.min(began + std::time::Duration::from_secs(2)),
            plans: 0,
            tries: 0,
            reader: None,
        }
    }

    /// For a signed read in its handler. The caller's admission cannot be
    /// given back there, and it keeps shared locks on the conversation and
    /// on every member the read may see. A revocation or a removal needs
    /// those exclusively, so this wait is short: a quarter of a second in
    /// all, and never past the end of the lease. Sources that changed are
    /// planned again like any other read's: a save that was under way or
    /// crossed the page has passed by then. Where the admission itself no
    /// longer covers the page, the few new plans are refused at once and
    /// the caller answers that refusal.
    pub(crate) fn beside_lease(lease_ends: Instant) -> Self {
        let began = Instant::now();
        Self {
            began,
            limit: lease_ends.min(began + BESIDE_LEASE),
            plans: 0,
            tries: 0,
            reader: None,
        }
    }

    /// Call before every try: a metadata reader returned from now on is
    /// noticed, also when it comes back before the try is refused.
    pub(crate) fn before(&mut self, store: &connect_store::Store) {
        self.reader = Some(Box::pin(store.snapshot_reader_returned()));
    }

    /// Whether to take the refused read again. Returns once the reason of
    /// the refusal has passed.
    pub(crate) async fn again(
        &mut self,
        runtime: Option<&Runtime>,
        conversation: &str,
        error: &connect_protocol::Error,
    ) -> bool {
        self.again_beside(runtime, conversation, error).await
    }

    async fn again_beside<S: Settles>(
        &mut self,
        runtime: Option<&S>,
        conversation: &str,
        error: &connect_protocol::Error,
    ) -> bool {
        if let Some(met) = Publication::of(error) {
            return self.publication(runtime, conversation, met).await;
        }
        let Some(refusal) = ReadRefusal::of(error) else {
            // A read that was taken again and then ended with another
            // error: its code and the closed label of its message, never
            // the message itself.
            if self.tries != 0 {
                tracing::info!(
                    target: "connect_service::read_wait",
                    tries = self.tries,
                    waited_ms = self.began.elapsed().as_millis() as u64,
                    code = error.code.as_str(),
                    leaf = crate::peer_authority::unavailable::leaf(error.message.as_str()),
                    "A read that was taken again ended with another error"
                );
            }
            return false;
        };
        // Nothing is tried again after the limit, also when the reason of
        // the refusal has already passed: a waiting future that is ready
        // would otherwise win against its own deadline at every turn.
        if Instant::now() >= self.limit {
            self.tries += 1;
            self.stays(refusal);
            return false;
        }
        let runtime = match (refusal, runtime, self.reader.take()) {
            // Every metadata reader was in use by other reads. One that is
            // returned is enough for the next try.
            (ReadRefusal::ReadersInUse, _, Some(returned)) => {
                self.tries += 1;
                let again = tokio::time::timeout_at(self.limit, returned).await.is_ok();
                if !again {
                    self.stays(refusal);
                }
                return again;
            }
            (ReadRefusal::ReadersInUse, _, None) | (_, None, _) => return false,
            (_, Some(runtime), _) => runtime,
        };
        self.tries += 1;
        let again = match refusal {
            ReadRefusal::ReadersInUse => false,
            // The plan was made from sources that changed before the
            // transaction, and a new plan is fresh. While the conversation
            // is being changed the next plan waits for the end of that.
            // Once it is quiet a new plan is made at once, a fixed number
            // of times, so a change that already ended is never waited for.
            ReadRefusal::SourcesChanged => {
                Self::settled(self.limit, runtime, conversation).await && {
                    self.plans += 1;
                    self.plans <= PLANS
                }
            }
            ReadRefusal::SessionChange => Self::settled(self.limit, runtime, conversation).await,
        };
        if !again {
            self.stays(refusal);
        }
        again
    }

    /// The read met a move's published cut whose outcome is not saved yet.
    /// It waits for the notice that the conversation's cuts are settled,
    /// never for a timer, and is then taken again. A cut that changed
    /// between two looks is read again at once, a fixed number of times.
    async fn publication<S: Settles>(
        &mut self,
        runtime: Option<&S>,
        conversation: &str,
        met: Publication,
    ) -> bool {
        self.tries += 1;
        let again = match runtime {
            _ if Instant::now() >= self.limit => false,
            None => false,
            Some(runtime) => {
                let settled = runtime.publications_settle(conversation);
                tokio::time::timeout_at(self.limit, settled).await.is_ok() && {
                    self.plans += u8::from(met == Publication::Changed);
                    self.plans <= PLANS
                }
            }
        };
        if !again {
            // The answer of this read is a 503 that names no cause. Say here
            // which one it was, by a closed label.
            tracing::info!(
                target: "connect_service::read_wait",
                tries = self.tries,
                waited_ms = self.began.elapsed().as_millis() as u64,
                refusal = ?met,
                "A read stays refused because a move's outcome is not saved"
            );
        }
        again
    }

    fn stays(&self, refusal: ReadRefusal) {
        tracing::info!(
            target: "connect_service::read_wait",
            tries = self.tries,
            waited_ms = self.began.elapsed().as_millis() as u64,
            ?refusal,
            "A read stays refused as busy"
        );
    }

    /// Wait until no change of the conversation is under way. A quiet
    /// conversation answers at once.
    async fn settled<S: Settles>(limit: Instant, runtime: &S, conversation: &str) -> bool {
        loop {
            match tokio::time::timeout_at(limit, runtime.read_settles(conversation)).await {
                Ok(ReadState::Ready) => break true,
                Ok(ReadState::Changing) => {}
                Ok(ReadState::Unready) | Err(_) => break false,
            }
        }
    }

    /// Say how long a read that was refused at first took in the end.
    pub(crate) fn taken(&self) {
        if self.tries != 0 {
            tracing::info!(
                target: "connect_service::read_wait",
                tries = self.tries,
                waited_ms = self.began.elapsed().as_millis() as u64,
                "A read was taken after its conversation's change"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn readers_in_use() -> connect_protocol::Error {
        connect_protocol::Error::new(
            "authority-busy",
            "Snapshot metadata readers are already in use",
        )
    }

    fn with_a_returned_reader(limit: Instant) -> ReadWait {
        let mut wait = ReadWait::beside_lease(limit);
        wait.reader = Some(Box::pin(std::future::ready(())));
        wait
    }

    /// A reader that is already returned earns another try before the limit
    /// and none after it.
    #[tokio::test(start_paused = true)]
    async fn nothing_is_tried_again_after_the_limit() {
        let error = readers_in_use();
        assert_eq!(
            connect_store::ReadRefusal::of(&error),
            Some(ReadRefusal::ReadersInUse)
        );
        let lease = Instant::now() + std::time::Duration::from_secs(30);
        let mut wait = with_a_returned_reader(lease);
        assert!(wait.again(None, "conversation", &error).await);

        tokio::time::advance(BESIDE_LEASE).await;
        wait.reader = Some(Box::pin(std::future::ready(())));
        assert!(!wait.again(None, "conversation", &error).await);
        assert_eq!(wait.tries, 2);
    }

    fn sources_changed() -> connect_protocol::Error {
        connect_protocol::Error::new(
            "authority-busy",
            "Read sources changed; retry the same cursor under fresh authority",
        )
    }

    /// A conversation in which no change is under way.
    struct Quiet;
    impl Settles for Quiet {
        async fn read_settles(&self, _: &str) -> ReadState {
            ReadState::Ready
        }
        async fn publications_settle(&self, _: &str) {}
    }

    /// A conversation whose change does not end.
    struct Changing;
    impl Settles for Changing {
        async fn read_settles(&self, _: &str) -> ReadState {
            std::future::pending().await
        }
        async fn publications_settle(&self, _: &str) {
            std::future::pending().await
        }
    }

    /// In a signed read's handler a read whose sources changed is planned
    /// again, a fixed number of times while the conversation is quiet.
    #[tokio::test(start_paused = true)]
    async fn a_signed_read_whose_sources_changed_is_planned_again_three_times() {
        let error = sources_changed();
        assert_eq!(ReadRefusal::of(&error), Some(ReadRefusal::SourcesChanged));
        let lease = Instant::now() + std::time::Duration::from_secs(30);
        let mut wait = ReadWait::beside_lease(lease);
        for plan in 1..=PLANS {
            assert!(
                wait.again_beside(Some(&Quiet), "conversation", &error)
                    .await,
                "plan {plan}"
            );
        }
        assert!(
            !wait
                .again_beside(Some(&Quiet), "conversation", &error)
                .await
        );
        assert_eq!(
            Instant::now(),
            wait.began,
            "a quiet conversation was waited for"
        );
    }

    /// Beside a change that does not end it waits a quarter of a second and
    /// no longer, and plans nothing again after that.
    #[tokio::test(start_paused = true)]
    async fn a_signed_read_whose_sources_changed_stops_at_the_limit() {
        let error = sources_changed();
        let lease = Instant::now() + std::time::Duration::from_secs(30);
        let mut wait = ReadWait::beside_lease(lease);
        assert!(
            !wait
                .again_beside(Some(&Changing), "conversation", &error)
                .await
        );
        assert_eq!(wait.began.elapsed(), BESIDE_LEASE);
        assert!(
            !wait
                .again_beside(Some(&Quiet), "conversation", &error)
                .await
        );
    }

    fn uncommitted() -> connect_protocol::Error {
        use crate::session_runtime::publications::UNCOMMITTED;
        connect_protocol::Error::new("unavailable", UNCOMMITTED)
    }

    /// A conversation whose move is settled when the test says so.
    struct Settling(tokio::sync::Notify);
    impl Settles for Settling {
        async fn read_settles(&self, _: &str) -> ReadState {
            ReadState::Ready
        }
        async fn publications_settle(&self, _: &str) {
            self.0.notified().await
        }
    }

    /// A read that met a move whose outcome is not saved waits for the
    /// notice of that, not for a timer, and is then taken again.
    #[tokio::test(start_paused = true)]
    async fn a_read_beside_an_unsaved_move_waits_for_its_settlement() {
        let error = uncommitted();
        let move_of = std::sync::Arc::new(Settling(tokio::sync::Notify::new()));
        let seen = move_of.clone();
        let read = tokio::spawn(async move {
            let limit = Instant::now() + std::time::Duration::from_secs(30);
            let mut wait = ReadWait::until(limit);
            let again = wait
                .again_beside(Some(seen.as_ref()), "conversation", &error)
                .await;
            (again, wait.began.elapsed())
        });
        // The reader begins and waits before the clock moves.
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        tokio::time::advance(std::time::Duration::from_millis(700)).await;
        assert!(!read.is_finished(), "taken again before the settlement");
        move_of.0.notify_waiters();
        let (again, waited) = read.await.unwrap();
        assert!(again);
        assert_eq!(waited, std::time::Duration::from_millis(700));
    }

    /// Beside a move that is never settled it stops at the read's limit,
    /// and without a runtime nothing is waited for.
    #[tokio::test(start_paused = true)]
    async fn a_read_beside_an_unsaved_move_stops_at_the_limit() {
        let error = uncommitted();
        let lease = Instant::now() + std::time::Duration::from_secs(30);
        let mut wait = ReadWait::beside_lease(lease);
        assert!(
            !wait
                .again_beside(Some(&Changing), "conversation", &error)
                .await
        );
        assert_eq!(wait.began.elapsed(), BESIDE_LEASE);
        assert!(
            !wait
                .again_beside(Some(&Quiet), "conversation", &error)
                .await
        );
        let mut alone = ReadWait::beside_lease(lease);
        assert!(!alone.again(None, "conversation", &error).await);
    }
}
