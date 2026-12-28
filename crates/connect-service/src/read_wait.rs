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
        let Some(refusal) = ReadRefusal::of(error) else {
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
    async fn settled(limit: Instant, runtime: &Runtime, conversation: &str) -> bool {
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
}
