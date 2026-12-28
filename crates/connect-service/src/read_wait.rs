//! A read that was refused because its conversation is being changed waits
//! for the end of that change and is then taken again.
//!
//! The caller has given back everything of the refused read: its Store
//! authority, its reader and its transaction. Nothing is held during the
//! wait, so no command and no save waits for a reader, and the next try
//! takes fresh rights. The wait is for a notice of the conversation, never
//! for a timer, and all tries share one limit. After the limit, or when
//! waiting cannot help, the caller answers the refusal it has.
use crate::canonical_runtime::Runtime;
use crate::session_runtime::membership_journal::host::ReadState;
use connect_store::ReadRefusal;
use tokio::time::Instant;

pub(crate) struct ReadWait {
    began: Instant,
    limit: Instant,
    planned_again: bool,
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
            planned_again: false,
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
        let runtime = match (refusal, runtime, self.reader.take()) {
            // Every metadata reader was in use by other reads. One that is
            // returned is enough for the next try.
            (ReadRefusal::ReadersInUse, _, Some(returned)) => {
                self.tries += 1;
                return tokio::time::timeout_at(self.limit, returned).await.is_ok();
            }
            (ReadRefusal::ReadersInUse, _, None) | (_, None, _) => return false,
            (_, Some(runtime), _) => runtime,
        };
        self.tries += 1;
        let again = match refusal {
            ReadRefusal::ReadersInUse => false,
            // The plan was made from sources that changed before the
            // transaction. A new plan is fresh. If that one is refused the
            // same way, something is still changing: wait for its notice.
            ReadRefusal::SourcesChanged if !self.planned_again => {
                self.planned_again = true;
                Instant::now() < self.limit
            }
            ReadRefusal::SourcesChanged => {
                tokio::time::timeout_at(self.limit, runtime.read_changes(conversation))
                    .await
                    .is_ok()
            }
            ReadRefusal::SessionChange => loop {
                match tokio::time::timeout_at(self.limit, runtime.read_settles(conversation)).await
                {
                    Ok(ReadState::Ready) => break true,
                    Ok(ReadState::Changing) => {}
                    Ok(ReadState::Unready) | Err(_) => break false,
                }
            },
        };
        if !again {
            tracing::info!(
                target: "connect_service::read_wait",
                tries = self.tries,
                waited_ms = self.began.elapsed().as_millis() as u64,
                ?refusal,
                "A read stays refused as busy"
            );
        }
        again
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
