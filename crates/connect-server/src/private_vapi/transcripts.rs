//! Ordered bounded final callbacks. A busy journal writer must not stop the
//! media loop from delivering the audio needed to complete native bootstrap.
use super::*;
use std::collections::VecDeque;
const LIMIT: usize = 32;
const BYTES: usize = 1024 * 1024;
#[derive(Clone)]
struct Entry {
    source: String,
    role: String,
    body: String,
}
type Writer = Arc<dyn Fn(Entry) -> JoinHandle<Result<()>> + Send + Sync>;
pub(super) struct Archive {
    entries: VecDeque<Entry>,
    bytes: usize,
    pending: Option<JoinHandle<Result<()>>>,
    writer: Writer,
    failed: Option<Error>,
    /// Ends a parked write wait at stop or the finish deadline.
    withdraw: CancellationToken,
}
impl Archive {
    pub fn new(
        store: Arc<Store>,
        context: PrivateProviderContext,
        receipt: Arc<PrivateProviderApplied>,
    ) -> Self {
        let withdraw = CancellationToken::new();
        let parked = withdraw.clone();
        let mut archive = Self::with_writer(Arc::new(move |entry| {
            let s = store.clone();
            let c = context.clone();
            let p = receipt.clone();
            let parked = parked.clone();
            // The writer retains this callback through release or storage progress.
            tokio::spawn(async move {
                crate::store_wait::settle(&s, &parked, None, || {
                    let (s, c, p, entry) = (s.clone(), c.clone(), p.clone(), entry.clone());
                    move || {
                        s.try_record_private_provider_transcript(
                            &c,
                            &p,
                            &entry.source,
                            &entry.role,
                            "final",
                            &entry.body,
                        )
                        .map(|_| ())
                    }
                })
                .await
            })
        }));
        archive.withdraw = withdraw;
        archive
    }
    fn with_writer(writer: Writer) -> Self {
        Self {
            entries: VecDeque::new(),
            bytes: 0,
            pending: None,
            writer,
            failed: None,
            withdraw: CancellationToken::new(),
        }
    }
    pub fn push(&mut self, source: String, role: String, body: String) -> Result<()> {
        let size = source
            .len()
            .saturating_add(role.len())
            .saturating_add(body.len());
        if self.entries.len() >= LIMIT || self.bytes.saturating_add(size) > BYTES {
            return Err(problem("private-transcript-capacity"));
        }
        self.bytes += size;
        self.entries.push_back(Entry { source, role, body });
        self.start();
        Ok(())
    }
    fn start(&mut self) {
        if self.pending.is_none() && self.failed.is_none() {
            if let Some(entry) = self.entries.front() {
                self.pending = Some((self.writer)(entry.clone()));
            }
        }
    }
    async fn completed(&mut self) -> Result<()> {
        let Some(work) = self.pending.take() else {
            return Ok(());
        };
        self.settle(work.await)
    }
    fn settle(
        &mut self,
        joined: std::result::Result<Result<()>, tokio::task::JoinError>,
    ) -> Result<()> {
        // A lost task may already have written the original. Keep that
        // uncertainty terminal for this queue, including the finish path.
        match joined.unwrap_or_else(|_| Err(problem("private-transcript-unconfirmed"))) {
            Ok(()) => {
                let entry = self.entries.pop_front().ok_or_else(Error::storage)?;
                self.bytes -= entry.source.len() + entry.role.len() + entry.body.len();
                Ok(())
            }
            Err(e) => {
                self.failed = Some(e.clone());
                Err(e)
            }
        }
    }
    /// Await by reference so losing a media select leaves the exact writer
    /// in custody. Only a completed writer can start its successor.
    pub async fn ready(&mut self) -> Result<()> {
        let Some(work) = self.pending.as_mut() else {
            return std::future::pending().await;
        };
        let joined = work.await;
        self.pending = None;
        self.settle(joined)?;
        self.start();
        Ok(())
    }
    /// Release media reads first, then drain admitted Store work before provider
    /// cleanup. Cancellation never detaches an admitted write or starts a new
    /// one; uncommitted queued callbacks are explicitly unconfirmed.
    pub async fn finish(mut self, stop: &CancellationToken) -> Result<()> {
        let until = tokio::time::Instant::now() + RECORDING_BUDGET;
        loop {
            if let Some(pending) = self.pending.as_mut() {
                let joined = tokio::select! {biased;
                    joined = pending => Some(joined),
                    _ = stop.cancelled() => None,
                    _ = tokio::time::sleep_until(until) => None,
                };
                match joined {
                    Some(joined) => {
                        self.pending = None;
                        self.settle(joined)?;
                    }
                    None => {
                        // Withdraw a parked wait, but join an admitted write.
                        self.withdraw.cancel();
                        self.completed().await?;
                    }
                }
            }
            if let Some(e) = self.failed {
                return Err(e);
            }
            if self.entries.is_empty() {
                return Ok(());
            }
            if self.withdraw.is_cancelled()
                || stop.is_cancelled()
                || tokio::time::Instant::now() >= until
            {
                self.withdraw.cancel();
                return Err(problem("private-transcript-unconfirmed"));
            }
            self.start();
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Mutex,
    };
    #[tokio::test]
    async fn pending_archive_does_not_block_media_ticks_and_preserves_order_and_capacity() {
        let permits = Arc::new(tokio::sync::Semaphore::new(0));
        let saved = Arc::new(Mutex::new(Vec::new()));
        let p = permits.clone();
        let output = saved.clone();
        let mut archive = Archive::with_writer(Arc::new(move |entry| {
            let p = p.clone();
            let output = output.clone();
            tokio::spawn(async move {
                let _permit = p.acquire().await.unwrap();
                output.lock().unwrap().push(entry.source);
                Ok(())
            })
        }));
        for n in 0..LIMIT {
            archive
                .push(
                    format!("source-{n}"),
                    "assistant".into(),
                    "actual final".into(),
                )
                .unwrap();
        }
        assert_eq!(
            archive
                .push("overflow".into(), "assistant".into(), "unconfirmed".into())
                .unwrap_err()
                .code,
            "private-transcript-capacity"
        );
        tokio::time::timeout(Duration::from_millis(100), async {
            for _ in 0..10 {
                use futures_util::FutureExt;
                assert!(archive.ready().now_or_never().is_none());
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("media ticks blocked behind journal writer");
        assert!(saved.lock().unwrap().is_empty());
        permits.add_permits(1);
        archive.finish(&CancellationToken::new()).await.unwrap();
        assert_eq!(
            *saved.lock().unwrap(),
            (0..LIMIT)
                .map(|n| format!("source-{n}"))
                .collect::<Vec<_>>()
        );
    }
    #[tokio::test]
    async fn archive_retries_same_callback_only_after_busy_store_result() {
        let attempts = Arc::new(Mutex::new(Vec::new()));
        use connect_store::{AuthorityMode, AuthorityScope};
        let root = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::initialize(
                &root.path().join("store.sqlite"),
                connect_protocol::Limits::default(),
            )
            .unwrap(),
        );
        let held = store
            .try_acquire_authority(&[
                AuthorityScope::identity("transcript", AuthorityMode::Read).unwrap()
            ])
            .unwrap();
        let write = AuthorityScope::identity("transcript", AuthorityMode::Write).unwrap();
        let waiting = Arc::new(tokio::sync::Notify::new());
        let notify = waiting.clone();
        let recorded = attempts.clone();
        let mut archive = Archive::with_writer(Arc::new(move |entry| {
            let recorded = recorded.clone();
            let notify = notify.clone();
            let write = write.clone();
            let store = store.clone();
            tokio::spawn(async move {
                crate::store_wait::until_released(&CancellationToken::new(), None, || {
                    let store = store.clone();
                    let write = write.clone();
                    let notify = notify.clone();
                    let recorded = recorded.clone();
                    let source = entry.source.clone();
                    move || {
                        recorded.lock().unwrap().push(source);
                        let result = store.try_acquire_authority(&[write]).map(drop);
                        notify.notify_one();
                        result
                    }
                })
                .await
            })
        }));
        archive
            .push(
                "same-logical-callback".into(),
                "assistant".into(),
                "actual final".into(),
            )
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), waiting.notified())
            .await
            .unwrap();
        assert_eq!(attempts.lock().unwrap().len(), 1);
        drop(held);
        archive.finish(&CancellationToken::new()).await.unwrap();
        assert_eq!(
            *attempts.lock().unwrap(),
            vec!["same-logical-callback", "same-logical-callback"]
        );
    }
    #[tokio::test]
    async fn failed_writer_keeps_the_original_unconfirmed_without_queue_resubmission() {
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let mut archive = Archive::with_writer(Arc::new(move |entry| {
            assert_eq!(entry.source, "original");
            count.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move { Err(Error::storage()) })
        }));
        for source in ["original", "queued"] {
            archive
                .push(source.into(), "assistant".into(), "final".into())
                .unwrap();
        }
        assert_eq!(
            archive.ready().await.unwrap_err().code,
            "storage-unavailable"
        );
        assert_eq!(archive.entries.front().unwrap().source, "original");
        let error = archive.finish(&CancellationToken::new()).await.unwrap_err();
        assert_eq!(error.code, "storage-unavailable");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn cancellation_drains_admitted_write_and_does_not_start_queued_callback() {
        let permits = Arc::new(tokio::sync::Semaphore::new(0));
        let p = permits.clone();
        let started = Arc::new(AtomicUsize::new(0));
        let count = started.clone();
        let mut archive = Archive::with_writer(Arc::new(move |_| {
            count.fetch_add(1, Ordering::SeqCst);
            let p = p.clone();
            tokio::spawn(async move {
                let _permit = p.acquire().await.unwrap();
                Ok(())
            })
        }));
        for source in ["admitted", "queued"] {
            archive
                .push(source.into(), "assistant".into(), "final".into())
                .unwrap();
        }
        let stop = CancellationToken::new();
        stop.cancel();
        let finishing = tokio::spawn(async move { archive.finish(&stop).await });
        tokio::task::yield_now().await;
        assert!(!finishing.is_finished(), "admitted writer was detached");
        assert_eq!(started.load(Ordering::SeqCst), 1);
        permits.add_permits(1);
        assert_eq!(
            finishing.await.unwrap().unwrap_err().code,
            "private-transcript-unconfirmed"
        );
        assert_eq!(started.load(Ordering::SeqCst), 1);
    }
}
