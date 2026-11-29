//! One bounded executor for guarded conference audio and video across this host.
use connect_protocol::{Error, Result};
use tokio::{
    runtime::{Builder, Handle, Runtime},
    sync::Mutex,
    task::JoinHandle,
};

pub(crate) struct GuardedMediaExecutor {
    handle: Handle,
    // Read only at shutdown. Every conference owns its original task separately.
    lifecycle: Mutex<Lifecycle>,
}

struct Lifecycle {
    running: Option<Runtime>,
    joining: Option<JoinHandle<()>>,
    failed: bool,
}

impl GuardedMediaExecutor {
    pub(super) fn start() -> Result<Self> {
        let threads = std::thread::available_parallelism().map_or(1, |n| n.get().min(2));
        let runtime = Builder::new_multi_thread()
            .worker_threads(threads)
            .thread_name("connect-conference-media")
            .enable_time()
            .build()
            .map_err(|_| Error::storage())?;
        Ok(Self {
            handle: runtime.handle().clone(),
            lifecycle: Mutex::new(Lifecycle {
                running: Some(runtime),
                joining: None,
                failed: false,
            }),
        })
    }

    pub(super) fn handle(&self) -> Handle {
        self.handle.clone()
    }

    pub(crate) async fn join(&self) -> Result<()> {
        let mut state = self.lifecycle.lock().await;
        if let Some(runtime) = state.running.take() {
            state.joining = Some(tokio::task::spawn_blocking(move || drop(runtime)));
        }
        if let Some(joining) = state.joining.as_mut() {
            // A cancelled caller releases this lock and leaves the original join
            // in place. The next caller observes the same worker termination.
            state.failed = joining.await.is_err();
            state.joining = None;
        }
        if state.failed {
            return Err(Error::storage());
        }
        Ok(())
    }
}

impl Drop for Lifecycle {
    fn drop(&mut self) {
        // Partial host startup or abrupt owner drop can occur inside async code.
        if let Some(runtime) = self.running.take() {
            runtime.shutdown_background();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::mpsc, time::Duration};

    #[tokio::test(flavor = "current_thread")]
    async fn guarded_scheduler_runs_during_control_hold_and_joins_once() {
        let scheduler = GuardedMediaExecutor::start().unwrap();
        let (tx, rx) = mpsc::channel();
        let task = scheduler.handle().spawn(async move {
            tokio::time::sleep(Duration::from_millis(15)).await;
            tx.send(std::thread::current().name().unwrap().to_owned())
                .unwrap();
        });
        assert_eq!(
            rx.recv_timeout(Duration::from_millis(500)).unwrap(),
            "connect-conference-media"
        );
        task.await.unwrap();
        scheduler.join().await.unwrap();
        scheduler.join().await.unwrap();
        assert!(scheduler
            .handle()
            .spawn(async {})
            .await
            .unwrap_err()
            .is_cancelled());
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_host_join_keeps_original_scheduler_termination_for_retry() {
        struct Finalizer {
            entered: Option<tokio::sync::oneshot::Sender<()>>,
            release: std::sync::mpsc::Receiver<()>,
        }
        impl Drop for Finalizer {
            fn drop(&mut self) {
                self.entered.take().unwrap().send(()).unwrap();
                self.release.recv_timeout(Duration::from_secs(2)).unwrap();
            }
        }

        let scheduler = std::sync::Arc::new(GuardedMediaExecutor::start().unwrap());
        let (entered_tx, entered) = tokio::sync::oneshot::channel();
        let (release, release_rx) = mpsc::channel();
        let (started_tx, started) = tokio::sync::oneshot::channel();
        let worker = scheduler.handle().spawn(async move {
            let _original = Finalizer {
                entered: Some(entered_tx),
                release: release_rx,
            };
            started_tx.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        started.await.unwrap();
        let first = tokio::spawn({
            let scheduler = scheduler.clone();
            async move { scheduler.join().await }
        });
        tokio::time::timeout(Duration::from_secs(1), entered)
            .await
            .unwrap()
            .unwrap();
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        assert!(scheduler.lifecycle.lock().await.joining.is_some());
        release.send(()).unwrap();
        scheduler.join().await.unwrap();
        assert!(worker.await.unwrap_err().is_cancelled());
        assert!(scheduler.lifecycle.lock().await.joining.is_none());
    }
}
