//! Ends a dedicated media executor from async shutdown code.

/// Join an executor's threads off the async scheduler. A stopping scheduler
/// drops this closure on an async worker without running it, so the closure
/// must never own a bare runtime.
pub fn join(runtime: tokio::runtime::Runtime) -> tokio::task::JoinHandle<()> {
    struct Owned(Option<tokio::runtime::Runtime>);
    impl Drop for Owned {
        fn drop(&mut self) {
            if let Some(runtime) = self.0.take() {
                runtime.shutdown_background();
            }
        }
    }
    let owned = Owned(Some(runtime));
    tokio::task::spawn_blocking(move || {
        let mut owned = owned;
        drop(owned.0.take());
    })
}

#[cfg(test)]
mod tests {
    use super::join;

    #[test]
    fn a_join_on_a_stopped_scheduler_is_cancelled_without_a_panic() {
        let stopped = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let scheduler = stopped.handle().clone();
        stopped.shutdown_background();
        let live = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        live.block_on(async {
            let executor = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .build()
                .unwrap();
            let joining = {
                let _entered = scheduler.enter();
                join(executor)
            };
            let error = joining.await.unwrap_err();
            assert!(
                error.is_cancelled(),
                "the executor was dropped in async code: {error}"
            );
        });
    }
}
