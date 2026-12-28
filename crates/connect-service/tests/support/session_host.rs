//! The Session host a server installs, for programs that drive the Store's
//! own commands from plain threads. A Store alone refuses every Session
//! command; the installed runtime decides them and the Store records them.
use connect_service::Service;
use connect_store::Store;
use std::sync::Arc;

pub struct SessionHost {
    service: Option<Arc<Service>>,
    runtime: Option<tokio::runtime::Runtime>,
}

impl SessionHost {
    /// Install the canonical runtime on its own worker threads and load the
    /// recorded memberships, as a server does before it accepts a peer.
    pub fn start(store: &Arc<Store>) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let service = {
            let _entered = runtime.enter();
            let service = Service::new(store.clone());
            service.install_canonical_runtime().unwrap();
            service
        };
        runtime
            .block_on(service.activate_session_journal())
            .unwrap();
        Self {
            service: Some(service),
            runtime: Some(runtime),
        }
    }
}

impl SessionHost {
    /// Model the loss of the serving process: the workers stop where they
    /// are and nothing is drained, ended or released in order.
    #[allow(dead_code)]
    pub fn lose(mut self) {
        let (service, runtime) = (self.service.take(), self.runtime.take());
        if let Some(runtime) = runtime {
            runtime.shutdown_timeout(std::time::Duration::from_secs(5));
        }
        drop(service);
    }
}

impl Drop for SessionHost {
    /// Stop the runtime's workers and release its hold on the Store, so a
    /// program can reopen the same installation.
    fn drop(&mut self) {
        let (Some(service), Some(runtime)) = (self.service.take(), self.runtime.take()) else {
            return;
        };
        let _ = runtime.block_on(service.drain_canonical_runtime());
        drop(service);
        runtime.shutdown_timeout(std::time::Duration::from_secs(5));
    }
}
