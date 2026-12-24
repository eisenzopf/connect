//! Hold one real watcher read on the exact identity while a try-writer
//! runs once. The watcher reads only when a route needs it, so the caller
//! prompts one. Neither edge injects a lock conflict or changes a media grant.
use super::{AuthorityScope, Manager};
use std::{
    sync::{mpsc::sync_channel, Arc, Mutex},
    time::Duration,
};

#[derive(Clone, Copy)]
pub(crate) enum Phase {
    // Stages 0 through 4 are used by the file identity probes.
    Admission = 5,
    Resource = 6,
}

impl Manager {
    pub(crate) fn during_watcher_read<T>(
        &self,
        scope: &AuthorityScope,
        phase: Phase,
        prompt: impl FnOnce(),
        action: impl FnOnce() -> T,
    ) -> T {
        let key = self.name(&(scope.kind, scope.id.clone())).unwrap();
        let (arrived, ready) = sync_channel(1);
        let (release, wait) = sync_channel(0);
        let wait = Mutex::new(wait);
        let limit = Duration::from_secs(3);
        let mut slot = self.file_identity_probe.lock().unwrap();
        assert!(slot.is_none());
        *slot = Some(Arc::new(move |name, at| {
            if at == phase as u8
                && name == key
                && std::thread::current().name() == Some("connect-media-auth")
                && arrived.send(()).is_ok()
            {
                let _ = wait.lock().unwrap().recv_timeout(limit);
            }
        }));
        drop(slot);
        prompt();
        ready.recv_timeout(limit).unwrap();
        self.file_identity_probe.lock().unwrap().take();
        let result = action();
        // A timed out watcher cannot count as a held guard.
        release.send(()).unwrap();
        result
    }
}
