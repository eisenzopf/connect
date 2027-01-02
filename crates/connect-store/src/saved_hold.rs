//! Test support: stop one saved change between its COMMIT and the moment the
//! Store knows what was saved. The routes that the change may touch are paused
//! for exactly that time.
use crate::Store;
use std::sync::{mpsc, Mutex};
use tokio::sync::oneshot;

#[derive(Default)]
pub(crate) struct Hold(Mutex<Option<Armed>>);
struct Armed {
    request: String,
    reached: oneshot::Sender<()>,
    go: mpsc::Receiver<()>,
}

impl Store {
    /// Hold the change `request` once, on the thread that saves it. The first
    /// part resolves when it is committed. Sending on, or dropping, the second
    /// lets it go on.
    #[doc(hidden)]
    pub fn hold_committed_change_for_test(
        &self,
        request: &str,
    ) -> (oneshot::Receiver<()>, mpsc::Sender<()>) {
        let (reached, committed) = oneshot::channel();
        let (release, go) = mpsc::channel();
        *self.saved_hold.0.lock().expect("saved hold") = Some(Armed {
            request: request.into(),
            reached,
            go,
        });
        (committed, release)
    }

    pub(crate) fn committed_change_for_test(&self, request: &str) {
        let armed = {
            let mut armed = self.saved_hold.0.lock().expect("saved hold");
            armed.take_if(|armed| armed.request == request)
        };
        if let Some(armed) = armed {
            let _ = armed.reached.send(());
            let _ = armed.go.recv();
        }
    }
}
