//! A prepared media policy observes the same cancellation child for its lifetime.
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub(crate) struct PreparedPacketCancellation(CancellationToken);

impl PreparedPacketCancellation {
    pub(super) fn new(child: CancellationToken) -> Self {
        Self(child)
    }

    /// This child remains linked to the original Core preparation. Reading it
    /// neither creates another child nor takes its parent's registration lock.
    pub(crate) fn is_cancelled(&self) -> bool {
        self.0.is_cancelled()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::Future,
        sync::{mpsc, Arc, Mutex},
        task::{Context, Wake, Waker},
        time::Duration,
    };

    #[test]
    fn preparation_cancellation_preserves_original_and_external_ownership() {
        let external = CancellationToken::new();
        let original = external.child_token();
        let peer = external.child_token();
        let media = PreparedPacketCancellation::new(original.child_token());
        let peer_media = PreparedPacketCancellation::new(peer.child_token());
        let unrelated = PreparedPacketCancellation::new(CancellationToken::new());

        original.cancel();
        assert!(media.is_cancelled());
        assert!(!peer_media.is_cancelled());
        external.cancel();
        assert!(peer_media.is_cancelled());
        assert!(!unrelated.is_cancelled());
        assert!(PreparedPacketCancellation::new(original.child_token()).is_cancelled());
    }

    struct HeldWake {
        entered: mpsc::SyncSender<()>,
        release: Mutex<mpsc::Receiver<()>>,
    }

    impl Wake for HeldWake {
        fn wake(self: Arc<Self>) {
            self.entered.send(()).unwrap();
            self.release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(4))
                .unwrap();
        }
    }

    #[test]
    fn packet_observation_continues_while_parent_wakes_a_different_child() {
        let original = CancellationToken::new();
        let media = PreparedPacketCancellation::new(original.child_token());
        let (entered, held) = mpsc::sync_channel(1);
        let (release, released) = mpsc::channel();
        // Register another child last. tokio-util wakes it while holding the
        // parent node during cancellation. The media child still owns its node.
        let mut other = Box::pin(original.child_token().cancelled_owned());
        let wake = Waker::from(Arc::new(HeldWake {
            entered,
            release: Mutex::new(released),
        }));
        assert!(other
            .as_mut()
            .poll(&mut Context::from_waker(&wake))
            .is_pending());
        std::thread::scope(|scope| {
            scope.spawn(|| original.cancel());
            held.recv_timeout(Duration::from_secs(2)).unwrap();
            let (sent, observed) = mpsc::channel();
            let media = &media;
            scope.spawn(move || sent.send(media.is_cancelled()).unwrap());
            let during = observed.recv_timeout(Duration::from_secs(2));
            // Always release the owner before evaluating the assertion.
            release.send(()).unwrap();
            assert!(during.is_ok(), "packet observation waited for parent wake");
        });
        assert!(media.is_cancelled());
    }
}
