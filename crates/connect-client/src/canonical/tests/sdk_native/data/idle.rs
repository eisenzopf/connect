//! Manually arm the real SDK receive so unrelated work cannot re-poll it.
use super::*;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Wake, Waker};

#[derive(Default)]
struct Flag(AtomicBool);

impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

#[tokio::test]
async fn signed_connection_end_wakes_a_dormant_data_wait() {
    let (client, connection, reference, host, _) = ready(Case::Lifecycle).await;
    let stream = connection.stream_by_id("data".parse().unwrap());
    let receive = stream.receive_data(options());
    tokio::pin!(receive);
    let flag = Arc::new(Flag::default());
    let waker = Waker::from(flag.clone());
    tokio::time::pause();
    assert!(receive
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending());
    tokio::time::advance(Duration::from_millis(350)).await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert!(!flag.0.load(Ordering::Acquire), "idle receive woke itself");
    tokio::time::resume();
    connection
        .end(200, "normal-clearing".into(), None, mutation("data-end"))
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    assert!(
        flag.0.load(Ordering::Acquire),
        "connection.end did not wake the reader"
    );
    assert_eq!(receive.await.unwrap_err().kind, ErrorKind::Unsupported);
    client.recover(reference).status(options()).await.unwrap();
    close(client, host).await;
}
