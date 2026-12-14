//! Observe the worker without sending a request that could itself wake it.
use super::*;

async fn settle() {
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn a_live_idle_subscription_does_not_poll_the_signed_reader() {
    let (client, host, _) = client(Case::Close).await;
    let mut events = stream(&client, Some("base".parse().unwrap()), options());
    events.snapshot().await.unwrap();
    query(&client).await;
    tokio::time::pause();
    settle().await;
    let probe = events.source_probe();
    let before = probe();
    assert_eq!(before.0, 2, "reader and live caller");
    assert!(before.1 > 0);
    tokio::time::advance(Duration::from_millis(550)).await;
    settle().await;
    assert_eq!(probe(), before, "no traffic and the lease is still fresh");
    tokio::time::resume();
    query(&client).await;
    assert!(probe().1 > before.1, "the worker still handles control");
    events.close().await.unwrap();
    close(client, host).await;
}

#[derive(Clone, Copy)]
enum Detach {
    Close,
    Drop,
    Cancel,
}

async fn detached(how: Detach) {
    let (client, host, _) = client(Case::Close).await;
    let wait = options();
    let signal = wait.signal.clone();
    let mut events = stream(&client, Some("base".parse().unwrap()), wait);
    events.snapshot().await.unwrap();
    query(&client).await;
    tokio::time::pause();
    settle().await;
    let probe = events.source_probe();
    assert_eq!(probe().0, 2);
    let now = tokio::time::Instant::now();
    let expected = match how {
        Detach::Close => {
            events.close().await.unwrap();
            assert_eq!(events.cursor().unwrap().as_str(), "base");
            1
        }
        Detach::Cancel => {
            signal.cancel();
            assert_eq!(events.next().await.unwrap_err().kind, ErrorKind::Cancelled);
            assert_eq!(events.cursor().unwrap().as_str(), "base");
            1
        }
        Detach::Drop => {
            drop(events);
            0
        }
    };
    settle().await;
    assert_eq!(tokio::time::Instant::now(), now);
    assert_eq!(probe().0, expected, "the worker must release the original");
    tokio::time::resume();
    query(&client).await;
    close(client, host).await;
}

#[tokio::test]
async fn closing_an_idle_reader_detaches_before_another_control_or_timer() {
    detached(Detach::Close).await
}

#[tokio::test]
async fn cancelling_an_idle_reader_detaches_before_another_control_or_timer() {
    detached(Detach::Cancel).await
}

#[tokio::test]
async fn dropping_an_idle_reader_detaches_before_another_control_or_timer() {
    detached(Detach::Drop).await
}
