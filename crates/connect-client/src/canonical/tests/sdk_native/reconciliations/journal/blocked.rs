//! The signed child receipt arrives before its parent selector is observed.
use super::*;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Wake, Waker};

pub(super) async fn complete(
    writer: &mut quinn::SendStream,
    signer: &Sig9421Signer,
    request: &Envelope,
    reject: bool,
    revision: usize,
) {
    let mut result = selection();
    if reject {
        result["connection_id"] = json!("foreign-connection");
    }
    write(
        writer,
        signer,
        request,
        "operation.updated",
        json!({
            "operation_id":"selector","record_id":"opr_selector","command_type":"stream.subscribe",
            "expected_revision":1,"state":"completed","revision":revision,"result":result
        }),
        true,
    )
    .await;
    write(writer, signer, request, "ack", json!({}), true).await;
}

#[derive(Default)]
struct Flag(AtomicBool);
impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

#[derive(Clone, Copy)]
enum Edge {
    Idle,
    Completed,
    Malformed,
    Cancelled,
    Deadline,
    Closed,
}

async fn observe(edge: Edge) {
    let case = match edge {
        Edge::Malformed => Case::MalformedParent,
        _ => Case::PendingSelector,
    };
    let (client, c, selector, host, sent) = submitting(super::super::Case::Journal(case)).await;
    let wait = options();
    let signal = wait.signal.clone();
    let mut events = client
        .conversation_by_id("conv_one".parse().unwrap())
        .events(Some("journal-base".parse().unwrap()), wait);
    assert!(events.snapshot().await.unwrap().is_none());
    let mut next = Box::pin(events.next());
    tokio::select! {
        result = &mut next => panic!("advanced before signed operation read: {result:?}"),
        _ = sent.notified() => (),
    }
    // The original operation.get ACK precedes this signed read on one
    // ordered stream. Biased polling gives next() the completed child.
    tokio::select! { biased;
        result = &mut next => panic!("advanced without the parent: {result:?}"),
        status = selector.status(options()) => assert_eq!(status.unwrap().state, sdk::OperationState::Accepted),
    }
    assert!(c.native_reconciliation().unwrap().is_none());
    let flag = Arc::new(Flag::default());
    let waker = Waker::from(flag.clone());
    tokio::time::pause();
    assert!(next
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending());
    match edge {
        Edge::Idle => {
            tokio::time::advance(Duration::from_millis(80)).await;
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
            assert!(
                !flag.0.load(Ordering::Acquire),
                "parked catch-up polled itself"
            );
            drop(next);
        }
        Edge::Malformed => {
            tokio::time::resume();
            assert_eq!(
                selector.status(options()).await.unwrap_err().kind,
                sdk::ErrorKind::Protocol
            );
            // Force a local recheck independently of the worker wake. A
            // mismatched completion cannot have published a parent grant.
            assert!(
                next.as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending(),
                "malformed parent released the child"
            );
            assert!(c.native_reconciliation().unwrap().is_none());
            assert_eq!(
                c.native_negotiation()
                    .unwrap()
                    .unwrap()
                    .stream_revision
                    .get(),
                1
            );
            flag.0.store(false, Ordering::Release);
            selector.wait(options()).await.unwrap();
            assert!(flag.0.load(Ordering::Acquire));
            let fact = next.await.unwrap().unwrap();
            assert_eq!(fact.cursor.as_str(), "journal-after");
            assert_eq!(
                c.native_reconciliation().unwrap().unwrap().phase,
                Phase::Recorded
            );
            assert_eq!(
                c.native_negotiation()
                    .unwrap()
                    .unwrap()
                    .stream_revision
                    .get(),
                3
            );
            assert_eq!(events.cursor().unwrap().as_str(), "journal-after");
            events.close().await.unwrap();
            close(client, host).await;
            return;
        }
        Edge::Completed => {
            // Keep virtual time fixed while the loopback peer writes a real
            // signed status. No timer is allowed to re-poll the child.
            let mut status = Box::pin(selector.wait(options()));
            let limit = std::time::Instant::now() + Duration::from_secs(3);
            let now = tokio::time::Instant::now();
            loop {
                tokio::select! {biased;
                    result = &mut status => { result.unwrap(); break; },
                    _ = tokio::task::yield_now() => assert!(std::time::Instant::now() < limit),
                }
            }
            assert_eq!(tokio::time::Instant::now(), now);
            assert!(
                flag.0.load(Ordering::Acquire),
                "the original owner did not wake"
            );
            let fact = next.await.unwrap().unwrap();
            assert_eq!(fact.event_id, "durable-operation-event");
            assert_eq!(fact.cursor.as_str(), "journal-after");
            assert_eq!(
                c.native_reconciliation().unwrap().unwrap().phase,
                Phase::Recorded
            );
            assert_eq!(
                c.native_negotiation()
                    .unwrap()
                    .unwrap()
                    .stream_revision
                    .get(),
                3
            );
        }
        Edge::Cancelled => {
            signal.cancel();
            assert!(flag.0.load(Ordering::Acquire));
            assert_eq!(next.await.unwrap_err().kind, sdk::ErrorKind::Cancelled);
        }
        Edge::Deadline => {
            tokio::time::advance(Duration::from_secs(4)).await;
            assert_eq!(next.await.unwrap_err().kind, sdk::ErrorKind::Deadline);
        }
        Edge::Closed => {
            tokio::time::resume();
            close(client, host).await;
            assert!(flag.0.load(Ordering::Acquire));
            assert_eq!(next.await.unwrap_err().kind, sdk::ErrorKind::Cancelled);
            assert_eq!(events.cursor().unwrap().as_str(), "journal-base");
            return;
        }
    }
    if !matches!(edge, Edge::Completed) {
        assert_eq!(events.cursor().unwrap().as_str(), "journal-base");
        assert!(c.native_reconciliation().unwrap().is_none());
    }
    tokio::time::resume();
    events.close().await.unwrap();
    close(client, host).await;
}

#[tokio::test]
async fn waiting_on_the_local_parent_has_no_interval_timer() {
    observe(Edge::Idle).await
}

#[tokio::test]
async fn the_original_selector_wakes_authorized_catch_up_without_a_second_child_query() {
    observe(Edge::Completed).await
}

#[tokio::test]
async fn cancelling_while_parked_preserves_the_original_cursor() {
    observe(Edge::Cancelled).await
}

#[tokio::test]
async fn the_original_delivery_deadline_bounds_local_contention() {
    observe(Edge::Deadline).await
}

#[tokio::test]
async fn closing_the_client_cancels_an_armed_journal_catch_up() {
    observe(Edge::Closed).await
}

#[tokio::test]
async fn a_malformed_parent_completion_cannot_publish_the_pending_child() {
    observe(Edge::Malformed).await
}
