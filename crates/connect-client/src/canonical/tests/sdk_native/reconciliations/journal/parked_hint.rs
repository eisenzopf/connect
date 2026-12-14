//! A signed hint has no query of its own while the parent selector is pending.
use super::super::Case::{Journal, Route};
use super::*;

pub(super) async fn emit(
    reader: &mut quinn::RecvStream,
    writer: &mut quinn::SendStream,
    signer: &Sig9421Signer,
    signal: &Notify,
) {
    let mut parent_reads = 0;
    let mut child_reads = 0;
    while let Some(request) = selections::maybe_read(reader).await {
        match request.kind() {
            "stream.subscribe" => {
                reply(writer, signer, &request, true, "accepted", Route, false).await;
            }
            "conversation.subscribe" => {
                assert_eq!(request.original()["payload"]["after"], "journal-base");
                assert_eq!(request.original()["payload"]["live"], true);
                hint(writer, signer, Route).await;
                write(writer, signer, &request, "ack", json!({"details":{
                    "cursor":"journal-base","has_more":false,"resync_required":false,
                    "lease":"journal-lease","expires_at":chrono::Utc::now().timestamp()+10,"live":true
                }}), true).await;
            }
            "operation.get" => {
                assert_eq!(request.scope(Scope::Conversation), Some("conv_one"));
                assert_eq!(request.scope(Scope::Session), Some("session_one"));
                assert_eq!(request.scope(Scope::Connection), Some("connection_one"));
                if request.original()["payload"]["operation_id"] == "selector" {
                    parent_reads += 1;
                    assert_eq!((parent_reads, child_reads), (1, 0));
                    blocked::complete(writer, signer, &request, false, 2).await;
                } else {
                    assert_eq!(
                        request.original()["payload"]["operation_id"],
                        "auto-selection"
                    );
                    child_reads += 1;
                    assert_eq!((parent_reads, child_reads), (1, 1));
                    reply(writer, signer, &request, false, "completed", Route, false).await;
                    signal.notify_one();
                }
            }
            other => panic!("unexpected request {other}"),
        }
    }
    assert_eq!((parent_reads, child_reads), (1, 1));
}

async fn settle() {
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
}

async fn observe(idle: bool) {
    let (client, c, selector, host, sent) = submitting(Journal(Case::WaitingHint)).await;
    let mut events = client
        .conversation_by_id("conv_one".parse().unwrap())
        .events(Some("journal-base".parse().unwrap()), options());
    // ACK on the same ordered stream places the hint in the worker first.
    assert!(events.snapshot().await.unwrap().is_none());
    assert!(c.native_reconciliation().unwrap().is_none());
    tokio::time::pause();
    settle().await;
    let probe = events.source_probe();
    let before = probe();
    assert_eq!(before.0, 2);
    assert!(before.1 > 0);
    if idle {
        tokio::time::advance(Duration::from_millis(360)).await;
        settle().await;
        assert_eq!(probe(), before, "an unowned hint polled the worker");
    }
    {
        // Neither an unrelated command nor a retry timer can dispatch the child.
        let mut completed = Box::pin(async {
            selector.wait(options()).await.unwrap();
            sent.notified().await;
        });
        let now = tokio::time::Instant::now();
        let limit = std::time::Instant::now() + Duration::from_secs(3);
        loop {
            tokio::select! {biased;
                _ = &mut completed => break,
                _ = tokio::task::yield_now() => assert!(std::time::Instant::now()<limit,
                    "signed selector completion failed to release the hint"),
            }
        }
        assert_eq!(now, tokio::time::Instant::now());
    }
    tokio::time::resume();
    let result = phase(&c, Phase::Recorded).await;
    assert_eq!(result.record_id.unwrap().as_str(), "opr_auto");
    assert_eq!(
        result.subscription_record_id.unwrap().as_str(),
        "opr_selector"
    );
    assert_eq!(
        c.native_negotiation()
            .unwrap()
            .unwrap()
            .stream_revision
            .get(),
        3
    );
    events.close().await.unwrap();
    close(client, host).await;
}

#[tokio::test]
async fn an_unowned_hint_does_not_poll_the_signed_reader() {
    observe(true).await;
}

#[tokio::test]
async fn selector_release_alone_dispatches_one_signed_child_query() {
    observe(false).await;
}
