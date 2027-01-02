//! A saturated notice registry refuses an operation wait before any read.
use super::*;

fn client() -> (Client, mpsc::Receiver<Command>) {
    let (requests, control) = mpsc::channel(1);
    let (media_requests, _media) = mpsc::channel(1);
    let client = Client {
        shared: Arc::new(Shared {
            authority_expires: chrono::Utc::now() + chrono::Duration::hours(1),
            invitations: Default::default(),
            operations: Default::default(),
            offers: Default::default(),
            data: Default::default(),
            requests,
            stop: CancellationToken::new(),
            closed: Default::default(),
            slots: Arc::new(Semaphore::new(1)),
            abandoned: Default::default(),
            native: Default::default(),
            media: Default::default(),
            records: crate::canonical::records::RecordDownload::for_test(),
            media_requests,
            task: tokio::sync::Mutex::new(None),
        }),
        tenant_id: "tenant".parse().unwrap(),
        native_video_feedback: false,
        application: None,
    };
    (client, control)
}

#[tokio::test(start_paused = true)]
async fn a_saturated_notice_registry_refuses_the_wait_before_any_status_read() {
    let (client, mut control) = client();
    let held = (0..super::super::operation_hints::MAX_WAITERS)
        .map(|_| client.shared.operations.wait("parked", false).unwrap())
        .collect::<Vec<_>>();
    let operation = client
        .restore(
            serde_json::json!({"schema":"connect-operation-reference/1","operation_id":"original-send",
                "command":"message.send","scope":{"conversation_id":"conv_one"}}),
            client.operation_kinds().message_send,
        )
        .unwrap();
    let began = tokio::time::Instant::now();
    for ready in [false, true] {
        let options = RequestOptions::new(Duration::from_secs(1)).unwrap();
        let error = if ready {
            operation.wait_until_ready(options).await.unwrap_err()
        } else {
            operation.wait(options).await.err().unwrap()
        };
        assert_eq!(error.kind, ErrorKind::Backpressure);
        assert_eq!(
            error.operation.unwrap().operation_id.as_str(),
            "original-send"
        );
    }
    assert_eq!(tokio::time::Instant::now(), began, "saturation waited");
    assert!(
        control.try_recv().is_err(),
        "saturated wait issued a status read"
    );
    // Releasing parked registrations admits the original wait again.
    drop(held);
    assert!(client.shared.operations.wait("original-send", true).is_ok());
}
