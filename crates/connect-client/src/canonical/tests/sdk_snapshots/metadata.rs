//! Signed read-only metadata refusal; no mutation or stale authority is accepted.
use super::*;
#[derive(Clone, Copy)]
pub(in crate::canonical) enum Mode {
    Initial,
    Page,
    Busy,
    BusyPage,
    BusyRepeated,
    Forbidden,
    Other503,
    Deadline,
    Cancelled,
}
pub(super) async fn emit(
    mode: Mode,
    mut request: Envelope,
    writer: &mut quinn::SendStream,
    reader: &mut quinn::RecvStream,
    signer: &Sig9421Signer,
    signal: &Notify,
) {
    assert_eq!(request.kind(), "conversation.get");
    assert!(request.original()["payload"].get("page").is_none());
    if matches!(mode, Mode::Page | Mode::BusyPage) {
        write(
            writer,
            signer,
            &request,
            "conversation.snapshot",
            snapshot(1, "original", true),
        )
        .await;
        write(writer, signer, &request, "ack", json!({})).await;
        request = read(reader).await.unwrap();
        assert_eq!(request.original()["payload"]["page"], "evicted-page");
    }
    assert!(request.scope(Scope::Operation).is_none());
    if matches!(mode, Mode::Deadline | Mode::Cancelled) {
        // A silent peer gives no permission to repeat a read. Exercise the
        // original local cutoff or cancellation while this request is pending.
        signal.notify_one();
        assert!(read(reader).await.is_none());
        return;
    }
    let problem = match mode {
        Mode::Forbidden => {
            json!({"code":403,"category":"authorization","reason":"current-authority-refused"})
        }
        Mode::Other503 => json!({"code":503,"category":"server","reason":"unrelated-failure"}),
        _ => json!({"code":503,"category":"authorization","reason":"authority_unavailable"}),
    };
    if matches!(mode, Mode::Initial | Mode::Page) {
        // A partial batch followed by a refusal is not a refused read.
        write(
            writer,
            signer,
            &request,
            "conversation.snapshot",
            snapshot(1, "partial", false),
        )
        .await;
    }
    write(writer, signer, &request, "error", problem.clone()).await;
    if matches!(mode, Mode::Busy | Mode::BusyPage | Mode::BusyRepeated) {
        let fresh = read(reader).await.unwrap();
        assert_ne!(request.id(), fresh.id());
        assert_eq!(request.kind(), fresh.kind());
        assert_eq!(request.original()["cid"], fresh.original()["cid"]);
        assert_eq!(request.original()["payload"], fresh.original()["payload"]);
        assert!(fresh.scope(Scope::Operation).is_none());
        if matches!(mode, Mode::BusyRepeated) {
            write(writer, signer, &fresh, "error", problem).await;
        } else {
            let mut answer = snapshot(1, "fresh", false);
            if matches!(mode, Mode::BusyPage) {
                answer["items"].as_array_mut().unwrap().remove(0);
            }
            write(writer, signer, &fresh, "conversation.snapshot", answer).await;
            write(writer, signer, &fresh, "ack", json!({})).await;
        }
    }
    // No second retry, silent restart or retry of a partial reply.
    assert!(read(reader).await.is_none());
}
#[tokio::test]
async fn signed_metadata_refusal_returns_the_initial_or_page_problem_without_retry() {
    for mode in [Mode::Initial, Mode::Page] {
        let (result, _, _) = refresh(Case::Metadata(mode), Duration::from_secs(3)).await;
        let error = result.unwrap_err();
        assert_eq!(error.kind, ErrorKind::Application);
        assert_eq!(error.certainty, crate::sdk::Certainty::ReadOnly);
        assert!(error.operation.is_none() && error.observation.is_none());
        let problem = error.problem.unwrap();
        assert_eq!(problem.code, 503);
        assert_eq!(problem.category, "authorization");
        assert_eq!(problem.reason, "authority_unavailable");
    }
}
#[tokio::test]
async fn metadata_recovery_stops_on_current_denial_or_unrelated_service_failure() {
    for (mode, kind) in [
        (Mode::Forbidden, ErrorKind::Authentication),
        (Mode::Other503, ErrorKind::Application),
    ] {
        let (result, _, _) = refresh(Case::Metadata(mode), Duration::from_secs(3)).await;
        let error = result.unwrap_err();
        assert_eq!(error.kind, kind);
        assert_eq!(error.certainty, crate::sdk::Certainty::ReadOnly);
    }
}
#[tokio::test]
async fn metadata_recovery_preserves_original_deadline_and_cancellation() {
    let (result, elapsed, _) =
        refresh(Case::Metadata(Mode::Deadline), Duration::from_millis(180)).await;
    assert_eq!(result.unwrap_err().kind, ErrorKind::Deadline);
    assert!(elapsed < Duration::from_millis(400));
    let (peer, host, ready) = controlled(Fault::SdkSnapshot(Case::Metadata(Mode::Cancelled))).await;
    let client = Client::from_authenticated_peer(peer, "tenant".parse().unwrap()).unwrap();
    let options = RequestOptions::new(Duration::from_secs(3)).unwrap();
    let cancel = options.signal.clone();
    let conversation = client.conversation_by_id("conv_one".parse().unwrap());
    let result = conversation.refresh(options);
    tokio::pin!(result);
    tokio::select! {
        result = &mut result => panic!("read ended before controlled cancellation: {result:?}"),
        _ = ready.notified() => {}
    }
    cancel.cancel();
    assert_eq!(result.await.unwrap_err().kind, ErrorKind::Cancelled);
    client
        .close(RequestOptions::new(Duration::from_secs(3)).unwrap())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), host)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn busy_metadata_read_repeats_only_the_refused_page_once() {
    for mode in [Mode::Busy, Mode::BusyPage] {
        let (result, _, _) = refresh(Case::Metadata(mode), Duration::from_secs(3)).await;
        let snapshot = result.unwrap();
        assert_eq!(
            snapshot.participants.len(),
            if matches!(mode, Mode::BusyPage) { 2 } else { 1 }
        );
    }
    let (result, _, _) = refresh(Case::Metadata(Mode::BusyRepeated), Duration::from_secs(3)).await;
    assert_eq!(
        result.unwrap_err().problem.unwrap().reason,
        "authority_unavailable"
    );
}
