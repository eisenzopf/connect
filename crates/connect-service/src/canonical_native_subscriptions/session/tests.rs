use super::*;

fn ticket() -> (Ticket, oneshot::Receiver<Report>) {
    let (tx, rx) = oneshot::channel();
    (Ticket(Some(Observer { tx, answer: None })), rx)
}

#[tokio::test]
async fn dropping_the_ticket_only_proves_refusal_before_exposure() {
    let (new, receive) = ticket();
    drop(new);
    assert!(matches!(receive.await, Ok(Report::NotExposed)));
    let (new, receive) = ticket();
    let active = new.expose().unwrap();
    drop(active);
    assert!(receive.await.is_err());
    let (new, receive) = ticket();
    drop(receive);
    assert!(new.expose().is_err());
}

#[tokio::test]
async fn completion_between_registration_and_wait_survives_without_reopening_media() {
    let recording = Recording::new(Captured::Success(7, true));
    let wait = recording.pending().expect("original writer");
    assert!(recording.acknowledge(&Captured::Success(7, true)).is_err());
    recording.committed();
    tokio::time::timeout(Duration::from_secs(1), wait.notified())
        .await
        .unwrap();
    assert!(recording.pending().is_none());
    assert!(recording.acknowledge(&Captured::Success(7, true)).is_ok());
    assert!(recording.acknowledge(&Captured::Success(6, true)).is_err());
    assert!(recording.acknowledge(&Captured::Success(7, false)).is_err());
    assert!(recording
        .acknowledge(&Captured::Unknown(NativeOfferError::Conflict))
        .is_err());
}

#[test]
fn journaled_uncertainty_is_neither_a_retry_nor_a_routing_refusal() {
    let uncertain = Captured::Unknown(NativeOfferError::Cancelled);
    let declined = Captured::NoEffect(NativeOfferError::Cancelled);
    let receipt = Recording::new(Captured::Unknown(NativeOfferError::Cancelled));
    receipt.committed();
    assert!(receipt.pending().is_some());
    assert!(matches!(
        receipt.acknowledge(&uncertain),
        Err(DispatchError::SubmissionUnknown)
    ));
    assert!(matches!(
        receipt.acknowledge(&declined),
        Err(DispatchError::Authority)
    ));
    let saved = Recording::new(Captured::NoEffect(NativeOfferError::Cancelled));
    saved.committed();
    assert!(saved.acknowledge(&declined).is_ok());
    assert!(saved.pending().is_none());
}
