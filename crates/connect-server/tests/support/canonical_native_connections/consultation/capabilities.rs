//! Real signed descriptor delivery follows the current private media scene.
use super::*;

async fn declare(
    f: &Fixture,
    client: &mut CanonicalClient,
    cid: &str,
    connection: &str,
    operation: &str,
) -> (String, Value) {
    // A read that meets a change of its sources is refused as busy and is
    // to be repeated with the same cursor. The server needs its turn in
    // between. Every other refusal is an answer.
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    let (current, _) = loop {
        match super::super::capabilities::try_readiness(f, cid, connection) {
            Err(error) if error.code == "authority-busy" && tokio::time::Instant::now() < until => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            answer => break answer.unwrap(),
        }
    };
    let participant = current.participant_id;
    let revision = current.stream_revision.unwrap();
    let descriptor = json!({"audio_codecs":[{"name":"pcmu","params":{}}],"future":{"private_descriptor":operation,"exact":[true,37]}});
    let result = client
        .advertise_native_capabilities(
            CommandScope {
                conversation_id: Some(cid.into()),
                session_id: Some("native-session".into()),
                connection_id: Some(connection.into()),
                operation_id: Some(operation.into()),
                expected_revision: Some(revision),
            },
            &participant,
            descriptor.clone(),
            "endpoint-change",
        )
        .await
        .unwrap();
    assert_eq!(
        result.state,
        rvoip_uctp::v2::payloads::OperationState::Completed
    );
    let origin = f
        .server
        .store
        .held_origin_for_test("native-session", connection)
        .unwrap();
    assert_eq!(origin.session_offer_live(), Some(true));
    assert_eq!(origin.participant_id(), participant);
    let record = result.record_id.as_ref().unwrap().as_str();
    assert_eq!(
        origin.session_advertisement_current(record, result.result.as_ref().unwrap()),
        Some(true)
    );
    (participant, descriptor)
}

async fn received(
    client: &mut CanonicalClient,
    algorithm: &str,
    cid: &str,
    source: &str,
    participant: &str,
    descriptor: &Value,
) {
    let frame = super::super::capabilities::next_advertisement(client, algorithm).await;
    assert_eq!(frame.original()["cid"], cid);
    assert_eq!(frame.original()["sid"], "native-session");
    assert_eq!(frame.original()["connid"], source);
    assert_eq!(frame.original()["payload"]["by_participant"], participant);
    assert_eq!(frame.original()["payload"]["capabilities"], *descriptor);
    assert!(frame.original().get("operation_id").is_none());
    assert!(frame.original().get("in_reply_to").is_none());
}

pub(super) async fn private(
    f: &Fixture,
    probes: &mut [CanonicalClient],
    cid: &str,
    algorithm: &str,
) {
    // Actual fixture order: private consultant, primary, retained remote,
    // public consultant. The last shares the private consultant's Participant.
    for (source, target, connection, operation) in [
        (1, 0, "codec-target", "private-primary-descriptor"),
        (0, 1, "private-consultant", "private-consultant-descriptor"),
    ] {
        let (participant, descriptor) =
            declare(f, &mut probes[source], cid, connection, operation).await;
        received(
            &mut probes[target],
            algorithm,
            cid,
            connection,
            &participant,
            &descriptor,
        )
        .await;
        // Neither excluded peer may see a publication through the full window.
        super::super::capabilities::barrier_without_advertisement(&mut probes[2]).await;
        super::super::capabilities::barrier_without_advertisement(&mut probes[3]).await;
        tokio::time::sleep(Duration::from_millis(120)).await;
        super::super::capabilities::barrier_without_advertisement(&mut probes[2]).await;
        super::super::capabilities::barrier_without_advertisement(&mut probes[3]).await;
    }
}

pub(super) async fn returned(
    f: &Fixture,
    probes: &mut [CanonicalClient],
    cid: &str,
    algorithm: &str,
) {
    // Actual return order: retained remote, primary, retired private, retired
    // public. A fresh public descriptor must reach the restored original peer.
    super::super::capabilities::barrier_without_advertisement(&mut probes[0]).await;
    let (participant, descriptor) = declare(
        f,
        &mut probes[1],
        cid,
        "codec-target",
        "returned-public-descriptor",
    )
    .await;
    received(
        &mut probes[0],
        algorithm,
        cid,
        "codec-target",
        &participant,
        &descriptor,
    )
    .await;
}
