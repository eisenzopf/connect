//! The connection name that a prepared move keeps for its new device.
use super::*;

/// Before the new device starts, another device of the same person and a device
/// of the other person each offer an ordinary connection under the reserved
/// name. Both are refused, and the move still gives the call to its own device.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ordinary_connection_cannot_take_the_name_reserved_for_a_move() {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let new = device(&host, "replace-new", &["stream.subscribe"]);
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("reserved-name", &call.cid, revision, &new.endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&new.config).await;
    controller.http.transition(command.clone()).await.unwrap();
    let prepared = wait_preparing(&mut controller, &command).await;
    let record = prepared.record_id.as_ref().unwrap();
    let name = format!("replacement_{}", record.as_str());

    let mut answers = Vec::new();
    for (person, tag) in [
        (&host.owner.identity_id, "same-person"),
        (&host.peer.identity_id, "other-person"),
    ] {
        let (config, _) = host.device(person, tag, &["stream.subscribe"]);
        let mut client = CanonicalClient::open(config).await.unwrap();
        answers.push((tag, offer_audio(&mut client, &call.cid, tag, &name).await));
        let _ = client.shutdown().await;
    }
    assert!(
        answers
            .iter()
            .all(|(_, reply)| reply.as_deref() != Ok("connection.answer")),
        "accepted under the reserved name: {answers:?}"
    );

    let (done, _) = while_talking(&mut call.remote, &mut call.old, async {
        target
            .allocate_when_prepared(&mut controller, &command, &prepared)
            .await;
        target.begin_media(&command, &prepared).await;
        target.decode_private_audio().await;
        target.confirm_ready().await.unwrap();
        wait_terminal(&mut controller, &command).await
    })
    .await;
    assert_eq!(state_of(&done), "completed");
    assert_eq!(target.connection_id(), name);
    let mut moved = target.party();
    talking(&mut call.remote, &mut moved, "after the move").await;
    let _ = moved.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

/// The kind of the first answer to one ordinary audio offer.
async fn offer_audio(
    client: &mut CanonicalClient,
    cid: &str,
    operation: &str,
    connection: &str,
) -> Result<String, String> {
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some(SESSION.into()),
        connection_id: Some(connection.into()),
        operation_id: Some(operation.into()),
        expected_revision: Some(0),
    };
    let offer = serde_json::json!({
        "substrate": "quic",
        "capabilities": pcmu_capabilities(),
        "streams_offered": [{
            "id": "other-voice", "kind": "audio", "direction": "sendrecv",
            "codec_preferences": ["g.711-mu"],
        }],
    });
    client
        .send_value("connection.offer", offer, scope)
        .await
        .map_err(|error| format!("{error:?}"))?;
    let reply = receive_control(client)
        .await
        .map_err(|error| format!("{error:?}"))?;
    Ok(reply.kind().into())
}
