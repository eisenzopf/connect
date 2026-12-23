//! The connection name that a prepared move keeps for its new device.
use super::*;

/// While a device moves, another device of the same person and a device of the
/// other person each offer an ordinary connection under the reserved name. All
/// are refused, before and after the switch, and the move gives the call to
/// its own device. A name of the same form offered before the move blocks
/// nothing, because the record it would need is not known yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ordinary_connection_cannot_take_the_name_reserved_for_a_move() {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let new = device(&host, "replace-new", &["stream.subscribe"]);
    let (early, _) = host.device(&host.peer.identity_id, "early", &["stream.subscribe"]);
    let mut early = CanonicalClient::open(early).await.unwrap();
    let guess = "replacement_op_0123456789abcdef";
    let guessed = offer_audio(&mut early, &call.cid, "early", guess).await;
    assert_eq!(guessed, Ok("connection.answer".into()));

    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("reserved-name", &call.cid, revision, &new.endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&new.config).await;
    controller.http.transition(command.clone()).await.unwrap();
    let prepared = wait_preparing(&mut controller, &command).await;
    let name = reserved(&prepared);
    refused(&host, &call.cid, &name, "during").await;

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
    refused(&host, &call.cid, &name, "after").await;
    let mut moved = target.party();
    talking(&mut call.remote, &mut moved, "after the move").await;
    let _ = early.shutdown().await;
    let _ = moved.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

/// A cancelled move does not free its name, and the call stays where it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ordinary_connection_cannot_take_the_name_of_a_cancelled_move() {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let new = device(&host, "replace-new", &["stream.subscribe"]);
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("cancelled-name", &call.cid, revision, &new.endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    controller.http.transition(command.clone()).await.unwrap();
    let prepared = wait_preparing(&mut controller, &command).await;
    controller
        .http
        .request_value(
            "operation.cancel",
            serde_json::json!({"operation_id": command.operation_id}),
            CommandScope {
                conversation_id: Some(call.cid.clone()),
                session_id: Some(SESSION.into()),
                connection_id: Some(OLD.into()),
                operation_id: Some("cancel-the-move".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .ack()
        .unwrap();
    let done = wait_terminal(&mut controller, &command).await;
    assert_eq!(state_of(&done), "cancelled");
    refused(&host, &call.cid, &reserved(&prepared), "cancelled").await;
    talking(&mut call.remote, &mut call.old, "after the cancel").await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

fn reserved(operation: &OperationUpdated) -> String {
    let record = operation.record_id.as_ref().unwrap();
    format!("replacement_{}", record.as_str())
}

/// Both people's other devices get the refusal that any name in use gets.
async fn refused(host: &Host, cid: &str, name: &str, when: &str) {
    for (person, who) in [
        (&host.owner.identity_id, "same-person"),
        (&host.peer.identity_id, "other-person"),
    ] {
        let tag = format!("{who}-{when}");
        let (config, _) = host.device(person, &tag, &["stream.subscribe"]);
        let mut client = CanonicalClient::open(config).await.unwrap();
        let used = offer_audio(&mut client, cid, &format!("{tag}-used"), REMOTE).await;
        assert_eq!(used, Err("operation_conflict".into()), "{tag}");
        let reply = offer_audio(&mut client, cid, &tag, name).await;
        assert_eq!(reply, used, "{tag}");
        let _ = client.shutdown().await;
    }
}

/// The kind of the first answer to one ordinary audio offer, or the reason of
/// its refusal.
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
    if reply.kind() == "error" {
        let error = &reply.original()["payload"];
        return Err(error["reason"].as_str().unwrap().into());
    }
    Ok(reply.kind().into())
}
