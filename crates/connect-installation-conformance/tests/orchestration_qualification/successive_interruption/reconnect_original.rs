//! Fresh transport admission and the uncertain original are independent operations.
use super::*;

async fn inspect(
    server: &RunningCanonicalServer,
    config: &CanonicalServerConfig,
    data: &Value,
    ready: &Value,
    recovered: &Value,
    outgoing_membership: &Value,
) -> Value {
    let client: CanonicalClientConfig =
        serde_json::from_value(data["second_client"].clone()).unwrap();
    let snapshot = signed_snapshot(&client, data["second_reference"].clone()).await;
    let record = data["second_original"].as_str().unwrap();
    assert_eq!(snapshot.record_id.as_ref().unwrap().as_str(), record);
    assert_eq!(snapshot.state, sdk::OperationState::Unknown);
    assert_eq!(
        snapshot.revision,
        recovered["signed_status_revisions"][0].as_u64().unwrap()
    );
    assert_eq!(json!(snapshot.problem), recovered["recovery_problem"]);

    let actor = server.store.authenticate(&client.credential).unwrap();
    let original = server
        .store
        .execute_operation_action(
            &actor.credential_id,
            OperationAction::Get {
                operation_id: setup::SUCCESSOR.handoff.into(),
            },
        )
        .unwrap();
    assert_eq!(original.record_id, record);
    assert_eq!(original.state, OperationState::Unknown);
    assert_eq!(original.revision, snapshot.revision);
    assert!(original.result.is_none());
    assert_eq!(original.effects.len(), 1);
    assert_eq!(json!(original.effects), recovered["second_effects"]);
    let effect = &original.effects[0];
    assert_eq!(effect.state, EffectState::Confirmed);
    assert_eq!(effect.attempt, 1);
    assert_eq!(effect.submission_generation, 1);
    assert_eq!(effect.correlation_key, record);

    let observation = applied::custody(&config.database, data, &effect.id);
    assert_eq!(observation, ready["recorded_observation"]);
    assert!(original
        .causal_event_ids
        .iter()
        .any(|id| id == observation["observation_id"].as_str().unwrap()));
    let admission = model::original_pin(
        &config.database,
        record,
        data["owner_incarnation"].as_str().unwrap(),
        &data["writer_model"],
    );
    assert_eq!(admission, data["admission_pin"]);
    applied::assert_original(&config.database, record, "unknown", snapshot.revision);

    // A fresh offer may advance Session topology. Only the original handoff
    // projects the captured role change or emits its own completion event.
    let roles = applied::projection(
        &config.database,
        data["from"].as_str().unwrap(),
        data["to"].as_str().unwrap(),
    );
    let prior = &data["precut_projection"];
    assert_eq!(roles["incoming"], prior["incoming"]);
    assert_eq!(&roles["outgoing"], outgoing_membership);
    assert_eq!(roles["completed_handoff_events"], 0);
    let publications = model::assert_no_second_switch(data);
    json!({"logical_operation_id":original.operation_id,"record_id":record,"state":original.state,
        "revision":snapshot.revision,"effect_id":effect.id,"attempt":effect.attempt,
        "submission_generation":effect.submission_generation,"effect_state":effect.state,
        "attempt_id":observation["attempt_id"],"applied_observation_id":observation["observation_id"],
        "applied_observation_digest":observation["observation_digest"],
        "admission_observation_id":admission["admission_observation_id"],"admission_digest":admission["admission_digest"],
        "incoming_membership":roles["incoming"],"outgoing_membership":roles["outgoing"],
        "handoff_completion_events":roles["completed_handoff_events"],"physical_publications_after_restart":publications})
}

pub(super) async fn exercise(
    root: &Path,
    server: &RunningCanonicalServer,
    config: &CanonicalServerConfig,
    data: &Value,
    ready: &Value,
    recovered: &Value,
    sender: &ExternalPeer,
    receiver: &ExternalPeer,
    outgoing_direction: sdk::Direction,
) -> Value {
    let client: CanonicalClientConfig =
        serde_json::from_value(data["second_client"].clone()).unwrap();
    let command = recovery::original_command(data, &client);
    // Save the exact original input before asking the Session for any new attachment.
    let input = command.input().await;
    assert_eq!(
        input.expected_topology_revision.get(),
        data["input_revision"].as_u64().unwrap()
    );
    let before = inspect(
        server,
        config,
        data,
        ready,
        recovered,
        &data["precut_projection"]["outgoing"],
    )
    .await;
    // This crash captured the old group's physical demotion, while the durable
    // Session role used by ordinary fresh offers still belongs to a Participant.
    if outgoing_direction == sdk::Direction::Sendrecv {
        assert_eq!(
            ready["recorded_observation"]["fact"]["outgoing_role"],
            "observer"
        );
        assert_eq!(before["outgoing_membership"]["role"], "participant");
        assert_eq!(
            before["outgoing_membership"]["epoch"],
            ready["recorded_observation"]["fact"]["outgoing_epoch"]
        );
    }
    let verify = async {
        let old = sender.probe(receiver, 3, false).await;
        assert_eq!(command.submit(input).await, data["second_reference"]);
        let replayed = inspect(
            server,
            config,
            data,
            ready,
            recovered,
            &data["precut_projection"]["outgoing"],
        )
        .await;
        assert_eq!(
            before, replayed,
            "signed replay changed the original while fresh audio was connected"
        );
        json!({"old_connection_probe_while_fresh_routes_active":old,"original_after_exact_replay":replayed})
    };
    let (media, while_connected) =
        reconnect::fresh_audio(root, server, data, outgoing_direction, verify).await;
    let after = inspect(
        server,
        config,
        data,
        ready,
        recovered,
        &data["precut_projection"]["outgoing"],
    )
    .await;
    assert_eq!(before, after, "fresh media changed the original");
    json!({"media":media, "original_before_reconnect":before, "while_connected":while_connected,
        "original_after_media":after})
}

pub(super) async fn committed_observer(
    root: &Path,
    server: &RunningCanonicalServer,
    config: &CanonicalServerConfig,
    data: &Value,
    ready: &Value,
    recovered: &Value,
) -> Value {
    let client: CanonicalClientConfig =
        serde_json::from_value(data["second_client"].clone()).unwrap();
    let command = recovery::original_command(data, &client);
    let input = command.input().await;
    assert_eq!(
        input.expected_topology_revision.get(),
        data["input_revision"].as_u64().unwrap()
    );
    let membership = &data["precut_projection"]["outgoing"];
    assert_eq!(membership["role"], "participant");
    let before = inspect(server, config, data, ready, recovered, membership).await;
    let mut proof = reconnect::observer::exercise(root, server, config, data).await;
    let committed = json!({"role":"observer","epoch":membership["epoch"]});
    assert_eq!(command.submit(input).await, data["second_reference"]);
    let after = inspect(server, config, data, ready, recovered, &committed).await;
    // Only the independent Session update may change the observed current role.
    // Replay must preserve every fact belonging to H2, including its one switch attempt.
    let mut expected = before.clone();
    expected["outgoing_membership"] = committed;
    assert_eq!(after, expected);
    proof["original_before"] = before;
    proof["original_after_exact_replay"] = after;
    proof
}
