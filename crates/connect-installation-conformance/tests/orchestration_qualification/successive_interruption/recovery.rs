//! Verify the same signed original on each successive process boot.
use super::*;
pub(super) fn check_captured(point: &str, database: &Path, data: &Value, ready: &Value) {
    assert_eq!(
        model::original_pin(
            database,
            data["second_original"].as_str().unwrap(),
            data["owner_incarnation"].as_str().unwrap(),
            &data["writer_model"]
        ),
        data["admission_pin"]
    );
    if point == RECORDED {
        let receipt = applied::custody(database, data, ready["effects"][0]["id"].as_str().unwrap());
        assert_eq!(receipt, ready["recorded_observation"]);
        assert_eq!(
            applied::projection(
                database,
                data["from"].as_str().unwrap(),
                data["to"].as_str().unwrap()
            ),
            data["precut_projection"]
        );
    }
}

pub(super) fn check_unfinished(point: &str, database: &Path, data: &Value, ready: &Value) {
    check_captured(point, database, data, ready);
    if point == RECORDED {
        applied::assert_original(
            database,
            data["second_original"].as_str().unwrap(),
            "preparing",
            ready["revision"].as_u64().unwrap(),
        );
    }
}

pub(super) fn original_command(
    data: &Value,
    second_client: &CanonicalClientConfig,
) -> handoff::Handoff {
    let text = |key: &str| data[key].as_str().unwrap().to_owned();
    handoff::Handoff {
        scene: setup::SUCCESSOR,
        room: text("room"),
        config: second_client.clone(),
        from: text("from"),
        to: text("to"),
        consult_record: text("consult"),
        offer: text("offer"),
    }
}

pub(super) async fn open(
    point: &str,
    model_recovery: model::Recovery,
    config: &CanonicalServerConfig,
    data: &Value,
    ready: &Value,
) -> (RunningCanonicalServer, Value) {
    let restarted = RunningCanonicalServer::start(config.clone()).await.unwrap();
    assert_eq!(restarted.address, config.bind);
    assert_ne!(
        restarted.store.runtime_epoch(),
        data["prior_runtime"].as_str().unwrap()
    );
    assert!(
        restarted.store.native_session_owner(SID).is_err(),
        "a dead physical owner was reinstalled"
    );
    let first_client: CanonicalClientConfig =
        serde_json::from_value(data["first_client"].clone()).unwrap();
    let second_client: CanonicalClientConfig =
        serde_json::from_value(data["second_client"].clone()).unwrap();
    let first = signed_snapshot(&first_client, data["first_reference"].clone()).await;
    assert_eq!(first.state, sdk::OperationState::Completed);
    assert_eq!(
        first.record_id.unwrap().as_str(),
        data["first_original"].as_str().unwrap()
    );
    let expected = if point != PENDING {
        sdk::OperationState::Unknown
    } else {
        sdk::OperationState::Failed
    };
    let initial = signed_snapshot(&second_client, data["second_reference"].clone()).await;
    assert_eq!(
        initial.record_id.as_ref().unwrap().as_str(),
        data["second_original"].as_str().unwrap()
    );
    println!("interruption-first-recovery {point} {:?}", initial.state);
    assert_eq!(
        initial.state, expected,
        "the fresh listener must already have decided the old original"
    );
    model_recovery.verify_snapshot(point, &initial);
    if point == PENDING {
        assert_eq!(
            initial.problem.as_ref().and_then(|p| p["code"].as_str()),
            Some("runtime-interrupted")
        );
    }
    let next = original_command(data, &second_client);
    check_captured(point, &config.database, data, ready);
    let input = next.input().await;
    assert_eq!(
        input.expected_topology_revision.get(),
        data["input_revision"].as_u64().unwrap()
    );
    let replay = next.submit(input).await;
    assert_eq!(replay, data["second_reference"]);
    let mut revisions = Vec::new();
    for _ in 0..2 {
        let second = signed_snapshot(&second_client, data["second_reference"].clone()).await;
        assert_eq!(
            second.record_id.unwrap().as_str(),
            data["second_original"].as_str().unwrap()
        );
        assert_eq!(second.state, expected);
        assert_eq!(second.problem, initial.problem);
        revisions.push(second.revision);
    }
    assert_eq!(
        revisions,
        [initial.revision, initial.revision],
        "replay modified a settled original"
    );
    let read = |client: &CanonicalClientConfig, key: &str| {
        let actor = restarted.store.authenticate(&client.credential).unwrap();
        restarted
            .store
            .execute_operation_action(
                &actor.credential_id,
                OperationAction::Get {
                    operation_id: key.into(),
                },
            )
            .unwrap()
    };
    let prior = read(&first_client, setup::FIRST.handoff);
    assert_eq!(prior.effects.len(), 1);
    assert_eq!(prior.effects[0].state, EffectState::Confirmed);
    assert_eq!(prior.effects[0].attempt, 1);
    let second = read(&second_client, setup::SUCCESSOR.handoff);
    if point != PENDING {
        assert_eq!(second.effects.len(), 1);
        assert_eq!(
            second.effects[0].id,
            ready["effects"][0]["id"].as_str().unwrap()
        );
        assert_eq!(
            second.effects[0].state,
            if point == RECORDED {
                EffectState::Confirmed
            } else {
                EffectState::Unknown
            }
        );
        assert_eq!(second.effects[0].attempt, 1);
        assert_eq!(second.effects[0].submission_generation, 1);
        if point == RECORDED {
            assert!(second.result.is_none());
            assert!(second.causal_event_ids.iter().any(|id| {
                id == ready["recorded_observation"]["observation_id"]
                    .as_str()
                    .unwrap()
            }));
            check_captured(point, &config.database, data, ready);
        }
    } else {
        assert!(second.effects.is_empty());
    }
    let sibling = if model_recovery == model::Recovery::Unsupported {
        Some(
            model::independent_signed_operation(
                &first_client,
                &second_client,
                data["room"].as_str().unwrap(),
            )
            .await,
        )
    } else {
        None
    };
    if model_recovery == model::Recovery::Unsupported {
        check_unfinished(point, &config.database, data, ready);
        assert_eq!(initial.revision, ready["revision"]);
    } else if point == RECORDED {
        applied::assert_original(
            &config.database,
            &second.record_id,
            "unknown",
            initial.revision,
        );
    }
    let receipt = json!({"recovery_problem":initial.problem,"independent_operation":sibling,
        "first_effect_attempt":prior.effects[0].attempt,"second_original":second.record_id,
        "recovered_state":second.state,"second_effects":second.effects,"initial_post_restart_state":initial.state,
        "signed_status_revisions":revisions,"same_id_resubmission_returned_original":true});
    (restarted, receipt)
}
