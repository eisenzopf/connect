//! A signed Session role change on B's live attachment is independent of H2.
use super::*;
use connect_protocol::events::{SessionAppearance, SnapshotItem};
use rvoip_uctp::v2::payloads::ConversationGet;

const DEMOTE: &str = "commit-outgoing-session-observer";

async fn appearance(client: &mut CanonicalClient, room: &str, pid: &str) -> SessionAppearance {
    let mut page = None;
    loop {
        let view = client
            .conversation_snapshot(
                room,
                ConversationGet {
                    page: page.clone(),
                    limit: Some(100),
                },
            )
            .await
            .unwrap();
        for item in view.items {
            if let SnapshotItem::SessionParticipant(p) = serde_json::from_value(item).unwrap() {
                if p.session_id == SID && p.participant_id == pid {
                    assert_eq!(p.state, "present");
                    return p;
                }
            }
        }
        let next = view
            .next_page
            .expect("signed Session snapshot must include outgoing participant");
        assert!(view.has_more && page.as_ref() != Some(&next));
        page = Some(next);
    }
}

fn refusal(error: sdk::Error) -> Value {
    let key = error
        .operation
        .as_ref()
        .expect("refused command has original operation key");
    let problem = error
        .problem
        .as_ref()
        .map(|p| json!({"code":p.code,"category":p.category,"reason":p.reason}))
        .or_else(|| error.observation.as_ref().and_then(|s| s.problem.clone()))
        .unwrap_or_else(|| panic!("expected explicit refusal, got {error:?}"));
    assert!(matches!(
        error.certainty,
        sdk::Certainty::Recorded | sdk::Certainty::Refused
    ));
    json!({"operation":key.operation_id.as_str(),"command":key.command,
        "connection":key.scope.connection_id.as_ref().map(|id|id.as_str()),
        "certainty":format!("{:?}",error.certainty),"problem":problem})
}

pub(in super::super) async fn exercise(
    root: &Path,
    server: &RunningCanonicalServer,
    config: &CanonicalServerConfig,
    data: &Value,
) -> Value {
    let room = data["room"].as_str().unwrap();
    let pid = data["from"].as_str().unwrap();
    let db =
        Connection::open_with_flags(&config.database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    assert_ne!(
        server.store.runtime_epoch(),
        data["prior_runtime"].as_str().unwrap()
    );
    let retained = serde_json::from_value(data["retained_client"].clone()).unwrap();
    let outgoing: CanonicalClientConfig =
        serde_json::from_value(read_when_ready(root, "candidate-request").await["client"].clone())
            .unwrap();
    let incoming =
        serde_json::from_value(read_when_ready(root, "successor-request").await["client"].clone())
            .unwrap();
    let r = open(
        retained,
        room,
        data["retained_pid"].as_str().unwrap(),
        "retained",
        Direction::Sendrecv,
        &db,
        data,
    )
    .await;
    let b = open(
        outgoing.clone(),
        room,
        pid,
        "candidate",
        Direction::Sendrecv,
        &db,
        data,
    )
    .await;
    let d = open(
        incoming,
        room,
        data["to"].as_str().unwrap(),
        "successor",
        Direction::Sendrecv,
        &db,
        data,
    )
    .await;
    let mut subscriptions = vec![
        subscribe(&r, &[&b, &d], "observer-before-at-r".into()).await,
        subscribe(&b, &[&r, &d], "observer-before-at-b".into()).await,
        subscribe(&d, &[&r, &b], "observer-before-at-d".into()).await,
    ];
    let signer: CanonicalClientConfig =
        serde_json::from_value(data["first_client"].clone()).unwrap();
    let mut witness = CanonicalClient::open(signer.clone()).await.unwrap();
    let manager = Client::connect(signer.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let session = manager
        .conversation_by_id(room.parse().unwrap())
        .session_by_id(SID.parse().unwrap());
    let before = appearance(&mut witness, room, pid).await;
    assert_eq!(before.role, "participant");
    assert_eq!(
        json!(before.membership_epoch),
        b.evidence["membership_epoch"]
    );
    let revision = session.refresh(options()).await.unwrap().topology_revision;
    // A rejected role update must leave the current publisher and its subscribers live.
    let prior_revision =
        sdk::TopologyRevision::try_from(revision.get().checked_sub(1).unwrap()).unwrap();
    let rejected = session
        .update(
            sdk::SessionUpdate::RoleChange {
                participant_id: pid.parse().unwrap(),
                role: "observer".into(),
            },
            prior_revision,
            mutation("stale-outgoing-session-observer".into()),
        )
        .await
        .expect_err("stale topology must refuse the role change");
    let stale_update = refusal(rejected);
    assert!(
        (stale_update["problem"]["code"] == 409
            && stale_update["problem"]["reason"] == "operation_conflict")
            || stale_update["problem"]["code"] == "conflict",
        "unexpected cause of stale update refusal: {stale_update}"
    );
    assert_eq!(
        session.refresh(options()).await.unwrap().topology_revision,
        revision
    );
    assert_eq!(appearance(&mut witness, room, pid).await, before);
    let streams = [&r.stream, &b.stream, &d.stream];
    let active_before = media::committed_observer_phase(streams, 0, Instant::now()).await;
    let operation = session
        .update(
            sdk::SessionUpdate::RoleChange {
                participant_id: pid.parse().unwrap(),
                role: "observer".into(),
            },
            revision,
            mutation(DEMOTE.into()),
        )
        .await
        .unwrap_or_else(|e| panic!("signed role change: {e:?} {:?}", e.problem));
    let acknowledged = Instant::now();
    // Start sending new markers as soon as the signed update returns; waiting
    // for a subsequent status or snapshot read here would hide a propagation gap.
    let active_after = media::committed_observer_phase(streams, 1, acknowledged).await;
    let result = operation.wait(options()).await.unwrap();
    assert_eq!(result.snapshot.state, sdk::OperationState::Completed);
    assert_eq!(result.snapshot.key.operation_id.as_str(), DEMOTE);
    let record = result.snapshot.record_id.unwrap();
    assert_ne!(record.as_str(), data["second_original"].as_str().unwrap());
    let after = appearance(&mut witness, room, pid).await;
    assert_eq!(after.role, "observer");
    assert_eq!(after.membership_epoch, before.membership_epoch);
    let projection = applied::projection(&config.database, pid, data["to"].as_str().unwrap());
    assert_eq!(
        projection["outgoing"],
        json!({"role":"observer","epoch":after.membership_epoch})
    );
    let updated_revision = session.refresh(options()).await.unwrap().topology_revision;
    assert_eq!(updated_revision.get(), revision.get() + 1);
    assert_eq!(projection["topology_revision"], updated_revision.get());
    let role_commit = json!({"logical_operation_id":DEMOTE,"record_id":record.as_str(),"state":result.snapshot.state,
        "signer_identity":signer.identity_id,"scope":"session.update","conversation":room,"session":SID,
        "topology_before":revision.get(),"topology_after":updated_revision.get(),"signed_before":before,"signed_after":after,
        "durable_after":projection["outgoing"],"update_return_to_first_publish_attempt_ms":active_after["outgoing_attempt_ms_since_phase_start"][0]});
    let active_id = b.connection.id().as_str().to_owned();
    let active_peer = b.evidence.clone();
    b.client.close(options()).await.unwrap();
    drop(b);
    let (fresh, offer_refusal) = match try_open(
        outgoing.clone(),
        room,
        pid,
        &active_id,
        Direction::Sendrecv,
        &db,
        data,
        "rejoin",
    )
    .await
    {
        Ok(peer) => (peer, None),
        Err(e) => {
            let denied = refusal(e);
            let peer = try_open(
                outgoing,
                room,
                pid,
                &active_id,
                Direction::Recvonly,
                &db,
                data,
                "listen",
            )
            .await
            .unwrap();
            (peer, Some(denied))
        }
    };
    assert_eq!(fresh.evidence["current_session_role"], "observer");
    assert_eq!(
        fresh.evidence["membership_epoch"],
        active_peer["membership_epoch"]
    );
    assert_eq!(
        fresh.evidence["old_runtime_connection"],
        active_peer["new_runtime_connection"]
    );
    subscriptions.push(subscribe(&fresh, &[&r, &d], "observer-rejoined-at-b".into()).await);
    for (peer, id) in [
        (&r, "observer-rejoined-at-r"),
        (&d, "observer-rejoined-at-d"),
    ] {
        let selection = try_subscribe(peer, &[&fresh], id.into())
            .await
            .unwrap_or_else(refusal);
        subscriptions.push(selection);
    }
    let reconnected_after =
        media::committed_observer_phase([&r.stream, &fresh.stream, &d.stream], 2, Instant::now())
            .await;
    let final_role = appearance(&mut witness, room, pid).await;
    assert_eq!(final_role, after);
    let proof = json!({"role_commit":role_commit,"stale_update_refusal":stale_update,"active_before":active_before,"active_after":active_after,"reconnected_after":reconnected_after,
        "connections":{"retained":r.evidence,"active_outgoing":active_peer,"fresh_outgoing":fresh.evidence,"incoming":d.evidence},
        "fresh_sendrecv_offer_refusal":offer_refusal,"subscriptions":subscriptions,"signed_after_rejoin":final_role});
    println!("committed-observer-media {proof}");
    for p in [r, fresh, d] {
        p.client.close(options()).await.unwrap();
    }
    manager.close(options()).await.unwrap();
    witness.shutdown().await.unwrap();
    proof
}

pub(in super::super) fn assert_policy(proof: &Value) {
    // A transport failure or stale selection cannot stand in for a policy denial.
    for outcome in std::iter::once(&proof["fresh_sendrecv_offer_refusal"])
        .chain(proof["subscriptions"].as_array().unwrap())
    {
        if let Some(problem) = outcome.get("problem") {
            assert!(
                problem["reason"] == "forbidden" || problem["code"] == "forbidden",
                "unrelated refusal leaves the probe inconclusive: {outcome}"
            );
        }
    }
    for phase in [&proof["active_after"], &proof["reconnected_after"]] {
        let counts = &phase["distinct_decoded_by_source_and_receiver"];
        assert_eq!(counts[1][0], 0, "retained decoded committed Observer");
        assert_eq!(counts[1][2], 0, "incoming decoded committed Observer");
        assert_eq!(
            phase["outgoing_receives_both"], true,
            "committed Observer lost listening"
        );
    }
}
