//! Recover the original signed control through a new client and server.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_end_recovers_one_original_receipt_and_one_event_through_http_and_restart() {
    const ID: &str = "sdk-guest-finish";
    let Room {
        mut f,
        cid,
        host,
        guest,
        mut guest_config,
        participants,
        ..
    } = room(guest_scope(), vec![]).await;
    let guest_pid = &participants[&guest_config.identity_id];
    let issuer =
        sdk::Client::from_authenticated_peer(guest, "tnt_default".parse().unwrap()).unwrap();
    let conversation = issuer.conversation_by_id(cid.parse().unwrap());
    let session = conversation.session_by_id(SESSION.parse().unwrap());
    let member = conversation
        .refresh(options())
        .await
        .unwrap()
        .participants
        .into_iter()
        .find(|p| p.id.as_str() == guest_pid && p.active)
        .unwrap();
    let prior = session.refresh(options()).await.unwrap();
    assert_eq!(prior.state, "accepted");
    assert_eq!(prior.topology_revision.get(), 1);
    let cursor = position(&f, &guest_config.credential, &cid).await;
    let observer_cursor = position(&f, &f.client.credential, &cid).await;
    let result = session
        .end(
            200,
            "finished".into(),
            prior.topology_revision,
            mutation(ID),
        )
        .await
        .unwrap();
    let saved = result.reference_json();
    let committed = result.wait(options()).await.unwrap();
    assert_eq!(committed.snapshot.state, sdk::OperationState::Completed);
    assert_eq!(committed.snapshot.key.operation_id.as_str(), ID);
    assert_eq!(committed.snapshot.key.command, "session.end");
    assert_eq!(
        committed.snapshot.key.scope.session_id.as_ref().unwrap(),
        session.id()
    );
    assert_eq!(
        committed
            .snapshot
            .key
            .scope
            .conversation_id
            .as_ref()
            .unwrap(),
        conversation.id()
    );
    assert!(committed.snapshot.key.scope.connection_id.is_none());
    let record = committed.snapshot.record_id.unwrap();
    assert!(!record.as_str().is_empty());
    let ended = committed.value.receipt_snapshot().unwrap();
    assert_eq!(ended.state, "ended");
    assert_eq!(ended.topology_revision.get(), 2);
    assert_eq!(session.refresh(options()).await.unwrap().state, "ended");
    assert!(!conversation.refresh(options()).await.unwrap().closed);
    let original = end(&cid, SESSION, ID, 1);
    let mut client = http(&f, &guest_config.credential).await;
    let replay = client.session_command(original.clone()).await.unwrap();
    let connect_protocol::Outcome::SessionControl(control) = &replay else {
        panic!("Session receipt")
    };
    assert_eq!(control.session.state, "ended");
    assert_eq!(control.session.topology_revision, 2);
    let http_record = operation_record(&f, &guest_config.credential, &cid, ID)
        .await
        .unwrap();
    assert_eq!(http_record["record_id"], record.as_str());
    assert_eq!(http_record["state"], "completed");
    assert_eq!(http_record["command_type"], "session.end");
    assert_eq!(http_record["operation_id"], ID);
    assert_eq!(
        http_record["result"],
        serde_json::to_value(&replay).unwrap()
    );
    let changed = session
        .end(200, "other".into(), prior.topology_revision, mutation(ID))
        .await;
    assert!(
        matches!(&changed, Err(e) if e.certainty == sdk::Certainty::Refused && e.kind == sdk::ErrorKind::Conflict),
        "changed retry must be refused as a conflict, got {:?}",
        changed
            .as_ref()
            .err()
            .map(|err| (&err.kind, &err.certainty))
    );
    assert_eq!(
        client.session_command(original.clone()).await.unwrap(),
        replay
    );
    let owner = resume(&f, &guest_config.credential, &cid, &cursor).await;
    let terminal = only_end(
        &owner,
        SESSION,
        Some(ID),
        guest_pid,
        member.membership_epoch,
        2,
    );
    let observer = resume(&f, &f.client.credential, &cid, &observer_cursor).await;
    assert_eq!(
        only_end(
            &observer,
            SESSION,
            None,
            guest_pid,
            member.membership_epoch,
            2
        )
        .data,
        terminal.data
    );
    issuer.close(options()).await.unwrap();
    host.close();
    drop(client);
    f.server.shutdown().await.unwrap();
    f.server = RunningCanonicalServer::start(f.config.clone())
        .await
        .unwrap();
    guest_config.endpoint = f.server.address;
    let fresh = sdk::Client::connect(guest_config.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let historical = fresh
        .restore(saved, fresh.operation_kinds().session_end)
        .unwrap();
    let restored = historical.wait(options()).await.unwrap();
    assert_eq!(restored.snapshot.record_id, Some(record));
    assert_eq!(restored.value.id(), session.id());
    assert_eq!(restored.value.receipt_snapshot().unwrap().state, "ended");
    let now = restored.value.refresh(options()).await.unwrap();
    assert_eq!(now.state, "ended");
    assert_eq!(now.topology_revision, ended.topology_revision);
    let again = restored
        .value
        .end(
            200,
            "finished".into(),
            now.topology_revision,
            mutation("fresh-terminal"),
        )
        .await;
    // This guest's Session presence ended with the original command.
    // Only a manager can reach the terminal topology check on a new command.
    assert_refused(again, sdk::ErrorKind::Authentication, "fresh-terminal");
    f.client.endpoint = f.server.address;
    let owner = sdk::Client::connect(f.client.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let room = owner.conversation_by_id(cid.parse().unwrap());
    let repeated = room
        .session_by_id(SESSION.parse().unwrap())
        .end(
            200,
            "finished".into(),
            now.topology_revision,
            mutation("manager-terminal"),
        )
        .await;
    assert_refused(repeated, sdk::ErrorKind::Conflict, "manager-terminal");
    let replayed = http(&f, &guest_config.credential)
        .await
        .session_command(original)
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(&replayed).unwrap(),
        http_record["result"]
    );
    let resumed = resume(&f, &guest_config.credential, &cid, &cursor).await;
    let mut replayed_event = only_end(
        &resumed,
        SESSION,
        Some(ID),
        guest_pid,
        member.membership_epoch,
        2,
    );
    // Each authorized read seals a fresh cursor. Compare every fact and prove
    // both opaque cursors still resume at the identical journal boundary.
    assert!(replayed_event.cursor != terminal.cursor);
    let original_tail = resume(&f, &guest_config.credential, &cid, &terminal.cursor).await;
    let replay_tail = resume(&f, &guest_config.credential, &cid, &replayed_event.cursor).await;
    let ids = |events: &[JournalEvent]| {
        events
            .iter()
            .map(|e| e.event_id.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(&original_tail), ids(&replay_tail));
    assert!(original_tail
        .iter()
        .all(|event| event.event_id != terminal.event_id
            && !matches!(event.data, JournalData::SessionEnded(_))));
    replayed_event.cursor.clone_from(&terminal.cursor);
    assert!(
        replayed_event == terminal,
        "terminal fact changed on replay"
    );
    // The original issuer can no longer read or resubmit the same receipt
    // once their Conversation membership has been withdrawn.
    let revision = room.refresh(options()).await.unwrap().revision;
    room.participant_by_id(member.id)
        .remove(revision, mutation("after-end-remove"))
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    // Reading the original cannot change its mutation certainty.
    let denied = historical
        .status(options())
        .await
        .err()
        .expect("withdrawn reader");
    assert_eq!(denied.kind, sdk::ErrorKind::Authentication);
    assert_eq!(denied.certainty, sdk::Certainty::ReadOnly);
    assert_eq!(denied.operation.unwrap().operation_id.as_str(), ID);
    // The End is still addressed to this guest. The history read every
    // recipient uses checks current authorization, so it serves nothing now.
    let history = http(&f, &guest_config.credential)
        .await
        .subscribe_conversation(
            &cid,
            serde_json::from_value(json!({"after": &cursor, "live": false, "limit": 64})).unwrap(),
        )
        .await;
    assert!(
        matches!(&history, Err(ClientError::Application(e)) if e.code == "forbidden"),
        "a removed recipient read its history: {:?}",
        history.map(|batch| batch
            .frames
            .iter()
            .map(|f| f.kind().to_owned())
            .collect::<Vec<_>>())
    );
    let denied = restored
        .value
        .end(
            200,
            "finished".into(),
            prior.topology_revision,
            mutation(ID),
        )
        .await;
    assert_refused(denied, sdk::ErrorKind::Authentication, ID);
    let denied = restored
        .value
        .end(
            200,
            "finished".into(),
            prior.topology_revision,
            mutation("removed-terminal"),
        )
        .await;
    assert_refused(denied, sdk::ErrorKind::Authentication, "removed-terminal");
    owner.close(options()).await.unwrap();
    fresh.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
}

fn assert_refused<T>(result: sdk::Result<T>, kind: sdk::ErrorKind, original: &str) {
    let Err(error) = result else {
        panic!("unexpected acceptance")
    };
    assert_eq!(error.kind, kind);
    assert_eq!(error.certainty, sdk::Certainty::Refused);
    assert_eq!(error.operation.unwrap().operation_id.as_str(), original);
}
