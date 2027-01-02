//! A result that cannot be saved is told as "committing". The connection of
//! that command goes on, and its person can still hang up.
use super::*;
use codecs::Running;

const TRIGGER: &str = "unsaved_result_failure";

fn scope(cid: &str, operation: &str, revision: Option<u64>) -> CommandScope {
    CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        connection_id: Some("codec-target".into()),
        operation_id: Some(operation.into()),
        expected_revision: revision,
    }
}

/// Mute the target while the result of exactly that command cannot be saved.
async fn unsaved_mute(operation: &str) -> (Running, rusqlite::Connection) {
    let (mut s, c) = refusing(operation).await;
    let answer = update(
        &mut s,
        operation,
        2,
        json!({"action":"mute","streams":["codec-monitor"]}),
    )
    .await
    .unwrap();
    assert_eq!(answer["state"], "committing");
    assert!(answer.get("result").is_none());
    assert_eq!(command_facts(&c, operation).results, 0);
    (s, c)
}

/// Two people in a call whose store refuses the result of one command.
async fn refusing(operation: &str) -> (Running, rusqlite::Connection) {
    let f = Fixture::with_native_end_scope("EdDSA", 12).await;
    let s = codecs::setup_started(f, (), "unsaved-target-offer", "unsaved-source-offer")
        .await
        .0;
    let c = rusqlite::Connection::open(&s.f.config.database).unwrap();
    refuse_fact(&c, TRIGGER, operation, "$.change.Device.Result");
    (s, c)
}

/// The reply of one signed gate change, or its refusal code.
async fn update(
    s: &mut Running,
    operation: &str,
    revision: u64,
    change: Value,
) -> Result<Value, String> {
    let id = s.clients[1]
        .send_value(
            "connection.update",
            change,
            scope(&s.cid, operation, Some(revision)),
        )
        .await
        .unwrap();
    let mut told = None;
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(4), s.clients[1].receive_control())
            .await
            .expect("the command got no answer")
            .unwrap();
        if frame.original()["in_reply_to"] != id {
            continue; // News about the other person.
        }
        let payload = frame.original()["payload"].clone();
        match frame.kind() {
            "operation.updated" => told = Some(payload),
            "ack" => return Ok(told.unwrap()),
            "error" => return Err(payload.to_string()),
            kind => panic!("unexpected {kind}: {payload}"),
        }
    }
}

/// When the result of a command was saved, in journal order.
fn result_position(c: &rusqlite::Connection, operation: &str) -> u64 {
    c.query_row(
        "SELECT fact.seq FROM durable_journal_facts AS fact
         JOIN durable_journal_facts AS original ON original.seq=fact.original_seq
         WHERE original.mutation_id=?1
           AND json_extract(CAST(fact.body AS TEXT),'$.change.Device.Result') IS NOT NULL",
        [operation],
        |r| r.get(0),
    )
    .unwrap()
}

#[tokio::test]
async fn an_unsaved_result_is_answered_and_its_connection_goes_on_and_can_be_ended() {
    let (mut s, c) = unsaved_mute("unsaved-mute").await;

    // The same connection is served at once.
    let id = s.clients[1].keepalive().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), reply(&mut s.clients[1], &id, "ack"))
        .await
        .unwrap();
    // Nobody is given anything on the strength of an unsaved result.
    let told = gates::readiness(&s.f, &s.cid).await;
    assert_eq!(told["stream_revision"], 2);
    // No right of the command is held while its result waits.
    let store = s.f.server.store.clone();
    let identity = s.f.client.identity_id.clone();
    let held =
        [
            connect_store::AuthorityScope::identity(&identity, connect_store::AuthorityMode::Write)
                .unwrap(),
        ];
    tokio::task::spawn_blocking(move || {
        let wait = connect_store::AuthorityWait::new(Duration::from_secs(2));
        store.acquire_authority(&held, &wait).map(drop)
    })
    .await
    .unwrap()
    .unwrap();
    // One unsaved result per connection: the next change is refused readably
    // and leaves nothing behind.
    let unmute = json!({"action":"unmute","streams":["codec-monitor"]});
    let refused = update(&mut s, "unsaved-next", 2, unmute).await.unwrap_err();
    assert!(refused.contains("operation_conflict"), "{refused}");
    assert_eq!(command_facts(&c, "unsaved-next").accepted, 0);

    // The person hangs up. The media ends now, its record waits its turn.
    let ended = end_native_connection(
        &mut s.clients[1],
        &s.cid,
        "codec-target",
        "unsaved-end",
        None,
        "committing",
    )
    .await;
    assert!(ended.get("result").is_none());
    wait_slots(&s.f, 1).await;
    for operation in ["unsaved-mute", "unsaved-end"] {
        assert_eq!(command_facts(&c, operation).results, 0, "{operation}");
    }

    c.execute_batch(&format!("DROP TRIGGER {TRIGGER}")).unwrap();
    save_something(&s.f, &s.cid, "unsaved-mute", "unsaved-wake").await;
    for operation in ["unsaved-mute", "unsaved-end"] {
        wait_native_operation(&s.f, &s.f.client.credential, &s.cid, operation).await;
        assert_eq!(command_facts(&c, operation).results, 1, "{operation}");
    }
    assert!(result_position(&c, "unsaved-mute") < result_position(&c, "unsaved-end"));
    wait_slots(&s.f, 1).await;
    for client in &mut s.clients {
        client.close();
    }
    s.f.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_lost_connection_ends_its_media_while_its_result_is_unsaved() {
    let (mut s, c) = unsaved_mute("unsaved-before-loss").await;
    s.clients[1].close();
    wait_slots(&s.f, 1).await;
    assert_eq!(command_facts(&c, "unsaved-before-loss").results, 0);
    c.execute_batch(&format!("DROP TRIGGER {TRIGGER}")).unwrap();
    save_something(&s.f, &s.cid, "unsaved-before-loss", "unsaved-loss-wake").await;
    wait_native_operation(&s.f, &s.f.client.credential, &s.cid, "unsaved-before-loss").await;
    s.clients[0].close();
    s.f.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_shutdown_that_loses_an_unsaved_result_reports_failure() {
    let (mut s, c) = unsaved_mute("unsaved-at-stop").await;
    for client in &mut s.clients {
        client.close();
    }
    wait_slots(&s.f, 0).await;
    assert!(s.f.server.shutdown().await.is_err());
    assert_eq!(command_facts(&c, "unsaved-at-stop").results, 0);
}

/// Give the other person of the call another role, as its owner.
async fn role(s: &mut Running, operation: &str, role: &str) {
    let revision = codecs::topology_revision(&s.f, &s.cid).await;
    let request = Request {
        operation_id: operation.into(),
        conversation_id: s.cid.clone(),
        session_id: "native-session".into(),
        by_participant: None,
        expected_revision: Some(revision),
        action: Action::Role {
            participant_id: capabilities::participant(&s.f, "codec-source"),
            role: role.into(),
        },
    };
    tokio::time::timeout(
        Duration::from_secs(4),
        s.clients[1].session_command(request),
    )
    .await
    .expect("the change of a role got no answer")
    .unwrap();
}

async fn somebody_changes_while_unsaved(change: Value, back: Option<Value>) {
    let (mut s, c) = refusing("unsaved-first").await;
    let answer = update(&mut s, "unsaved-first", 2, change.clone())
        .await
        .unwrap();
    assert_eq!(answer["state"], "committing");
    gates::audible(&mut s, 0, 61000).await;

    // Losing a right does not wait for the unsaved result.
    role(&mut s, "unsaved-demotion", "observer").await;
    gates::silent(&mut s, 0, 62000).await;
    assert_eq!(command_facts(&c, "unsaved-first").results, 0);

    c.execute_batch(&format!("DROP TRIGGER {TRIGGER}")).unwrap();
    // This change is what lets the result be saved.
    role(&mut s, "unsaved-return", "speaker").await;
    let credential = s.f.client.credential.clone();
    wait_native_operation(&s.f, &credential, &s.cid, "unsaved-first").await;
    gates::audible(&mut s, 0, 63000).await;

    // The connection takes its next command, and that one has its effect.
    let revision = gates::readiness(&s.f, &s.cid).await["stream_revision"]
        .as_u64()
        .unwrap();
    let next = back.unwrap_or(change);
    let answer = update(&mut s, "unsaved-second", revision, next)
        .await
        .unwrap();
    assert_eq!(answer["state"], "completed", "{answer}");
    gates::audible(&mut s, 1, 64000).await;
    for client in &mut s.clients {
        client.close();
    }
    s.f.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_role_change_during_an_unsaved_quality_result_applies_at_once_and_leaves_no_block() {
    let quality = json!({"action":"quality","quality_interval_ms":900});
    somebody_changes_while_unsaved(quality, None).await;
}

#[tokio::test]
async fn a_role_change_during_an_unsaved_mute_applies_at_once_and_leaves_no_block() {
    let gate = |action: &str| json!({"action":action,"streams":["codec-monitor"]});
    somebody_changes_while_unsaved(gate("mute"), Some(gate("unmute"))).await;
}

#[tokio::test]
async fn a_refused_sign_in_renewal_gets_the_unsaved_result_saved_on_a_quiet_server() {
    let (mut s, c) = unsaved_mute("unsaved-before-renewal").await;
    let store = &s.f.server.store;
    let actor = store.authenticate(&s.f.client.credential).unwrap();
    let until = chrono::Utc::now().timestamp() + 300;
    let next = store
        .issue(&actor.identity_id, actor.scope.clone(), until)
        .unwrap();
    dtmf::bind_fixture_successor(&s.f, &s.f.client, &next.id, "unsaved-successor");
    let refused = s.clients[1].refresh_credential(next.token.clone()).await;
    assert!(refused.is_err(), "the renewal passed an unsaved result");
    tokio::time::sleep(Duration::from_millis(300)).await;
    c.execute_batch(&format!("DROP TRIGGER {TRIGGER}")).unwrap();
    // Nobody writes, so nothing tells the server that it can save again.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(command_facts(&c, "unsaved-before-renewal").results, 0);

    // The person signs in again. No other command is sent.
    let renewed = async {
        while s.clients[1]
            .refresh_credential(next.token.clone())
            .await
            .is_err()
        {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(8), renewed)
        .await
        .expect("the sign-in could never be renewed");
    assert_eq!(command_facts(&c, "unsaved-before-renewal").results, 1);
    gates::audible(&mut s, 0, 65000).await;
    for client in &mut s.clients {
        client.close();
    }
    s.f.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_capability_saved_after_its_connection_ended_is_told_to_nobody() {
    let (mut s, c) = refusing("unsaved-capability").await;
    let person = capabilities::participant(&s.f, "codec-target");
    let id = s.clients[1]
        .send_value(
            "capability.advertise",
            json!({
                "by_participant":person,
                "capabilities":{"audio_codecs":[{"name":"pcmu","params":{}}]},
                "trigger":"endpoint-change"
            }),
            scope(&s.cid, "unsaved-capability", Some(2)),
        )
        .await
        .unwrap();
    reply(&mut s.clients[1], &id, "operation.updated").await;
    reply(&mut s.clients[1], &id, "ack").await;
    end_native_connection(
        &mut s.clients[1],
        &s.cid,
        "codec-target",
        "unsaved-end",
        None,
        "committing",
    )
    .await;
    wait_slots(&s.f, 1).await;
    c.execute_batch(&format!("DROP TRIGGER {TRIGGER}")).unwrap();
    save_something(&s.f, &s.cid, "unsaved-capability", "unsaved-wake").await;
    for operation in ["unsaved-capability", "unsaved-end"] {
        wait_native_operation(&s.f, &s.f.client.credential, &s.cid, operation).await;
    }
    assert!(result_position(&c, "unsaved-capability") < result_position(&c, "unsaved-end"));
    // The other person is told of the end and never of that declaration.
    for _ in 0..2 {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let id = s.clients[0].keepalive().await.unwrap();
        loop {
            let frame = s.clients[0].receive().await.unwrap();
            assert_ne!(frame.kind(), "capability.advertise");
            if frame.original()["in_reply_to"] == id {
                break;
            }
        }
    }
    for client in &mut s.clients {
        client.close();
    }
    s.f.server.shutdown().await.unwrap();
}
