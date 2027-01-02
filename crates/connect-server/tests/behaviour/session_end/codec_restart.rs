//! The key of a Session is a hash, far above what canonical JSON can write
//! exactly. A change of the codecs of a running call saves it in such a text.
//! The server must start again with that record, and keep refusing a record
//! that names another call.
use super::*;
use std::time::Instant;

/// The number after `"subject":` in the saved command.
fn written_key(database: &Path) -> (i64, i64) {
    let journal = rusqlite::Connection::open(database).unwrap();
    let (exact, body): (i64, String) = journal
        .query_row(
            "SELECT session_k, CAST(body AS TEXT) FROM durable_journal_facts
             WHERE mutation_id = 'prefer-pcmu' AND subject_kind = 7",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let body: Value = serde_json::from_str(&body).unwrap();
    (exact, body["codec"]["subject"].as_i64().unwrap())
}

fn rewrite_key(database: &Path, from: i64, to: i64) {
    let journal = rusqlite::Connection::open(database).unwrap();
    let text = |key: i64| format!("\"subject\":{key},");
    let changed = journal
        .execute(
            "UPDATE durable_journal_facts
             SET body = CAST(replace(CAST(body AS TEXT), ?1, ?2) AS BLOB)
             WHERE mutation_id = 'prefer-pcmu' AND subject_kind = 7",
            [text(from), text(to)],
        )
        .unwrap();
    assert_eq!(changed, 1);
    assert_eq!(written_key(database).1, to);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_starts_again_after_a_codec_change_and_refuses_the_key_of_another_call() {
    let mut r = room(guest_scope(), vec![]).await;
    establish_call(&mut r).await;
    let Room {
        mut f,
        cid,
        host,
        guest,
        ..
    } = r;
    let scope = Scope {
        operations: vec!["session.update".into(), "operation.get".into()],
        recipients: vec!["*".into()],
    };
    let until = chrono::Utc::now().timestamp() + 600;
    let token = f
        .server
        .store
        .issue(&f.client.identity_id, scope, until)
        .unwrap()
        .token;
    let request = Request {
        operation_id: "prefer-pcmu".into(),
        conversation_id: cid.clone(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(1),
        action: Action::Renegotiate {
            codec_preferences: vec!["g.711-mu".into()],
        },
    };
    let answer = http(&f, &token)
        .await
        .session_command(request.clone())
        .await
        .unwrap();
    let connect_protocol::Outcome::SessionControl(policy) = &answer else {
        panic!("{answer:?}")
    };
    let reference = policy.codec_reconciliation.clone().unwrap().operation_id;
    let limit = Instant::now() + Duration::from_secs(10);
    let settled = loop {
        let record = operation_record(&f, &token, &cid, &reference)
            .await
            .unwrap();
        if record["state"] == "completed" {
            break record;
        }
        assert!(Instant::now() < limit, "{record}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(settled["result"]["counts"]["unchanged"], 2, "{settled}");
    let command = operation_record(&f, &token, &cid, "prefer-pcmu")
        .await
        .unwrap();
    drop((host, guest));
    f.server.shutdown().await.unwrap();
    let (exact, written) = written_key(&f.config.database);
    println!("key {exact}, in the saved command {written}");

    for _ in 0..2 {
        f.server = RunningCanonicalServer::start(f.config.clone())
            .await
            .unwrap();
        for (operation, before) in [(&*reference, &settled), ("prefer-pcmu", &command)] {
            let after = operation_record(&f, &token, &cid, operation).await.unwrap();
            assert_eq!(&after, before);
        }
        let replay = http(&f, &token)
            .await
            .session_command(request.clone())
            .await
            .unwrap();
        assert_eq!(replay, answer);
        f.server.shutdown().await.unwrap();
    }

    rewrite_key(&f.config.database, written, 101);
    let refused = RunningCanonicalServer::start(f.config.clone()).await;
    println!("another call's key: {:?}", refused.as_ref().err());
    assert!(refused.is_err());
    rewrite_key(&f.config.database, 101, written);
    f.server = RunningCanonicalServer::start(f.config.clone())
        .await
        .unwrap();
    f.server.shutdown().await.unwrap();
}
