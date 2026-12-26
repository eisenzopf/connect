//! The consultant or the agent is gone, so the server gives the call back by
//! itself (ORCH-CONSULT/party-gone, candidate-isolated, hold-ended). Nobody
//! asked for it: it is recorded in the consultation and is no operation.
use super::*;

impl Case {
    /// The private AI, or the agent it talks to, is lost during the talk.
    pub(super) fn server_returns(self) -> bool {
        matches!(
            self,
            Self::ContextRevoked
                | Self::RecordDeleted
                | Self::RecordExpired
                | Self::RecordListenerShareRevoked
                | Self::ProviderEnded
                | Self::SocketLost
                | Self::AutomaticNativeEndpointRevoked
                | Self::AutomaticRemoteEof
                | Self::AutomaticPrimaryEof
                | Self::AutomaticProviderCloseRecordOutage
        )
    }
}

fn recorded_ends(f: &Fixture, record: &str) -> Vec<Value> {
    let journal = rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let mut facts = journal
        .prepare(
            "SELECT json_extract(CAST(body AS TEXT),'$.data.change.ended')
             FROM durable_journal_facts
             WHERE subject_kind=39 AND json_extract(CAST(body AS TEXT),'$.data.origin.id')=?1
             AND json_type(CAST(body AS TEXT),'$.data.change.ended')='object' ORDER BY seq",
        )
        .unwrap();
    let ends = facts
        .query_map([record], |r| r.get::<_, String>(0))
        .unwrap()
        .map(|end| serde_json::from_str(&end.unwrap()).unwrap())
        .collect();
    ends
}

/// Wait for the recorded return, and prove what it restored and that nobody
/// can end the same consultation again. `lost` are the connections that are
/// gone; every other original one must have been kept.
pub(super) async fn observe(f: &Fixture, cid: &str, record: &str, revision: u64, lost: &[&str]) {
    // The caller hears the agent again at once. The case that waits for a
    // record to expire has already waited for the provider to stop.
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    let end = loop {
        let mut ends = recorded_ends(f, record);
        if let Some(end) = ends.pop() {
            assert!(ends.is_empty(), "the call was given back twice");
            break end;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "the server did not give the call back"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let part = |name: &str| -> Value { serde_json::from_str(end[name].as_str().unwrap()).unwrap() };
    let (plan, observation) = (part("plan"), part("observation"));
    assert_eq!(plan["restore"], true);
    assert_eq!(plan["consultation_record_id"], record);
    assert_eq!(observation["restored"], true);
    // Why it ended is who is gone: the consultant's private connection, and
    // with it exactly the original connections this case lost. The record
    // keeps their runtime names, and lists every original that came back.
    let names = |value: &Value| -> Vec<String> {
        let mut names: Vec<String> = value
            .as_array()
            .unwrap()
            .iter()
            .map(|name| name.as_str().unwrap().to_owned())
            .collect();
        names.sort();
        names
    };
    let gone = names(&observation["departed_connections"]);
    assert_eq!(
        gone.len(),
        lost.len(),
        "{gone:?} are gone, expected {lost:?}"
    );
    assert_eq!(gone, names(&plan["known_departed_connections"]));
    let kept = part("selection");
    let kept: Vec<&str> = kept
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["connection_id"].as_str().unwrap())
        .collect();
    for id in ["codec-source", "codec-target"] {
        assert_eq!(kept.contains(&id), !lost.contains(&id), "{id} in {kept:?}");
    }
    assert!(
        kept.iter().all(|id| !id.starts_with("pvc_")),
        "the private connection came back: {kept:?}"
    );
    for id in ["codec-source", "codec-target"] {
        assert_eq!(live::shown_live(f, cid, id), !lost.contains(&id), "{id}");
    }
    for id in lost {
        assert!(!live::shown_live(f, cid, id), "{id} outlived the return");
    }

    let current = session_now(f).topology_revision;
    assert!(current >= revision, "{current} after {revision}");

    // The consultation is over for every command.
    let mut grant = Scope::collaboration(vec!["*".into()]);
    grant.operations.push("session.consult.return".into());
    let store = f.server.store.clone();
    let identity = f.client.identity_id.clone();
    let key = tokio::task::spawn_blocking(move || {
        store.issue(&identity, grant, chrono::Utc::now().timestamp() + 600)
    })
    .await
    .unwrap()
    .unwrap();
    let mut config = canonical_http_config(f);
    config.credential = key.token;
    let mut client = CanonicalHttpClient::open(config).await.unwrap();
    let late = TransitionCommand {
        operation_id: "return-private-native".into(),
        conversation_id: cid.to_owned(),
        session_id: "native-session".into(),
        connection_id: Some("codec-target".into()),
        // The number the call has now, so that nothing but the finished
        // consultation can be the reason for the refusal.
        expected_revision: current,
        intent: TransitionIntent::ConsultReturn {
            consultation_record_id: record.into(),
            retained_connid: "codec-source".into(),
        },
        payload_extensions: Default::default(),
    };
    match client.transition(late).await {
        Err(connect_client::ClientError::Application(error)) => assert_eq!(error.code, "conflict"),
        other => panic!("a finished consultation was ended again: {other:?}"),
    }
    assert_eq!(evidence::reservations(f, "return-private-native"), 0);
    assert_eq!(recorded_ends(f, record).len(), 1);
}
