//! The new agent of a phone caller asks to go on with another device.
use super::*;

/// Not yet: a move needs a second connected person with full rights beside it,
/// and the former agent only listens now.
pub(super) async fn is_refused_another_device(
    f: &Fixture,
    peers: &mut Vec<Peer>,
    who: usize,
    beside: usize,
    cid: &str,
) {
    const OPERATION: &str = "the-new-agent-changes-device";
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("connection.replace".into());
    let store = &f.server.store;
    let expires_at = chrono::Utc::now().timestamp() + 600;
    // People move their own connection.
    let key = store
        .issue(&peers[who].identity, scope, expires_at)
        .unwrap();
    let mut config = canonical_http_config(f);
    config.credential = key.token;
    let mut controller = CanonicalHttpClient::open(config).await.unwrap();
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["stream.subscribe", "dtmf.send", "dtmf.receive"].map(String::from));
    let old = &peers[who];
    let device = party_with_scope(f, &old.identity, 471, vec!["audio".into()], scope);
    let command = TransitionCommand {
        operation_id: OPERATION.into(),
        conversation_id: cid.into(),
        session_id: "native-session".into(),
        connection_id: Some(old.id.clone()),
        expected_revision: revision(f),
        intent: TransitionIntent::Replace {
            endpoint_id: Some(endpoint_of(f, &device.device_id)),
            candidate_connid: None,
            retained_connid: peers[beside].id.clone(),
            video: None,
        },
        payload_extensions: Default::default(),
    };
    let refused = with_live_media(peers, None, controller.transition(command)).await;
    let Err(connect_client::ClientError::Application(refused)) = refused else {
        panic!("a move without a second person who may speak: {refused:?}")
    };
    assert_eq!(refused.code, "forbidden");
}
