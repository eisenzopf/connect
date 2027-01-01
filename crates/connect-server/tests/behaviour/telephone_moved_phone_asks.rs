//! Somebody moved their call to a phone and asks there to talk with a third
//! person in private. The agent they were talking with waits, hears nothing
//! of it and is not heard. Then the same phone call goes on with the agent.
use super::*;

const ASKED: [&str; 3] = [
    "session.consult",
    "session.consult.return",
    "operation.cancel",
];

/// The person on the phone asks with their own sign-in, and the consulted
/// person connects.
async fn asked_from_the_phone(
    m: &mut Moved,
    id: &str,
) -> Result<(CanonicalHttpClient, u16), String> {
    let asking = Asker {
        cid: &m.call.cid,
        identity: &m.host.owner.identity_id,
        participant: &m.call.owner_participant,
        from: &m.phone,
        reader: &m.call.remote_config,
    };
    consulted_connects(&m.host, asking, &mut m.person, REMOTE, id).await
}
/// As above. Returns once the private talk is open.
async fn private_from_the_phone(
    m: &mut Moved,
    id: &str,
) -> Result<(CanonicalHttpClient, u16, String), String> {
    let (mut http, handle) = asked_from_the_phone(m, id).await?;
    let until = Instant::now() + Duration::from_secs(20);
    let mut tick = tokio::time::interval(AUDIO_FRAME_PERIOD);
    for frame in 1u32.. {
        tick.tick().await;
        m.route.phone.speak().await;
        m.person.speak(handle);
        if !frame.is_multiple_of(10) {
            continue;
        }
        let current = http
            .operation_get(id, of_the_phone(m))
            .await
            .map_err(failed("status"))?;
        let state = state_of(&current);
        if state == "completed" {
            let record = current.record_id.unwrap().as_str().to_owned();
            return Ok((http, handle, record));
        }
        if terminal(&state) || Instant::now() >= until {
            return Err(shown(&current));
        }
    }
    unreachable!()
}
fn of_the_phone(m: &Moved) -> CommandScope {
    CommandScope {
        connection_id: Some(m.phone.clone()),
        ..source_scope(&m.call.cid)
    }
}
async fn going_back(m: &Moved, record: &str, id: &str) -> TransitionCommand {
    TransitionCommand {
        operation_id: id.into(),
        conversation_id: m.call.cid.clone(),
        session_id: SESSION.into(),
        connection_id: Some(m.phone.clone()),
        expected_revision: topology_revision(&m.call.remote_config, &m.call.cid).await,
        intent: TransitionIntent::ConsultReturn {
            consultation_record_id: record.into(),
            retained_connid: REMOTE.into(),
        },
        payload_extensions: Default::default(),
    }
}
async fn back_to_the_agent(
    m: &Moved,
    http: &mut CanonicalHttpClient,
    record: &str,
    id: &str,
) -> OperationUpdated {
    let back = going_back(m, record, id).await;
    http.transition(back).await.unwrap();
    settled(http, &of_the_phone(m), id).await
}
async fn settled(
    http: &mut CanonicalHttpClient,
    scope: &CommandScope,
    id: &str,
) -> OperationUpdated {
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        let current = http.operation_get(id, scope.clone()).await.unwrap();
        if terminal(&state_of(&current)) {
            return current;
        }
        assert!(Instant::now() < until, "still open: {}", shown(&current));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
/// The phone and the consulted person hear each other, and the agent is out
/// of it in both directions.
async fn only_phone_and_consulted_talk(m: &mut Moved, handle: u16, when: &str) {
    let phone = heard_from(m, handle, Voice::Phone).await;
    let consulted = heard_from(m, handle, Voice::Consulted).await;
    let agent = heard_from(m, handle, Voice::Agent).await;
    observe(when, format!("{phone:?} {consulted:?} {agent:?}"));
    assert!(phone[1] > 30, "{when}: the phone is not heard: {phone:?}");
    assert!(
        consulted[2] > 30,
        "{when}: the consulted person is not heard: {consulted:?}"
    );
    let leaked = (phone[0], consulted[0]);
    assert_eq!(leaked, (0, 0), "{when}: the agent hears the pair");
    assert_eq!(agent, [0; 3], "{when}: somebody hears the agent");
    assert_eq!(m.route.phone.calls(), 1, "{when}: the phone rang again");
    assert!(!m.route.phone.received(Method::Bye), "{when}: hung up");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn somebody_whose_call_moved_to_a_phone_talks_in_private_and_goes_back() {
    let mut m = Moved::new().await;
    let id = "consult-from-phone";
    let (mut http, handle, record) = private_from_the_phone(&mut m, id).await.unwrap();
    only_phone_and_consulted_talk(&mut m, handle, "private").await;
    let lock = lock_the_database(&m.host);
    only_phone_and_consulted_talk(&mut m, handle, "private, database locked").await;
    lock.execute_batch("ROLLBACK").unwrap();
    // A key of the phone reaches its private partner, and not the agent.
    m.route.phone.acknowledged_digit("7").await;
    let soon = Duration::from_secs(3);
    let partner = tokio::time::timeout(soon, received_tone(&mut m.person.client)).await;
    assert_eq!(partner.unwrap().original()["payload"]["digits"], "7");

    let ended = back_to_the_agent(&m, &mut http, &record, "back-to-agent").await;
    assert_eq!(state_of(&ended), "completed", "{}", shown(&ended));
    assert_forgotten(&m.host, &record);
    both_still_talk(&mut m, "after the return").await;
    let left = heard_from(&mut m, handle, Voice::Consulted).await;
    assert_eq!(left, [0; 3], "the consulted person is still heard");
    assert_eq!(heard_from(&mut m, handle, Voice::Phone).await[1], 0);
    next_key_from_the_phone(&mut m, "8").await;
    m.finish().await;
}

/// The server can call somebody, so it looks at who is asked before it does
/// anything. Somebody who comes with a device of their own is not called.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_phone_talks_in_private_on_a_server_that_can_call() {
    let (mut m, theirs, _) = on_a_server_that_calls().await;
    let id = "consult-from-phone";
    let (mut http, handle, record) = private_from_the_phone(&mut m, id).await.unwrap();
    only_phone_and_consulted_talk(&mut m, handle, "private").await;
    let ended = back_to_the_agent(&m, &mut http, &record, "back-to-agent").await;
    assert_eq!(state_of(&ended), "completed", "{}", shown(&ended));
    both_still_talk(&mut m, "after the return").await;
    assert_eq!(theirs.calls(), 0, "somebody else was called");
    m.finish().await;
}

/// From the phone, somebody whom the server would have to call is not reached.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nobody_is_called_when_a_moved_phone_asks() {
    let (mut m, theirs, called) = on_a_server_that_calls().await;
    let person = added_to_the_call(&m, &called, "human").await;
    let key = m.host.issue(&m.host.owner.identity_id, &ASKED);
    let mut http = CanonicalHttpClient::open(m.host.http_config(&key.token))
        .await
        .unwrap();
    let private = [m.call.owner_participant.as_str(), person.as_str()];
    let command = request(&m, "consult-called", (&m.phone, REMOTE), private).await;
    http.transition(command).await.unwrap();
    let ended = settled(&mut http, &of_the_phone(&m), "consult-called").await;
    assert_not_applied(&ended);
    both_still_talk(&mut m, "afterwards").await;
    assert_eq!(theirs.calls(), 0, "the consultant was called");
    m.finish().await;
}

/// All three talk without a pause from before the private talk opens until
/// after the return. Not one packet of the consulted person gets to the agent,
/// and none of the agent to the consulted person. From the moment the private
/// talk is reported open until the phone goes back, the agent and the phone hear
/// nothing of each other either.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_word_slips_through_when_a_moved_phone_opens_or_ends_a_private_talk() {
    const BACK: &str = "back-without-a-pause";
    let mut m = Moved::new().await;
    let id = "phone-consults-without-a-pause";
    let (mut http, handle) = asked_from_the_phone(&mut m, id).await.unwrap();
    let (cid, reader) = (m.call.cid.clone(), m.call.remote_config.clone());
    let (scope, mut back) = (of_the_phone(&m), going_back(&m, "later", BACK).await);
    let counts = Cell::new(Heard::default());
    let story = async {
        let opened = settled(&mut http, &scope, id).await;
        assert_eq!(state_of(&opened), "completed", "{}", shown(&opened));
        let start = counts.get();
        // What was already under way to a listener may still arrive.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let private = counts.get();
        tokio::time::sleep(Duration::from_millis(1400)).await;
        back.intent = TransitionIntent::ConsultReturn {
            consultation_record_id: opened.record_id.unwrap().as_str().into(),
            retained_connid: REMOTE.into(),
        };
        back.expected_revision = topology_revision(&reader, &cid).await;
        let (late, apart) = (between(start, private), between(private, counts.get()));
        http.transition(back).await.unwrap();
        (settled(&mut http, &scope, BACK).await, late, apart)
    };
    let person = (&mut m.person, handle);
    let (agent, phone) = (&mut m.call.remote, &m.route.phone);
    let (ended, late, apart) = while_all_talk(agent, person, phone, &counts, story).await;
    let heard = counts.get();
    assert_eq!(state_of(&ended), "completed", "{}", shown(&ended));
    observe("heard without a pause", format!("{heard:?}"));
    observe("of it under way when it opened", format!("{late:?}"));
    observe("of it until the phone goes back", format!("{apart:?}"));
    let [agent, consulted, phone] = apart;
    assert_eq!(agent, [0; 3], "the agent heard somebody: {apart:?}");
    assert_eq!(phone[0], 0, "the phone heard the agent: {apart:?}");
    assert!(
        phone[1] > 30 && consulted[2] > 30,
        "no private talk: {apart:?}"
    );
    let [agent, consulted, phone]: Heard = heard;
    assert_eq!(
        agent[1], 0,
        "the agent heard the consulted person: {heard:?}"
    );
    assert_eq!(
        consulted[0], 0,
        "the consulted person heard the agent: {heard:?}"
    );
    assert!(
        agent[2] > 15 && phone[0] > 15,
        "no call after it: {heard:?}"
    );
    both_still_talk(&mut m, "after the return").await;
    m.finish().await;
}

/// The phone hangs up or loses its route account in the private talk. Nobody
/// gets a way around it: what is left of the pair stays apart from the agent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_phone_that_goes_in_its_own_private_talk_leaves_nothing_open() {
    for case in ["hung up", "route revoked", "person removed"] {
        let mut m = Moved::new().await;
        let id = "consult-phone-goes";
        let (_http, handle, record) = private_from_the_phone(&mut m, id).await.unwrap();
        only_phone_and_consulted_talk(&mut m, handle, case).await;
        match case {
            "hung up" => m.route.phone.hang_up().await,
            "route revoked" => m.host.revoke(&m.route.route_token).await,
            _ => remove_owner(&m.host, &m.call).await,
        }
        let until = Instant::now() + Duration::from_secs(10);
        let service = m.host.server().service.clone();
        while service
            .live_consultation_for_test(SESSION, &record)
            .unwrap()
            .is_some()
        {
            assert!(Instant::now() < until, "{case}: still held");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(
            heard_from(&mut m, handle, Voice::Phone).await,
            [0; 3],
            "{case}"
        );
        assert_eq!(
            heard_from(&mut m, handle, Voice::Consulted).await[0],
            0,
            "{case}"
        );
        assert_eq!(
            heard_from(&mut m, handle, Voice::Agent).await[1],
            0,
            "{case}"
        );
        assert_eq!(m.route.phone.calls(), 1, "{case}: the phone rang again");
        m.finish().await;
    }
}

/// The phone's account loses the right to send keys in the middle of the
/// private talk. The talk goes on, and no key gets through any more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_phone_that_may_send_no_keys_any_more_keeps_its_private_talk() {
    let mut account = Scope::collaboration(vec!["*".into()]);
    for right in ["admin", "stream.subscribe", "dtmf.receive", "dtmf.send"] {
        account.operations.push(right.into());
    }
    let mut left = account.operations.clone();
    left.retain(|right| right != "dtmf.send");
    let mut m = Moved::with_account(account).await;
    let id = "consult-loses-keys";
    let (_http, handle, _) = private_from_the_phone(&mut m, id).await.unwrap();
    m.route.phone.acknowledged_digit("7").await;
    let soon = Duration::from_secs(3);
    let key = tokio::time::timeout(soon, received_tone(&mut m.person.client)).await;
    assert_eq!(key.unwrap().original()["payload"]["digits"], "7");

    let store = m.host.server().store.clone();
    let admin = store.authenticate(&m.host.admin).unwrap();
    let route = store.authenticate(&m.route.route_token).unwrap();
    tokio::task::spawn_blocking(move || {
        store.set_credential_operations_for_test(
            &admin,
            &route.identity_id,
            &route.credential_id,
            &left,
        )
    })
    .await
    .unwrap()
    .unwrap();
    m.route.phone.digit("4").await;
    only_phone_and_consulted_talk(&mut m, handle, "no more keys").await;
    // The final read expires and retires this client.
    let key = tokio::time::timeout(soon, received_tone(&mut m.person.client)).await;
    assert!(key.is_err(), "a key got through: {key:?}");
    m.finish().await;
}

/// Only the phone's own person can ask from it. Nobody can be in the pair and
/// wait at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nobody_else_asks_from_a_moved_phone() {
    let mut m = Moved::new().await;
    let (mut http, _) = agent(&m.host).await;
    let (agent, owner, person) = (
        m.call.remote_participant.clone(),
        m.call.owner_participant.clone(),
        m.person.participant.clone(),
    );
    let phone = m.phone.clone();
    for (case, pair, [one, two], answer) in [
        (
            "asked-from-the-phone",
            (phone.as_str(), REMOTE),
            [&owner, &person],
            "forbidden",
        ),
        (
            "agent-and-phone",
            (REMOTE, phone.as_str()),
            [&agent, &owner],
            "invalid-request",
        ),
    ] {
        let command = request(&m, case, pair, [one, two]).await;
        assert_eq!(code(http.transition(command).await), answer, "{case}");
    }
    // Their own sign-in needs the right to ask.
    let key = m.host.issue(&m.host.owner.identity_id, &ASKED[1..]);
    let mut own = CanonicalHttpClient::open(m.host.http_config(&key.token))
        .await
        .unwrap();
    let command = request(&m, "own-phone", (&phone, REMOTE), [&owner, &person]).await;
    assert_eq!(code(own.transition(command).await), "forbidden");
    both_still_talk(&mut m, "after the refusals").await;
    m.finish().await;
}
