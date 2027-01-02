//! A private consultation while the other person waits on a phone to which
//! they moved the call. While the two talk in private the phone hears nobody
//! and nobody hears it, and its call stays up. Then the call is given back,
//! or the private talk ends with the consulted person, and the agent and the
//! phone talk again.
//!
//! `connect serve` installs a preparer for private talks only when hosted
//! assistants are configured. Both servers do the same here.
use super::*;
use connect_protocol::provisioning::{IdentityKind, ProvisioningCommand, ProvisioningOutcome};
use std::cell::Cell;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

#[path = "telephone_marked_voices.rs"]
mod marked_voices;
use marked_voices::{between, while_all_talk, Heard};

/// What hosts the assistants of a server. It counts the consultations that it
/// was asked to prepare, and prepares nothing.
#[derive(Default)]
struct Preparer(AtomicUsize);
#[async_trait::async_trait]
impl connect_service::ConsultationInitializer for Preparer {
    async fn initialize(
        &self,
        _: connect_service::ConsultationInitialization,
    ) -> connect_protocol::Result<()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    async fn silence(&self, _: &str) -> connect_protocol::Result<()> {
        Ok(())
    }
    fn cancel(&self) {}
    async fn drain(&self) -> connect_protocol::Result<()> {
        Ok(())
    }
}
fn install(host: &Host) -> Arc<Preparer> {
    let preparer = Arc::new(Preparer::default());
    host.server()
        .service
        .install_consultation_initializer(preparer.clone())
        .unwrap();
    preparer
}

/// The agent's own client, and the key it asks with.
async fn agent(host: &Host) -> (CanonicalHttpClient, String) {
    let key = host.issue(
        &host.peer.identity_id,
        &[
            "session.consult",
            "session.consult.return",
            "operation.cancel",
        ],
    );
    let client = CanonicalHttpClient::open(host.http_config(&key.token))
        .await
        .unwrap();
    (client, key.id)
}

/// `from` asks to talk with `private` while `held` waits.
async fn request(
    m: &Moved,
    id: &str,
    (from, held): (&str, &str),
    private: [&str; 2],
) -> TransitionCommand {
    TransitionCommand {
        payload_extensions: Default::default(),
        operation_id: id.into(),
        conversation_id: m.call.cid.clone(),
        session_id: SESSION.into(),
        connection_id: Some(from.into()),
        expected_revision: topology_revision(&m.call.remote_config, &m.call.cid).await,
        intent: TransitionIntent::Consult {
            retained_connid: held.into(),
            private_participants: private.iter().map(|p| (*p).to_owned()).collect(),
            hold_treatment: HoldTreatment::Silence,
        },
    }
}
/// The ordinary request: the agent, the consulted person, and the phone waits.
async fn keeping_the_phone(m: &Moved, id: &str) -> TransitionCommand {
    let private = [
        m.call.remote_participant.as_str(),
        m.person.participant.as_str(),
    ];
    request(m, id, (REMOTE, &m.phone), private).await
}

fn code(answer: Result<OperationUpdated, connect_client::ClientError>) -> String {
    match answer {
        Err(connect_client::ClientError::Application(problem)) => problem.code,
        other => panic!("not refused: {:?}", other.map(|update| shown(&update))),
    }
}

async fn cancel(m: &Moved, key: &str, operation: &str) {
    let (store, key, operation) = (
        m.host.server().store.clone(),
        key.to_owned(),
        operation.to_owned(),
    );
    tokio::task::spawn_blocking(move || {
        let action = connect_protocol::transitions::OperationAction::Cancel {
            operation_id: format!("cancel-{operation}"),
            target_operation_id: operation,
            reason: None,
        };
        store.execute_operation_action(&key, action).unwrap();
    })
    .await
    .unwrap();
}

/// The original as its asker reads it once it is over.
async fn over(http: &mut CanonicalHttpClient, cid: &str, id: &str) -> OperationUpdated {
    let scope = CommandScope {
        connection_id: Some(REMOTE.into()),
        ..source_scope(cid)
    };
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        let current = http.operation_get(id, scope.clone()).await;
        if let Ok(current) = &current {
            if terminal(&state_of(current)) {
                return current.clone();
            }
        }
        assert!(
            Instant::now() < until,
            "still open: {:?}",
            current.map(|update| shown(&update))
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
/// Nobody else can save anything until the returned connection rolls back.
/// Sound must go on, and stay where it belongs, without the database.
fn lock_the_database(host: &Host) -> rusqlite::Connection {
    let lock = rusqlite::Connection::open(&host.config.database).unwrap();
    lock.busy_timeout(Duration::from_secs(5)).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    lock
}
/// The Session keeps nothing of it, so it cannot begin later.
fn assert_forgotten(host: &Host, record: &str) {
    let service = &host.server().service;
    let live = service.live_consultation_for_test(SESSION, record);
    assert_eq!(live.unwrap(), None, "the Session still holds it");
}
async fn both_still_talk(m: &mut Moved, when: &str) {
    let heard = (
        phone_hears(&mut m.call.remote, &m.route.phone).await,
        hears_phone(&m.route.phone, &mut m.call.remote).await,
    );
    assert!(heard.0 > 30 && heard.1 > 30, "{when}: {heard:?}");
    assert_eq!(m.route.phone.calls(), 1, "{when}: the phone rang again");
    assert!(!m.route.phone.received(Method::Bye), "{when}: hung up");
}

/// Both people talk while `story` runs. Returns its result, and the longest
/// time that the phone and the agent each heard nothing.
async fn while_both_talk<T>(
    remote: &mut Party,
    phone: &Phone,
    story: impl std::future::Future<Output = T>,
) -> (T, [Duration; 2]) {
    const AFTER: Duration = Duration::from_millis(500);
    let mut story = std::pin::pin!(story);
    let mut tick = tokio::time::interval(AUDIO_FRAME_PERIOD);
    let mut last = [Instant::now(); 2];
    let mut longest = [Duration::ZERO; 2];
    let mut done: Option<(T, Instant)> = None;
    let mut bytes = [0; 4096];
    loop {
        tokio::select! {
            result = &mut story, if done.is_none() => done = Some((result, Instant::now())),
            _ = tick.tick() => {
                let _ = remote.speak();
                phone.speak().await;
                let mut heard = [false; 2];
                let soon = Duration::from_millis(1);
                while let Ok(Ok((n, _))) =
                    tokio::time::timeout(soon, phone.media.recv_from(&mut bytes)).await
                {
                    // The fixed RTP header is twelve bytes long.
                    heard[0] |= n > 12 && audible(&bytes[12..n]);
                }
                while let Ok(Ok(frame)) =
                    tokio::time::timeout(soon, remote.client.receive_native_media_datagram()).await
                {
                    heard[1] |= pcmu_payload(&frame).is_some_and(|(_, p, _)| audible(&p));
                }
                for side in 0..2 {
                    longest[side] = longest[side].max(last[side].elapsed());
                    if heard[side] {
                        last[side] = Instant::now();
                    }
                }
            }
        }
        if done.as_ref().is_some_and(|(_, at)| at.elapsed() >= AFTER) {
            return (done.unwrap().0, longest);
        }
    }
}

/// How many audible frames each of the three hears while `who` speaks alone.
/// The order is agent, consulted person, phone.
#[derive(Clone, Copy, PartialEq)]
enum Voice {
    Agent,
    Consulted,
    Phone,
}
async fn heard_from(m: &mut Moved, handle: u16, who: Voice) -> [usize; 3] {
    async fn audible_at(client: &mut CanonicalClient, time: Duration) -> usize {
        let until = Instant::now() + time;
        let mut heard = 0;
        while let Ok(Ok(frame)) =
            tokio::time::timeout_at(until, client.receive_native_media_datagram()).await
        {
            heard += usize::from(pcmu_payload(&frame).is_some_and(|(_, p, _)| audible(&p)));
        }
        heard
    }
    let time = Duration::from_millis(1500);
    // What was on its way belongs to whoever spoke before.
    let quiet = Duration::from_millis(300);
    let (remote, person, phone) = (&mut m.call.remote, &mut m.person, &m.route.phone);
    tokio::join!(
        audible_at(&mut remote.client, quiet),
        audible_at(&mut person.client, quiet),
        phone.listen(quiet)
    );
    let mut tick = tokio::time::interval(AUDIO_FRAME_PERIOD);
    let started = Instant::now();
    let mut heard = [0; 3];
    let mut bytes = [0; 4096];
    while started.elapsed() < time {
        tokio::select! {
            _ = tick.tick() => match who {
                _ if started.elapsed() > Duration::from_millis(1200) => {}
                Voice::Agent => { let _ = remote.speak(); }
                Voice::Consulted => person.speak(handle),
                Voice::Phone => phone.speak().await,
            },
            Ok(frame) = remote.client.receive_native_media_datagram() => {
                heard[0] += usize::from(pcmu_payload(&frame).is_some_and(|(_, p, _)| audible(&p)));
            }
            Ok(frame) = person.client.receive_native_media_datagram() => {
                heard[1] += usize::from(pcmu_payload(&frame).is_some_and(|(_, p, _)| audible(&p)));
            }
            Ok((n, _)) = phone.media.recv_from(&mut bytes) => {
                heard[2] += usize::from(n > 12 && audible(&bytes[12..n]));
            }
        }
    }
    heard
}
/// The agent and the consulted person hear each other, and the phone is out of
/// it in both directions. Its call is still up.
async fn only_the_pair_talks(m: &mut Moved, handle: u16, when: &str) {
    let agent = heard_from(m, handle, Voice::Agent).await;
    let consulted = heard_from(m, handle, Voice::Consulted).await;
    let phone = heard_from(m, handle, Voice::Phone).await;
    observe(when, format!("{agent:?} {consulted:?} {phone:?}"));
    assert!(agent[1] > 30, "{when}: the agent is not heard: {agent:?}");
    assert!(
        consulted[0] > 30,
        "{when}: the consulted person is not heard: {consulted:?}"
    );
    assert_eq!(
        (agent[2], consulted[2]),
        (0, 0),
        "{when}: the phone hears the pair"
    );
    assert_eq!(phone, [0; 3], "{when}: somebody hears the phone");
    assert_eq!(m.route.phone.calls(), 1, "{when}: the phone rang again");
    assert!(!m.route.phone.received(Method::Bye), "{when}: hung up");
}
/// The private consultation is open, and the phone waits.
async fn private(m: &mut Moved, id: &str) -> (CanonicalHttpClient, u16, String) {
    let (mut http, handle) = consult(&m.host, &mut m.call, &mut m.person, &m.phone, id)
        .await
        .unwrap();
    let scope = CommandScope {
        connection_id: Some(REMOTE.into()),
        ..source_scope(&m.call.cid)
    };
    let record = http.operation_get(id, scope).await.unwrap().record_id;
    (http, handle, record.unwrap().as_str().to_owned())
}
/// The phone presses `digit`, and that is the next key the agent gets. One that
/// was let through earlier would come first. Waiting for silence instead would
/// break off a pending read, which ends the agent's connection.
async fn next_key_from_the_phone(m: &mut Moved, digit: &str) {
    m.route.phone.acknowledged_digit(digit).await;
    let key = received_tone(&mut m.call.remote.client);
    let key = tokio::time::timeout(Duration::from_secs(5), key).await;
    let key = key.expect("the key of the phone did not arrive");
    assert_eq!(key.original()["payload"]["digits"], digit);
}
/// The agent asks for the call back.
async fn given_back(
    m: &Moved,
    http: &mut CanonicalHttpClient,
    record: &str,
    id: &str,
) -> OperationUpdated {
    let back = TransitionCommand {
        intent: TransitionIntent::ConsultReturn {
            consultation_record_id: record.into(),
            retained_connid: m.phone.clone(),
        },
        ..keeping_the_phone(m, id).await
    };
    http.transition(back).await.unwrap();
    over(http, &m.call.cid, id).await
}

/// The phone is out of the private talk, in packets and in keys, and the call
/// is given back to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_phone_waits_during_a_private_talk_and_gets_the_call_back() {
    let mut m = Moved::new().await;
    let (mut http, handle, record) = private(&mut m, "consult-beside-phone").await;
    only_the_pair_talks(&mut m, handle, "private").await;
    let lock = lock_the_database(&m.host);
    only_the_pair_talks(&mut m, handle, "private, database locked").await;
    lock.execute_batch("ROLLBACK").unwrap();
    // A key of one side reaches nobody on the other side.
    let key = tone(&m.host, &mut m.call, "tone-private").await;
    observe("key towards the waiting phone", format!("{key:?}"));
    no_tone(&m.route.phone, "private").await;
    m.route.phone.acknowledged_digit("7").await;

    let ended = given_back(&m, &mut http, &record, "give-back").await;
    assert_eq!(state_of(&ended), "completed", "{}", shown(&ended));
    assert_forgotten(&m.host, &record);
    both_still_talk(&mut m, "after the return").await;
    let left = heard_from(&mut m, handle, Voice::Consulted).await;
    assert_eq!(left, [0; 3], "the consulted person is still heard");
    assert_eq!(heard_from(&mut m, handle, Voice::Phone).await[1], 0);
    next_key_from_the_phone(&mut m, "8").await;
    assert_eq!(tone(&m.host, &mut m.call, "tone-after").await, Ok(()));
    assert!(
        m.route
            .phone
            .wait_for(Method::Info, Duration::from_secs(2))
            .await
    );
    m.finish().await;
}

/// All three talk without a pause from before the private talk opens until
/// after the call is given back. Not one packet of the consulted person gets
/// to the phone, and none of the phone to the consulted person. From the moment
/// the private talk is reported open until the call is asked back, the agent
/// and the phone hear nothing of each other either.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_word_slips_through_while_a_private_talk_opens_or_ends() {
    let mut m = Moved::new().await;
    let id = "consult-without-a-pause";
    let asking = (
        m.call.cid.as_str(),
        m.call.remote_participant.as_str(),
        &m.call.remote_config,
    );
    let (mut http, handle) = consulted_connects(&m.host, asking, &mut m.person, &m.phone, id)
        .await
        .unwrap();
    let (cid, reader) = (m.call.cid.clone(), m.call.remote_config.clone());
    let mut back = keeping_the_phone(&m, "return-without-a-pause").await;
    let held = m.phone.clone();
    let counts = Cell::new(Heard::default());
    let story = async {
        let opened = over(&mut http, &cid, id).await;
        assert_eq!(state_of(&opened), "completed", "{}", shown(&opened));
        let start = counts.get();
        // What was already under way to a listener may still arrive.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let private = counts.get();
        tokio::time::sleep(Duration::from_millis(1400)).await;
        back.intent = TransitionIntent::ConsultReturn {
            consultation_record_id: opened.record_id.unwrap().as_str().into(),
            retained_connid: held,
        };
        back.expected_revision = topology_revision(&reader, &cid).await;
        let (late, apart) = (between(start, private), between(private, counts.get()));
        http.transition(back).await.unwrap();
        let ended = over(&mut http, &cid, "return-without-a-pause").await;
        (ended, late, apart)
    };
    let person = (&mut m.person, handle);
    let (agent, phone) = (&mut m.call.remote, &m.route.phone);
    let (ended, late, apart) = while_all_talk(agent, person, phone, &counts, story).await;
    let heard = counts.get();
    assert_eq!(state_of(&ended), "completed", "{}", shown(&ended));
    observe("heard without a pause", format!("{heard:?}"));
    observe("of it under way when it opened", format!("{late:?}"));
    observe("of it until the call is asked back", format!("{apart:?}"));
    let [agent, consulted, phone] = apart;
    assert_eq!(agent[2], 0, "the agent heard the phone: {apart:?}");
    assert_eq!(phone, [0; 3], "the phone heard somebody: {apart:?}");
    assert!(
        agent[1] > 30 && consulted[0] > 30,
        "no private talk: {apart:?}"
    );
    let [agent, consulted, phone]: Heard = heard;
    assert_eq!(
        phone[1], 0,
        "the phone heard the consulted person: {heard:?}"
    );
    assert_eq!(
        consulted[2], 0,
        "the consulted person heard the phone: {heard:?}"
    );
    assert!(
        agent[2] > 15 && phone[0] > 15,
        "no call after it: {heard:?}"
    );
    both_still_talk(&mut m, "after the return").await;
    m.finish().await;
}

/// The agent hands the waiting phone's call to the consulted person. That is
/// refused, and changes nothing: the two talk on in private, and the call can
/// still be given back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_call_of_a_waiting_moved_phone_is_not_handed_to_the_consulted_person() {
    let mut m = Moved::new().await;
    let id = "consult-then-hand-on";
    let (mut http, handle, record) = private(&mut m, id).await;
    let scope = CommandScope {
        connection_id: Some(CONSULTED.into()),
        ..source_scope(&m.call.cid)
    };
    let offer = format!("{id}-offer");
    let offer = m.person.client.operation_get(&offer, scope).await.unwrap();
    let offer = serde_json::to_value(offer).unwrap()["record_id"].clone();
    let key = m.host.issue(&m.host.peer.identity_id, &["session.handoff"]);
    let mut agent = CanonicalHttpClient::open(m.host.http_config(&key.token))
        .await
        .unwrap();
    let handed = TransitionCommand {
        intent: TransitionIntent::Handoff {
            source_participant: m.call.remote_participant.clone(),
            target_participant: m.person.participant.clone(),
            retained_connid: m.phone.clone(),
            candidate_connid: Some(CONSULTED.into()),
            outgoing: connect_protocol::transitions::OutgoingDisposition::Leave,
            role_scope: connect_protocol::transitions::RoleScope::Session,
            expected_conversation_revision: None,
        },
        payload_extensions: [
            ("policy_ref".to_owned(), offer),
            ("consultation_record_id".to_owned(), json!(record)),
        ]
        .into(),
        ..keeping_the_phone(&m, "hand-on").await
    };
    // A moved phone is found for a consultation alone, so this never starts.
    assert_eq!(code(agent.transition(handed).await), "forbidden");
    only_the_pair_talks(&mut m, handle, "after the refusal").await;
    let ended = given_back(&m, &mut http, &record, "give-back").await;
    assert_eq!(state_of(&ended), "completed", "{}", shown(&ended));
    both_still_talk(&mut m, "after the return").await;
    m.finish().await;
}

/// The consulted person goes. The agent and the phone talk again without being
/// asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_phone_gets_the_call_back_when_the_consulted_person_goes() {
    let mut m = Moved::new().await;
    let (_http, handle, record) = private(&mut m, "consult-left").await;
    only_the_pair_talks(&mut m, handle, "private").await;
    m.person.client.close();
    let until = Instant::now() + Duration::from_secs(40);
    let service = m.host.server().service.clone();
    while service
        .live_consultation_for_test(SESSION, &record)
        .unwrap()
        .is_some()
    {
        assert!(Instant::now() < until, "the private talk never ended");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    both_still_talk(&mut m, "after the consulted person left").await;
    close(m.call).await;
    m.host.finish().await;
}

/// The server stops during the private talk. The phone is hung up, it heard
/// nothing of the pair until then, and a new start of the server neither rings
/// it again nor brings the private talk back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_stop_during_a_private_talk_hangs_the_moved_phone_up_for_good() {
    let mut m = Moved::new().await;
    let (http, handle, record) = private(&mut m, "consult-stopped").await;
    only_the_pair_talks(&mut m, handle, "private").await;
    drop(http);
    m.route.phone.drain().await;
    m.host.restart().await;
    assert_eq!(m.route.phone.listen(Duration::from_millis(500)).await, 0);
    assert!(
        m.route
            .phone
            .wait_for(Method::Bye, Duration::from_secs(5))
            .await,
        "the phone was not hung up"
    );
    assert_forgotten(&m.host, &record);
    assert_eq!(m.route.phone.calls(), 1, "the phone rang again");
    m.person.client.close();
    m.host.finish().await;
}

/// The phone goes during the private talk: its person hangs up, its route
/// account is revoked, or its person is removed. The pair never hears it and
/// it never hears them, and nobody waits for a phone that is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_phone_that_goes_during_a_private_talk_does_not_come_back() {
    for case in ["hung up", "route revoked", "person removed"] {
        let mut m = Moved::new().await;
        let (mut http, handle, record) = private(&mut m, "consult-loses-phone").await;
        only_the_pair_talks(&mut m, handle, case).await;
        match case {
            "hung up" => m.route.phone.hang_up().await,
            "route revoked" => m.host.revoke(&m.route.route_token).await,
            _ => remove_owner(&m.host, &m.call).await,
        }
        if case != "hung up" {
            assert!(
                m.route
                    .phone
                    .wait_for(Method::Bye, Duration::from_secs(10))
                    .await,
                "{case}: the phone was not hung up"
            );
        }
        for who in [Voice::Agent, Voice::Consulted] {
            assert_eq!(heard_from(&mut m, handle, who).await[2], 0, "{case}");
        }
        assert_eq!(
            heard_from(&mut m, handle, Voice::Phone).await,
            [0; 3],
            "{case}"
        );
        let back = TransitionCommand {
            intent: TransitionIntent::ConsultReturn {
                consultation_record_id: record.clone(),
                retained_connid: m.phone.clone(),
            },
            ..keeping_the_phone(&m, "return-without-phone").await
        };
        // The return itself is done: the agent is out of the private talk, and
        // is told that nobody is left to talk to.
        http.transition(back).await.expect(case);
        let end = over(&mut http, &m.call.cid, "return-without-phone").await;
        assert_eq!(state_of(&end), "completed", "{case}: {}", shown(&end));
        let end = serde_json::to_value(&end).unwrap()["result"].clone();
        assert_eq!(end["remote_continuing"], false, "{case}: {end}");
        let gone = end["retired_connection_ids"].as_array().unwrap();
        assert!(gone.contains(&json!(m.phone)), "{case}: {end}");
        assert_eq!(m.route.phone.calls(), 1, "{case}: the phone rang again");
        m.finish().await;
    }
}

/// Until the consulted person connects the consultation only waits. The two
/// people keep their sound and their keys, in both directions. Its time then
/// runs out, and it is over for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_consultation_beside_a_moved_phone_waits_and_ends_with_its_time() {
    let mut m = Moved::new().await;
    let (mut http, key) = agent(&m.host).await;
    let id = "consult-expires";
    let command = keeping_the_phone(&m, id).await;
    let until = chrono::Utc::now().timestamp() + 8;
    let store = m.host.server().store.clone();
    let asked = command.clone().with_expiry(until);
    let record = tokio::task::spawn_blocking(move || store.admit_transition(&key, asked))
        .await
        .unwrap()
        .unwrap()
        .record_id;
    let service = &m.host.server().service;
    let live = service.live_consultation_for_test(SESSION, &record);
    assert_eq!(live.unwrap().unwrap().0, "preparing");
    assert_eq!(tone(&m.host, &mut m.call, "tone-waiting").await, Ok(()));
    assert!(
        m.route
            .phone
            .wait_for(Method::Info, Duration::from_secs(2))
            .await
    );
    m.route.phone.acknowledged_digit("7").await;
    let heard = received_tone(&mut m.call.remote.client);
    let heard = tokio::time::timeout(Duration::from_secs(3), heard).await;
    assert_eq!(heard.unwrap().original()["connid"], REMOTE);

    let left = u64::try_from(until - chrono::Utc::now().timestamp()).unwrap_or(0);
    tokio::time::sleep(Duration::from_secs(left)).await;
    let ended = over(&mut http, &m.call.cid, id).await;
    observe("expired beside a moved phone", shown(&ended));
    assert_eq!(state_of(&ended), "failed");
    assert_forgotten(&m.host, &record);
    both_still_talk(&mut m, "after the time ran out").await;
    m.finish().await;
}

/// The agent thinks better of it before the consulted person answers, and talks
/// on with the phone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_consultation_beside_a_moved_phone_can_be_cancelled() {
    let mut m = Moved::new().await;
    let (mut http, key) = agent(&m.host).await;
    let command = keeping_the_phone(&m, "consult-cancelled").await;
    let original = http.transition(command).await.unwrap();
    assert_eq!(state_of(&original), "accepted");
    cancel(&m, &key, "consult-cancelled").await;
    let ended = over(&mut http, &m.call.cid, "consult-cancelled").await;
    assert_eq!(state_of(&ended), "cancelled", "{}", shown(&ended));
    assert_forgotten(&m.host, original.record_id.as_ref().unwrap().as_str());
    both_still_talk(&mut m, "after the cancel").await;
    m.finish().await;
}

/// The phone goes while the consultation waits: its person hangs up, its
/// route account is revoked, or its person is removed. The consultation is
/// over each time and does not wait for a phone that is no longer there. The
/// same request is refused afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_consultation_ends_when_the_moved_phone_that_waits_goes() {
    for case in ["hung up", "route revoked", "person removed"] {
        let m = Moved::new().await;
        let (mut http, _) = agent(&m.host).await;
        let id = "consult-loses-phone";
        let command = keeping_the_phone(&m, id).await;
        let original = http.transition(command).await.unwrap();
        assert_eq!(state_of(&original), "accepted", "{case}");
        match case {
            "hung up" => m.route.phone.hang_up().await,
            "route revoked" => m.host.revoke(&m.route.route_token).await,
            _ => remove_owner(&m.host, &m.call).await,
        }
        let ended = over(&mut http, &m.call.cid, id).await;
        observe(&format!("{case} while it waits"), shown(&ended));
        assert_ne!(state_of(&ended), "completed", "{case}");
        assert_forgotten(&m.host, original.record_id.as_ref().unwrap().as_str());
        let again = keeping_the_phone(&m, "consult-without-phone").await;
        assert_eq!(code(http.transition(again).await), "forbidden", "{case}");
        // The person was told nothing by a phone that rang again.
        assert_eq!(m.route.phone.calls(), 1, "{case}");
        m.finish().await;
    }
}

/// The moved phone can only wait. A request cannot come from it, and its
/// person cannot be one of the two who talk in private.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_phone_is_never_one_of_the_private_pair() {
    let mut m = Moved::new().await;
    let (mut http, _) = agent(&m.host).await;
    let (agent, owner, person) = (
        m.call.remote_participant.clone(),
        m.call.owner_participant.clone(),
        m.person.participant.clone(),
    );
    let phone = m.phone.clone();
    let cases = [
        (
            "asked-from-the-phone",
            (phone.as_str(), REMOTE),
            [&owner, &person],
            "forbidden",
        ),
        // Nobody waits and talks in private at once, on any kind of device.
        (
            "agent-and-phone",
            (REMOTE, phone.as_str()),
            [&agent, &owner],
            "invalid-request",
        ),
    ];
    for (case, pair, [one, two], answer) in cases {
        let command = request(&m, case, pair, [one, two]).await;
        let refused = code(http.transition(command).await);
        assert_eq!(refused, answer, "{case}");
    }
    // The phone's own person cannot ask from it either.
    let key = m
        .host
        .issue(&m.host.owner.identity_id, &["session.consult"]);
    let mut own = CanonicalHttpClient::open(m.host.http_config(&key.token))
        .await
        .unwrap();
    let command = request(&m, "own-phone", (&phone, REMOTE), [&owner, &person]).await;
    assert_eq!(code(own.transition(command).await), "forbidden");
    both_still_talk(&mut m, "after the refusals").await;
    m.finish().await;
}

/// The phone of one call cannot wait for a consultation in another call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_phone_cannot_wait_in_another_call() {
    let mut m = Moved::new().await;
    let elsewhere = another_call(&m.host).await;
    let (mut http, _) = agent(&m.host).await;
    let other = http
        .list_conversations(Default::default())
        .await
        .unwrap()
        .conversations
        .into_iter()
        .find(|room| room.id != m.call.cid)
        .expect("the second call");
    let mut command = keeping_the_phone(&m, "consult-elsewhere").await;
    command.conversation_id = other.id;
    command.session_id = "elsewhere-session".into();
    command.connection_id = Some(ELSEWHERE.into());
    // A wrong revision is told only to somebody whose request would otherwise
    // be admitted, so `conflict` would be a fault as well.
    assert_eq!(code(http.transition(command).await), "forbidden");
    both_still_talk(&mut m, "after the refusal").await;
    let _ = elsewhere.shutdown().await;
    m.finish().await;
}

/// Somebody new in the conversation. Returns them as a participant.
async fn added_to_the_call(m: &Moved, identity: &str, kind: &str) -> String {
    let key = m.host.issue(&m.host.owner.identity_id, &[]);
    let mut owner = CanonicalHttpClient::open(m.host.http_config(&key.token))
        .await
        .unwrap();
    let rooms = owner.list_conversations(Default::default()).await.unwrap();
    let room = rooms
        .conversations
        .into_iter()
        .find(|room| room.id == m.call.cid)
        .unwrap();
    let added = owner
        .participant_change(
            &m.call.cid,
            "add-somebody",
            Some(room.revision),
            payload(
                "conversation.participant.add",
                json!({"identity_id":identity,"kind":kind,"role":"participant"}),
            ),
        )
        .await
        .unwrap();
    let connect_client::membership::MembershipOutcome::Participant { participant, .. } = added
    else {
        panic!("not added: {added:?}")
    };
    participant.participant_id
}

/// The server itself reaches nobody for a talk beside a moved phone.
fn assert_not_applied(ended: &OperationUpdated) {
    let shown = serde_json::to_value(ended).unwrap();
    assert_eq!(state_of(ended), "failed", "{shown}");
    assert_eq!(
        shown["problem"]["code"], "native-consultation-not-applied",
        "{shown}"
    );
}

/// The server would call this consultant on a telephone of their own. It does
/// not ring, and the agent and the phone talk on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nobody_is_called_for_a_private_talk_beside_a_moved_phone() {
    const ROUTE: &str = "behaviour_called_route";
    let mut host = Host::start("EdDSA").await;
    let (phone, theirs) = (Phone::new(true).await, Phone::new(true).await);
    let owner = host.owner.identity_id.clone();
    let (endpoint, account) = provision_phone(&host, &owner, Scope::operator());
    let store = host.server().store.clone();
    let called = store.create_identity("behaviour-called").unwrap().id;
    let names = ("behaviour-called", ROUTE, "+14155550124");
    let (endpoint_id, called_account) =
        provision_named_phone(&host, names, &called, Scope::operator());
    let until = chrono::Utc::now().timestamp() + 600;
    let own = store.issue(&called, Scope::operator(), until).unwrap();
    drop(store);
    let policy = InitialTelephonePolicy {
        endpoint_id,
        endpoint_credential_id: own.id,
        route_credential_id: called_account.id,
        route_reference: ROUTE.into(),
        sip_authority: theirs.address.to_string(),
        timeout_seconds: 10,
        release_unanswered: false,
    };
    let route = replacement_route(&account.id, phone.address);
    let networks = phone.networks;
    let sip_bind = load_telephone(&mut host, vec![route], vec![policy], None, networks).await;
    let route = PhoneRoute {
        phone,
        endpoint,
        route_token: account.token,
        sip_bind,
    };
    let mut m = Moved::to(host, route).await;
    let person = added_to_the_call(&m, &called, "human").await;
    let (mut http, _) = agent(&m.host).await;
    let private = [m.call.remote_participant.as_str(), person.as_str()];
    let command = request(&m, "consult-called", (REMOTE, &m.phone), private).await;
    http.transition(command).await.unwrap();
    let ended = over(&mut http, &m.call.cid, "consult-called").await;
    assert_not_applied(&ended);
    both_still_talk(&mut m, "afterwards").await;
    assert_eq!(theirs.calls(), 0, "the consultant was called");
    m.finish().await;
}

/// The server would start this consultant itself. It does not, and the agent
/// and the phone talk on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hosted_assistant_is_not_started_for_a_consultation_beside_a_moved_phone() {
    let mut m = Moved::new().await;
    let preparer = install(&m.host);
    let assistant = {
        let service = m.host.server().service.clone();
        let admin = m.host.admin.clone();
        let command = ProvisioningCommand::Identity {
            operation_id: "create-assistant".into(),
            alias: "assistant-beside-phone".into(),
            kind: IdentityKind::Ai,
            display_name: None,
        };
        tokio::task::spawn_blocking(move || {
            let store = &service.store;
            let admin = store.authenticate(&admin).unwrap().credential_id;
            let ProvisioningOutcome::Identity { identity_id, .. } =
                store.execute_provisioning(&admin, command).unwrap()
            else {
                panic!("identity outcome")
            };
            identity_id
        })
        .await
        .unwrap()
    };
    let participant = added_to_the_call(&m, &assistant, "ai").await;
    let (mut http, _) = agent(&m.host).await;
    let private = [m.call.remote_participant.as_str(), participant.as_str()];
    let command = request(&m, "consult-assistant", (REMOTE, &m.phone), private).await;
    let original = http.transition(command.clone()).await.unwrap();
    let ended = over(&mut http, &m.call.cid, "consult-assistant").await;
    assert_not_applied(&ended);
    assert_eq!(preparer.0.load(Ordering::SeqCst), 0, "it was started");
    assert_forgotten(&m.host, original.record_id.as_ref().unwrap().as_str());
    // The same request again returns what became of it.
    let replay = http.transition(command).await.unwrap();
    assert_eq!(replay.record_id, original.record_id);
    assert_eq!(state_of(&replay), "failed");
    both_still_talk(&mut m, "afterwards").await;
    m.finish().await;
}
