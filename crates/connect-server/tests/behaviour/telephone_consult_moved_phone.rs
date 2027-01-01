//! A private consultation while the other person waits on a phone to which
//! they moved the call. It is admitted and the consulted person is asked. Core
//! cannot put such a phone on hold yet, so the consultation ends as not
//! applied when that person connects. The call on the phone is never touched.
//!
//! `connect serve` installs a preparer for private talks only when hosted
//! assistants are configured. Both servers do the same here.
use super::*;
use connect_protocol::provisioning::{IdentityKind, ProvisioningCommand, ProvisioningOutcome};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

const ENDED: &str = "native-consultation-not-applied";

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
        &["session.consult", "operation.cancel"],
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
fn assert_not_applied(ended: &OperationUpdated) {
    let shown = serde_json::to_value(ended).unwrap();
    assert_eq!(state_of(ended), "failed", "{shown}");
    assert_eq!(shown["problem"]["code"], ENDED, "{shown}");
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

/// The consulted person connects, and is told at once that nothing was
/// applied. The phone and the agent hear each other all the way through.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_consultation_beside_a_moved_phone_ends_when_the_consulted_person_connects() {
    for hosts_assistants in [false, true] {
        let mut m = Moved::new().await;
        let preparer = hosts_assistants.then(|| install(&m.host));
        let id = "consult-beside-phone";
        let story = async {
            let asking = (
                m.call.cid.as_str(),
                m.call.remote_participant.as_str(),
                &m.call.remote_config,
            );
            let (mut http, _) =
                consulted_connects(&m.host, asking, &mut m.person, &m.phone, id).await?;
            Ok::<_, String>(over(&mut http, &m.call.cid, id).await)
        };
        let (ended, quiet) = while_both_talk(&mut m.call.remote, &m.route.phone, story).await;
        let ended = ended.unwrap();
        observe("longest silence beside the refusal", format!("{quiet:?}"));
        assert_not_applied(&ended);
        assert!(
            quiet.iter().all(|gap| *gap < Duration::from_millis(500)),
            "the call was interrupted: {quiet:?}"
        );
        assert_forgotten(&m.host, ended.record_id.as_ref().unwrap().as_str());
        if let Some(preparer) = preparer {
            observe("preparer", preparer.0.load(Ordering::SeqCst));
        }
        both_still_talk(&mut m, "afterwards").await;
        // The agent's keys still reach the phone, and nobody else.
        assert_eq!(tone(&m.host, &mut m.call, "tone-after").await, Ok(()));
        assert!(
            m.route
                .phone
                .wait_for(Method::Info, Duration::from_secs(2))
                .await
        );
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

/// The server would start this consultant itself. It does not, for a talk
/// that cannot begin.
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
    let key = m.host.issue(&m.host.owner.identity_id, &[]);
    let mut owner = CanonicalHttpClient::open(m.host.http_config(&key.token))
        .await
        .unwrap();
    let room = owner
        .list_conversations(Default::default())
        .await
        .unwrap()
        .conversations
        .into_iter()
        .find(|room| room.id == m.call.cid)
        .unwrap();
    let added = owner
        .participant_change(
            &m.call.cid,
            "add-assistant",
            Some(room.revision),
            payload(
                "conversation.participant.add",
                json!({"identity_id":assistant,"kind":"ai","role":"participant"}),
            ),
        )
        .await
        .unwrap();
    let connect_client::membership::MembershipOutcome::Participant { participant, .. } = added
    else {
        panic!("not added: {added:?}")
    };
    let (mut http, _) = agent(&m.host).await;
    let private = [
        m.call.remote_participant.as_str(),
        participant.participant_id.as_str(),
    ];
    let command = request(&m, "consult-assistant", (REMOTE, &m.phone), private).await;
    let original = http.transition(command.clone()).await.unwrap();
    let ended = over(&mut http, &m.call.cid, "consult-assistant").await;
    assert_not_applied(&ended);
    assert_eq!(preparer.0.load(Ordering::SeqCst), 0, "it was started");
    // The same request again returns what became of it.
    let replay = http.transition(command).await.unwrap();
    assert_eq!(replay.record_id, original.record_id);
    assert_eq!(state_of(&replay), "failed");
    both_still_talk(&mut m, "afterwards").await;
    m.finish().await;
}
