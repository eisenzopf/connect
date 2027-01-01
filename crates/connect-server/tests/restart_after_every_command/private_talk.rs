//! A private talk, its end, a handoff, and the move to another device.
use super::{private_support::*, replace_support as calls, *};

const CALLER: u8 = 0x33;
const AGENT: u8 = 0x11;
const CONSULTED: u8 = 0x44;

fn watch(call: &calls::Call, desk_key: Option<&CanonicalClientConfig>) -> (Watch, Person) {
    let f = &call.f;
    let mut watch = Watch::new(&f.config, &f.server);
    let agent = watch.person(&f.server, "the agent", &f.client.identity_id);
    watch.reader("the caller", &call.retained_config.credential);
    if let Some(config) = desk_key {
        watch.reader("the consulted person", &config.credential);
    }
    watch.room(&call.cid);
    (watch, agent)
}

/// Both people of the call speak for as long as `work` takes.
async fn talking<T>(call: &calls::Call, work: impl std::future::Future<Output = T>) -> T {
    let (agent, caller) = (AtomicU8::new(AGENT), AtomicU8::new(CALLER));
    let epoch = Instant::now() + Duration::from_millis(20);
    tokio::select! {
        value = work => value,
        () = speaker(&call.old, call.old_handle, &agent, epoch) => unreachable!(),
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
    }
}
async fn speaking<T>(
    client: &CanonicalClient,
    handle: u16,
    work: impl std::future::Future<Output = T>,
) -> T {
    let mark = AtomicU8::new(CONSULTED);
    let epoch = Instant::now() + Duration::from_millis(20);
    tokio::select! {
        value = work => value,
        () = speaker(client, handle, &mark, epoch) => unreachable!(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_every_command_of_a_private_talk_and_a_handoff() {
    let mut call = calls::call().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let (mut w, agent) = watch(&call, Some(&desk.config));
    let cid = call.cid.clone();
    talking(&call, async {
        // Refused: the call has changed since.
        let mut late = desk.request(&call, "consult-too-late").await;
        late.expected_revision += 7;
        assert!(desk.controller.transition(late).await.is_err());
        w.did(&agent, &cid, "consult-too-late", "session.consult, refused")
            .await;

        // Failed: the agent takes it back before the other device answers.
        desk.ask(&call, "consult-cancelled").await;
        w.did(&agent, &cid, "consult-cancelled", "session.consult, asked")
            .await;
        desk.cancel(&call, "consult-cancelled").await;
        desk.ended(&call, "consult-cancelled", "cancelled").await;
        w.did(
            &agent,
            &cid,
            "consult-cancelled",
            "session.consult, cancelled",
        )
        .await;

        let leg = desk
            .consult(&call, &mut candidate, "consult", "consulted-one")
            .await;
        speaking(&candidate, leg.handle, async {
            desk.settled(&call, "consult").await;
            w.did(&agent, &cid, "consult", "session.consult, done")
                .await;
            let mut wrong = desk.return_command(&call, &leg, "return-too-late").await;
            wrong.expected_revision += 7;
            assert!(desk.controller.transition(wrong).await.is_err());
            w.did(
                &agent,
                &cid,
                "return-too-late",
                "session.consult.return, refused",
            )
            .await;
            desk.give_back(&call, &leg, "return").await;
            w.did(&agent, &cid, "return", "session.consult.return, done")
                .await;
        })
        .await;

        let leg = desk
            .consult(&call, &mut candidate, "consult-again", "consulted-two")
            .await;
        speaking(&candidate, leg.handle, async {
            desk.settled(&call, "consult-again").await;
            w.did(&agent, &cid, "consult-again", "session.consult, done")
                .await;
            let mut wrong = desk.handoff_command(&call, &leg, "handoff-too-late").await;
            wrong.expected_revision += 7;
            assert!(desk.controller.transition(wrong).await.is_err());
            w.did(&agent, &cid, "handoff-too-late", "session.handoff, refused")
                .await;
            desk.hand_off(&call, &leg, "handoff").await;
            w.did(&agent, &cid, "handoff", "session.handoff, done")
                .await;
        })
        .await;
    })
    .await;
    let calls::Call {
        f, retained, old, ..
    } = call;
    drop((retained, old, candidate, desk));
    w.restarts(stop(f.server)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_every_command_of_a_move_to_another_device() {
    let call = calls::call().await;
    let (mut w, agent) = watch(&call, None);
    let cid = call.cid.clone();
    let (config, endpoint) = calls::replacement_device(&call.f, 61);
    let (mut controller, _) = calls::controller(&call.f, true).await;
    talking(&call, async {
        let now = calls::topology_revision(&call).await;
        let late = calls::command(&call, "move-too-late", &endpoint, now + 7);
        assert!(controller.transition(late).await.is_err());
        w.did(&agent, &cid, "move-too-late", "connection.replace, refused")
            .await;

        let given_up = calls::command(&call, "move-given-up", &endpoint, now);
        let (_, prepared) =
            calls::prepare(&call.f, &mut controller, config.clone(), &given_up).await;
        w.did(
            &agent,
            &cid,
            "move-given-up",
            "connection.replace, prepared",
        )
        .await;
        let place = At {
            room: Some(&cid),
            ..Default::default()
        };
        let cancel = json!({"operation_id":"move-given-up","reason":"not needed"});
        w.done(&agent, "operation.cancel", "cancel-move", place, cancel)
            .await;
        let ended = |operation: &'static str, state: &'static str| {
            let (f, cid) = (&call.f, &cid);
            let owner = &call.f.client.identity_id;
            async move {
                let (mut reader, _) = calls::controller(f, true).await;
                let within = Duration::from_secs(20);
                let at = Some("codec-target");
                calls::wait_state(
                    (f, owner),
                    &mut reader,
                    cid,
                    at,
                    operation,
                    &[state],
                    within,
                )
                .await
            }
        };
        ended("move-given-up", "cancelled").await;
        w.did(
            &agent,
            &cid,
            "move-given-up",
            "connection.replace, cancelled",
        )
        .await;
        drop(prepared);

        let now = calls::topology_revision(&call).await;
        let (config, endpoint) = calls::replacement_device(&call.f, 62);
        let moved = calls::command(&call, "move", &endpoint, now);
        let (_, mut prepared) = calls::prepare(&call.f, &mut controller, config, &moved).await;
        calls::confirm(&mut prepared, call.audio_epoch).await;
        ended("move", "completed").await;
        w.did(&agent, &cid, "move", "connection.replace, done")
            .await;
    })
    .await;
    let calls::Call {
        f, retained, old, ..
    } = call;
    drop((retained, old));
    w.restarts(stop(f.server)).await;
}

/// The person who was called moves, and gives up. The call is not theirs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_a_move_of_the_person_who_was_called() {
    use replace_harness::{Host, OLD, REMOTE};
    let mut host = Host::start("EdDSA").await;
    let call = replace_harness::establish_call(&host).await;
    let (cid, called) = (call.cid.clone(), host.peer.identity_id.clone());
    let mut w = Watch::new(&host.config, host.server());
    let person = w.person(host.server(), "the called person", &called);
    w.room(&cid);

    let (reader, endpoint) = host.device(&called, "their-next-device", &[]);
    let now = replace_harness::topology_revision(&reader, &cid).await;
    let mut command = replace_harness::replace_command("their-move", &cid, now, &endpoint);
    command.connection_id = Some(REMOTE.into());
    let TransitionIntent::Replace {
        retained_connid, ..
    } = &mut command.intent
    else {
        unreachable!()
    };
    *retained_connid = OLD.into();
    let key = host.issue(&called, &["connection.replace"]);
    let http = CanonicalHttpClient::open(host.http_config(&key.token)).await;
    http.unwrap().transition(command).await.unwrap();
    w.did(&person, &cid, "their-move", "connection.replace, accepted")
        .await;
    let place = At {
        room: Some(&cid),
        ..Default::default()
    };
    let cancel = json!({"operation_id":"their-move","reason":"not needed"});
    w.done(&person, "operation.cancel", "give-up", place, cancel)
        .await;
    drop(call);
    w.restarts(host.stop()).await;
}
