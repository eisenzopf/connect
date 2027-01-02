//! The browser half of behaviour/choice_of_voices.rs: a person in a browser chooses somebody who leaves at that
//! moment. Nothing was changed, and the answer says so. Told as unknown, it would close the chooser's own
//! connection to every later command: they could not mute, choose again or hang up.
use super::*;
use connect_service::UpdateStep;

const CHOOSER: usize = 1;
/// Receives the chooser.
const LISTENER: usize = 2;
const CHOSEN: usize = 3;

/// Ask once and follow the request to its end. Returns the state it ends in,
/// or the code of its refusal.
async fn told(f: &Fixture, person: &mut Device, request: Value) -> String {
    let operation = request["operation_id"].as_str().unwrap().to_owned();
    let id = person.ws.send(request, true).await;
    loop {
        let frame = person.ws.read().await;
        if frame.original()["in_reply_to"] != id {
            continue;
        }
        match frame.kind() {
            "ack" => break,
            "error" => {
                let refusal = &frame.original()["payload"];
                return format!("refused, {}", refusal["reason"].as_str().unwrap());
            }
            _ => {}
        }
    }
    let until = Instant::now() + Duration::from_secs(5);
    loop {
        let state = record(f, &person.config, &operation).state;
        if !matches!(
            state,
            OperationState::Accepted | OperationState::Preparing | OperationState::Committing
        ) {
            return state.as_str().to_owned();
        }
        assert!(Instant::now() < until, "{operation} stays {state:?}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

impl Room {
    fn choice_of(&self, from: usize) -> Value {
        json!({"subscriptions":[
            {"from_participant":self.participants[from],"kinds":["audio"]},
            {"strm_id":self.people[from].sends}
        ]})
    }

    /// Whom a person hears and whom they see, from now on.
    async fn received(&self, to: usize) -> String {
        tokio::time::sleep(Duration::from_millis(400)).await;
        self.clear();
        tokio::time::sleep(WINDOW).await;
        let got = self.people[to].got.lock().unwrap().clone();
        let sound: Vec<_> = got.sound.keys().collect();
        let pictures: Vec<_> = got.pictures.keys().collect();
        format!("{to} hears {sound:?} and sees {pictures:?}")
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_that_chose_somebody_who_leaves_can_still_mute_choose_again_and_hang_up() {
    let mut room = Room::joined_with(&["connection.update", "connection.end"]).await;
    room.choose().await;
    let cid = room.cid.clone();
    let ask = |kind: &str, operation: &str, revision: u64, body: Value| {
        scoped(&cid, CHOOSER, kind, operation, revision, body)
    };

    // The choice is planned and noted as issued. Before the engine is asked,
    // the chosen person hangs up.
    let service = room.f.server.service.clone();
    let owner = room.people[CHOOSER].config.identity_id.clone();
    let issued = service
        .hold_update_for_test(&owner, "chooses", UpdateStep::Issued)
        .unwrap();
    let choice = ask("stream.subscribe", "chooses", 2, room.choice_of(CHOSEN));
    let goodbye = json!({"reason_code":0,"reason":"finished"});
    let leaves = scoped(&cid, CHOSEN, "connection.end", "leaves", 2, goodbye.clone());
    let (before, after) = room.people.split_at_mut(CHOSEN);
    let (answer, left) = tokio::join!(told(&room.f, &mut before[CHOOSER], choice), async {
        tokio::time::timeout(Duration::from_secs(4), issued.entered())
            .await
            .expect("the choice is issued");
        let left = told(&room.f, &mut after[0], leaves).await;
        issued.release();
        left
    });
    assert_eq!(left, "completed", "the chosen person hangs up");
    let mut seen = vec![format!(
        "choice: {answer}; {}",
        room.received(CHOOSER).await
    )];

    // Every later step is told and looked at before anything is judged, so
    // that a failure shows all of them.
    let gate = |action: &str| json!({"action":action,"streams":["rtc-audio-1"]});
    let again = room.choice_of(LISTENER);
    for (step, kind, body, looks_at) in [
        ("mute", "connection.update", gate("mute"), LISTENER),
        ("unmute", "connection.update", gate("unmute"), LISTENER),
        ("next choice", "stream.subscribe", again, CHOOSER),
        ("hang-up", "connection.end", goodbye, LISTENER),
    ] {
        // A change that is carried out takes the next revision.
        let done = seen.iter().filter(|s| s.contains(": completed")).count();
        let operation = step.replace(' ', "-");
        let request = ask(kind, &operation, 2 + done as u64, body);
        let answer = told(&room.f, &mut room.people[CHOOSER], request).await;
        seen.push(format!(
            "{step}: {answer}; {}",
            room.received(looks_at).await
        ));
    }
    assert_eq!(
        seen,
        [
            "choice: failed; 1 hears [0] and sees [0]",
            "mute: completed; 2 hears [] and sees [1]",
            "unmute: completed; 2 hears [1] and sees [1]",
            "next choice: completed; 1 hears [0, 2] and sees [2]",
            "hang-up: completed; 2 hears [] and sees []",
        ]
    );
    room.close().await;
}
