//! Several people in one call choose whom to hear and see in the same moment.
//! Their rights never change, so everybody gets what they asked for. Before
//! this was repaired the server told about one request in twenty "forbidden",
//! because it took somebody else's change under way for a right that is lost.
use super::*;

/// Ask once, without asking again, and follow the request to its end.
async fn ask(
    cid: &str,
    to: usize,
    person: &mut Device,
    operation: String,
    revision: u64,
    choice: Value,
) -> (String, Value, Duration) {
    let at = Instant::now();
    let request = scoped(cid, to, "stream.subscribe", &operation, revision, choice);
    let id = person.ws.send(request, true).await;
    loop {
        let frame = person.ws.read().await;
        if frame.original()["in_reply_to"] != id {
            continue;
        }
        match frame.kind() {
            "ack" => break,
            "operation.updated" => (),
            "session.participant.joined" => (),
            _ => {
                return (
                    "refused".into(),
                    frame.original()["payload"].clone(),
                    at.elapsed(),
                )
            }
        }
    }
    loop {
        let mut get = envelope("operation.get", json!({"operation_id":operation}));
        get["cid"] = json!(cid);
        get["sid"] = json!(SESSION);
        get["connid"] = json!(person.connection);
        let id = person.ws.send(get, true).await;
        let mut status = None;
        loop {
            let frame = person.ws.read().await;
            if frame.original()["in_reply_to"] != id {
                continue;
            }
            match frame.kind() {
                "operation.updated" => status = Some(frame.original()["payload"].clone()),
                "ack" => break,
                _ => panic!("{:?}", frame.original()),
            }
        }
        let status = status.unwrap();
        let state = status["state"].as_str().unwrap().to_owned();
        if !["accepted", "preparing", "committing"].contains(&state.as_str()) {
            return (state, status["problem"].clone(), at.elapsed());
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// How often all four choose anew.
const ROUNDS: usize = 60;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn four_browsers_that_choose_whom_to_receive_in_the_same_moment_all_get_their_choice() {
    let mut room = Room::joined().await;
    let cid = room.cid.clone();
    // Each round everybody chooses the next of the three others. The sound
    // comes in addition to what they hear already; the picture takes the
    // place of the one before, so each round is a change for everybody.
    let choice = |round: usize, to: usize| (to + 1 + round % 3) % PEOPLE;
    let mut refused = Vec::new();
    let mut revisions = [1; PEOPLE];
    let mut chosen = [None; PEOPLE];
    for round in 0..ROUNDS {
        let choices: Vec<_> = (0..PEOPLE)
            .map(|to| {
                let from = choice(round, to);
                json!({"subscriptions":[
                    {"from_participant":room.participants[from],"kinds":["audio"]},
                    {"strm_id":room.people[from].sends}
                ]})
            })
            .collect();
        let all = room.people.iter_mut().zip(choices).enumerate();
        let told = futures_util::future::join_all(all.map(|(to, (person, body))| {
            let operation = format!("together-{round}-{to}");
            ask(&cid, to, person, operation, revisions[to], body)
        }))
        .await;
        for (to, (state, problem, took)) in told.into_iter().enumerate() {
            if state != "completed" {
                refused.push(format!(
                    "round {round}, {to}: {state} {problem} after {took:?}"
                ));
            } else if chosen[to].replace(choice(round, to)) != Some(choice(round, to)) {
                revisions[to] += 1;
            }
        }
        if round == 0 {
            for (to, person) in room.people.iter_mut().enumerate() {
                let received = receive(&person.peer, to).await;
                person.streams = listen(received, person.got.clone());
            }
        }
    }
    assert!(
        refused.is_empty(),
        "{} of {} requests were refused: {refused:#?}",
        refused.len(),
        ROUNDS * PEOPLE
    );
    tokio::time::sleep(Duration::from_millis(400)).await;
    room.clear();
    tokio::time::sleep(WINDOW).await;
    for (to, person) in room.people.iter().enumerate() {
        let got = person.got.lock().unwrap().clone();
        let others: Vec<_> = (0..PEOPLE).filter(|from| *from != to).collect();
        assert_eq!(
            got.sound.keys().copied().collect::<Vec<_>>(),
            others,
            "{to} hears everybody they chose: {got:?}"
        );
        assert_eq!(
            got.pictures.keys().copied().collect::<Vec<_>>(),
            [choice(ROUNDS - 1, to)],
            "{to} sees their last choice: {got:?}"
        );
    }
    room.close().await;
}
