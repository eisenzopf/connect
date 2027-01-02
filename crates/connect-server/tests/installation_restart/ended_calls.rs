//! What a call still holds of the installation's limits after it has ended.
use super::*;

fn voice() -> serde_json::Value {
    serde_json::json!({"audio":["g.711-mu"]})
}

impl Installation {
    fn ring(&self, session: &str) -> Operation {
        self.call_at(
            session,
            &format!("{session}-invite"),
            None,
            Action::Invite {
                participants: vec![self.peer_member.clone()],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: voice(),
            },
        )
    }

    fn hang_up(&self, session: &str, revision: u64) -> Operation {
        self.call_at(
            session,
            &format!("{session}-end"),
            Some(revision),
            Action::End {
                reason_code: 200,
                reason: "finished".into(),
            },
        )
    }

    /// One whole call: invited, answered, left, ended. The answer to the
    /// invitation if it was refused, and else the answer to the end.
    async fn whole_call(&self, session: &str) -> Result<Outcome> {
        let invited = self.post(&self.owner, &self.ring(session)).await;
        invited.as_ref().map_err(Clone::clone)?;
        let accept = self.call_at(
            session,
            &format!("{session}-answer"),
            Some(call_revision(&invited)),
            Action::Accept {
                capabilities: voice(),
            },
        );
        let accepted = self.post(&self.peer, &accept).await;
        assert!(accepted.is_ok(), "{session}: {accepted:?}");
        let leave = self.call_at(
            session,
            &format!("{session}-leave"),
            Some(call_revision(&accepted)),
            Action::Leave {
                participant_id: self.peer_member.clone(),
            },
        );
        let left = self.post(&self.peer, &leave).await;
        assert!(left.is_ok(), "{session}: {left:?}");
        let ended = self
            .post(&self.owner, &self.hang_up(session, call_revision(&left)))
            .await;
        assert!(ended.is_ok(), "{session}: {ended:?}");
        ended
    }
}

/// `limits.sessions` is the number of calls that may be open at one time.
/// Calls that follow one another never meet it, however many there were,
/// and a restart counts the open calls only.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ended_call_gives_its_place_under_the_session_limit_back() {
    for restart in [false, true] {
        let mut room = Installation::new().await;
        room.config.limits.sessions = 2;
        room.restart().await;
        for n in 0..3 {
            let call = room.whole_call(&format!("after-{n}")).await;
            assert!(call.is_ok(), "call {n} of 3 on a limit of 2: {call:?}");
            if restart {
                room.restart().await;
            }
        }
        // Three at one time: the third is refused, and stays refused.
        let first = room.post(&room.owner, &room.ring("open-1")).await;
        assert!(first.is_ok(), "{first:?}");
        let second = room.post(&room.owner, &room.ring("open-2")).await;
        assert!(second.is_ok(), "{second:?}");
        let third = room.ring("open-3");
        assert!(full(&room.post(&room.owner, &third).await));
        if restart {
            room.restart().await;
        }
        assert!(full(&room.post(&room.owner, &third).await));
        // The limit is on calls alone.
        let sent = room.post(&room.owner, &room.send("beside-calls")).await;
        assert!(sent.is_ok(), "{sent:?}");
        // A call that is open can be ended at the limit, and its place is
        // free for the call that was refused.
        let ended = room
            .post(&room.owner, &room.hang_up("open-1", call_revision(&first)))
            .await;
        assert!(ended.is_ok(), "{ended:?}");
        if restart {
            room.restart().await;
        }
        let admitted = room.post(&room.owner, &third).await;
        assert!(admitted.is_ok(), "{admitted:?}");
        assert!(full(&room.post(&room.owner, &room.ring("open-4")).await));
        room.stop().await;
    }
}

/// Many rounds of opening and ending at a limit of two, with repeats and
/// refused commands among them: while two calls are open a third opening is
/// refused, and every end frees exactly one place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_count_of_open_calls_stays_exact_over_many_rounds() {
    let mut room = Installation::new().await;
    room.config.limits.sessions = 2;
    room.restart().await;
    // One call stays open through every round.
    let kept = room.post(&room.owner, &room.ring("kept")).await;
    assert!(kept.is_ok(), "{kept:?}");
    for round in 0..40 {
        let name = format!("round-{round}");
        let ring = room.ring(&name);
        let opened = room.post(&room.owner, &ring).await;
        assert!(opened.is_ok(), "round {round}: {opened:?}");
        // The same invitation again is the same call, not a second place.
        let again = room.post(&room.owner, &ring).await;
        assert!(again.is_ok(), "round {round}: {again:?}");
        // Two are open: a third is refused, twice.
        let third = room.ring(&format!("{name}-third"));
        assert!(full(&room.post(&room.owner, &third).await), "round {round}");
        assert!(full(&room.post(&room.owner, &third).await), "round {round}");
        // An end that names a revision the call never had is refused and
        // frees nothing.
        let stale = room.call_at(
            &name,
            &format!("{name}-stale-end"),
            Some(call_revision(&opened) + 7),
            Action::End {
                reason_code: 200,
                reason: "finished".into(),
            },
        );
        let refused = room.post(&room.owner, &stale).await;
        assert!(refused.is_err(), "round {round}: {refused:?}");
        assert!(full(&room.post(&room.owner, &third).await), "round {round}");
        // The end, and the same end again, free one place and not two.
        let end = room.hang_up(&name, call_revision(&opened));
        let ended = room.post(&room.owner, &end).await;
        assert!(ended.is_ok(), "round {round}: {ended:?}");
        let ended_again = room.post(&room.owner, &end).await;
        assert!(ended_again.is_ok(), "round {round}: {ended_again:?}");
        if round % 10 == 9 {
            room.restart().await;
        }
        let filler = room.ring(&format!("{name}-filler"));
        let filled = room.post(&room.owner, &filler).await;
        assert!(filled.is_ok(), "round {round}: {filled:?}");
        assert!(full(&room.post(&room.owner, &third).await), "round {round}");
        let emptied = room
            .post(
                &room.owner,
                &room.hang_up(&format!("{name}-filler"), call_revision(&filled)),
            )
            .await;
        assert!(emptied.is_ok(), "round {round}: {emptied:?}");
    }
    room.stop().await;
}

/// How many rows every table of the installation has.
fn rows(config: &ServerConfig) -> std::collections::BTreeMap<String, u64> {
    let read = rusqlite::Connection::open(&config.database).unwrap();
    let mut names = read
        .prepare("SELECT name FROM sqlite_master WHERE type='table'")
        .unwrap();
    let names = names.query_map([], |row| row.get::<_, String>(0)).unwrap();
    names
        .map(|name| {
            let name = name.unwrap();
            let count = format!("SELECT count(*) FROM \"{name}\"");
            let count = read.query_row(&count, [], |row| row.get(0)).unwrap();
            (name, count)
        })
        .collect()
}

/// An invitation that the limit refuses leaves nothing: no record, no notice
/// for anybody, and no call that the invited person could answer. The same
/// invitation is taken once a place is free. Two that race for the last
/// place become one call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_invitation_over_the_limit_leaves_nothing_behind() {
    let mut room = Installation::new().await;
    room.config.limits.sessions = 2;
    room.restart().await;
    let kept = room.post(&room.owner, &room.ring("kept")).await;
    assert!(kept.is_ok(), "{kept:?}");
    let before = rows(&room.config);
    for round in 0..5 {
        let pair = [0, 1].map(|n| format!("race-{round}-{n}"));
        let rings = pair.each_ref().map(|name| room.ring(name));
        let [one, two] = &rings;
        let (one, two) = tokio::join!(room.post(&room.owner, one), room.post(&room.owner, two));
        let (won, opened, lost) = match (&one, &two) {
            (Ok(_), refused) if full(refused) => (0, one, 1),
            (refused, Ok(_)) if full(refused) => (1, two, 0),
            _ => panic!("round {round}: one place, two invitations: {one:?} and {two:?}"),
        };

        let taken = rows(&room.config);
        assert!(full(&room.post(&room.owner, &rings[lost]).await));
        let answer = room.call_at(
            &pair[lost],
            &format!("{}-answer", pair[lost]),
            Some(1),
            Action::Accept {
                capabilities: voice(),
            },
        );
        let answered = room.post(&room.peer, &answer).await;
        assert!(answered.is_err(), "round {round}: {answered:?}");
        assert_eq!(rows(&room.config), taken, "round {round}: a refusal saved");

        let end = room.hang_up(&pair[won], call_revision(&opened));
        let ended = room.post(&room.owner, &end).await;
        assert!(ended.is_ok(), "round {round}: {ended:?}");
        let admitted = room.post(&room.owner, &rings[lost]).await;
        assert!(admitted.is_ok(), "round {round}: {admitted:?}");
        let end = room.hang_up(&pair[lost], call_revision(&admitted));
        let ended = room.post(&room.owner, &end).await;
        assert!(ended.is_ok(), "round {round}: {ended:?}");
    }
    // Both calls of every round were saved in the end, so the comparison
    // above looks where an invitation is saved.
    assert_ne!(rows(&room.config), before);
    room.stop().await;
}

/// Nothing frees the room that saved calls take, so an installation is full
/// one day. A higher limit and a restart open it again, and all that was
/// saved is still there. `docs/hosting/remote.md` tells people to do this.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_installation_takes_calls_again_after_its_limit_is_raised() {
    for receipts in [false, true] {
        let mut room = Installation::new().await;
        let raise = |config: &mut ServerConfig, to: u64| match receipts {
            true => config.limits.operation_receipts = to,
            false => config.limits.journal_events = to,
        };
        raise(&mut room.config, 120);
        room.restart().await;
        let mut taken = 0;
        let refused = loop {
            let name = format!("call-{taken}");
            match room.whole_call(&name).await {
                Ok(_) => taken += 1,
                refused => break refused,
            }
        };
        assert!(full(&refused), "after {taken} calls: {refused:?}");
        assert!(taken > 0);
        // A restart alone changes nothing.
        room.restart().await;
        assert!(full(&room.whole_call("still-full").await));
        let before = rows(&room.config);

        raise(&mut room.config, 240);
        room.restart().await;
        assert_eq!(rows(&room.config), before);
        let first = room.post(&room.owner, &room.ring("call-0")).await;
        assert!(first.is_ok(), "the first call is still known: {first:?}");
        for n in 0..taken {
            let call = room.whole_call(&format!("after-raising-{n}")).await;
            assert!(call.is_ok(), "call {n} after raising: {call:?}");
        }
        room.stop().await;
    }
}
