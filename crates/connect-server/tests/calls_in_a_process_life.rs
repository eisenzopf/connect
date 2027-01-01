//! A server process takes calls for as long as it runs. It forgets a call
//! some time after the call has ended, and the call stays ended all the same.
#![recursion_limit = "256"]
#![allow(clippy::unwrap_used)]
use connect_client::{
    canonical::{CanonicalClient, CanonicalHttpClient},
    session_control::{Action, Request},
};
use rvoip_sip_core::prelude::Method;
use std::{collections::BTreeMap, time::Duration};

#[path = "behaviour/replace_harness.rs"]
mod replace_harness;
#[path = "behaviour/sip_harness.rs"]
mod sip_harness;
#[path = "behaviour/telephone_shared.rs"]
mod telephone_shared;
use replace_harness::*;
use sip_harness::*;
use telephone_shared::*;

/// More calls than the server keeps after their end (rvoip-core keeps 1,024).
const LATER_CALLS: usize = 1_100;

fn request(cid: &str, session: &str, name: &str, revision: Option<u64>, action: Action) -> Request {
    Request {
        operation_id: format!("{session}-{name}"),
        conversation_id: cid.into(),
        session_id: session.into(),
        by_participant: None,
        expected_revision: revision,
        action,
    }
}

fn invite(call: &replace_harness::Call) -> Action {
    Action::Invite {
        participants: vec![call.remote_participant.clone()],
        medium: "voice".into(),
        intent: "conference".into(),
        capabilities: serde_json::json!({"audio":["g.711-mu"]}),
    }
}

fn end() -> Action {
    Action::End {
        reason_code: 200,
        reason: "finished".into(),
    }
}

async fn http(host: &Host, identity: &str) -> CanonicalHttpClient {
    let key = host.issue(identity, &["connection.replace", "connection.end"]);
    CanonicalHttpClient::open(host.http_config(&key.token))
        .await
        .unwrap()
}

/// What the journal holds, by kind of record. Without the keys (43) and the
/// devices (28) that this test itself hands out for the late commands.
fn saved(host: &Host) -> BTreeMap<(i64, i64), u64> {
    let read = rusqlite::Connection::open(&host.config.database).unwrap();
    let mut facts = read
        .prepare(
            "SELECT subject_kind, kind, count(*) FROM durable_journal_facts
             WHERE subject_kind NOT IN (28, 43) GROUP BY 1, 2",
        )
        .unwrap();
    let facts = facts
        .query_map([], |row| {
            Ok(((row.get(0)?, row.get(1)?), row.get::<_, u64>(2)?))
        })
        .unwrap();
    facts.map(Result::unwrap).collect()
}

/// Everything that can still arrive for a call that is over: an answer, an
/// invitation with its name, an end, a device that offers sound, a move to
/// the phone, a key and a new offer from the phone. The refusals, in order.
async fn late(
    host: &Host,
    call: &replace_harness::Call,
    route: &PhoneRoute,
    when: &str,
) -> Vec<String> {
    let mut owner = http(host, &host.owner.identity_id).await;
    let mut peer = http(host, &host.peer.identity_id).await;
    let cid = &call.cid;
    let mut refused = Vec::new();
    for (by_owner, name, revision, action) in [
        (
            false,
            "accept",
            Some(1),
            Action::Accept {
                capabilities: serde_json::json!({"audio":["g.711-mu"]}),
            },
        ),
        (true, "invite", None, invite(call)),
        (true, "end", Some(0), end()),
    ] {
        let late = request(cid, SESSION, &format!("{when}-{name}"), revision, action);
        let who = if by_owner { &mut owner } else { &mut peer };
        let answer = who.session_command(late).await;
        refused.push(format!("{name}: {:?}", answer.expect_err(name)));
    }
    let moved = replace_command(&format!("{when}-move"), cid, 1, &route.endpoint);
    let answer = owner.transition(moved).await;
    refused.push(format!("move: {:?}", answer.expect_err("move")));
    for (who, identity) in [
        ("owner", &host.owner.identity_id),
        ("peer", &host.peer.identity_id),
    ] {
        let tag = format!("{when}-{who}");
        let (config, _) = host.device(identity, &tag, &["stream.subscribe"]);
        let mut device = CanonicalClient::open(config).await.unwrap();
        let answer = offer_audio(&mut device, cid, &tag, &format!("{tag}-device")).await;
        refused.push(format!("offer of {who}: {:?}", answer.expect_err(who)));
        let _ = device.shutdown().await;
    }
    route.phone.digit("5").await;
    let forged = route.phone.forge("INVITE").await;
    assert!(forged.is_some_and(|status| status >= 400), "{forged:?}");
    refused
}

/// A call with sound on a device and on a phone ends, and so many calls
/// follow that the server no longer keeps it. Whatever arrives late is
/// refused just as it was right after the end: nothing is saved, no phone
/// rings, nobody hears anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ended_call_stays_ended_after_the_server_has_forgotten_it() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let (moved, _) = transfer_to_phone(&host, &call, &route, "to-the-phone").await;
    drop(moved);
    let cid = call.cid.clone();
    assert!(phone_hears(&mut call.remote, &route.phone).await > 0);

    let mut owner = http(&host, &host.owner.identity_id).await;
    let revision = session_revision(&mut call.remote.client, &cid).await;
    owner
        .session_command(request(&cid, SESSION, "over", Some(revision), end()))
        .await
        .unwrap();
    assert!(
        route
            .phone
            .wait_for(Method::Bye, Duration::from_secs(5))
            .await
    );
    let rung = route.phone.calls();
    let just_ended = late(&host, &call, &route, "soon").await;

    for n in 0..LATER_CALLS {
        let session = format!("later-{n}");
        for (name, revision, action) in [("invite", None, invite(&call)), ("end", Some(0), end())] {
            let change = request(&cid, &session, name, revision, action);
            let mut told = owner.session_command(change.clone()).await;
            // A busy server says so, and the same command is sent again.
            for _ in 0..250 {
                if !format!("{told:?}").contains("authority-busy") {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
                told = owner.session_command(change.clone()).await;
            }
            assert!(told.is_ok(), "call {n}, {name}: {told:?}");
        }
    }

    let before = saved(&host);
    route.phone.drain().await;
    let forgotten = late(&host, &call, &route, "late").await;
    assert_eq!(forgotten, just_ended);
    route.phone.speak().await;
    let _ = call.remote.speak();
    assert_eq!(route.phone.listen(Duration::from_millis(500)).await, 0);
    assert_eq!(route.phone.calls(), rung, "the phone rang again");
    assert_eq!(saved(&host), before, "something late was saved");
    close(call).await;
    host.finish().await;
}

/// A server with room for `calls`. One that nobody is left in ends after
/// `seconds`.
async fn short_grace(calls: u64, seconds: u32) -> Host {
    let mut host = Host::start("EdDSA").await;
    host.config.limits.sessions = calls;
    host.config.session_reconnect_grace_seconds = seconds;
    host.restart().await;
    host
}

/// However a call ends, the server counts one live call less.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_way_to_end_a_call_gives_its_place_back() {
    let mut host = short_grace(8, 1).await;
    let call = establish_call(&host).await;
    let cid = &call.cid;
    let live = || {
        let now = host.server().service.canonical_runtime_snapshot();
        now.unwrap().live_sessions
    };
    assert_eq!(live(), 1);
    let mut owner = http(&host, &host.owner.identity_id).await;
    let mut peer = http(&host, &host.peer.identity_id).await;
    let accept = Action::Accept {
        capabilities: serde_json::json!({"audio":["g.711-mu"]}),
    };
    let leave = |who: &String| Action::Leave {
        participant_id: who.clone(),
    };
    let (owner_leaves, peer_leaves) = (
        leave(&call.owner_participant),
        leave(&call.remote_participant),
    );
    let (reason_code, reason) = (603, "not now".to_owned());
    let cancel = Action::Cancel {
        reason_code,
        reason: reason.clone(),
    };
    let reject = Action::Reject {
        reason_code,
        reason,
    };
    for (name, steps) in [
        ("cancelled", vec![(true, cancel)]),
        ("rejected", vec![(false, reject)]),
        ("ended", vec![(true, end())]),
        (
            "ended-after-the-other-left",
            vec![
                (false, accept.clone()),
                (false, peer_leaves.clone()),
                (true, end()),
            ],
        ),
        (
            "left-by-everybody",
            vec![(false, accept), (false, peer_leaves), (true, owner_leaves)],
        ),
    ] {
        owner
            .session_command(request(cid, name, "invite", None, invite(&call)))
            .await
            .unwrap();
        assert_eq!(live(), 2, "{name}: invited");
        for (step, (by_owner, action)) in steps.into_iter().enumerate() {
            let who = if by_owner { &mut owner } else { &mut peer };
            let change = request(cid, name, &step.to_string(), Some(step as u64), action);
            let changed = who.session_command(change).await;
            assert!(changed.is_ok(), "{name}, step {step}: {changed:?}");
        }
        let until = tokio::time::Instant::now() + Duration::from_secs(5);
        while live() != 1 {
            assert!(tokio::time::Instant::now() < until, "{name}: still live");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    close(call).await;
    host.finish().await;
}

/// A new conversation with the guest, and the invitation that rings there.
async fn room(host: &Host, owner: &mut CanonicalHttpClient, name: &str) -> (String, Action) {
    let guest = vec![host.peer.identity_id.clone()];
    let mut room = connect_client::conversations::CreateRequest::persistent(guest);
    room.tenant_id = Some(TENANT.into());
    let room = owner.create_conversation(name, room).await.unwrap();
    let mut people = room.participants.iter();
    let guest = people.find(|p| p.identity_id == host.peer.identity_id);
    let ring = Action::Invite {
        participants: vec![guest.unwrap().participant_id.clone()],
        medium: "voice".into(),
        intent: "conference".into(),
        capabilities: serde_json::json!({"audio":["g.711-mu"]}),
    };
    (room.id, ring)
}

/// The limit is for calls that are going on, here two. A conversation whose
/// calls are over takes no place, however many there were, and two open calls
/// take both. All of that holds after a restart too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn conversations_whose_calls_are_over_take_no_place() {
    let mut host = short_grace(2, 1).await;
    let mut owner = http(&host, &host.owner.identity_id).await;
    for n in 0..7 {
        if n == 5 {
            host.restart().await;
            owner = http(&host, &host.owner.identity_id).await;
        }
        let name = format!("room-{n}");
        let (cid, ring) = room(&host, &mut owner, &name).await;
        for call in 0..3 {
            let session = format!("{name}-{call}");
            let steps = [("invite", None, ring.clone()), ("end", Some(0), end())];
            for (step, revision, action) in steps {
                let change = request(&cid, &session, step, revision, action);
                let told = owner.session_command(change).await;
                assert!(told.is_ok(), "{session}, {step}: {told:?}");
            }
        }
    }
    let mut open = Vec::new();
    for name in ["first", "second"] {
        let (cid, ring) = room(&host, &mut owner, name).await;
        let call = request(&cid, name, "invite", None, ring);
        owner.session_command(call).await.unwrap();
        open.push(cid);
    }
    let (cid, ring) = room(&host, &mut owner, "third").await;
    let third = request(&cid, "third", "invite", None, ring);
    for restarted in [false, true] {
        if restarted {
            host.restart().await;
            owner = http(&host, &host.owner.identity_id).await;
        }
        let full = owner.session_command(third.clone()).await.unwrap_err();
        assert!(format!("{full:?}").contains("capacity"), "{full:?}");
    }
    let over = request(&open[0], "first", "end", Some(0), end());
    owner.session_command(over).await.unwrap();
    owner.session_command(third).await.unwrap();
    host.finish().await;
}

/// Everybody who was in a call, or was still being rung, is removed from the
/// conversation. An answered call ends by its deadline. One that nobody can
/// answer any more, because the caller is gone, ends at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_ends_when_everybody_was_removed_from_the_conversation() {
    let host = short_grace(1, 1).await;
    let key = host.issue(
        &host.owner.identity_id,
        &["conversation.participant.remove"],
    );
    let mut owner = CanonicalHttpClient::open(host.http_config(&key.token))
        .await
        .unwrap();
    let mut peer = http(&host, &host.peer.identity_id).await;
    let live = || {
        let now = host.server().service.canonical_runtime_snapshot();
        now.unwrap().live_sessions
    };
    for answered in [true, false] {
        let mut room = connect_client::conversations::CreateRequest::persistent(vec![host
            .peer
            .identity_id
            .clone()]);
        room.tenant_id = Some(TENANT.into());
        let name = format!("room-{answered}");
        let room = owner.create_conversation(&name, room).await.unwrap();
        let place = |identity: &str| {
            let mut people = room.participants.iter();
            let found = people.find(|p| p.identity_id == identity).unwrap();
            found.participant_id.clone()
        };
        let (caller, callee) = (
            place(&host.owner.identity_id),
            place(&host.peer.identity_id),
        );
        let audio = serde_json::json!({"audio":["g.711-mu"]});
        let ring = Action::Invite {
            participants: vec![callee.clone()],
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: audio.clone(),
        };
        owner
            .session_command(request(&room.id, &name, "ring", None, ring.clone()))
            .await
            .unwrap();
        let more = request(&room.id, &format!("{name}-too-many"), "ring", None, ring);
        let full = owner.session_command(more).await.unwrap_err();
        assert!(format!("{full:?}").contains("capacity"), "{full:?}");
        let mut leaving = vec![caller];
        if answered {
            let accept = Action::Accept {
                capabilities: audio,
            };
            peer.session_command(request(&room.id, &name, "accept", Some(0), accept))
                .await
                .unwrap();
            leaving.insert(0, callee);
        }
        assert_eq!(live(), 1, "answered {answered}");
        for (n, who) in leaving.iter().enumerate() {
            let rooms = owner.list_conversations(Default::default()).await.unwrap();
            let now = rooms.conversations.iter().find(|r| r.id == room.id);
            let removal = serde_json::json!({"type":"conversation.participant.remove",
                "payload":{"participant_id":who,"reason":"gone"}});
            owner
                .participant_change(
                    &room.id,
                    &format!("{name}-{n}"),
                    Some(now.unwrap().revision),
                    serde_json::from_value(removal).unwrap(),
                )
                .await
                .unwrap();
        }
        let until = tokio::time::Instant::now() + Duration::from_secs(5);
        while live() != 0 {
            assert!(
                tokio::time::Instant::now() < until,
                "answered {answered}: still live"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    host.finish().await;
}

/// The deadlines that the journal holds for a call.
fn deadlines(read: &rusqlite::Connection, session: &str) -> Vec<i64> {
    let mut facts = read
        .prepare(
            "SELECT body FROM durable_journal_facts WHERE subject_kind=8 AND session_k=
             (SELECT session_k FROM durable_journal_facts
              WHERE subject_kind=8 AND CAST(body AS TEXT) LIKE ?1 LIMIT 1)",
        )
        .unwrap();
    let wanted = format!("%\"id\":\"{session}\"%");
    let bodies = facts
        .query_map([wanted], |row| row.get::<_, Vec<u8>>(0))
        .unwrap();
    bodies
        .filter_map(|body| {
            let fact: serde_json::Value = serde_json::from_slice(&body.unwrap()).unwrap();
            fact["loss_deadline_ms"].as_i64()
        })
        .collect()
}

/// A call was answered, nobody was ever heard in it, and everybody left. It
/// ends by its deadline also when the server stops before that, and when the
/// deadline itself could not be saved. A call that somebody is still in stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_that_everybody_left_ends_after_a_restart() {
    for deadline_saved in [true, false] {
        let mut host = short_grace(8, 4).await;
        let call = establish_call(&host).await;
        let cid = call.cid.clone();
        let mut owner = http(&host, &host.owner.identity_id).await;
        let mut peer = http(&host, &host.peer.identity_id).await;
        let accept = Action::Accept {
            capabilities: serde_json::json!({"audio":["g.711-mu"]}),
        };
        let leave = |participant_id: &String| Action::Leave {
            participant_id: participant_id.clone(),
        };
        for name in ["waiting", "left"] {
            owner
                .session_command(request(&cid, name, "invite", None, invite(&call)))
                .await
                .unwrap();
            peer.session_command(request(&cid, name, "accept", Some(0), accept.clone()))
                .await
                .unwrap();
        }
        let raw = rusqlite::Connection::open(&host.config.database).unwrap();
        if !deadline_saved {
            raw.execute_batch(
                "CREATE TRIGGER refuse_deadline BEFORE INSERT ON durable_journal_facts
                 WHEN CAST(NEW.body AS TEXT) LIKE '%\"loss_deadline_ms\":1%'
                 BEGIN SELECT RAISE(ABORT,'refused'); END;",
            )
            .unwrap();
        }
        let peer_left = leave(&call.remote_participant);
        peer.session_command(request(&cid, "left", "peer", Some(1), peer_left))
            .await
            .unwrap();
        let owner_left = leave(&call.owner_participant);
        owner
            .session_command(request(&cid, "left", "owner", Some(2), owner_left))
            .await
            .unwrap();
        // The second start finds what the first one left. A saved deadline is
        // the same one after it, and is saved once.
        if !deadline_saved {
            assert!(deadlines(&raw, "left").is_empty());
            raw.execute_batch("DROP TRIGGER refuse_deadline").unwrap();
        }
        host.restart_unsettled().await;
        host.restart_unsettled().await;
        let open = |sid: &str| host.server().store.session_is_open(sid).unwrap();
        assert!(open("left"), "it has until its deadline");
        let until = tokio::time::Instant::now() + Duration::from_secs(8);
        while open("left") {
            assert!(
                tokio::time::Instant::now() < until,
                "deadline saved {deadline_saved}: still open"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        if deadline_saved {
            let late = chrono::Utc::now().timestamp_millis() - deadlines(&raw, "left")[0];
            assert!((0..2_000).contains(&late), "{late} ms after its deadline");
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(open("waiting"), "somebody is still in it");
        assert_eq!(deadlines(&raw, "left").len(), 1);
        assert!(deadlines(&raw, "waiting").is_empty());
        drop(call);
        host.finish().await;
    }
}

/// While the last person's leaving isn't saved, that person is still in the
/// call, so nothing ends it. It ends after the leaving is saved.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leaving_that_could_not_be_saved_ends_nothing() {
    let host = short_grace(8, 1).await;
    let call = establish_call(&host).await;
    let cid = &call.cid;
    let mut owner = http(&host, &host.owner.identity_id).await;
    let mut peer = http(&host, &host.peer.identity_id).await;
    let accept = Action::Accept {
        capabilities: serde_json::json!({"audio":["g.711-mu"]}),
    };
    let leave = |participant_id: &String| Action::Leave {
        participant_id: participant_id.clone(),
    };
    owner
        .session_command(request(cid, "quiet", "invite", None, invite(&call)))
        .await
        .unwrap();
    peer.session_command(request(cid, "quiet", "accept", Some(0), accept))
        .await
        .unwrap();
    let gone = leave(&call.remote_participant);
    peer.session_command(request(cid, "quiet", "peer", Some(1), gone))
        .await
        .unwrap();
    let raw = rusqlite::Connection::open(&host.config.database).unwrap();
    raw.execute_batch(
        "CREATE TRIGGER refuse_leaving BEFORE INSERT ON durable_journal_facts
         WHEN NEW.subject_kind=7 BEGIN SELECT RAISE(ABORT,'refused'); END;",
    )
    .unwrap();
    let gone = leave(&call.owner_participant);
    let refused = request(cid, "quiet", "refused", Some(2), gone.clone());
    owner.session_command(refused).await.unwrap_err();
    tokio::time::sleep(Duration::from_secs(3)).await;
    let open = || host.server().store.session_is_open("quiet").unwrap();
    assert!(open(), "the person is still in the call");
    assert!(deadlines(&raw, "quiet").is_empty());
    raw.execute_batch("DROP TRIGGER refuse_leaving").unwrap();
    owner
        .session_command(request(cid, "quiet", "owner", Some(2), gone))
        .await
        .unwrap();
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    while open() {
        assert!(tokio::time::Instant::now() < until, "still open");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    close(call).await;
    host.finish().await;
}

/// The same for a call that had sound, and for one that was only ringing,
/// when the server stops right after everybody was removed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_end_when_everybody_was_removed_also_after_a_restart() {
    for restart in [false, true] {
        let mut host = short_grace(8, 3).await;
        let call = establish_call(&host).await;
        let cid = call.cid.clone();
        let key = host.issue(
            &host.owner.identity_id,
            &["conversation.participant.remove"],
        );
        let mut owner = CanonicalHttpClient::open(host.http_config(&key.token))
            .await
            .unwrap();
        owner
            .session_command(request(&cid, "ringing", "ring", None, invite(&call)))
            .await
            .unwrap();
        for who in [&call.remote_participant, &call.owner_participant] {
            let rooms = owner.list_conversations(Default::default()).await.unwrap();
            let now = rooms.conversations.iter().find(|r| r.id == cid);
            let removal = serde_json::json!({"type":"conversation.participant.remove",
                "payload":{"participant_id":who,"reason":"gone"}});
            owner
                .participant_change(
                    &cid,
                    &format!("remove-{who}"),
                    Some(now.unwrap().revision),
                    serde_json::from_value(removal).unwrap(),
                )
                .await
                .unwrap();
        }
        let open = |host: &Host, sid: &str| host.server().store.session_is_open(sid).unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while open(&host, "ringing") {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("nobody can answer it any more");
        if restart {
            host.restart_unsettled().await;
            assert!(!open(&host, "ringing"));
        }
        let until = tokio::time::Instant::now() + Duration::from_secs(8);
        while open(&host, SESSION) {
            let now = tokio::time::Instant::now();
            assert!(now < until, "restart {restart}: still open");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        drop(call);
        host.finish().await;
    }
}

/// What the conversation's history says about the end of `session`.
async fn end_notice(
    reader: &mut CanonicalHttpClient,
    cid: &str,
    after: &str,
    session: &str,
) -> serde_json::Value {
    let query = serde_json::json!({"after": after, "live": false, "limit": 64});
    let batch = reader
        .subscribe_conversation(cid, serde_json::from_value(query).unwrap())
        .await
        .unwrap();
    let mut ends = batch.frames.iter().filter_map(|frame| {
        let data = frame.original()["payload"]["data"].clone();
        let text = data.to_string();
        (frame.kind() == "conversation.event"
            && text.contains("reason_code")
            && text.contains(&format!("\"{session}\"")))
        .then_some(data)
    });
    let end = ends.next().expect("the end is in the history");
    assert!(ends.next().is_none(), "one end");
    end
}

/// The saved records of `session` that hold `text`, with the person they are
/// kept under.
fn saved_with(read: &rusqlite::Connection, text: &str) -> Vec<(i64, serde_json::Value)> {
    let mut facts = read
        .prepare(
            "SELECT actor_k, body FROM durable_journal_facts
             WHERE subject_kind IN (7,8) AND CAST(body AS TEXT) LIKE ?1 ORDER BY seq",
        )
        .unwrap();
    let rows = facts
        .query_map([format!("%{text}%")], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?))
        })
        .unwrap();
    rows.map(|row| {
        let (actor, body) = row.unwrap();
        (actor, serde_json::from_slice(&body).unwrap())
    })
    .collect()
}

/// An end that the server makes on its own names nobody as the one who ended
/// the call, in the history that members read and in what is saved. The
/// record needs a person to be kept under, also when everybody was removed;
/// that is not told as its author.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_end_that_the_server_makes_names_nobody() {
    let host = short_grace(8, 1).await;
    let call = establish_call(&host).await;
    let cid = call.cid.clone();
    let key = host.issue(
        &host.owner.identity_id,
        &["conversation.subscribe", "conversation.participant.remove"],
    );
    let mut owner = CanonicalHttpClient::open(host.http_config(&key.token))
        .await
        .unwrap();
    let mut peer = http(&host, &host.peer.identity_id).await;
    let page = || serde_json::from_value(serde_json::json!({"limit":100})).unwrap();
    let start = owner
        .conversation_snapshot(&cid, page())
        .await
        .unwrap()
        .cursor;
    let audio = serde_json::json!({"audio":["g.711-mu"]});
    let open = |sid: &str| host.server().store.session_is_open(sid).unwrap();
    let raw = rusqlite::Connection::open(&host.config.database).unwrap();

    // Everybody left a call without sound: the deadline ends it.
    owner
        .session_command(request(&cid, "left", "invite", None, invite(&call)))
        .await
        .unwrap();
    let accept = Action::Accept {
        capabilities: audio.clone(),
    };
    peer.session_command(request(&cid, "left", "accept", Some(0), accept))
        .await
        .unwrap();
    for (n, (client, who)) in [
        (&mut peer, &call.remote_participant),
        (&mut owner, &call.owner_participant),
    ]
    .into_iter()
    .enumerate()
    {
        let leave = Action::Leave {
            participant_id: who.clone(),
        };
        let name = format!("leave-{n}");
        client
            .session_command(request(&cid, "left", &name, Some(n as u64 + 1), leave))
            .await
            .unwrap();
    }
    let until = tokio::time::Instant::now() + Duration::from_secs(8);
    while open("left") {
        assert!(tokio::time::Instant::now() < until, "still open");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let told = end_notice(&mut owner, &cid, &start, "left").await;
    let mut shown = told.clone();
    shown["cursor"] = "…".into();
    println!("history, everybody left: {shown}");
    let text = told.to_string();
    assert!(text.contains("reconnect-grace-expired"), "{text}");
    assert!(text.contains("\"by_participant\":null"), "{text}");
    assert!(text.contains("\"by_membership_epoch\":null"), "{text}");
    assert!(told["operation_id"].is_null() && told["participant_id"].is_null());
    assert_eq!(told["source"]["kind"], "connect-session-lifecycle");

    // Both are removed from the conversation. An answered call without sound
    // ends by its deadline then, and nobody is left to keep its end under.
    owner
        .session_command(request(&cid, "gone", "invite", None, invite(&call)))
        .await
        .unwrap();
    let accept = Action::Accept {
        capabilities: audio.clone(),
    };
    peer.session_command(request(&cid, "gone", "accept", Some(0), accept))
        .await
        .unwrap();
    // A ringing call whose caller and callee are removed ends at once.
    let ring = request(&cid, "rung", "invite", None, invite(&call));
    owner.session_command(ring).await.unwrap();
    for (n, who) in [&call.remote_participant, &call.owner_participant]
        .into_iter()
        .enumerate()
    {
        let rooms = owner.list_conversations(Default::default()).await.unwrap();
        let now = rooms.conversations.iter().find(|r| r.id == cid).unwrap();
        let removal = serde_json::json!({"type":"conversation.participant.remove",
            "payload":{"participant_id":who,"reason":"gone"}});
        owner
            .participant_change(
                &cid,
                &format!("out-{n}"),
                Some(now.revision),
                serde_json::from_value(removal).unwrap(),
            )
            .await
            .unwrap();
    }
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    while open("rung") || open("gone") {
        assert!(tokio::time::Instant::now() < until, "still open");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Saved: the end by the deadline has no author either. The end of the
    // ringing call is the removal of the last person itself, marked as the
    // end, and it names only the person who was removed.
    // The call of the two devices ended by its deadline as well.
    let by_deadline = saved_with(&raw, "reconnect-grace-expired");
    let mut ended = Vec::new();
    for (kept_under, end) in &by_deadline {
        let end = &end["data"]["data"];
        println!("saved, deadline: kept under {kept_under}: {end}");
        assert!(end["by_participant"].is_null() && end["by_membership_epoch"].is_null());
        assert_eq!(end["reason_code"], 408);
        ended.push(end["session"]["id"].as_str().unwrap().to_owned());
    }
    assert_eq!(ended.len(), 3, "{ended:?}");
    assert!(ended.iter().any(|id| id == "left") && ended.iter().any(|id| id == "gone"));
    let removals = saved_with(&raw, "\"session\":\"rung\"");
    assert_eq!(removals.len(), 2);
    for (n, (kept_under, removal)) in removals.iter().enumerate() {
        println!("saved, removal: kept under {kept_under}: {removal}");
        assert_eq!(removal["terminal"], n == 1, "only the last one is the end");
        let who = [&call.remote_participant, &call.owner_participant][n];
        assert_eq!(removal["participant"], **who);
        let fields = removal.as_object().unwrap();
        assert!(!fields.keys().any(|k| k.starts_with("by")), "{removal}");
    }
    drop(call);
    host.finish().await;
}

/// A call without sound that everybody left has a saved deadline. What is
/// saved after it, an end or the removal of somebody who was in the call, was
/// decided while that deadline ran. The server starts again with both, the
/// deadline is the same one, and the call ends by it unless it was ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_with_a_later_command_is_the_same_after_a_restart() {
    for later in ["end", "removal"] {
        let mut host = short_grace(8, 6).await;
        let call = establish_call(&host).await;
        let cid = call.cid.clone();
        let key = host.issue(
            &host.owner.identity_id,
            &["conversation.participant.remove"],
        );
        let mut owner = CanonicalHttpClient::open(host.http_config(&key.token))
            .await
            .unwrap();
        let mut peer = http(&host, &host.peer.identity_id).await;
        let accept = Action::Accept {
            capabilities: serde_json::json!({"audio":["g.711-mu"]}),
        };
        owner
            .session_command(request(&cid, "left", "invite", None, invite(&call)))
            .await
            .unwrap();
        peer.session_command(request(&cid, "left", "accept", Some(0), accept))
            .await
            .unwrap();
        let leave = |participant_id: &String| Action::Leave {
            participant_id: participant_id.clone(),
        };
        let peer_left = leave(&call.remote_participant);
        peer.session_command(request(&cid, "left", "peer", Some(1), peer_left))
            .await
            .unwrap();
        let owner_left = leave(&call.owner_participant);
        owner
            .session_command(request(&cid, "left", "owner", Some(2), owner_left))
            .await
            .unwrap();
        let raw = rusqlite::Connection::open(&host.config.database).unwrap();
        let until = tokio::time::Instant::now() + Duration::from_secs(3);
        while deadlines(&raw, "left").is_empty() {
            assert!(tokio::time::Instant::now() < until, "no deadline saved");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let before = deadlines(&raw, "left");
        let count = |raw: &rusqlite::Connection| -> i64 {
            raw.query_row(
                "SELECT count(*) FROM durable_journal_facts WHERE subject_kind IN (7,8)",
                [],
                |row| row.get(0),
            )
            .unwrap()
        };
        let facts = count(&raw);
        if later == "end" {
            owner
                .session_command(request(&cid, "left", "later", Some(3), end()))
                .await
                .unwrap();
        } else {
            let rooms = owner.list_conversations(Default::default()).await.unwrap();
            let now = rooms.conversations.iter().find(|r| r.id == cid).unwrap();
            let removal = serde_json::json!({"type":"conversation.participant.remove",
                "payload":{"participant_id":call.remote_participant,"reason":"gone"}});
            owner
                .participant_change(
                    &cid,
                    "later",
                    Some(now.revision),
                    serde_json::from_value(removal).unwrap(),
                )
                .await
                .unwrap();
        }
        println!(
            "{later}: {} records of calls after the deadline",
            count(&raw) - facts
        );
        assert!(
            count(&raw) > facts,
            "{later}: nothing was saved for the call"
        );
        drop(owner);
        drop(peer);

        host.restart_unsettled().await;
        host.restart_unsettled().await;
        let open = |sid: &str| host.server().store.session_is_open(sid).unwrap();
        assert_eq!(deadlines(&raw, "left"), before, "{later}");
        if later == "end" {
            assert!(!open("left"));
        } else {
            assert!(open("left"), "it has until its deadline");
            let until = tokio::time::Instant::now() + Duration::from_secs(10);
            while open("left") {
                assert!(tokio::time::Instant::now() < until, "still open");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let late = chrono::Utc::now().timestamp_millis() - before[0];
            assert!((0..2_000).contains(&late), "{late} ms after its deadline");
        }
        assert_eq!(deadlines(&raw, "left"), before, "{later}");
        drop(call);
        host.finish().await;
    }
}
