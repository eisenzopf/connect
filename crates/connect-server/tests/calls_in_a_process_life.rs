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
