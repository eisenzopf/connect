//! Provider calls and phone legs of `sdk::Conversation` against the real
//! server: their status, and the release of one left by another copy.
use super::*;
use connect_protocol::{transitions::CopiedCallRelease, Operation, Outcome};
use connect_store::{Scope, VoiceRoute};

fn statement() -> CopiedCallRelease {
    CopiedCallRelease {
        attestation: "The old machine is switched off".into(),
        original_stopped: true,
        call_over: true,
        accepted_by_unknown: false,
        without_ring_limit: false,
    }
}
/// What the server refuses while the call is not one of a restored copy.
pub const NOT_LOST: Said = (
    ErrorKind::Conflict,
    Certainty::Uncertain,
    409,
    "reconciliation_required",
);

/// The room's provider call and phone leg, made in the server's Store as its
/// telephone worker's input: neither has an application HTTP operation.
pub struct Made {
    pub call_id: String,
    pub leg_id: String,
}
pub fn make(f: &Fixture, room: &sdk::Conversation) -> Made {
    let store = &f.server.store;
    let reviews = f.identity("reviews");
    let agent = f.identity("agent");
    let until = now() + 3_600;
    let administrator = store
        .issue(reviews.as_str(), Scope::operator(), until)
        .unwrap();
    let caller = store
        .issue(
            reviews.as_str(),
            Scope::communications(vec![agent.as_str().into()]),
            until,
        )
        .unwrap();
    let callee = store
        .issue(
            agent.as_str(),
            Scope::communications(vec![reviews.as_str().into()]),
            until,
        )
        .unwrap();
    let route = VoiceRoute {
        id: "calls-route".into(),
        conversation_id: room.id().as_str().into(),
        identity_id: agent.as_str().into(),
        assistant_id: "12345678-1234-1234-1234-123456789012".into(),
        phone_number_id: "12345678-1234-1234-1234-123456789013".into(),
        destinations: vec!["+14155550101".into()],
        enabled: true,
    };
    store
        .configure_voice_route(&administrator.id, &route)
        .unwrap();
    let Outcome::Call(call) = store
        .execute(
            &caller.id,
            &Operation::CallStart {
                request_id: "calls-start".into(),
                conversation_id: room.id().as_str().into(),
                route_id: route.id.clone(),
                destination: route.destinations[0].clone(),
            },
        )
        .unwrap()
    else {
        panic!("expected a call")
    };
    let Outcome::Session(session) = store
        .execute(
            &caller.id,
            &Operation::SessionInvite {
                request_id: "calls-invite".into(),
                conversation_id: room.id().as_str().into(),
                participant_id: agent.as_str().into(),
                media: vec!["audio".into()],
            },
        )
        .unwrap()
    else {
        panic!("expected a session")
    };
    store
        .execute(
            &callee.id,
            &Operation::SessionAccept {
                request_id: "calls-accept".into(),
                conversation_id: room.id().as_str().into(),
                session_id: session.id.clone(),
            },
        )
        .unwrap();
    let Outcome::SipLeg(leg) = store
        .execute(
            &caller.id,
            &Operation::SipDial {
                request_id: "calls-dial".into(),
                conversation_id: room.id().as_str().into(),
                session_id: session.id,
                destination: "sip:peer@127.0.0.1:9".into(),
            },
        )
        .unwrap()
    else {
        panic!("expected a phone leg")
    };
    Made {
        call_id: call.id,
        leg_id: leg.id,
    }
}

pub async fn run(f: &Fixture) {
    let reviews = f.trusted().await;
    let operator = f.client("operator").await;
    let room = f.room(&reviews, "calls-room").await;
    let outside = operator.conversation_by_id(room.id().clone());
    let made = make(f, &room);

    // call.status
    let call = room.call_status(&made.call_id, wait()).await.unwrap();
    assert_eq!(
        (
            call.id.as_str(),
            call.conversation_id.as_str(),
            call.route_id.as_str(),
            call.state.as_str(),
            call.custody
        ),
        (
            made.call_id.as_str(),
            room.id().as_str(),
            "calls-route",
            "pending",
            None
        )
    );
    refused(
        outside.call_status(&made.call_id, wait()).await,
        FORBIDDEN_READ,
    );
    refused(
        room.call_status("call_nobody_made", wait()).await,
        FORBIDDEN_READ,
    );
    refused(room.call_status(&made.leg_id, wait()).await, FORBIDDEN_READ);

    // call.release: decided by the server, which holds this call itself
    refused(
        room.release_call(&made.call_id, statement(), change("release-call"))
            .await,
        NOT_LOST,
    );
    refused(
        outside
            .release_call(&made.call_id, statement(), change("release-call-outside"))
            .await,
        FORBIDDEN,
    );
    let mut empty = statement();
    empty.attestation = String::new();
    refused(
        room.release_call(&made.call_id, empty.clone(), change("release-call-wrong"))
            .await,
        INVALID,
    );

    // sip.status
    let leg = room.phone_leg_status(&made.leg_id, wait()).await.unwrap();
    assert_eq!(
        (
            leg.id.as_str(),
            leg.conversation_id.as_str(),
            leg.destination.as_str(),
            leg.state.as_str(),
            leg.custody
        ),
        (
            made.leg_id.as_str(),
            room.id().as_str(),
            "sip:peer@127.0.0.1:9",
            "pending",
            None
        )
    );
    refused(
        outside.phone_leg_status(&made.leg_id, wait()).await,
        FORBIDDEN_READ,
    );
    refused(
        room.phone_leg_status("leg_nobody_dialled", wait()).await,
        FORBIDDEN_READ,
    );
    refused(
        room.phone_leg_status(&made.call_id, wait()).await,
        FORBIDDEN_READ,
    );

    // sip.release
    refused(
        room.release_phone_leg(&made.leg_id, statement(), change("release-leg"))
            .await,
        NOT_LOST,
    );
    refused(
        outside
            .release_phone_leg(&made.leg_id, statement(), change("release-leg-outside"))
            .await,
        FORBIDDEN,
    );
    refused(
        room.release_phone_leg(&made.leg_id, empty, change("release-leg-wrong"))
            .await,
        INVALID,
    );

    let bare = f.client_without_application("reviews").await;
    let bare_room = bare.conversation_by_id(room.id().clone());
    unsent(
        bare_room.call_status(&made.call_id, wait()).await,
        ErrorKind::Unsupported,
        false,
    );
    unsent(
        bare_room.phone_leg_status(&made.leg_id, wait()).await,
        ErrorKind::Unsupported,
        false,
    );
    unsent(
        bare_room
            .release_call(&made.call_id, statement(), change("bare-call"))
            .await,
        ErrorKind::Unsupported,
        true,
    );
    unsent(
        bare_room
            .release_phone_leg(&made.leg_id, statement(), change("bare-leg"))
            .await,
        ErrorKind::Unsupported,
        true,
    );
    for client in [bare, operator, reviews] {
        client.close(wait()).await.unwrap();
    }
}

/// On a restored copy the same four functions show the held call and leg, and
/// somebody with the right to decide releases them.
pub async fn run_on_copy(f: &Fixture, held: &crate::copied_calls::Held) {
    use connect_protocol::transitions::CallCustody;
    let reviews = f.trusted().await;
    // The other member may name the release operations, but may not decide
    // (neither `operation.reconcile` nor `operation.observe`).
    let undecided = f.scoped_config(
        "agent",
        Scope {
            operations: ["call_status", "call_release", "sip_status", "sip_release"]
                .map(str::to_owned)
                .to_vec(),
            recipients: Vec::new(),
        },
    );
    let token = undecided.control.credential.clone();
    let agent = sdk::Client::connect_configured(undecided).await.unwrap();
    let room = reviews.conversation_by_id(held.conversation_id.parse().unwrap());
    let plain = agent.conversation_by_id(room.id().clone());

    // call.status, sip.status: what the copy cannot know
    let call = room.call_status(&held.call_id, wait()).await.unwrap();
    assert_eq!(
        (call.id.as_str(), call.state.as_str(), call.custody),
        (held.call_id.as_str(), "uncertain", Some(CallCustody::Held))
    );
    let leg = room
        .phone_leg_status(&held.sip_leg_id, wait())
        .await
        .unwrap();
    assert_eq!(
        (leg.id.as_str(), leg.state.as_str(), leg.custody),
        (
            held.sip_leg_id.as_str(),
            "uncertain",
            Some(CallCustody::Held)
        )
    );

    // A member without the right to decide may not release.
    refused(
        plain
            .release_call(&held.call_id, statement(), change("copy-call-member"))
            .await,
        FORBIDDEN,
    );
    refused(
        plain
            .release_phone_leg(&held.sip_leg_id, statement(), change("copy-leg-member"))
            .await,
        FORBIDDEN,
    );
    // Plain HTTP says the same to that sign-in.
    for operation in [
        Operation::CallRelease {
            request_id: "copy-call-member-http".into(),
            conversation_id: held.conversation_id.clone(),
            call_id: held.call_id.clone(),
            release: statement(),
        },
        Operation::SipRelease {
            request_id: "copy-leg-member-http".into(),
            conversation_id: held.conversation_id.clone(),
            sip_leg_id: held.sip_leg_id.clone(),
            release: statement(),
        },
    ] {
        let response = reqwest::Client::new()
            .post(format!(
                "http://{}/v1/operations",
                f.server.http_address.unwrap()
            ))
            .bearer_auth(&token)
            .json(&operation)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), 403);
        let response: connect_protocol::Response = response.json().await.unwrap();
        assert_eq!(response.result.unwrap_err().code, "forbidden");
    }
    // The original is not said to be stopped: the server does not release.
    let mut running = statement();
    running.original_stopped = false;
    refused(
        room.release_call(&held.call_id, running.clone(), change("copy-call-running"))
            .await,
        NOT_LOST,
    );
    refused(
        room.release_phone_leg(&held.sip_leg_id, running, change("copy-leg-running"))
            .await,
        NOT_LOST,
    );

    // call.release
    let released = room
        .release_call(&held.call_id, statement(), change("copy-call"))
        .await
        .unwrap();
    assert_eq!(
        (
            released.id.as_str(),
            released.state.as_str(),
            released.custody
        ),
        (held.call_id.as_str(), "uncertain", None)
    );
    assert_eq!(
        room.release_call(&held.call_id, statement(), change("copy-call"))
            .await
            .unwrap(),
        released
    );
    let mut other = statement();
    other.attestation = "Another statement".into();
    refused(
        room.release_call(&held.call_id, other.clone(), change("copy-call"))
            .await,
        CONFLICT,
    );

    // sip.release
    let released = room
        .release_phone_leg(&held.sip_leg_id, statement(), change("copy-leg"))
        .await
        .unwrap();
    assert_eq!(
        (
            released.id.as_str(),
            released.state.as_str(),
            released.custody
        ),
        (held.sip_leg_id.as_str(), "uncertain", None)
    );
    assert_eq!(
        room.release_phone_leg(&held.sip_leg_id, statement(), change("copy-leg"))
            .await
            .unwrap(),
        released
    );
    refused(
        room.release_phone_leg(&held.sip_leg_id, other, change("copy-leg"))
            .await,
        CONFLICT,
    );
    // The status now shows the release.
    let call = room.call_status(&held.call_id, wait()).await.unwrap();
    let leg = room
        .phone_leg_status(&held.sip_leg_id, wait())
        .await
        .unwrap();
    assert_eq!(
        (call.custody, leg.custody),
        (Some(CallCustody::Released), Some(CallCustody::Released))
    );
    for client in [agent, reviews] {
        client.close(wait()).await.unwrap();
    }
}
