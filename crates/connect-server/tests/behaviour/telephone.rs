//! Behaviour tests for the SIP/telephone paths that the two Mac gates
//! (`transfer_replaces_the_native_device_with_a_phone_and_media_continues`,
//! `outbound_call_hung_up_by_the_phone_frees_the_line_for_a_new_call`) do not
//! cover: hangup and our-side end after a transfer, a phone that never
//! answers, cancel while ringing and after answer, DTMF edge cases,
//! revocation mid-call, restart and rejoin, and consultation while a phone
//! party is on the call.
//!
//! The phone is a loopback SIP user agent; the server is configured through
//! its public telephone configuration. No SQL, table names or fault triggers.
//! Where today's behaviour differs from the contract, the test prints a
//! `CONTRACT-OBSERVATION` line and a strict `#[ignore]`d test pins the
//! contract for the switch.
#![allow(clippy::unwrap_used)]

#[path = "choice_of_voices.rs"]
mod choice_of_voices;
#[cfg(feature = "test-support")]
#[path = "end_after_unknown.rs"]
mod end_after_unknown;
#[path = "telephone/handoff.rs"]
mod handoff;
#[path = "../support/invite_peer.rs"]
mod invite_peer;
#[path = "telephone/live_listener.rs"]
mod live_listener;
#[path = "replace_harness.rs"]
mod replace_harness;
#[path = "sip_harness.rs"]
mod sip_harness;
#[path = "telephone_after_move.rs"]
mod telephone_after_move;
#[path = "telephone_before_switch.rs"]
mod telephone_before_switch;
#[path = "telephone_beside_assistant.rs"]
mod telephone_beside_assistant;
#[path = "telephone_handoff_support.rs"]
mod telephone_handoff_support;
#[path = "telephone_membership.rs"]
mod telephone_membership;
#[path = "telephone_shared.rs"]
mod telephone_shared;
#[path = "telephone_switch_control.rs"]
mod telephone_switch_control;
use replace_harness::*;
use sip_harness::*;
use telephone_shared::*;

use connect_client::canonical::{CanonicalClient, CanonicalClientConfig, CommandScope};
use connect_protocol::events::SnapshotItem;
use connect_protocol::transitions::{HoldTreatment, TransitionCommand, TransitionIntent};
use connect_store::{InitialTelephonePolicy, Scope};
use rvoip_sip_core::prelude::{Method, StatusCode};
use rvoip_uctp::v2::{
    payloads::{OperationUpdated, Payload},
    Envelope,
};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::Instant;

// ---------------------------------------------------------------------------
// Ending an established phone call
// ---------------------------------------------------------------------------

/// The phone hangs up after a completed transfer: its connection retires,
/// the transfer stays completed, nothing redials and the server shuts down
/// cleanly with no unconfirmed telephone work.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phone_hangup_after_transfer_retires_the_phone_leg_and_shuts_down_cleanly() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let (mut transfer, phone) = transfer_to_phone(&host, &call, &route, "hangup-transfer").await;
    assert!(
        phone_hears(&mut call.remote, &route.phone).await > 30,
        "remote→phone"
    );
    assert!(
        hears_phone(&route.phone, &mut call.remote).await > 30,
        "phone→remote"
    );
    route.phone.hang_up().await;
    let after = wait_connection(
        &transfer.reader,
        &call.cid,
        &phone,
        "retired",
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(
        route.phone.final_response("BYE"),
        Some(200),
        "the server answers the BYE"
    );
    assert_eq!(
        after.map(|s| s.0),
        Some("retired".into()),
        "the phone leg retires"
    );
    let status = transfer.controller.status(&transfer.command).await.unwrap();
    assert_eq!(
        state_of(&status),
        "completed",
        "a hangup does not rewrite the transfer"
    );
    assert_eq!(route.phone.calls(), 1, "nothing redials the phone");
    assert_eq!(
        connection_state(&transfer.reader, &call.cid, OLD)
            .await
            .map(|s| s.0),
        Some("retired".into()),
        "the hangup does not revive the replaced device"
    );
    close(call).await;
    host.finish().await;
}

/// A carrier refreshes a running call (RFC 4028) with an UPDATE or with an
/// INVITE inside the call. The call must survive every form, also while the
/// database is locked by someone else, and audio must keep flowing both ways.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_carriers_refresh_never_ends_a_running_phone_call() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let (transfer, phone) = transfer_to_phone(&host, &call, &route, "refresh-transfer").await;
    assert!(phone_hears(&mut call.remote, &route.phone).await > 30);
    let lock = rusqlite::Connection::open(&host.config.database).unwrap();
    let mut faults = Vec::new();
    for held in [false, true] {
        for kind in [
            Refresh::Update,
            Refresh::SameMedia,
            Refresh::Offerless,
            Refresh::MovedContact,
        ] {
            if held {
                lock.busy_timeout(Duration::from_secs(5)).unwrap();
                lock.execute_batch("BEGIN IMMEDIATE").unwrap();
            }
            let status = route.phone.refresh(kind).await;
            tokio::time::sleep(Duration::from_millis(500)).await;
            if held {
                lock.execute_batch("ROLLBACK").unwrap();
            }
            let to_phone = phone_hears(&mut call.remote, &route.phone).await;
            let from_phone = hears_phone(&route.phone, &mut call.remote).await;
            let hung_up = route.phone.received(Method::Bye);
            let state = connection_state(&transfer.reader, &call.cid, &phone)
                .await
                .map(|s| s.0);
            observe(
                "carrier-refresh",
                format!("{kind:?} held={held} status={status:?} to_phone={to_phone} from_phone={from_phone} bye={hung_up} state={state:?}"),
            );
            // A Contact outside the route is declined, and the call goes on.
            let expected = if matches!(kind, Refresh::MovedContact) {
                403
            } else {
                200
            };
            if status != Some(expected)
                || to_phone <= 30
                || from_phone <= 30
                || hung_up
                || state.as_deref() != Some("ready")
            {
                faults.push(format!("{kind:?} held={held}"));
            }
        }
    }
    observe(
        "carrier-refresh-ports",
        format!("{:?}", route.phone.refresh_ports.lock().unwrap()),
    );
    assert!(
        faults.is_empty(),
        "a refresh disturbed the call: {faults:?}"
    );
    assert_eq!(
        route.phone.invites.lock().unwrap().len(),
        1,
        "one INVITE from us"
    );
    close(call).await;
    host.finish().await;
}

/// The carrier answers with a session time and asks us to refresh, although we
/// never offered session timers. Watches the call over one refresh.
async fn carrier_wants_refreshes(carrier: Carrier, held: bool) {
    const SESSION: u32 = 40;
    let carrier = Carrier {
        session_expires: Some(SESSION),
        ..carrier
    };
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::behind(true, carrier).await).await;
    let mut call = establish_call(&host).await;
    let (transfer, phone) = transfer_to_phone(&host, &call, &route, "timer-transfer").await;
    assert!(phone_hears(&mut call.remote, &route.phone).await > 30);
    assert!(!route.phone.received(Method::Bye));
    let lock = rusqlite::Connection::open(&host.config.database).unwrap();
    // Longer than one session time: the call lives only by its refreshes.
    let until = Instant::now() + Duration::from_secs(u64::from(SESSION) + 10);
    if held {
        // Give the call its last writes, then keep the lock over the refreshes.
        lock.busy_timeout(Duration::from_secs(5)).unwrap();
        lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    }
    while Instant::now() < until && !route.phone.received(Method::Bye) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if held {
        lock.execute_batch("ROLLBACK").unwrap();
    }
    let hung_up = route.phone.received(Method::Bye);
    let refreshed = route.phone.refreshed.lock().unwrap().clone();
    let audio = phone_hears(&mut call.remote, &route.phone).await;
    let state = connection_state(&transfer.reader, &call.cid, &phone)
        .await
        .map(|s| s.0);
    observe(
        "refresh-by-us",
        format!("update={} reinvite={} contact={:?} held={held}: refreshed={refreshed:?} bye={hung_up} to_phone={audio} state={state:?}", carrier.update, carrier.reinvite, carrier.contact_at),
    );
    assert!(
        refreshed
            .iter()
            .any(|(method, _)| *method == Method::Update),
        "the refresh was due"
    );
    assert!(!hung_up, "our side hung up a healthy call");
    assert!(audio > 30, "the call is still heard");
    assert_eq!(state.as_deref(), Some("ready"));
    close(call).await;
    host.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn our_refresh_by_update_keeps_the_call() {
    carrier_wants_refreshes(Carrier::default(), false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn our_refresh_by_invite_keeps_the_call() {
    carrier_wants_refreshes(
        Carrier {
            update: 405,
            ..Carrier::default()
        },
        false,
    )
    .await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn our_refresh_survives_a_carrier_that_is_busy_for_a_moment() {
    for reinvite in [491, 503] {
        carrier_wants_refreshes(
            Carrier {
                update: 405,
                reinvite,
                refusals: 1,
                ..Carrier::default()
            },
            false,
        )
        .await;
    }
}
/// A phone on hold stays on hold when we refresh with an INVITE.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn our_refresh_by_invite_keeps_a_held_phone_on_hold() {
    let carrier = Carrier {
        session_expires: Some(40),
        update: 405,
        ..Carrier::default()
    };
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::behind(true, carrier).await).await;
    let call = establish_call(&host).await;
    transfer_to_phone(&host, &call, &route, "hold-transfer").await;
    assert_eq!(route.phone.refresh(Refresh::Hold).await, Some(200));
    let until = Instant::now() + Duration::from_secs(30);
    while Instant::now() < until && route.phone.offered.lock().unwrap().len() < 2 {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let offered = route.phone.offered.lock().unwrap().clone();
    observe("refresh-on-hold", format!("{offered:?}"));
    assert_eq!(offered.len(), 2, "one dial and one refresh");
    assert!(
        matches!(offered[1].as_str(), "recvonly" | "inactive"),
        "the refresh took the phone off hold: {offered:?}"
    );
    assert!(!route.phone.received(Method::Bye));
    close(call).await;
    host.finish().await;
}
/// The carrier no longer knows the call: that alone ends it at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn our_refresh_ends_a_call_the_carrier_no_longer_knows() {
    let carrier = Carrier {
        session_expires: Some(40),
        update: 481,
        reinvite: 481,
        ..Carrier::default()
    };
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::behind(true, carrier).await).await;
    let call = establish_call(&host).await;
    let (transfer, phone) = transfer_to_phone(&host, &call, &route, "gone-transfer").await;
    // Refresh after at most 20 s, well before the session time ends (26 s).
    let after = wait_connection(
        &transfer.reader,
        &call.cid,
        &phone,
        "retired",
        Duration::from_secs(22),
    )
    .await;
    observe(
        "refresh-gone",
        format!("{:?} {after:?}", route.phone.refreshed.lock().unwrap()),
    );
    assert_eq!(after.map(|s| s.0), Some("retired".into()));
    close(call).await;
    host.finish().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn our_refresh_survives_a_locked_database() {
    carrier_wants_refreshes(
        Carrier {
            update: 405,
            ..Carrier::default()
        },
        true,
    )
    .await;
}

/// The carrier refreshes the call itself, in time, for longer than one session
/// time. The call must stay.
async fn carrier_refreshes_in_time(kind: Refresh) {
    const SESSION: u32 = 30;
    let carrier = Carrier {
        session_expires: Some(SESSION),
        refreshes_itself: true,
        ..Carrier::default()
    };
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::behind(true, carrier).await).await;
    let mut call = establish_call(&host).await;
    let (_transfer, _) = transfer_to_phone(&host, &call, &route, "timer-transfer").await;
    let started = Instant::now();
    let mut ended = None;
    let mut statuses = Vec::new();
    for _ in 0..5 {
        statuses.push(route.phone.refresh(kind).await);
        let next = Instant::now() + Duration::from_secs(u64::from(SESSION) / 3);
        while Instant::now() < next && ended.is_none() {
            if route.phone.received(Method::Bye) {
                ended = Some(started.elapsed());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        if ended.is_some() {
            break;
        }
    }
    let audio = phone_hears(&mut call.remote, &route.phone).await;
    observe(
        "carrier-refreshes-itself",
        format!("{kind:?}: statuses={statuses:?} ended={ended:?} to_phone={audio}"),
    );
    assert!(ended.is_none(), "our side hung up a healthy call");
    assert!(audio > 30, "the call is still heard");
    close(call).await;
    host.finish().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_carriers_own_refresh_by_update_keeps_the_call() {
    carrier_refreshes_in_time(Refresh::Update).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_carriers_own_refresh_by_invite_keeps_the_call() {
    carrier_refreshes_in_time(Refresh::SameMedia).await;
}

/// Whoever answers our call chooses the Contact. At an address outside the
/// route nothing of ours may arrive, and the line must not stay open.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_that_names_a_strange_address_gets_nothing_there() {
    a_strange_answer_ends_the_call(Carrier {
        contact_at: Some("127.0.0.2"),
        ..Carrier::default()
    })
    .await;
}

/// The same holds for the machine that is to receive our audio.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_that_names_another_machine_for_audio_gets_none_there() {
    a_strange_answer_ends_the_call(Carrier {
        audio_at: Some("127.0.0.2"),
        ..Carrier::default()
    })
    .await;
}

async fn a_strange_answer_ends_the_call(carrier: Carrier) {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::behind(true, carrier).await).await;
    let mut call = establish_call(&host).await;
    let mut transfer = start_transfer(&host, &call, &route, "strange-address").await;
    route.phone.wait_for_call(Duration::from_secs(10)).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let current = poll_status(&mut transfer.controller, &transfer.command).await;
    if !terminal(&state_of(&current)) {
        cancel(
            &mut transfer.controller,
            &transfer.command,
            "strange-address-cancel",
        )
        .await;
    }
    let done = settle(&mut transfer.controller, &transfer.command).await;
    let hung_up = route
        .phone
        .wait_for(Method::Bye, Duration::from_secs(5))
        .await;
    let strayed = route.phone.strayed.lock().unwrap().clone();
    let all = route.phone.methods.lock().unwrap().clone();
    let audio = route.phone.media.try_recv_from(&mut [0; 2048]).is_ok();
    observe(
        "strange-address",
        format!(
            "contact={:?} audio_at={:?} state={} requests={all:?} strayed={strayed:?} audio={audio}",
            carrier.contact_at,
            carrier.audio_at,
            state_of(&done)
        ),
    );
    natives_still_talk(&mut call, "after a strange address").await;
    close(call).await;
    host.finish().await;
    assert!(strayed.is_empty(), "sent to a strange address: {strayed:?}");
    assert!(!audio, "audio went to a machine outside the route");
    assert!(all.contains(&Method::Ack) && hung_up, "the line stays open");
    assert_ne!(state_of(&done), "completed");
}

/// A carrier with several machines works once the route lists its networks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listed_network_carries_every_request_and_the_audio() {
    let carrier = Carrier {
        contact_at: Some("127.0.0.2"),
        audio_at: Some("127.0.0.2"),
        networks: &["127.0.0.2/32"],
        ..Carrier::default()
    };
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::behind(true, carrier).await).await;
    let mut call = establish_call(&host).await;
    transfer_to_phone(&host, &call, &route, "listed-network").await;
    let packets = phone_hears(&mut call.remote, &route.phone).await;
    close(call).await;
    host.finish().await;
    let strayed = route.phone.strayed.lock().unwrap().clone();
    observe(
        "listed-network",
        format!("packets={packets} there={strayed:?}"),
    );
    assert!(packets > 0, "the phone hears nothing");
    for method in [Method::Ack, Method::Bye] {
        assert!(strayed.contains(&method), "{method} at the listed address");
    }
}

/// A carrier may name another port or machine that belongs to the route.
/// Every later request goes there, and the call keeps running.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_request_follows_the_contact_inside_the_route() {
    for update in [200, 405] {
        let carrier = Carrier {
            session_expires: Some(40),
            update,
            contact_at: Some("127.0.0.1"),
            ..Carrier::default()
        };
        let mut host = Host::start("EdDSA").await;
        let route = configure_phone(&mut host, Phone::behind(true, carrier).await).await;
        let call = establish_call(&host).await;
        transfer_to_phone(&host, &call, &route, "other-port").await;
        tokio::time::sleep(Duration::from_secs(50)).await;
        close(call).await;
        host.finish().await;
        let strayed = route.phone.strayed.lock().unwrap().clone();
        let all = route.phone.methods.lock().unwrap().clone();
        observe(
            "contact-inside-the-route",
            format!("update={update} requests={all:?} followed={strayed:?}"),
        );
        // Only the INVITE of the call itself goes to the dialled address.
        assert_eq!(all[0], Method::Invite);
        assert_eq!(all[1..], strayed[..], "update={update}");
        let refresh = if update == 200 {
            Method::Update
        } else {
            Method::Invite
        };
        for method in [Method::Ack, refresh, Method::Bye] {
            assert!(strayed.contains(&method), "{method} at the new address");
        }
    }
}

/// Our side tries to end the phone connection over HTTP and over a signed
/// native client. Today there is no public command for it: HTTP
/// `connection.end` answers 501 / unsupported-command and a native client may
/// only end its own connection (403). Either outcome is held to its own
/// rule: if every attempt was refused, the phone call must be undisturbed
/// (no BYE, leg ready, audio both ways); if an attempt was accepted, the
/// phone must get BYE, the leg must retire and the remote must stay. The
/// strict test below pins that the HTTP end is accepted after the switch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn our_side_end_of_the_phone_connection_is_refused_untouched_or_hangs_up_cleanly() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let (mut transfer, phone) = transfer_to_phone(&host, &call, &route, "end-transfer").await;
    let scope = end_scope(&transfer, &call, &phone, "end-phone").await;
    let http = transfer
        .controller
        .http
        .request_value(
            "connection.end",
            json!({"reason_code":1000,"reason":"finished"}),
            scope.clone(),
        )
        .await;
    match &http {
        Ok(reply) => {
            for frame in &reply.frames {
                observe(
                    "end-over-http",
                    format!(
                        "kind={} payload={}",
                        frame.kind(),
                        frame.original()["payload"]
                    ),
                );
            }
        }
        Err(error) => observe("end-over-http", format!("{error:?}")),
    }
    let status = transfer
        .controller
        .http
        .operation_get("end-phone", scope.clone())
        .await;
    observe(
        "end-over-http-status",
        format!(
            "{:?}",
            status.as_ref().map(|s| serde_json::to_value(s).unwrap())
        ),
    );
    let (ender_config, _) =
        host.device(&host.owner.identity_id, "phone-ender", &["connection.end"]);
    let mut ender = CanonicalClient::open(ender_config).await.unwrap();
    ender
        .send_value(
            "connection.end",
            json!({"reason_code":1000,"reason":"finished"}),
            CommandScope {
                operation_id: Some("end-phone-native".into()),
                ..scope
            },
        )
        .await
        .unwrap();
    let frame = receive_control(&mut ender).await.unwrap();
    observe(
        "end-over-native",
        format!(
            "kind={} payload={}",
            frame.kind(),
            frame.original()["payload"]
        ),
    );
    let http_refused = match &http {
        Err(_) => true,
        Ok(reply) => reply.frames.iter().any(|f| f.kind() == "error"),
    } || status.is_err();
    let native_refused = frame.kind() == "error";
    observe(
        "end-outcome",
        format!("http_refused={http_refused} native_refused={native_refused}"),
    );
    if http_refused && native_refused {
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            !route.phone.received(Method::Bye),
            "a refused end must not hang up the phone"
        );
        assert_eq!(
            connection_state(&transfer.reader, &call.cid, &phone)
                .await
                .map(|s| s.0),
            Some("ready".into()),
            "a refused end leaves the phone leg ready"
        );
        assert!(
            phone_hears(&mut call.remote, &route.phone).await > 30,
            "remote→phone"
        );
        assert!(
            hears_phone(&route.phone, &mut call.remote).await > 30,
            "phone→remote"
        );
    } else {
        assert!(
            route
                .phone
                .wait_for(Method::Bye, Duration::from_secs(5))
                .await,
            "an accepted end must hang up the phone with BYE"
        );
        assert_eq!(
            wait_connection(
                &transfer.reader,
                &call.cid,
                &phone,
                "retired",
                Duration::from_secs(5)
            )
            .await
            .map(|s| s.0),
            Some("retired".into()),
            "an accepted end retires the phone leg"
        );
        assert_eq!(
            connection_state(&transfer.reader, &call.cid, REMOTE)
                .await
                .map(|s| s.0),
            Some("ready".into()),
            "ending the phone leg leaves the remote party in the call"
        );
    }
    let _ = ender.shutdown().await;
    close(call).await;
    host.finish().await;
}

async fn end_scope(transfer: &Transfer, call: &Call, phone: &str, id: &str) -> CommandScope {
    CommandScope {
        conversation_id: Some(call.cid.clone()),
        session_id: Some(SESSION.into()),
        connection_id: Some(phone.into()),
        operation_id: Some(id.into()),
        expected_revision: Some(topology_revision(&transfer.reader, &call.cid).await),
    }
}

/// Contract: an authorized application ends the phone leg; the end
/// completes, the phone gets BYE, the leg retires, the remote party stays,
/// a replay returns the same record without a second BYE, and the server
/// shuts down cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "contract: our side can end a phone connection; today no public command does (HTTP unsupported, native 403)"]
async fn strict_our_side_ends_the_phone_connection_and_the_phone_gets_bye() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let call = establish_call(&host).await;
    let (mut transfer, phone) =
        transfer_to_phone(&host, &call, &route, "strict-end-transfer").await;
    let scope = end_scope(&transfer, &call, &phone, "strict-end-phone").await;
    let input = json!({"reason_code":1000,"reason":"finished"});
    transfer
        .controller
        .http
        .request_value("connection.end", input.clone(), scope.clone())
        .await
        .unwrap()
        .ack()
        .unwrap();
    let until = Instant::now() + Duration::from_secs(10);
    let ended = loop {
        let current = transfer
            .controller
            .http
            .operation_get("strict-end-phone", scope.clone())
            .await
            .unwrap();
        if terminal(&state_of(&current)) {
            break current;
        }
        assert!(
            Instant::now() < until,
            "connection.end stayed {}",
            state_of(&current)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(state_of(&ended), "completed");
    assert!(
        route
            .phone
            .wait_for(Method::Bye, Duration::from_secs(5))
            .await,
        "BYE to the phone"
    );
    assert_eq!(
        wait_connection(
            &transfer.reader,
            &call.cid,
            &phone,
            "retired",
            Duration::from_secs(5)
        )
        .await
        .map(|s| s.0),
        Some("retired".into())
    );
    assert_eq!(
        connection_state(&transfer.reader, &call.cid, REMOTE)
            .await
            .map(|s| s.0),
        Some("ready".into())
    );
    let byes = route
        .phone
        .methods
        .lock()
        .unwrap()
        .iter()
        .filter(|m| **m == Method::Bye)
        .count();
    let _ = transfer
        .controller
        .http
        .request_value("connection.end", input, scope.clone())
        .await;
    let again = transfer
        .controller
        .http
        .operation_get("strict-end-phone", scope)
        .await
        .unwrap();
    assert_eq!(again.record_id, ended.record_id);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        byes,
        route
            .phone
            .methods
            .lock()
            .unwrap()
            .iter()
            .filter(|m| **m == Method::Bye)
            .count()
    );
    close(call).await;
    host.finish().await;
}

// ---------------------------------------------------------------------------
// Transfers that do not complete
// ---------------------------------------------------------------------------

/// The phone rings. CANCEL receives 200 but the INVITE receives no final
/// response. There can be no ACK or proof of absence. The transfer
/// is not completed, the ringing call is cancelled, the original two devices
/// keep talking throughout and a same-ID retry does not dial again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transfer_to_a_phone_that_never_answers_does_not_complete_and_the_call_continues() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::without_invite_final().await).await;
    let mut call = establish_call(&host).await;
    let started = Instant::now();
    let mut transfer = start_transfer(&host, &call, &route, "no-answer").await;
    route.phone.wait_for_call(Duration::from_secs(10)).await;
    natives_still_talk(&mut call, "while the phone rings").await;
    let done = wait_terminal(&mut transfer.controller, &transfer.command).await;
    let elapsed = started.elapsed();
    observe(
        "no-answer",
        format!(
            "state={} after={:?} payload={}",
            state_of(&done),
            elapsed,
            serde_json::to_value(&done).unwrap()
        ),
    );
    assert_eq!(state_of(&done), "unknown");
    assert!(done.result.is_none() || done.result.as_ref().unwrap()["connection_id"].is_null());
    assert!(
        route
            .phone
            .wait_for(Method::Cancel, Duration::from_secs(5))
            .await,
        "the ringing call must be cancelled"
    );
    assert_eq!(
        connection_state(&transfer.reader, &call.cid, OLD)
            .await
            .map(|s| s.0),
        Some("ready".into()),
        "the native device keeps the call"
    );
    natives_still_talk(&mut call, "after the unanswered transfer").await;
    let invites = route.phone.count(Method::Invite);
    let replay = transfer
        .controller
        .http
        .transition(transfer.command.clone())
        .await
        .unwrap();
    assert_eq!(
        replay.record_id, done.record_id,
        "same-ID retry returns the original"
    );
    drain(&mut call.remote).await;
    drain(&mut call.old).await;
    natives_still_talk(&mut call, "after the unanswered retry").await;
    assert_eq!(route.phone.count(Method::Invite), invites);
    assert_eq!(route.phone.count(Method::Ack), 0);
    assert_eq!(state_of(&replay), "unknown");
    assert_eq!(replay.revision, done.revision);
    assert_eq!(
        route.phone.calls(),
        1,
        "a same-ID retry must not dial again"
    );
    close(call).await;
    host.finish().await;
}

/// The telephone hears the call through its own route account. Without
/// `stream.subscribe` on that account no one is dialled; the same account
/// with it is dialled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_phone_account_without_listen_permission_is_never_dialled() {
    for may_listen in [false, true] {
        let mut host = Host::start("EdDSA").await;
        let mut account = connect_store::Scope::collaboration(vec!["*".into()]);
        account.operations.push("admin".into());
        if may_listen {
            account.operations.push("stream.subscribe".into());
        }
        let route = configure_phone_as(&mut host, Phone::new(false).await, account).await;
        let mut call = establish_call(&host).await;
        let (reader, _) = host.device(&host.owner.identity_id, "deaf-phone-reader", &[]);
        let revision = topology_revision(&reader, &call.cid).await;
        let command = replace_command("deaf-phone", &call.cid, revision, &route.endpoint);
        let mut controller = Controller::open(&host, REPLACE_OPS).await;
        let submitted = controller.http.transition(command.clone()).await;
        if may_listen {
            submitted.unwrap();
            route.phone.wait_for_call(Duration::from_secs(10)).await;
            cancel(&mut controller, &command, "deaf-phone-cancel").await;
            settle(&mut controller, &command).await;
        } else {
            let Err(connect_client::ClientError::Application(problem)) = submitted else {
                panic!(
                    "a phone that may not listen must be refused, got {:?}",
                    submitted.map(|r| state_of(&r))
                );
            };
            assert_eq!(problem.code, "forbidden", "{problem:?}");
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(route.phone.calls(), 0, "nobody may be dialled");
        }
        natives_still_talk(&mut call, "after the refused or cancelled move").await;
        close(call).await;
        host.finish().await;
    }
}

/// This phone returns 487 to the INVITE and sees the transaction ACK.
/// Only confirmed teardown permits failed/expired. The lost-final case
/// above must stay unknown even when the phone acknowledges CANCEL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_unanswered_transfer_fails_expired_and_status_reads_never_fail() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(false).await).await;
    let mut call = establish_call(&host).await;
    let mut transfer = start_transfer(&host, &call, &route, "strict-no-answer").await;
    route.phone.wait_for_call(Duration::from_secs(10)).await;
    let ringing = transfer.controller.status(&transfer.command).await.unwrap();
    assert!(!terminal(&state_of(&ringing)));
    natives_still_talk(&mut call, "during unanswered dial").await;
    let done = wait_terminal(&mut transfer.controller, &transfer.command).await;
    assert_eq!(ringing.record_id, done.record_id);
    assert!(done.revision >= ringing.revision);
    assert_eq!(state_of(&done), "failed");
    assert_eq!(done.problem.as_ref().unwrap()["code"], "expired");
    assert!(
        route
            .phone
            .wait_for(Method::Cancel, Duration::from_secs(5))
            .await
    );
    assert!(
        route
            .phone
            .wait_for(Method::Ack, Duration::from_secs(5))
            .await
    );
    let invites = route.phone.count(Method::Invite);
    let replay = transfer
        .controller
        .http
        .transition(transfer.command.clone())
        .await
        .unwrap();
    assert_eq!(replay.record_id, done.record_id);
    assert_eq!(replay.revision, done.revision);
    assert_eq!(replay.result, done.result);
    assert_eq!(state_of(&replay), "failed");
    assert_eq!(replay.problem, done.problem);
    drain(&mut call.remote).await;
    drain(&mut call.old).await;
    natives_still_talk(&mut call, "after no-answer replay").await;
    assert_eq!(route.phone.count(Method::Invite), invites);
    assert_eq!(route.phone.calls(), 1);
    close(call).await;
    host.finish().await;
}

/// The controller cancels while the phone rings: the phone receives CANCEL,
/// the transfer does not complete and the original call is untouched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transfer_cancelled_while_ringing_cancels_the_phone_call_and_the_call_continues() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(false).await).await;
    let mut call = establish_call(&host).await;
    let mut transfer = start_transfer(&host, &call, &route, "cancel-ringing").await;
    route.phone.wait_for_call(Duration::from_secs(10)).await;
    cancel(
        &mut transfer.controller,
        &transfer.command,
        "cancel-ringing-cancel",
    )
    .await;
    let done = settle(&mut transfer.controller, &transfer.command).await;
    observe("cancel-while-ringing", format!("state={}", state_of(&done)));
    assert_ne!(state_of(&done), "completed");
    assert!(
        route
            .phone
            .wait_for(Method::Cancel, Duration::from_secs(5))
            .await,
        "the ringing phone must receive CANCEL"
    );
    assert_eq!(route.phone.calls(), 1);
    natives_still_talk(&mut call, "after cancel while ringing").await;
    close(call).await;
    host.finish().await;
}

/// The phone answers but the controller cancels before the digits: the
/// answered phone call is hung up with BYE and the original call continues.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transfer_cancelled_after_answer_before_confirmation_hangs_up_the_phone() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let mut transfer = start_transfer(&host, &call, &route, "cancel-answered").await;
    route.phone.wait_for_call(Duration::from_secs(10)).await;
    assert!(
        route
            .phone
            .wait_for(Method::Ack, Duration::from_secs(5))
            .await,
        "answer acknowledged"
    );
    let before = talk(
        &route.phone,
        &mut transfer.controller,
        &transfer.command,
        &[],
        Duration::from_millis(800),
    )
    .await;
    assert!(
        !terminal(&state_of(&before)),
        "answer alone must not settle the transfer"
    );
    cancel(
        &mut transfer.controller,
        &transfer.command,
        "cancel-answered-cancel",
    )
    .await;
    let done = settle(&mut transfer.controller, &transfer.command).await;
    observe("cancel-after-answer", format!("state={}", state_of(&done)));
    assert_ne!(state_of(&done), "completed");
    assert!(
        route
            .phone
            .wait_for(Method::Bye, Duration::from_secs(5))
            .await,
        "the answered phone must be hung up"
    );
    natives_still_talk(&mut call, "after cancel after answer").await;
    close(call).await;
    host.finish().await;
}

/// An INVITE answer and receipt of BYE are identical in both cases. Only
/// the BYE response proves teardown to the server. Keep the incumbent live
/// through both outcomes and never send a second dial on replay.
async fn cancel_answered_phone(phone: Phone, expected: &str) {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, phone).await;
    let mut call = establish_call(&host).await;
    let mut transfer = start_transfer(&host, &call, &route, "answered-before-digits").await;
    route.phone.wait_for_call(Duration::from_secs(10)).await;
    assert!(
        route
            .phone
            .wait_for(Method::Ack, Duration::from_secs(5))
            .await
    );
    route.phone.wait_for_private_audio().await;
    let before = transfer.controller.status(&transfer.command).await.unwrap();
    assert_eq!(state_of(&before), "preparing");
    assert!(before.record_id.is_some());
    let dial = route.phone.invites.lock().unwrap()[0].clone();
    let invites = route.phone.count(Method::Invite);
    cancel(
        &mut transfer.controller,
        &transfer.command,
        "cancel-before-digits",
    )
    .await;
    assert!(
        route
            .phone
            .wait_for(Method::Bye, Duration::from_secs(5))
            .await
    );
    let done = wait_terminal(&mut transfer.controller, &transfer.command).await;
    assert_eq!(done.record_id, before.record_id);
    assert!(done.revision >= before.revision);
    assert_eq!(state_of(&done), expected);
    let replay = transfer
        .controller
        .http
        .transition(transfer.command.clone())
        .await
        .unwrap();
    assert_eq!(replay.record_id, done.record_id);
    assert_eq!(replay.revision, done.revision);
    assert_eq!(state_of(&replay), expected);
    assert_eq!(replay.problem, done.problem);
    assert_eq!(replay.result, done.result);
    drain(&mut call.remote).await;
    drain(&mut call.old).await;
    natives_still_talk(&mut call, "after answered cancellation and replay").await;
    assert_eq!(route.phone.count(Method::Invite), invites);
    assert_eq!(route.phone.calls(), 1);
    assert_eq!(route.phone.count(Method::Cancel), 0);
    assert!(route
        .phone
        .bye_calls
        .lock()
        .unwrap()
        .iter()
        .all(|id| id == &dial));
    close(call).await;
    host.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_cancel_after_answer_with_confirmed_bye_finishes_cancelled() {
    cancel_answered_phone(Phone::new(true).await, "cancelled").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_cancel_after_answer_with_lost_bye_final_stays_unknown() {
    cancel_answered_phone(Phone::without_bye_final().await, "unknown").await;
}

// ---------------------------------------------------------------------------
// DTMF confirmation
// ---------------------------------------------------------------------------

/// Wrong digits do not confirm the transfer; the right digits afterwards
/// still do. Digits keyed after completion change nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wrong_confirmation_digits_do_not_complete_the_transfer_but_the_right_ones_do() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let mut transfer = start_transfer(&host, &call, &route, "wrong-digits").await;
    route.phone.wait_for_call(Duration::from_secs(10)).await;
    let wrong = talk(
        &route.phone,
        &mut transfer.controller,
        &transfer.command,
        &["9", "9", "#"],
        Duration::from_secs(3),
    )
    .await;
    assert_eq!(
        state_of(&wrong),
        "preparing",
        "wrong digits must not settle the transfer"
    );
    assert_eq!(
        connection_state(&transfer.reader, &call.cid, OLD)
            .await
            .map(|s| s.0),
        Some("ready".into())
    );
    let right = talk(
        &route.phone,
        &mut transfer.controller,
        &transfer.command,
        &CONFIRMATION,
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(
        state_of(&right),
        "completed",
        "the right digits still confirm"
    );
    let phone = right.result.as_ref().unwrap()["connection_id"]
        .as_str()
        .unwrap()
        .to_owned();
    for digit in CONFIRMATION {
        route.phone.digit(digit).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let after = transfer.controller.status(&transfer.command).await.unwrap();
    assert_eq!(state_of(&after), "completed");
    assert_eq!(
        after.result, right.result,
        "late digits do not rewrite the result"
    );
    assert_eq!(
        connection_state(&transfer.reader, &call.cid, &phone)
            .await
            .map(|s| s.0),
        Some("ready".into())
    );
    assert!(phone_hears(&mut call.remote, &route.phone).await > 30);
    close(call).await;
    host.finish().await;
}

/// The phone answers and talks but never keys the digits: after the route
/// timeout the transfer is not completed, the phone is hung up and the
/// native device keeps the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn answered_phone_that_never_confirms_times_out_and_the_call_continues() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let started = Instant::now();
    let mut transfer = start_transfer(&host, &call, &route, "no-digits").await;
    route.phone.wait_for_call(Duration::from_secs(10)).await;
    let done = talk(
        &route.phone,
        &mut transfer.controller,
        &transfer.command,
        &[],
        Duration::from_secs(25),
    )
    .await;
    observe(
        "no-digits",
        format!(
            "state={} after={:?} payload={}",
            state_of(&done),
            started.elapsed(),
            serde_json::to_value(&done).unwrap()
        ),
    );
    assert!(
        terminal(&state_of(&done)),
        "an unconfirmed transfer must time out"
    );
    assert_ne!(state_of(&done), "completed");
    assert!(
        route
            .phone
            .wait_for(Method::Bye, Duration::from_secs(5))
            .await,
        "the unconfirmed phone call must be hung up"
    );
    assert_eq!(
        connection_state(&transfer.reader, &call.cid, OLD)
            .await
            .map(|s| s.0),
        Some("ready".into())
    );
    natives_still_talk(&mut call, "after the unconfirmed transfer").await;
    close(call).await;
    host.finish().await;
}

// ---------------------------------------------------------------------------
// Revocation
// ---------------------------------------------------------------------------

/// The telephone route's credential is revoked while the phone rings: the
/// transfer never completes, the phone call is cancelled and the original
/// call continues.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn route_credential_revoked_while_ringing_never_completes_and_the_call_continues() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(false).await).await;
    let mut call = establish_call(&host).await;
    let mut transfer = start_transfer(&host, &call, &route, "revoke-ringing").await;
    route.phone.wait_for_call(Duration::from_secs(10)).await;
    let revoked = Instant::now();
    host.revoke(&route.route_token).await;
    let done = settle(&mut transfer.controller, &transfer.command).await;
    let ended = revoked.elapsed();
    observe(
        "route-revoked-while-ringing",
        format!(
            "state={} after_revoke={ended:?} cancel_sent={}",
            state_of(&done),
            route.phone.received(Method::Cancel)
        ),
    );
    assert_ne!(state_of(&done), "completed");
    // An unanswered phone ends the transfer too, about ten seconds later.
    assert!(
        ended < Duration::from_secs(5),
        "the transfer went on for {ended:?} after the route was revoked"
    );
    assert!(
        route
            .phone
            .wait_for(Method::Cancel, Duration::from_secs(5))
            .await,
        "the ringing phone must be cancelled"
    );
    natives_still_talk(&mut call, "after the route was revoked").await;
    close(call).await;
    host.finish().await;
}

/// The phone endpoint itself is revoked during the transfer, while the phone
/// rings and after it was answered. The transfer never completes, our side of
/// the phone call ends and the original call continues.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phone_endpoint_revoked_during_the_transfer_ends_the_phone_call_and_the_call_continues() {
    use connect_protocol::provisioning::ProvisioningCommand;
    for answers in [false, true] {
        let case = if answers { "answered" } else { "ringing" };
        let mut host = Host::start("EdDSA").await;
        let route = configure_phone(&mut host, Phone::new(answers).await).await;
        let mut call = establish_call(&host).await;
        let id = format!("revoke-endpoint-{case}");
        let mut transfer = start_transfer(&host, &call, &route, &id).await;
        route.phone.wait_for_call(Duration::from_secs(10)).await;
        if answers {
            assert!(
                route
                    .phone
                    .wait_for(Method::Ack, Duration::from_secs(5))
                    .await,
                "answer acknowledged"
            );
        }
        let (store, admin) = (host.server().store.clone(), host.admin.clone());
        let command = ProvisioningCommand::RevokeEndpoint {
            operation_id: "behaviour-telephone-revoked".into(),
            endpoint_id: route.endpoint.clone(),
            // Verification was its first revision.
            expected_revision: 1,
        };
        tokio::task::spawn_blocking(move || {
            let admin = store.authenticate(&admin).unwrap();
            store
                .execute_provisioning(&admin.credential_id, command)
                .unwrap();
        })
        .await
        .unwrap();
        let done = if answers {
            // The right digits cannot confirm a withdrawn phone.
            answer_and_confirm(&route.phone, &mut transfer.controller, &transfer.command).await
        } else {
            settle(&mut transfer.controller, &transfer.command).await
        };
        observe(&id, state_of(&done));
        assert_ne!(state_of(&done), "completed", "{case}");
        assert!(done.result.is_none(), "{case}");
        let ended = if answers { Method::Bye } else { Method::Cancel };
        assert!(
            route.phone.wait_for(ended, Duration::from_secs(5)).await,
            "the {case} phone must be released"
        );
        natives_still_talk(&mut call, "after the phone endpoint was revoked").await;
        close(call).await;
        host.finish().await;
    }
}

/// The controller's credential is revoked after the transfer completed: the
/// established phone call is not disturbed and the result stands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controller_revoked_after_transfer_does_not_disturb_the_phone_call() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let (transfer, phone) = transfer_to_phone(&host, &call, &route, "revoke-controller").await;
    host.revoke(&transfer.controller.token).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !route.phone.received(Method::Bye),
        "revoking the controller must not hang up"
    );
    assert!(
        phone_hears(&mut call.remote, &route.phone).await > 30,
        "remote→phone"
    );
    assert!(
        hears_phone(&route.phone, &mut call.remote).await > 30,
        "phone→remote"
    );
    assert_eq!(
        connection_state(&transfer.reader, &call.cid, &phone)
            .await
            .map(|s| s.0),
        Some("ready".into())
    );
    let mut fresh = Controller::open(&host, REPLACE_OPS).await;
    assert_eq!(
        state_of(&fresh.status(&transfer.command).await.unwrap()),
        "completed"
    );
    close(call).await;
    host.finish().await;
}

/// The telephone route's credential is revoked while the phone call is
/// live: its authority ended, so the phone leg is hung up (BYE) and retires,
/// media to the phone stops and the remote party stays in the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn route_credential_revoked_mid_call_hangs_up_the_phone_and_keeps_the_remote() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let (transfer, phone) = transfer_to_phone(&host, &call, &route, "revoke-route-live").await;
    let revoked = Instant::now();
    host.revoke(&route.route_token).await;
    assert!(
        route
            .phone
            .wait_for(Method::Bye, Duration::from_secs(5))
            .await,
        "revoked route must hang up the phone"
    );
    observe(
        "route-revoked-mid-call",
        format!("bye_after={:?}", revoked.elapsed()),
    );
    assert_eq!(
        wait_connection(
            &transfer.reader,
            &call.cid,
            &phone,
            "retired",
            Duration::from_secs(5)
        )
        .await
        .map(|s| s.0),
        Some("retired".into())
    );
    assert_eq!(
        phone_hears(&mut call.remote, &route.phone).await,
        0,
        "no media after revocation"
    );
    assert_eq!(
        connection_state(&transfer.reader, &call.cid, REMOTE)
            .await
            .map(|s| s.0),
        Some("ready".into()),
        "the remote party stays in the call"
    );
    let mut fresh = Controller::open(&host, REPLACE_OPS).await;
    assert_eq!(
        state_of(&fresh.status(&transfer.command).await.unwrap()),
        "completed"
    );
    close(call).await;
    host.finish().await;
}

/// Contract: a cancel that reaches a ringing phone (CANCEL, 487) is a known
/// outcome: the transfer finishes `cancelled`, not `unknown`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_cancel_while_ringing_finishes_cancelled() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(false).await).await;
    let mut call = establish_call(&host).await;
    let mut transfer = start_transfer(&host, &call, &route, "strict-cancel-ringing").await;
    route.phone.wait_for_call(Duration::from_secs(10)).await;
    cancel(
        &mut transfer.controller,
        &transfer.command,
        "strict-cancel-ringing-cancel",
    )
    .await;
    let done = wait_terminal(&mut transfer.controller, &transfer.command).await;
    assert_eq!(state_of(&done), "cancelled");
    assert!(
        route
            .phone
            .wait_for(Method::Cancel, Duration::from_secs(5))
            .await
    );
    assert!(
        route
            .phone
            .wait_for(Method::Ack, Duration::from_secs(5))
            .await
    );
    drain(&mut call.old).await;
    drain(&mut call.remote).await;
    natives_still_talk(&mut call, "after confirmed ringing cleanup").await;
    close(call).await;
    host.finish().await;
}

/// Contract: revoking the route while the phone rings is a known failure
/// (`failed`), as for the native revocations in B1, not `unknown`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_route_revoked_while_ringing_finishes_failed() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(false).await).await;
    let mut call = establish_call(&host).await;
    let mut transfer = start_transfer(&host, &call, &route, "strict-revoke-ringing").await;
    route.phone.wait_for_call(Duration::from_secs(10)).await;
    host.revoke(&route.route_token).await;
    let done = wait_terminal(&mut transfer.controller, &transfer.command).await;
    assert_eq!(state_of(&done), "failed");
    assert!(
        route
            .phone
            .wait_for(Method::Cancel, Duration::from_secs(5))
            .await
    );
    assert!(
        route
            .phone
            .wait_for(Method::Ack, Duration::from_secs(5))
            .await
    );
    drain(&mut call.old).await;
    drain(&mut call.remote).await;
    natives_still_talk(&mut call, "after confirmed ringing cleanup").await;
    close(call).await;
    host.finish().await;
}

/// Moving a call to a telephone places a call. Whoever may move calls but not
/// dial is refused before anyone is dialled; with that permission it dials.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_person_who_may_not_dial_cannot_move_a_call_to_a_phone() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(false).await).await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "no-dial-reader", &[]);
    for may_dial in [false, true] {
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope
            .operations
            .extend(REPLACE_OPS.iter().map(|op| (*op).into()));
        if !may_dial {
            scope.operations.retain(|op| op != "sip_dial");
        }
        let key = host
            .server()
            .store
            .issue(
                &host.owner.identity_id,
                scope,
                chrono::Utc::now().timestamp() + 600,
            )
            .unwrap();
        let mut controller = Controller::resume(&host, key.token).await;
        let revision = topology_revision(&reader, &call.cid).await;
        let id = format!("dial-{may_dial}");
        let command = replace_command(&id, &call.cid, revision, &route.endpoint);
        let submitted = controller.http.transition(command.clone()).await;
        if may_dial {
            submitted.unwrap();
            route.phone.wait_for_call(Duration::from_secs(10)).await;
            cancel(&mut controller, &command, "dial-cancel").await;
            settle(&mut controller, &command).await;
        } else {
            let Err(connect_client::ClientError::Application(problem)) = submitted else {
                panic!(
                    "a person who may not dial must be refused, got {:?}",
                    submitted.map(|r| state_of(&r))
                );
            };
            assert_eq!(problem.code, "forbidden", "{problem:?}");
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(route.phone.calls(), 0, "nobody may be dialled");
        }
        natives_still_talk(&mut call, "after the refused or cancelled move").await;
    }
    close(call).await;
    host.finish().await;
}

/// A call can move to a phone only once its Session has started. Before
/// that the move is refused and nobody is dialled, so a phone that a person
/// moved to is never among the connections a Session starts with.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_to_a_phone_before_the_session_has_started_is_refused_and_dials_nobody() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(false).await).await;
    let mut call = negotiate_call(&host).await;
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let before = signed_session(&mut call).await;
    assert!(
        matches!(before.state.as_str(), "accepted" | "ready"),
        "the Session must not have started: {}",
        before.state
    );
    let command = replace_command(
        "phone-before-start",
        &call.cid,
        before.topology_revision,
        &route.endpoint,
    );
    let refused = controller.http.transition(command).await;
    let Err(connect_client::ClientError::Application(problem)) = refused else {
        panic!(
            "a move to a phone was taken before the Session started: {:?}",
            refused.map(|r| state_of(&r))
        );
    };
    // Which code a refusal for the Session's state carries is not ruled
    // yet. It is shown, not pinned.
    eprintln!("a move to a phone before the start is refused as {problem:?}");
    let after = signed_session(&mut call).await;
    assert_eq!(after.state, before.state);
    assert_eq!(after.topology_revision, before.topology_revision);
    assert_eq!(route.phone.calls(), 0, "nobody may be dialled");
    close(call).await;
    host.finish().await;
}

// ---------------------------------------------------------------------------
// Restart
// ---------------------------------------------------------------------------

/// The server restarts while the phone rings: live state ends, the transfer
/// does not complete, the phone is not dialled again and the native parties
/// rejoin and talk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_while_ringing_does_not_redial_and_the_natives_rejoin() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(false).await).await;
    let call = establish_call(&host).await;
    let mut transfer = start_transfer(&host, &call, &route, "restart-ringing").await;
    route.phone.wait_for_call(Duration::from_secs(10)).await;
    host.restart().await;
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let after = controller.status(&transfer.command).await.unwrap();
    observe(
        "restart-while-ringing",
        format!(
            "state={} cancel_sent={} methods={:?}",
            state_of(&after),
            route.phone.received(Method::Cancel),
            route.phone.methods.lock().unwrap()
        ),
    );
    // Close-outs run inside startup, before any intake opens: the very first
    // read after the restart already sees the settled record.
    assert!(
        matches!(state_of(&after).as_str(), "failed" | "unknown"),
        "{}",
        serde_json::to_value(&after).unwrap()
    );
    let replay = controller
        .http
        .transition(transfer.command.clone())
        .await
        .unwrap();
    assert_eq!(
        replay.record_id, after.record_id,
        "same record after restart"
    );
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        route.phone.calls(),
        1,
        "work that left the process is never resubmitted"
    );
    transfer.controller = controller;
    let settled = transfer.controller.status(&transfer.command).await.unwrap();
    assert_ne!(state_of(&settled), "completed");
    rejoin(&host, call, "ringing-rejoin").await;
    host.finish().await;
}

/// An operator may not declare a transfer completed that the server never saw
/// complete: not while the phone rings, and not after a restart closed it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_operator_cannot_declare_an_unfinished_transfer_completed() {
    const OPERATIONS: &[&str] = &[
        "connection.replace",
        "operation.reconcile",
        "operation.observe",
    ];
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(false).await).await;
    let call = establish_call(&host).await;
    let transfer = start_transfer(&host, &call, &route, "declared-done").await;
    route.phone.wait_for_call(Duration::from_secs(10)).await;
    let mut operator = Controller::open(&host, OPERATIONS).await;
    let ringing = operator.status(&transfer.command).await.unwrap();
    assert!(!terminal(&state_of(&ringing)));
    declare_completed(&mut operator, &transfer.command, "declare-ringing").await;
    let still = operator.status(&transfer.command).await.unwrap();
    assert!(!terminal(&state_of(&still)), "{}", state_of(&still));

    host.restart().await;
    let mut operator = Controller::open(&host, OPERATIONS).await;
    let closed = operator.status(&transfer.command).await.unwrap();
    // A stop cancels the ringing phone. With the proof that it is gone the
    // transfer is failed, without it unknown: the same two ends as in
    // `restart_while_ringing_does_not_redial_and_the_natives_rejoin`.
    assert!(
        matches!(state_of(&closed).as_str(), "failed" | "unknown"),
        "{} phone saw CANCEL {}",
        serde_json::to_value(&closed).unwrap(),
        route.phone.received(Method::Cancel)
    );
    declare_completed(&mut operator, &transfer.command, "declare-closed").await;
    let after = operator.status(&transfer.command).await.unwrap();
    assert_eq!(state_of(&after), state_of(&closed));
    assert_eq!(after.record_id, closed.record_id);
    assert!(after.result.is_none());
    assert_eq!(route.phone.calls(), 1);
    close(call).await;
    host.finish().await;
}

/// Ask to settle the transfer as completed; the server must refuse.
async fn declare_completed(operator: &mut Controller, command: &TransitionCommand, id: &str) {
    let reply = operator
        .http
        .request(
            payload(
                "operation.reconcile",
                json!({
                    "operation_id": command.operation_id,
                    "outcome": "completed",
                    "evidence_id": "operator-says-so",
                }),
            ),
            CommandScope {
                operation_id: Some(id.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let answer = &reply.frames.last().unwrap().original()["payload"];
    observe(id, answer);
    assert!(reply.ack().is_err(), "{answer}");
}

/// The confirmation digits stay in memory. After a completed transfer no file
/// of the installation holds them, before or after the server stops.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_confirmation_digits_never_reach_the_disk() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let call = establish_call(&host).await;
    let (transfer, _) = transfer_to_phone(&host, &call, &route, "digits-on-disk").await;
    let digits = CONFIRMATION.concat();
    let state = host.temp.path().join("state");
    // Another process copies the running server's files: opening them here
    // would release the server's own database locks when they close.
    let running = host.temp.path().join("running");
    let copied = std::process::Command::new("cp")
        .arg("-R")
        .args([&state, &running])
        .status()
        .unwrap();
    assert!(copied.success());
    host.stop().await;
    for files in [&running, &state] {
        assert_eq!(
            files_with(files, "digits-on-disk", &digits),
            (true, vec![]),
            "{}",
            files.display()
        );
    }
    drop(transfer);
    close(call).await;
}

/// Whether any file below `root` names the operation, and which files hold the
/// quoted digits, plain or inside an escaped JSON string.
fn files_with(root: &std::path::Path, operation: &str, digits: &str) -> (bool, Vec<String>) {
    let (mut named, mut found, mut folders) = (false, Vec::new(), vec![root.to_owned()]);
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                folders.push(path);
                continue;
            }
            // The Store keeps a pipe there, which has nothing to read.
            if !path.is_file() {
                continue;
            }
            let bytes = std::fs::read(&path).unwrap();
            let text = String::from_utf8_lossy(&bytes);
            named |= text.contains(operation);
            if text.contains(&format!("\"{digits}\"")) || text.contains(&format!("{digits}\\\"")) {
                found.push(path.display().to_string());
            }
        }
    }
    (named, found)
}

/// The server restarts after a completed transfer: the phone call cannot
/// survive (live state ends), the transfer stays completed, nothing redials
/// and the native parties rejoin and talk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_after_transfer_keeps_the_result_ends_the_phone_call_and_the_natives_rejoin() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let call = establish_call(&host).await;
    let (transfer, phone) = transfer_to_phone(&host, &call, &route, "restart-transfer").await;
    // Status alone can survive while Session replay loses the transfer.
    // Pin the revision to the command's precondition on both sides of restart.
    let committed = transfer.command.expected_revision + 1;
    assert_eq!(
        topology_revision(&transfer.reader, &call.cid).await,
        committed
    );
    host.restart().await;
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let after = controller.status(&transfer.command).await.unwrap();
    let recovered = topology_revision(&transfer.reader, &call.cid).await;
    let connection = connection_state(&transfer.reader, &call.cid, &phone).await;
    observe(
        "restart-after-transfer",
        format!(
            "state={} topology_revision={recovered} bye_sent={} phone_connection={connection:?}",
            state_of(&after),
            route.phone.received(Method::Bye),
        ),
    );
    assert_eq!(state_of(&after), "completed");
    assert_eq!(after.result.as_ref().unwrap()["connection_id"], phone);
    assert_eq!(
        recovered, committed,
        "replay must apply the completed transfer exactly once"
    );
    assert_eq!(connection.unwrap().0, "retired");
    assert_eq!(route.phone.calls(), 1, "a restart never redials");
    assert_eq!(
        route.phone.listen(Duration::from_millis(600)).await,
        0,
        "no media after restart"
    );
    rejoin(&host, call, "transfer-rejoin").await;
    host.finish().await;
}

// ---------------------------------------------------------------------------
// Consultation with a phone party
// ---------------------------------------------------------------------------

/// After the customer was transferred to a phone, the remote agent starts a
/// consultation that holds the phone party. Admission goes through the
/// public HTTP interface; the consultant's private leg has no public
/// registration yet (same documented gap as B4), so this checks what the
/// public interface can: admission, same-ID replay, refusal without grant,
/// the phone call is undisturbed while the consultation is pending, and a
/// cancel leaves the phone talking.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn consultation_holding_a_phone_party_is_admitted_without_disturbing_the_phone_call() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let (transfer, phone) = transfer_to_phone(&host, &call, &route, "consult-transfer").await;

    // The room owner adds a consultant through the public membership API.
    let consultant = host
        .server()
        .store
        .create_identity("behaviour-consultant")
        .unwrap()
        .id;
    let owner_key = host.issue(&host.owner.identity_id, &[]);
    let mut owner =
        connect_client::canonical::CanonicalHttpClient::open(host.http_config(&owner_key.token))
            .await
            .unwrap();
    let room = owner
        .list_conversations(Default::default())
        .await
        .unwrap()
        .conversations
        .into_iter()
        .find(|r| r.id == call.cid)
        .unwrap();
    let added = owner
        .participant_change(
            &call.cid,
            "consult-add-consultant",
            Some(room.revision),
            payload(
                "conversation.participant.add",
                json!({"identity_id":consultant,"kind":"human","role":"consultant"}),
            ),
        )
        .await
        .unwrap();
    let connect_client::membership::MembershipOutcome::Participant { participant, .. } = added
    else {
        panic!("consultant not added: {added:?}")
    };

    let revision = topology_revision(&transfer.reader, &call.cid).await;
    let request = TransitionCommand {
        payload_extensions: Default::default(),
        operation_id: "consult-phone-party".into(),
        conversation_id: call.cid.clone(),
        session_id: SESSION.into(),
        connection_id: Some(REMOTE.into()),
        expected_revision: revision,
        intent: TransitionIntent::Consult {
            retained_connid: phone.clone(),
            private_participants: vec![
                call.remote_participant.clone(),
                participant.participant_id.clone(),
            ],
            hold_treatment: HoldTreatment::Silence,
        },
    };
    // Without the grant: refused, and a later same-ID request is fresh.
    let plain = host.issue(&host.peer.identity_id, &[]);
    let mut ungranted =
        connect_client::canonical::CanonicalHttpClient::open(host.http_config(&plain.token))
            .await
            .unwrap();
    let refused = ungranted.transition(request.clone()).await;
    observe(
        "consult-without-grant",
        format!("{:?}", refused.as_ref().err()),
    );
    assert!(refused.is_err(), "consultation needs session.consult");

    let agent_key = host.issue(
        &host.peer.identity_id,
        &["session.consult", "operation.cancel"],
    );
    let mut agent =
        connect_client::canonical::CanonicalHttpClient::open(host.http_config(&agent_key.token))
            .await
            .unwrap();
    let original = agent.transition(request.clone()).await.unwrap();
    observe("consult-admitted", format!("state={}", state_of(&original)));
    assert_eq!(state_of(&original), "accepted");
    let replay = agent.transition(request.clone()).await.unwrap();
    assert_eq!(
        replay.record_id, original.record_id,
        "same-ID replay returns the original"
    );
    // The request names only the call. Who is on it, the server knows itself.
    #[cfg(feature = "test-support")]
    {
        let live = |record: &str| {
            let service = &host.server().service;
            service.live_consultation_for_test(SESSION, record).unwrap()
        };
        let (at, people) = live(original.record_id.as_ref().unwrap().as_str()).unwrap();
        assert_eq!(at, "preparing");
        let phone_person = &call.owner_participant;
        let expected = [
            phone_person,
            &call.remote_participant,
            &participant.participant_id,
        ];
        assert_eq!(people.each_ref(), expected);
    }

    // Admission is intent only: the phone and the remote keep talking.
    assert!(
        phone_hears(&mut call.remote, &route.phone).await > 30,
        "remote→phone while pending"
    );
    assert!(
        hears_phone(&route.phone, &mut call.remote).await > 30,
        "phone→remote while pending"
    );
    assert!(!route.phone.received(Method::Bye));

    let cancel_scope = CommandScope {
        conversation_id: Some(call.cid.clone()),
        session_id: Some(SESSION.into()),
        connection_id: Some(REMOTE.into()),
        operation_id: Some("consult-phone-party-cancel".into()),
        ..Default::default()
    };
    agent
        .request_value(
            "operation.cancel",
            json!({"operation_id":"consult-phone-party","reason":"behaviour test"}),
            cancel_scope.clone(),
        )
        .await
        .unwrap()
        .ack()
        .unwrap();
    let status_scope = CommandScope {
        operation_id: None,
        ..cancel_scope
    };
    let until = Instant::now() + Duration::from_secs(10);
    let settled = loop {
        let current = agent
            .operation_get("consult-phone-party", status_scope.clone())
            .await
            .unwrap();
        if terminal(&state_of(&current)) || Instant::now() >= until {
            break current;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    observe("consult-cancelled", format!("state={}", state_of(&settled)));
    assert_ne!(
        state_of(&settled),
        "completed",
        "a cancelled consultation does not complete"
    );
    assert!(
        phone_hears(&mut call.remote, &route.phone).await > 30,
        "remote→phone after cancel"
    );
    assert!(
        !route.phone.received(Method::Bye),
        "the phone party stays on the call"
    );
    close(call).await;
    host.finish().await;
}

/// Core activates the muted phone leg against everyone in the call, not only
/// the two people whose audio moves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_phone_hears_and_is_heard_after_a_transfer_with_a_third_person_in_the_call() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let (mut call, mut third, _) = three_person_call(&host).await;
    let _moved = transfer_to_phone(&host, &call, &route, "three-transfer").await;
    assert_eq!(
        route.phone.calls(),
        1,
        "only the retained person has another listener"
    );
    assert!(
        phone_hears(&mut call.remote, &route.phone).await > 30,
        "remote→phone"
    );
    assert!(
        hears_phone(&route.phone, &mut call.remote).await > 30,
        "phone→remote"
    );
    assert!(
        hears(&mut call.remote, &mut third).await,
        "remote→third after the transfer"
    );
    let _ = third.client.shutdown().await;
    close(call).await;
    host.finish().await;
}

/// The person who stays had chosen the third person as well. That choice is no
/// part of the move, so their sound goes on beside the phone, while the device
/// that the phone replaced stays out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_person_who_stays_still_hears_the_third_after_a_move_to_a_phone() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let (mut call, mut third, _) = three_person_call(&host).await;
    subscribe(
        &mut call.remote.client,
        &call.cid,
        REMOTE,
        "remote-hears-third",
        2,
        "third-voice",
    )
    .await;
    assert!(
        hears(&mut third, &mut call.remote).await,
        "third→remote before the transfer"
    );
    let _moved = transfer_to_phone(&host, &call, &route, "remote-keeps-third").await;
    // Sound from before the move may still wait at the listener.
    drain(&mut call.remote).await;
    assert!(
        hears(&mut third, &mut call.remote).await,
        "third→remote after the transfer"
    );
    assert!(
        hears_phone(&route.phone, &mut call.remote).await > 30,
        "phone→remote"
    );
    assert!(
        phone_hears(&mut call.remote, &route.phone).await > 30,
        "remote→phone"
    );
    let _ = third.client.shutdown().await;
    close(call).await;
    host.finish().await;
}

/// A phone cannot bring a listener along. The refusal comes before the phone
/// rings, and everybody goes on as they were.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_phone_is_called_for_a_person_whom_somebody_else_hears() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let (mut call, mut third, _) = three_person_call(&host).await;
    let listens = "third-hears-old";
    subscribe(&mut third.client, &call.cid, THIRD, listens, 2, "old-voice").await;
    assert!(hears(&mut call.old, &mut third).await, "old→third before");
    let (reader, _) = host.device(&host.owner.identity_id, "beside-others-reader", &[]);
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("beside-others", &call.cid, revision, &route.endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    assert_unsupported_phone_move(controller.http.transition(command).await.unwrap_err());
    natives_still_talk(&mut call, "after the refusal").await;
    assert!(hears(&mut call.old, &mut third).await, "old→third after");
    assert!(!route.phone.received(Method::Invite), "a phone was called");
    let _ = third.client.shutdown().await;
    close(call).await;
    host.finish().await;
}

fn assert_unsupported_phone_move(refusal: connect_client::ClientError) {
    let connect_client::ClientError::Application(error) = refusal else {
        panic!("expected a public unsupported feature refusal, got {refusal:?}");
    };
    let problem = connect_protocol::canonical_http::Problem::from_error(&error);
    assert_eq!(problem.code, 501);
    assert_eq!(problem.reason, "unsupported_feature");
}

/// The opposite direction also matters. Moving the listener would silently
/// discard a third person's speech even if the third person never heard them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_phone_is_called_for_a_person_who_hears_somebody_else() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let (mut call, mut third, _) = three_person_call(&host).await;
    subscribe(
        &mut call.old.client,
        &call.cid,
        OLD,
        "old-hears-third",
        2,
        "third-voice",
    )
    .await;
    assert!(hears(&mut third, &mut call.old).await, "third→old before");
    let (reader, _) = host.device(&host.owner.identity_id, "third-speaker-reader", &[]);
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("third-speaker", &call.cid, revision, &route.endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    assert_unsupported_phone_move(controller.http.transition(command).await.unwrap_err());
    natives_still_talk(&mut call, "after the refusal").await;
    assert!(hears(&mut third, &mut call.old).await, "third→old after");
    assert!(!route.phone.received(Method::Invite));
    let _ = third.client.shutdown().await;
    close(call).await;
    host.finish().await;
}

/// A dial journal entry authorizes no audience change. Start a new direction
/// after admission and recording, before the first transport write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listener_who_joins_after_admission_prevents_the_first_invite() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let (mut call, mut third, _) = three_person_call(&host).await;
    let id = "before-invite";
    let pause = host
        .server()
        .service
        .pause_canonical_replacement_projection_for_test(&format!("telephone-before-invite:{id}"))
        .unwrap();
    let mut transfer = start_transfer(&host, &call, &route, id).await;
    tokio::time::timeout(Duration::from_secs(5), pause.entered())
        .await
        .expect("the admitted dial did not reach the INVITE boundary");
    assert!(!route.phone.received(Method::Invite));
    subscribe(
        &mut third.client,
        &call.cid,
        THIRD,
        "third-hears-old",
        2,
        "old-voice",
    )
    .await;
    assert!(
        hears(&mut call.old, &mut third).await,
        "old→third before release"
    );
    pause.release();
    let done = wait_terminal(&mut transfer.controller, &transfer.command).await;
    assert_eq!(state_of(&done), "failed", "{done:?}");
    natives_still_talk(&mut call, "after the refused dial").await;
    assert!(
        hears(&mut call.old, &mut third).await,
        "old→third after release"
    );
    assert!(!route.phone.received(Method::Invite), "a phone was called");
    let _ = third.client.shutdown().await;
    close(call).await;
    host.finish().await;
}

/// Somebody begins to listen while the phone rings. The switch refuses then,
/// and the call goes on as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listener_who_comes_while_the_phone_rings_stops_the_switch() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let (mut call, mut third, _) = three_person_call(&host).await;
    let pause = host
        .server()
        .service
        .pause_canonical_telephone_muted_activation_for_test("late-listener")
        .unwrap();
    let mut transfer = start_transfer(&host, &call, &route, "late-listener").await;
    let story = async {
        pause.entered().await;
        let listens = "third-hears-old";
        subscribe(&mut third.client, &call.cid, THIRD, listens, 2, "old-voice").await;
        pause.release();
    };
    let (done, ()) = tokio::join!(
        answer_and_confirm(&route.phone, &mut transfer.controller, &transfer.command),
        story
    );
    assert_ne!(state_of(&done), "completed", "{done:?}");
    // The phone that was answered is hung up, once.
    let within = Duration::from_secs(5);
    assert!(route.phone.wait_for(Method::Bye, within).await);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let methods = route.phone.methods.lock().unwrap().clone();
    let byes = methods.iter().filter(|m| **m == Method::Bye).count();
    assert_eq!(byes, 1, "{methods:?}");
    natives_still_talk(&mut call, "after the refused switch").await;
    assert!(hears(&mut call.old, &mut third).await, "old→third after");
    let _ = third.client.shutdown().await;
    close(call).await;
    host.finish().await;
}

/// Read the reply and its ACK to one control of the third person.
async fn third_control(client: &mut CanonicalClient, request: &str) -> OperationUpdated {
    use rvoip_uctp::v2::Scope as Wire;
    let reply = receive_control(client).await.unwrap();
    assert_eq!(reply.scope(Wire::Reply), Some(request), "{reply:?}");
    let Payload::OperationUpdated(update) = reply.payload() else {
        panic!("expected an operation update: {:?}", reply.original());
    };
    let ack = receive_control(client).await.unwrap();
    assert_eq!(ack.kind(), "ack", "{:?}", ack.original());
    assert_eq!(ack.scope(Wire::Reply), Some(request));
    update.clone()
}

/// The third person asks to change their voice to PCMA. Returns the request,
/// its scope and the server's offer, which now waits for their answer.
async fn third_changes_codec(
    client: &mut CanonicalClient,
    cid: &str,
    operation: &str,
) -> (String, CommandScope, Envelope) {
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some(SESSION.into()),
        connection_id: Some(THIRD.into()),
        operation_id: Some(operation.into()),
        expected_revision: Some(2),
    };
    let request = client
        .send_value(
            "connection.update",
            json!({
                "action":"codec-renegotiate",
                "streams":["third-voice"],
                "codec_preferences":["pcma"]
            }),
            scope.clone(),
        )
        .await
        .unwrap();
    let offer = receive_control(client).await.unwrap();
    assert_eq!(offer.kind(), "connection.offer", "{:?}", offer.original());
    let selected = &offer.original()["payload"]["substrate_setup"]["streams"][0];
    assert_eq!(selected["strm_id"], "third-voice");
    assert_eq!(selected["codec"]["name"], "pcma");
    (request, scope, offer)
}

/// While the phone leg is muted and not yet activated, each person is
/// answered for only with their own credential and only for what they hear.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn muted_activation_answers_for_each_person_from_their_own_authority() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let (mut call, third, third_token) = three_person_call(&host).await;
    // The remote party is also alone in an unrelated call on this host.
    let elsewhere = another_call(&host).await;
    let pause = host
        .server()
        .service
        .pause_canonical_telephone_muted_activation_for_test("muted-answers")
        .unwrap();
    let mut transfer = start_transfer(&host, &call, &route, "muted-answers").await;
    let story = async {
        pause.entered().await;
        let people = [OLD, REMOTE, THIRD];
        for person in people {
            for credential in people {
                assert_eq!(
                    pause.answers(person, credential),
                    person == credential,
                    "{person} with the credential of {credential}"
                );
            }
        }
        assert!(
            !pause.answers(ELSEWHERE, ELSEWHERE),
            "a connection of another call was answered for"
        );
        for (listener, speaker) in [(OLD, REMOTE), (REMOTE, OLD), (THIRD, REMOTE)] {
            assert!(
                pause.keeps_hearing(listener, speaker),
                "{listener}←{speaker}"
            );
        }
        for (listener, speaker) in [
            (OLD, THIRD),
            (THIRD, OLD),
            (REMOTE, THIRD),
            (REMOTE, ELSEWHERE),
        ] {
            assert!(
                !pause.keeps_hearing(listener, speaker),
                "{listener} never subscribed to {speaker}"
            );
        }
        let private = pause.consult([THIRD, REMOTE]);
        assert!(!pause.answers(THIRD, THIRD) && !pause.answers(REMOTE, REMOTE));
        assert!(pause.answers(OLD, OLD));
        drop(private);
        assert!(pause.answers(THIRD, THIRD) && pause.answers(REMOTE, REMOTE));
        host.revoke(&third_token).await;
        assert!(!pause.answers(THIRD, THIRD), "a revoked member");
        assert!(pause.answers(OLD, OLD) && pause.answers(REMOTE, REMOTE));
        pause.release();
    };
    let (done, ()) = tokio::join!(
        answer_and_confirm(&route.phone, &mut transfer.controller, &transfer.command),
        story
    );
    observe("third-revoked-before-activation", state_of(&done));
    if state_of(&done) == "completed" {
        assert!(phone_hears(&mut call.remote, &route.phone).await > 30);
    } else {
        natives_still_talk(&mut call, "after the refused transfer").await;
    }
    let _ = third.client.shutdown().await;
    let _ = elsewhere.shutdown().await;
    close(call).await;
    host.finish().await;
}

/// The person the phone would talk to loses their credential after the leg
/// was muted. Nothing may be activated on their behalf.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_revoked_between_mute_and_activation_refuses_the_transfer() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let call = establish_call(&host).await;
    let pause = host
        .server()
        .service
        .pause_canonical_telephone_muted_activation_for_test("muted-revoked")
        .unwrap();
    let mut transfer = start_transfer(&host, &call, &route, "muted-revoked").await;
    let story = async {
        pause.entered().await;
        assert!(pause.answers(REMOTE, REMOTE) && pause.answers(OLD, OLD));
        host.revoke(&call.remote_config.credential).await;
        assert!(!pause.answers(REMOTE, REMOTE), "a revoked member");
        pause.release();
    };
    let (done, ()) = tokio::join!(
        answer_and_confirm(&route.phone, &mut transfer.controller, &transfer.command),
        story
    );
    assert_eq!(state_of(&done), "failed");
    assert!(
        route
            .phone
            .wait_for(Method::Bye, Duration::from_secs(5))
            .await,
        "the answered phone must be hung up"
    );
    close(call).await;
    host.finish().await;
}

/// The same refusal with the two hang-ups in the other order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_transfer_is_failed_when_the_server_core_hangs_up_the_phone_first() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let call = establish_call(&host).await;
    // Core withdraws the refused transfer and ends its phone by itself. The
    // transfer's own hang-up then finds no route, which says nothing about
    // the phone: the result of that one cleanup decides.
    host.server()
        .service
        .let_core_end_canonical_telephone_first_for_test("muted-core-first")
        .unwrap();
    let pause = host
        .server()
        .service
        .pause_canonical_telephone_muted_activation_for_test("muted-core-first")
        .unwrap();
    let mut transfer = start_transfer(&host, &call, &route, "muted-core-first").await;
    let story = async {
        pause.entered().await;
        assert!(pause.answers(REMOTE, REMOTE) && pause.answers(OLD, OLD));
        host.revoke(&call.remote_config.credential).await;
        assert!(!pause.answers(REMOTE, REMOTE), "a revoked member");
        pause.release();
    };
    let (done, ()) = tokio::join!(
        answer_and_confirm(&route.phone, &mut transfer.controller, &transfer.command),
        story
    );
    assert_eq!(state_of(&done), "failed");
    assert!(
        route
            .phone
            .wait_for(Method::Bye, Duration::from_secs(5))
            .await,
        "the answered phone must be hung up"
    );
    close(call).await;
    host.finish().await;
}

/// RTEST-1051. Keep the same two Core packet epochs across physical selection,
/// delayed owner publication, a lost finish acknowledgement and replay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn staged_sip_programme_uses_exact_retained_scope_and_remains_dormant_before_cut() {
    use connect_client::session_control::{Action, Request};
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let id = "sip-lost-finish";
    let pause = host
        .server()
        .service
        .pause_canonical_sip_cut_for_test(id)
        .unwrap();
    let mut transfer = start_transfer(&host, &call, &route, id).await;
    tokio::time::timeout(Duration::from_secs(20), async {
        route.phone.answered.notified().await;
        // The media clock drives only real PCMU frames and DTMF. The phase
        // transition is driven exclusively by the actual Core publication.
        let mut media = tokio::time::interval(Duration::from_millis(20));
        let mut frame = 0;
        loop {
            tokio::select! {
                biased;
                _ = pause.entered() => break,
                _ = media.tick() => {
                    route.phone.speak().await;
                    frame += 1;
                    let slot = frame % 50;
                    if frame >= 50 && matches!(slot, 0 | 5 | 10) {
                        route.phone.digit(CONFIRMATION[slot / 5]).await;
                    }
                }
            }
        }
    })
    .await
    .expect("real SIP cut never published");
    let active = || {
        assert_eq!(pause.sip_readers(OLD), None);
        assert_eq!(pause.sip_readers(REMOTE), Some((true, true)));
    };
    active();
    let before = transfer.controller.status(&transfer.command).await.unwrap();
    assert_eq!(state_of(&before), "committing");
    // Core has moved the pair. Losing the actual old device before the
    // Session receipt cannot revoke either direction of the successor.
    call.old.client.close();
    tokio::time::timeout(Duration::from_secs(5), pause.sip_detach_pending())
        .await
        .expect("the original native custodian never reached the SIP projection fence");
    active();
    let isolated = || {
        let store = &host.server().store;
        let watcher = store.pause_media_authorization_watcher_for_test().unwrap();
        watcher.wait_entered().unwrap();
        store
            .with_projection_sql_held_for_test(|| {
                assert!(watcher.is_paused());
                for _ in 0..32 {
                    active();
                }
            })
            .unwrap();
        watcher.release();
        watcher.wait_left().unwrap();
    };
    tokio::task::block_in_place(isolated);
    pause.release();
    tokio::time::timeout(Duration::from_secs(10), pause.sip_recovered())
        .await
        .expect("original SIP finish never recovered its lost acknowledgement");
    let done = wait_terminal(&mut transfer.controller, &transfer.command).await;
    assert_eq!(state_of(&done), "completed");
    assert_eq!(done.record_id, before.record_id);
    assert_eq!(done.revision, before.revision + 1);
    tokio::task::block_in_place(isolated);
    let replay = transfer
        .controller
        .http
        .transition(transfer.command.clone())
        .await
        .unwrap();
    assert_eq!(replay.record_id, done.record_id);
    assert_eq!(replay.revision, done.revision);
    assert_eq!(replay.result, done.result);
    assert_eq!(route.phone.calls(), 1);
    active();
    assert!(phone_hears(&mut call.remote, &route.phone).await > 30);
    assert!(hears_phone(&route.phone, &mut call.remote).await > 30);

    // A directional grant is independent of presence. Demoting the phone
    // participant revokes only phone→native, including its old queued epoch.
    let mut owner = CanonicalClient::open(transfer.reader.clone())
        .await
        .unwrap();
    let revision = session_revision(&mut owner, &call.cid).await;
    assert_eq!(revision, transfer.command.expected_revision + 1);
    let outcome = owner
        .session_command(Request {
            operation_id: "sip-observer".into(),
            conversation_id: call.cid.clone(),
            session_id: SESSION.into(),
            by_participant: None,
            expected_revision: Some(revision),
            action: Action::Role {
                participant_id: call.owner_participant.clone(),
                role: "observer".into(),
            },
        })
        .await
        .unwrap();
    let connect_protocol::Outcome::SessionControl(role) = outcome else {
        panic!("missing signed Session role response");
    };
    assert_eq!(role.session.topology_revision, revision + 1);
    assert_eq!(pause.sip_readers(REMOTE), Some((true, false)));
    host.revoke(&route.route_token).await;
    assert_eq!(pause.sip_readers(REMOTE), Some((false, false)));
    assert_eq!(route.phone.calls(), 1);
    let _ = owner.shutdown().await;
    close(call).await;
    host.finish().await;
}

/// A phone that is asked to take over a call is told how long it may ring. If
/// the server dies meanwhile, the phone stops by itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transfer_tells_the_phone_how_long_it_may_ring_and_a_retry_what_is_left() {
    let mut host = Host::start("EdDSA").await;
    let mut peer = invite_peer::InvitePeer::start(StatusCode::ProxyAuthenticationRequired).await;
    let owner = host.owner.identity_id.clone();
    let (endpoint, account) = provision_phone(&host, &owner, Scope::operator());
    let route = replacement_route(&account.id, peer.address);
    let trunk = peer.trunk();
    load_telephone(&mut host, vec![route], vec![], Some(trunk), &[]).await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&owner, "ring-reader", &[]);
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("ring", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    controller.http.transition(command.clone()).await.unwrap();
    let stated = peer.retried().await;
    assert!(
        (7..=10).contains(&stated),
        "the route allows ten seconds: {stated}"
    );
    peer.cancelled().await;
    let done = settle(&mut controller, &command).await;
    assert_ne!(state_of(&done), "completed");
    natives_still_talk(&mut call, "after the unanswered transfer").await;
    close(call).await;
    host.finish().await;
}

/// The same holds for the first call to a person who is reached by telephone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_invitation_tells_the_phone_how_long_it_may_ring_and_a_retry_what_is_left() {
    use connect_client::session_control::{Action, Request};
    let mut host = Host::start("EdDSA").await;
    let mut peer = invite_peer::InvitePeer::start(StatusCode::Unauthorized).await;
    let invitee = host.peer.identity_id.clone();
    let (endpoint_id, account) = provision_phone(&host, &invitee, Scope::operator());
    let phone = host
        .server()
        .store
        .issue(
            &invitee,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let policy = InitialTelephonePolicy {
        endpoint_id,
        endpoint_credential_id: phone.id,
        route_credential_id: account.id,
        route_reference: ROUTE_REFERENCE.into(),
        sip_authority: peer.address.to_string(),
        timeout_seconds: 12,
        release_unanswered: false,
    };
    let trunk = peer.trunk();
    load_telephone(&mut host, vec![], vec![policy], Some(trunk), &[]).await;
    let mut client = CanonicalClient::open(host.owner.clone()).await.unwrap();
    let mut input = connect_client::conversations::CreateRequest::persistent(vec![invitee.clone()]);
    input.tenant_id = Some(TENANT.into());
    let room = client
        .create_conversation("ring-room", input)
        .await
        .unwrap();
    let participant = |identity: &str| {
        room.participants
            .iter()
            .find(|p| p.identity_id == identity)
            .unwrap()
            .participant_id
            .clone()
    };
    client
        .session_command(Request {
            operation_id: "ring-invite".into(),
            conversation_id: room.id.clone(),
            session_id: SESSION.into(),
            by_participant: Some(participant(&host.owner.identity_id)),
            expected_revision: None,
            action: Action::Invite {
                participants: vec![participant(&invitee)],
                medium: "voice".into(),
                intent: "call".into(),
                capabilities: json!({"audio":["g.711-mu"]}),
            },
        })
        .await
        .unwrap();
    let stated = peer.retried().await;
    assert!(
        (9..=12).contains(&stated),
        "the invitation allows twelve seconds: {stated}"
    );
    peer.cancelled().await;
    client.close();
    host.finish().await;
}

/// The phone becomes an observer. The change is saved, but the roster that
/// shows it is lost. Its sound must not go on under the old role.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_saved_role_that_could_not_be_shown_still_silences_the_phone() {
    use connect_client::session_control::{Action, Request};
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let (transfer, _) = transfer_to_phone(&host, &call, &route, "phone-lost-role").await;
    assert!(phone_hears(&mut call.remote, &route.phone).await > 30);
    assert!(hears_phone(&route.phone, &mut call.remote).await > 30);
    let mut owner = CanonicalClient::open(transfer.reader.clone())
        .await
        .unwrap();
    let revision = session_revision(&mut owner, &call.cid).await;
    host.server().store.lose_next_runtime_roster_for_test();
    let answer = owner
        .session_command(Request {
            operation_id: "phone-lost-role-observer".into(),
            conversation_id: call.cid.clone(),
            session_id: SESSION.into(),
            by_participant: None,
            expected_revision: Some(revision),
            action: Action::Role {
                participant_id: call.owner_participant.clone(),
                role: "observer".into(),
            },
        })
        .await;
    assert!(answer.is_err(), "a lost roster is not a success");
    assert_eq!(hears_phone(&route.phone, &mut call.remote).await, 0);
    let _ = owner.shutdown().await;
    close(call).await;
    host.finish().await;
}

// ---------------------------------------------------------------------------
// A phone that calls the server
// ---------------------------------------------------------------------------

/// An address outside every internal range (RFC 5737), so the listener's
/// address rule lets its caller through. It must be on the loopback
/// interface: `ip addr add 203.0.113.7/32 dev lo`.
const OUTSIDE_CALLER: &str = "203.0.113.7";

struct OutsideCaller {
    socket: tokio::net::UdpSocket,
    server: std::net::SocketAddr,
}

impl OutsideCaller {
    async fn new(server: std::net::SocketAddr) -> Self {
        let socket = tokio::net::UdpSocket::bind((OUTSIDE_CALLER, 0))
            .await
            .expect("203.0.113.7 on the loopback interface: ip addr add 203.0.113.7/32 dev lo");
        Self { socket, server }
    }

    /// One new call. Returns every status the caller received until the
    /// first final one, and how long that took.
    async fn call(&self, number: usize, within: Duration) -> (Vec<u16>, Duration) {
        let me = self.socket.local_addr().unwrap();
        let server = self.server;
        let sdp = format!(
            "v=0\r\no=caller 1 1 IN IP4 {ip}\r\ns=-\r\nc=IN IP4 {ip}\r\nt=0 0\r\nm=audio {port} RTP/AVP 0\r\na=rtpmap:0 PCMU/8000\r\na=sendrecv\r\n",
            ip = me.ip(),
            port = 40000 + (number % 1000) * 2,
        );
        let invite = format!(
            "INVITE sip:support@{server} SIP/2.0\r\nVia: SIP/2.0/UDP {me};branch=z9hG4bKoutside{number};rport\r\nMax-Forwards: 70\r\nFrom: <sip:caller@{me}>;tag=outside{number}\r\nTo: <sip:support@{server}>\r\nCall-ID: outside-call-{number}@{me}\r\nCSeq: 1 INVITE\r\nContact: <sip:caller@{me}>\r\nContent-Type: application/sdp\r\nContent-Length: {}\r\n\r\n{sdp}",
            sdp.len()
        );
        let started = Instant::now();
        self.socket
            .send_to(invite.as_bytes(), server)
            .await
            .unwrap();
        let wanted = format!("outside-call-{number}@");
        let mut seen = Vec::new();
        let mut buffer = vec![0u8; 8192];
        while let Ok(Ok((n, _))) =
            tokio::time::timeout_at(started + within, self.socket.recv_from(&mut buffer)).await
        {
            let text = String::from_utf8_lossy(&buffer[..n]);
            if !text.contains(&wanted) {
                continue;
            }
            let status: u16 = text
                .split_whitespace()
                .nth(1)
                .and_then(|code| code.parse().ok())
                .unwrap_or(0);
            seen.push(status);
            if status >= 200 {
                break;
            }
        }
        (seen, started.elapsed())
    }
}

/// A phone at an address the listener admits calls the server. The server
/// takes no calls: the caller gets one final refusal at once, never a ring,
/// and no SIP session or media port is held afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs 203.0.113.7/32 on the loopback interface"]
async fn a_phone_calling_the_server_is_refused_at_once_and_nothing_is_held() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let before = host.server().telephone_held_for_test().await.unwrap();
    assert_eq!(before, (0, 0), "nothing held before any call");
    let caller = OutsideCaller::new(route.sip_bind).await;
    let (seen, took) = caller.call(1, Duration::from_secs(5)).await;
    observe(
        "phone-calling-in",
        format!("replies={seen:?} after={took:?}"),
    );
    assert_eq!(seen, vec![403], "one final refusal and no ringing");
    assert!(took < Duration::from_secs(1), "refused at once: {took:?}");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        host.server().telephone_held_for_test().await.unwrap(),
        before,
        "sessions and media ports held after the refusal"
    );
    assert_eq!(route.phone.calls(), 0);
    host.finish().await;
}

/// A hundred such callers hold nothing, and the server's own phone work is
/// untouched: a move to a phone still completes with sound both ways, the
/// phone's digits and its hang-up inside that call are still accepted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs 203.0.113.7/32 on the loopback interface"]
async fn after_a_hundred_refused_callers_a_move_to_a_phone_still_completes() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let before = host.server().telephone_held_for_test().await.unwrap();
    let caller = OutsideCaller::new(route.sip_bind).await;
    for number in 0..100 {
        let (seen, took) = caller.call(number, Duration::from_secs(5)).await;
        assert_eq!(seen, vec![403], "caller {number}");
        assert!(took < Duration::from_secs(1), "caller {number}: {took:?}");
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        host.server().telephone_held_for_test().await.unwrap(),
        before,
        "sessions and media ports held after 100 refused callers"
    );
    let (transfer, phone) = transfer_to_phone(&host, &call, &route, "after-callers").await;
    assert!(
        phone_hears(&mut call.remote, &route.phone).await > 30,
        "remote→phone"
    );
    assert!(
        hears_phone(&route.phone, &mut call.remote).await > 30,
        "phone→remote"
    );
    assert_eq!(route.phone.calls(), 1);
    route.phone.hang_up().await;
    let after = wait_connection(
        &transfer.reader,
        &call.cid,
        &phone,
        "retired",
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(after.map(|s| s.0), Some("retired".into()));
    assert_eq!(
        route.phone.final_response("BYE"),
        Some(200),
        "a request inside a call the server dialled is still accepted"
    );
    close(call).await;
    host.finish().await;
}

/// Ten moves to a phone that hangs up as soon as its answer is acknowledged,
/// before the move is confirmed. Every move is told "failed" at once, never
/// "unknown" after a wait, the call goes on, and a server stopped right
/// afterwards stops cleanly within a second.
///
/// The phone's hang-up meets the server's own end of that call at a moment
/// that differs from round to round (the answer is looked for every 20 ms),
/// so that several of the ten rounds have the server begin its hang-up while
/// the phone's BYE is still being taken in.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ten_hang_ups_at_the_answer_are_failed_ten_times_and_the_server_stops_within_a_second() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let mut told = Vec::new();
    for round in 0..10usize {
        let id = format!("hang-up-at-the-answer-{round}");
        let acks = route.phone.count(Method::Ack);
        let mut transfer = start_transfer(&host, &call, &route, &id).await;
        let until = Instant::now() + Duration::from_secs(10);
        while route.phone.calls() <= round || route.phone.count(Method::Ack) <= acks {
            assert!(Instant::now() < until, "round {round}: no answered call");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        route.phone.hang_up().await;
        let hung_up = Instant::now();
        let done = settle(&mut transfer.controller, &transfer.command).await;
        told.push((state_of(&done), hung_up.elapsed()));
    }
    observe("ten-hang-ups-at-the-answer", format!("told {told:?}"));
    assert_eq!(route.phone.calls(), 10, "nothing redials by itself");
    natives_still_talk(&mut call, "after ten hang-ups at the answer").await;
    close(call).await;
    let stopping = Instant::now();
    let stopped = tokio::spawn(async move { host.finish().await }).await;
    let stop_took = stopping.elapsed();
    observe(
        "ten-hang-ups-at-the-answer",
        format!("clean stop {} after {stop_took:?}", stopped.is_ok()),
    );
    for (round, (state, took)) in told.iter().enumerate() {
        assert_eq!(state, "failed", "round {round} after {took:?}: {told:?}");
        assert!(
            *took < Duration::from_secs(1),
            "round {round} was told after {took:?}: {told:?}"
        );
    }
    assert!(stopped.is_ok(), "the server did not stop cleanly");
    assert!(
        stop_took < Duration::from_secs(1),
        "the stop took {stop_took:?}"
    );
}

/// SDK-014 / ORCH-SESSION-UPDATE/leave. The moved Participant leaves the
/// Session from a separate signed device. This ends their sole live route.
/// It does not authorize that device to send connection.end for the phone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_leave_after_a_move_ends_the_phone_once_and_preserves_the_peer() {
    use connect_client::session_control::{Action, Request};

    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let call = establish_call(&host).await;
    let (mut transfer, phone) = transfer_to_phone(&host, &call, &route, "leave-transfer").await;
    let (config, _) = host.device(&host.owner.identity_id, "phone-leaver", &[]);
    let mut client = CanonicalClient::open(config).await.unwrap();
    let page = client
        .conversation_snapshot(
            &call.cid,
            serde_json::from_value(json!({"limit":100})).unwrap(),
        )
        .await
        .unwrap();
    assert!(!page.has_more && page.next_page.is_none());
    let ready: Vec<_> = page
        .items
        .into_iter()
        .filter_map(
            |item| match serde_json::from_value::<SnapshotItem>(item).unwrap() {
                SnapshotItem::Connection(c)
                    if c.session_id == SESSION
                        && c.participant_id == call.owner_participant
                        && c.state == "ready" =>
                {
                    Some(c)
                }
                _ => None,
            },
        )
        .collect();
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].connection_id, phone);
    assert_eq!(ready[0].endpoint_id, route.endpoint);
    let peer = connection_state(&transfer.reader, &call.cid, REMOTE)
        .await
        .unwrap();
    assert_eq!(peer.0, "ready");
    let revision = topology_revision(&transfer.reader, &call.cid).await;
    let leave = Request {
        operation_id: "leave-phone".into(),
        conversation_id: call.cid.clone(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(revision),
        action: Action::Leave {
            participant_id: call.owner_participant.clone(),
        },
    };
    let invites = route.phone.invites.lock().unwrap().clone();
    assert_eq!(invites.len(), 1);
    assert_eq!(route.phone.count(Method::Bye), 0);
    let outcome = client.session_command(leave.clone()).await.unwrap();
    let connect_protocol::Outcome::SessionControl(control) = &outcome else {
        panic!("missing participant-leave result")
    };
    assert_eq!(control.action, "participant-leave");
    assert_eq!(control.session.state, "active");
    assert_eq!(control.session.topology_revision, revision + 1);
    let receipt = client
        .operation_get(&leave.operation_id, conversation_scope(&call.cid))
        .await
        .unwrap();
    assert!(receipt.record_id.is_some());
    assert_eq!(state_of(&receipt), "completed");
    assert_eq!(receipt.command_type.as_deref(), Some("session.update"));
    assert_eq!(
        receipt.result,
        Some(serde_json::to_value(&outcome).unwrap())
    );
    assert!(
        route
            .phone
            .wait_for(Method::Bye, Duration::from_secs(5))
            .await
    );
    assert_eq!(*route.phone.bye_calls.lock().unwrap(), invites);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let published = host.server().service.journal_change_for_test();
            if connection_state(&transfer.reader, &call.cid, &phone)
                .await
                .is_some_and(|(state, _)| state == "retired")
            {
                break;
            }
            published.await;
        }
    })
    .await
    .expect("the exact moved phone connection never retired");
    let replay = client.session_command(leave.clone()).await.unwrap();
    assert_eq!(replay, outcome);
    let again = client
        .operation_get(&leave.operation_id, conversation_scope(&call.cid))
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(again).unwrap(),
        serde_json::to_value(receipt).unwrap()
    );
    assert_eq!(
        connection_state(&transfer.reader, &call.cid, REMOTE).await,
        Some(peer)
    );
    assert_eq!(
        state_of(&transfer.controller.status(&transfer.command).await.unwrap()),
        "completed"
    );
    client.shutdown().await.unwrap();
    close(call).await;
    host.finish().await;
    assert_eq!(*route.phone.invites.lock().unwrap(), invites, "redial");
    assert_eq!(
        *route.phone.bye_calls.lock().unwrap(),
        invites,
        "second BYE"
    );
}
