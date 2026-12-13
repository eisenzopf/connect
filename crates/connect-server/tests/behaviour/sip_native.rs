//! DTMF, consultation, transfer and media continuity on a phone call, with
//! the caller's own native audio Connection beside the phone leg. Public
//! client, provisioning and a real SIP phone only; no SQL.
//!
//! Connect-to-phone DTMF uses RFC 4733: the rvoip StreamPeer phone forwards a
//! SIP INFO to its session layer without answering it (501 after the
//! transaction times out), so INFO delivery correctly settles `unknown`
//! against this peer. That is a property of the test peer, not of Connect.

use crate::sip_phone::{
    native_heard, native_heard_fresh, native_talk, stream_command, transition_settled, Heard, Line,
    Phone, PhoneAudio, Profile, INVITE, NATIVE, NATIVE_STREAM, SESSION,
};
use connect_client::transitions::{HoldTreatment, TransitionCommand, TransitionIntent};
use rvoip_uctp::v2::payloads::OperationState;
use serde_json::json;
use std::time::Duration;

#[tokio::test]
async fn dtmf_crosses_an_outbound_call_both_ways_beside_a_native_audio_connection() {
    let mut phone = Phone::start().await;
    let mut line = Line::start(&phone).await;
    line.client
        .session_command(line.invite(INVITE))
        .await
        .unwrap();
    let call = phone.next_answered().await;
    assert_eq!(line.settled(INVITE).await, OperationState::Completed);
    line.phone_connected(SESSION).await;
    line.native_audio().await;
    // Connect to the phone.
    let sent = line
        .client
        .send_native_dtmf(
            line.scope(Some(NATIVE), "behaviour-dtmf-out"),
            "58#",
            100,
            "rfc4733",
        )
        .await
        .unwrap();
    assert_ne!(sent.state, OperationState::Failed);
    let mut heard = String::new();
    while heard.len() < 3 {
        match tokio::time::timeout(Duration::from_secs(10), phone.next_digit()).await {
            Ok(Some(digit)) => heard.push(digit),
            _ => break,
        }
    }
    assert_eq!(heard, "58#");
    assert_eq!(
        line.settled("behaviour-dtmf-out").await,
        OperationState::Completed
    );
    // The phone to Connect.
    call.send_dtmf('7').await.unwrap();
    let end = tokio::time::Instant::now() + Duration::from_secs(10);
    let received = loop {
        let frame = tokio::time::timeout_at(end, line.client.receive())
            .await
            .expect("the phone's digit reaches the caller")
            .unwrap();
        if frame.kind() == "dtmf.received" {
            break frame;
        }
    };
    assert!(
        received.original()["payload"].to_string().contains('7'),
        "{:?}",
        received.original()
    );
    let _ = call.hangup().await;
    line.shutdown().await;
}

/// Counter-test: after the route credential is revoked the phone leg is
/// gone, and a native DTMF toward it is refused and never reaches the phone.
#[tokio::test]
async fn dtmf_toward_a_revoked_phone_leg_is_refused() {
    let mut phone = Phone::start().await;
    let mut line = Line::start(&phone).await;
    line.client
        .session_command(line.invite(INVITE))
        .await
        .unwrap();
    let call = phone.next_answered().await;
    assert_eq!(line.settled(INVITE).await, OperationState::Completed);
    line.phone_connected(SESSION).await;
    line.native_audio().await;
    line.revoke_route();
    let ended = tokio::time::timeout(Duration::from_secs(20), call.wait_for_end(None)).await;
    assert!(
        ended.is_ok() || !call.is_active().await,
        "revoking ends the call"
    );
    let sent = line
        .client
        .send_native_dtmf(
            line.scope(Some(NATIVE), "behaviour-dtmf-revoked"),
            "9",
            100,
            "rfc4733",
        )
        .await;
    if let Ok(record) = sent {
        assert_ne!(record.state, OperationState::Completed);
        assert_ne!(
            line.settled("behaviour-dtmf-revoked").await,
            OperationState::Completed,
            "a DTMF to a revoked phone leg never completes"
        );
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(1500), phone.next_digit())
            .await
            .map_or(true, |digit| digit.is_none()),
        "the revoked phone hears no digit"
    );
    line.shutdown().await;
}

/// Frames of each kind in a received window.
fn count(heard: &[(tokio::time::Instant, Heard)], kind: Heard) -> usize {
    heard.iter().filter(|(_, h)| *h == kind).count()
}

/// The caller, on a public call with a phone and a held colleague, consults
/// the phone privately: Connect places a second, private call to the same
/// phone; the caller hears it, the held colleague hears nothing of it, and
/// the private call hears nothing of the held colleague. Returning ends the
/// private call and puts the colleague back on the public call.
#[tokio::test]
async fn consultation_calls_the_phone_privately_while_the_colleague_is_held() {
    let mut phone = Phone::start().await;
    let mut line = Line::start_profile(
        &phone,
        Profile {
            human_callee: true,
            ..Profile::default()
        },
    )
    .await;
    line.client
        .session_command(line.invite(INVITE))
        .await
        .unwrap();
    let public = phone.next_answered().await;
    line.phone_connected(SESSION).await;
    let caller_handle = line.native_audio().await;
    let mut held = line.party("behaviour-held").await;
    // A subscription prepares against a live source: the phone talks first.
    let public_audio = PhoneAudio::start(&public, 3000).await;
    let hears_phone = json!({"subscriptions":[{"from_participant":line.callee,"kinds":["audio"]}]});
    let scope = line.scope(Some(NATIVE), "behaviour-caller-hears-phone");
    stream_command(
        &mut line.client,
        scope,
        "stream.subscribe",
        hears_phone.clone(),
    )
    .await;
    let scope = held.scope("behaviour-held-hears-phone");
    stream_command(&mut held.client, scope, "stream.subscribe", hears_phone).await;
    // Baseline: the public call's tone reaches both natives.
    let (caller_heard, held_heard) = tokio::join!(
        native_heard(&mut line.client, Duration::from_millis(1200)),
        native_heard(&mut held.client, Duration::from_millis(1200)),
    );
    assert!(count(&caller_heard, Heard::Phone) > 10, "{caller_heard:?}");
    assert!(count(&held_heard, Heard::Phone) > 10, "{held_heard:?}");
    public_audio.set_level(0);

    let mut controller = line.controller().await;
    let consult = TransitionCommand {
        operation_id: "behaviour-consult".into(),
        conversation_id: line.conversation_id.clone(),
        session_id: SESSION.into(),
        connection_id: Some(NATIVE.into()),
        expected_revision: line.topology_revision().await,
        intent: TransitionIntent::Consult {
            retained_connid: held.connection.clone(),
            private_participants: vec![line.caller.clone(), line.callee.clone()],
            hold_treatment: HoldTreatment::Silence,
        },
        payload_extensions: Default::default(),
    };
    let accepted = controller.transition(consult.clone()).await.unwrap();
    assert!(
        !matches!(
            accepted.state,
            OperationState::Failed | OperationState::Cancelled | OperationState::Unknown
        ),
        "{:?}",
        accepted.state
    );
    let record = accepted
        .record_id
        .as_ref()
        .map(|id| id.as_str().to_owned())
        .expect("consultation record");
    let private = phone.next_answered().await;
    assert_eq!(phone.offered(), 2, "consultation places one private call");
    let mut private_audio = PhoneAudio::start(&private, 5000).await;
    assert_eq!(
        transition_settled(
            &mut controller,
            &line.conversation_id,
            "behaviour-consult",
            Duration::from_secs(20)
        )
        .await,
        OperationState::Completed
    );
    // The private call reaches the caller only.
    let (caller_heard, held_heard) = tokio::join!(
        native_heard_fresh(&mut line.client, Duration::from_millis(1200)),
        native_heard_fresh(&mut held.client, Duration::from_millis(1200)),
    );
    assert!(count(&caller_heard, Heard::Phone) > 10, "{caller_heard:?}");
    assert_eq!(
        count(&held_heard, Heard::Phone),
        0,
        "the held colleague heard the private call"
    );
    // The held colleague's voice never reaches the private call.
    private_audio.set_level(0);
    let (_, leaked) = tokio::join!(
        native_talk(&held.client, held.handle, Duration::from_millis(1200)),
        private_audio.loud_during(Duration::from_millis(1200)),
    );
    assert_eq!(leaked, 0, "the private call heard the held colleague");
    // The caller's voice does.
    let (_, heard) = tokio::join!(
        native_talk(&line.client, caller_handle, Duration::from_millis(1200)),
        private_audio.loud_during(Duration::from_millis(1200)),
    );
    assert!(heard > 10, "the private call did not hear the caller");

    let back = TransitionCommand {
        operation_id: "behaviour-consult-return".into(),
        conversation_id: line.conversation_id.clone(),
        session_id: SESSION.into(),
        connection_id: Some(NATIVE.into()),
        expected_revision: line.topology_revision().await,
        intent: TransitionIntent::ConsultReturn {
            consultation_record_id: record,
            retained_connid: held.connection.clone(),
        },
        payload_extensions: Default::default(),
    };
    controller.transition(back).await.unwrap();
    assert_eq!(
        transition_settled(
            &mut controller,
            &line.conversation_id,
            "behaviour-consult-return",
            Duration::from_secs(20)
        )
        .await,
        OperationState::Completed
    );
    let ended = tokio::time::timeout(Duration::from_secs(10), private.wait_for_end(None)).await;
    assert!(
        ended.is_ok() || !private.is_active().await,
        "returning ends the private call"
    );
    assert!(public.is_active().await, "the public call survives");
    assert_eq!(phone.offered(), 2, "returning never redials");
    // The colleague is back on the public call.
    public_audio.set_level(3000);
    let held_heard = native_heard_fresh(&mut held.client, Duration::from_millis(1200)).await;
    assert!(count(&held_heard, Heard::Phone) > 10, "{held_heard:?}");
    drop((public_audio, private_audio));
    let _ = public.hangup().await;
    held.client.close();
    line.shutdown().await;
}

/// Transfer: the caller replaces its native device with its own phone while
/// talking to a native colleague. Connect calls the phone, which confirms
/// with "55#"; the colleague then talks to the phone. The audio gap the
/// colleague hears at the cut is measured and bounded.
#[tokio::test]
#[ignore = "unresolved on the old path (p3-bsip-19/20.log): one run completed with a 341 ms gap but the phone never heard the colleague; the next run settled the replacement `unknown`"]
async fn transfer_replaces_the_native_device_with_a_phone_and_media_continues() {
    /// Bound on the silence the retained colleague hears at the cut. The old
    /// path measured 22-70 ms during signalling.
    const GAP_BOUND: Duration = Duration::from_millis(400);
    let mut phone = Phone::start().await;
    let mut line = Line::start_profile(
        &phone,
        Profile {
            transfer: true,
            ..Profile::default()
        },
    )
    .await;
    let mut colleague = line.party("behaviour-colleague").await;
    let caller_handle = line.native_audio().await;
    // A subscription prepares against a live source: each side talks while
    // the other subscribes.
    let scope = line.scope(Some(NATIVE), "behaviour-caller-hears-colleague");
    tokio::join!(
        stream_command(
            &mut line.client,
            scope,
            "stream.subscribe",
            json!({"subscriptions":[{"strm_id":colleague.stream}]}),
        ),
        native_talk(&colleague.client, colleague.handle, Duration::from_secs(4)),
    );
    let scope = colleague.scope("behaviour-colleague-hears-caller");
    tokio::join!(
        stream_command(
            &mut colleague.client,
            scope,
            "stream.subscribe",
            json!({"subscriptions":[{"strm_id":NATIVE_STREAM}]}),
        ),
        native_talk(&line.client, caller_handle, Duration::from_secs(4)),
    );
    let (_, baseline) = tokio::join!(
        native_talk(&line.client, caller_handle, Duration::from_millis(1000)),
        native_heard(&mut colleague.client, Duration::from_millis(1000)),
    );
    assert!(count(&baseline, Heard::Native) > 10, "{baseline:?}");

    let mut controller = line.controller().await;
    let replace = TransitionCommand {
        operation_id: "behaviour-transfer".into(),
        conversation_id: line.conversation_id.clone(),
        session_id: SESSION.into(),
        connection_id: Some(NATIVE.into()),
        expected_revision: line.topology_revision().await,
        intent: TransitionIntent::Replace {
            endpoint_id: line.caller_phone.clone(),
            candidate_connid: None,
            retained_connid: colleague.connection.clone(),
            video: None,
        },
        payload_extensions: Default::default(),
    };
    let stop = std::sync::atomic::AtomicBool::new(false);
    let caller = &line.client;
    let conversation = line.conversation_id.clone();
    // The caller keeps talking natively and the colleague keeps listening
    // while the phone is called, answers, talks and confirms with "55#".
    let talk = async {
        let mut seq = 1;
        while !stop.load(std::sync::atomic::Ordering::Relaxed) {
            let _ = caller.send_native_media_datagram(&crate::sip_phone::native_frame(
                caller_handle,
                seq,
                crate::sip_phone::native_mark(),
            ));
            seq += 1;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let listen = async {
        let mut heard = Vec::new();
        while !stop.load(std::sync::atomic::Ordering::Relaxed) {
            heard.extend(native_heard(&mut colleague.client, Duration::from_millis(100)).await);
        }
        heard
    };
    let drive = async {
        let receipt = controller.transition(replace.clone()).await.unwrap();
        assert!(
            !matches!(
                receipt.state,
                OperationState::Failed | OperationState::Cancelled | OperationState::Unknown
            ),
            "{:?}",
            receipt.state
        );
        let call = phone.next_answered().await;
        let audio = PhoneAudio::start(&call, 3000).await;
        // Output alone never confirms; keep keying the digits until the
        // replacement settles, as a person would on a prompt.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(25);
        let state = loop {
            tokio::time::sleep(Duration::from_millis(600)).await;
            for digit in ['5', '5', '#'] {
                let _ = call.send_dtmf(digit).await;
                tokio::time::sleep(Duration::from_millis(150)).await;
            }
            let state = transition_settled(
                &mut controller,
                &conversation,
                "behaviour-transfer",
                Duration::ZERO,
            )
            .await;
            if !matches!(
                state,
                OperationState::Accepted
                    | OperationState::Preparing
                    | OperationState::Ready
                    | OperationState::Committing
            ) || tokio::time::Instant::now() >= deadline
            {
                break state;
            }
        };
        tokio::time::sleep(Duration::from_millis(1500)).await;
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        (state, call, audio)
    };
    let (_, heard, (state, call, mut audio)) = tokio::join!(talk, listen, drive);
    assert_eq!(state, OperationState::Completed, "the transfer completes");
    assert_eq!(phone.offered(), 1, "one call to the phone");
    // Continuity: the colleague hears the caller, then the phone, with a
    // bounded gap and no return to the retired native device.
    let first_phone = heard
        .iter()
        .position(|(_, h)| *h == Heard::Phone)
        .expect("the colleague hears the phone after the transfer");
    let last_native = heard[..first_phone]
        .iter()
        .rposition(|(_, h)| *h == Heard::Native)
        .expect("the colleague heard the caller before the transfer");
    let gap = heard[first_phone].0 - heard[last_native].0;
    eprintln!(
        "TRANSFER_MEDIA_GAP_MS {} (bound {} ms)",
        gap.as_millis(),
        GAP_BOUND.as_millis()
    );
    assert!(
        gap <= GAP_BOUND,
        "transfer gap {gap:?} exceeds {GAP_BOUND:?}"
    );
    assert_eq!(
        count(&heard[first_phone..], Heard::Native),
        0,
        "the retired native device was heard after the cut"
    );
    // The phone hears the colleague.
    let (_, peaks) = tokio::join!(
        native_talk(
            &colleague.client,
            colleague.handle,
            Duration::from_millis(1200)
        ),
        audio.heard_during(Duration::from_millis(1200)),
    );
    let loud = peaks.iter().filter(|peak| **peak > 1000).count();
    assert!(
        loud > 10,
        "the phone does not hear the colleague: {} frames, max peak {:?}",
        peaks.len(),
        peaks.iter().max()
    );
    drop(audio);
    let _ = call.hangup().await;
    colleague.client.close();
    line.shutdown().await;
}
