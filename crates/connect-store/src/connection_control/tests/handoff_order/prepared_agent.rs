//! An agent opens an isolated connection in advance and then gets the call
//! from it. Only the confirmed handoff ends the isolation, and from then on
//! their device does what any other device in a call does.
use super::*;
use crate::{AuthorityWait, PeerAuthorityRequest, PeerCommand};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use std::{collections::BTreeMap, time::Duration};

/// Three people in one call, and an agent whose device waits for a handoff.
async fn call_with_a_prepared_agent(
) -> (Fixture, Vec<crate::SessionOfferLease>, PeerAuthorityRequest) {
    call_with_waiting_devices(&[2]).await
}

/// The same call. Each of `waiting` is on a device that waits for a handoff;
/// the request returned is that of the third person.
async fn call_with_waiting_devices(
    waiting: &[usize],
) -> (Fixture, Vec<crate::SessionOfferLease>, PeerAuthorityRequest) {
    let mut f = Fixture::new();
    for index in 0..4 {
        handoff_preparation::grant(&mut f, index);
        let key = &f.keys[index];
        let mut operations = f.store.revalidate(key).unwrap().scope.operations;
        operations.extend(["operation.cancel", "dtmf.send", "dtmf.receive"].map(str::to_owned));
        f.set_operations(key, &operations);
    }
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    let prepared = handoff_preparation::request(&f, 2);
    let mut offers = Vec::new();
    for index in 0..4 {
        let request = match index {
            2 => prepared.clone(),
            other if waiting.contains(&other) => handoff_preparation::request(&f, other),
            _ => f.native_request_for(index, 600, &format!("call-{index}")),
        };
        offers.push(f.signed_consultation_offer(index, &request).await);
    }
    f.engage_session();
    (f, offers, prepared)
}

fn audio(
    to: &NativeMediaOrigin,
    from: Option<&NativeMediaOrigin>,
) -> crate::EstablishedRtpFootprint {
    assert_ne!(
        from.map(|from| from.connection_id()),
        Some(to.connection_id())
    );
    let audio = BTreeSet::from([crate::EstablishedRtpFormat::new("audio", "opus").unwrap()]);
    crate::EstablishedRtpFootprint {
        target: audio.clone(),
        source: from.map(|_| audio),
    }
}

/// Whether this device may send its own sound into the call.
fn speaks(store: &Store, person: &NativeMediaOrigin) -> bool {
    store
        .try_install_native_selected_rtp(person, None, &audio(person, None), |_| Ok(()))
        .is_ok_and(|route| route.admit().is_ok())
}

fn tones_pass(store: &Store, from: &NativeMediaOrigin, to: &NativeMediaOrigin) -> bool {
    let db = store.connection().unwrap();
    store.native_dtmf_pair_at(&db, from, to).is_ok()
}

fn isolated(store: &Store, person: &NativeMediaOrigin) -> bool {
    let read = store.try_native_media_read(person, None).unwrap();
    read.target().handoff_preparation
}

/// Give this device's signing key to a fresh credential.
fn next_credential(f: &Fixture, request: &PeerAuthorityRequest) -> String {
    let store = &f.store;
    let old = request.credentials.last().unwrap();
    let actor = store.revalidate(old).unwrap();
    let next = store
        .issue(&actor.identity_id, actor.scope.clone(), crate::now() + 900)
        .unwrap()
        .id;
    let key = store
        .resolve_peer_signing_key(old, "tnt_default", &request.key_id, &request.algorithm)
        .unwrap();
    let command = ProvisioningCommand::SigningKey {
        operation_id: "the-new-agent-renews".into(),
        identity_id: actor.identity_id,
        credential_id: next.clone(),
        device_id: request.device.id.clone(),
        key_id: request.key_id.clone(),
        algorithm: SigningAlgorithm::EdDSA,
        public_key: URL_SAFE_NO_PAD.encode(key.public_key),
        not_before: key.not_before,
        expires_at: key.expires_at,
        expected_revision: Some(0),
    };
    store.execute_provisioning(&f.admin, command).unwrap();
    next
}

/// Every step of a new login: the routes of this device move to the new
/// credential together, or the whole login is refused.
fn renew(
    f: &Fixture,
    request: &PeerAuthorityRequest,
    device: &Arc<NativeMediaOrigin>,
    routes: &[[Option<&Arc<NativeMediaOrigin>>; 2]],
    next: &str,
    id: &str,
) -> connect_protocol::Result<Arc<NativeMediaOrigin>> {
    let store = &f.store;
    let mut request = request.clone();
    request.command = PeerCommand::Binding;
    request.credentials.push(next.into());
    let wait = AuthorityWait::new(Duration::from_secs(2));
    let own = std::slice::from_ref(device);
    let (proof, plan) = store.admit_native_credential_refresh(&request, own, &wait)?;
    let renewed = plan.targets()[0].next().clone();
    let attempt = store.prepare_native_credential_refresh(&plan, &proof, id)?;
    let mut staged = Vec::new();
    for [to, from] in routes {
        // An empty place is the device itself, under its new credential.
        let to = to.unwrap_or(&renewed);
        let from = match from {
            Some(from) if Arc::ptr_eq(from, device) => Some(&renewed),
            from => *from,
        };
        let formats = audio(to, from.map(Arc::as_ref));
        let route = store.stage_native_credential_selected_rtp(
            &plan,
            &attempt,
            &proof,
            to,
            from,
            &formats,
            |_| Ok(()),
        );
        match route {
            Ok(route) => staged.push(route.expect("both may speak and listen")),
            Err(error) => {
                store.record_native_credential_refresh_stopped(&attempt, false)?;
                return Err(error);
            }
        }
    }
    store.begin_native_credential_refresh(&attempt, &plan, &proof)?;
    let applied = attempt.applied(BTreeMap::from([(
        device.offer_record_id().into(),
        renewed.credential_epoch() + 1,
    )]))?;
    store.record_native_credential_refresh_applied(&applied)?;
    drop((proof, plan));
    assert!(staged.iter().all(|route| route.admit().is_ok()));
    Ok(renewed)
}

#[tokio::test]
async fn an_agent_who_got_the_call_directly_renews_their_login_and_keeps_the_call() {
    let (f, offers, request) = call_with_a_prepared_agent().await;
    let store = &f.store;
    let _watch = store.start_media_authorization_watcher().unwrap();
    let people: Vec<_> = offers.iter().map(|o| o.origin().clone()).collect();
    let [first, caller, agent, bystander] = &people[..] else {
        unreachable!()
    };
    let next = next_credential(&f, &request);
    let own = [None, None];
    let refused = renew(&f, &request, agent, &[own], &next, "too-early");
    assert_eq!(refused.unwrap_err().code, "forbidden", "still isolated");

    let sources = [first, caller, agent, bystander].map(Arc::clone);
    let handoff = admit(&f, &sources, 0, "direct", |_| true);
    let talking = [[caller, agent], [agent, caller]];
    let before = complete_with(&f, &sources, &handoff, None, 1, &talking);
    let routes = [own, [None, Some(caller)], [Some(caller), Some(agent)]];
    let renewed = renew(&f, &request, agent, &routes, &next, "renewal").unwrap();
    assert_eq!(renewed.credential_epoch(), 1);
    assert!(
        before.iter().all(|route| route.admit().is_err()),
        "old login"
    );

    // The old login is withdrawn, and the call goes on without it.
    let admin = store.revalidate(&f.admin).unwrap();
    store.revoke(&admin, &request.credentials[0]).unwrap();
    assert!(
        !agent.handoff_credential_fenced(),
        "captured before renewal"
    );
    assert!(!renewed.handoff_credential_fenced());
    assert!(!isolated(store, &renewed) && speaks(store, &renewed));
    assert!(hears(store, &renewed, caller) && hears(store, caller, &renewed));
    assert!(!hears(store, &renewed, bystander) && !hears(store, bystander, &renewed));
    store.revoke(&admin, &next).unwrap();
    assert!(
        agent.handoff_credential_fenced(),
        "late cut sees the current signer"
    );
    assert!(renewed.handoff_credential_fenced());
    assert!(!hears(store, caller, &renewed), "the new login ended too");
}

#[tokio::test]
async fn only_the_confirmed_handoff_ends_the_isolation_of_a_prepared_device() {
    let (f, offers, _) = call_with_a_prepared_agent().await;
    let store = &f.store;
    let _watch = store.start_media_authorization_watcher().unwrap();
    let people: Vec<_> = offers.iter().map(|o| o.origin().clone()).collect();
    let [first, caller, agent, bystander] = &people[..] else {
        unreachable!()
    };
    let waits = |moment: &str| {
        assert!(isolated(store, agent) && !speaks(store, agent), "{moment}");
        for other in [first, caller, bystander] {
            for (from, to) in [(agent, other), (other, agent)] {
                assert!(!hears(store, to, from), "{moment}: sound");
                assert!(!tones_pass(store, from, to), "{moment}: key tones");
            }
        }
    };
    waits("nobody asked for a handoff");
    let sources = [first, caller, agent, bystander].map(Arc::clone);
    // The first one is cancelled before it starts.
    let draws = std::cell::Cell::new(0);
    let handoff = admit(&f, &sources, 0, "direct", |_| {
        waits("accepted");
        draws.replace(draws.get() + 1) == 1
    });
    waits("one cancelled, another accepted");
    let started = || waits("started, and its outcome is unknown");
    complete_watched(&f, &sources, &handoff, None, 1, &[], started);

    assert!(!isolated(store, agent) && speaks(store, agent));
    for (from, to) in [(agent, caller), (caller, agent)] {
        assert!(hears(store, to, from), "a new subscription");
        assert!(tones_pass(store, from, to), "key tones");
    }
    // Being in the call opens nothing towards people the handoff left out.
    for (from, to) in [(agent, bystander), (bystander, agent), (first, agent)] {
        assert!(!hears(store, to, from) && !tones_pass(store, from, to));
    }
    assert!(!isolated(store, caller) && !isolated(store, bystander));
}

#[tokio::test]
async fn a_colleague_whose_device_still_waits_stays_isolated_when_another_agent_gets_the_call() {
    let (f, offers, _) = call_with_waiting_devices(&[2, 3]).await;
    let store = &f.store;
    let _watch = store.start_media_authorization_watcher().unwrap();
    let people: Vec<_> = offers.iter().map(|o| o.origin().clone()).collect();
    let [first, caller, agent, colleague] = &people[..] else {
        unreachable!()
    };
    let waits = |moment: &str| {
        assert!(
            isolated(store, colleague) && !speaks(store, colleague),
            "{moment}"
        );
        for other in [first, caller, agent] {
            for (from, to) in [(colleague, other), (other, colleague)] {
                assert!(!hears(store, to, from), "{moment}: sound");
                assert!(!tones_pass(store, from, to), "{moment}: key tones");
            }
        }
    };
    waits("both wait");
    assert!(isolated(store, agent));
    let sources = [first, caller, agent, colleague].map(Arc::clone);
    let handoff = admit(&f, &sources, 0, "direct", |_| true);
    complete(&f, &sources, &handoff, None, 1);
    assert!(!isolated(store, agent) && hears(store, agent, caller));
    waits("the other agent got the call");
}
