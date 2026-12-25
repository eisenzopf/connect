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
    assert!(!isolated(store, &renewed) && speaks(store, &renewed));
    assert!(hears(store, &renewed, caller) && hears(store, caller, &renewed));
    assert!(!hears(store, &renewed, bystander) && !hears(store, bystander, &renewed));
    store.revoke(&admin, &next).unwrap();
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

/// The request of a new device that wants to go on with this person's call.
fn place_on_a_new_device(
    f: &Fixture,
    request: &PeerAuthorityRequest,
    device: &NativeMediaOrigin,
    other: &NativeMediaOrigin,
) -> (PeerAuthorityRequest, crate::RuntimeReplacement) {
    let store = &f.store;
    let actor = store.revalidate(&request.credentials[0]).unwrap();
    let metadata = store.credential_metadata(&f.keys[2]).unwrap();
    let endpoint = store
        .endpoint_directory()
        .unwrap()
        .verified(&f.endpoints[2])
        .unwrap();
    let mut may_move = actor.scope.clone();
    may_move.operations.push("connection.replace".into());
    let controller = store
        .issue(&actor.identity_id, may_move, crate::now() + 300)
        .unwrap()
        .id;
    let target = crate::RuntimeTarget {
        runtime_connection_id: "another-device".into(),
        endpoint: f.endpoints[2].clone(),
        endpoint_revision: endpoint.revision,
        device: endpoint.device.clone(),
        route_owner: endpoint.route_owner.clone(),
        transport: endpoint.transport.clone(),
        generation: Some(endpoint),
        controller,
        controller_witness: None,
        expires_at: crate::now() + 40,
    };
    let people = |id: &str| store.revalidate(id).unwrap().identity_id;
    let original = crate::RuntimeReplacement {
        tenant: metadata.tenant_id,
        owner: actor.identity_id.clone(),
        durable_keys: metadata.durable_keys.unwrap(),
        operation: "move".into(),
        record: "original".into(),
        conversation: device.conversation_id().into(),
        session: device.session_id().into(),
        source: device.connection_id().into(),
        retained: other.connection_id().into(),
        candidate: None,
        participant: device.participant_id().into(),
        epoch: device.membership_epoch(),
        initiator: people(&f.keys[0]),
        retained_owner: people(&f.keys[1]),
        target: Some(target),
    };
    let mut asks = request.clone();
    asks.command =
        PeerCommand::NativeConnectionOffer(connect_protocol::connection_control::OfferIntent {
            operation_id: "move".into(),
            conversation_id: original.conversation.clone(),
            session_id: original.session.clone(),
            connection_id: "replacement_original".into(),
            by_participant: Some(original.participant.clone()),
            expected_revision: Some(0),
            offer: json!({"substrate":"quic","replacement_preparation":{
            "profile":"connect-replacement-preparation-v1","operation_record_id":"original"}}),
        });
    (asks, original)
}

#[tokio::test]
async fn a_waiting_device_gets_no_place_on_another_device_until_it_has_the_call() {
    let (f, offers, request) = call_with_a_prepared_agent().await;
    let store = &f.store;
    let _watch = store.start_media_authorization_watcher().unwrap();
    let people: Vec<_> = offers.iter().map(|o| o.origin().clone()).collect();
    let [first, caller, agent, bystander] = &people[..] else {
        unreachable!()
    };
    let (asks, original) = place_on_a_new_device(&f, &request, agent, caller);
    let wait = AuthorityWait::new(Duration::from_secs(2));
    let refused = store.admit_runtime_peer(&asks, &wait, &original);
    assert_eq!(refused.err().unwrap().code, "forbidden", "it still waits");

    let sources = [first, caller, agent, bystander].map(Arc::clone);
    let handoff = admit(&f, &sources, 0, "direct", |_| true);
    complete(&f, &sources, &handoff, None, 1);
    let (asks, original) = place_on_a_new_device(&f, &request, agent, caller);
    let placed = store.admit_runtime_peer(&asks, &wait, &original).unwrap();
    assert!(placed.current());
}
