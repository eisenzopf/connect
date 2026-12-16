#![allow(clippy::unwrap_used)]
use super::*;
use serde_json::json;

/// Give the Store fixture the same authenticated voice fields as custody::admit.
/// The IDs and current members are supplied by the installation under test.
pub(crate) fn test_capture(owner: &str, tenant: &str, capture: &mut Capture<'_>) -> String {
    let source = &mut capture.source;
    source.binding = json!({"account_reference":source.account_reference,"route_owner_id":owner});
    let caller = "+15555550111";
    capture.payload = json!({"kind":"voice","provider_id":capture.provider_id,"assistant_id":"assistant","phone_number_id":"telephone","caller":caller,"created_at":50});
    for candidate in &mut capture.candidates {
        let v = &candidate.view;
        candidate.source = json!({
            "ingress":{"id":v.route_id,"conversation_id":v.conversation_id,"policy":{
                "endpoint_id":v.endpoint_id,"endpoint_credential_id":"phone-grant",
                "route_credential_id":source.credential_id,"route_reference":source.account_reference,
                "provider":source.provider,"assistant_id":"assistant","assistant_endpoint_id":"assistant-endpoint",
                "assistant_credential_id":"assistant-grant","phone_number_id":"telephone","timeout_seconds":30}},
            "binding":{
                "route_owner_id":owner,
                "caller":{"participant_id":"peer","conversation_id":v.conversation_id,"identity_id":owner,
                    "kind":"ai","role":"participant","membership_epoch":1,"active":true,"removal_reason":null},
                "target":{"participant_id":v.participant_id,"conversation_id":v.conversation_id,
                    "identity_id":candidate.identity_id,"membership_epoch":v.membership_epoch,"active":true,
                    "kind":"external","role":"participant","removal_reason":null},
                "endpoint":{"id":v.endpoint_id,"tenant_id":tenant,"identity_id":candidate.identity_id,"address":caller},
                "assistant":{"id":"assistant-endpoint","tenant_id":tenant,"identity_id":owner}
            },
            "since":45
        });
        *candidate = candidate.clone().seal().unwrap();
    }
    capture.candidates.sort_by(|a, b| a.view.id.cmp(&b.view.id));
    let event = json!({"resource":capture.payload,"state":"in-progress","verification":"authenticated_response","control_url":null,"ended_reason":null});
    digest(encoded(&event).unwrap().as_bytes())
}

fn actor() -> Actor {
    Actor {
        identity_id: "owner".into(),
        credential_id: "grant".into(),
        scope: crate::Scope::operator(),
        expires_at: 200,
    }
}
fn new(provider_id: &str, event_id: &str, identities: &[&str]) -> NewCapture {
    let mut capture = Capture {
        source: Source {
            kind: IncomingContactKind::Voice,
            provider: "voice",
            account_reference: "line",
            credential_id: "grant",
            binding: Value::Null,
        },
        provider_id,
        event_id,
        event_digest: "",
        payload: Value::Null,
        candidates: identities
            .iter()
            .enumerate()
            .map(|(n, identity)| Candidate {
                view: IncomingContactCandidate {
                    id: String::new(),
                    route_id: format!("route-{n}"),
                    conversation_id: format!("room-{n}"),
                    endpoint_id: format!("endpoint-{n}"),
                    participant_id: format!("member-{n}"),
                    membership_epoch: 2,
                },
                identity_id: (*identity).to_owned(),
                source: Value::Null,
            })
            .collect(),
        reason: IncomingContactReason::Routed,
    };
    let event_digest = test_capture("owner", "tenant", &mut capture);
    let namespace = digest(
        encoded(&(
            IncomingContactKind::Voice,
            "voice",
            "line",
            "tenant",
            "owner",
        ))
        .unwrap()
        .as_bytes(),
    );
    let resource = format!(
        "icr_{}",
        digest(encoded(&(&namespace, provider_id)).unwrap().as_bytes())
    );
    let payload = encoded(&capture.payload).unwrap();
    let content = digest(payload.as_bytes());
    let id = format!(
        "ich_{}",
        digest(encoded(&(&resource, &content)).unwrap().as_bytes())
    );
    NewCapture {
        channel: IncomingContactKind::Voice,
        namespace,
        tenant: "tenant".into(),
        owner: "owner".into(),
        credential: "grant".into(),
        provider: "voice".into(),
        provider_id: provider_id.into(),
        binding: encoded(&capture.source.binding).unwrap(),
        event_id: event_id.into(),
        event_digest,
        resource,
        id,
        payload,
        content,
        reason: if identities.len() > 1 {
            "ambiguous_route"
        } else {
            "routed"
        }
        .into(),
        candidates: capture.candidates,
        at: 100,
    }
}
fn session(n: &NewCapture, candidate: &Candidate) -> String {
    format!(
        "pinsession_{}",
        digest(
            format!(
                "{}\0voice\0line\0owner\0{}",
                candidate.view.route_id, n.provider_id
            )
            .as_bytes()
        )
    )
}

#[test]
fn mounted_contact_retries_cannot_rebase_a_frozen_pair_or_leak_a_page() {
    let mut state = State::default();
    let mut delta = Delta::default();
    let first = new("one", "event-1", &["phone", "other"]);
    let id = delta.capture(&state, first.clone(), 3).unwrap();
    assert!(state.hold(&id).is_none());
    assert_eq!(delta.capture(&state, first.clone(), 3).unwrap(), id);
    assert!(delta
        .receipt(&state, &first.namespace, "event-1", "crossed")
        .is_err());
    let narrowed = new("one", "event-2", &["phone"]);
    assert_eq!(
        delta.capture(&state, narrowed.clone(), 3).unwrap_err().code,
        "capacity-exceeded"
    );
    assert_eq!(delta.events().len(), 1);
    assert_eq!(delta.capture(&state, narrowed, 4).unwrap(), id);
    assert_eq!(delta.hold(&state, &id).unwrap().candidates.len(), 2);
    let second = delta
        .capture(&state, new("two", "event-3", &["phone"]), 7)
        .unwrap();
    let mut recovered = State::default();
    for e in delta.events() {
        let replay = serde_json::from_slice(&serde_json::to_vec(e).unwrap()).unwrap();
        recovered.apply(replay).unwrap();
        assert!(recovered.apply(e.clone()).is_err());
    }
    state.publish(delta);
    let mut restricted = actor();
    restricted.scope.recipients = vec!["phone".into()];
    for committed in [&state, &recovered] {
        let all = committed.list(&actor(), "tenant", 0, 32).unwrap();
        assert_eq!(
            all,
            vec![
                (POSITION_BASE + 1, id.clone()),
                (POSITION_BASE + 2, second.clone())
            ]
        );
        assert_eq!(
            committed.list(&restricted, "tenant", 0, 1).unwrap(),
            all[1..]
        );
        assert_eq!(
            committed.list(&actor(), "tenant", all[0].0, 1).unwrap(),
            all[1..]
        );
        assert!(committed
            .list(&actor(), "other-tenant", 0, 32)
            .unwrap()
            .is_empty());
        let view = committed.hold(&id).unwrap().view().unwrap();
        assert_eq!(view.candidates.len(), 2);
        assert_eq!(view.reason, IncomingContactReason::AmbiguousRoute);
        assert!(!encoded(&view).unwrap().contains("+15555550111"));
    }
}

#[test]
fn mounted_decision_names_the_original_candidate_and_session_on_recovery() {
    let mut base = State::default();
    let mut delta = Delta::default();
    let n = new("call", "event", &["phone", "other"]);
    let id = delta.capture(&base, n.clone(), 3).unwrap();
    let chosen = &n.candidates[1];
    let sid = session(&n, chosen);
    let intent = encoded(&(&id, 0, &chosen.view.id)).unwrap();
    let mut crossed = chosen.clone();
    crossed.view.membership_epoch += 1;
    let mut restricted = actor();
    restricted.scope.recipients = vec!["phone".into()];
    for (issuer, candidate, selected) in [
        (restricted, chosen, sid.as_str()),
        (actor(), &crossed, sid.as_str()),
        (actor(), chosen, "wrong-session"),
    ] {
        assert!(delta
            .decide(
                &base,
                &id,
                &issuer,
                "accept",
                RESOLVE,
                &intent,
                Some((candidate, "pvoice_control", selected)),
                110,
                3
            )
            .is_err());
    }
    let selected = delta
        .decide(
            &base,
            &id,
            &actor(),
            "accept",
            RESOLVE,
            &intent,
            Some((chosen, "pvoice_control", &sid)),
            110,
            3,
        )
        .unwrap();
    assert_eq!(selected.state, IncomingContactState::Resolved);
    assert_eq!(
        selected.decision.as_ref().unwrap().session_id,
        Some(sid.clone())
    );
    let refused = encoded(&(&id, 0, "declined")).unwrap();
    assert!(delta
        .decide(
            &base,
            &id,
            &actor(),
            "reject",
            REJECT,
            &refused,
            None,
            111,
            3
        )
        .is_err());
    assert_eq!(delta.events().len(), 2);
    let delivery = &delta.events()[1];
    assert_eq!(delivery.room(), chosen.view.conversation_id);
    assert_eq!(
        delivery.binding(),
        Some((chosen.view.route_id.as_str(), "call", sid.as_str()))
    );
    assert_eq!(delivery.call(), Some("pvoice_control"));
    let mut restored = State::default();
    assert!(restored.apply(delivery.clone()).is_err());
    restored.apply(delta.events()[0].clone()).unwrap();
    let mut crossed = delivery.clone();
    crossed.room = n.candidates[0].view.conversation_id.clone();
    assert!(restored.apply(crossed).is_err());
    restored.apply(delivery.clone()).unwrap();
    assert!(restored.apply(delivery.clone()).is_err());
    base.publish(delta);
    for state in [&base, &restored] {
        assert_eq!(state.hold(&id).unwrap().view().unwrap(), selected);
        assert!(state
            .replay("tenant", "owner", "accept", RESOLVE, &intent)
            .unwrap());
        assert!(state
            .replay("tenant", "owner", "accept", REJECT, &refused)
            .is_err());
        assert!(state
            .replay("tenant", "owner", "accept", RESOLVE, &refused)
            .is_err());
        assert!(!state
            .replay("tenant", "different", "accept", RESOLVE, &intent)
            .unwrap());
    }
}

#[test]
fn mounted_admission_checks_derivations_and_never_delivers_conflicting_content() {
    let mut state = State::default();
    let original = new("call", "one", &["phone"]);
    let mut delta = Delta::default();
    delta.capture(&state, original.clone(), 3).unwrap();
    let event = delta.events()[0].clone();
    for field in [
        "namespace",
        "resource",
        "content",
        "id",
        "payload",
        "binding",
        "event_digest",
    ] {
        let mut bad = serde_json::to_value(&event).unwrap();
        bad["change"]["original"][field] = json!("forged");
        assert!(
            state.apply(serde_json::from_value(bad).unwrap()).is_err(),
            "{field}"
        );
        assert!(state.hold(&original.id).is_none());
    }
    let mut forged = event.clone();
    let Change::Capture { original: bad } = &mut forged.change else {
        unreachable!()
    };
    bad.candidates[0].source["binding"]["target"]["membership_epoch"] = json!(999);
    bad.candidates[0] = bad.candidates[0].clone().seal().unwrap();
    assert!(state.apply(forged).is_err());
    state.publish(delta);
    let mut changed = new("call", "two", &["phone"]);
    let mut payload: Value = serde_json::from_str(&changed.payload).unwrap();
    payload["created_at"] = json!(51);
    changed.payload = encoded(&payload).unwrap();
    changed.content = digest(changed.payload.as_bytes());
    changed.event_digest = digest(b"changed");
    changed.id = format!(
        "ich_{}",
        digest(
            encoded(&(&changed.resource, &changed.content))
                .unwrap()
                .as_bytes()
        )
    );
    let mut pending = Delta::default();
    assert!(pending.capture(&state, changed.clone(), 5).is_err());
    changed.reason = "resource_conflict".into();
    let hold = pending.capture(&state, changed.clone(), 5).unwrap();
    let candidate = &changed.candidates[0];
    let intent = encoded(&(&hold, 0, &candidate.view.id)).unwrap();
    assert!(pending
        .decide(
            &state,
            &hold,
            &actor(),
            "resolve",
            RESOLVE,
            &intent,
            Some((candidate, "call", &session(&changed, candidate))),
            111,
            5
        )
        .is_err());
    let refusal = encoded(&(&hold, 0, "decline")).unwrap();
    assert!(pending
        .decide(
            &state,
            &hold,
            &actor(),
            "reject",
            REJECT,
            &refusal,
            None,
            200,
            5
        )
        .is_err());
    let rejected = pending
        .decide(
            &state,
            &hold,
            &actor(),
            "reject",
            REJECT,
            &refusal,
            None,
            112,
            5,
        )
        .unwrap();
    assert_eq!(rejected.state, IncomingContactState::Rejected);
    drop(pending);
    assert!(state.hold(&hold).is_none());
    assert!(!state
        .replay("tenant", "owner", "reject", REJECT, &refusal)
        .unwrap());
}

#[test]
fn automatic_voice_binding_requires_the_original_route_credential_and_reserved_operation() {
    let base = State::default();
    let n = new("call", "one", &["phone"]);
    let mut d = Delta::default();
    let id = d.capture(&base, n.clone(), 3).unwrap();
    let candidate = &n.candidates[0];
    let sid = session(&n, candidate);
    let op = format!("icvoice_{}", digest(id.as_bytes()));
    let intent =
        encoded(&json!({"contact_id":id,"expected_revision":0,"candidate_id":candidate.view.id}))
            .unwrap();
    let mut other = actor();
    other.credential_id = "another".into();
    for (issuer, operation) in [(other, op.as_str()), (actor(), "crossed")] {
        assert!(d
            .decide(
                &base,
                &id,
                &issuer,
                operation,
                AUTO,
                &intent,
                Some((candidate, "call", &sid)),
                101,
                3
            )
            .is_err());
    }
    let bound = d
        .decide(
            &base,
            &id,
            &actor(),
            &op,
            AUTO,
            &intent,
            Some((candidate, "call", &sid)),
            101,
            3,
        )
        .unwrap();
    assert_eq!(bound.state, IncomingContactState::Resolved);
    assert_eq!(d.events().len(), 2);
}
