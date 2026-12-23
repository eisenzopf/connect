#![allow(clippy::unwrap_used)]
use super::*;

fn admission() -> Admission {
    let member = |identity: &str, kind| MemberView {
        participant_id: format!("participant-{identity}"),
        conversation_id: "room".into(),
        identity_id: identity.into(),
        kind,
        role: "participant".into(),
        membership_epoch: 2,
        active: true,
        removal_reason: None,
    };
    let caller = member("speaker", connect_protocol::provisioning::IdentityKind::Ai);
    let target = member(
        "callee",
        connect_protocol::provisioning::IdentityKind::External,
    );
    let request = session_control::Request {
        operation_id: "invite".into(),
        session_id: "voice".into(),
        conversation_id: "room".into(),
        by_participant: Some(caller.participant_id.clone()),
        expected_revision: None,
        action: session_control::Action::Invite {
            participants: vec![target.participant_id.clone()],
            medium: "voice".into(),
            intent: "call".into(),
            capabilities: serde_json::json!({"audio":["g.711-mu"]}),
        },
    };
    Admission {
        source: Source {
            invitation_record_id: "original".into(),
            request,
            endpoint_id: "phone".into(),
            endpoint_revision: 1,
            device_id: "phone-device".into(),
            device_kind: "mobile".into(),
            device_platform: "test".into(),
            audience: vec![caller.clone(), target.clone()],
            caller,
            target,
            address: "+15555550111".into(),
            route_owner_id: "route".into(),
            assistant_endpoint_revision: 1,
            assistant_device_id: "assistant-device".into(),
        },
        credential: "original-key".into(),
        expires: 120,
        principals: vec![3, 4],
        installation_copy: None,
        policy: ProviderSessionVoicePolicy {
            endpoint_id: "phone".into(),
            endpoint_credential_id: "callee-credential".into(),
            route_credential_id: "route-credential".into(),
            route_reference: "line".into(),
            provider: "vapi".into(),
            assistant_id: "assistant".into(),
            assistant_endpoint_id: "speaker".into(),
            assistant_credential_id: "ai-credential".into(),
            phone_number_id: "phone-number".into(),
            timeout_seconds: 20,
        },
    }
}
fn apply(rows: &mut Calls, change: Change) -> Result<Option<bool>> {
    let id = name("original", "participant-callee");
    let old = rows.by_id.get(&id);
    let version = old.map_or(1, |v| v.version + 1);
    let d = Decision {
        installation: "fixture".into(),
        seq: version * 2,
        id,
        version,
        at: 100 + version,
        runtime: "source".into(),
        tenant: 1,
        actor: 3,
        room: 2,
        previous: old.map(|v| v.digest),
        change,
    };
    let Some((mut next, event)) = rows.apply(&d)? else {
        return Ok(None);
    };
    next.digest = Sha256::digest(serde_json::to_vec(&d).unwrap()).into();
    rows.publish(next, d.seq, d.at, event);
    Ok(Some(event))
}

#[test]
fn recovery_marks_one_interrupted_attempt_unknown_without_redial_or_new_audience() {
    let mut rows = Calls::default();
    assert_eq!(
        apply(
            &mut rows,
            Change::Prepare {
                admission: Box::new(admission())
            }
        )
        .unwrap(),
        Some(false)
    );
    assert_eq!(apply(&mut rows, Change::Start).unwrap(), Some(true));
    assert_eq!(rows.interrupted.len(), 1);
    assert_eq!(apply(&mut rows, Change::Recover).unwrap(), Some(true));
    assert_eq!(apply(&mut rows, Change::Recover).unwrap(), None);
    assert_eq!(apply(&mut rows, Change::Start).unwrap(), None);
    assert!(apply(&mut rows, Change::End).is_err());
    assert!(rows.interrupted.is_empty());
    assert_eq!(rows.notices.len(), 2);
    let call = rows.by_id.values().next().unwrap();
    assert_eq!(call.view().state, ProviderCallState::Unknown);
    assert_eq!(
        call.deliveries()
            .unwrap()
            .iter()
            .map(|d| (d.recipient_k, d.membership_epoch))
            .collect::<Vec<_>>(),
        vec![(3, Some(2)), (4, Some(2))]
    );
    assert!(rows.pending.contains(&call.id));
}

#[test]
fn confirmed_create_lost_end_and_replayed_reconciliation_preserve_one_resource() {
    let mut rows = Calls::default();
    apply(
        &mut rows,
        Change::Prepare {
            admission: Box::new(admission()),
        },
    )
    .unwrap();
    apply(&mut rows, Change::Start).unwrap();
    let observe = |event: &str, state, action, verification| {
        let observation = Observation {
            mutation_id: name("original", "participant-callee"),
            external_id: Some("external".into()),
            event_id: event.into(),
            state: State::Voice(state),
            verification,
        };
        Change::Observe {
            answer: Box::new(Answer {
                action,
                provider: Some("external".into()),
                control: Some("https://fixture.invalid/private".into()),
                reason: Some("external".into()),
                observation,
                ticket: None,
                collision: false,
            }),
        }
    };
    let create = || {
        observe(
            "created",
            VoiceState::Active,
            ProviderSessionVoiceAction::Start,
            Verification::AuthenticatedResponse,
        )
    };
    assert_eq!(apply(&mut rows, create()).unwrap(), Some(true));
    assert_eq!(apply(&mut rows, create()).unwrap(), None);
    assert_eq!(apply(&mut rows, Change::End).unwrap(), Some(true));
    apply(&mut rows, Change::Recover).unwrap();
    assert_eq!(apply(&mut rows, Change::End).unwrap(), None);
    let ended = || {
        observe(
            "confirmed-end",
            VoiceState::Ended,
            ProviderSessionVoiceAction::Status,
            Verification::Reconciliation,
        )
    };
    assert_eq!(apply(&mut rows, ended()).unwrap(), Some(true));
    assert_eq!(apply(&mut rows, ended()).unwrap(), None);
    assert_eq!(rows.resources.len(), 1);
    assert!(rows.pending.is_empty());
    assert!(rows
        .by_id
        .values()
        .next()
        .unwrap()
        .view()
        .ended_reason
        .is_none());
}

#[test]
fn provider_collision_uses_exact_historical_and_committed_owners_after_activation() {
    let mut rows = Calls::default();
    let key: Resource = (
        "local".into(),
        "trunk".into(),
        "operator".into(),
        "resource".into(),
    );
    assert!(!rows.collides(&key, "one"));
    rows.historical
        .entry(key.clone())
        .or_default()
        .insert("one".into());
    assert!(!rows.collides(&key, "one"));
    assert!(rows.collides(&key, "two"));
    let mut unrelated = key.clone();
    unrelated.2 = "different-owner".into();
    assert!(!rows.collides(&unrelated, "two"));
    rows.resources.insert(unrelated.clone(), "two".into());
    assert!(!rows.collides(&unrelated, "two"));
    assert!(rows.collides(&unrelated, "one"));
    rows.historical
        .entry(key.clone())
        .or_default()
        .insert("two".into());
    for owner in ["one", "two", "third"] {
        assert!(rows.collides(&key, owner));
    }
}

#[test]
fn imported_provider_call_never_permits_an_outbound_start_or_a_second_binding() {
    let mut rows = Calls::default();
    let incoming = |verification| Change::Import {
        admission: Box::new(admission()),
        ingress: "route".into(),
        cursor: None,
        answer: Box::new(Answer {
            action: ProviderSessionVoiceAction::Status,
            provider: Some("resource".into()),
            control: None,
            reason: None,
            observation: Observation {
                mutation_id: name("original", "participant-callee"),
                external_id: Some("resource".into()),
                event_id: "received".into(),
                state: State::Voice(VoiceState::Active),
                verification,
            },
            ticket: None,
            collision: false,
        }),
    };
    assert!(apply(&mut rows, incoming(Verification::LocalAttempt)).is_err());
    assert_eq!(
        apply(&mut rows, incoming(Verification::VerifiedCallback)).unwrap(),
        Some(true)
    );
    assert!(apply(&mut rows, incoming(Verification::VerifiedCallback)).is_err());
    assert_eq!(apply(&mut rows, Change::Start).unwrap(), None);
    assert_eq!(apply(&mut rows, Change::Recover).unwrap(), None);
    assert_eq!(rows.resources.len(), 1);
    assert_eq!(rows.notices.len(), 1);
    assert_eq!(
        rows.by_id.values().next().unwrap().ingress.as_deref(),
        Some("route")
    );
}

/// ALIGN-029 V4: an admission that expired before the Start decision (for
/// example across a crash window) cannot dial on replay. One tick earlier,
/// the same admission still starts.
#[test]
fn an_expired_admission_never_starts_a_provider_call() {
    // Prepare is decided at 101 and Start at 102 by the `apply` helper.
    for (expires, started) in [(102, false), (103, true)] {
        let mut rows = Calls::default();
        let mut admitted = admission();
        admitted.expires = expires;
        apply(
            &mut rows,
            Change::Prepare {
                admission: Box::new(admitted),
            },
        )
        .unwrap();
        let start = apply(&mut rows, Change::Start);
        let call = rows.by_id.values().next().unwrap();
        if started {
            assert_eq!(start.unwrap(), Some(true));
            assert!(call.create.is_some());
        } else {
            assert_eq!(start.unwrap_err().code, "forbidden");
            assert!(call.create.is_none());
            assert!(rows.interrupted.is_empty());
        }
    }
}

/// ALIGN-029 V7: once a call is closed, a replayed Start or End decides
/// nothing: no attempt, no revision and no notice.
#[test]
fn a_closed_call_ignores_a_replayed_start_and_end() {
    let mut rows = Calls::default();
    apply(
        &mut rows,
        Change::Prepare {
            admission: Box::new(admission()),
        },
    )
    .unwrap();
    assert_eq!(
        apply(
            &mut rows,
            Change::Refuse {
                code: "not-started".into()
            }
        )
        .unwrap(),
        Some(true)
    );
    let closed = rows.by_id.values().next().unwrap().as_ref().clone();
    assert!(closed.closed.is_some());
    let notices = rows.notices.len();
    assert_eq!(apply(&mut rows, Change::Start).unwrap(), None);
    assert_eq!(apply(&mut rows, Change::End).unwrap(), None);
    let after = rows.by_id.values().next().unwrap();
    assert!(after.create.is_none() && after.end.is_none());
    assert_eq!(after.revision, closed.revision);
    assert_eq!(after.closed, closed.closed);
    assert_eq!(rows.notices.len(), notices);
    assert!(rows.interrupted.is_empty());
}
