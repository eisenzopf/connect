//! Controlled Store origins only; no physical provider/media claim.
use super::*;
use std::sync::Arc;
mod owned_observations;
mod receipts;
mod statements;
fn setup(with_context: bool) -> (Fixture, Arc<crate::NativeMediaOrigin>, String, usize) {
    let mut f = Fixture::with_identity_kinds(
        vec!["audio".into()],
        [IdentityKind::Ai, IdentityKind::Ai, IdentityKind::System],
    );
    let first: String = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT participant_id FROM sessions WHERE id='session'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let target_actor = if f.store.revalidate(&f.keys[1]).unwrap().identity_id != first {
        1
    } else {
        2
    };
    let identity = f
        .store
        .revalidate(&f.keys[target_actor])
        .unwrap()
        .identity_id;
    if !with_context {
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.retain(|op| op != "context_view");
        f.keys[target_actor] = f
            .store
            .issue(&identity, scope, crate::now() + 600)
            .unwrap()
            .id;
    }
    let ProvisioningOutcome::Endpoint { endpoint_id, .. } = f
        .store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::Endpoint {
                operation_id: "assistant-context-endpoint".into(),
                identity_id: identity,
                device: DeviceSpec {
                    id: "assistant-context-provider".into(),
                    kind: "service".into(),
                    platform: "controlled-store".into(),
                },
                transport: EndpointTransport::VapiVoice,
                address: "assistant-context-fixture".into(),
                capabilities: vec!["audio".into()],
                secret_ref: Some("fixture_context_secret".into()),
            },
        )
        .unwrap()
    else {
        panic!("provider endpoint")
    };
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: "verify-assistant-context-endpoint".into(),
                endpoint_id: endpoint_id.clone(),
                expected_revision: 0,
                evidence_ref: "controlled-store".into(),
            },
        )
        .unwrap();
    let origin = consultation_reads::ready(&f, target_actor);
    (f, origin, endpoint_id, target_actor)
}
#[test]
fn native_assistant_context_uses_exact_ai_incarnation_and_every_current_listener() {
    use connect_protocol::messages::*;
    let (f, target, endpoint, target_actor) = setup(true);
    f.store
        .execute(
            &f.keys[0],
            &Operation::Send {
                request_id: "public-assistant-context".into(),
                conversation_id: f.cid.clone(),
                message: MessageDraft::text_all("PUBLIC-CONTEXT-FACT"),
            },
        )
        .unwrap();
    f.store
        .execute(
            &f.keys[0],
            &Operation::Send {
                request_id: "narrow-assistant-context".into(),
                conversation_id: f.cid.clone(),
                message: MessageDraft::text(
                    MessageAudience::Participants(vec![
                        f.pids[0].clone(),
                        f.pids[target_actor].clone(),
                    ]),
                    "PAIR-ONLY-SECRET",
                ),
            },
        )
        .unwrap();
    let read = f
        .store
        .try_native_assistant_context_read(&target, &f.keys[0], &endpoint)
        .unwrap();
    assert!(read.current());
    assert_eq!(
        read.target().connection.participant_id,
        f.pids[target_actor]
    );
    assert_eq!(read.audience().len(), 4);
    let first: String = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT participant_id FROM sessions WHERE id='session'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let ai = f
        .store
        .revalidate(&f.keys[target_actor])
        .unwrap()
        .identity_id;
    assert_ne!(first, ai, "the AI is deliberately not the first invitee");
    let view: connect_protocol::ContextView =
        serde_json::from_str(read.context_json().unwrap()).unwrap();
    assert!(view.items.iter().any(|v| v.body == "PUBLIC-CONTEXT-FACT"));
    assert!(!read.context_json().unwrap().contains("PAIR-ONLY-SECRET"));
    assert_eq!(
        view.omitted, 0,
        "hidden pair history must not become a public omission count"
    );
    assert_eq!(read.provider_endpoint().unwrap()["id"], endpoint);
    assert_eq!(format!("{read:?}"), "NativeAssistantContextRead(redacted)");
}
#[test]
fn native_assistant_context_never_borrows_the_context_owners_target_permission() {
    let (f, target, endpoint, _target_actor) = setup(false);
    assert_eq!(
        f.store
            .try_native_assistant_context_read(&target, &f.keys[0], &endpoint)
            .unwrap_err()
            .code,
        "forbidden"
    );
    let (f, target, endpoint, target_actor) = setup(true);
    let narrow = f
        .store
        .issue(
            &f.store.revalidate(&f.keys[0]).unwrap().identity_id,
            Scope::collaboration(vec![
                f.store
                    .revalidate(&f.keys[target_actor])
                    .unwrap()
                    .identity_id,
            ]),
            crate::now() + 600,
        )
        .unwrap();
    assert!(f
        .store
        .try_native_assistant_context_read(&target, &narrow.id, &endpoint)
        .is_err());
    assert!(
        f.store
            .try_native_assistant_context_read(&target, &f.keys[0], &f.endpoints[target_actor])
            .is_err(),
        "native endpoint is not a provider destination"
    );
    let human = consultation_reads::ready(&f, 0);
    assert_eq!(
        f.store
            .try_native_assistant_context_read(&human, &f.keys[0], &endpoint)
            .unwrap_err()
            .code,
        "unsupported-media-profile"
    );
}
#[test]
fn native_assistant_context_holds_one_complete_interval_behind_queued_revocation() {
    let (f, target, endpoint, target_actor) = setup(true);
    let read = f
        .store
        .try_native_assistant_context_read(&target, &f.keys[0], &endpoint)
        .unwrap();
    let body = read.context_json().unwrap().to_owned();
    let ai = f
        .store
        .revalidate(&f.keys[target_actor])
        .unwrap()
        .identity_id;
    let write = crate::AuthorityScope::identity(&ai, crate::AuthorityMode::Write).unwrap();
    let admin = f.store.revalidate(&f.admin).unwrap();
    let key = f.keys[target_actor].clone();
    std::thread::scope(|threads| {
        let writer = threads.spawn(|| f.store.revoke(&admin, &key));
        crate::authority_fences::test_wait_for_writer(&f.store, &write);
        assert_eq!(read.context_json().unwrap(), body);
        assert!(read.current());
        assert_eq!(read.provider_endpoint().unwrap()["id"], endpoint);
        drop(read);
        writer.join().unwrap().unwrap();
    });
    assert!(f
        .store
        .try_native_assistant_context_read(&target, &f.keys[0], &endpoint)
        .is_err());
}

fn routed_setup() -> (
    Fixture,
    Arc<crate::NativeMediaOrigin>,
    String,
    usize,
    crate::VoiceRoute,
    crate::DiscoveryRuntime,
) {
    use connect_protocol::routing::RouteMedium;
    let (f, target, _old_endpoint, actor) = setup(true);
    let assistant = "12345678-1234-1234-1234-123456789012";
    let identity = f.store.revalidate(&f.keys[actor]).unwrap().identity_id;
    let ProvisioningOutcome::Endpoint {
        endpoint_id: endpoint,
        ..
    } = f
        .store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::Endpoint {
                operation_id: "routed-assistant-endpoint".into(),
                identity_id: identity,
                device: DeviceSpec {
                    id: "routed-assistant-provider".into(),
                    kind: "service".into(),
                    platform: "controlled-store".into(),
                },
                transport: EndpointTransport::VapiVoice,
                address: assistant.into(),
                capabilities: vec!["audio".into()],
                secret_ref: Some("fixture_context_secret".into()),
            },
        )
        .unwrap()
    else {
        panic!("routed provider endpoint")
    };
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: "verify-routed-assistant-endpoint".into(),
                endpoint_id: endpoint.clone(),
                expected_revision: 0,
                evidence_ref: "controlled-store".into(),
            },
        )
        .unwrap();
    let route = crate::VoiceRoute {
        id: "routed-assistant".into(),
        conversation_id: f.cid.clone(),
        identity_id: f.store.revalidate(&f.keys[actor]).unwrap().identity_id,
        assistant_id: assistant.into(),
        phone_number_id: "12345678-1234-1234-1234-123456789013".into(),
        destinations: vec!["+15555550100".into()],
        enabled: true,
    };
    f.store.configure_voice_route(&f.admin, &route).unwrap();
    let runtime = crate::DiscoveryRuntime {
        endpoints: crate::EndpointRuntime::new(vec![crate::EndpointProfile {
            transport: EndpointTransport::VapiVoice,
            media: vec![RouteMedium::Audio],
        }])
        .unwrap()
        .with_secret_refs(vec![(
            EndpointTransport::VapiVoice,
            "fixture_context_secret".into(),
        )])
        .unwrap(),
        ..Default::default()
    };
    (f, target, endpoint, actor, route, runtime)
}
#[test]
fn routed_assistant_requires_own_identity_installed_profile_and_explicit_unknown_policy() {
    use connect_protocol::routing::ReachabilityPolicy::*;
    let (f, target, endpoint, actor, _, runtime) = routed_setup();
    assert_eq!(
        f.store
            .try_routed_native_assistant_context_read(
                &target,
                &f.keys[actor],
                &endpoint,
                &runtime,
                RequireFresh
            )
            .unwrap_err()
            .code,
        "endpoint-unavailable"
    );
    assert_eq!(
        f.store
            .try_routed_native_assistant_context_read(
                &target,
                &f.keys[actor],
                &endpoint,
                &crate::DiscoveryRuntime::default(),
                AllowUnknown
            )
            .unwrap_err()
            .code,
        "endpoint-unavailable"
    );
    assert_eq!(
        f.store
            .try_routed_native_assistant_context_read(
                &target,
                &f.keys[0],
                &endpoint,
                &runtime,
                AllowUnknown
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    let read = f
        .store
        .try_routed_native_assistant_context_read(
            &target,
            &f.keys[actor],
            &endpoint,
            &runtime,
            AllowUnknown,
        )
        .unwrap();
    assert!(read.current());
}

#[test]
fn context_delivery_begin_and_finish_drain_current_readers_without_provider_io() {
    let (f, _, _, _) = setup(true);
    f.store
        .execute(
            &f.keys[0],
            &Operation::Send {
                request_id: "legacy-context-writer-history".into(),
                conversation_id: f.cid.clone(),
                message: connect_protocol::messages::MessageDraft::text_all("ORIGINAL-CONTEXT"),
            },
        )
        .unwrap();
    let selection = f.store.context_for_session(&f.keys[0], "session").unwrap();
    assert!(!selection.items.is_empty());
    let read = f
        .store
        .read_authority(
            &f.keys[0],
            Some(&f.cid),
            &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
        )
        .unwrap();
    let store = &f.store;
    let credential = &f.keys[0];
    let (delivery, blocked) = std::thread::scope(|scope| {
        let (entered, waiting) = std::sync::mpsc::channel();
        let owner = scope.spawn(|| {
            crate::authority_fences::with_waited_lock_probe(
                move || {
                    let _ = entered.send(());
                },
                || store.begin_context_delivery(credential, "session", "vapi", &selection),
            )
        });
        let blocked = waiting
            .recv_timeout(std::time::Duration::from_millis(500))
            .is_ok()
            && !owner.is_finished();
        drop(read);
        (owner.join().unwrap(), blocked)
    });
    assert!(
        blocked,
        "actual delivery creation must wait for original read authority"
    );
    let delivery = delivery.unwrap();
    let read = f
        .store
        .read_authority(
            &f.keys[0],
            Some(&f.cid),
            &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
        )
        .unwrap();
    let (finished, blocked) = std::thread::scope(|scope| {
        let (entered, waiting) = std::sync::mpsc::channel();
        let owner = scope.spawn(|| {
            crate::authority_fences::with_waited_lock_probe(
                move || {
                    let _ = entered.send(());
                },
                || {
                    store.finish_context_delivery(
                        &delivery,
                        "delivered",
                        Some("original-private-instance"),
                    )
                },
            )
        });
        let blocked = waiting
            .recv_timeout(std::time::Duration::from_millis(500))
            .is_ok()
            && !owner.is_finished();
        drop(read);
        (owner.join().unwrap(), blocked)
    });
    assert!(
        blocked,
        "actual historical delivery completion must drain current readers"
    );
    finished.unwrap();
    let (state, reference, count): (String, String, u64) = f.store.connection().unwrap().query_row(
        "SELECT state,provider_ref,(SELECT COUNT(*) FROM context_deliveries WHERE id=?1) FROM context_deliveries WHERE id=?1", [&delivery], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
    ).unwrap();
    assert_eq!(
        (state.as_str(), reference.as_str(), count),
        ("delivered", "original-private-instance", 1)
    );
    assert_eq!(
        f.store
            .finish_context_delivery(&delivery, "delivered", Some("replacement-instance"))
            .unwrap_err()
            .code,
        "conflict"
    );
}
