//! Controlled Store origins only; no physical provider/media claim.
use super::*;
use std::sync::Arc;
mod media_route;
mod observation_sources;
mod phases;
/// The first person the Session invited, as the Rust owner publishes it.
fn first_invitee(f: &Fixture) -> String {
    let c = f.store.connection().unwrap();
    let actor = crate::identity::actor_from_connection(&c, &f.keys[0]).unwrap();
    crate::sessions::authorize_binding(&c, &actor, "session")
        .unwrap()
        .participant_id
}
fn setup(with_context: bool) -> (Fixture, Arc<crate::NativeMediaOrigin>, String, usize) {
    let (f, endpoint_id, target_actor) = setup_without_offer(with_context);
    let request = f.native_request_for(target_actor, 600, &format!("consult-{target_actor}"));
    let (lease, origin) =
        native_wire::offer_statements::complete_offer(&f, target_actor, &request, &mut |_| {});
    f.offers.lock().unwrap().push(lease);
    (f, origin, endpoint_id, target_actor)
}
fn setup_without_offer(with_context: bool) -> (Fixture, String, usize) {
    let mut f = Fixture::with_identity_kinds(
        vec!["audio".into()],
        [IdentityKind::Ai, IdentityKind::Ai, IdentityKind::System],
    );
    // The first invitee comes from the Rust owner's projection.
    let first = first_invitee(&f);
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
    (f, endpoint_id, target_actor)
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
    // The first invitee comes from the Rust owner's projection.
    let first = first_invitee(&f);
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

fn reserve(
    f: &Fixture,
    target: &crate::NativeMediaOrigin,
    endpoint: &str,
    id: &str,
) -> crate::AssistantProviderContext {
    let read = f
        .store
        .try_native_assistant_context_read(target, &f.keys[0], endpoint)
        .unwrap();
    f.store.prepare_native_assistant_provider(id, read).unwrap()
}
/// The committed provider lifecycle. The journal owns it; SQL has no row.
fn lifecycle(
    f: &Fixture,
    context: &crate::AssistantProviderContext,
) -> Arc<crate::assistant_lifecycle::Row> {
    let c = f.store.connection().unwrap();
    crate::assistant_lifecycle::get(&c, context.delivery_id())
        .unwrap()
        .expect("provider lifecycle")
}
/// Committed lifecycle facts for every provider request of this Store.
fn lifecycle_facts(f: &Fixture) -> u64 {
    f.store
        .connection()
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM durable_journal_facts WHERE subject_kind=?1",
            [connect_durable::session_journal::SUBJECT_ASSISTANT_LIFECYCLE],
            |r| r.get(0),
        )
        .unwrap()
}
#[test]
fn assistant_provider_binds_the_destination_readiness_and_rejects_a_later_retirement() {
    let (f, target, endpoint, actor) = setup(true);
    let identity = f.store.revalidate(&f.keys[actor]).unwrap().identity_id;
    let context = reserve(&f, &target, &endpoint, "provider-ready");
    // The context issuer, its native destination, and other recipients are
    // distinct. Only the physical peer's original Ready fact is evidence.
    let bound = lifecycle(&f, &context).seed.target.clone();
    assert_ne!(bound.owner, identity);
    assert_eq!(bound.delegate, identity);
    assert_eq!(bound.connection, target.connection_id());
    assert_eq!(bound.generation, target.generation());
    assert_eq!(bound.participant, target.participant_id());
    assert_eq!(bound.epoch, target.membership_epoch());
    // Only an activated device's own publication is named by its record. This
    // slot's Ready is the signed media fact of its offer.
    assert_eq!(bound.ready_record, None);
    let published = crate::transitions::native_command::media_sequence(
        &f.store.connection().unwrap(),
        target.connection_id(),
    )
    .unwrap();
    assert_eq!(published, Some(bound.ready_sequence));
    let kind: i64 = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT subject_kind FROM durable_journal_facts WHERE seq=?1",
            [bound.ready_sequence],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        kind,
        connect_durable::session_journal::SUBJECT_NATIVE_COMMAND
    );
    let read = f
        .store
        .try_native_assistant_context_read(&target, &f.keys[0], &endpoint)
        .unwrap();
    drop(read);
    f.retire_offer(&target);
    // The committed retirement ends the Ready publication for the reserved
    // request and for every new one. Nothing may prepare against it.
    for id in ["provider-ready", "after-retirement"] {
        let refused = f
            .store
            .try_native_assistant_context_read(&target, &f.keys[0], &endpoint)
            .and_then(|read| f.store.prepare_native_assistant_provider(id, read));
        assert!(refused.is_err());
    }
    assert!(f
        .store
        .try_native_assistant_provider_read(&context)
        .is_err());
    let owner = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let c = f.store.connection().unwrap();
    assert!(
        crate::assistant_lifecycle::find(&c, &owner, "after-retirement")
            .unwrap()
            .is_none()
    );
}

#[test]
fn assistant_provider_preserves_one_creation_original_selection_and_exact_ack() {
    for unknown_first in [true, false] {
        one_creation_original_selection_and_exact_ack(unknown_first);
    }
}
/// One admitted end is confirmed at once, or first reported as unknown and
/// confirmed later. A confirmed end never becomes unknown.
fn one_creation_original_selection_and_exact_ack(unknown_first: bool) {
    let (f, target, endpoint, _) = setup(true);
    f.store
        .execute(
            &f.keys[0],
            &Operation::Send {
                request_id: "public-before-provider".into(),
                conversation_id: f.cid.clone(),
                message: connect_protocol::messages::MessageDraft::text_all(
                    "ORIGINAL-PUBLIC-HISTORY",
                ),
            },
        )
        .unwrap();
    let context = reserve(&f, &target, &endpoint, "provider-lifecycle");
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let replay = reserve(&f, &target, &endpoint, "provider-lifecycle");
    assert_eq!(replay.delivery_id(), context.delivery_id());
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    let read = f
        .store
        .try_native_assistant_provider_read(&context)
        .unwrap();
    assert_eq!(read.context_json().unwrap_err().code, "not-ready");
    let (attempt, read) = f
        .store
        .begin_native_assistant_provider(context.clone(), read)
        .unwrap();
    drop(read);
    assert!(f
        .store
        .try_native_assistant_provider_read(&context)
        .is_err());
    assert_eq!(
        attempt
            .created("https://provider.invalid/private?token=fixture".into())
            .unwrap_err()
            .code,
        "invalid-request"
    );
    assert_eq!(
        attempt.created("bad\nreference".into()).unwrap_err().code,
        "invalid-request"
    );
    let created = attempt.created("public-provider-one".into()).unwrap();
    f.store
        .record_native_assistant_provider_created(&created)
        .unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    f.store
        .record_native_assistant_provider_created(&created)
        .unwrap();
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    f.store
        .execute(
            &f.keys[0],
            &Operation::Send {
                request_id: "public-after-provider".into(),
                conversation_id: f.cid.clone(),
                message: connect_protocol::messages::MessageDraft::text_all("NEWER-PUBLIC-HISTORY"),
            },
        )
        .unwrap();
    let read = f
        .store
        .try_native_assistant_provider_read(&context)
        .unwrap();
    let json = read.context_json().unwrap().to_owned();
    assert!(json.contains("ORIGINAL-PUBLIC-HISTORY"));
    assert!(!json.contains("NEWER-PUBLIC-HISTORY"));
    assert_eq!(read.provider_ref().unwrap(), "public-provider-one");
    let (export, read) = f
        .store
        .begin_native_assistant_export(context.clone(), read)
        .unwrap();
    assert_eq!(
        export.acknowledged("truncated").unwrap_err().code,
        "context-ack-mismatch"
    );
    let applied = export.acknowledged(&json).unwrap();
    drop(read);
    assert!(f
        .store
        .finish_context_delivery(
            context.delivery_id(),
            "delivered",
            Some("borrowed-instance")
        )
        .is_err());
    assert!(f
        .store
        .finish_context_delivery(context.delivery_id(), "failed", None)
        .is_err());
    f.store.record_native_assistant_delivered(&applied).unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    f.store.record_native_assistant_delivered(&applied).unwrap();
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    assert!(f
        .store
        .try_native_assistant_provider_read(&context)
        .is_err());
    let memory = f
        .store
        .try_native_assistant_memory_read(&context, &applied)
        .unwrap();
    assert_eq!(memory.context_json().unwrap(), json);
    drop(memory);
    let end = f.store.begin_native_assistant_end(&created).unwrap();
    assert!(f.store.begin_native_assistant_end(&created).is_err());
    assert!(f
        .store
        .try_native_assistant_memory_read(&context, &applied)
        .is_err());
    if unknown_first {
        f.store.native_assistant_end_uncertain(&end).unwrap();
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        f.store.native_assistant_end_uncertain(&end).unwrap();
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
        assert!(f.store.begin_native_assistant_end(&created).is_err());
    }
    let closed = end.closed();
    f.store.record_native_assistant_closed(&closed).unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    f.store.record_native_assistant_closed(&closed).unwrap();
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    assert!(f
        .store
        .try_native_assistant_memory_read(&context, &applied)
        .is_err());
    assert!(f.store.begin_native_assistant_end(&created).is_err());
    let original_generation = target.generation();
    f.retire_offer(&target);
    let Outcome::ContextDeliveries(page) = f
        .store
        .execute(
            &f.keys[0],
            &Operation::ContextDeliveries {
                conversation_id: f.cid.clone(),
                before: None,
                limit: 100,
            },
        )
        .unwrap()
    else {
        panic!("receipts")
    };
    let receipt = page
        .deliveries
        .iter()
        .find(|d| d.id == context.delivery_id())
        .unwrap();
    let destination = receipt.destination.as_ref().unwrap();
    assert_eq!(destination.connection_id, target.connection_id());
    assert_eq!(destination.generation, original_generation);
    assert_eq!(
        destination.purpose,
        connect_protocol::ContextDeliveryPurpose::PublicSession
    );
    let lifecycle = receipt.lifecycle.as_ref().unwrap();
    assert!(lifecycle.creation_confirmed && lifecycle.delivery_confirmed && lifecycle.closed);
    assert_eq!(lifecycle.cleanup_admitted, Some(true));
    assert_eq!(lifecycle.cleanup_uncertain, Some(false));
}
#[test]
fn assistant_provider_captured_observation_survives_revocation_but_never_authorizes_more_io() {
    let (f, target, endpoint, _) = setup(true);
    let context = reserve(&f, &target, &endpoint, "revoked-provider");
    let read = f
        .store
        .try_native_assistant_provider_read(&context)
        .unwrap();
    let (attempt, read) = f
        .store
        .begin_native_assistant_provider(context.clone(), read)
        .unwrap();
    drop(read);
    let created = attempt.created("created-before-revoke".into()).unwrap();
    let actor = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&actor, &f.keys[0]).unwrap();
    f.store
        .record_native_assistant_provider_created(&created)
        .unwrap();
    assert!(f
        .store
        .try_native_assistant_provider_read(&context)
        .is_err());
    let end = f.store.begin_native_assistant_end(&created).unwrap();
    f.store
        .record_native_assistant_closed(&end.closed())
        .unwrap();
}
#[test]
fn assistant_provider_failure_observations_are_visible_and_cannot_be_overwritten_by_an_ack() {
    use crate::AssistantContextFailure::*;
    for (i, problem) in [Rejected, Truncated, Incomplete].into_iter().enumerate() {
        let (f, target, endpoint, _) = setup(true);
        let context = reserve(&f, &target, &endpoint, "rejected-provider");
        let read = f
            .store
            .try_native_assistant_provider_read(&context)
            .unwrap();
        let (attempt, read) = f
            .store
            .begin_native_assistant_provider(context.clone(), read)
            .unwrap();
        drop(read);
        let created = attempt.created(format!("rejected-call-{i}")).unwrap();
        f.store
            .record_native_assistant_provider_created(&created)
            .unwrap();
        let read = f
            .store
            .try_native_assistant_provider_read(&context)
            .unwrap();
        let json = read.context_json().unwrap().to_owned();
        let (export, read) = f
            .store
            .begin_native_assistant_export(context.clone(), read)
            .unwrap();
        drop(read);
        let ack = export.acknowledged(&json).unwrap();
        let rejected = export.rejected(problem);
        let facts = lifecycle_facts(&f);
        f.store.record_native_assistant_rejected(&rejected).unwrap();
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        f.store.record_native_assistant_rejected(&rejected).unwrap();
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
        assert!(f.store.record_native_assistant_delivered(&ack).is_err());
        assert!(f
            .store
            .try_native_assistant_provider_read(&context)
            .is_err());
        assert_eq!(lifecycle_facts(&f), facts + 1);
        let Outcome::ContextDeliveries(page) = f
            .store
            .execute(
                &f.keys[0],
                &Operation::ContextDeliveries {
                    conversation_id: f.cid.clone(),
                    before: None,
                    limit: 100,
                },
            )
            .unwrap()
        else {
            panic!("receipts")
        };
        let receipt = page
            .deliveries
            .iter()
            .find(|d| d.id == context.delivery_id())
            .unwrap();
        assert_eq!(receipt.state, "failed");
        assert!(matches!(
            receipt.problem,
            Some(
                connect_protocol::ContextDeliveryProblem::Rejected
                    | connect_protocol::ContextDeliveryProblem::Truncated
                    | connect_protocol::ContextDeliveryProblem::Incomplete
            )
        ));
    }
}
#[test]
fn assistant_provider_recovery_never_repeats_possible_effects_or_changes_logical_identity() {
    for started in [false, true] {
        let (f, target, endpoint, _) = setup(true);
        let context = reserve(&f, &target, &endpoint, "recovered-provider");
        if started {
            let read = f
                .store
                .try_native_assistant_provider_read(&context)
                .unwrap();
            let (_attempt, read) = f
                .store
                .begin_native_assistant_provider(context.clone(), read)
                .unwrap();
            drop(read);
        }
        // Controlled clock boundary; the committed deadline is immutable.
        let row = lifecycle(&f, &context);
        assert_eq!(row.creating.is_some(), started);
        let expires = row.creating.unwrap_or(row.seed.expires);
        assert_eq!(f.store.recover_native_assistant_providers(10).unwrap(), 0);
        let remaining = u64::try_from(expires - crate::now()).unwrap_or(0);
        std::thread::sleep(std::time::Duration::from_secs(remaining + 1));
        assert_eq!(f.store.recover_native_assistant_providers(10).unwrap(), 1);
        assert_eq!(f.store.recover_native_assistant_providers(10).unwrap(), 0);
        let read = f
            .store
            .try_native_assistant_context_read(&target, &f.keys[0], &endpoint)
            .unwrap();
        let replay = f
            .store
            .prepare_native_assistant_provider("recovered-provider", read)
            .unwrap();
        assert_eq!(replay.delivery_id(), context.delivery_id());
        assert!(f.store.try_native_assistant_provider_read(&replay).is_err());
        let key = f
            .store
            .issue(
                &f.store.revalidate(&f.keys[0]).unwrap().identity_id,
                Scope::collaboration(vec!["*".into()]),
                crate::now() + 600,
            )
            .unwrap();
        let read = f
            .store
            .try_native_assistant_context_read(&target, &key.id, &endpoint)
            .unwrap();
        assert_eq!(
            f.store
                .prepare_native_assistant_provider("recovered-provider", read)
                .unwrap_err()
                .code,
            "conflict"
        );
        assert_eq!(
            lifecycle(&f, &context).state(),
            if started { "uncertain" } else { "failed" }
        );
    }
}

#[test]
fn assistant_provider_cannot_adopt_old_pair_memory_even_when_its_new_selection_is_public() {
    let (f, target, endpoint, _) = setup(true);
    // The first invitee comes from the Rust owner's projection.
    let first = first_invitee(&f);
    let first_actor = f
        .keys
        .iter()
        .position(|key| f.store.revalidate(key).unwrap().identity_id == first)
        .unwrap();
    f.store
        .execute(
            &f.keys[0],
            &Operation::Send {
                request_id: "old-pair-history".into(),
                conversation_id: f.cid.clone(),
                message: connect_protocol::messages::MessageDraft::text(
                    connect_protocol::messages::MessageAudience::Participants(vec![f.pids
                        [first_actor]
                        .clone()]),
                    "OLD-PAIR-ONLY-MODEL-MEMORY",
                ),
            },
        )
        .unwrap();
    let old = f.store.context_for_session(&f.keys[0], "session").unwrap();
    assert!(serde_json::to_string(&old)
        .unwrap()
        .contains("OLD-PAIR-ONLY-MODEL-MEMORY"));
    let historical = f
        .store
        .begin_context_delivery(&f.keys[0], "session", "vapi", &old)
        .unwrap();
    f.store
        .finish_context_delivery(&historical, "delivered", Some("old-pair-provider-instance"))
        .unwrap();
    let selected = f
        .store
        .try_native_assistant_context_read(&target, &f.keys[0], &endpoint)
        .unwrap();
    assert!(!selected
        .context_json()
        .unwrap()
        .contains("OLD-PAIR-ONLY-MODEL-MEMORY"));
    let context = f
        .store
        .prepare_native_assistant_provider("fresh-public-provider", selected)
        .unwrap();
    let read = f
        .store
        .try_native_assistant_provider_read(&context)
        .unwrap();
    let (attempt, read) = f
        .store
        .begin_native_assistant_provider(context.clone(), read)
        .unwrap();
    drop(read);
    let reused = attempt
        .created("old-pair-provider-instance".into())
        .unwrap();
    assert_eq!(
        f.store
            .record_native_assistant_provider_created(&reused)
            .unwrap_err()
            .code,
        "conflict"
    );
    assert!(f
        .store
        .try_native_assistant_provider_read(&context)
        .is_err());
    assert!(
        f.store.begin_native_assistant_end(&reused).is_err(),
        "a refused foreign provider reference authorized cleanup"
    );
    f.store
        .native_assistant_creation_uncertain(&attempt)
        .unwrap();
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
        "reachability-refused"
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
/// A binding stands for the missing observation and for nothing else. Here
/// the Endpoint has its route, no observation, and a binding whose host is
/// not current (its key is unknown), so the host's permission is missing.
/// It is refused under both reachability settings, and with the word that
/// names no right.
#[test]
fn a_bound_assistant_endpoint_without_its_hosts_permission_is_refused_despite_the_binding() {
    use connect_protocol::routing::ReachabilityPolicy::*;
    let (f, target, endpoint, actor, _, runtime) = routed_setup();
    let reader = f.store.revalidate(&f.keys[actor]).unwrap();
    let bound = crate::DiscoveryRuntime {
        endpoints: runtime
            .endpoints
            .clone()
            .with_assistant_hosts(vec![crate::AssistantEndpointHost {
                endpoint_id: endpoint.clone(),
                identity_id: reader.identity_id.clone(),
                credential_id: reader.credential_id.clone(),
                native_device_id: "no-such-device".into(),
                native_device_kind: "service".into(),
                native_device_platform: "controlled-store".into(),
                signing_key_id: "no-such-key".into(),
                signing_algorithm: "EdDSA".into(),
                secret_ref: "fixture_context_secret".into(),
            }])
            .unwrap(),
        ..Default::default()
    };
    for policy in [RequireFresh, AllowUnknown] {
        assert_eq!(
            f.store
                .try_routed_native_assistant_context_read(
                    &target,
                    &f.keys[actor],
                    &endpoint,
                    &bound,
                    policy
                )
                .unwrap_err()
                .code,
            "endpoint-unavailable",
            "{policy:?}"
        );
    }
}
#[test]
fn routed_assistant_creation_rechecks_route_after_preparation_before_possible_provider_io() {
    use connect_protocol::routing::ReachabilityPolicy::AllowUnknown;
    let (f, target, endpoint, actor, mut route, runtime) = routed_setup();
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
    let context = f
        .store
        .prepare_native_assistant_provider("routed-provider", read)
        .unwrap();
    route.enabled = false;
    f.store.configure_voice_route(&f.admin, &route).unwrap();
    assert_eq!(
        f.store
            .try_native_assistant_provider_read(&context)
            .err()
            .unwrap()
            .code,
        "assistant-not-assigned"
    );
    assert!(
        lifecycle(&f, &context).creating.is_none(),
        "a stale route cannot become a provider attempt"
    );
    route.enabled = true;
    f.store.configure_voice_route(&f.admin, &route).unwrap();
    let read = f
        .store
        .try_native_assistant_provider_read(&context)
        .unwrap();
    assert!(read.current());
}

#[test]
fn assistant_historical_receipts_defer_live_read_and_foreign_sql_then_reuse_same_capture() {
    let (f, target, endpoint, _) = setup(true);
    let context = reserve(&f, &target, &endpoint, "capture-writer-contention");
    let read = f
        .store
        .try_native_assistant_provider_read(&context)
        .unwrap();
    let (attempt, read) = f
        .store
        .begin_native_assistant_provider(context.clone(), read)
        .unwrap();
    let created = attempt
        .created("original-captured-provider".into())
        .unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let began = std::time::Instant::now();
    assert_eq!(
        f.store
            .record_native_assistant_provider_created(&created)
            .unwrap_err()
            .code,
        "authority-busy",
        "capture must not wait behind its original live IO read"
    );
    assert!(began.elapsed() < std::time::Duration::from_millis(500));
    assert!(read.current());
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    drop(read);

    // This is real foreign SQLite writer contention, with no uncoordinated DML.
    // After file admission the new SQL unit must retain its immediate timeout,
    // release every acquired file gate and restore the ordinary2s SQL timeout.
    let foreign = rusqlite::Connection::open(f.store.path()).unwrap();
    foreign.execute_batch("BEGIN IMMEDIATE").unwrap();
    let began = std::time::Instant::now();
    assert_eq!(
        f.store
            .record_native_assistant_provider_created(&created)
            .unwrap_err()
            .code,
        "storage-unavailable"
    );
    assert!(began.elapsed() < std::time::Duration::from_millis(500));
    let packet_fence = f
        .store
        .try_acquire_authority(&[crate::AuthorityScope::conversation(
            &f.cid,
            crate::AuthorityMode::Read,
        )
        .unwrap()])
        .unwrap();
    drop(packet_fence);
    let timeout: u64 = f
        .store
        .connection()
        .unwrap()
        .query_row("PRAGMA busy_timeout", [], |row| row.get(0))
        .unwrap();
    assert_eq!(timeout, 2000);
    foreign.execute_batch("ROLLBACK").unwrap();
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);

    f.store
        .record_native_assistant_provider_created(&created)
        .unwrap();
    let recorded = Store::inspect_snapshot(f.store.path()).unwrap();
    f.store
        .record_native_assistant_provider_created(&created)
        .unwrap();
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), recorded);
    let read = f
        .store
        .try_native_assistant_provider_read(&context)
        .unwrap();
    let json = read.context_json().unwrap().to_owned();
    let (export, read) = f
        .store
        .begin_native_assistant_export(context.clone(), read)
        .unwrap();
    let applied = export.acknowledged(&json).unwrap();
    let before_ack = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(
        f.store
            .record_native_assistant_delivered(&applied)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    assert!(read.current());
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before_ack);
    drop(read);
    f.store.record_native_assistant_delivered(&applied).unwrap();
    let delivered = Store::inspect_snapshot(f.store.path()).unwrap();
    f.store.record_native_assistant_delivered(&applied).unwrap();
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), delivered);
    assert!(lifecycle(&f, &context).creating.is_some());
}

#[test]
fn assistant_rejection_and_cleanup_defer_live_read_then_preserve_original_capture_after_revocation()
{
    for mode in ["rejected", "closed", "uncertain"] {
        let (f, target, endpoint, _) = setup(true);
        let context = reserve(&f, &target, &endpoint, "historical-cleanup-writer");
        let read = f
            .store
            .try_native_assistant_provider_read(&context)
            .unwrap();
        let (attempt, read) = f
            .store
            .begin_native_assistant_provider(context.clone(), read)
            .unwrap();
        if mode == "rejected" {
            let rejected = attempt.rejected();
            let before = Store::inspect_snapshot(f.store.path()).unwrap();
            assert_eq!(
                f.store
                    .record_native_assistant_rejected(&rejected)
                    .unwrap_err()
                    .code,
                "authority-busy"
            );
            assert!(read.current());
            assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
            drop(read);
            f.store
                .revoke(&f.store.revalidate(&f.admin).unwrap(), &f.keys[0])
                .unwrap();
            f.store.record_native_assistant_rejected(&rejected).unwrap();
            let recorded = Store::inspect_snapshot(f.store.path()).unwrap();
            f.store.record_native_assistant_rejected(&rejected).unwrap();
            assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), recorded);
        } else {
            drop(read);
            let created = attempt.created("original-cleanup-call".into()).unwrap();
            f.store
                .record_native_assistant_provider_created(&created)
                .unwrap();
            let read = f
                .store
                .try_native_assistant_provider_read(&context)
                .unwrap();
            let before = Store::inspect_snapshot(f.store.path()).unwrap();
            assert_eq!(
                f.store
                    .begin_native_assistant_end(&created)
                    .unwrap_err()
                    .code,
                "authority-busy"
            );
            assert!(read.current());
            assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
            drop(read);
            let end = f.store.begin_native_assistant_end(&created).unwrap();
            // The opaque end receipt retains no Writer through provider cleanup.
            let io = f
                .store
                .try_acquire_authority(&[crate::AuthorityScope::conversation(
                    &f.cid,
                    crate::AuthorityMode::Read,
                )
                .unwrap()])
                .unwrap();
            let before = Store::inspect_snapshot(f.store.path()).unwrap();
            if mode == "closed" {
                let closed = end.closed();
                assert_eq!(
                    f.store
                        .record_native_assistant_closed(&closed)
                        .unwrap_err()
                        .code,
                    "authority-busy"
                );
                assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
                drop(io);
                f.store
                    .revoke(&f.store.revalidate(&f.admin).unwrap(), &f.keys[0])
                    .unwrap();
                f.store.record_native_assistant_closed(&closed).unwrap();
                let recorded = Store::inspect_snapshot(f.store.path()).unwrap();
                f.store.record_native_assistant_closed(&closed).unwrap();
                assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), recorded);
            } else {
                assert_eq!(
                    f.store
                        .native_assistant_end_uncertain(&end)
                        .unwrap_err()
                        .code,
                    "authority-busy"
                );
                assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
                drop(io);
                f.store
                    .revoke(&f.store.revalidate(&f.admin).unwrap(), &f.keys[0])
                    .unwrap();
                f.store.native_assistant_end_uncertain(&end).unwrap();
            }
        }
        assert!(f
            .store
            .try_native_assistant_provider_read(&context)
            .is_err());
        assert!(lifecycle(&f, &context).creating.is_some());
    }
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
    let Outcome::ContextDeliveries(page) = f
        .store
        .execute(
            &f.keys[0],
            &Operation::ContextDeliveries {
                conversation_id: f.cid.clone(),
                before: None,
                limit: 100,
            },
        )
        .unwrap()
    else {
        panic!("receipts")
    };
    assert_eq!(
        page.deliveries
            .iter()
            .map(|d| (d.id.as_str(), d.state.as_str(), d.provider_ref.as_deref()))
            .collect::<Vec<_>>(),
        [(
            delivery.as_str(),
            "delivered",
            Some("original-private-instance")
        )]
    );
    assert_eq!(
        f.store
            .finish_context_delivery(&delivery, "delivered", Some("replacement-instance"))
            .unwrap_err()
            .code,
        "conflict"
    );
}

#[tokio::test]
async fn session_held_preparation_context_is_exported_to_its_target_only() {
    use connect_protocol::messages::*;
    use native_wire::session_dispatch as held;
    for handoff in [false, true] {
        let (mut f, endpoint, target) = setup_without_offer(true);
        for (id, audience, text) in [
            (
                "all",
                MessageAudience::All(AllAudience::All),
                "PUBLIC-CONTEXT-FACT",
            ),
            (
                "pair",
                MessageAudience::Participants(vec![f.pids[0].clone(), f.pids[target].clone()]),
                "PAIR-ONLY-SECRET",
            ),
        ] {
            f.store
                .execute(
                    &f.keys[0],
                    &Operation::Send {
                        request_id: id.into(),
                        conversation_id: f.cid.clone(),
                        message: MessageDraft::text(audience, text),
                    },
                )
                .unwrap();
        }
        let writer = held::open(&f);
        let _ = f.store.bind_session_writer(&writer);
        let _ = f.store.load_runtime_memberships();
        let _ = f.store.endpoint_directory();
        let lease = held::session_ready(&mut f, &writer, target, handoff).await;
        for who in [0, target] {
            let read =
                f.store
                    .try_native_assistant_context_read(lease.origin(), &f.keys[who], &endpoint);
            println!(
                "handoff={handoff} context owner is target={} -> {:?}",
                who == target,
                read.as_ref()
                    .map(|r| (
                        r.audience().len(),
                        r.context_json().unwrap().contains("PAIR-ONLY-SECRET"),
                        r.context_json().unwrap().contains("PUBLIC-CONTEXT-FACT")
                    ))
                    .map_err(|e| e.code.clone())
            );
            match (handoff, who == target) {
                (false, _) => assert_eq!(read.unwrap().audience().len(), 4),
                (true, false) => assert_eq!(read.unwrap_err().code, "forbidden"),
                (true, true) => assert_eq!(read.unwrap().audience().len(), 1),
            }
        }
    }
}

/// A live connection's own grants cover the Conversation and the members of
/// its Session. The memory an assistant reads belongs to the whole
/// Conversation, so its read must also hold off a change to a member who is
/// not in the Session, until it is dropped.
#[tokio::test]
async fn a_session_held_assistant_context_read_excludes_writers_of_the_whole_conversation() {
    use crate::{AuthorityMode, AuthorityScope};
    use native_wire::session_dispatch as held;
    let (mut f, endpoint, target) = setup_without_offer(true);
    let outsider = f.store.create_identity("outside-the-session").unwrap().id;
    f.change_member(
        &f.admin,
        "add-outside-the-session".into(),
        connect_protocol::membership::MembershipAction::Add {
            identity_id: outsider.clone(),
            kind: IdentityKind::Human,
            role: "participant".into(),
        },
    );
    f.republish_session();
    let writer = held::open(&f);
    let _ = f.store.bind_session_writer(&writer);
    let _ = f.store.load_runtime_memberships();
    let _ = f.store.endpoint_directory();
    let lease = held::session_ready(&mut f, &writer, target, false).await;
    let identity = |n: usize| f.store.revalidate(&f.keys[n]).unwrap().identity_id;
    // Neither the context owner (0) nor the assistant (target).
    let other = identity(3 - target);
    assert!(![identity(0), identity(target)].contains(&other));
    let scopes = [
        (
            "Conversation",
            AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap(),
        ),
        (
            "other Session member",
            AuthorityScope::identity(&other, AuthorityMode::Write).unwrap(),
        ),
        (
            "member outside the Session",
            AuthorityScope::identity(&outsider, AuthorityMode::Write).unwrap(),
        ),
    ];
    for (name, scope) in &scopes {
        drop(
            f.store
                .try_acquire_authority(std::slice::from_ref(scope))
                .unwrap_or_else(|e| panic!("{name} is already held: {e:?}")),
        );
    }
    let read = f
        .store
        .try_native_assistant_context_read(lease.origin(), &f.keys[0], &endpoint)
        .unwrap();
    for (name, scope) in &scopes {
        let refused = f.store.try_acquire_authority(std::slice::from_ref(scope));
        assert_eq!(
            refused.err().map(|e| e.code).as_deref(),
            Some("authority-busy"),
            "{name}"
        );
    }
    drop(read);
    for (name, scope) in &scopes {
        let free = f.store.try_acquire_authority(std::slice::from_ref(scope));
        assert!(free.is_ok(), "{name}: {:?}", free.err());
    }
}
