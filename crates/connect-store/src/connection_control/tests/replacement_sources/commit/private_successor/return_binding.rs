//! Authenticated private successor return on the mounted Session owner.
//! The historical SQL trigger is exercised separately over these same captures.
use super::*;
use crate::connection_control::tests::consultation_returns;
use crate::transitions::private_execution;
use crate::{AuthorityMode, AuthorityScope, NativeConsultationReturnOrigin};

mod legacy;
mod mounted;
use mounted::{complete, private_scene, Mounted};

fn return_command(
    m: &Mounted,
    parent: &str,
    target: &NativeMediaOrigin,
) -> (String, TransitionCommand) {
    let identity = m.f.store.revalidate(&m.f.keys[0]).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["session.consult.return".into(), "stream.subscribe".into()]);
    let key =
        m.f.store
            .issue(&identity, scope, crate::now() + 600)
            .unwrap()
            .id;
    let revision = m.f.topology_revision("session");
    let command = TransitionCommand {
        operation_id: "return-current-private-successor".into(),
        conversation_id: m.f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some(target.connection_id().into()),
        expected_revision: revision,
        intent: TransitionIntent::ConsultReturn {
            consultation_record_id: parent.into(),
            retained_connid: m.sources[2].connection_id().into(),
        },
        payload_extensions: Default::default(),
    };
    (key, command)
}

fn admitted_return(
    m: &Mounted,
    parent: &str,
    target: &Arc<NativeMediaOrigin>,
) -> (String, NativeConsultationReturnOrigin) {
    let (key, command) = return_command(m, parent, target);
    let receipt =
        m.f.store
            .admit_transition_command(&key, command.clone())
            .unwrap();
    assert_eq!(receipt.state, OperationState::Accepted);
    assert!(receipt.effects.is_empty() && receipt.result.is_none());
    let origin =
        m.f.store
            .native_consultation_return_origin(&key, command)
            .unwrap();
    let mut actual = m.sources[1..].to_vec();
    actual.push(target.clone());
    assert!(m
        .f
        .store
        .try_native_return_read(&origin, &actual, &[])
        .unwrap()
        .current());
    (key, origin)
}

fn history(m: &Mounted, parent: &str) -> (String, Value, String) {
    let c = m.f.store.connection().unwrap();
    let pair = private_execution::links::applied_lifetime(&c, parent, true)
        .unwrap()
        .unwrap();
    let selected = private_execution::floor::selection(&c, parent, m.f.store.runtime_epoch(), true)
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&pair.selection).unwrap(),
        selected
    );
    (pair.selection, selected, pair.audience)
}

fn context(m: &Mounted, origin: &NativeConsultationReturnOrigin) -> (Value, String) {
    let c = m.f.store.connection().unwrap();
    let issued = private_execution::issued_return(&c, origin.record_id())
        .unwrap()
        .unwrap();
    assert_eq!(issued.target.source, origin.consultation_record_id());
    assert_eq!(issued.candidate, m.sources[1].connection_id());
    (
        serde_json::from_str(&issued.target.context).unwrap(),
        issued.target.audience.clone(),
    )
}

fn assert_private(m: &Mounted, target: &NativeMediaOrigin) {
    // An active private pair has no dependency on the Store connection.
    let _occupied = m.f.store.connection().unwrap();
    for (a, b) in [
        (target, m.sources[1].as_ref()),
        (m.sources[1].as_ref(), target),
    ] {
        assert!(m
            .f
            .store
            .try_native_media_read(a, Some(b))
            .unwrap()
            .current());
    }
    for outside in &m.sources[2..] {
        assert!(m
            .f
            .store
            .try_native_media_read(target, Some(outside))
            .is_err());
        assert!(m
            .f
            .store
            .try_native_media_read(outside, Some(target))
            .is_err());
    }
}

/// Check the signed return and the current Rust owner against the exact same
/// substitutions presented independently to migration 117.
fn probe(
    m: &Mounted,
    origin: &NativeConsultationReturnOrigin,
    selection: &Value,
    audience: &str,
    parent: &str,
    primary: &str,
    accepted: bool,
) {
    let original = origin.consultation_record_id();
    let (saved, _, saved_audience) = history(m, original);
    let (issued, issued_audience) = context(m, origin);
    let c = m.f.store.connection().unwrap();
    let current = replacement_lineage::resolve(
        &c,
        original,
        &saved,
        m.captures[0]["original_primary_connection_id"]
            .as_str()
            .unwrap(),
        m.f.store.runtime_epoch(),
    )
    .unwrap();
    assert_eq!(current.selection, issued);
    assert_eq!(issued_audience, saved_audience);
    assert_eq!(
        origin.request().connection_id.as_deref(),
        Some(current.primary.as_str())
    );
    assert_eq!(
        original == parent
            && current.primary == primary
            && issued == *selection
            && issued_audience == audience,
        accepted
    );
    legacy::probe(
        &saved,
        original,
        m.sources[1].connection_id(),
        &saved_audience,
        &m.captures,
        selection,
        audience,
        parent,
        primary,
        accepted,
    );
}

#[tokio::test]
async fn installed_private_successor_return_keeps_public_pair_before_and_after_recording() {
    let (m, parent) = private_scene();
    let (m, primary) = complete(m, &parent).await;
    let (_, origin) = admitted_return(&m, &parent, &primary);
    let mut actual = m.sources[1..].to_vec();
    actual.push(primary.clone());
    let store = &m.f.store;
    let _watcher = store.start_media_authorization_watcher().unwrap();
    let mut plan = consultation_returns::return_plan(&m.f, &origin, &m.sources[1..]);
    // The Session-owned successor publishes its stream revision with the
    // signed activation boundary, outside the ordinary native offer view.
    plan["expected_receiver_revisions"][primary.runtime_connection_id()] =
        json!(primary.successor_stream_revision().unwrap());
    {
        // Compare both signed receivers with the independent readiness view.
        // A stale revision or another physical port must never advance either.
        use crate::runtime_membership::topology::attempts::media::capture;
        thread_local! { static SQL: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
        let mut c = store.connection().unwrap();
        SQL.set(0);
        c.trace(Some(|_| SQL.set(SQL.get() + 1)));
        for source in &m.sources[1..] {
            let port = source.runtime_connection_id();
            let prior = plan["expected_receiver_revisions"][port].as_u64().unwrap();
            let mut leg = json!({"connection_id":source.connection_id(),
                "generation":source.generation(),"runtime_connection_id":port});
            let change = |leg: &Value, from: u64| {
                capture(
                    &c,
                    "session",
                    leg,
                    store.runtime_epoch(),
                    from,
                    from + 1,
                    &[],
                )
                .unwrap()
            };
            assert!(change(&leg, prior).is_some());
            assert!(change(&leg, prior + 1).is_none());
            leg["runtime_connection_id"] = json!(primary.runtime_connection_id());
            assert!(change(&leg, prior).is_none());
        }
        let leg = &m.captures.last().unwrap()["target"];
        let port = primary.runtime_connection_id();
        let prior = plan["expected_receiver_revisions"][port].as_u64().unwrap();
        let change = capture(
            &c,
            "session",
            leg,
            store.runtime_epoch(),
            prior,
            prior + 1,
            &[],
        )
        .unwrap()
        .unwrap();
        let observed = json!({"receiver_revisions":{(port):prior+1}});
        let projected = crate::runtime_membership::topology::attempts::media::project(
            &c,
            &Default::default(),
            store.runtime_epoch(),
            &plan,
            std::slice::from_ref(leg),
            &observed,
            &[change],
        )
        .unwrap();
        assert_eq!(projected.len(), 1);
        assert_eq!(projected[0].connection, primary.connection_id());
        c.trace(None);
        assert_eq!(
            SQL.get(),
            0,
            "mounted native receiver capture or projection queried SQL"
        );
    }
    let read = store.try_native_return_read(&origin, &actual, &[]).unwrap();
    let lease = store
        .prepare_native_consultation_return(read, plan.clone())
        .unwrap()
        .unwrap();
    // The service begins a return as here: one original lease, a current read
    // that lets its readers finish, and another try only after the answer
    // that nothing was begun.
    let lease = std::sync::Arc::new(lease);
    let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(1));
    let mut until = lease.expires_at();
    let (attempt, held) = loop {
        let read = store
            .native_consultation_return_attempt_read_with_wait(&lease, &mut until, &wait)
            .unwrap();
        let begun = store
            .try_begin_native_consultation_return_with_wait(
                lease.clone(),
                read.drain_readers_on_contention(),
                until,
                &wait,
            )
            .unwrap();
        if let Some(begun) = begun {
            break begun;
        }
    };
    let audio =
        std::collections::BTreeSet::from([
            crate::EstablishedRtpFormat::new("audio", "opus").unwrap()
        ]);
    let route = |target: Arc<NativeMediaOrigin>, source: Option<Arc<NativeMediaOrigin>>| {
        crate::NativeEstablishedRouteRequest {
            target,
            footprint: crate::EstablishedRtpFootprint {
                target: audio.clone(),
                source: source.as_ref().map(|_| audio.clone()),
            },
            source,
        }
    };
    let remote = m.sources[2].clone();
    for refused in [
        route(primary.clone(), Some(m.sources[1].clone())),
        route(m.sources[0].clone(), Some(remote.clone())),
    ] {
        assert!(store
            .stage_native_private_return_rtp(&held, vec![refused])
            .is_err());
    }
    let installed = store
        .stage_native_private_return_rtp(
            &held,
            vec![
                route(primary.clone(), None),
                route(primary.clone(), Some(remote.clone())),
                route(remote, Some(primary)),
            ],
        )
        .unwrap()
        .into_iter()
        .map(|permit| {
            let facts = permit.facts();
            assert!(facts.target().private_consultation.is_none());
            assert!(!facts.target().handoff_preparation);
            assert!(facts
                .source()
                .is_none_or(|source| source.private_consultation.is_none()));
            permit.into_binding(())
        })
        .collect::<Vec<_>>();
    drop(held);
    let observed = consultation_returns::observation(&plan);
    let metadata = crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed);
    let receipt = attempt.applied(observed, metadata).unwrap();
    {
        let writer = m.f.controlled_conversation_writer(0);
        let c = store.connection_with_authority(&writer).unwrap();
        assert!(store
            .try_acquire_authority(&[crate::AuthorityScope::conversation(
                &m.f.cid,
                crate::AuthorityMode::Read
            )
            .unwrap(),])
            .is_err());
        assert!(c.is_autocommit());
        assert!(installed.iter().all(|route| route.packet_epoch().current()));
    }
    store
        .record_native_consultation_return_applied(&receipt)
        .unwrap();
    assert!(installed.iter().all(|route| route.packet_epoch().current()));
    assert!(installed.iter().all(|route| !route.is_terminal()));
    // The administrator command commits revocation before returning. Every
    // binding depends on the successor as either the target or the source.
    m.f.revoke_key(&m.credential);
    assert!(installed
        .iter()
        .all(|route| !route.packet_epoch().current()));
    assert!(installed.iter().all(|route| route.is_terminal()));
    assert!(installed.iter().all(|route| route.admit().is_err()));
    assert!(installed.iter().all(|route| route.is_terminal()));
}

#[tokio::test]
async fn private_successor_return_trigger_accepts_only_exact_current_primary_substitution() {
    let (m, parent) = mounted::signed_scene().await;
    let saved = history(&m, &parent);
    let (m, target) = complete(m, &parent).await;
    let (_, origin) = admitted_return(&m, &parent, &target);
    let (selected, audience) = context(&m, &origin);
    let index = selected["private"]
        .as_array()
        .unwrap()
        .iter()
        .position(|v| v["connection_id"] == target.connection_id())
        .unwrap();
    probe(
        &m,
        &origin,
        &selected,
        &audience,
        &parent,
        target.connection_id(),
        true,
    );
    for mutation in [
        "connection",
        "runtime",
        "generation",
        "credential",
        "key",
        "device",
        "participant",
        "epoch",
        "expiry",
        "key-hash",
        "extra-field",
        "wrong-slot",
        "remote",
        "partner",
        "outside",
        "stale-original",
        "audience",
        "wrong-parent",
    ] {
        let mut changed = selected.clone();
        let mut changed_audience = audience.clone();
        let mut changed_parent = parent.as_str();
        match mutation {
            "connection" => {
                changed["private"][index]["connection_id"] = json!(m.sources[2].connection_id())
            }
            "runtime" => {
                changed["private"][index]["runtime_connection_id"] = json!("unobserved-core-owner")
            }
            "generation" => {
                changed["private"][index]["generation"] = json!(target.generation() + 1)
            }
            "credential" => changed["private"][index]["credential_id"] = json!(m.f.keys[0]),
            "key" => changed["private"][index]["key_id"] = json!("native-key-0"),
            "device" => changed["private"][index]["device_id"] = json!("device-0"),
            "participant" => {
                changed["private"][index]["participant_id"] = json!(m.sources[2].participant_id())
            }
            "epoch" => changed["private"][index]["membership_epoch"] = json!(999),
            "expiry" => {
                changed["private"][index]["physical_expires_at"] = json!(crate::now() + 1200)
            }
            "key-hash" => changed["private"][index]["public_key_sha256"] = json!("0".repeat(64)),
            "extra-field" => changed["private"][index]["unrecorded"] = json!(true),
            "wrong-slot" => changed["private"].as_array_mut().unwrap().swap(0, 1),
            "remote" => changed["remote"]["connection_id"] = json!(m.sources[1].connection_id()),
            "partner" => changed["private"][1 - index]["generation"] = json!(999),
            "outside" => changed["outside"] = json!([]),
            "stale-original" => changed = serde_json::from_str(&saved.0).unwrap(),
            "audience" => changed_audience = "[]".into(),
            // A real committed replacement root is not its original typed
            // consultation parent. The exact binding failure precedes the FK.
            "wrong-parent" => changed_parent = target.offer_record_id(),
            _ => unreachable!(),
        }
        assert!(
            changed != selected || changed_audience != audience || changed_parent != parent,
            "mutation must alter the actual capture: {mutation}"
        );
        probe(
            &m,
            &origin,
            &changed,
            &changed_audience,
            changed_parent,
            target.connection_id(),
            false,
        );
        assert_eq!(history(&m, &parent), saved, "{mutation}");
    }
    assert_private(&m, &target);
}

#[tokio::test]
async fn private_successor_return_uses_latest_generation_without_rewriting_original_context() {
    let (m, parent) = mounted::signed_scene().await;
    let saved = history(&m, &parent);
    let (mut m, first) = complete(m, &parent).await;
    let first_id = first.connection_id().to_owned();
    let original_primary = m.sources[0].connection_id().to_owned();
    let first_selection = {
        let c = m.f.store.connection().unwrap();
        replacement_lineage::resolve(
            &c,
            &parent,
            &saved.0,
            &original_primary,
            m.f.store.runtime_epoch(),
        )
        .unwrap()
        .selection
    };
    m.sources[0] = first;
    let (m, second) = complete(m, &parent).await;
    // Reject each stale source at real admission before any return exists.
    // Give each request its own logical ID to exclude replay collisions.
    for (index, stale) in [&original_primary, &first_id].into_iter().enumerate() {
        let (key, mut command) = return_command(&m, &parent, &second);
        command.operation_id = format!("return-stale-{index}");
        command.connection_id = Some(stale.clone());
        let before = (m.f.count("operations"), m.f.count("operation_effects"));
        assert!(m.f.store.admit_transition_command(&key, command).is_err());
        assert_eq!(
            before,
            (m.f.count("operations"), m.f.count("operation_effects"))
        );
        assert_eq!(m.f.count("issued_native_returns"), 0);
    }
    let (_, origin) = admitted_return(&m, &parent, &second);
    let (selected, audience) = context(&m, &origin);
    assert_ne!(selected, first_selection);
    probe(
        &m,
        &origin,
        &selected,
        &audience,
        &parent,
        second.connection_id(),
        true,
    );
    // Use the old source ID in the disposable operation too, so this checks
    // latest-capture selection rather than merely a request/context mismatch.
    probe(
        &m,
        &origin,
        &first_selection,
        &audience,
        &parent,
        &first_id,
        false,
    );
    probe(
        &m,
        &origin,
        &serde_json::from_str(&saved.0).unwrap(),
        &audience,
        &parent,
        &original_primary,
        false,
    );
    assert_eq!(history(&m, &parent), saved);
    assert_private(&m, &second);
}

#[tokio::test]
async fn private_successor_return_keeps_current_actor_and_physical_authority() {
    for revoke in ["actor", "physical-key"] {
        let (m, parent) = private_scene();
        let (m, target) = complete(m, &parent).await;
        let saved = history(&m, &parent);
        let (key, command) = return_command(&m, &parent, &target);
        let before_effects = m.f.count("operation_effects");
        if revoke == "actor" {
            let before_operations = m.f.count("operations");
            m.f.revoke_key(&key);
            assert!(m.f.store.admit_transition_command(&key, command).is_err());
            assert_eq!(m.f.count("operations"), before_operations);
            assert_eq!(m.f.count("issued_native_returns"), 0);
        } else {
            m.f.store
                .admit_transition_command(&key, command.clone())
                .unwrap();
            let origin =
                m.f.store
                    .native_consultation_return_origin(&key, command)
                    .unwrap();
            let mut actual = m.sources[1..].to_vec();
            actual.push(target.clone());
            assert!(m
                .f
                .store
                .try_native_return_read(&origin, &actual, &[])
                .unwrap()
                .current());
            m.f.store
                .execute_provisioning(
                    &m.f.admin,
                    ProvisioningCommand::RevokeSigningKey {
                        operation_id: "revoke-private-successor-key".into(),
                        key_id: m.signing_key.clone(),
                        expected_revision: 0,
                    },
                )
                .unwrap();
            assert!(m
                .f
                .store
                .try_native_return_read(&origin, &actual, &[])
                .is_err());
        }
        assert_eq!(m.f.count("operation_effects"), before_effects);
        assert_eq!(history(&m, &parent), saved);
    }
}

#[tokio::test]
async fn private_successor_return_requires_recorded_departure_of_the_latest_physical_owner() {
    for observed in [false, true] {
        let (m, parent) = private_scene();
        let (m, target) = complete(m, &parent).await;
        let saved = history(&m, &parent);
        let (key, command) = return_command(&m, &parent, &target);
        let id = target.connection_id().to_owned();
        let generation = target.generation();
        if observed {
            let owner = m.f.store.require_runtime_owner().unwrap();
            assert_eq!(
                owner
                    .session_offers
                    .successor_session(&id)
                    .unwrap()
                    .as_deref(),
                Some("session")
            );
            target.retire_runtime_successor();
            assert_eq!(owner.session_offers.successor_session(&id).unwrap(), None);
            assert!(m
                .f
                .store
                .try_native_media_read(&target, Some(&m.sources[1]))
                .is_err());
        }
        // Losing the last live handle does not itself prove departure.
        drop(target);
        {
            thread_local! { static SQL: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
            let mut c = m.f.store.connection().unwrap();
            SQL.set(0);
            c.trace(Some(|_| SQL.set(SQL.get() + 1)));
            let captured = &m.captures.last().unwrap()["target"];
            let departure = |port: &Value| {
                crate::peer_authority::SessionOffers::private_departure(
                    &c, "session", &parent, port,
                )
            };
            if observed {
                assert_eq!(departure(captured).unwrap(), Some(true));
                assert!(crate::peer_authority::held_port_ended(
                    &c,
                    "session",
                    &id,
                    captured["runtime_connection_id"].as_str().unwrap()
                )
                .unwrap());
                let mut crossed = captured.clone();
                crossed["generation"] = Value::from(generation + 1);
                assert_eq!(departure(&crossed).unwrap_err().code, "forbidden");
            } else {
                assert_eq!(departure(captured).unwrap_err().code, "not-ready");
            }
            c.trace(None);
            assert_eq!(SQL.get(), 0, "private departure consulted SQL");
        }
        let before = (m.f.count("operations"), m.f.count("operation_effects"));
        let outcome = m.f.store.admit_transition_command(&key, command);
        if observed {
            let accepted = outcome.unwrap();
            assert_eq!(accepted.state, OperationState::Accepted);
            assert!(accepted.effects.is_empty() && accepted.result.is_none());
            let c = m.f.store.connection().unwrap();
            let issued = private_execution::issued_return(&c, &accepted.record_id)
                .unwrap()
                .unwrap();
            assert_eq!(issued.target.source, parent);
            let selected: Value = serde_json::from_str(&issued.target.context).unwrap();
            assert!(selected["private"]
                .as_array()
                .unwrap()
                .iter()
                .any(|slot| slot["connection_id"] == id && slot["generation"] == generation));
        } else {
            assert_eq!(outcome.unwrap_err().code, "not-ready");
            assert_eq!(m.f.count("operations"), before.0);
        }
        assert_eq!(m.f.count("operation_effects"), before.1);
        assert_eq!(history(&m, &parent), saved);
    }
}

/// The consultation and the move are both on record, so a restarted Store
/// reads them back. That record must not put anyone on the line again: not the
/// private pair, and not the moved device with the caller who was on hold.
#[tokio::test]
async fn a_restart_reopens_a_moved_consultation_neither_privately_nor_publicly() {
    use crate::connection_control::private_consultation::active;
    use connect_protocol::transitions::OperationAction;
    let (m, parent) = mounted::signed_scene().await;
    let (m, target) = complete(m, &parent).await;
    assert_private(&m, &target);
    let (key, command) = return_command(&m, &parent, &target);
    let reader = m.f.keys[0].clone();
    let consultation = |store: &Store| {
        let operation_id = "native-consultation".into();
        store
            .execute_operation_action(&reader, OperationAction::Get { operation_id })
            .unwrap()
    };
    let before = consultation(&m.f.store);
    assert_eq!(before.record_id, parent);
    assert_eq!(before.state, OperationState::Completed);
    let sources = m.sources.clone();
    let floors = |store: &Store| {
        let c = store.connection().unwrap();
        [&sources[0], &sources[1]].map(|leg| {
            let floor = replacement_lineage::floor(&c, leg.connection_id())
                .unwrap()
                .unwrap();
            assert_eq!(floor.record, parent);
            (floor.candidate, floor.audience)
        })
    };
    let restricted = floors(&m.f.store);
    {
        let c = m.f.store.connection().unwrap();
        let current = active::current_installed(&m.f.store, &c, &parent)
            .unwrap()
            .unwrap();
        assert_eq!(current.primary, target.connection_id());
    }

    // The old leases outlive the restart, so only the new process refuses.
    let next = m.f.restart();
    let store = &next.store;
    assert_eq!(consultation(store), before);
    assert_eq!(floors(store), restricted);
    let legs = || sources.iter().chain([&target]);
    let mut open = Vec::new();
    for to in legs() {
        for from in std::iter::once(None).chain(legs().map(Some)) {
            let source = from.map(|f| f.as_ref());
            if store.try_native_media_read(to, source).is_ok() {
                open.push((to.connection_id(), source.map(|f| f.connection_id())));
            }
        }
    }
    assert!(open.is_empty(), "{open:?}");
    let c = store.connection().unwrap();
    assert!(active::current_installed(store, &c, &parent).is_err());
    let runtime = store.runtime_epoch();
    assert!(replacement_lineage::primary_for_return(&c, &parent, runtime).is_err());
    drop(c);
    // A return would put the moved device back with the caller.
    assert!(store.admit_transition_command(&key, command).is_err());
}

/// Moving a private consultation gives the new device nothing it may not hear.
#[tokio::test]
async fn a_moved_consultation_is_heard_only_while_the_new_device_may_listen() {
    let (m, parent) = mounted::signed_scene().await;
    let (m, target) = complete(m, &parent).await;
    let _watch = m.f.store.start_media_authorization_watcher().unwrap();
    assert_private(&m, &target);
    m.f.drop_operation(&m.credential, "stream.subscribe");
    let store = &m.f.store;
    let consultant = &m.sources[1];
    assert!(store
        .try_native_media_read(&target, Some(consultant))
        .is_err());
    // Losing the private audio opens no public one.
    for outside in &m.sources[2..] {
        for (to, from) in [(&target, outside), (outside, &target)] {
            assert!(store.try_native_media_read(to, Some(from)).is_err());
        }
    }
}

/// The agent took a new device during the private talk. Then the server ended the
/// talk and gave the call back: it is the new device that has the caller again.
#[tokio::test]
async fn a_moved_agent_has_the_caller_again_after_the_server_ended_the_talk() {
    let (m, parent) = mounted::signed_scene().await;
    let (m, target) = complete(m, &parent).await;
    let store = &m.f.store;
    let (consultant, others) = (&m.sources[1], &m.sources[2..]);
    let hears = |to: &Arc<NativeMediaOrigin>, from: &Arc<NativeMediaOrigin>| {
        store.try_native_media_read(to, Some(from)).is_ok()
    };
    store.withdraw_consulted_connection(&parent).unwrap();
    let origin = store
        .consultation_end_origin(&parent, crate::now() + 10)
        .unwrap()
        .unwrap();
    let mut present = others.to_vec();
    present.push(target.clone());
    let core = |origin: &Arc<NativeMediaOrigin>| origin.runtime_connection_id().to_owned();
    // The device move changed what everybody receives by one revision. The caller
    // had one more, from the start of the talk.
    let own = target.successor_stream_revision().unwrap();
    let revisions = [(&others[0], 3), (&others[1], 2), (&target, own)]
        .map(|(origin, revision)| (core(origin), json!(revision)))
        .into_iter()
        .collect::<serde_json::Map<_, _>>();
    let plan = json!({"operation_id":origin.record_id(),"consultation_record_id":parent,
        "restore":true,"known_departed_connections":[core(consultant)],"audience_revision":1,
        "private_connections":[core(&target),core(consultant)],"activate_muted":null,
        "receivers":{},"expected_receiver_revisions":revisions});
    let read = store
        .try_native_return_read(&origin, &present, &[])
        .unwrap();
    let (attempt, read) = store.admit_consultation_end(read, plan.clone()).unwrap();
    drop(read);
    let mut observed = consultation_returns::observation(&plan);
    observed["departed_connections"] = plan["known_departed_connections"].clone();
    let metadata = crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed);
    let receipt = attempt.applied(observed, metadata).unwrap();
    for outside in others {
        assert!(!hears(&target, outside) && !hears(outside, &target));
    }
    store.record_consultation_ended(&receipt).unwrap();
    for outside in others {
        assert!(hears(&target, outside) && hears(outside, &target));
        assert!(!hears(consultant, outside) && !hears(outside, consultant));
    }
    assert!(!hears(&target, consultant) && !hears(consultant, &target));
    // Nothing of the talk is left that the next device move had to carry along.
    let caller = &others[0];
    for (old, other) in [(&target, caller), (caller, &target)] {
        let read = store.try_native_media_read(other, None).unwrap();
        let room = AuthorityScope::conversation(&m.f.cid, AuthorityMode::Read).unwrap();
        let held = store.try_acquire_authority(&[room]).unwrap();
        let c = store.connection().unwrap();
        let [old, other] = [old, other].map(|origin| origin.connection_id());
        let carried = replacement_lineage::capture(
            store,
            &c,
            old,
            other,
            read.target(),
            &json!({}),
            0,
            &held,
        );
        assert!(carried.unwrap().is_none());
    }
}

/// A device that took over inside the private talk reports no public streams.
/// A handoff that was switched with it counts it all the same: while it is
/// live, and while its person is being removed.
#[tokio::test]
async fn a_moved_device_of_the_private_talk_took_part_in_a_later_switch() {
    let (m, parent) = mounted::signed_scene().await;
    let (m, target) = complete(m, &parent).await;
    let took_part = |later: u64| {
        crate::peer_authority::held_port_took_part(
            &m.f.store.connection().unwrap(),
            target.session_id(),
            target.connection_id(),
            target.runtime_connection_id(),
            target.generation() + later,
            (target.participant_id(), target.membership_epoch()),
        )
        .unwrap()
    };
    assert_private(&m, &target);
    assert_eq!(took_part(0), Some(true), "live");
    assert_eq!(took_part(1), Some(false), "another turn");
    m.f.revoke_key(&m.credential);
    let read = m.f.store.try_native_media_read(&target, None);
    assert!(read.is_err(), "it carries nothing");
    assert_eq!(took_part(0), Some(true), "it is ending");
    assert_eq!(took_part(1), Some(false), "another turn");
}
