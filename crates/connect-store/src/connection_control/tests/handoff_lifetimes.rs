//! Current packet authority after captured handoff, independent of old work.
use super::*;
use crate::changed_rows::Changed as _;
use crate::NativeMediaOrigin;
use connect_protocol::transitions::{
    OutgoingDisposition, RoleScope, TransitionCommand, TransitionIntent,
};
use std::sync::Arc;
#[test]
fn handoff_caller_projection_uses_the_authorized_controller_without_a_native_controller_connection()
{
    let (f, sources, original) = handoff_custody::fixture(OutgoingDisposition::Observe);
    f.store
        .execute_operation_action(
            &f.admin,
            connect_protocol::transitions::OperationAction::Cancel {
                operation_id: "release-first-handoff".into(),
                target_operation_id: original.request().operation_id.clone(),
                reason: None,
            },
        )
        .unwrap();
    let identity = f.store.revalidate(&f.keys[3]).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("session.handoff".into());
    let controller = f.store.issue(&identity, scope, crate::now() + 600).unwrap();
    let command = TransitionCommand {
        operation_id: "non-native-controller-handoff".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: original.request().connection_id.clone(),
        expected_revision: 3,
        intent: original.request().intent.clone(),
        payload_extensions: original.request().payload_extensions.clone(),
    };
    f.store
        .admit_transition_command(&controller.id, command.clone())
        .unwrap();
    let origin = f
        .store
        .native_handoff_origin(&controller.id, command)
        .unwrap();
    let read = f.store.try_native_handoff_read(&origin, &sources).unwrap();
    assert_eq!(read.caller().actor.participant_id, f.pids[3]);
    assert_ne!(
        read.caller().actor.participant_id,
        sources[0].participant_id()
    );
    assert!(read.caller().present);
    drop(read);
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &controller.id).unwrap();
    assert!(f.store.try_native_handoff_read(&origin, &sources).is_err());
    assert!(f.store.try_native_media_read(&sources[0], None).is_ok());
}
#[test]
fn handoff_lifetime_keeps_current_audio_pairs_without_reusing_the_old_caller_grant() {
    let (f, sources, origin) = handoff_custody::fixture(OutgoingDisposition::Observe);
    let receipt = handoff_roles::capture(&f, &sources, &origin, OutgoingDisposition::Observe);
    // The actual role observation governs the pending metadata interval too.
    let pending = f.store.try_native_media_read(&sources[0], None).unwrap();
    assert_eq!(pending.target().presence_role, "observer");
    drop(pending);
    f.store.complete_native_handoff(&receipt).unwrap().unwrap();
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &f.keys[0]).unwrap();
    for (to, from) in [(1, 2), (2, 1)] {
        assert!(f
            .store
            .try_native_media_read(&sources[to], Some(&sources[from]))
            .unwrap()
            .permits_subscriptions());
    }
    assert!(f.store.try_native_media_read(&sources[0], None).is_err());
    assert!(f
        .store
        .try_native_media_read(&sources[1], Some(&sources[0]))
        .is_err());
}
#[test]
fn handoff_lifetime_current_permissions_do_not_retire_a_healthy_retained_peer() {
    for restriction in ["handoff", "member", "subscribe"] {
        let (f, sources, origin) = handoff_custody::fixture(OutgoingDisposition::Observe);
        let receipt = handoff_roles::capture(&f, &sources, &origin, OutgoingDisposition::Observe);
        f.store.complete_native_handoff(&receipt).unwrap().unwrap();
        match restriction {
            "handoff" => f.drop_operation(&f.keys[2], "session.handoff"),
            "subscribe" => f.drop_operation(&f.keys[2], "stream.subscribe"),
            // Recipients are fixed at issue. The person's membership can end.
            _ => drop(f.remove_member(2)),
        }
        assert!(f.store.try_native_media_read(&sources[1], None).is_ok());
        let receive = f
            .store
            .try_native_media_read(&sources[2], Some(&sources[1]));
        assert!(
            receive.is_err() || !receive.unwrap().permits_subscriptions(),
            "{restriction}"
        );
    }
}
#[test]
fn handoff_lifetime_unknown_submission_denies_packets_without_claiming_physical_retirement() {
    fn require_pending<T>(observation: connect_protocol::Result<T>) {
        let problem = observation
            .err()
            .expect("pending handoff lent current lifetime or packet authority");
        assert_eq!(problem.code, "handoff-pending", "{problem:?}");
    }

    let (f, sources, origin) = handoff_custody::fixture(OutgoingDisposition::Observe);
    let lease = handoff_custody::prepare(&f, &sources, &origin, OutgoingDisposition::Observe);
    let attempt = handoff_custody::begin(&f, lease);
    // These assertions verify attribution semantics. Keep the test thread's
    // exact clock stamp stable through each immediate observation.
    let _clock = crate::test_clock::Clock::at(crate::now());
    require_pending(f.store.try_native_media_read(&sources[1], None));
    require_pending(f.store.try_native_connection_current(&sources[1]));
    f.store.native_handoff_uncertain(attempt).unwrap();
    require_pending(
        f.store
            .try_native_media_read(&sources[2], Some(&sources[1])),
    );
    require_pending(f.store.try_native_connection_current(&sources[2]));
    let state: String = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT state FROM current_native_connections WHERE id=?1",
            [sources[1].connection_id()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(state, "ready");
}
#[test]
fn handoff_lifetime_promotes_only_current_human_audio_and_keeps_private_provenance_after_source_departure(
) {
    let (f, public, candidate, private, _, receipt) = consultation_audiences::established_fixture();
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    f.store
        .complete_native_consultation(&receipt)
        .unwrap()
        .unwrap();
    for index in [0, 2] {
        let mut scope = f.store.revalidate(&f.keys[index]).unwrap().scope;
        scope.operations.push("session.handoff".into());
        f.set_operations(&f.keys[index], &scope.operations);
    }
    let sources = vec![
        public[0].clone(),
        public[1].clone(),
        candidate.clone(),
        public[2].clone(),
    ];
    f.engage_session();
    let command = TransitionCommand {
        operation_id: "private-human-takes-over".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some(public[0].connection_id().into()),
        expected_revision: 4,
        intent: TransitionIntent::Handoff {
            source_participant: f.pids[0].clone(),
            target_participant: f.pids[2].clone(),
            retained_connid: public[1].connection_id().into(),
            candidate_connid: Some(candidate.connection_id().into()),
            outgoing: OutgoingDisposition::Leave,
            role_scope: RoleScope::Session,
            expected_conversation_revision: None,
        },
        payload_extensions: std::collections::BTreeMap::from([
            ("policy_ref".into(), json!(candidate.offer_record_id())),
            ("consultation_record_id".into(), json!(private.record_id())),
        ]),
    };
    f.store
        .admit_transition_command(&f.keys[0], command.clone())
        .unwrap();
    let origin = f.store.native_handoff_origin(&f.keys[0], command).unwrap();
    let receipt = handoff_roles::capture(&f, &sources, &origin, OutgoingDisposition::Leave);
    f.store.complete_native_handoff(&receipt).unwrap().unwrap();
    drop(f.remove_member(0));
    for (to, from) in [(1, 2), (2, 1)] {
        assert!(f
            .store
            .try_native_media_read(&sources[to], Some(&sources[from]))
            .unwrap()
            .permits_subscriptions());
    }
    assert!(f
        .store
        .try_native_media_read(&public[2], Some(&candidate))
        .is_err());
    assert!(f
        .store
        .record_session_transcript(
            "session",
            "retained-private-history",
            "user",
            "final",
            "private marker"
        )
        .is_err());
    assert!(super::super::private_consultation::private_partner(
        &f.store.connection().unwrap(),
        candidate.connection_id()
    )
    .unwrap()
    .is_some());
}

/// A private leg keeps its original offer when a handoff makes it public. No
/// Session offer stands behind its routes, so a later role change must still
/// reach them.
#[test]
fn a_demoted_private_leg_loses_the_routes_its_handoff_installed() {
    private_leg_joins(false);
}

/// The cut seals its routes under roles it is about to give. If the Session
/// owner gives another role first, those routes never start, not even when
/// the expected role follows.
#[test]
fn a_role_given_before_the_handoff_ends_its_sealed_routes() {
    private_leg_joins(true);
}

fn private_leg_joins(overtaken: bool) {
    use connect_protocol::session_control::Action;
    let (f, public, candidate, private, _, receipt) = consultation_audiences::established_fixture();
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    f.store
        .complete_native_consultation(&receipt)
        .unwrap()
        .unwrap();
    for index in [0, 2] {
        let mut scope = f.store.revalidate(&f.keys[index]).unwrap().scope;
        scope.operations.push("session.handoff".into());
        f.set_operations(&f.keys[index], &scope.operations);
    }
    let sources = vec![
        public[0].clone(),
        public[1].clone(),
        candidate.clone(),
        public[2].clone(),
    ];
    f.engage_session();
    let command = TransitionCommand {
        operation_id: "private-human-joins".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some(public[0].connection_id().into()),
        expected_revision: 4,
        intent: TransitionIntent::Handoff {
            source_participant: f.pids[0].clone(),
            target_participant: f.pids[2].clone(),
            retained_connid: public[1].connection_id().into(),
            candidate_connid: Some(candidate.connection_id().into()),
            outgoing: OutgoingDisposition::Observe,
            role_scope: RoleScope::Session,
            expected_conversation_revision: None,
        },
        payload_extensions: std::collections::BTreeMap::from([
            ("policy_ref".into(), json!(candidate.offer_record_id())),
            ("consultation_record_id".into(), json!(private.record_id())),
        ]),
    };
    f.store
        .admit_transition_command(&f.keys[0], command.clone())
        .unwrap();
    let origin = f.store.native_handoff_origin(&f.keys[0], command).unwrap();
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let audio =
        std::collections::BTreeSet::from([
            crate::EstablishedRtpFormat::new("audio", "opus").unwrap()
        ]);
    let publish = crate::EstablishedRtpFootprint {
        target: audio.clone(),
        source: None,
    };
    let lease = handoff_custody::prepare(&f, &sources, &origin, OutgoingDisposition::Observe);
    let plan = lease.plan().unwrap();
    let read = f.store.native_handoff_attempt_read(&lease).unwrap();
    let (attempt, cut) = f.store.begin_native_handoff(lease, read).unwrap();
    // The cut seals these under roles the Session owner has not given yet.
    let edge = |target: &Arc<NativeMediaOrigin>, source: Option<&Arc<NativeMediaOrigin>>| {
        crate::NativeEstablishedRouteRequest {
            target: target.clone(),
            source: source.cloned(),
            footprint: crate::EstablishedRtpFootprint {
                target: audio.clone(),
                source: source.map(|_| audio.clone()),
            },
        }
    };
    let staged = f
        .store
        .stage_native_handoff_rtp_cut(
            &attempt.admission(),
            &cut,
            vec![
                edge(&candidate, None),
                edge(&public[1], Some(&candidate)),
                edge(&public[0], Some(&public[1])),
            ],
        )
        .unwrap()
        .into_iter()
        .map(|permit| permit.into_binding(()))
        .collect::<Vec<_>>();
    drop(cut);
    if overtaken {
        for (id, role) in [("another-role", "guest"), ("expected-role", "observer")] {
            assert!(staged[2].admit().is_ok() == (role == "guest"));
            let revision = f.runtime_session().session.topology_revision;
            let change = Action::Role {
                participant_id: f.pids[0].clone(),
                role: role.into(),
            };
            f.session_control(0, id, revision, change).unwrap();
            assert!(staged[2].admit().is_err(), "role {role} kept the route");
            assert!(staged[2].is_terminal());
        }
        return;
    }
    let observed = handoff_custody::observation(&sources, &origin, &plan);
    let receipt = attempt
        .applied(
            observed.clone(),
            crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed),
        )
        .unwrap();
    f.store.record_native_handoff_applied(&receipt).unwrap();
    f.store.complete_native_handoff(&receipt).unwrap().unwrap();
    for (index, route) in staged.iter().enumerate() {
        assert!(route.admit().is_ok(), "the given role ended route {index}");
    }
    let install = |origin: &crate::NativeMediaOrigin| {
        f.store
            .try_install_native_selected_rtp(origin, None, &publish, |_| Ok(()))
            .unwrap()
    };
    let (demoted, other) = (install(&candidate), install(&public[1]));
    assert!(demoted.admit().is_ok() && other.admit().is_ok());
    let queued = demoted.packet_epoch();
    let revision = f
        .store
        .session_view(&f.keys[0], &f.cid, "session")
        .unwrap()
        .topology_revision;
    let participant_id = candidate.participant_id().into();
    f.session_control(
        0,
        "demote-joined-human",
        revision,
        Action::Role {
            participant_id,
            role: "observer".into(),
        },
    )
    .unwrap();
    assert!(
        !queued.current(),
        "queued media outlived the publisher role"
    );
    assert!(demoted.admit().is_err());
    assert!(staged[0].admit().is_err() && staged[1].admit().is_err());
    assert!(staged[0].is_terminal() && staged[1].is_terminal());
    assert!(other.admit().is_ok() && staged[2].admit().is_ok());
    assert!(
        f.store
            .try_install_native_selected_rtp(&candidate, None, &publish, |_| Ok(()))
            .is_err(),
        "an observer published"
    );
    let listen = crate::EstablishedRtpFootprint {
        target: audio.clone(),
        source: Some(audio.clone()),
    };
    assert!(f
        .store
        .try_install_native_selected_rtp(&candidate, Some(&public[1]), &listen, |_| Ok(()))
        .unwrap()
        .admit()
        .is_ok());
    let restored = f
        .store
        .session_view(&f.keys[0], &f.cid, "session")
        .unwrap()
        .topology_revision;
    f.session_control(
        0,
        "restore-joined-human",
        restored,
        Action::Role {
            participant_id: candidate.participant_id().into(),
            role: "participant".into(),
        },
    )
    .unwrap();
    assert!(!queued.current() && staged[0].admit().is_err());
    let last = install(&candidate);
    assert!(last.admit().is_ok());
    // The role changes after this installation read the old one.
    let role = |id: &str, role: &str| {
        let revision = f
            .store
            .session_view(&f.keys[0], &f.cid, "session")
            .unwrap()
            .topology_revision;
        let participant_id = candidate.participant_id().into();
        let role = role.into();
        let change = Action::Role {
            participant_id,
            role,
        };
        f.session_control(0, id, revision, change).unwrap();
    };
    let late = f
        .store
        .try_install_native_selected_rtp(&candidate, None, &publish, |_| {
            role("demote-during-installation", "observer");
            Ok(())
        });
    assert!(
        late.map_or(true, |route| route.admit().is_err()),
        "an installation outlived the role it read"
    );
    assert!(last.admit().is_err());
    role("restore-after-installation", "participant");
    let last = install(&candidate);
    assert!(last.admit().is_ok());
    let revision = f
        .store
        .session_view(&f.keys[0], &f.cid, "session")
        .unwrap()
        .topology_revision;
    f.session_control(
        2,
        "joined-human-leaves",
        revision,
        Action::Leave {
            participant_id: candidate.participant_id().into(),
        },
    )
    .unwrap();
    assert!(last.admit().is_err() && last.is_terminal());
}
