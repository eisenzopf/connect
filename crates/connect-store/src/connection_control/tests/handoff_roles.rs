//! Controlled captured Core facts qualify Store projection only, never live IO.
use super::*;
use crate::changed_rows::Changed as _;
use crate::{NativeHandoffApplied, NativeHandoffOrigin, NativeMediaOrigin};
use connect_protocol::transitions::{
    EffectState, OperationAction, OperationState, OutgoingDisposition, RoleScope,
    TransitionCommand, TransitionIntent,
};
use std::sync::Arc;
pub(super) fn capture(
    f: &Fixture,
    sources: &[Arc<NativeMediaOrigin>],
    origin: &NativeHandoffOrigin,
    disposition: OutgoingDisposition,
) -> NativeHandoffApplied {
    let lease = handoff_custody::prepare(f, sources, origin, disposition);
    let p = lease.plan().unwrap();
    let attempt = handoff_custody::begin(f, lease);
    let receipt = attempt
        .applied(
            (handoff_custody::observation(sources, origin, &p)).clone(),
            crate::native_stream_projection::unchanged_audience_metadata_for_test(
                &(handoff_custody::observation(sources, origin, &p)),
            ),
        )
        .unwrap();
    f.store.record_native_handoff_applied(&receipt).unwrap();
    receipt
}
fn change_scope(
    f: &Fixture,
    origin: &NativeHandoffOrigin,
    scope: RoleScope,
) -> NativeHandoffOrigin {
    let c = scoped(f, origin, scope);
    f.store
        .admit_transition_command(&f.keys[0], c.clone())
        .unwrap();
    f.store.native_handoff_origin(&f.keys[0], c).unwrap()
}
/// Cancel the fixture's handoff and name the same one with another scope.
fn scoped(f: &Fixture, origin: &NativeHandoffOrigin, scope: RoleScope) -> TransitionCommand {
    f.store
        .execute_operation_action(
            &f.admin,
            OperationAction::Cancel {
                operation_id: "cancel-original-session-scope".into(),
                target_operation_id: origin.request().operation_id.clone(),
                reason: None,
            },
        )
        .unwrap();
    let mut intent = origin.request().intent.clone();
    let rev = (scope == RoleScope::Conversation).then(|| {
        f.store
            .membership_snapshot(&f.admin, &f.cid)
            .unwrap()
            .revision
    });
    if let TransitionIntent::Handoff {
        role_scope,
        expected_conversation_revision,
        ..
    } = &mut intent
    {
        *role_scope = scope;
        *expected_conversation_revision = rev;
    }
    TransitionCommand {
        operation_id: "conversation-default-handoff".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: origin.request().connection_id.clone(),
        expected_revision: f.runtime_session().session.topology_revision,
        intent,
        payload_extensions: origin.request().payload_extensions.clone(),
    }
}
/// The role of a present participant, or None once they have left.
fn role(f: &Fixture, sid: &str, pid: &str) -> Option<String> {
    crate::runtime_membership::adapters::roster(&f.store.connection().unwrap(), sid)
        .unwrap()
        .into_iter()
        .find(|m| m.participant == pid)
        .map(|m| m.role)
}
/// Swap the two roles with the commands a manager sends: in this Session and
/// in the Conversation's defaults.
fn swap_roles(f: &Fixture) {
    for (index, role) in [(0, "agent"), (2, "observer")] {
        let participant_id = f.pids[index].clone();
        f.session_control(
            0,
            &format!("session-role-{index}"),
            f.runtime_session().session.topology_revision,
            Action::Role {
                participant_id: participant_id.clone(),
                role: role.into(),
            },
        )
        .unwrap();
        f.change_member(
            &f.admin,
            format!("default-role-{index}"),
            connect_protocol::membership::MembershipAction::UpdateRole {
                participant_id,
                role: role.into(),
            },
        );
        f.republish_session();
        f.republish_session_named("other-session");
    }
}
/// Member 0 hosts the call. Each case gives the outgoing member's conversation
/// role and call role, then the incoming member's conversation role.
#[test]
fn a_conversation_handoff_that_changes_a_role_needs_someone_who_manages() {
    let host_leaves = [0, 1, 2];
    let host_takes_over = [1, 2, 0];
    for (order, roles, changes) in [
        // An ordinary transfer mutes the outgoing member in later calls.
        (
            host_leaves,
            ["participant", "participant", "participant"],
            true,
        ),
        (host_leaves, ["observer", "agent", "participant"], true),
        (host_leaves, ["observer", "manager", "participant"], true),
        (host_leaves, ["observer", "participant", "manager"], true),
        (
            host_takes_over,
            ["manager", "participant", "participant"],
            true,
        ),
        // Both already have the roles this handoff would give them.
        (host_leaves, ["observer", "agent", "agent"], false),
    ] {
        let label = format!("{order:?} {roles:?}");
        let (f, _sources, origin) =
            handoff_reads::fixture(OutgoingDisposition::Observe, order, true);
        let [from, _, to] = order;
        for (member, role) in [(from, roles[0]), (to, roles[2])] {
            if role != "participant" {
                set_role(&f, &format!("default-{member}"), member, role);
            }
        }
        if roles[1] != "participant" {
            f.session_control(
                0,
                "call-role",
                f.runtime_session().session.topology_revision,
                Action::Role {
                    participant_id: f.pids[from].clone(),
                    role: roles[1].into(),
                },
            )
            .unwrap();
        }
        let request = |id: &str, scope| {
            let mut command = scoped(&f, &origin, scope);
            command.operation_id = id.into();
            command
        };
        let admit = |command| f.store.admit_transition_command(&f.keys[0], command);
        let wide = request("whole-conversation", RoleScope::Conversation);
        created_by(&f, 3);
        if changes {
            assert_eq!(
                admit(wide.clone()).unwrap_err().code,
                "forbidden",
                "{label}"
            );
            // The creator manages.
            created_by(&f, 0);
        }
        admit(wide).expect(&label);
    }
}
/// The fixture's member `member`, by conversation role.
fn set_role(f: &Fixture, id: &str, member: usize, role: &str) {
    f.change_member(
        &f.admin,
        id.into(),
        connect_protocol::membership::MembershipAction::UpdateRole {
            participant_id: f.pids[member].clone(),
            role: role.into(),
        },
    );
    f.republish_session();
}
fn created_by(f: &Fixture, member: usize) {
    let creator = f.store.revalidate(&f.keys[member]).unwrap().identity_id;
    let c = f.store.connection().unwrap();
    crate::membership::journal::index(&c)
        .unwrap()
        .set_creator_for_test(&f.cid, &creator);
}
#[test]
fn an_ordinary_host_hands_over_the_call_and_a_manager_hands_over_the_conversation() {
    let disposition = OutgoingDisposition::Observe;
    // The host has no conversation role beyond membership.
    let (f, sources, origin) = handoff_reads::fixture(disposition, [0, 1, 2], true);
    created_by(&f, 3);
    let call = change_scope(&f, &origin, RoleScope::Session);
    let receipt = capture(&f, &sources, &call, disposition);
    let record = f.store.complete_native_handoff(&receipt).unwrap().unwrap();
    assert_eq!(record.state, OperationState::Completed);
    assert_eq!(role(&f, "session", &f.pids[0]).as_deref(), Some("observer"));
    let conversation_role = |f: &Fixture, member: usize| {
        let c = f.store.connection().unwrap();
        crate::membership::journal::participant(&c, &f.cid, &f.pids[member])
            .unwrap()
            .role
    };
    assert_eq!(conversation_role(&f, 0), "participant");
    assert_eq!(conversation_role(&f, 2), "participant");

    for demoted in [false, true] {
        let (f, sources, origin) = handoff_reads::fixture(disposition, [0, 1, 2], true);
        created_by(&f, 3);
        set_role(&f, "promote", 0, "manager");
        let origin = change_scope(&f, &origin, RoleScope::Conversation);
        let receipt = capture(&f, &sources, &origin, disposition);
        if demoted {
            // Losing the role after admission leaves the roles unchanged.
            set_role(&f, "demote", 0, "participant");
            assert!(f.store.complete_native_handoff(&receipt).unwrap().is_none());
            assert_eq!(conversation_role(&f, 0), "participant");
        } else {
            // This host has no Session publisher to confirm the call's roster.
            // The conversation's roles were already committed.
            f.store.complete_native_handoff(&receipt).unwrap_err();
            assert_eq!(conversation_role(&f, 0), "observer");
        }
        assert_eq!(conversation_role(&f, 2), "participant");
    }
}
/// Member 0 created the conversation, hosts the call and takes it over from a
/// manager who has an invitation open.
#[test]
fn a_handoff_journal_opens_whether_or_not_it_names_the_invitations_it_cancelled() {
    use connect_protocol::{membership::*, provisioning::IdentityKind};
    for old in [false, true] {
        let disposition = OutgoingDisposition::Observe;
        let (f, sources, origin) = handoff_reads::fixture(disposition, [1, 2, 0], true);
        let cid = f.cid.clone();
        let run = |store: &Store, key: &str, id: &str, change| {
            let expected_revision = {
                let c = store.connection().unwrap();
                crate::membership::provisioned_revision(&c, &cid).unwrap()
            };
            store.execute_membership(
                key,
                MembershipRequest {
                    operation_id: id.into(),
                    conversation_id: cid.clone(),
                    expected_revision,
                    change,
                },
            )
        };
        let state = |store: &Store, id: &str| {
            let c = store.connection().unwrap();
            crate::membership::journal::index(&c)
                .unwrap()
                .invitation_state_for_test(&cid, id)
        };
        let manager = MembershipAction::UpdateRole {
            participant_id: f.pids[1].clone(),
            role: "manager".into(),
        };
        run(&f.store, &f.admin, "manager", manager).unwrap();
        let friend = f.store.create_identity("friend").unwrap().id;
        let scope = Scope::collaboration(vec!["*".into()]);
        let key = f
            .store
            .issue(&friend, scope, crate::now() + 600)
            .unwrap()
            .id;
        let invite = MembershipAction::Invite {
            identity_id: friend,
            kind: IdentityKind::Human,
            role: "manager".into(),
            expires_at: crate::now() + 300,
        };
        let MembershipOutcome::Invitation { invitation, .. } =
            run(&f.store, &f.keys[1], "invite", invite).unwrap()
        else {
            panic!("invitation")
        };
        let id = invitation.invitation_id;
        f.republish_session();
        if old {
            let c = f.store.connection().unwrap();
            crate::membership::journal::index(&c)
                .unwrap()
                .omit_cancellations_for_test();
        }
        let origin = change_scope(&f, &origin, RoleScope::Conversation);
        let receipt = capture(&f, &sources, &origin, disposition);
        // This host has no Session publisher, so the call's own roster stays
        // unconfirmed after the journal append. The conversation is settled.
        let unconfirmed = f.store.complete_native_handoff(&receipt).unwrap_err();
        assert_eq!(unconfirmed.code, "storage-unavailable");
        let expected = if old { "pending" } else { "cancelled" };
        assert_eq!(state(&f.store, &id), expected);

        // Open the same files as a restarted server would.
        let copy = tempfile::tempdir().unwrap();
        for file in std::fs::read_dir(f._dir.path()).unwrap() {
            let file = file.unwrap();
            if file.file_type().unwrap().is_file() {
                std::fs::copy(file.path(), copy.path().join(file.file_name())).unwrap();
            }
        }
        let path = copy.path().join(f.store.path().file_name().unwrap());
        let open = || Store::open_owned_for_test(&path, Limits::default()).unwrap();
        let store = open();
        assert_eq!(state(&store, &id), expected);
        let join = MembershipAction::Join {
            invitation_id: id.clone(),
        };
        assert_eq!(run(&store, &key, "join", join).is_ok(), old);
        drop(store);
        // The older build let the invited person join, and that still loads.
        let expected = if old { "joined" } else { "cancelled" };
        assert_eq!(state(&open(), &id), expected);
    }
}
#[test]
fn handoff_captured_projection_commits_scope_and_disposition_once_without_changing_other_sessions()
{
    for scope in [RoleScope::Session, RoleScope::Conversation] {
        for disposition in [OutgoingDisposition::Observe, OutgoingDisposition::Leave] {
            let (f, sources, mut origin) = handoff_custody::fixture(disposition);
            f.store
                .execute(
                    &f.keys[0],
                    &Operation::SessionControl {
                        request: Request {
                            operation_id: "other-engagement".into(),
                            conversation_id: f.cid.clone(),
                            session_id: "other-session".into(),
                            by_participant: None,
                            expected_revision: None,
                            action: Action::Invite {
                                participants: vec![f.pids[2].clone()],
                                medium: "voice".into(),
                                intent: "conference".into(),
                                capabilities: json!({"audio":["opus"]}),
                            },
                        },
                    },
                )
                .unwrap();
            f.store
                .execute(
                    &f.keys[2],
                    &Operation::SessionControl {
                        request: Request {
                            operation_id: "accept-other-engagement".into(),
                            conversation_id: f.cid.clone(),
                            session_id: "other-session".into(),
                            by_participant: None,
                            expected_revision: Some(0),
                            action: Action::Accept {
                                capabilities: json!({"audio":["opus"]}),
                            },
                        },
                    },
                )
                .unwrap();
            swap_roles(&f);
            let base = f.runtime_session().session.topology_revision;
            origin = change_scope(&f, &origin, scope);
            let others = [
                role(&f, "other-session", &f.pids[0]),
                role(&f, "other-session", &f.pids[2]),
            ];
            let receipt = capture(&f, &sources, &origin, disposition);
            let record = f.store.complete_native_handoff(&receipt).unwrap().unwrap();
            assert_eq!(record.state, OperationState::Completed);
            assert_eq!(record.effects[0].state, EffectState::Confirmed);
            f.republish_session_named("other-session");
            assert_eq!(role(&f, "session", &f.pids[2]).as_deref(), Some("agent"));
            assert_eq!(
                role(&f, "session", &f.pids[0]).as_deref(),
                (disposition == OutgoingDisposition::Observe).then_some("observer")
            );
            assert_eq!(
                others,
                [
                    role(&f, "other-session", &f.pids[0]),
                    role(&f, "other-session", &f.pids[2])
                ]
            );
            let defaults:(String,String)=f.store.connection().unwrap().query_row("SELECT a.role,b.role FROM participants a,participants b WHERE a.participant_id=?1 AND b.participant_id=?2",params![f.pids[0],f.pids[2]],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
            assert_eq!(
                defaults,
                if scope == RoleScope::Conversation {
                    ("observer".into(), "agent".into())
                } else {
                    ("agent".into(), "observer".into())
                }
            );
            let result = record.result.as_ref().unwrap();
            assert_eq!(result["session_revision"], base + 1);
            assert_eq!(
                result["retained_connection_ids"],
                json!([sources[1].connection_id()])
            );
            let remote: String = f
                .store
                .connection()
                .unwrap()
                .query_row(
                    "SELECT state FROM current_native_connections WHERE id=?1",
                    [sources[1].connection_id()],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(remote, "ready");
            let role_events: u64 = f
                .store
                .connection()
                .unwrap()
                .query_row(
                    "SELECT COUNT(*) FROM durable_journal_facts f
                     JOIN durable_journal_deliveries d ON d.seq=f.seq WHERE f.subject_kind=?1",
                    [connect_durable::session_journal::SUBJECT_ROLE_CHANGE],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(
                role_events,
                if scope == RoleScope::Conversation {
                    8
                } else {
                    0
                }
            );
            let journal = f.count("journal");
            assert_eq!(
                f.store.complete_native_handoff(&receipt).unwrap().unwrap(),
                record
            );
            assert_eq!(f.count("journal"), journal);
            assert!(f.store.try_native_handoff_read(&origin, &sources).is_err());
        }
    }
}
#[test]
fn handoff_captured_projection_rolls_back_roles_result_and_events_on_capacity_failure() {
    let (mut f, sources, origin) = handoff_custody::fixture(OutgoingDisposition::Observe);
    let origin = change_scope(&f, &origin, RoleScope::Conversation);
    let receipt = capture(&f, &sources, &origin, OutgoingDisposition::Observe);
    let journal = f.count("journal");
    let limit = f.store.limits.journal_events;
    f.store.limits.journal_events = journal;
    assert_eq!(
        f.store.complete_native_handoff(&receipt).unwrap_err().code,
        "capacity-exceeded"
    );
    assert_eq!(
        role(&f, "session", &f.pids[0]).as_deref(),
        Some("participant")
    );
    assert_eq!(f.count("journal"), journal);
    let revision = f.runtime_session().session.topology_revision;
    assert_eq!(revision, 3);
    f.store.limits.journal_events = limit;
    assert_eq!(
        f.store
            .complete_native_handoff(&receipt)
            .unwrap()
            .unwrap()
            .state,
        OperationState::Completed
    );
}
#[test]
fn handoff_captured_projection_survives_late_cancel_and_caller_revocation_without_reexecuting() {
    let (f, sources, origin) = handoff_custody::fixture(OutgoingDisposition::Observe);
    let receipt = capture(&f, &sources, &origin, OutgoingDisposition::Observe);
    let cancel = f
        .store
        .execute_operation_action(
            &f.admin,
            OperationAction::Cancel {
                operation_id: "late-cancel-known-handoff".into(),
                target_operation_id: origin.request().operation_id.clone(),
                reason: None,
            },
        )
        .unwrap();
    assert!(cancel
        .result
        .unwrap()
        .to_string()
        .contains("reconciliation_required"));
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &f.keys[0]).unwrap();
    let record = f.store.complete_native_handoff(&receipt).unwrap().unwrap();
    assert_eq!(record.state, OperationState::Completed);
    assert!(record.cancel_requested);
    assert_eq!(record.effects[0].attempt, 1);
    assert_eq!(role(&f, "session", &f.pids[0]).as_deref(), Some("observer"));
}
#[test]
fn handoff_captured_leave_projects_after_exact_native_source_retirement_without_adopting_new_incarnations(
) {
    for change in ["exact", "bindings-immutable", "observer"] {
        let disposition = if change == "observer" {
            OutgoingDisposition::Observe
        } else {
            OutgoingDisposition::Leave
        };
        let (f, sources, origin) = handoff_custody::fixture(disposition);
        let receipt = capture(&f, &sources, &origin, disposition);
        let original = &sources[0];
        f.retire_offer(original);
        if change == "bindings-immutable" {
            // The signed offer holds the bindings. No row edit can reach them.
            let c = f.change_fixture();
            for sql in [
                "UPDATE connections SET endpoint_id='different-endpoint' WHERE id=?1",
                "UPDATE connection_offers SET runtime_connection_id='different-physical' WHERE connection_id=?1",
                "UPDATE native_connection_lifetimes SET runtime_epoch='different-runtime' WHERE connection_id=?1",
            ] {
                assert_eq!(c.execute(sql, [original.connection_id()]).unwrap(), 0);
            }
        }
        let journal = f.count("journal");
        let result = f.store.complete_native_handoff(&receipt).unwrap();
        if matches!(change, "exact" | "bindings-immutable") {
            let result = result.unwrap();
            assert_eq!(result.state, OperationState::Completed);
            assert_eq!(result.effects[0].attempt, 1);
            assert_eq!(role(&f, "session", &f.pids[0]), None);
            let c = f.store.connection().unwrap();
            let state: (String, u64) = c
                .query_row(
                    "SELECT state,generation FROM current_native_connections WHERE id=?1",
                    [original.connection_id()],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!(state, ("retired".into(), original.generation() + 1));
            drop(c);
            let events = f.count("journal");
            assert_eq!(
                f.store.complete_native_handoff(&receipt).unwrap().unwrap(),
                result
            );
            assert_eq!(f.count("journal"), events);
        } else {
            assert!(result.is_none(), "{change}");
            assert_eq!(f.count("journal"), journal);
            assert!(role(&f, "session", &f.pids[0]).is_some());
        }
    }
}
#[test]
fn handoff_captured_projection_never_overwrites_newer_topology_conversation_or_member_epochs() {
    for change in ["session", "conversation", "member", "generation"] {
        let (f, sources, origin) = handoff_custody::fixture(OutgoingDisposition::Observe);
        let origin = change_scope(&f, &origin, RoleScope::Conversation);
        let receipt = capture(&f, &sources, &origin, OutgoingDisposition::Observe);
        match change {
            "session" => {
                f.session_control(
                    0,
                    "newer-session-role",
                    3,
                    Action::Role {
                        participant_id: f.pids[1].clone(),
                        role: "supervisor".into(),
                    },
                )
                .unwrap();
            }
            "conversation" => {
                f.change_member(
                    &f.admin,
                    "newer-default-role".into(),
                    connect_protocol::membership::MembershipAction::UpdateRole {
                        participant_id: f.pids[1].clone(),
                        role: "supervisor".into(),
                    },
                );
                f.republish_session();
            }
            "member" => {
                // The Session owner answers the removal with its next roster.
                let mut roster = f
                    ._session_host
                    .as_ref()
                    .unwrap()
                    .roster_before_removal(&f.keys[0], &f.cid, "session");
                f.remove_member(2);
                roster.conversation_revision = f
                    .store
                    .membership_snapshot(&f.admin, &f.cid)
                    .unwrap()
                    .revision;
                roster.session.revision += 1;
                roster.session.topology_revision += 1;
                let removed = roster
                    .members
                    .iter_mut()
                    .find(|m| m.member.participant_id == f.pids[2])
                    .unwrap();
                removed.state = "removed".into();
                removed.member.active = false;
                f.store.publish_runtime_roster(roster).unwrap();
            }
            "generation" => f.retire_offer(&sources[2]),
            _ => unreachable!(),
        }
        let journal = f.count("journal");
        assert!(
            f.store.complete_native_handoff(&receipt).unwrap().is_none(),
            "{change}"
        );
        assert_eq!(f.count("journal"), journal);
        assert_eq!(
            role(&f, "session", &f.pids[0]).as_deref(),
            Some("participant")
        );
        let record = f
            .store
            .execute_operation_action(
                &f.admin,
                OperationAction::Get {
                    operation_id: origin.request().operation_id.clone(),
                },
            )
            .unwrap();
        assert!(record.result.is_none());
        assert_eq!(record.effects[0].state, EffectState::Confirmed);
    }
}
