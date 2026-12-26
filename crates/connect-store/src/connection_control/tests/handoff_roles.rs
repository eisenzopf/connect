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
/// The handoff counts for its own call only, and says so.
fn kept(result: &serde_json::Value, reason: &str) {
    assert!(result["conversation_revision"].is_null(), "{result}");
    assert_eq!(result["conversation_roles"], "not_applied", "{result}");
    assert_eq!(result["conversation_roles_reason"], reason, "{result}");
}
/// The same installation, as a restarted server would open it.
fn reopened(f: &Fixture) -> (tempfile::TempDir, Store) {
    let copy = tempfile::tempdir().unwrap();
    for file in std::fs::read_dir(f._dir.path()).unwrap() {
        let file = file.unwrap();
        if file.file_type().unwrap().is_file() {
            std::fs::copy(file.path(), copy.path().join(file.file_name())).unwrap();
        }
    }
    let path = copy.path().join(f.store.path().file_name().unwrap());
    let store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    (copy, store)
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

    for change in ["none", "demoted", "manages no longer"] {
        let (f, sources, origin) = handoff_reads::fixture(disposition, [0, 1, 2], true);
        if change == "manages no longer" {
            created_by(&f, 0);
        } else {
            created_by(&f, 3);
            set_role(&f, "promote", 0, "manager");
        }
        let origin = change_scope(&f, &origin, RoleScope::Conversation);
        let receipt = capture(&f, &sources, &origin, disposition);
        if change != "none" {
            // Losing the role after the switch keeps the roles of the call.
            let reason = if change == "demoted" {
                set_role(&f, "demote", 0, "participant");
                "conversation-changed"
            } else {
                // The right went without a change of the conversation.
                created_by(&f, 3);
                "requester-not-manager"
            };
            let record = f.store.complete_native_handoff(&receipt).unwrap().unwrap();
            assert_eq!(record.state, OperationState::Completed);
            kept(&record.result.unwrap(), reason);
            assert_eq!(role(&f, "session", &f.pids[0]).as_deref(), Some("observer"));
            assert_eq!(conversation_role(&f, 0), "participant");
        } else {
            let record = f.store.complete_native_handoff(&receipt).unwrap().unwrap();
            assert_eq!(record.state, OperationState::Completed);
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
    // One that changed no conversation role cancels nothing.
    for case in ["cancels them", "older build", "keeps the roles"] {
        let (old, keeps) = (case == "older build", case == "keeps the roles");
        let open = old || keeps;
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
        if keeps {
            set_role(&f, "newer", 2, "agent");
        }
        let record = f.store.complete_native_handoff(&receipt).unwrap().unwrap();
        assert_eq!(record.state, OperationState::Completed);
        if keeps {
            kept(&record.result.unwrap(), "conversation-changed");
        }
        let expected = if open { "pending" } else { "cancelled" };
        assert_eq!(state(&f.store, &id), expected);

        // Open the same files as a restarted server would.
        let (copy, store) = reopened(&f);
        let path = copy.path().join(f.store.path().file_name().unwrap());
        assert_eq!(state(&store, &id), expected);
        let join = MembershipAction::Join {
            invitation_id: id.clone(),
        };
        assert_eq!(run(&store, &key, "join", join).is_ok(), open, "{case}");
        drop(store);
        // Whoever could still join did, and that loads.
        let expected = if open { "joined" } else { "cancelled" };
        let again = Store::open_owned_for_test(&path, Limits::default()).unwrap();
        assert_eq!(state(&again, &id), expected);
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
    // The switch already happened. The answer promises nothing about it.
    let decision = cancel.result.unwrap();
    assert_eq!(decision["disposition"], "cancel_requested");
    assert_eq!(decision["state_at_decision"], "preparing");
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
    // Leaving ends the source's own connection. Any other one can end just as
    // well between the switch and its record, and the switch stays a fact.
    for change in ["exact", "bindings-immutable", "observer", "incoming"] {
        let leaves = matches!(change, "exact" | "bindings-immutable");
        let disposition = if leaves {
            OutgoingDisposition::Leave
        } else {
            OutgoingDisposition::Observe
        };
        let (f, sources, origin) = handoff_custody::fixture(disposition);
        let receipt = capture(&f, &sources, &origin, disposition);
        let original = &sources[if change == "incoming" { 2 } else { 0 }];
        let given = role(&f, "session", &f.pids[0]);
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
        let result = f.store.complete_native_handoff(&receipt).unwrap().unwrap();
        assert_eq!(result.state, OperationState::Completed, "{change}");
        assert_eq!(result.effects[0].attempt, 1);
        assert_eq!(
            role(&f, "session", &f.pids[0]).as_deref(),
            (!leaves).then_some("observer")
        );
        assert_eq!(role(&f, "session", &f.pids[2]), given);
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
    }
}
/// A switch happened with the people of its own time. What changes before its
/// record keeps the last word, and never undoes it.
#[test]
fn a_change_right_after_the_switch_never_undoes_it_and_is_never_overwritten() {
    use connect_protocol::membership::MembershipAction::UpdateRole;
    let conversation_role = |store: &Store, cid: &str, pid: &str| {
        let c = store.connection().unwrap();
        let member = crate::membership::journal::participant(&c, cid, pid).ok()?;
        member.active.then_some(member.role)
    };
    for change in [
        "outgoing role",
        "incoming role",
        "bystander role",
        "outgoing",
        "caller",
        "incoming",
    ] {
        let (f, sources, origin) = handoff_custody::fixture(OutgoingDisposition::Observe);
        let origin = change_scope(&f, &origin, RoleScope::Conversation);
        let receipt = capture(&f, &sources, &origin, OutgoingDisposition::Observe);
        match change {
            "outgoing role" | "incoming role" | "bystander role" => {
                let member = match change {
                    "outgoing role" => 0,
                    "incoming role" => 2,
                    _ => 1,
                };
                let change = UpdateRole {
                    participant_id: f.pids[member].clone(),
                    role: "supervisor".into(),
                };
                f.change_member(&f.admin, "newer-default-role".into(), change);
                f.republish_session();
            }
            "outgoing" => drop(f.remove_member(0)),
            "caller" => drop(f.remove_member(1)),
            _ => drop(f.remove_member(2)),
        }
        let before: Vec<_> = f.pids[..3]
            .iter()
            .map(|pid| conversation_role(&f.store, &f.cid, pid))
            .collect();
        let done = f.store.complete_native_handoff(&receipt);
        let record = done.unwrap_or_else(|error| panic!("{change}: {error}"));
        let record = record.unwrap_or_else(|| panic!("{change}: not recorded"));
        assert_eq!(record.state, OperationState::Completed, "{change}");
        kept(&record.result.unwrap(), "conversation-changed");
        let after = |store: &Store| -> Vec<_> {
            f.pids[..3]
                .iter()
                .map(|pid| conversation_role(store, &f.cid, pid))
                .collect()
        };
        assert_eq!(after(&f.store), before, "{change}");
        // What was decided is read back after a restart, not decided again.
        let (_copy, store) = reopened(&f);
        assert_eq!(after(&store), before, "{change}: after a restart");
        let c = store.connection().unwrap();
        let saved = crate::runtime_membership::topology::settled(&c, origin.record_id()).unwrap();
        let (state, result) = saved.unwrap().recorded_for_test();
        assert_eq!(state, OperationState::Completed, "{change}");
        kept(&result, "conversation-changed");
    }
}
/// The switch keeps the Session's turn until its record, so the call itself
/// can't have changed. If it did, that is a fault, and nothing is guessed.
#[test]
fn a_handoff_is_not_recorded_over_a_newer_revision_of_its_own_call() {
    let (f, sources, origin) = handoff_custody::fixture(OutgoingDisposition::Observe);
    let origin = change_scope(&f, &origin, RoleScope::Conversation);
    let receipt = capture(&f, &sources, &origin, OutgoingDisposition::Observe);
    let newer = Action::Role {
        participant_id: f.pids[1].clone(),
        role: "supervisor".into(),
    };
    f.session_control(0, "newer-session-role", 3, newer)
        .unwrap();
    let journal = f.count("journal");
    assert!(f.store.complete_native_handoff(&receipt).unwrap().is_none());
    assert_eq!(f.count("journal"), journal);
    assert_eq!(
        role(&f, "session", &f.pids[0]).as_deref(),
        Some("participant")
    );
    let get = OperationAction::Get {
        operation_id: origin.request().operation_id.clone(),
    };
    let record = f.store.execute_operation_action(&f.admin, get).unwrap();
    assert!(record.result.is_none());
    assert_eq!(record.effects[0].state, EffectState::Confirmed);
}
/// Somebody who doesn't manage asks for the roles both people already have
/// in the conversation. Nothing changes, so it is allowed at the switch's
/// record as it was at admission, and the handoff counts for the conversation.
#[test]
fn someone_who_does_not_manage_repeats_existing_roles_and_they_are_recorded() {
    let disposition = OutgoingDisposition::Observe;
    let (f, sources, origin) = handoff_reads::fixture(disposition, [0, 1, 2], true);
    set_role(&f, "default-0", 0, "observer");
    set_role(&f, "default-2", 2, "agent");
    f.session_control(
        0,
        "call-role",
        f.runtime_session().session.topology_revision,
        Action::Role {
            participant_id: f.pids[0].clone(),
            role: "agent".into(),
        },
    )
    .unwrap();
    created_by(&f, 3);
    let origin = change_scope(&f, &origin, RoleScope::Conversation);
    let receipt = capture(&f, &sources, &origin, disposition);
    let record = f.store.complete_native_handoff(&receipt).unwrap().unwrap();
    assert_eq!(record.state, OperationState::Completed);
    let result = record.result.unwrap();
    assert!(result["conversation_roles"].is_null(), "{result}");
    assert!(result["conversation_roles_reason"].is_null(), "{result}");
    assert!(result["conversation_revision"].is_u64(), "{result}");
    let c = f.store.connection().unwrap();
    let conversation_role = |member: usize| {
        crate::membership::journal::participant(&c, &f.cid, &f.pids[member])
            .unwrap()
            .role
    };
    assert_eq!(conversation_role(0), "observer");
    assert_eq!(conversation_role(2), "agent");
}
/// The requester stops managing, or the conversation changes, after the
/// request was admitted and before the switch. The switch reads the request again and refuses: nothing is
/// switched, in the call or in the conversation.
#[test]
fn a_requester_who_stops_managing_before_the_switch_switches_nothing() {
    let disposition = OutgoingDisposition::Observe;
    for change in ["none", "demoted", "manages no longer", "somebody else"] {
        let (f, sources, origin) = handoff_reads::fixture(disposition, [0, 1, 2], true);
        if change == "manages no longer" {
            created_by(&f, 0);
        } else {
            created_by(&f, 3);
            set_role(&f, "promote", 0, "manager");
        }
        let origin = change_scope(&f, &origin, RoleScope::Conversation);
        match change {
            // The request names the conversation's revision.
            "somebody else" => set_role(&f, "other", 3, "agent"),
            "demoted" => set_role(&f, "demote", 0, "participant"),
            // The right goes without a change of the conversation.
            "manages no longer" => created_by(&f, 3),
            _ => {}
        }
        let journal = f.count("journal");
        let read = f.store.try_native_handoff_read(&origin, &sources);
        if change == "none" {
            assert!(read.is_ok(), "{change}");
            continue;
        }
        assert_eq!(read.err().unwrap().code, "forbidden", "{change}");
        assert_eq!(f.count("journal"), journal, "{change}");
        assert_eq!(
            role(&f, "session", &f.pids[0]).as_deref(),
            Some("participant"),
            "{change}"
        );
        let get = OperationAction::Get {
            operation_id: origin.request().operation_id.clone(),
        };
        let record = f.store.execute_operation_action(&f.admin, get).unwrap();
        assert!(record.result.is_none(), "{change}");
    }
}
