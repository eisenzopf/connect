use super::*;
use std::cell::Cell;

thread_local! {static READS:Cell<(usize,usize)>=const {Cell::new((0,0))};}
fn trace(sql: &str) {
    let s = sql.trim_start().to_ascii_uppercase();
    if s.starts_with("SELECT ") || s.starts_with("WITH ") {
        let (total, receipts) = READS.get();
        let exact_lookup = s
            .contains("O.RECORD_ID FROM OPERATIONS O JOIN OPERATION_CONTROL_RECEIPTS")
            && s.contains("WHERE O.OWNER_ID=")
            && s.contains("AND O.OPERATION_ID=")
            && !s.contains("SESSION_PARTICIPANTS")
            && !s.contains("FROM SESSIONS");
        READS.set((total + 1, receipts + usize::from(exact_lookup)));
    }
}

#[test]
fn pending_control_reads_only_the_original_receipt_and_fences_its_exact_epoch() {
    for accept in [false, true] {
        let f = Fixture::new();
        f.apply(0, f.invite());
        let actor = f.store.revalidate(&f.keys[1]).unwrap();
        let action = if accept {
            Action::Accept {
                capabilities: json!({"audio":["opus"]}),
            }
        } else {
            Action::Reject {
                reason_code: 486,
                reason: "busy".into(),
            }
        };
        let r = f.request("reply", Some(0), action);
        let measure = |op: &str| {
            let mut command = r.clone();
            command.operation_id = op.into();
            let mut c = f.store.connection().unwrap();
            c.trace(Some(trace));
            READS.set((0, 0));
            let recipients =
                crate::session_control::resources(&c, &f.store, &actor, &command).unwrap();
            c.trace(None);
            crate::native_handoff_pilot_for_test::watch(&mut c);
            (READS.get(), recipients)
        };
        let (cold, expected) = measure("before");
        f.store.load_runtime_memberships().unwrap();
        let (fresh, ids) = measure("fresh");
        let (repeated, same) = measure("fresh");
        eprintln!(
            "{} scope (reads, receipts) before={cold:?} active={fresh:?} repeated={repeated:?}",
            r.action.name()
        );
        assert_eq!(expected, ids);
        assert_eq!(ids, same);
        assert!(cold.0 > fresh.0);
        // Even consecutive attempts must look for a newly committed receipt.
        // The running Session supplies the entire current scope both times.
        assert_eq!(fresh, (1, 1));
        assert_eq!(repeated, fresh);
        let mut changed = r.clone();
        changed.by_participant = Some(f.pids[2].clone());
        assert!(f.store.live_invitation_reply(&actor, &changed).is_err());
        let mut narrow = actor.clone();
        narrow.scope.recipients = vec![actor.identity_id.clone()];
        assert!(f.store.live_invitation_reply(&narrow, &r).is_err());
        let scope = f.store.live_invitation_reply(&actor, &r).unwrap().unwrap();
        assert_eq!(scope.participant, f.pids[1]);
        assert_eq!(scope.epoch, 1);
        assert!(scope.generation.current());
        let mut stale = r.clone();
        stale.expected_revision = Some(1);
        stale.operation_id = "stale".into();
        assert_eq!(
            f.store
                .execute(&f.keys[1], &Operation::SessionControl { request: stale })
                .unwrap_err()
                .code,
            "conflict"
        );
        assert!(scope.generation.current());
        let result = f.apply(1, r.clone());
        assert!(!scope.generation.current());
        assert_eq!(result, f.apply(1, r.clone()));
        assert!(f.store.live_invitation_reply(&actor, &r).unwrap().is_none());
        let view = f
            .store
            .session_view(&f.keys[0], &f.cid, &r.session_id)
            .unwrap();
        assert_eq!(view.topology_revision, 1);
        assert_eq!(view.state, if accept { "accepted" } else { "invited" });
    }
}

fn additional() -> Fixture {
    let mut f = Fixture::new();
    f.keys[1] = f
        .store
        .issue(&f.ids[1], Scope::operator(), crate::now() + 3600)
        .unwrap()
        .id;
    let invitation = |id: &str, rev, recipient: usize| {
        let mut r = f.invite();
        r.operation_id = id.into();
        r.expected_revision = rev;
        let Action::Invite { participants, .. } = &mut r.action else {
            unreachable!()
        };
        *participants = vec![f.pids[recipient].clone()];
        r
    };
    f.apply(0, invitation("initial-manager", None, 1));
    f.accept(1, 0);
    f.apply(1, invitation("manager-issued", Some(1), 2));
    f
}

#[test]
fn additional_invitation_requires_both_owner_and_issuer_for_accept_and_reject() {
    for live in [false, true] {
        for accept in [false, true] {
            let f = additional();
            if live {
                f.store.load_runtime_memberships().unwrap();
            }
            let action = if accept {
                Action::Accept {
                    capabilities: json!({"audio":["g.711-mu"]}),
                }
            } else {
                Action::Reject {
                    reason_code: 486,
                    reason: "busy".into(),
                }
            };
            let request = f.request("additional-reply", Some(2), action);
            for allowed in [0, 1] {
                let narrow = f
                    .store
                    .issue(
                        &f.ids[2],
                        Scope::collaboration(vec![f.ids[allowed].clone()]),
                        crate::now() + 3600,
                    )
                    .unwrap();
                let rejected = f.store.execute(
                    &narrow.id,
                    &Operation::SessionControl {
                        request: request.clone(),
                    },
                );
                assert_eq!(
                    rejected.err().map(|e| e.code).as_deref(),
                    Some("forbidden"),
                    "live={live} accept={accept} allowed={allowed}"
                );
            }
            let actor = f.store.revalidate(&f.keys[2]).unwrap();
            let actual = crate::session_control::resources(
                &f.store.connection().unwrap(),
                &f.store,
                &actor,
                &request,
            )
            .unwrap();
            let mut expected = f.ids[..3].to_vec();
            expected.sort();
            assert_eq!(actual, expected);
            let outcome = f.apply(2, request.clone());
            assert_eq!(outcome, f.apply(2, request));
        }
    }
}

#[test]
fn manager_readmission_never_revives_an_earlier_invitation() {
    use connect_protocol::membership::{MembershipAction, MembershipRequest};
    for live in [false, true] {
        let f = additional();
        if live {
            f.store.load_runtime_memberships().unwrap();
        }
        for (id, change) in [
            (
                "remove-manager",
                MembershipAction::Remove {
                    participant_id: f.pids[1].clone(),
                    reason: None,
                },
            ),
            (
                "readmit-manager",
                MembershipAction::Add {
                    identity_id: f.ids[1].clone(),
                    kind: IdentityKind::Ai,
                    role: "participant".into(),
                },
            ),
        ] {
            let rev = f
                .store
                .membership_snapshot(&f.keys[0], &f.cid)
                .unwrap()
                .revision;
            f.store
                .execute_membership(
                    &f.keys[0],
                    MembershipRequest {
                        operation_id: id.into(),
                        conversation_id: f.cid.clone(),
                        expected_revision: rev,
                        change,
                    },
                )
                .unwrap();
            let rev = f
                .store
                .session_view(&f.keys[0], &f.cid, "main-session")
                .unwrap()
                .topology_revision;
            let request = f.request(
                "stale-reply",
                Some(rev),
                Action::Accept {
                    capabilities: json!({"audio":["g.711-mu"]}),
                },
            );
            let result = f
                .store
                .execute(&f.keys[2], &Operation::SessionControl { request });
            assert_eq!(
                result.err().map(|e| e.code).as_deref(),
                Some("forbidden"),
                "live={live} after={id}"
            );
        }
    }
}
