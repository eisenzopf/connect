use super::*;
use std::cell::Cell;

thread_local! {static READS:Cell<usize>=const {Cell::new(0)};}
fn trace(sql: &str) {
    let s = sql.trim_start().to_ascii_uppercase();
    if s.starts_with("SELECT ") || s.starts_with("WITH ") {
        READS.set(READS.get() + 1);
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
            READS.set(0);
            let recipients =
                crate::session_control::resources(&c, &f.store, &actor, &command).unwrap();
            c.trace(None);
            (READS.get(), recipients)
        };
        let (cold, expected) = measure("before");
        f.store.load_runtime_memberships().unwrap();
        let (fresh, ids) = measure("fresh");
        let (repeated, same) = measure("fresh");
        eprintln!(
            "{} scope reads before={cold} active={fresh} repeated={repeated}",
            r.action.name()
        );
        assert_eq!(expected, ids);
        assert_eq!(ids, same);
        assert!(cold > fresh);
        assert_eq!((fresh, repeated), (1, 0));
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
