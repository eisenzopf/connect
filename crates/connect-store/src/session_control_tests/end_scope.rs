//! Compare fresh Session-end authorization across confirmed roster publications.
//! A historical receipt always checks its own original scope.
use super::*;

fn end(f: &Fixture, rev: u64) -> Request {
    f.request(
        "end",
        Some(rev),
        Action::End {
            reason_code: 200,
            reason: "cleared".into(),
        },
    )
}

fn grant(f: &Fixture, index: usize, ops: &[&str], recipients: Vec<String>) -> crate::Actor {
    let key = f
        .store
        .issue(
            &f.ids[index],
            Scope {
                operations: ops.iter().map(|op| op.to_string()).collect(),
                recipients,
            },
            crate::now() + 3600,
        )
        .unwrap();
    f.store.credential_metadata(&key.id).unwrap().actor
}

// The service supplies the confirmed roster. Exercise the actual Store
// installation, including the same conversation key and participant epochs.
fn publish(f: &Fixture, declined: bool) {
    f.store.load_runtime_memberships().unwrap();
    let snapshot = f.store.membership_snapshot(&f.keys[0], &f.cid).unwrap();
    let (conversation_k, tenant) = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT conversation_k,tenant_id FROM conversations WHERE id=?1",
            [&f.cid],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    let members = f
        .pids
        .iter()
        .enumerate()
        .map(|(index, pid)| {
            let member = snapshot
                .participants
                .iter()
                .find(|member| &member.participant_id == pid)
                .unwrap()
                .clone();
            let state = match index {
                0 | 1 => "present",
                3 if declined => "left",
                _ => "invited",
            };
            crate::RuntimeRosterMember {
                member,
                invitation: None,
                state: state.into(),
                role: "participant".into(),
                accepted: (index == 1).then(|| json!({"audio":["opus"]})),
            }
        })
        .collect();
    let revision = 1 + u64::from(declined);
    let now = crate::now();
    f.store
        .publish_runtime_roster(crate::RuntimeRoster {
            closed: false,
            codec_policy: None,
            record_retention: None,
            terminal_reason_code: None,
            record_connections: Vec::new(),
            counterpart_identity: f.ids[1].clone(),
            session: SessionView {
                id: f.invite().session_id,
                conversation_id: f.cid.clone(),
                state: "accepted".into(),
                media: vec!["audio".into()],
                intent: Some("conference".into()),
                capabilities_offer: Some(json!({"audio":["opus","g.711-mu"],"video":["vp8"]})),
                codec_preferences: Vec::new(),
                is_main: true,
                revision: revision + 1,
                topology_revision: revision,
                created_at: now,
                updated_at: now,
                ended_reason: None,
            },
            reconnect_deadline: None,
            initiator_identity: f.ids[0].clone(),
            conversation_k,
            conversation_revision: snapshot.revision,
            tenant,
            members,
        })
        .unwrap();
}

#[test]
fn one_generation_covers_issuer_manager_pending_targets_and_departures() {
    let f = Fixture::new();
    let all = || vec!["*".to_string()];
    let caller = grant(&f, 1, &["session.end"], all());
    let manager = grant(&f, 2, &["session.end", "session.manage"], all());
    let unaccepted = grant(&f, 2, &["session.end"], all());
    let missing = grant(&f, 1, &["session_get"], all());
    let narrow = grant(&f, 1, &["session.end"], f.ids[..3].to_vec());
    let request = end(&f, 1);
    assert!(f
        .store
        .live_session_end(&caller, &request)
        .unwrap()
        .is_none());
    publish(&f, false);
    let check = |a: &crate::Actor| {
        f.store
            .live_session_end(a, &request)
            .map(|scope| scope.unwrap().targets)
            .map_err(|e| e.code)
    };
    let before = [
        check(&caller),
        check(&manager),
        check(&unaccepted),
        check(&missing),
        check(&narrow),
    ];
    let mut expected = f.ids.clone();
    expected.sort();
    assert_eq!(
        before,
        [
            Ok(expected.clone()),
            Ok(expected),
            Err("forbidden".into()),
            Err("forbidden".into()),
            Err("forbidden".into())
        ]
    );
    publish(&f, false);
    assert_eq!(
        before,
        [
            check(&caller),
            check(&manager),
            check(&unaccepted),
            check(&missing),
            check(&narrow)
        ]
    );
    let live = |a: &crate::Actor, r: &Request| f.store.live_session_end(a, r);
    let plan = live(&caller, &request).unwrap().unwrap();
    assert_eq!(plan.issuer.participant_id, f.pids[1]);
    assert_eq!(plan.issuer.membership_epoch, 1);
    assert_eq!(plan.view.session.topology_revision, 1);
    assert!(plan.generation.current());
    let mut wrong = request.clone();
    wrong.by_participant = Some(f.pids[0].clone());
    assert!(live(&caller, &wrong).is_err());
    wrong.by_participant = None;
    wrong.conversation_id = "other".into();
    assert!(live(&caller, &wrong).is_err());
    let mut expired = caller.clone();
    expired.expires_at = crate::now();
    assert!(live(&expired, &request).is_err());
    publish(&f, true);
    assert!(!plan.generation.current());
    let next = live(&narrow, &end(&f, 2)).unwrap().unwrap();
    assert_eq!(next.view.session.topology_revision, 2);
    assert_eq!(next.targets.len(), 3);
    assert!(!next.targets.contains(&f.ids[3]));
}

#[test]
fn a_stale_or_rolled_back_end_never_consumes_the_live_roster() {
    let f = Fixture::new();
    f.store.load_runtime_memberships().unwrap();
    f.apply(0, f.invite());
    f.accept(1, 0);
    let caller = grant(&f, 1, &["session.end"], vec!["*".into()]);
    let request = end(&f, 1);
    let apply = |request| {
        f.store.execute(
            &caller.credential_id,
            &Operation::SessionControl { request },
        )
    };
    let current = || f.store.live_session_end(&caller, &request).unwrap();
    let mut stale = end(&f, 0);
    stale.operation_id = "stale-end".into();
    assert_eq!(apply(stale).unwrap_err().code, "conflict");
    assert_eq!(current().unwrap().view.session.topology_revision, 1);
    f.store
        .connection()
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail_live_end BEFORE UPDATE OF state ON sessions WHEN NEW.state='ended'
         BEGIN SELECT RAISE(ABORT,'injected failure'); END;",
        )
        .unwrap();
    assert!(apply(request.clone()).is_err());
    f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_live_end")
        .unwrap();
    let valid = current().unwrap();
    assert_eq!(valid.view.session.topology_revision, 1);
    let original = apply(request.clone()).unwrap();
    assert_eq!(result(original.clone()).session.state, "ended");
    assert!(!valid.generation.current());
    assert!(current().is_none());
    assert_eq!(apply(request.clone()).unwrap(), original);
    let mut changed = request;
    changed.action = Action::End {
        reason_code: 200,
        reason: "changed".into(),
    };
    assert_eq!(apply(changed).unwrap_err().code, "conflict");
}

#[cfg(feature = "test-support")]
#[test]
fn active_end_authority_eliminates_the_topology_reads_but_preserves_receipt_lookup() {
    use std::cell::Cell;
    thread_local! {static READS: Cell<(usize, usize)> = const {Cell::new((0, 0))};}
    fn trace(sql: &str) {
        let sql = sql.trim_start().to_ascii_uppercase();
        if sql.starts_with("SELECT ") || sql.starts_with("WITH ") {
            let (total, receipts) = READS.get();
            let receipt = sql.contains("OPERATION_CONTROL_RECEIPTS")
                && !sql.contains("SESSION_PARTICIPANTS")
                && !sql.contains("FROM SESSIONS");
            READS.set((total + 1, receipts + usize::from(receipt)));
        }
    }
    let f = Fixture::new();
    let actor = grant(&f, 1, &["session.end"], vec!["*".into()]);
    let measure = |operation: &str| {
        let mut request = end(&f, 1);
        request.operation_id = operation.into();
        READS.set((0, 0));
        f.store.connection().unwrap().trace(Some(trace));
        // The first attempt also loads the members and publishes the roster.
        if operation == "unloaded-original" {
            publish(&f, false);
        }
        let ids = f
            .store
            .live_session_end(&actor, &request)
            .unwrap()
            .unwrap()
            .targets;
        let mut c = f.store.connection().unwrap();
        assert!(
            crate::operations::receipts::receipt(&c, &actor.identity_id, operation)
                .unwrap()
                .is_none()
        );
        c.trace(None);
        let reads = READS.get();
        crate::native_handoff_pilot_for_test::watch(&mut c);
        (reads, ids)
    };
    let (before, old) = measure("unloaded-original");
    // An absent durable receipt is never memoized. Both attempts must ask
    // the journal, and neither may reload the active Session roster.
    let (after, live) = measure("active-original");
    let (again, repeated) = measure("active-original");
    eprintln!("end scope (reads, receipts) before={before:?} active={after:?} repeated={again:?}");
    assert_eq!(live, old);
    assert_eq!(repeated, live);
    assert!(before.0 > after.0);
    // Receipts are in the owner's index too, so an active end reads no table.
    assert_eq!(after, (0, 0));
    assert_eq!(again, after);
    // The absence was looked up each time: the same question finds the
    // receipt once this member commits a command under that name.
    f.store
        .execute(
            &f.keys[1],
            &Operation::ReceiptPreferencesSet {
                request_id: "active-original".into(),
                conversation_id: f.cid.clone(),
                delivery: true,
                read: false,
            },
        )
        .unwrap();
    assert!(crate::operations::receipts::receipt(
        &f.store.connection().unwrap(),
        &actor.identity_id,
        "active-original"
    )
    .unwrap()
    .is_some());
}
