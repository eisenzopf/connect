//! Explicit Mac residency probe. Only the Session owner is exercised. Core,
//! packet delivery, the signed adapter and the journal are separate checks.
use super::*;
use std::time::Instant;

fn key(n: usize) -> SessionKey {
    SessionKey {
        tenant: TenantId::new(format!("tenant-{}", n % 32)).unwrap(),
        session: SessionId::new(format!("session-{n}")).unwrap(),
    }
}

fn populate(rt: &Runtime, n: usize, pending: bool) {
    let slot = rt.open(key(n)).unwrap();
    rt.turn(slot, 0, |s| {
        for (connection, participant) in [("laptop", "alice"), ("bob", "bob"), ("phone", "alice")] {
            s.admit_attachment(c(connection), p(participant)).unwrap();
        }
        for track in ["audio", "video"] {
            s.subscribe(e("laptop", "bob", track)).unwrap();
            s.subscribe(e("bob", "laptop", track)).unwrap();
        }
        if pending {
            let mut request = replace(&format!("unrelated-{n}"), None);
            request.deadline = 10_000 + n as u64;
            assert!(matches!(
                s.admit_replacement(request),
                Ok(AdmitOutcome::Accepted(_))
            ));
        }
    })
    .unwrap();
}

fn exercise(rt: &Runtime, n: usize, background: u64) -> SessionWork {
    let before = rt.stats();
    assert_eq!(before.resident, background + 1);
    let slot = rt.resolve(&key(n)).unwrap();
    let work = rt
        .turn(slot, 1, |s| {
            let request = replace("focus", None);
            let AdmitOutcome::Accepted(effects) = s.admit_replacement(request.clone()).unwrap()
            else {
                panic!("unexpected replay")
            };
            let generation = effects
                .iter()
                .find_map(|effect| match effect {
                    Effect::Prepare { generation, .. } => Some(*generation),
                    _ => None,
                })
                .expect("candidate preparation");
            let original = &request.original;
            assert_eq!(
                s.observe_ready(original, &request.required[0], generation + 1)
                    .0,
                ReadyOutcome::Stale
            );
            assert!(s.begin_cut(original, 1).is_err());
            for track in &request.required {
                s.observe_ready(original, track, generation);
            }
            let plan = s.begin_cut(original, 2).unwrap();
            s.complete_cut(&plan.attempt, CutOutcome::Published, 3)
                .unwrap();
            assert_eq!(s.edges().count(), 4);
            assert!(s
                .edges()
                .all(|e| e.source != c("laptop") && e.receiver != c("laptop")));
            assert_eq!(s.work().edges_changed, 12);
            assert_eq!(s.work().publications, 1);
            s.work()
        })
        .unwrap();
    let after = rt.stats();
    assert_eq!(after.directory_lookups - before.directory_lookups, 1);
    assert_eq!(after.turns - before.turns, 1);
    assert_eq!(after.deadlines_fired, before.deadlines_fired);
    assert!(rt.fire_due(1_001).unwrap().is_empty());
    assert_eq!(rt.stats().deadlines_fired, before.deadlines_fired);
    eprintln!(
        "unrelated={background} resident={} turns=1 lookups=1 due=0 {work:?}",
        before.resident
    );
    rt.close(slot).unwrap();
    work
}

#[test]
#[ignore = "explicit 100k resident Session probe with active routes and deadlines"]
fn doubling_resident_sessions_preserves_work() {
    let model =
        RuntimeModel::from_yaml(include_bytes!("../../../../orchestration/connect.yaml")).unwrap();
    let rt = Runtime::with_model(model, 32, 8);
    let began = Instant::now();
    for n in 0..50_000 {
        populate(&rt, n, true);
    }
    populate(&rt, 100_000, false);
    let first = exercise(&rt, 100_000, 50_000);
    for n in 50_000..100_000 {
        populate(&rt, n, true);
    }
    populate(&rt, 100_001, false);
    assert_eq!(first, exercise(&rt, 100_001, 100_000));
    assert_eq!(rt.stats().resident, 100_000);
    for n in [0, 49_999, 50_000, 99_999] {
        rt.read(rt.resolve(&key(n)).unwrap(), |s| {
            assert_eq!(s.edges().count(), 4);
            assert_eq!(
                s.receipt(&o(&format!("unrelated-{n}"))).unwrap().state,
                ReceiptState::Preparing
            );
        })
        .unwrap();
    }
    assert_eq!(rt.fire_due(10_000).unwrap().len(), 1);
    assert_eq!(rt.stats().deadlines_fired, 1);
    eprintln!(
        "first unrelated deadline fired alone after {:?}",
        began.elapsed()
    );
}
