//! Keep the actual 1,024-entry owner window, then retry an evicted update
//! against its immutable status response before and after a verified reopen.
use super::*;
use connect_protocol::transitions::OperationRecord;

const WINDOW: u64 = 1024;

fn update(n: u64) -> Request {
    req(
        &format!("role-{n}"),
        Some(n),
        Action::Role {
            participant_id: "pid2".into(),
            role: if n % 2 == 1 {
                "observer"
            } else {
                "participant"
            }
            .into(),
        },
    )
}

async fn check(w: &Writer, d: &Arc<Directory>, expected: &OperationRecord) {
    let actor = admission(d, 1, false).actor;
    let request = update(1);
    let op = &request.operation_id;
    assert_eq!(
        w.views.authorized_operation(d, &actor, op).unwrap(),
        *expected
    );
    let checks = Arc::new(AtomicUsize::new(0));
    let counter = checks.clone();
    assert!(matches!(
        w.execute(
            admission(d, 1, false),
            request.clone(),
            move || counter.fetch_add(1, Ordering::AcqRel) == 0,
            |_, _| panic!("a replay cannot publish")
        )
        .await,
        Ok(Outcome::Replay { revision: 2 })
    ));
    assert_eq!(checks.load(Ordering::Acquire), 1);
    let (answer, current) = w.views.result(d, 101, &actor, op).unwrap();
    assert_eq!(&answer, expected);
    let original = projection::control(&answer).unwrap().session;
    assert!(original.is_main && current.session.is_main);
    assert_eq!(original.topology_revision, 2);
    assert_eq!(current.session.topology_revision, WINDOW + 2);
    let mut changed = request.clone();
    changed.action = update(2).action;
    assert!(matches!(
        w.execute(
            admission(d, 1, false),
            changed.clone(),
            || false,
            |_, _| panic!("a revoked conflict cannot publish")
        )
        .await,
        Err(Refusal::Forbidden)
    ));
    assert!(matches!(
        w.execute(admission(d, 1, false), changed, || true, |_, _| panic!())
            .await,
        Err(Refusal::Conflict)
    ));
    assert!(matches!(
        w.execute(admission(d, 1, false), request, || false, |_, _| panic!())
            .await,
        Err(Refusal::Forbidden)
    ));
    let (original, extra) = w
        .journal
        .read(|r| {
            Ok((
                r.session_original(9, 1, "role-1")?,
                r.session_recovery(WINDOW as i64 + 3, 1)?,
            ))
        })
        .await
        .unwrap()
        .value;
    assert_eq!(original.unwrap().seq, 3);
    assert!(extra.is_empty());
}

#[tokio::test]
async fn evicted_update_preserves_exact_receipt_intent_and_current_authority_on_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("retained.sqlite");
    let mut w = writer(&path);
    w.limits.originals = WINDOW as usize;
    let d = room();
    first(&w, &d).await;
    w.execute(
        admission(&d, 2, false),
        req("join", Some(0), accept()),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    for n in 1..=WINDOW + 1 {
        let outcome = w
            .execute(admission(&d, 1, false), update(n), || true, |_, _| {})
            .await
            .unwrap();
        assert!(matches!(outcome, Outcome::Applied { revision, seq, cost }
            if revision == n + 1 && seq == n as i64 + 2 && cost.data_statements() == 2));
    }
    let actor = admission(&d, 1, false).actor;
    let saved = w.views.authorized_operation(&d, &actor, "role-1").unwrap();
    check(&w, &d, &saved).await;
    drop((w, d));
    let mut w = writer(&path);
    w.limits.originals = WINDOW as usize;
    // Mirror installation startup. Main selection follows the ordered
    // openings across the whole journal, independent of hydration order.
    w.catalog = Arc::new(Catalog::load(&w.journal).await.unwrap());
    w.views.seed(&w.catalog);
    let d = room();
    w.recover(d.clone(), SessionId::new("call").unwrap(), 101, || true)
        .await
        .unwrap();
    check(&w, &d, &saved).await;
}
