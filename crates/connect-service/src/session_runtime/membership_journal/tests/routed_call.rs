use super::*;
use std::sync::Mutex;

fn assistant() -> connect_store::Actor {
    connect_store::Actor {
        identity_id: "id2".into(),
        credential_id: "assistant".into(),
        scope: connect_store::Scope::collaboration(vec!["*".into()]),
        expires_at: i64::MAX,
    }
}

/// The route credential (member 1) invites the assistant (member 2), who
/// accepts, as one routed call under the name "call".
async fn call(
    w: &Writer,
    d: &Arc<Directory>,
    delegate: connect_store::Actor,
) -> Result<Outcome, Refusal> {
    let room = d.clone();
    w.call_turn(
        admission(d, 1, true),
        req("route-invite", None, invite(&["pid2"])),
        req("route-accept", Some(0), accept()),
        delegate,
        move |_| Ok(admission(&room, 2, false)),
        || true,
    )
    .await
}

/// Every Session batch a writer job appends, by its number of facts.
fn batches(w: &Writer) -> Arc<Mutex<Vec<usize>>> {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let record = seen.clone();
    w.journal.fault_fail_next_commit(move |facts| {
        record.lock().unwrap().push(facts.len());
        false
    });
    seen
}

async fn saved(w: &Writer) -> usize {
    w.journal
        .read(|r| r.session_history(9, 11, 0, 16))
        .await
        .unwrap()
        .value
        .len()
}

fn roster(w: &Writer) -> (connect_session_runtime::membership::Phase, u64) {
    w.runtime
        .read_membership(slot(w), |m| (m.phase(), m.revision()))
        .unwrap()
}

#[tokio::test]
async fn a_routed_call_is_one_writer_job_holding_both_decisions() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("session.sqlite");
    let w = writer(&path);
    let d = room();
    let seen = batches(&w);
    let Outcome::Applied { seq, cost, .. } = call(&w, &d, assistant()).await.unwrap() else {
        panic!("expected a fresh call")
    };
    assert_eq!(*seen.lock().unwrap(), vec![2], "one append, two decisions");
    assert_eq!(saved(&w).await, 2);
    // One INSERT for both facts and at most one for whom they are for.
    assert!(
        cost.data_statements() <= 2,
        "an admitted call cost {} data statements",
        cost.data_statements()
    );
    println!(
        "admitted call: {} statements, {} of them data",
        cost.statements,
        cost.data_statements()
    );
    assert_eq!(
        roster(&w),
        (connect_session_runtime::membership::Phase::Accepted, 1)
    );
    let view = w.views.session("call").unwrap();
    assert_eq!(
        (view.state.as_str(), view.topology_revision),
        ("accepted", 1)
    );
    let invited = w.views.operation("id1", "route-invite").unwrap();
    let answered = w.views.operation("id2", "route-accept").unwrap();
    assert_eq!(invited.expected_revision, None);
    assert_eq!(answered.expected_revision, Some(0));
    assert!(seq > 0);

    // The same call again replays its original and appends nothing.
    assert!(matches!(
        call(&w, &d, assistant()).await.unwrap(),
        Outcome::Replay { .. }
    ));
    assert_eq!(*seen.lock().unwrap(), vec![2]);
    assert_eq!(saved(&w).await, 2);

    // After a restart the pair is read back as two ordinary decisions.
    drop(w);
    let w = writer(&path);
    Catalog::load(&w.journal).await.unwrap();
    w.recover(d.clone(), SessionId::new("call").unwrap(), 101, || true)
        .await
        .unwrap();
    assert_eq!(
        roster(&w),
        (connect_session_runtime::membership::Phase::Accepted, 1)
    );
}

#[tokio::test]
async fn a_lost_save_leaves_neither_the_invitation_nor_the_acceptance() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("session.sqlite"));
    let d = room();
    w.journal.fault_fail_next_commit(|_| true);
    assert!(call(&w, &d, assistant()).await.is_err());
    assert_eq!(saved(&w).await, 0);
    assert!(w.views.session("call").is_none());
    assert!(w.views.operation("id1", "route-invite").is_none());
    assert!(w.views.operation("id2", "route-accept").is_none());
    assert_eq!(
        roster(&w).0,
        connect_session_runtime::membership::Phase::Reserved
    );
    // Nothing of the name was kept: the same call can be decided again.
    assert!(matches!(
        call(&w, &d, assistant()).await.unwrap(),
        Outcome::Applied { .. }
    ));
    assert_eq!(saved(&w).await, 2);
}

#[tokio::test]
async fn a_refused_acceptance_takes_the_invitation_with_it_and_writes_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("session.sqlite"));
    let d = room();
    let seen = batches(&w);
    // The assistant's credential may not reach the caller.
    let mut denied = assistant();
    denied.scope.recipients.clear();
    assert!(call(&w, &d, denied).await.is_err());
    // The assistant's admission is refused outright.
    assert_eq!(
        w.call_turn(
            admission(&d, 1, true),
            req("route-invite", None, invite(&["pid2"])),
            req("route-accept", Some(0), accept()),
            assistant(),
            |_| Err(Refusal::Forbidden),
            || true,
        )
        .await
        .unwrap_err(),
        Refusal::Forbidden
    );
    // Somebody other than the one invitee answers.
    let room = d.clone();
    assert!(w
        .call_turn(
            admission(&d, 1, true),
            req("route-invite", None, invite(&["pid2"])),
            req("route-accept", Some(0), accept()),
            assistant(),
            move |_| Ok(admission(&room, 3, false)),
            || true,
        )
        .await
        .is_err());
    // The caller's authority ends before the commit.
    let room = d.clone();
    assert!(w
        .call_turn(
            admission(&d, 1, true),
            req("route-invite", None, invite(&["pid2"])),
            req("route-accept", Some(0), accept()),
            assistant(),
            move |_| Ok(admission(&room, 2, false)),
            || false,
        )
        .await
        .is_err());
    assert_eq!(saved(&w).await, 0);
    assert!(w.views.session("call").is_none());
    assert!(w.views.operation("id1", "route-invite").is_none());
    assert_eq!(
        roster(&w).0,
        connect_session_runtime::membership::Phase::Reserved
    );
    assert!(seen.lock().unwrap().iter().all(|facts| *facts == 2));
    assert!(matches!(
        call(&w, &d, assistant()).await.unwrap(),
        Outcome::Applied { .. }
    ));
    assert_eq!(saved(&w).await, 2);
}

#[tokio::test]
async fn a_call_name_never_invites_into_a_session_something_else_opened() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("session.sqlite"));
    let d = room();
    first(&w, &d).await;
    let before = saved(&w).await;
    let room = d.clone();
    assert!(w
        .call_turn(
            admission(&d, 1, false),
            req("route-invite", Some(0), invite(&["pid3"])),
            req("route-accept", Some(0), accept()),
            assistant(),
            move |_| Ok(admission(&room, 3, false)),
            || true,
        )
        .await
        .is_err());
    assert_eq!(saved(&w).await, before);
}

/// The paired save of a routed call must not open a way for a private
/// consultation's child commands to open a Session of their own.
#[tokio::test]
async fn a_consultation_join_can_still_never_open_a_session() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("session.sqlite"));
    let d = room();
    let stage = |initial: bool| {
        w.turn().stage_after(
            &w.runtime,
            admission(&d, 1, initial),
            req("pvj_join_invite", None, invite(&["pid2"])),
            Some(&w),
            None,
            None,
            Some("parent".into()),
        )
    };
    assert!(matches!(stage(true), Err(Refusal::WrongScope)));
    assert_eq!(saved(&w).await, 0);
    assert!(w.views.session("call").is_none());
    assert_eq!(
        roster(&w).0,
        connect_session_runtime::membership::Phase::Reserved
    );
    // The refusal staged nothing: an ordinary call can still open the name.
    assert!(matches!(
        call(&w, &d, assistant()).await.unwrap(),
        Outcome::Applied { .. }
    ));
}
