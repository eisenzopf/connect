//! Competition for a single advisory slot does not establish current authority.
use super::*;

fn current() -> Fixture {
    let mut f = Fixture::default();
    let prior = f.hint("first", 7);
    let key = OperationKey {
        operation_id: "current".parse().unwrap(),
        command: "stream.subscribe".into(),
        scope: prior.key.scope,
    };
    issued(&f.cache, &key).unwrap();
    remember(
        &f.cache,
        &key,
        &json!({
            "operation_id":"current","command_type":"stream.subscribe",
            "record_id":"opr_ready","state":"completed"
        }),
    )
    .unwrap()
    .unwrap()
    .publish(&f.cache)
    .unwrap();
    f
}

fn announce(f: &mut Fixture, operation: &str, record: &str, parent: &str, revision: u64) {
    let prior = f.driver.hints.values().next().unwrap();
    let hint = Envelope::from_value(json!({
        "v":2,"type":"operation.updated","id":format!("hint-{operation}"),"ts":chrono::Utc::now(),
        "cid":prior.key.scope.conversation_id,"sid":prior.key.scope.session_id,
        "connid":"first","operation_id":operation,
        "payload":{"operation_id":operation,"record_id":record,
            "command_type":"stream.reconcile","expected_revision":1,
            "state":"completed","revision":1,"subscription_record_id":parent,
            "stream_revision":revision,"journal_hint":true,"resources_changed":false}
    }))
    .unwrap();
    assert!(f.driver.hint(&f.cache, &hint).unwrap());
    assert_eq!(f.driver.hints.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_parent_change_cannot_rebind_an_operation_or_extend_its_expiry() {
    let mut f = current();
    let original = f.driver.deadline().unwrap();
    tokio::time::advance(Duration::from_secs(3)).await;
    announce(&mut f, "automatic", "opr_another", "opr_ready", 2);
    announce(&mut f, "different", "opr_auto", "opr_ready", 2);
    announce(&mut f, "newer", "opr_stale", "opr_ready", 1);
    announce(
        &mut f,
        "unrecognized",
        "opr_foreign",
        "opr_foreign_parent",
        2,
    );
    f.admit(&Arc::new(Semaphore::new(1)));
    assert!(f.driver.jobs.is_empty());
    assert_eq!(f.driver.deadline(), Some(original));
    let prior = f.driver.hints.values().next().unwrap();
    assert_eq!(prior.value.operation_id, "automatic");
    assert_eq!(prior.value.record_id, "opr_auto");
    assert_eq!(prior.value.subscription_record_id, "opr_parent");
}

#[tokio::test(start_paused = true)]
async fn a_blocked_current_read_keeps_one_slot_and_its_original_identity() {
    let mut f = current();
    let slots = Arc::new(Semaphore::new(1));
    let foreground = slots.acquire().await.unwrap();
    f.admit(&slots);
    tokio::time::advance(Duration::from_secs(1)).await;
    announce(&mut f, "selected", "opr_selected", "opr_ready", 2);
    let deadline = Instant::now() + Duration::from_secs(30);
    f.admit(&slots);
    assert!(f.driver.jobs.is_empty());
    tokio::time::advance(Duration::from_secs(1)).await;
    announce(&mut f, "pending", "opr_later", "opr_parent", 2);
    announce(&mut f, "duplicate", "opr_duplicate", "opr_ready", 2);
    announce(&mut f, "selected", "opr_selected", "opr_ready", 2);
    assert_eq!(f.driver.deadline(), Some(deadline));
    drop(foreground);
    let now = Instant::now();
    f.driver.wait(&slots, &f.abandoned).await;
    assert_eq!(Instant::now(), now);
    f.admit(&slots);
    assert_eq!(f.driver.jobs.len(), 1);
    assert!(f.driver.hints.is_empty());
    let job = &f.driver.jobs[0];
    assert_eq!(job.deadline, deadline);
    assert_eq!(job.key.operation_id.as_str(), "selected");
    let original = job.announced.as_ref().unwrap();
    assert_eq!(original.record_id, "opr_selected");
    assert_eq!(original.subscription_record_id, "opr_ready");
}
