//! A separate test process keeps this writer out of the process-wide SQL probe.
mod common;
use common::*;
use connect_durable::*;

#[tokio::test]
async fn lost_wakeup_delivers_only_committed_work_and_preserves_the_meter() {
    let file = db("receipt");
    let writer = open(&file);
    let failed = writer
        .fault_lose_wakeup(|tx| {
            tx.provision_tenant("rolled-back")?;
            Err::<(), _>(Error::Storage)
        })
        .await;
    assert!(matches!(failed, Err(Error::Storage)));
    assert!(writer
        .read(|r| r.tenant_by_id("rolled-back"))
        .await
        .unwrap()
        .value
        .is_none());
    let done = writer
        .fault_lose_wakeup(|tx| tx.provision_tenant("committed"))
        .await
        .unwrap();
    assert_eq!(done.group, 1);
    assert!(done.cost.data_statements() > 0);
    assert_eq!(
        writer
            .read(|r| r.tenant_by_id("committed"))
            .await
            .unwrap()
            .value,
        Some(done.value)
    );
    let fx = fixture(&writer).await;
    let first = writer
        .fault_lose_wakeup(move |tx| tx.accept(intent(fx, b"offer")).map(accepted))
        .await
        .unwrap();
    let op = first.value.op();
    let finished = writer
        .fault_lose_wakeup(move |tx| tx.finish(first.value, Outcome::Succeeded(None)))
        .await
        .unwrap();
    assert_eq!(finished.value.op, op);
    assert_eq!(finished.value.status().unwrap(), Status::Succeeded);
    let retry = writer
        .write_retained(move |tx| tx.accept(intent(fx, b"offer")))
        .await
        .unwrap();
    assert!(matches!(retry.value,Accept::Replay(row) if row == finished.value));
    writer.close();
}
