//! One installation in this process so every probe covers exactly one writer.
#![cfg(feature = "test-support")]
mod common;
#[path = "support/device_fixture.rs"]
mod device_fixture;
use common::*;
use connect_durable::{
    device_ledger::{Projection, Retirement},
    statement_probe::Probe,
    *,
};
use device_fixture::*;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::fmt::Write;

fn lifetime(op: OpKey, ready: bool) -> Projection {
    let state = if ready { "ready" } else { "retired" };
    let revision = if ready { 1 } else { 2 };
    let record = IdCodec::new(&TEST_SECRET).unwrap().encode(op);
    let digest = Sha256::new()
        .chain_update(b"connect:offer:delivery:v1\0")
        .chain_update(record.as_bytes())
        .chain_update(state.as_bytes())
        .chain_update(0u64.to_be_bytes())
        .finalize();
    let mut event_id = String::from("evt_");
    for b in &digest[..16] {
        write!(event_id, "{b:02x}").unwrap()
    }
    let data = json!({"source_kind":"session","source_id":"call","session_id":"call","connection_id":"device-op",
        "participant_id":"member","identity_id":"issuer","operation_id":"op","connection":{
            "connection_id":"device-op","session_id":"call","participant_id":"member","membership_epoch":1,
            "device_id":"mic","endpoint_id":"left","generation":revision,"revision":revision,
            "stream_revision":ready.then_some(9),"replaces":null,"state":state}});
    Projection {
        event_id,
        revision,
        kind: format!("connection_{state}"),
        data_json: data.to_string(),
        source_json: json!({"kind":"connect-native-runtime","correlation_id":"device-op"})
            .to_string(),
        ..projection(op, "op", "completed", 3, 1)
    }
}

#[tokio::test]
async fn device_ready_and_retirement_are_atomic_addressed_and_recoverable() {
    let probe = Probe::start();
    let path = db("lifetime");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let base = fixture_tip(&d, fx).await;
    probe.take();
    probe.take_appends();
    probe.take_samples();
    let before = probe.vm_progress();
    let start = std::time::Instant::now();
    let admission = d
        .write(move |tx| admit(tx, fx, "op", DIGEST, false))
        .await
        .unwrap();
    let h = accepted(admission.value);
    let expected = projection(h.op(), "op", "accepted", 1, 1);
    let check = |d: &Durable| {
        assert_eq!(
            d.device_acceptance(fx.owner, 37, &expected.event_id, Some(base + 1))
                .unwrap()
                .as_deref(),
            Some(&expected)
        );
        assert!(d
            .device_acceptance(fx.owner, 37, &expected.event_id, Some(base + 2))
            .unwrap()
            .is_none());
        assert!(d
            .device_acceptance(fx.owner, 38, &expected.event_id, None)
            .unwrap()
            .is_none());
    };
    check(&d);
    let begin = d
        .write(move |tx| {
            tx.begin_effect_kept(
                &h,
                EffectIntent {
                    provider: Provider::DeviceSignal,
                    provider_ref: None,
                },
            )
        })
        .await
        .unwrap();
    let (h, k) = begin.value;
    let done = d
        .write(move |tx| {
            let row = tx.finish(
                h,
                Outcome::Succeeded(Some(
                    br#"{"streams":["mic"],"stream_revision":9,"participant_revision":1}"#,
                )),
            )?;
            tx.settle_effect(k, Settlement::Confirmed, None)?;
            tx.record_device_registration(&row, 1)?;
            tx.append_transition_journal(&[
                projection(row.op, "op", "completed", 3, 1),
                lifetime(row.op, true),
            ])?;
            Ok(row)
        })
        .await
        .unwrap();
    let elapsed = start.elapsed();
    let steps = probe.vm_progress() - before;
    let sql = probe.take();
    let appends = probe.take_appends();
    let samples = probe.take_samples();
    println!("journal append details {samples:?}");
    assert_eq!(
        samples.len() as u64,
        appends.observed + appends.without_writes
    );
    assert!(samples.iter().all(|s| s.sql.writes <= 2
        && s.changed_rows.is_some()
        && s.sql.triggers == 0
        && s.sql.bodies == 0));
    assert_eq!(
        samples.iter().map(|s| s.sql.writes).sum::<u64>(),
        appends.writes
    );
    println!("one Session, one recipient, admission {:?}, issue {:?}, result {:?}, {elapsed:?}, {steps} VM steps, {sql:?}, {appends:?}",admission.cost,begin.cost,done.cost);
    assert_eq!(
        samples
            .iter()
            .map(|s| s.changed_rows.unwrap())
            .collect::<Vec<_>>(),
        [2, 1, 4]
    );
    assert_eq!(
        samples.iter().map(|s| s.sql.writes).collect::<Vec<_>>(),
        [2, 1, 2]
    );
    assert_eq!(
        steps,
        admission.cost.vm_steps + begin.cost.vm_steps + done.cost.vm_steps
    );
    assert_eq!((sql.triggers, sql.bodies, sql.reads), (0, 0, 0));
    assert_eq!(
        (sql.commits, sql.controls, sql.writes, sql.journal_writes),
        (3, 6, 5, 5)
    );
    assert_eq!(
        (
            appends.observed,
            appends.fact_inserts,
            appends.delivery_inserts
        ),
        (3, 3, 2)
    );
    assert_eq!(
        (appends.max_writes, appends.noncanonical, appends.over_limit),
        (2, 0, 0)
    );
    let wrong = done.value.clone();
    assert!(d
        .write(move |tx| tx.retire_device(&wrong, 3, 2, 1))
        .await
        .is_err());
    let wrong = done.value.clone();
    assert!(d
        .write(move |tx| {
            assert_eq!(tx.retire_device(&wrong, 2, 2, 1)?, Retirement::Append);
            let mut event = lifetime(wrong.op, false);
            event.epoch += 1;
            tx.append_transition_journal(&[event])
        })
        .await
        .is_err());
    for field in ["endpoint_id", "device_id"] {
        let wrong = done.value.clone();
        assert!(d
            .write(move |tx| {
                assert_eq!(tx.retire_device(&wrong, 2, 2, 1)?, Retirement::Append);
                let mut event = lifetime(wrong.op, false);
                let mut body: serde_json::Value = serde_json::from_str(&event.data_json).unwrap();
                body["connection"][field] = json!("unrelated");
                event.data_json = body.to_string();
                tx.append_transition_journal(&[event])
            })
            .await
            .is_err());
    }
    d.close();
    let d = installed(&path);
    let row = done.value.clone();
    let retire = d
        .write(move |tx| {
            assert_eq!(tx.retire_device(&row, 2, 2, 1)?, Retirement::Append);
            tx.append_transition_journal(&[lifetime(row.op, false)])
        })
        .await
        .unwrap();
    assert_eq!(retire.cost.data_statements(), 2);
    d.close();
    let d = installed(&path);
    check(&d);
    let replay = d
        .write(move |tx| tx.retire_device(&done.value, 2, 2, 1))
        .await
        .unwrap();
    assert_eq!(replay.value, Retirement::Replay);
    assert_eq!(replay.cost.data_statements(), 0);
    d.close();
    assert_eq!(count(&path, "durable_journal_facts"), base + 5);
    assert_eq!(count(&path, "durable_journal_deliveries"), 4);
    let sql = rusqlite::Connection::open(&path).unwrap();
    assert_eq!(
        sql.execute(
            "UPDATE durable_journal_facts SET occurred_ms=occurred_ms+1 WHERE seq=?1",
            [base + 2],
        )
        .unwrap(),
        1
    );
    drop(sql);
    assert!(Durable::open(&path, metered()).is_err());
}
