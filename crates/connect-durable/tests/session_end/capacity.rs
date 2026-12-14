use super::*;
use rusqlite::Connection;
use std::sync::Mutex;

#[derive(Default)]
struct One(Mutex<Option<OpKey>>);
impl TransitionCapacity for One {
    fn reserve_end(
        &self,
        c: &Connection,
        op: OpKey,
        accepted_revision: u64,
        subject: &OperationSource,
        receipts: i64,
    ) -> Result<()> {
        assert!(!c.is_autocommit());
        assert_eq!(subject, &source());
        assert!(accepted_revision > 0);
        if receipts != 1 {
            return Err(Error::Busy);
        }
        assert!(self.0.lock().unwrap().replace(op).is_none());
        Ok(())
    }
    fn reserve_offer(&self, _: &Connection, _: OpKey, _: u64, _: u16, _: i64) -> Result<()> {
        unreachable!()
    }
    fn reserve_replace(&self, _: &Connection, _: OpKey, _: u64, _: u16, _: i64) -> Result<()> {
        unreachable!()
    }
    fn retiring(&self, _: &OperationRecord, _: usize) -> Result<()> {
        unreachable!()
    }
    fn append(
        &self,
        _: &Connection,
        count: usize,
        finished: &[OperationRecord],
        _: Option<OpKey>,
    ) -> Result<u64> {
        if count != 1 || finished.first().map(|r| r.op) != *self.0.lock().unwrap() {
            return Err(Error::Busy);
        }
        Ok(1)
    }
    fn committed(&self, finished: &[OperationRecord], _: u64, _: Option<OpKey>) {
        for row in finished {
            self.release(row.op);
        }
    }
    fn rolled_back(&self, _: u64, _: Option<OpKey>) {}
    fn release(&self, op: OpKey) {
        assert_eq!(self.0.lock().unwrap().take(), Some(op));
    }
}

#[tokio::test]
async fn rolled_back_admission_releases_but_rolled_back_finish_keeps_the_exact_reservation() {
    let held = Arc::new(One::default());
    let journal = TransitionJournal::new(
        |_| true,
        |_, _| Ok(None),
        |_, rows: &[u32]| Ok(rows.len()),
        std::mem::size_of_val,
    )
    .with_capacity(held.clone());
    let d = Durable::open(
        &db("session-end-budget"),
        Config {
            transition_journal: Some(journal),
            ..metered()
        },
    )
    .unwrap();
    let fx = fixture(&d).await;
    let bad = d
        .write(move |tx| {
            tx.accept_with_source(request(fx), Some(&source()))?;
            Err::<(), _>(Error::Storage)
        })
        .await;
    assert!(matches!(bad, Err(Error::Storage)));
    assert_eq!(*held.0.lock().unwrap(), None);
    let handle = Arc::new(
        d.write(move |tx| {
            Ok(accepted(
                tx.accept_with_source(request(fx), Some(&source()))?,
            ))
        })
        .await
        .unwrap()
        .value,
    );
    let key = Some(handle.op());
    assert_eq!(*held.0.lock().unwrap(), key);
    let retry = d
        .write(move |tx| tx.accept_with_source(request(fx), Some(&source())))
        .await
        .unwrap();
    assert!(matches!(retry.value, Accept::Replay(_)));
    let full = d
        .write(move |tx| {
            let _ = tx.accept_with_source(
                AcceptIntent {
                    operation_id: b"other",
                    ..request(fx)
                },
                Some(&source()),
            );
            Ok(())
        })
        .await;
    assert!(matches!(full, Err(Error::Busy)));
    assert_eq!(d.counters().live_operations, 1);
    let attempt = handle.clone();
    let failed = d
        .write(move |tx| {
            tx.finish_kept(&attempt, Outcome::Cancelled(None))?;
            let _ = tx.append_transition_journal(&[1u32, 2u32]);
            Ok(())
        })
        .await;
    assert!(matches!(failed, Err(Error::Busy)));
    assert_eq!(*held.0.lock().unwrap(), key);
    d.write(move |tx| {
        tx.finish_kept(&handle, Outcome::Cancelled(None))?;
        tx.append_transition_journal(&[1u32])
    })
    .await
    .unwrap();
    assert_eq!(*held.0.lock().unwrap(), None);
}
