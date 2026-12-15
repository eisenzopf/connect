//! Adversarial temporary tables only. These statements never run on a journal.
use super::{JournalScope, Probe};

pub(super) fn check_destinations(db: &rusqlite::Connection, probe: &Probe) {
    db.execute_batch("CREATE TABLE durable_journal_facts(n); CREATE TABLE durable_journal_deliveries(n); CREATE TABLE journal(n);").unwrap();
    probe.take();
    probe.take_samples();
    for (statement, valid) in [
            ("INSERT INTO durable_journal_facts (n) VALUES(1)", true),
            ("INSERT INTO durable_journal_facts(n) VALUES(1); INSERT INTO durable_journal_deliveries(n) VALUES(1)", true),
            ("INSERT INTO journal(n) VALUES(1)", false),
            ("INSERT INTO durable_journal_deliveries(n) VALUES(1)", false),
            ("INSERT INTO durable_journal_facts(n) VALUES(1); INSERT INTO durable_journal_facts(n) VALUES(2)", false),
            ("UPDATE durable_journal_facts SET n=2", false),
        ] {
            {
                let _scope = JournalScope::on(db);
                db.execute_batch(statement).unwrap();
            }
            let batch = probe.take_appends();
            let counts = probe.take();
            let samples=probe.take_samples();
            assert_eq!(samples.len(),1);
            assert_eq!(samples[0].sql,counts);
            assert!(samples[0].changed_rows.is_some_and(|rows|rows>=1));
            assert!(samples[0].vm_steps>0);
            assert_eq!(batch.observed, 1);
            assert_eq!(batch.writes, counts.writes);
            assert_eq!(batch.over_limit, 0);
            assert_eq!(batch.noncanonical, u64::from(!valid), "{statement}");
            if valid {
                assert_eq!(batch.fact_inserts, 1);
                assert_eq!(batch.delivery_inserts, counts.writes - 1);
            }
        }
}
