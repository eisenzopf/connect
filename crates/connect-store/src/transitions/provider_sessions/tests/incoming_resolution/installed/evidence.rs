use super::*;
use connect_durable::session_journal::{
    provider_effect_recovery, Phase, SUBJECT_INCOMING_CONTACT, SUBJECT_PROVIDER_EFFECT,
};
use std::cell::Cell;

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
struct Writes {
    facts: u64,
    deliveries: u64,
    other: u64,
    triggers: u64,
}

thread_local! {
    static WRITES: Cell<Writes> = Cell::new(Writes::default());
}

// Keep only statement classifications, never the expanded SQL or bound values.
fn trace(text: &str) {
    let text = text.trim_start();
    let mut writes = WRITES.get();
    if text.starts_with("INSERT INTO durable_journal_facts ") {
        writes.facts += 1;
    } else if text.starts_with("INSERT INTO durable_journal_deliveries(") {
        writes.deliveries += 1;
    } else if text.starts_with("-- TRIGGER ") {
        writes.triggers += 1;
    } else if matches!(
        text.split_ascii_whitespace()
            .next()
            .unwrap_or_default()
            .to_ascii_uppercase()
            .as_str(),
        "INSERT" | "DELETE" | "REPLACE" | "UPDATE"
    ) {
        writes.other += 1;
    }
    WRITES.set(writes);
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Counts {
    statements: Writes,
    changes: u64,
    facts: u64,
    deliveries: u64,
}

impl Mounted {
    pub fn trace_writes(&self) {
        WRITES.set(Writes::default());
        self.store.connection().unwrap().trace(Some(trace));
    }

    /// Every statement, for a test that states which kinds may run.
    pub fn trace_all(&self, trace: fn(&str)) {
        self.store.connection().unwrap().trace(Some(trace));
    }

    pub fn counts(&self) -> Counts {
        let c = self.store.connection().unwrap();
        let (facts, deliveries) = c
            .query_row(
                "SELECT (SELECT count(*) FROM durable_journal_facts),
                    (SELECT count(*) FROM durable_journal_deliveries)",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        Counts {
            statements: WRITES.get(),
            changes: c.total_changes(),
            facts,
            deliveries,
        }
    }

    pub fn appended(&self, before: &Counts, facts: u64, deliveries: u64) {
        let after = self.counts();
        assert_eq!(
            after.statements.facts - before.statements.facts,
            u64::from(facts > 0)
        );
        assert_eq!(
            after.statements.deliveries - before.statements.deliveries,
            u64::from(deliveries > 0)
        );
        assert_eq!(after.statements.other, before.statements.other);
        assert_eq!(after.statements.triggers, before.statements.triggers);
        assert_eq!(after.facts - before.facts, facts);
        assert_eq!(after.deliveries - before.deliveries, deliveries);
        // SQLite total_changes includes secondary writes and trigger work.
        // This counts changed rows, independently of statement instrumentation.
        assert_eq!(after.changes - before.changes, facts + deliveries);
    }

    pub fn ordinary(&self) -> Vec<u64> {
        let c = self.store.connection().unwrap();
        // Migration 155 removed the mutable Session tables. The installed
        // owner must not recreate either of them, even after a restart.
        let old_tables: u64 = c
            .query_row(
                "SELECT count(*) FROM main.sqlite_schema
            WHERE type='table' AND name IN ('sessions','main_sessions')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(old_tables, 0);
        [
            "operations",
            "journal",
            "incoming_contact_audit",
            "incoming_contact_resources",
            "incoming_contact_receipts",
            "incoming_contact_holds",
            "incoming_contact_deliveries",
            "incoming_contact_rejections",
            "provider_session_voice",
            "provider_voice_ingress",
            "external_effects",
        ]
        .iter()
        .map(|table| {
            c.query_row(&format!("SELECT count(*) FROM main.{table}"), [], |row| {
                row.get(0)
            })
            .unwrap()
        })
        .collect()
    }

    pub fn sealed(&self, captures: usize, decision: &str, call: bool) {
        let c = self.store.connection().unwrap();
        let entries = provider_effect_recovery(&c, 0).unwrap();
        let mut contacts = Vec::new();
        let mut observed = Vec::new();
        for entry in &entries {
            for private in [
                RESOURCE,
                "+15555550111",
                "fixture.vapi.ai",
                "private-rejection",
                self.key(),
            ] {
                assert!(!entry
                    .fact
                    .body
                    .windows(private.len())
                    .any(|w| w == private.as_bytes()));
            }
            match entry.fact.subject_kind {
                SUBJECT_INCOMING_CONTACT => {
                    Store::check_incoming_contact(entry).unwrap();
                    assert!(entry.fact.deliveries.is_empty());
                    assert_eq!(entry.fact.conversation_k, None);
                    assert_eq!(entry.fact.session_k, None);
                    contacts.push(entry);
                }
                SUBJECT_PROVIDER_EFFECT => {
                    Store::check_provider_effect(entry).unwrap();
                    if !entry.fact.deliveries.is_empty() {
                        observed.push(entry);
                    }
                }
                _ => panic!("unexpected provider journal subject"),
            }
        }
        assert_eq!(contacts.len(), captures + 1);
        assert!(contacts[..captures]
            .iter()
            .all(|e| e.fact.revision == Some(1)));
        let last = contacts[captures];
        assert_eq!(last.fact.revision, Some(2));
        assert!(
            matches!(&last.fact.phase, Phase::Immediate { mutation_id, .. } if mutation_id == decision)
        );
        assert_eq!(observed.len(), usize::from(call));
        let vault = self.store.ice_vault().unwrap();
        drop(c);
        // Replay pristine disk evidence first. Mask rows in a read-only
        // reader's TEMP schema to exercise loss without mutating the fixture.
        let cold = rusqlite::Connection::open_with_flags(
            self.store.path(),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        journal::recover(&cold, &vault).unwrap();
        if let Some(call) = observed.first() {
            assert_eq!(call.seq + 1, last.seq);
            let recipients = &call.fact.deliveries;
            assert_eq!(recipients.len(), 2);
            let mut expected = [
                self.key(),
                self.routes[0].policy.endpoint_credential_id.as_str(),
            ]
            .map(|credential| {
                let identity = self.store.revalidate(credential).unwrap().identity_id;
                // The owner's directory holds people; a cold reader has none.
                self.store
                    .connection()
                    .unwrap()
                    .query_row(
                        "SELECT durable_principal_k FROM identities WHERE id=?1",
                        [identity],
                        |row| row.get::<_, i64>(0),
                    )
                    .unwrap()
            });
            expected.sort_unstable();
            assert_eq!(
                [recipients[0].recipient_k, recipients[1].recipient_k],
                expected
            );
            assert!(recipients
                .iter()
                .all(|d| d.projection == 1 && d.membership_epoch == Some(1)));
            cold.execute_batch(&format!(
                "CREATE TEMP VIEW durable_journal_deliveries AS SELECT * FROM main.durable_journal_deliveries
                 WHERE seq != {} OR recipient_k != {}", call.seq, recipients[0].recipient_k
            )).unwrap();
            assert!(journal::recover(&cold, &vault).is_err());
            cold.execute_batch("DROP VIEW temp.durable_journal_deliveries")
                .unwrap();
        }
        // An import cannot outlive its decision. A rejection cannot outlive
        // the private contact it names.
        let missing = if call { last.seq } else { contacts[0].seq };
        cold.execute_batch(&format!(
            "CREATE TEMP VIEW durable_journal_facts AS SELECT * FROM main.durable_journal_facts WHERE seq != {missing}"
        )).unwrap();
        assert!(journal::recover(&cold, &vault).is_err());
    }
}
