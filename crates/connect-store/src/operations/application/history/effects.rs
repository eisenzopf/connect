//! The signed worker mints nce_ names. Existing physical operations can still
//! retire or compensate other effects, but cannot acquire a journal record or
//! mint a name in this namespace. Neither check grants any authority.
use super::*;
use std::collections::HashSet;

pub(super) fn seal(c: &Connection) -> Result<()> {
    // The writer already forbids creating and deleting operations. Keep their
    // record keys fixed too, even on an older connection with FKs disabled.
    let effect_guard = "WHEN NEW.id GLOB 'nce_*' OR NOT EXISTS(SELECT 1 FROM operations WHERE record_id=NEW.operation_record_id)";
    let rename_guard = format!("{} OR OLD.id GLOB 'nce_*'", effect_guard);
    for (name, table, event, guard) in [
        (
            "retired_operation_record_v1",
            "operations",
            "UPDATE OF record_id",
            "WHEN OLD.record_id IS NOT NEW.record_id",
        ),
        (
            "retired_consult_effect_create_v1",
            "operation_effects",
            "INSERT",
            effect_guard,
        ),
        (
            "retired_consult_effect_rename_v1",
            "operation_effects",
            "UPDATE OF id,operation_record_id",
            rename_guard.as_str(),
        ),
        (
            "retired_consult_effect_delete_v1",
            "operation_effects",
            "DELETE",
            "WHEN OLD.id GLOB 'nce_*'",
        ),
    ] {
        let ddl = format!("CREATE TRIGGER {name} BEFORE {event} ON {table} {guard} BEGIN SELECT RAISE(ABORT,'consultation names have moved to the journal'); END");
        require_guard(c, table, name, &ddl)?;
    }
    Ok(())
}

pub(super) struct Names {
    // Shared with the issuer index. Every physical effect, including future
    // compensation, must belong to one of these sealed originals.
    records: HashSet<Arc<str>>,
    consultations: HashSet<Box<str>>,
}

impl Names {
    pub(super) fn restore(c: &Connection, records: HashSet<Arc<str>>, limit: u64) -> Result<Self> {
        let storage = |_: rusqlite::Error| Error::storage();
        // prepare_transition_effect caps ordinary plus compensation at 64.
        let mut remaining = limit.saturating_mul(64);
        let mut consultations = HashSet::new();
        let mut stmt = c
            .prepare("SELECT id,operation_record_id FROM main.operation_effects")
            .map_err(storage)?;
        let mut rows = stmt.query([]).map_err(storage)?;
        while let Some(row) = rows.next().map_err(storage)? {
            remaining = remaining.checked_sub(1).ok_or_else(Error::storage)?;
            let field = |i: usize| {
                row.get_ref(i)
                    .map_err(storage)?
                    .as_str()
                    .map_err(|_| Error::storage())
            };
            let id = field(0)?;
            if !records.contains(field(1)?)
                || (id.starts_with("nce_") && !consultations.insert(id.into()))
            {
                return Err(Error::storage());
            }
        }
        Ok(Self {
            records,
            consultations,
        })
    }

    pub(super) fn contains_record(&self, record: &str) -> bool {
        self.records.contains(record)
    }

    pub(super) fn available(&self, record: &str, effect: &str) -> bool {
        effect.starts_with("nce_")
            && !self.records.contains(record)
            && !self.consultations.contains(effect)
    }
}

#[test]
#[allow(clippy::unwrap_used)]
fn sealed_consultation_effects_veto_both_collisions_without_sql() {
    let mut c = Connection::open_in_memory().unwrap();
    c.execute_batch(
        "CREATE TABLE operations(record_id TEXT PRIMARY KEY);
         CREATE TABLE operation_effects(id TEXT PRIMARY KEY,operation_record_id TEXT,state TEXT);
         INSERT INTO operations VALUES('old'),('other');
         INSERT INTO operation_effects VALUES('nce_taken','old','prepared'),('physical','other','prepared');"
    ).unwrap();
    seal(&c).unwrap();
    seal(&c).unwrap();
    let records = || HashSet::from([Arc::<str>::from("old"), Arc::from("other")]);
    assert!(Names::restore(&c, records(), 0).is_err());
    assert!(Names::restore(&c, HashSet::from([Arc::from("old")]), 2).is_err());
    let names = Names::restore(&c, records(), 2).unwrap();
    thread_local! {static STATEMENTS:std::cell::Cell<u32>=const{std::cell::Cell::new(0)};}
    c.trace(Some(|_| STATEMENTS.set(STATEMENTS.get() + 1)));
    STATEMENTS.set(0);
    assert!(names.contains_record("old"));
    assert!(!names.contains_record("signed"));
    assert!(names.available("signed", "nce_fresh"));
    assert!(!names.available("signed", "nce_taken"));
    assert!(!names.available("other", "nce_fresh"));
    assert!(!names.available("signed", "foreign"));
    c.trace(None);
    assert_eq!(STATEMENTS.get(), 0);

    for sql in [
        "INSERT INTO operation_effects VALUES('nce_fresh','old','prepared')",
        "INSERT INTO operation_effects VALUES('other','signed','prepared')",
        "UPDATE operation_effects SET id='nce_fresh' WHERE id='physical'",
        "UPDATE operation_effects SET operation_record_id='signed' WHERE id='physical'",
        "UPDATE operations SET record_id='signed' WHERE record_id='other'",
        "DELETE FROM operation_effects WHERE id='nce_taken'",
    ] {
        assert!(c.execute(sql, []).is_err(), "{sql}");
    }
    // An imported operation can still finish or compensate its work.
    assert_eq!(
        c.execute("UPDATE operation_effects SET state='confirmed'", [])
            .unwrap(),
        2
    );
    c.execute(
        "INSERT INTO operation_effects VALUES('compensation','old','prepared')",
        [],
    )
    .unwrap();
    c.execute_batch("DROP TRIGGER retired_consult_effect_create_v1;
        CREATE TRIGGER retired_consult_effect_create_v1 BEFORE INSERT ON operation_effects BEGIN SELECT 1; END").unwrap();
    assert!(seal(&c).is_err());
}
