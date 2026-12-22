//! Exact names from the sealed pre-journal prefix. The directory carries
//! references only. A historical hit still needs its original domain reader
//! and current authority. A miss cannot supply a new reservation.
use super::*;

mod effects;

struct HistoricalName {
    record: Arc<str>,
    control: bool,
}

struct Issuer {
    tenant: Box<str>,
    operations: HashMap<Box<str>, HistoricalName>,
}

pub(crate) struct Names {
    effects: effects::Names,
    issuers: HashMap<Box<str>, Issuer>,
    private: std::collections::HashSet<String>,
    connections: ConnectionNames,
    handoff_epochs: std::collections::HashSet<String>,
}

// Keep existing connection IDs and reserved candidates occupied. The original
// media owner may still fence readiness or retire a physical generation.
// It may never create a new SQL name behind the installed journal writer.
fn seal_connection_names(c: &Connection) -> Result<()> {
    for (table, column) in [
        ("connections", "id"),
        ("native_replacements", "candidate_connection_id"),
        // Pre-cutover handoffs can still finish. They cannot appear under
        // another physical owner or create another reservation after mount.
        ("native_handoffs", "runtime_epoch"),
    ] {
        for (suffix, event) in [
            ("create", "INSERT".to_owned()),
            ("rename", format!("UPDATE OF {column}")),
        ] {
            let name = format!("retired_{table}_{suffix}_v1");
            let ddl = format!("CREATE TRIGGER {name} BEFORE {event} ON {table} BEGIN SELECT RAISE(ABORT,'connection names have moved to the journal'); END");
            require_guard(c, table, &name, &ddl)?;
        }
    }
    Ok(())
}

fn require_guard(c: &Connection, table: &str, name: &str, ddl: &str) -> Result<()> {
    use rusqlite::OptionalExtension;
    let current: Option<String> = c
        .query_row(
            "SELECT sql FROM main.sqlite_schema WHERE type='trigger' AND name=?1 AND tbl_name=?2",
            rusqlite::params![name, table],
            |r| r.get(0),
        )
        .optional()
        .map_err(|_| Error::storage())?;
    match current {
        None => c.execute_batch(ddl).map_err(|_| Error::storage()),
        Some(prior) if prior == ddl => Ok(()),
        _ => Err(Error::storage()),
    }
}

// Only main.connections can own a standalone native lifetime. A reserved
// replacement name without a Connection cannot supply an installed port.
// connection_owner_immutable seals the session of each historical id, and
// seal_connection_names prevents any new ones after this single import.
#[derive(Default)]
struct ConnectionNames {
    ids: std::collections::HashSet<Box<str>>,
    sessions: std::collections::HashSet<Box<str>>,
}

fn historical_connections(c: &Connection) -> Result<ConnectionNames> {
    let mut names = ConnectionNames::default();
    let mut q = c
        .prepare(
            "SELECT id,session_id FROM main.connections
             UNION ALL SELECT candidate_connection_id,NULL FROM main.native_replacements",
        )
        .map_err(|_| Error::storage())?;
    let mut rows = q.query([]).map_err(|_| Error::storage())?;
    while let Some(row) = rows.next().map_err(|_| Error::storage())? {
        let id: String = row.get(0).map_err(|_| Error::storage())?;
        if id.is_empty() {
            return Err(Error::storage());
        }
        names.ids.insert(id.into_boxed_str());
        if let Some(session) = row
            .get::<_, Option<String>>(1)
            .map_err(|_| Error::storage())?
        {
            names.sessions.insert(session.into_boxed_str());
        }
    }
    Ok(names)
}

impl Names {
    pub(crate) fn mount(c: &mut Connection, limit: u64) -> Result<Self> {
        let tx = c
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        seal_connection_names(&tx)?;
        effects::seal(&tx)?;
        let names = Self::restore(&tx, limit)?;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(names)
    }

    pub(crate) fn consultation_effect_available(&self, record: &str, effect: &str) -> bool {
        self.effects.available(record, effect)
    }

    pub(crate) fn prior_handoffs(&self, runtime: &str) -> bool {
        self.handoff_epochs.contains(runtime)
    }

    pub(crate) fn prior_connection(&self, id: &str) -> bool {
        self.connections.ids.contains(id)
    }

    /// Route a record-only lookup. The original reader still proves its
    /// type, issuer, lifetime and current permissions before use.
    pub(crate) fn prior_record(&self, record: &str) -> bool {
        self.effects.contains_record(record)
    }

    pub(crate) fn has_prior_connections(&self) -> bool {
        !self.connections.sessions.is_empty()
    }

    pub(crate) fn prior_session_connections(&self, session: &str) -> bool {
        self.connections.sessions.contains(session)
    }

    /// Called only after the durable writer has sealed the old namespace.
    /// Both the foreign key and the identity directory bind an issuer to
    /// one tenant, so store that pair just once per historical issuer.
    pub(crate) fn restore(c: &Connection, limit: u64) -> Result<Self> {
        let storage = |_: rusqlite::Error| Error::storage();
        let mut q = c.prepare(
            "SELECT o.owner_id,o.tenant_id,o.operation_id,o.record_id,x.operation_record_id IS NOT NULL
             FROM main.operations o LEFT JOIN main.operation_control_receipts x
             ON x.operation_record_id=o.record_id",
        ).map_err(storage)?;
        let mut rows = q.query([]).map_err(storage)?;
        let mut names = HashMap::new();
        let mut records = std::collections::HashSet::new();
        let mut remaining = limit;
        while let Some(row) = rows.next().map_err(storage)? {
            remaining = remaining.checked_sub(1).ok_or_else(Error::storage)?;
            let field = |i: usize| {
                row.get_ref(i)
                    .map_err(storage)?
                    .as_str()
                    .map_err(|_| Error::storage())
            };
            let tenant = field(1)?;
            let issuer = names
                .entry(Box::<str>::from(field(0)?))
                .or_insert_with(|| Issuer {
                    tenant: tenant.into(),
                    operations: HashMap::new(),
                });
            let name = HistoricalName {
                record: field(3)?.into(),
                control: row.get(4).map_err(storage)?,
            };
            if !records.insert(Arc::clone(&name.record))
                || issuer.tenant.as_ref() != tenant
                || issuer.operations.insert(field(2)?.into(), name).is_some()
            {
                return Err(Error::storage());
            }
        }
        // Only these original connection names can inherit standalone
        // private restrictions. Candidate names already live in physical.
        let private = crate::authority_facts::all(c,
            "SELECT primary_connection_id FROM main.native_consultation_legs
             UNION ALL SELECT primary_connection_id FROM main.sip_consultation_reservations
             UNION ALL SELECT candidate_connection_id FROM main.native_replacements
             UNION ALL SELECT json_extract(selection_json,'$.remote.connection_id')
              FROM main.native_consultation_attempts WHERE json_type(selection_json,'$.remote.connection_id')='text'",
            rusqlite::params![], |r|r.get::<_,String>(0))?.into_iter().collect();
        Ok(Self {
            issuers: names,
            effects: effects::Names::restore(c, records, limit)?,
            connections: historical_connections(c)?,
            handoff_epochs: crate::authority_facts::all(
                c,
                "SELECT DISTINCT runtime_epoch FROM main.native_handoffs",
                rusqlite::params![],
                |row| row.get(0),
            )?
            .into_iter()
            .collect(),
            private,
        })
    }

    pub(crate) fn prior_private(&self, id: &str) -> bool {
        self.private.contains(id)
    }

    pub(crate) fn record(&self, tenant: &str, actor: &str, id: &str) -> Option<&str> {
        let issuer = self.issuers.get(actor)?;
        (issuer.tenant.as_ref() == tenant).then_some(())?;
        Some(&issuer.operations.get(id)?.record)
    }

    pub(crate) fn control(&self, actor: &str, id: &str) -> Option<&str> {
        let name = self.issuers.get(actor)?.operations.get(id)?;
        name.control.then_some(name.record.as_ref())
    }
}

pub(crate) fn installed(c: &Connection) -> Result<Option<Arc<Names>>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    let Some(binding) = owner.session_writer.get() else {
        return Ok(None);
    };
    crate::authority_facts::used_process_state();
    if !owner.current() {
        return Err(Error::forbidden());
    }
    Ok(Some(binding.prior_operations.clone()))
}

#[test]
#[allow(clippy::unwrap_used)]
fn mounted_application_misses_never_query_physical_operation_names() {
    use crate::operations::receipts;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let store = Store::initialize(&path, Default::default()).unwrap();
    let owner = store.create_identity("alice").unwrap().id;
    let other = store.create_identity("bobby").unwrap().id;
    let key = store
        .issue(&owner, crate::Scope::operator(), crate::now() + 3600)
        .unwrap();
    let actor = store.authenticate(&key.token).unwrap();
    // An authorized name collision is distinct from an absent pairing.
    // Use a real permitted peer so current resource checks can reach conflict.
    let old = Operation::ContactPairingStart {
        request_id: "historical-request".into(),
        peer_identity_id: other.clone(),
        expires_at: crate::now() + 300,
    };
    let id = old.request_id().unwrap();
    let digest = "0".repeat(64);
    let record = {
        let mut c = store.connection().unwrap();
        let tx = c.transaction().unwrap();
        let (record, _) = receipts::save(
            &tx,
            &actor,
            &old,
            &digest,
            &[],
            &Err(Error::forbidden()),
            None,
            None,
        )
        .unwrap();
        tx.commit().unwrap();
        assert!(receipts::receipt(&c, &owner, id).unwrap().is_some());
        assert!(Names::restore(&c, 0).is_err());
        record
    };
    let check = |store: &Store| {
        let actor = store.authenticate(&key.token).unwrap();
        let mut c = store.connection().unwrap();
        let names = installed(&c).unwrap().unwrap();
        assert_eq!(
            names.record("tnt_default", &owner, id),
            Some(record.as_str())
        );
        assert_eq!(names.record("other-tenant", &owner, id), None);
        assert!(names.prior_record(&record));
        assert!(!names.prior_record("fresh-record"));
        assert_eq!(names.control(&other, id), None);
        let restored = receipts::receipt(&c, &owner, id).unwrap().unwrap();
        assert_eq!(restored.digest, digest);
        assert!(restored.operation == old);
        assert!(matches!(restored.result, Err(e) if e.code == "forbidden"));
        assert_eq!(
            crate::operations::reject_control_id(&c, &actor, id)
                .unwrap_err()
                .code,
            "conflict"
        );
        let mut withdrawn = actor.clone();
        withdrawn.scope.operations.clear();
        assert_eq!(
            crate::operations::reject_control_id(&c, &withdrawn, id)
                .unwrap_err()
                .code,
            "forbidden"
        );

        thread_local! {static READS:std::cell::Cell<u32>=const{std::cell::Cell::new(0)};}
        c.trace(Some(|sql| {
            let sql = sql.to_ascii_lowercase();
            if sql.contains("from operations")
                || sql.contains("from main.operations")
                || sql.contains("operation_control_receipts")
                || sql.contains("from connections")
                || sql.contains("from main.connections")
                || sql.contains("native_replacements")
                || sql.contains("native_handoffs")
            {
                READS.set(READS.get() + 1);
            }
        }));
        READS.set(0);
        assert!(
            crate::runtime_membership::topology::attempts::excludes_handoff(
                &c,
                store.runtime_epoch(),
                "fresh-session",
            )
            .unwrap()
        );
        assert!(!crate::connection_control::ledger_name_taken(&c, "fresh-id").unwrap());
        assert!(receipts::receipt(&c, &owner, "fresh-id").unwrap().is_none());
        assert!(receipts::receipt(&c, &other, id).unwrap().is_none());
        crate::transitions::reject_reserved_id(&c, &actor, "fresh-id").unwrap();
        c.trace(None);
        assert_eq!(READS.get(), 0);
    };
    let store = store.owned_for_test().unwrap();
    check(&store);
    drop(store);
    check(&Store::open_owned_for_test(&path, Default::default()).unwrap());
}

#[test]
#[allow(clippy::unwrap_used)]
fn mounted_connection_names_retain_occupied_candidates_and_forbid_late_sql_births() {
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(
        "CREATE TABLE connections(id TEXT PRIMARY KEY, session_id TEXT NOT NULL, generation INTEGER);
       CREATE TABLE native_replacements(candidate_connection_id TEXT);
       CREATE TABLE native_handoffs(runtime_epoch TEXT, started INTEGER);
       INSERT INTO native_handoffs VALUES('old',0);
       INSERT INTO connections VALUES('incumbent','original',2);
       INSERT INTO native_replacements VALUES('candidate');",
    )
    .unwrap();
    seal_connection_names(&c).unwrap();
    seal_connection_names(&c).unwrap();
    assert!(c
        .execute("INSERT INTO native_handoffs VALUES('new',0)", [])
        .is_err());
    assert!(c
        .execute("UPDATE native_handoffs SET runtime_epoch='new'", [])
        .is_err());
    assert_eq!(
        c.execute("UPDATE native_handoffs SET started=1", [])
            .unwrap(),
        1
    );
    let names = historical_connections(&c).unwrap();
    assert!(names.ids.contains("incumbent") && names.ids.contains("candidate"));
    assert!(!names.ids.contains("unclaimed"));
    assert!(names.sessions.contains("original"));
    assert!(!names.sessions.contains("another"));
    assert!(c
        .execute("INSERT INTO connections VALUES('new','another',1)", [])
        .is_err());
    assert!(c
        .execute(
            "UPDATE native_replacements SET candidate_connection_id='new'",
            []
        )
        .is_err());
    assert_eq!(
        c.execute("UPDATE connections SET generation=3", [])
            .unwrap(),
        1
    );
    c.execute_batch("DROP TRIGGER retired_connections_create_v1; CREATE TRIGGER retired_connections_create_v1 BEFORE INSERT ON connections BEGIN SELECT 1; END").unwrap();
    assert!(seal_connection_names(&c).is_err());
}
