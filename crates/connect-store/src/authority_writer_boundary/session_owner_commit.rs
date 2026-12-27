//! A proposed dependency change closes publication before COMMIT. This TEMP
//! journal follows SQLite statement, savepoint and transaction rollbacks. Only
//! committed keys make a withdrawal permanent when the writer releases its unit.
use super::*;
use std::collections::BTreeMap;

const ENABLED: &str = "connect_live_session_owners_v1";
const KEY: &str = "connect_live_session_change_token_v1";

impl State {
    pub(super) fn register_owner_receipts(self: &Arc<Self>, db: &Connection) -> Result<()> {
        let registry = self.registry.clone();
        db.create_scalar_function(ENABLED, 0, FunctionFlags::SQLITE_UTF8, move |_| {
            Ok(registry
                .upgrade()
                .is_some_and(|r| !r.session_owners.is_empty()))
        })
        .map_err(|_| Error::storage())?;
        let state = self.clone();
        db.create_scalar_function(KEY, -1, FunctionFlags::SQLITE_UTF8, move |args| {
            let relation: String = args.get(0)?;
            let id: String = args.get(1)?;
            let subject: Option<String> = args.get(2)?;
            let key = if args.len() == 5 {
                let medium: String = args.get(3)?;
                let codec: Option<String> = args.get(4)?;
                established::Key::rtp(
                    &relation,
                    &id,
                    subject.as_deref(),
                    &medium,
                    codec.as_deref(),
                )
            } else {
                established::Key::new(&relation, &id, subject.as_deref())
            };
            let bind = || -> Result<Option<i64>> {
                let registry = state.registry.upgrade().ok_or_else(Error::storage)?;
                if !registry.session_owners.interested(&key)? {
                    return Ok(None);
                }
                let mut slot = state.slot.lock().map_err(|_| Error::storage())?;
                if !slot.active || slot.failed {
                    return Err(Error::storage());
                }
                let next =
                    i64::try_from(slot.owner_tokens.len() + 1).map_err(|_| Error::storage())?;
                if next > 16_384 && !slot.owner_tokens.contains_key(&key) {
                    return Err(Error::storage());
                }
                Ok(Some(*slot.owner_tokens.entry(key).or_insert(next)))
            };
            bind().map_err(|e| rusqlite::Error::UserFunctionError(Box::new(e)))
        })
        .map_err(|_| Error::storage())?;
        db.execute_batch("CREATE TEMP TABLE connect_owner_stage (event TEXT NOT NULL, token INTEGER NOT NULL, PRIMARY KEY(event,token)) WITHOUT ROWID;
            CREATE TEMP TABLE connect_owner_committed (token INTEGER PRIMARY KEY);").map_err(|_|Error::storage())
    }
}

/// The normal schema was validated before enrollment. Reuse its precise native
/// change predicates, including REPLACE victims, without duplicating their list.
/// TEMP storage belongs to the acting writer and contains only opaque integers.
pub(super) fn install(db: &Connection) -> Result<()> {
    let mut select = db.prepare("SELECT name,tbl_name,sql FROM main.sqlite_schema WHERE type='trigger' AND name GLOB 'connect_writer_*'").map_err(|_|Error::storage())?;
    let rows = select
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })
        .map_err(|_| Error::storage())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| Error::storage())?;
    drop(select);
    let mut definitions = String::new();
    for (name, table, sql) in rows {
        let Some(action) = name.strip_prefix(&format!("connect_writer_{table}_")) else {
            continue;
        };
        if !["insert", "update", "delete"].contains(&action) {
            continue;
        }
        if !table
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_')
        {
            return Err(Error::storage());
        }
        let (_, body) = sql.split_once(" BEGIN ").ok_or_else(Error::storage)?;
        let event = format!("{table}_{action}");
        let mut writes = String::new();
        for statement in body.split(';').map(str::trim) {
            if let Some(query) = tag_query(statement) {
                writes.push_str(&format!("INSERT INTO connect_owner_stage(event,token)
                    SELECT '{event}',value FROM ({query}) WHERE value IS NOT NULL ON CONFLICT DO NOTHING;"));
            }
        }
        if writes.is_empty() {
            continue;
        }
        definitions.push_str(&format!(
            "CREATE TEMP TRIGGER connect_session_prepare_{event} BEFORE {action} ON main.{table} WHEN {ENABLED}()
             BEGIN DELETE FROM connect_owner_stage WHERE event='{event}'; {writes} END;
             CREATE TEMP TRIGGER connect_session_confirm_{event} AFTER {action} ON main.{table} WHEN {ENABLED}()
             BEGIN INSERT INTO connect_owner_committed SELECT token FROM connect_owner_stage WHERE event='{event}' ON CONFLICT DO NOTHING;
             DELETE FROM connect_owner_stage WHERE event='{event}'; END;"));
    }
    db.execute_batch(&definitions).map_err(|_| Error::storage())
}

fn tag_query(statement: &str) -> Option<String> {
    let expression = statement.strip_prefix("SELECT ")?;
    let args = expression
        .strip_prefix("connect_store_established_route_change_v1(")
        .or_else(|| expression.strip_prefix("connect_store_pending_insert_route_change_v1("))
        .or_else(|| expression.strip_prefix("connect_store_established_rtp_change_v1("))
        .or_else(|| expression.strip_prefix("connect_store_pending_insert_rtp_change_v1("))?;
    // Alias the function result without parsing nested SQL arguments. The SELECT
    // already has exactly one output column, and the outer CTE names that value.
    Some(format!(
        "WITH token(value) AS (SELECT {KEY}({args}) SELECT value FROM token"
    ))
}

pub(super) fn extra(query: &str) -> String {
    let tagged = tag_query(query).expect("Session dependency must emit one typed change");
    format!("INSERT INTO connect_owner_committed SELECT value FROM ({tagged}) WHERE value IS NOT NULL ON CONFLICT DO NOTHING;")
}

pub(super) fn take_committed(
    db: &Connection,
    tokens: &BTreeMap<established::Key, i64>,
) -> Result<BTreeSet<established::Key>> {
    let mut sql = db
        .prepare("SELECT token FROM temp.connect_owner_committed")
        .map_err(|_| Error::storage())?;
    let saved = sql
        .query_map([], |r| r.get(0))
        .map_err(|_| Error::storage())?
        .collect::<rusqlite::Result<BTreeSet<i64>>>()
        .map_err(|_| Error::storage())?;
    drop(sql);
    db.execute_batch(
        "DELETE FROM temp.connect_owner_stage; DELETE FROM temp.connect_owner_committed;",
    )
    .map_err(|_| Error::storage())?;
    Ok(tokens
        .iter()
        .filter(|(_, id)| saved.contains(id))
        .map(|(key, _)| key.clone())
        .collect())
}
