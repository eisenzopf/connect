//! A cold snapshot reads only completed movements in the requested
//! conversation. Never repopulate the writer's live registry from here.
use super::*;
use rusqlite::{params_from_iter, Connection};

const INVALID: Error = Error::Invalid("malformed replacement history");
const PAGE: usize = 128;

pub(crate) fn published(
    c: &Connection,
    conversation_key: i64,
    session: &str,
    limit: usize,
) -> Result<Vec<OperationRecord>> {
    check::id(session, "session_id")?;
    if conversation_key <= 0 || limit == 0 {
        return Err(Error::Invalid("invalid replacement history scope"));
    }
    // The cold reader has a conversation key but no tenant argument. Drive
    // the indexed conversation ranges from the installation tenant keys.
    // Keep this cursor open so all phase pages see the same read snapshot.
    let mut query = c
        .prepare_cached(&crate::session_journal::published_movements())
        .map_err(check::storage)?;
    let mut rows = query
        .query(rusqlite::params![conversation_key, SUBJECT_MOVEMENT])
        .map_err(check::storage)?;
    let mut records = Vec::new();
    let mut originals = Vec::new();
    while let Some(row) = rows.next().map_err(check::storage)? {
        let tenant: i64 = row.get(0).map_err(check::storage)?;
        let address: i64 = row.get(1).map_err(check::storage)?;
        if address != session_address(tenant, conversation_key, session) {
            continue;
        }
        originals.push((
            row.get(2).map_err(check::storage)?,
            OpKey(row.get(3).map_err(check::storage)?),
        ));
        if originals.len() == PAGE {
            fold_page(
                c,
                &originals,
                conversation_key,
                session,
                limit,
                &mut records,
            )?;
            originals.clear();
        }
    }
    if !originals.is_empty() {
        fold_page(
            c,
            &originals,
            conversation_key,
            session,
            limit,
            &mut records,
        )?;
    }
    records.sort_unstable_by_key(|row| {
        (
            row.source.as_ref().and_then(|s| s.expected_revision),
            row.op,
        )
    });
    Ok(records)
}

fn fold_page(
    c: &Connection,
    originals: &[(i64, OpKey)],
    conversation_key: i64,
    session: &str,
    limit: usize,
    records: &mut Vec<OperationRecord>,
) -> Result<()> {
    // Attempt folding derives an idempotency key. This read exports only
    // OperationRecords and discards every provisional attempt and key.
    let read = Reads {
        sql: c,
        installation: &[0; 16],
        originals: None,
        moves: None,
        periods: &[],
    };
    let filter = crate::session_journal::movement_page(originals.len(), PAGE);
    let mut ledger = Ledger::default();
    let mut after = 0;
    loop {
        let args = originals.iter().map(|(seq, _)| *seq).chain([after]);
        let entries = read.session_page(&filter, params_from_iter(args), None)?;
        let last = entries.len() < PAGE;
        for entry in entries {
            let fact = &entry.fact;
            let change = decode(&fact.body)?;
            ledger.apply(entry.seq, fact, change, read.installation)?;
            after = entry.seq;
        }
        if last {
            break;
        }
    }
    for (seq, op) in originals {
        let original = ledger.by_key.get(op).ok_or(INVALID)?;
        let row = &original.row;
        let source = row.source.as_ref().ok_or(INVALID)?;
        if original.seq != *seq
            || source.session_id != session
            || row.journal != Some(conversation_key)
            || row.command != Command::ConnectionReplace
            || row.finished_at.is_none()
            || original.active.is_some()
        {
            return Err(INVALID);
        }
        if row.status()? != Status::Succeeded {
            continue;
        }
        if records.len() >= limit {
            return Err(Error::Invalid(
                "replacement history exceeds snapshot budget",
            ));
        }
        records.push(row.clone());
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/support/movement_history.rs"]
mod tests;
