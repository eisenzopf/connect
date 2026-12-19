//! Read retired observations inside the same transaction as the resync
//! cursor. Current-incarnation Ready events cannot prove release, including
//! the interval between journal commit and physical publication.
use super::*;
use connect_protocol::membership::MemberView;

use crate::events::device_inbox;

const HISTORY: &str = concat!(
    device_inbox::addressed!(),
    "AND f.subject_kind=13 AND d.projection=2 ORDER BY d.seq DESC"
);

fn read(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    previous: i64,
) -> Result<Vec<ConnectionState>> {
    let (principal, room, tenant) =
        crate::events::delivery_address(c, &member.identity_id, &member.conversation_id)?;
    let mut q = c.prepare_cached(HISTORY).map_err(|_| Error::storage())?;
    let mut rows = q
        .query(params![principal, room, member.membership_epoch, tenant,])
        .map_err(|_| Error::storage())?;
    let mut ids = HashSet::new();
    let mut result = Vec::new();
    let mut bytes = 0;
    while let Some(row) = rows.next().map_err(|_| Error::storage())? {
        let seq: i64 = row.get(0).map_err(|_| Error::storage())?;
        let Some(projected) = device_inbox::project(c, actor, member, row)? else {
            continue;
        };
        let mut state = match projected.event.data {
            JournalData::ConnectionReady(state) if seq <= previous => state,
            JournalData::ConnectionReady(_) => continue,
            JournalData::ConnectionRetired(state) => state,
            _ => return Err(Error::storage()),
        };
        if !ids.insert(state.connection_id.clone()) {
            continue;
        }
        retire(&mut state)?;
        snapshots::charge(&mut bytes, &SnapshotItem::Connection(state.clone()))?;
        result.push(state);
    }
    Ok(result)
}

pub(super) fn retired(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    previous: i64,
    items: &[SnapshotItem],
    bytes: &mut usize,
) -> Result<BTreeMap<String, SnapshotItem>> {
    let sessions: HashSet<_> = items
        .iter()
        .filter_map(|item| match item {
            SnapshotItem::Session(s) => Some(s.id.as_str()),
            _ => None,
        })
        .collect();
    let mut result = BTreeMap::new();
    if sessions.is_empty() {
        return Ok(result);
    }
    let facts = read(c, actor, member, previous)?;
    for state in facts
        .iter()
        .filter(|s| sessions.contains(s.session_id.as_str()))
    {
        let item = SnapshotItem::Connection(state.clone());
        snapshots::charge(bytes, &item)?;
        result.insert(state.connection_id.clone(), item);
    }
    Ok(result)
}

#[test]
fn history_is_one_scoped_index_search_without_a_journal_scan_or_sort() {
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(
        "CREATE TABLE identities(id TEXT PRIMARY KEY,tenant_id,durable_tenant_k,durable_principal_k);
         CREATE TABLE conversations(id TEXT PRIMARY KEY,tenant_id,conversation_k);
         CREATE TABLE durable_journal_facts(seq INTEGER PRIMARY KEY,tenant_k,conversation_k,
             actor_k,subject_kind,ordinary_anchor,body,occurred_ms,revision,original_seq,
             kind,format_version,terminal,digest,session_k,subject_k,mutation_id);
         CREATE TABLE durable_journal_deliveries(seq INTEGER,recipient_k INTEGER,membership_epoch,
             projection,PRIMARY KEY(seq,recipient_k)) WITHOUT ROWID;
         CREATE INDEX journal_inbox ON durable_journal_deliveries(recipient_k,seq);",
    ).unwrap();
    let mut q = c.prepare(&format!("EXPLAIN QUERY PLAN {HISTORY}")).unwrap();
    let plan = q
        .query_map(params![2, 3, 1, 1], |row| row.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    for index in [
        "SEARCH d USING INDEX journal_inbox (recipient_k=?)",
        "SEARCH f USING INTEGER PRIMARY KEY",
        "SEARCH o USING INTEGER PRIMARY KEY",
    ] {
        assert!(plan.iter().any(|detail| detail.contains(index)), "{plan:?}");
    }
    assert!(
        !plan
            .iter()
            .any(|detail| detail.contains("SCAN ") || detail.contains("TEMP B-TREE")),
        "{plan:?}"
    );
}
