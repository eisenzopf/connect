//! Read retired observations inside the same transaction as the resync
//! cursor. Current-incarnation Ready events cannot prove release, including
//! the interval between journal commit and physical publication.
use super::*;
use connect_protocol::membership::MemberView;
use std::sync::Arc;

const HISTORY: &str = "
SELECT p.identity_id, json_extract(j.data_json,'$.connection'),
       j.kind, j.resource_revision, json_extract(j.source_json,'$.correlation_id')
FROM journal j
JOIN participants p ON p.participant_id=json_extract(j.data_json,'$.participant_id')
    AND p.conversation_id=j.conversation_id AND p.active=1
    AND p.identity_id=json_extract(j.data_json,'$.identity_id')
    AND p.membership_epoch=json_extract(j.data_json,'$.connection.membership_epoch')
JOIN identities i ON i.id=p.identity_id AND i.revoked=0
JOIN endpoints e ON e.id=json_extract(j.data_json,'$.connection.endpoint_id')
    AND e.tenant_id=p.tenant_id AND e.identity_id=p.identity_id
    AND e.device_id=json_extract(j.data_json,'$.connection.device_id')
    AND e.verification_state='verified'
JOIN devices d ON d.id=e.device_id AND d.identity_id=p.identity_id AND d.revoked=0
WHERE j.conversation_id=?1 AND j.recipient=?2 AND j.recipient_epoch=?3
    AND j.recipient_participant_id=?4
    AND j.kind IN ('connection_ready','connection_retired') AND j.operation_record_id IS NULL
    AND (j.kind='connection_retired' OR j.sequence<=?5)
    AND json_extract(j.source_json,'$.kind')='connect-native-runtime'
    AND json_extract(j.data_json,'$.source_kind')='session'
    AND json_extract(j.data_json,'$.connection.participant_id')=p.participant_id
    AND json_extract(j.data_json,'$.connection.session_id')=json_extract(j.data_json,'$.source_id')
ORDER BY j.sequence DESC";

fn read(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    previous: i64,
) -> Result<Vec<ConnectionState>> {
    let mut q = c.prepare_cached(HISTORY).map_err(|_| Error::storage())?;
    let mut rows = q
        .query_map(
            params![
                member.conversation_id,
                member.identity_id,
                member.membership_epoch,
                member.participant_id,
                previous
            ],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, u64>(3)?,
                    row.get::<_, String>(4)?,
                ))
            },
        )
        .map_err(|_| Error::storage())?;
    let mut ids = HashSet::new();
    let mut result = Vec::new();
    let mut bytes = 0;
    for row in &mut rows {
        let (issuer, data, kind, revision, id) = row.map_err(|_| Error::storage())?;
        if !actor.permits_recipient(&issuer) || !ids.insert(id.clone()) {
            continue;
        }
        let mut state: ConnectionState =
            serde_json::from_str(&data).map_err(|_| Error::storage())?;
        if state.connection_id != id
            || state.revision != revision
            || kind.strip_prefix("connection_") != Some(state.state.as_str())
            || state.replaces.is_some()
        {
            return Err(Error::storage());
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
    let actor_key = crate::authority_facts::actor_key(actor)?;
    let facts = crate::authority_facts::read_state(
        c,
        "retired_session_offers",
        &[
            &actor_key,
            &member.conversation_id,
            &member.participant_id,
            &member.membership_epoch.to_string(),
            &previous.to_string(),
        ],
        || read(c, actor, member, previous).map(Arc::new),
    )?;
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
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize(&dir.path().join("observations"), crate::Limits::default()).unwrap();
    let c = store.connection().unwrap();
    let mut q = c.prepare(&format!("EXPLAIN QUERY PLAN {HISTORY}")).unwrap();
    let plan = q
        .query_map(params!["conv", "reader", 1, "pid", 42], |row| {
            row.get::<_, String>(3)
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert!(
        plan.iter().any(|detail| detail
            .contains("SEARCH j USING INDEX journal_session_observations")
            && detail.contains("conversation_id=? AND recipient=? AND recipient_epoch=?")),
        "{plan:?}"
    );
    assert!(
        !plan
            .iter()
            .any(|detail| detail.contains("SCAN ") || detail.contains("TEMP B-TREE")),
        "{plan:?}"
    );
}
