//! Merge owner observations into a fully scoped, unpaged snapshot. The
//! frozen result still undergoes current visibility checks on later pages.
//! This module neither grants media access nor interprets operation bytes.
use super::*;
use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

/// A successful target observation and its public Session revision. A
/// missing live physical owner means that the target has since retired.
#[derive(Clone)]
pub struct RuntimePublication {
    pub topology_revision: u64,
    pub target: ConnectionState,
    pub current_identity: Option<String>,
}

type Read = dyn Fn(&Connection, i64, &str, &str) -> Result<Vec<RuntimePublication>> + Send + Sync;

#[derive(Default)]
pub(super) struct Reader(OnceLock<Box<Read>>);

impl Store {
    /// Bind the trusted service adapter once, before serving snapshots.
    /// The cold reader runs in the caller's existing transaction so a
    /// subscription resync cannot wait for a second writer. Its only SQL
    /// belongs to the durable operation reader.
    pub fn install_runtime_publications(
        &self,
        read: impl Fn(&Connection, i64, &str, &str) -> Result<Vec<RuntimePublication>>
            + Send
            + Sync
            + 'static,
    ) -> Result<()> {
        self.events
            .publications
            .0
            .set(Box::new(read))
            .map_err(|_| Error::storage())
    }
}

/// A projected target has no row in the transitional connections table.
/// Require the exact current public owner, verified endpoint and device.
pub(super) fn visible(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    state: &ConnectionState,
) -> Result<bool> {
    if !actor.permits("session_get")
        || !audience::visible(
            c,
            actor,
            cid,
            connect_protocol::membership::ContentKind::Session,
            &state.session_id,
        )?
    {
        return Ok(false);
    }
    let identity: Option<String> = crate::authority_facts::row(
        c,
        "SELECT p.identity_id FROM participants p
         JOIN identities i ON i.id=p.identity_id AND i.revoked=0
         JOIN endpoints e ON e.id=?4 AND e.identity_id=p.identity_id AND e.tenant_id=p.tenant_id
         JOIN devices d ON d.id=e.device_id AND d.identity_id=p.identity_id AND d.revoked=0
         WHERE p.conversation_id=?1 AND p.participant_id=?2 AND p.membership_epoch=?3
           AND p.active=1 AND e.device_id=?5 AND e.verification_state='verified'",
        params![
            cid,
            state.participant_id,
            state.membership_epoch,
            state.endpoint_id,
            state.device_id
        ],
        |row| row.get(0),
    )?;
    Ok(identity.is_some_and(|id| actor.permits_recipient(&id)))
}

fn retire(state: &mut ConnectionState) -> Result<()> {
    if state.state != "retired" {
        state.generation = state.generation.checked_add(1).ok_or_else(Error::storage)?;
        state.revision = state.revision.checked_add(1).ok_or_else(Error::storage)?;
        state.state = "retired".into();
    }
    state.stream_revision = None;
    Ok(())
}

impl Reader {
    /// The cached SQL projection is a base only. Merge freshly on *each*
    /// capture, including two observations in the same clock tick.
    pub(super) fn merge(
        &self,
        c: &Connection,
        actor: &Actor,
        key: i64,
        cid: &str,
        items: &mut Vec<SnapshotItem>,
        bytes: &mut usize,
    ) -> Result<Vec<usize>> {
        let Some(read) = self.0.get() else {
            return Ok(Vec::new());
        };
        let mut chain = Vec::new();
        for item in items.iter_mut() {
            let SnapshotItem::Session(s) = item else {
                continue;
            };
            let mut previous = 0;
            for mut cut in read(c, key, cid, &s.id)? {
                if cut.target.session_id != s.id || cut.topology_revision <= previous {
                    return Err(Error::storage());
                }
                previous = cut.topology_revision;
                s.topology_revision = s.topology_revision.max(previous);
                if matches!(
                    s.state.as_str(),
                    "ended" | "cancelled" | "rejected" | "failed"
                ) {
                    cut.current_identity = None;
                }
                chain.push(cut);
            }
        }
        if chain.is_empty() {
            return Ok(Vec::new());
        }
        let mut index: HashMap<_, _> = items
            .iter()
            .enumerate()
            .filter_map(|(n, item)| match item {
                SnapshotItem::Connection(v) => Some((v.connection_id.clone(), n)),
                _ => None,
            })
            .collect();
        let mut retired = HashSet::new();
        let mut changed = HashSet::new();
        for cut in chain {
            let mut target = cut.target;
            let old = target.replaces.as_ref().ok_or_else(Error::storage)?;
            if old == &target.connection_id
                || index.contains_key(&target.connection_id)
                || !retired.insert(old.clone())
            {
                return Err(Error::storage());
            }
            // A missing old endpoint can mean a revoked device or a restricted
            // recipient. Never infer authority for the successor from it.
            if let Some(&n) = index.get(old) {
                let SnapshotItem::Connection(source) = &mut items[n] else {
                    return Err(Error::storage());
                };
                if source.session_id != target.session_id
                    || source.participant_id != target.participant_id
                    || source.membership_epoch != target.membership_epoch
                {
                    return Err(Error::storage());
                }
                retire(source)?;
                if source.generation != target.generation {
                    return Err(Error::storage());
                }
                changed.insert(old.clone());
            }
            if let Some(identity) = cut.current_identity {
                // The signed live origin already checked the exact participant
                // epoch, credentials and endpoint without a Connection lookup.
                if !actor.permits_recipient(&identity) {
                    continue;
                }
            } else {
                retire(&mut target)?;
                if !visible(c, actor, cid, &target)? {
                    continue;
                }
            }
            index.insert(target.connection_id.clone(), items.len());
            changed.insert(target.connection_id.clone());
            items.push(SnapshotItem::Connection(target));
        }
        // A retired physical generation cannot keep its stream observations.
        items.retain(|item|!matches!(item,SnapshotItem::Stream(s) if s.connection_id.as_ref().is_some_and(|v|retired.contains(v))));
        let mut projected = Vec::new();
        *bytes = 0;
        for (n, item) in items.iter().enumerate() {
            snapshots::charge(bytes, item)?;
            if matches!(item,SnapshotItem::Connection(v) if changed.contains(&v.connection_id)) {
                projected.push(n)
            }
        }
        Ok(projected)
    }
}
