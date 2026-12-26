//! Merge owner observations into a fully scoped, unpaged snapshot. The
//! frozen result still undergoes current visibility checks on later pages.
//! This module neither grants media access nor interprets operation bytes.
use super::*;
use crate::connection_control::private_consultation;
mod endpoint;
mod offers;
pub(super) use endpoint::endpoint_visible;
use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

/// A successful target observation and its public Session revision. A
/// missing live physical owner means that the target has since retired.
#[derive(Clone)]
pub struct RuntimePublication {
    pub topology_revision: u64,
    pub target: ConnectionState,
    pub current_identity: Option<String>,
    /// The original admission named a pending public Connection. Its
    /// preparing generation must already have been retired before adoption.
    pub claimed_candidate: bool,
}

type Live = dyn Fn(i64, &str, &str) -> Result<Option<Vec<RuntimePublication>>> + Send + Sync;
type Decode = dyn Fn(&connect_durable::OperationRecord, &str, &str) -> connect_durable::Result<RuntimePublication>
    + Send
    + Sync;

struct Observer {
    live: Box<Live>,
    decode: Box<Decode>,
    limit: usize,
}

impl Observer {
    fn read(
        &self,
        c: &Connection,
        actor: &Actor,
        key: i64,
        cid: &str,
        sid: &str,
    ) -> Result<Vec<RuntimePublication>> {
        if let Some(cuts) = (self.live)(key, cid, sid)? {
            return Ok(cuts);
        }
        let room = crate::membership::journal::room(c, cid)?;
        if room.key != key {
            return Err(Error::storage());
        }
        let (tenant, _) = crate::identity::directory::keys(c, &actor.identity_id, &room.tenant)?;
        let mut history = Vec::new();
        connect_durable::operations::visit_published_replacements_in(
            c,
            connect_durable::TenantKey::new(tenant),
            key,
            sid,
            self.limit,
            |record| {
                history.push((self.decode)(&record, cid, sid)?);
                Ok(())
            },
        )
        .map_err(|_| Error::storage())?;
        Ok(history)
    }
}

#[derive(Default)]
pub(super) struct Reader(OnceLock<Observer>);

impl Store {
    /// Bind the owner and receipt decoder once, before serving snapshots.
    /// Neither sees the connection. The typed cold visitor uses this same
    /// transaction so a subscription resync never waits for another writer.
    pub fn install_runtime_publications(
        &self,
        live: impl Fn(i64, &str, &str) -> Result<Option<Vec<RuntimePublication>>>
            + Send
            + Sync
            + 'static,
        decode: impl Fn(
                &connect_durable::OperationRecord,
                &str,
                &str,
            ) -> connect_durable::Result<RuntimePublication>
            + Send
            + Sync
            + 'static,
    ) -> Result<()> {
        self.events
            .publications
            .0
            .set(Observer {
                live: Box::new(live),
                decode: Box::new(decode),
                limit: usize::try_from(self.limits().operation_receipts)
                    .unwrap_or(usize::MAX)
                    .max(1),
            })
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
    endpoint_visible(c, actor, cid, state, None)
}

/// The same check for a later page. It can narrow the first capture only.
pub(super) fn connection_visible(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    state: &ConnectionState,
) -> Result<bool> {
    use private_consultation as private;
    // A connection that ended is history, which a later handoff never opens.
    // The first capture followed the whole line of replaced connections.
    let id = &state.connection_id;
    let old = state.replaces.as_ref();
    let shown = if state.state == "retired" {
        private::visible(c, actor, id)?
            && old.map_or(Ok(true), |old| private::audience_visible(c, actor, old))?
    } else {
        private::listed(c, actor, id)?
            && old.map_or(Ok(true), |old| private::audience_listed(c, actor, old))?
    };
    Ok(shown && visible(c, actor, cid, state)?)
}

/// A stream is never visible without its connection. The end of a retired
/// connection is final. A live one must still have this stream, because its
/// owner may have changed since the first page.
pub(super) fn stream_visible(
    store: &Store,
    c: &Connection,
    actor: &Actor,
    cid: &str,
    parent: &ConnectionState,
    stream: &StreamState,
) -> Result<bool> {
    if stream.connection_id.as_ref() != Some(&parent.connection_id)
        || stream.session_id != parent.session_id
        || stream.participant_id != parent.participant_id
        || !connection_visible(c, actor, cid, parent)?
    {
        return Ok(false);
    }
    if parent.state == "retired" {
        return Ok(stream.state == "ended");
    }
    Ok(store
        .session_streams(&mut parent.clone())?
        .iter()
        .any(|now| {
            now.stream_id == stream.stream_id
                && now.medium == stream.medium
                && now.revision >= stream.revision
        }))
}

fn transferred(item: &SnapshotItem, cut: &RuntimePublication) -> bool {
    let SnapshotItem::Connection(old) = item else {
        return false;
    };
    let next = &cut.target;
    cut.claimed_candidate
        && old.connection_id == next.connection_id
        && old.session_id == next.session_id
        && old.participant_id == next.participant_id
        && old.membership_epoch == next.membership_epoch
        && old.endpoint_id == next.endpoint_id
        && old.device_id == next.device_id
        && old.state == "retired"
        && old.generation == 2
        && old.revision == 1
        && old.stream_revision.is_none()
        && old.replaces.is_none()
        && next.generation >= 2
        && next.revision == 2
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
    /// Merge the original observation with current authority on every capture,
    /// including two observations in the same clock tick.
    pub(super) fn merge(
        &self,
        store: &Store,
        c: &Connection,
        actor: &Actor,
        key: i64,
        cid: &str,
        items: &mut Vec<SnapshotItem>,
        bytes: &mut usize,
    ) -> Result<Vec<usize>> {
        let mut changed = offers::merge(store, c, actor, cid, items, *bytes)?;
        let mut chain = Vec::new();
        for item in items.iter_mut() {
            let SnapshotItem::Session(s) = item else {
                continue;
            };
            let Some(read) = self.0.get() else {
                break;
            };
            let mut previous = 0;
            for mut cut in read.read(c, actor, key, cid, &s.id)? {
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
        if chain.is_empty() && changed.is_empty() {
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
        let mut successors = HashMap::new();
        // Moved legs of a private consultation that this reader is not in.
        let mut concealed = HashSet::new();
        // The line of a private leg that a handoff made public. This reader
        // lists the live end of it. What it replaced is private history.
        let mut handed_over = HashSet::new();
        let mut history = HashSet::new();
        for cut in chain {
            let existing = index.get(&cut.target.connection_id).copied();
            if existing.is_some_and(|n| !transferred(&items[n], &cut)) {
                return Err(Error::storage());
            }
            let mut target = cut.target;
            let old = target.replaces.as_ref().ok_or_else(Error::storage)?;
            if old == &target.connection_id || !retired.insert(old.clone()) {
                return Err(Error::storage());
            }
            // The new device of a private leg stays as private as the one it
            // replaced, however often that person has moved.
            if concealed.contains(old) || !private_consultation::audience_listed(c, actor, old)? {
                concealed.insert(target.connection_id.clone());
                continue;
            }
            let private_past = handed_over.contains(old)
                || !private_consultation::audience_visible(c, actor, old)?;
            if private_past {
                handed_over.insert(target.connection_id.clone());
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
                if private_past {
                    history.insert(old.clone());
                } else {
                    changed.insert(old.clone());
                }
            }
            if let Some(identity) = cut.current_identity {
                // The signed live origin already checked the exact participant
                // epoch, credentials and endpoint without a Connection lookup.
                if !actor.permits_recipient(&identity)
                    || !private_consultation::listed(c, actor, &target.connection_id)?
                {
                    continue;
                }
                let streams = store.session_streams(&mut target)?;
                successors.insert(target.connection_id.clone(), streams);
            } else {
                retire(&mut target)?;
                if private_past || !connection_visible(c, actor, cid, &target)? {
                    continue;
                }
            }
            changed.insert(target.connection_id.clone());
            if let Some(n) = existing {
                items[n] = SnapshotItem::Connection(target);
            } else {
                index.insert(target.connection_id.clone(), items.len());
                items.push(SnapshotItem::Connection(target));
            }
        }
        // A replaced physical generation keeps only streams that its own
        // release ended. Every other stream directly follows its connection.
        let mut ordered = Vec::with_capacity(items.len());
        for item in items.drain(..) {
            let connection = match &item {
                SnapshotItem::Connection(v) => Some(&v.connection_id),
                SnapshotItem::Stream(v) => v.connection_id.as_ref(),
                _ => None,
            };
            if connection.is_some_and(|id| history.contains(id)) {
                continue;
            }
            if matches!(&item, SnapshotItem::Stream(s) if s.state != "ended"
                && s.connection_id.as_ref().is_some_and(|v| retired.contains(v)))
            {
                continue;
            }
            let streams = match &item {
                SnapshotItem::Connection(v) => successors.remove(&v.connection_id),
                _ => None,
            };
            ordered.push(item);
            ordered.extend(streams.into_iter().flatten().map(SnapshotItem::Stream));
        }
        *items = ordered;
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

#[cfg(test)]
impl Store {
    /// The check that a later page makes before it sends a frozen entry.
    pub(crate) fn snapshot_connection_visible_for_test(
        &self,
        actor: &Actor,
        cid: &str,
        state: &ConnectionState,
    ) -> Result<bool> {
        connection_visible(&*self.connection()?, actor, cid, state)
    }
}
