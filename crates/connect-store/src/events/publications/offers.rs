//! Public Session observations. Only a live, confirmed physical owner
//! may publish readiness. Read the roster after every cached base capture.
use super::*;
mod history;

/// One connection and the block of its streams that directly follows it.
struct Publication {
    parent: ConnectionState,
    streams: Vec<StreamState>,
}
impl Publication {
    fn charged(
        parent: ConnectionState,
        streams: Vec<StreamState>,
        bytes: &mut usize,
    ) -> Result<Self> {
        snapshots::charge(bytes, &SnapshotItem::Connection(parent.clone()))?;
        for stream in &streams {
            snapshots::charge(bytes, &SnapshotItem::Stream(stream.clone()))?;
        }
        Ok(Self { parent, streams })
    }
}

pub(super) fn merge(
    store: &Store,
    c: &Connection,
    actor: &Actor,
    cid: &str,
    items: &mut Vec<SnapshotItem>,
    mut bytes: usize,
) -> Result<HashSet<String>> {
    let mut changed = HashSet::new();
    if !actor.permits("session_get") {
        return Ok(changed);
    }
    let Some(owner) = store.runtime_ownership.permit(&store.path)? else {
        return Ok(changed);
    };
    let Some(bound) = owner.session_writer.get() else {
        return Ok(changed);
    };
    let member = audience::member(c, &actor.identity_id, cid, true)?;
    // The cursor may already include the completion of such an offer.
    owner.session_offers.require_listed(cid, &member)?;
    let mut additions = history::retired(c, actor, &member, bound, items, &mut bytes)?;
    for item in items.iter() {
        let SnapshotItem::Session(session) = item else {
            continue;
        };
        if matches!(
            session.state.as_str(),
            "ended" | "cancelled" | "rejected" | "failed"
        ) {
            continue;
        }
        for origin in store.session_origins(cid, &session.id)? {
            let public = origin.left_private_consultation(c)?;
            let Some(mut state) = origin.session_publication(actor, &member, public)? else {
                continue;
            };
            // The signed audience already excludes other members from a
            // hidden preparation or an open private leg. Ask its owner too.
            if !private_consultation::listed(c, actor, &state.connection_id)? {
                continue;
            }
            let id = state.connection_id.clone();
            let streams = origin.published_streams(&mut state)?;
            let fact = Publication::charged(state, streams, &mut bytes)?;
            if additions.insert(id, fact).is_some() {
                return Err(Error::storage());
            }
        }
    }
    if items.iter().any(|item| matches!(item,SnapshotItem::Connection(old) if additions.contains_key(&old.connection_id))) {
        return Err(Error::storage());
    }
    for (id, item) in additions {
        changed.insert(id);
        items.push(SnapshotItem::Connection(item.parent));
        items.extend(item.streams.into_iter().map(SnapshotItem::Stream));
    }
    Ok(changed)
}
