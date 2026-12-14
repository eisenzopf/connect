//! Public Session observations. Only a live, confirmed physical owner
//! may publish readiness. Read the roster after every cached base capture.
use super::*;
mod history;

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
    let mut additions = history::retired(c, actor, &member, bound.previous, items, &mut bytes)?;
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
            let Some(state) = origin.session_publication(actor, &member)? else {
                continue;
            };
            let id = state.connection_id.clone();
            let fact = SnapshotItem::Connection(state);
            snapshots::charge(&mut bytes, &fact)?;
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
        items.push(item);
    }
    Ok(changed)
}
