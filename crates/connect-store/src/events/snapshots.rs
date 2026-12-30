use super::*;
mod connections;
use crate::{AuthorityMode, AuthorityScope};
#[derive(Clone)]
pub(super) struct Cached {
    sequence: u64,
    identity: String,
    credential: String,
    ceiling: String,
    conversation: String,
    epoch: u64,
    expires_at: i64,
    revision: u64,
    cursor: String,
    items: Vec<SnapshotItem>,
    projected: Vec<usize>,
    bytes: usize,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PageToken {
    purpose: String,
    runtime: String,
    id: String,
    index: usize,
}
/// Charge exactly the same source/output representation against the existing
/// snapshot budget. Admission charges only source-bearing facts, a subset of
/// any valid full snapshot, and therefore cannot reject a formerly valid view.
pub(super) fn charge(bytes: &mut usize, item: &SnapshotItem) -> Result<()> {
    *bytes += serde_json::to_vec(item)
        .map_err(|_| Error::storage())?
        .len();
    if *bytes > MAX_SNAPSHOT_BYTES {
        return Err(Error::new(
            "capacity-exceeded",
            "Authorized topology snapshot exceeds its bounded cache budget",
        ));
    }
    Ok(())
}
fn push(items: &mut Vec<SnapshotItem>, bytes: &mut usize, item: SnapshotItem) -> Result<()> {
    charge(bytes, &item)?;
    items.push(item);
    Ok(())
}
/// Unpublished paging data. Losing the read or its authority discards this
/// value without consuming a slot or evicting another reader.
#[must_use]
pub(super) struct Continuation {
    id: String,
    entry: Cached,
}

/// Freeze the first page under the caller's SQL snapshot. A later page must
/// still check the current caller, epoch, ceiling and visible sources.
pub(super) fn create_captured(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    epoch: u64,
    size: usize,
    store: &Store,
    captured: Captured,
    tokens: &cursor::EventKey<'_>,
) -> Result<(SnapshotPage, Option<Continuation>)> {
    let (revision, mut items, mut bytes, watermark, key) = captured;
    let projected = store
        .events
        .publications
        .merge(store, c, actor, key, cid, &mut items, &mut bytes)?;
    let id = format!("snap_{}", uuid::Uuid::new_v4());
    let ceiling = scope(actor)?;
    let cursor = position(tokens, actor, cid, epoch, &ceiling, watermark)?;
    let cached = Cached {
        sequence: 0, // Eviction order is assigned at publication.
        identity: actor.identity_id.clone(),
        credential: actor.credential_id.clone(),
        ceiling,
        conversation: cid.into(),
        epoch,
        expires_at: actor
            .expires_at
            .min(crate::now() + i64::from(SNAPSHOT_LEASE_SECONDS)),
        revision,
        cursor,
        items,
        projected,
        bytes,
    };
    // This invocation owns the frozen entry. Its first page must not depend
    // on a later cache lookup: another lawful capture may already evict it.
    // SQLite sources share the capture transaction. Session authority can
    // change independently of that transaction and is rechecked on page one.
    let first = render_page(
        c, actor, cid, epoch, &id, 0, size, store, &cached, true, tokens,
    )?;
    let pending = first
        .next
        .is_some()
        .then_some(Continuation { id, entry: cached });
    #[cfg(test)]
    super::snapshot_test_probe::before_validation();
    Ok((first, pending))
}

/// Publish only after successful authorization, validation and SQL commit.
/// A fully returned page has no successor, so it needs no shared state.
pub(super) fn publish(store: &Store, pending: Option<Continuation>) -> Result<()> {
    let Some(Continuation { id, mut entry }) = pending else {
        return Ok(());
    };
    {
        // A continuation reader may still hold this lock during source
        // validation. Never park a freshly authorized publisher behind it.
        let mut cache = store
            .events
            .snapshots
            .try_lock()
            .map_err(|error| match error {
                std::sync::TryLockError::WouldBlock => {
                    admission::refused("continuation slots in use");
                    Error::new("unavailable", admission::CONTINUATIONS)
                }
                std::sync::TryLockError::Poisoned(_) => Error::storage(),
            })?;
        let now = crate::now();
        if entry.expires_at <= now {
            return Err(resync());
        }
        if entry.bytes > MAX_CACHE_BYTES || cache.contains_key(&id) {
            return Err(Error::storage());
        }
        entry.sequence = store
            .events
            .snapshot_sequence
            .fetch_update(
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
                |value| value.checked_add(1),
            )
            .map_err(|_| Error::new("capacity-exceeded", "Snapshot sequence exhausted"))?;
        cache.retain(|_, item| item.expires_at > now);
        // Two snapshots per stable identity prevent credential churn from pinning
        // all slots. Eviction is explicit resync, never an apparently empty page.
        while cache
            .values()
            .filter(|item| item.identity == entry.identity)
            .count()
            >= 2
        {
            let key = cache
                .iter()
                .filter(|(_, item)| item.identity == entry.identity)
                .min_by_key(|(_, entry)| entry.sequence)
                .map(|(key, _)| key.clone())
                .ok_or_else(Error::storage)?;
            cache.remove(&key);
        }
        while cache.len() >= MAX_SNAPSHOTS
            || cache.values().map(|item| item.bytes).sum::<usize>() + entry.bytes > MAX_CACHE_BYTES
        {
            let key = cache
                .iter()
                .min_by_key(|(_, entry)| entry.sequence)
                .map(|(key, _)| key.clone())
                .ok_or_else(Error::storage)?;
            cache.remove(&key);
        }
        cache.insert(id.clone(), entry);
    }
    #[cfg(test)]
    super::snapshot_test_probe::cache_inserted(&id);
    Ok(())
}
pub(super) fn page(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    epoch: u64,
    token: &str,
    size: usize,
    store: &Store,
) -> Result<SnapshotPage> {
    let tokens = cursor::EventKey::new(c);
    let token: PageToken = tokens.open(token)?;
    if token.purpose != "snapshot-page" {
        return Err(invalid());
    }
    if token.runtime != store.link_epoch {
        return Err(resync());
    }
    let cache = store
        .events
        .snapshots
        .lock()
        .map_err(|_| Error::storage())?;
    let entry = cache.get(&token.id).ok_or_else(resync)?;
    render_page(
        c,
        actor,
        cid,
        epoch,
        &token.id,
        token.index,
        size,
        store,
        entry,
        false,
        &tokens,
    )
}

// First pages use a trusted, invocation-owned entry; later pages additionally
// pass the unchanged authenticated runtime/token/cache lookup above. No current
// permission, SQL transaction or authority grant is stored in the cache.
fn render_page(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    epoch: u64,
    id: &str,
    start: usize,
    size: usize,
    store: &Store,
    entry: &Cached,
    just_captured: bool,
    tokens: &cursor::EventKey<'_>,
) -> Result<SnapshotPage> {
    if entry.identity != actor.identity_id
        || entry.credential != actor.credential_id
        || entry.ceiling != scope(actor)?
        || entry.conversation != cid
        || entry.epoch != epoch
    {
        return Err(Error::forbidden());
    }
    if entry.expires_at <= crate::now() {
        return Err(resync());
    }
    if start > entry.items.len() {
        return Err(invalid());
    }
    let mut result = SnapshotPage {
        conversation_id: cid.into(),
        snapshot_id: id.to_owned(),
        revision: entry.revision,
        cursor: entry.cursor.clone(),
        expires_at: entry.expires_at.min(actor.expires_at),
        items: vec![],
        next: None,
        has_more: false,
    };
    let visible_at = |index: usize| {
        let item = &entry.items[index];
        if let SnapshotItem::Connection(state) = item {
            if entry.projected.binary_search(&index).is_ok() {
                return publications::connection_visible(c, actor, cid, state);
            }
        }
        // A captured connection immediately precedes its bounded block of
        // streams, including when a page boundary separates the two.
        let original = if matches!(item, SnapshotItem::Stream(_)) {
            match entry.items[..index]
                .iter()
                .enumerate()
                .rev()
                .find(|(_, item)| !matches!(item, SnapshotItem::Stream(_)))
            {
                Some((at, SnapshotItem::Connection(parent))) => Some((at, parent)),
                _ => None,
            }
        } else {
            None
        };
        // The Session owner, not a stored row, describes these streams.
        if let (SnapshotItem::Stream(stream), Some((at, parent))) = (item, original) {
            if entry.projected.binary_search(&at).is_ok() {
                return publications::stream_visible(store, c, actor, cid, parent, stream);
            }
        }
        let original = original.map(|(_, parent)| parent);
        visible(c, actor, cid, item, original)
    };
    let mut index = start;
    while index < entry.items.len() {
        let item = &entry.items[index];
        if (!just_captured
            || matches!(
                item,
                SnapshotItem::Session(_) | SnapshotItem::SessionParticipant(_)
            ))
            && !visible_at(index)?
        {
            index += 1;
            continue;
        }
        result.items.push(item.clone());
        if serde_json::to_vec(&result)
            .map_err(|_| Error::storage())?
            .len()
            > connect_protocol::MAX_PAGE_BYTES - 8192
        {
            result.items.pop();
            if result.items.is_empty() {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Snapshot item exceeds encoded byte budget",
                ));
            }
            break;
        }
        index += 1;
        if result.items.len() == size {
            break;
        }
    }
    // Skip newly hidden items before deciding pagination. Do not reveal their count.
    while !just_captured && index < entry.items.len() && !visible_at(index)? {
        index += 1;
    }
    if index < entry.items.len() {
        result.has_more = true;
        result.next = Some(tokens.seal(&PageToken {
            purpose: "snapshot-page".into(),
            runtime: store.link_epoch.clone(),
            id: id.to_owned(),
            index,
        })?);
    }
    Ok(result)
}
fn visible(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    item: &SnapshotItem,
    original: Option<&ConnectionState>,
) -> Result<bool> {
    use connect_protocol::membership::ContentKind;
    Ok(match item {
        SnapshotItem::Conversation(_) => true,
        SnapshotItem::Participant(old) => match audience::member(c, &old.identity_id, cid, true) {
            Ok(now) => {
                actor.permits_recipient(&now.identity_id)
                    && now.membership_epoch == old.membership_epoch
            }
            Err(e) if e.code == "forbidden" => false,
            Err(e) => return Err(e),
        },
        SnapshotItem::SessionParticipant(value) => {
            actor.permits("session_get")
                && audience::session_runtime(c)?
                    .memberships
                    .appearance_visible(actor, cid, value)?
                && audience::visible(
                    c,
                    actor,
                    cid,
                    connect_protocol::membership::ContentKind::Session,
                    &value.session_id,
                )?
        }
        SnapshotItem::Session(value) => {
            actor.permits("session_get")
                && audience::visible(c, actor, cid, ContentKind::Session, &value.id)?
        }
        SnapshotItem::Connection(value) => {
            if crate::operations::application::installed(c).is_some() {
                return Ok(connections::revalidate(c, actor, cid, value)?.is_some());
            }
            if !crate::connection_control::private_consultation::visible(
                c,
                actor,
                &value.connection_id,
            )? {
                return Ok(false);
            }
            let owner:Option<String>=crate::authority_facts::row(c, "SELECT p.identity_id FROM connections v JOIN participants p ON p.participant_id=v.participant_id AND p.membership_epoch=v.membership_epoch AND p.active=1 JOIN identities i ON i.id=p.identity_id AND i.revoked=0 JOIN endpoints e ON e.id=v.endpoint_id AND e.verification_state='verified' JOIN devices d ON d.id=e.device_id AND d.revoked=0 WHERE v.id=?1 AND v.session_id=?2 AND v.generation=?3", params![value.connection_id,value.session_id,value.generation], |r|r.get(0))?;
            actor.permits("session_get")
                && owner.is_some_and(|id| actor.permits_recipient(&id))
                && audience::visible(c, actor, cid, ContentKind::Session, &value.session_id)?
        }
        SnapshotItem::Record(value) => {
            crate::records::read::availability(c, actor, cid, value.session_id())?.as_ref()
                == Some(value)
        }
        SnapshotItem::Stream(value) => {
            let Some(connection) = &value.connection_id else {
                return Ok(false);
            };
            let parent = if crate::operations::application::installed(c).is_some() {
                let Some(original) = original.filter(|p| {
                    p.connection_id == *connection
                        && p.session_id == value.session_id
                        && p.participant_id == value.participant_id
                }) else {
                    return Ok(false);
                };
                let Some(parent) = connections::revalidate(c, actor, cid, original)? else {
                    return Ok(false);
                };
                parent
            } else {
                let parent:Option<ConnectionState>=c.query_row("SELECT v.id,v.session_id,v.participant_id,v.membership_epoch,v.endpoint_id,e.device_id,v.generation,v.revision,v.state,v.replaces,json_set(v.readiness_json,'$.stream_revision',connect_observed_stream_v1(v.id,v.generation,v.observed_runtime_id,json_extract(v.readiness_json,'$.stream_revision'))),v.observed_runtime_id FROM connections v JOIN endpoints e ON e.id=v.endpoint_id WHERE v.id=?1",[connection],|r|Ok(ConnectionState{connection_id:r.get(0)?,session_id:r.get(1)?,participant_id:r.get(2)?,membership_epoch:r.get(3)?,endpoint_id:r.get(4)?,device_id:r.get(5)?,generation:r.get(6)?,revision:r.get(7)?,state:r.get(8)?,replaces:r.get(9)?,stream_revision:crate::events::stream_revision(r.get(8)?,r.get(10)?,r.get(11)?)?})).optional().map_err(|_|Error::storage())?;
                let Some(parent) = parent else {
                    return Ok(false);
                };
                if parent.session_id != value.session_id
                    || parent.participant_id != value.participant_id
                    || !visible(
                        c,
                        actor,
                        cid,
                        &SnapshotItem::Connection(parent.clone()),
                        None,
                    )?
                {
                    return Ok(false);
                }
                parent
            };
            crate::native_stream_projection::snapshot(c, &parent)?
                .iter()
                .any(|now| {
                    now.stream_id == value.stream_id
                        && now.medium == value.medium
                        && now.revision >= value.revision
                })
        }
        SnapshotItem::ProviderCall(value) => {
            match crate::transitions::provider_sessions::view_for_actor(c, actor, &value.id) {
                Ok(now) => {
                    now.conversation_id == cid
                        && now.session_id == value.session_id
                        && now.participant_id == value.participant_id
                        && now.membership_epoch == value.membership_epoch
                }
                Err(e) if matches!(e.code.as_str(), "forbidden" | "unauthorized") => false,
                Err(e) => return Err(e),
            }
        }
        SnapshotItem::Operation(value) => {
            if !actor.permits("operation.get") {
                false
            } else {
                match crate::transitions::snapshot_record(c, actor, &value.record_id) {
                    Ok(_) => true,
                    Err(e) if matches!(e.code.as_str(), "forbidden" | "gone") => false,
                    Err(e) => return Err(e),
                }
            }
        }
    })
}

/// Capture the exact topology under the current transaction and owned guard.
type Captured = (u64, Vec<SnapshotItem>, usize, Through, i64);
pub(super) fn capture(c: &Connection, actor: &Actor, cid: &str) -> Result<Captured> {
    read_sources(c, actor, cid, Through::capture(c)?).map(|(capture, _)| capture)
}

pub(super) fn read_sources(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    watermark: Through,
) -> Result<(Captured, Vec<AuthorityScope>)> {
    #[cfg(test)]
    CAPTURES.with(|count| count.set(count.get() + 1));
    let room = crate::membership::journal::room(c, cid)?;
    let (revision, closed, policy, key) = (room.revision, room.closed, room.policy, room.key);
    // Read the journal cut first. Every command that could have contributed
    // to this watermark keeps its receipt until the live view is installed.
    if let Some(owner) = crate::authority_facts::active_owner(c) {
        if let Some(observer) = owner.session_media.get() {
            if !observer
                .upgrade()
                .is_some_and(|media| media.snapshot_ready(cid))
            {
                return Err(admission::unsettled());
            }
        }
    }
    let (revision, closed) = match crate::session_media::conversation_close(c, cid)? {
        Some(crate::RuntimeConversationClose::Closed { revision: at, .. }) => {
            (crate::session_media::closed_revision(revision, at)?, true)
        }
        Some(crate::RuntimeConversationClose::Closing) => {
            return Err(Error::new(
                "unavailable",
                "Conversation close is in progress",
            ))
        }
        None => (revision, closed),
    };
    let mut items = vec![];
    let mut bytes = 0;
    push(
        &mut items,
        &mut bytes,
        SnapshotItem::Conversation(ConversationState {
            conversation_id: cid.into(),
            revision,
            closed,
            policy,
        }),
    )?;
    let scopes = visit_sources(c, actor, cid, |item| {
        let SnapshotItem::Session(session) = &item else {
            return push(&mut items, &mut bytes, item);
        };
        let id = session.id.clone();
        let appearances = audience::session_runtime(c)?
            .memberships
            .snapshot_appearances(actor, cid, &id, Some(session))?;
        push(&mut items, &mut bytes, item)?;
        for appearance in appearances {
            push(
                &mut items,
                &mut bytes,
                SnapshotItem::SessionParticipant(appearance),
            )?;
        }
        let installed = crate::operations::application::installed(c).is_some();
        let connections = if installed {
            connections::capture(c, actor, cid, &id)?
        } else {
            crate::authority_facts::all(c, "SELECT v.id,v.participant_id,v.membership_epoch,v.endpoint_id,e.device_id,v.generation,v.revision,v.state,v.replaces,json_set(v.readiness_json,'$.stream_revision',connect_observed_stream_v1(v.id,v.generation,v.observed_runtime_id,json_extract(v.readiness_json,'$.stream_revision'))),v.observed_runtime_id FROM connections v JOIN participants p ON p.participant_id=v.participant_id AND p.membership_epoch=v.membership_epoch AND p.active=1 JOIN endpoints e ON e.id=v.endpoint_id JOIN devices d ON d.id=e.device_id AND d.revoked=0 WHERE v.session_id=?1 AND e.verification_state='verified' ORDER BY v.id", params![id], |r| {
                    Ok(ConnectionState {
                        connection_id: r.get(0)?,
                        session_id: id.clone(),
                        participant_id: r.get(1)?,
                        membership_epoch: r.get(2)?,
                        endpoint_id: r.get(3)?,
                        device_id: r.get(4)?,
                        generation: r.get(5)?,
                        revision: r.get(6)?,
                        state: r.get(7)?,
                        replaces: r.get(8)?,
                        stream_revision: crate::events::stream_revision(
                            r.get(7)?,
                            r.get(9)?,
                            r.get(10)?,
                        )?,
                    })
                })?
        };
        for parent in connections {
            let value = SnapshotItem::Connection(parent.clone());
            if installed || visible(c, actor, cid, &value, None)? {
                push(&mut items, &mut bytes, value)?;
                for stream in crate::native_stream_projection::snapshot(c, &parent)? {
                    push(&mut items, &mut bytes, SnapshotItem::Stream(stream))?;
                }
            }
        }
        Ok(())
    })?;
    Ok(((revision, items, bytes, watermark, key), scopes))
}
/// Enumerate only the visible source-bearing facts, in snapshot order.
/// Admission consumes their current authority footprint and source-byte budget
/// without rendering a full topology or visiting Connection/Stream children. The actual snapshot
/// uses this same traversal, then renders those children under its transaction.
pub(super) fn visit_sources(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    mut visit: impl FnMut(SnapshotItem) -> Result<()>,
) -> Result<Vec<AuthorityScope>> {
    let mut bytes = 0;
    let (mut scopes, members) = roster(c, actor, cid, |item| {
        charge(&mut bytes, &item)?;
        visit(item)
    })?;
    read_topology(c, actor, cid, |item| {
        charge(&mut bytes, &item)?;
        admission::snapshot_items(c, actor, cid, std::slice::from_ref(&item), &mut scopes)?;
        visit(item)
    })?;
    if actor.permits("operation.get") {
        // Preserve the same total order across all three original owners.
        // Discovery provides IDs only. The shared renderer below rechecks
        // current access, charges the byte budget and captures dependencies.
        let mut rows = history::operations(c, &actor.identity_id, cid)?;
        let original_len = rows.len();
        rows.extend(crate::operations::application::snapshot_ids(c, actor, cid)?);
        rows.extend(crate::transitions::native_command::snapshot_ids(
            c, actor, cid,
        )?);
        rows.extend(crate::transitions::private_execution::sip::snapshot_ids(
            c, actor, cid,
        )?);
        rows.extend(
            crate::runtime_membership::topology::attempts::control::snapshot_ids(c, actor, cid)?,
        );
        if rows.len() != original_len {
            rows.sort_unstable();
        }
        for (_, id) in rows {
            if let Some((record, dependencies)) =
                crate::transitions::snapshot_source(c, actor, cid, &id, members.as_deref())?
            {
                let item = SnapshotItem::Operation(record);
                charge(&mut bytes, &item)?;
                scopes.extend(dependencies.iter().map(AuthorityScope::read_scope));
                visit(item)?;
            }
        }
    }
    AuthorityScope::merged(&scopes)
}

// The scope set includes every active identity, even a revoked or hidden
// identity. Only an exact, visible tenant/identity join becomes a MemberView.
// Keep the bounded member vector only until this visit finishes. A later
// validation phase obtains its own authoritative roster and current grants.
type SourceRoster = (
    Vec<AuthorityScope>,
    Option<Vec<connect_protocol::membership::MemberView>>,
);
fn roster(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    mut visit: impl FnMut(SnapshotItem) -> Result<()>,
) -> Result<SourceRoster> {
    let mut scopes = vec![
        AuthorityScope::conversation(cid, AuthorityMode::Read)?,
        AuthorityScope::identity(&actor.identity_id, AuthorityMode::Read)?,
    ];
    if crate::membership::journal::index(c).is_some() {
        let tenant = crate::membership::journal::room(c, cid)?.tenant;
        let members = crate::membership::journal::roster(c, cid, 1022)?;
        for m in &members {
            scopes.push(AuthorityScope::identity(
                &m.identity_id,
                AuthorityMode::Read,
            )?);
            if actor.permits_recipient(&m.identity_id) {
                let subject = crate::identity::directory::lookup(c, &m.identity_id)?;
                if !subject.revoked && subject.tenant_id == tenant {
                    visit(SnapshotItem::Participant(m.clone()))?
                }
            }
        }
        return Ok((scopes, Some(members)));
    }
    let mut q = c
        .prepare_cached(
            "SELECT p.identity_id,p.participant_id,p.kind,p.role,p.membership_epoch,
                p.removal_reason,i.id IS NOT NULL AND v.id IS NOT NULL
         FROM participants p
         LEFT JOIN identities i ON i.id=p.identity_id AND i.tenant_id=p.tenant_id AND i.revoked=0
         LEFT JOIN conversations v ON v.id=p.conversation_id AND v.tenant_id=p.tenant_id
         WHERE p.conversation_id=?1 AND p.active=1 ORDER BY p.participant_id LIMIT 1023",
        )
        .map_err(|_| Error::storage())?;
    let mut rows = q.query([cid]).map_err(|_| Error::storage())?;
    let storage = |_: rusqlite::Error| Error::storage();
    while let Some(row) = rows.next().map_err(storage)? {
        if scopes.len() >= 1024 {
            return Err(Error::new(
                "capacity-exceeded",
                "Authority member scope capacity exceeded",
            ));
        }
        let identity_id: String = row.get(0).map_err(storage)?;
        scopes.push(AuthorityScope::identity(&identity_id, AuthorityMode::Read)?);
        if !actor.permits_recipient(&identity_id) || !row.get::<_, bool>(6).map_err(storage)? {
            continue;
        }
        let kind = row.get::<_, String>(2).map_err(storage)?;
        visit(SnapshotItem::Participant(
            connect_protocol::membership::MemberView {
                identity_id,
                conversation_id: cid.to_owned(),
                participant_id: row.get(1).map_err(storage)?,
                kind: serde_json::from_value(serde_json::Value::String(kind))
                    .map_err(|_| Error::storage())?,
                role: row.get(3).map_err(storage)?,
                membership_epoch: row.get(4).map_err(storage)?,
                active: true,
                removal_reason: row.get(5).map_err(storage)?,
            },
        ))?;
    }
    Ok((scopes, None))
}

fn read_topology(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    mut visit: impl FnMut(SnapshotItem) -> Result<()>,
) -> Result<()> {
    if actor.permits("session_get") {
        let owner = audience::session_runtime(c)?;
        for projection in owner.memberships.snapshot_sessions(cid)? {
            if audience::visible(
                c,
                actor,
                cid,
                connect_protocol::membership::ContentKind::Session,
                &projection.session.id,
            )? {
                visit(SnapshotItem::Session(projection.session.clone()))?;
            }
        }
    }
    // Record discovery is independent of session_get. record_get authorizes
    // this bounded metadata hint, never other topology or private sources.
    if actor.permits("record_get") {
        let mut sessions = history::records(c, cid)?;
        sessions.extend(crate::records::objects::sessions(c, cid)?);
        sessions.sort_unstable();
        sessions.dedup();
        for sid in sessions {
            if let Some(value) = crate::records::read::availability(c, actor, cid, &sid)? {
                visit(SnapshotItem::Record(value))?;
            }
        }
    }
    for value in crate::transitions::provider_sessions::views_for_conversation(c, actor, cid)? {
        visit(SnapshotItem::ProviderCall(value))?;
    }
    Ok(())
}

pub(super) fn scope_items(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    query: &SnapshotQuery,
    store: &Store,
) -> Result<Vec<SnapshotItem>> {
    let epoch = authorize(c, actor, cid, "conversation.get")?;
    let size = limit(store, query.limit)?;
    if let Some(token) = &query.page {
        Ok(page(c, actor, cid, epoch, token, size, store)?.items)
    } else {
        Ok(capture(c, actor, cid)?.1)
    }
}

#[cfg(test)]
thread_local! {
    static CAPTURES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
#[cfg(test)]
pub(super) fn capture_count() -> usize {
    CAPTURES.with(std::cell::Cell::get)
}

// Diagnostic metadata only: copy numbers, then serialize after the caller's guard drops.
#[cfg(feature = "memory-diagnostics")]
pub(super) fn memory_numbers(
    cache: &std::collections::BTreeMap<String, Cached>,
) -> (usize, usize, usize) {
    (
        cache.len(),
        cache
            .values()
            .fold(0usize, |n, e| n.saturating_add(e.bytes)),
        cache
            .values()
            .filter(|e| e.expires_at <= crate::now())
            .count(),
    )
}
#[cfg(feature = "memory-diagnostics")]
pub(super) fn memory_value((entries, bytes, expired): (usize, usize, usize)) -> serde_json::Value {
    serde_json::json!({"entries":entries,"charged_serialized_bytes":bytes,"expired_entries_observed":expired,
        "maximum_entries":MAX_SNAPSHOTS,"maximum_charged_bytes":MAX_CACHE_BYTES,
        "maximum_one_snapshot_bytes":MAX_SNAPSHOT_BYTES,"heap_capacity_bytes":null,"mutates_cache":false})
}

#[cfg(all(test, feature = "memory-diagnostics"))]
mod memory_diagnostic_tests {
    use super::*;
    #[test]
    fn memory_diagnostic_preserves_expired_snapshot_bytes_and_original_counters() {
        let mut cache = std::collections::BTreeMap::new();
        cache.insert(
            "original".into(),
            Cached {
                sequence: 17,
                identity: "owner".into(),
                credential: "credential".into(),
                ceiling: "ceiling".into(),
                conversation: "conversation".into(),
                epoch: 1,
                expires_at: crate::now() - 1,
                revision: 2,
                cursor: "cursor".into(),
                items: vec![],
                projected: vec![],
                bytes: 123,
            },
        );
        for _ in 0..3 {
            let value = memory_value(memory_numbers(&cache));
            assert_eq!(value["entries"], 1);
            assert_eq!(value["charged_serialized_bytes"], 123);
            assert_eq!(value["expired_entries_observed"], 1);
            assert!(value["heap_capacity_bytes"].is_null());
        }
        assert_eq!(cache.len(), 1);
        let original = &cache["original"];
        assert_eq!(
            (original.sequence, original.bytes, original.revision),
            (17, 123, 2)
        );
        assert!(original.expires_at < crate::now());
    }
}
