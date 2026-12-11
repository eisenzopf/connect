use super::*;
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
pub(super) fn create(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    epoch: u64,
    size: usize,
    store: &Store,
) -> Result<SnapshotPage> {
    create_captured(c, actor, cid, epoch, size, store, capture(c, actor, cid)?)
}
/// Freeze a projection captured and source-validated under the caller's current
/// SQL transaction and authority readers. The paging cache retains frozen data,
/// never the current transaction's authorization.
pub(super) fn create_captured(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    epoch: u64,
    size: usize,
    store: &Store,
    captured: Captured,
) -> Result<SnapshotPage> {
    let (revision, items, bytes, watermark) = captured;
    let id = format!("snap_{}", uuid::Uuid::new_v4());
    let sequence = store
        .events
        .snapshot_sequence
        .fetch_update(
            std::sync::atomic::Ordering::Relaxed,
            std::sync::atomic::Ordering::Relaxed,
            |value| value.checked_add(1),
        )
        .map_err(|_| Error::new("capacity-exceeded", "Snapshot sequence exhausted"))?;
    let cached = Cached {
        sequence,
        identity: actor.identity_id.clone(),
        credential: actor.credential_id.clone(),
        ceiling: scope(actor)?,
        conversation: cid.into(),
        epoch,
        expires_at: actor
            .expires_at
            .min(crate::now() + i64::from(SNAPSHOT_LEASE_SECONDS)),
        revision,
        cursor: position(c, actor, cid, epoch, watermark)?,
        items,
        bytes,
    };
    // This invocation owns the frozen entry. Its first page must not depend
    // on a later cache lookup: another lawful capture may already evict it.
    // Every item was admitted by `capture` in this same transaction, so a second
    // visibility walk would read the same rows again. Binding checks remain.
    let first = render_page(c, actor, cid, epoch, &id, 0, size, store, &cached, true);
    {
        let mut cache = store
            .events
            .snapshots
            .lock()
            .map_err(|_| Error::storage())?;
        cache.retain(|_, entry| entry.expires_at > crate::now());
        // Two snapshots per stable identity prevent credential churn from pinning
        // all slots. Eviction is explicit resync, never an apparently empty page.
        while cache
            .values()
            .filter(|entry| entry.identity == actor.identity_id)
            .count()
            >= 2
        {
            let key = cache
                .iter()
                .filter(|(_, entry)| entry.identity == actor.identity_id)
                .min_by_key(|(_, entry)| entry.sequence)
                .map(|(key, _)| key.clone())
                .ok_or_else(Error::storage)?;
            cache.remove(&key);
        }
        while cache.len() >= MAX_SNAPSHOTS
            || cache.values().map(|entry| entry.bytes).sum::<usize>() + cached.bytes
                > MAX_CACHE_BYTES
        {
            let key = cache
                .iter()
                .min_by_key(|(_, entry)| entry.sequence)
                .map(|(key, _)| key.clone())
                .ok_or_else(Error::storage)?;
            cache.remove(&key);
        }
        cache.insert(id.clone(), cached);
    }
    #[cfg(test)]
    super::snapshot_test_probe::cache_inserted(&id);
    first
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
    let token: PageToken = cursor::open(c, token)?;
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
    let mut index = start;
    while index < entry.items.len() {
        let item = &entry.items[index];
        if !just_captured && !visible(c, actor, cid, item)? {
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
    while !just_captured
        && index < entry.items.len()
        && !visible(c, actor, cid, &entry.items[index])?
    {
        index += 1;
    }
    if index < entry.items.len() {
        result.has_more = true;
        result.next = Some(cursor::seal(
            c,
            &PageToken {
                purpose: "snapshot-page".into(),
                runtime: store.link_epoch.clone(),
                id: id.to_owned(),
                index,
            },
        )?);
    }
    Ok(result)
}
fn visible(c: &Connection, actor: &Actor, cid: &str, item: &SnapshotItem) -> Result<bool> {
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
            let identity: Option<String> = crate::authority_facts::row(c, "SELECT p.identity_id FROM participants p JOIN identities i ON i.id=p.identity_id AND i.revoked=0 WHERE p.participant_id=?1 AND p.conversation_id=?2 AND p.membership_epoch=?3 AND p.active=1", params![value.participant_id,cid,value.membership_epoch], |r|r.get(0))?;
            actor.permits("session_get")
                && identity.is_some_and(|id| actor.permits_recipient(&id))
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
            let parent:Option<ConnectionState>=c.query_row("SELECT v.id,v.session_id,v.participant_id,v.membership_epoch,v.endpoint_id,e.device_id,v.generation,v.revision,v.state,v.replaces,v.readiness_json,v.observed_runtime_id FROM connections v JOIN endpoints e ON e.id=v.endpoint_id WHERE v.id=?1",[connection],|r|Ok(ConnectionState{connection_id:r.get(0)?,session_id:r.get(1)?,participant_id:r.get(2)?,membership_epoch:r.get(3)?,endpoint_id:r.get(4)?,device_id:r.get(5)?,generation:r.get(6)?,revision:r.get(7)?,state:r.get(8)?,replaces:r.get(9)?,stream_revision:crate::events::stream_revision(r.get(8)?,r.get(10)?,r.get(11)?)?})).optional().map_err(|_|Error::storage())?;
            let Some(parent) = parent else {
                return Ok(false);
            };
            if parent.session_id != value.session_id
                || parent.participant_id != value.participant_id
                || !visible(c, actor, cid, &SnapshotItem::Connection(parent.clone()))?
            {
                return Ok(false);
            }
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
/// The same rows in the same second give the same topology, so it is kept until
/// the next commit. The caller still checks this actor and its authority scopes.
pub(super) fn capture(c: &Connection, actor: &Actor, cid: &str) -> Result<Captured> {
    let key = crate::authority_facts::actor_key(actor)?;
    let second = crate::now().to_string();
    let key = [key.as_str(), cid, second.as_str()];
    let captured = crate::authority_facts::read_state(c, "topology", &key, || {
        capture_rows(c, actor, cid).map(std::sync::Arc::new)
    })?;
    Ok(captured.as_ref().clone())
}
type Captured = (u64, Vec<SnapshotItem>, usize, i64);
fn capture_rows(c: &Connection, actor: &Actor, cid: &str) -> Result<Captured> {
    #[cfg(test)]
    CAPTURES.with(|count| count.set(count.get() + 1));
    let (revision, closed, policy): (u64, bool, String) = c
        .query_row(
            "SELECT revision,closed,policy FROM conversations WHERE id=?1",
            [cid],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .map_err(|_| Error::storage())?;
    let watermark = high_watermark(c)?;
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
    visit_sources(c, actor, cid, |item| {
        let session_id = match &item {
            SnapshotItem::Session(session) => Some(session.id.clone()),
            _ => None,
        };
        push(&mut items, &mut bytes, item)?;
        if let Some(id) = session_id {
            let mut appearances=c.prepare("SELECT sp.participant_id,sp.membership_epoch,sp.role,sp.state FROM session_participants sp JOIN participants p ON p.participant_id=sp.participant_id AND p.membership_epoch=sp.membership_epoch AND p.active=1 JOIN identities i ON i.id=p.identity_id AND i.revoked=0 WHERE sp.session_id=?1 ORDER BY sp.participant_id").map_err(|_|Error::storage())?;
            for appearance in appearances
                .query_map([&id], |r| {
                    Ok(SessionAppearance {
                        session_id: id.clone(),
                        participant_id: r.get(0)?,
                        membership_epoch: r.get(1)?,
                        role: r.get(2)?,
                        state: r.get(3)?,
                    })
                })
                .map_err(|_| Error::storage())?
            {
                let value =
                    SnapshotItem::SessionParticipant(appearance.map_err(|_| Error::storage())?);
                if visible(c, actor, cid, &value)? {
                    push(&mut items, &mut bytes, value)?;
                }
            }

            let mut connections=c.prepare("SELECT v.id,v.participant_id,v.membership_epoch,v.endpoint_id,e.device_id,v.generation,v.revision,v.state,v.replaces,v.readiness_json,v.observed_runtime_id FROM connections v JOIN participants p ON p.participant_id=v.participant_id AND p.membership_epoch=v.membership_epoch AND p.active=1 JOIN endpoints e ON e.id=v.endpoint_id JOIN devices d ON d.id=e.device_id AND d.revoked=0 WHERE v.session_id=?1 AND e.verification_state='verified' ORDER BY v.id").map_err(|_|Error::storage())?;
            for connection in connections
                .query_map([&id], |r| {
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
                })
                .map_err(|_| Error::storage())?
            {
                let parent = connection.map_err(|_| Error::storage())?;
                let value = SnapshotItem::Connection(parent.clone());
                if visible(c, actor, cid, &value)? {
                    push(&mut items, &mut bytes, value)?;
                    for stream in crate::native_stream_projection::snapshot(c, &parent)? {
                        push(&mut items, &mut bytes, SnapshotItem::Stream(stream))?;
                    }
                }
            }
        }
        Ok(())
    })?;
    Ok((revision, items, bytes, watermark))
}
/// Enumerate only the visible source-bearing facts, in snapshot order.
/// Admission consumes their current authority footprint and source-byte budget
/// without rendering a full topology or visiting Connection/Stream children. The actual snapshot
/// uses this same traversal, then renders those children under its transaction.
/// Nothing produced here is an authorization grant. The rows are kept only
/// until the next commit, within the snapshot byte budget.
pub(super) fn visit_sources(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    mut visit: impl FnMut(SnapshotItem) -> Result<()>,
) -> Result<()> {
    let key = crate::authority_facts::actor_key(actor)?;
    let second = crate::now().to_string();
    let key = [key.as_str(), cid, second.as_str()];
    let sources = crate::authority_facts::read_state(c, "topology-sources", &key, || {
        let mut items = vec![];
        let mut bytes = 0;
        read_sources(c, actor, cid, |item| push(&mut items, &mut bytes, item))?;
        Ok(std::sync::Arc::new(items))
    })?;
    sources.iter().cloned().try_for_each(&mut visit)
}
fn read_sources(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    mut visit: impl FnMut(SnapshotItem) -> Result<()>,
) -> Result<()> {
    let mut statement=c.prepare("SELECT identity_id FROM participants WHERE conversation_id=?1 AND active=1 ORDER BY participant_id").map_err(|_|Error::storage())?;
    for row in statement
        .query_map([cid], |r| r.get::<_, String>(0))
        .map_err(|_| Error::storage())?
    {
        let identity = row.map_err(|_| Error::storage())?;
        if actor.permits_recipient(&identity) {
            match audience::member(c, &identity, cid, true) {
                Ok(member) => visit(SnapshotItem::Participant(member))?,
                Err(e) if e.code == "forbidden" => (),
                Err(e) => return Err(e),
            }
        }
    }
    if actor.permits("session_get") {
        let mut statement = c
            .prepare("SELECT id FROM sessions WHERE conversation_id=?1 ORDER BY created_at,id")
            .map_err(|_| Error::storage())?;
        for row in statement
            .query_map([cid], |r| r.get::<_, String>(0))
            .map_err(|_| Error::storage())?
        {
            let id = row.map_err(|_| Error::storage())?;
            if audience::visible(
                c,
                actor,
                cid,
                connect_protocol::membership::ContentKind::Session,
                &id,
            )? {
                let session = crate::session_control::view(c, cid, &id)?;
                visit(SnapshotItem::Session(session))?;
            }
        }
    }
    // Record discovery is independent of session_get. record_get authorizes
    // this bounded metadata hint, never other topology or private sources.
    if actor.permits("record_get") {
        let mut q=c.prepare("SELECT session_id FROM session_record_intents WHERE conversation_id=?1 ORDER BY session_id").map_err(|_|Error::storage())?;
        for sid in q
            .query_map([cid], |r| r.get::<_, String>(0))
            .map_err(|_| Error::storage())?
        {
            if let Some(value) = crate::records::read::availability(
                c,
                actor,
                cid,
                &sid.map_err(|_| Error::storage())?,
            )? {
                visit(SnapshotItem::Record(value))?;
            }
        }
    }
    for value in crate::transitions::provider_sessions::views_for_conversation(c, actor, cid)? {
        visit(SnapshotItem::ProviderCall(value))?;
    }
    if actor.permits("operation.get") {
        let mut statement=c.prepare("SELECT record_id FROM operations WHERE owner_id=?1 AND conversation_id=?2 AND tombstoned=0 ORDER BY created_at,record_id").map_err(|_|Error::storage())?;
        for row in statement
            .query_map(params![actor.identity_id, cid], |r| r.get::<_, String>(0))
            .map_err(|_| Error::storage())?
        {
            let id = row.map_err(|_| Error::storage())?;
            match crate::transitions::snapshot_record(c, actor, &id) {
                Ok(record) => visit(SnapshotItem::Operation(record))?,
                Err(e) if matches!(e.code.as_str(), "forbidden" | "gone") => (),
                Err(e) => return Err(e),
            }
        }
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
