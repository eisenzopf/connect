//! A participant ID binds one room and one identity for its lifetime. Load the
//! bootstrap appearances once, then advance the same entries on grant replay.
//! A revoked identity never becomes visible through an older room appearance.
use super::*;

#[derive(Clone, Serialize)]
pub(crate) struct RoomInfo {
    pub(crate) tenant: String,
    pub(crate) key: i64,
    pub(crate) policy: String,
    pub(crate) revision: u64,
    pub(crate) closed: bool,
    pub(crate) created: i64,
    pub(crate) creator: Option<String>,
    pub(crate) idle: Option<u64>,
    pub(crate) metadata: Option<String>,
    pub(crate) closed_at: Option<i64>,
    pub(crate) reason_code: Option<u64>,
    pub(crate) reason: Option<String>,
    pub(crate) journal: bool,
}

fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<RoomInfo> {
    Ok(RoomInfo {
        tenant: row.get(0)?,
        key: row.get(1)?,
        policy: row.get(2)?,
        revision: row.get(3)?,
        closed: row.get(4)?,
        created: row.get(5)?,
        creator: row.get(6)?,
        idle: row.get(7)?,
        metadata: row.get(8)?,
        closed_at: row.get(9)?,
        reason_code: row.get(10)?,
        reason: row.get(11)?,
        journal: false,
    })
}

pub(super) fn bootstrap(c: &Connection, state: &mut State) -> Result<()> {
    state.address_high = c
        .query_row(
            "SELECT COALESCE((SELECT seq FROM main.sqlite_sequence WHERE name='conversations'),0)",
            [],
            |r| r.get(0),
        )
        .map_err(storage)?;
    let mut rooms = c.prepare("SELECT tenant_id,conversation_k,policy,revision,closed,opened_at,creator_identity,idle_close_secs,metadata_json,closed_at,reason_code,reason,id FROM main.conversations").map_err(storage)?;
    let mut rows = rooms.query([]).map_err(storage)?;
    while let Some(row) = rows.next().map_err(storage)? {
        state.bind_room(
            &row.get::<_, String>(12).map_err(storage)?,
            read(row).map_err(storage)?,
        )?;
    }
    // New mounted openings are immutable journal originals. Preserve the
    // earlier name-to-room binding for replays across writer activation.
    let mut prior = c.prepare("SELECT tenant_id,owner_id,operation_id,conversation_id FROM main.operations WHERE command_type='create'").map_err(storage)?;
    let mut rows = prior.query([]).map_err(storage)?;
    while let Some(row) = rows.next().map_err(storage)? {
        let name: (String, String, String) = (
            row.get(0).map_err(storage)?,
            row.get(1).map_err(storage)?,
            row.get(2).map_err(storage)?,
        );
        let cid: Option<String> = row.get(3).map_err(storage)?;
        if cid.as_ref().is_some_and(|id| {
            state
                .rooms
                .get(id)
                .and_then(|room| room.parent.as_ref())
                .is_none_or(|v| v.tenant != name.0)
        }) || state.adopted_openings.insert(name, cid).is_some()
        {
            return Err(Error::storage());
        }
    }
    let mut members = c.prepare("SELECT conversation_id,identity_id,participant_id,kind,role,membership_epoch,active,removal_reason,joined_at,removed_at,tenant_id FROM main.participants").map_err(storage)?;
    let mut rows = members.query([]).map_err(storage)?;
    while let Some(row) = rows.next().map_err(storage)? {
        let member = MemberView {
            conversation_id: row.get(0).map_err(storage)?,
            identity_id: row.get(1).map_err(storage)?,
            participant_id: row.get(2).map_err(storage)?,
            kind: serde_json::from_value(serde_json::Value::String(row.get(3).map_err(storage)?))
                .map_err(storage)?,
            role: row.get(4).map_err(storage)?,
            membership_epoch: row.get(5).map_err(storage)?,
            active: row.get(6).map_err(storage)?,
            removal_reason: row.get(7).map_err(storage)?,
        };
        state.bind_participant(&member)?;
        let room = state
            .rooms
            .get_mut(&member.conversation_id)
            .ok_or_else(Error::storage)?;
        if room.parent.as_ref().ok_or_else(Error::storage)?.tenant
            != row.get::<_, String>(10).map_err(storage)?
            || member.membership_epoch == 0
        {
            return Err(Error::storage());
        }
        room.members.insert(
            member.identity_id.clone(),
            Appearance {
                member,
                joined: row.get(8).map_err(storage)?,
                removed: row.get(9).map_err(storage)?,
            },
        );
    }
    Ok(())
}

pub(crate) fn room(c: &Connection, cid: &str) -> Result<RoomInfo> {
    let Some(index) = index(c) else {
        return c.query_row("SELECT tenant_id,conversation_k,policy,revision,closed,opened_at,creator_identity,idle_close_secs,metadata_json,closed_at,reason_code,reason FROM conversations WHERE id=?1", [cid], read).optional().map_err(storage)?.ok_or_else(Error::forbidden);
    };
    let state = index.0.read().map_err(storage)?;
    let row = state.rooms.get(cid).ok_or_else(Error::forbidden)?;
    let mut result = row.parent.clone().ok_or_else(Error::storage)?;
    result.revision = result
        .revision
        .checked_add(row.advances)
        .filter(|r| *r <= 9_007_199_254_740_991)
        .ok_or_else(Error::storage)?;
    Ok(result)
}

pub(crate) fn appearance(c: &Connection, id: &str) -> Result<Option<(String, String)>> {
    if let Some(index) = index(c) {
        let state = index.0.read().map_err(storage)?;
        return Ok(state.participants.get(id).cloned());
    }
    c.query_row(
        "SELECT conversation_id,identity_id FROM participants WHERE participant_id=?1",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .optional()
    .map_err(storage)
}
pub(crate) fn participant(c: &Connection, cid: &str, id: &str) -> Result<MemberView> {
    let who = if let Some(index) = index(c) {
        let state = index.0.read().map_err(storage)?;
        state
            .participants
            .get(id)
            .filter(|(room, _)| room == cid)
            .map(|(_, who)| who.clone())
            .ok_or_else(Error::forbidden)?
    } else {
        c.query_row(
            "SELECT identity_id FROM participants WHERE participant_id=?1 AND conversation_id=?2",
            params![id, cid],
            |r| r.get(0),
        )
        .optional()
        .map_err(storage)?
        .ok_or_else(Error::forbidden)?
    };
    let member = audience::member(c, &who, cid, true)?;
    if member.participant_id != id {
        return Err(Error::forbidden());
    }
    Ok(member)
}

pub(crate) fn current_epoch(c: &Connection, id: &str, who: &str, epoch: u64) -> Result<bool> {
    let Some(index) = index(c) else {
        return c.query_row("SELECT EXISTS(SELECT 1 FROM connect_current_participants_v161 WHERE participant_id=?1 AND membership_epoch=?2 AND identity_id=?3 AND active=1)",params![id,epoch,who],|r|r.get(0)).map_err(storage);
    };
    let cid = {
        let state = index.0.read().map_err(storage)?;
        let Some((room, owner)) = state.participants.get(id) else {
            return Ok(false);
        };
        if owner != who {
            return Ok(false);
        }
        room.clone()
    };
    match participant(c, &cid, id) {
        Ok(m) => Ok(m.membership_epoch == epoch),
        Err(e) if e.code == "forbidden" => Ok(false),
        Err(e) => Err(e),
    }
}

// Scope construction must include even an active appearance whose identity
// was revoked immediately before admission. Visibility is checked separately.
pub(crate) fn roster(c: &Connection, cid: &str, limit: usize) -> Result<Vec<MemberView>> {
    #[cfg(test)]
    crate::events::snapshot_test_probe::source_read(|reads| reads.rosters += 1);
    let index = index(c).ok_or_else(Error::storage)?;
    let state = index.0.read().map_err(storage)?;
    let room = state.rooms.get(cid).ok_or_else(Error::forbidden)?;
    let mut members = room
        .members
        .values()
        .filter(|a| a.member.active)
        .take(limit.saturating_add(1))
        .map(|a| a.member.clone())
        .collect::<Vec<_>>();
    if members.len() > limit {
        return Err(Error::new(
            "capacity-exceeded",
            "Authority member scope capacity exceeded",
        ));
    }
    members.sort_unstable_by(|a, b| a.participant_id.cmp(&b.participant_id));
    Ok(members)
}

pub(crate) fn address_key(index: &Index, cid: &str) -> Result<Option<i64>> {
    Ok(index
        .0
        .read()
        .map_err(storage)?
        .rooms
        .get(cid)
        .and_then(|r| r.parent.as_ref())
        .map(|p| p.key))
}
pub(crate) fn address_id(index: &Index, key: i64) -> Result<Option<String>> {
    Ok(index
        .0
        .read()
        .map_err(storage)?
        .by_address
        .get(&key)
        .cloned())
}
pub(crate) fn address_high(index: &Index) -> Result<i64> {
    Ok(index
        .0
        .read()
        .map_err(storage)?
        .by_address
        .last_key_value()
        .map_or(0, |(key, _)| *key))
}

/// Scope the walk to this identity's appearances. Copy at most one page
/// before dropping the read lock. The caller then applies live close state
/// and rechecks the selected conversations under the admission fences.
pub(crate) fn room_page(
    index: &Index,
    who: &str,
    tenant: &str,
    query: &connect_protocol::conversations::ListQuery,
    after: i64,
    high: i64,
) -> Result<Vec<(i64, String, bool)>> {
    let state = index.0.read().map_err(storage)?;
    let Some(keys) = state.by_member.get(who) else {
        return Ok(Vec::new());
    };
    let mut page = Vec::new();
    let since = query
        .filter
        .since
        .map(|v| v.timestamp() + i64::from(v.timestamp_subsec_nanos() > 0));
    let until = query.filter.until.map(|v| v.timestamp());
    for &key in keys.range((
        std::ops::Bound::Excluded(after),
        std::ops::Bound::Included(high),
    )) {
        let cid = state.by_address.get(&key).ok_or_else(Error::storage)?;
        let room = state.rooms.get(cid).ok_or_else(Error::storage)?;
        let info = room.parent.as_ref().ok_or_else(Error::storage)?;
        let active = |id: &str| room.members.get(id).is_some_and(|a| a.member.active);
        if info.tenant != tenant
            || !active(who)
            || since.is_some_and(|at| info.created < at)
            || until.is_some_and(|at| info.created > at)
            || query
                .filter
                .identity_id
                .as_ref()
                .is_some_and(|id| !active(id))
            || query.filter.participant_id.as_ref().is_some_and(|pid| {
                !state
                    .participants
                    .get(pid)
                    .is_some_and(|(bound, id)| bound == cid && active(id))
            })
        {
            continue;
        }
        page.push((key, cid.clone(), info.closed));
        if page.len() == 64 {
            break;
        }
    }
    Ok(page)
}
pub(crate) fn idle_page(index: &Index, after: i64) -> Result<Vec<(i64, String, i64)>> {
    let state = index.0.read().map_err(storage)?;
    let mut page = Vec::new();
    for (&key, cid) in state
        .by_address
        .range((std::ops::Bound::Excluded(after), std::ops::Bound::Unbounded))
    {
        let room = state
            .rooms
            .get(cid)
            .and_then(|r| r.parent.as_ref())
            .ok_or_else(Error::storage)?;
        if room.policy == "ephemeral" && !room.closed {
            let delta = i64::try_from(room.idle.ok_or_else(Error::storage)?).map_err(storage)?;
            page.push((
                key,
                cid.clone(),
                room.created.checked_add(delta).ok_or_else(Error::storage)?,
            ));
            if page.len() == 256 {
                break;
            }
        }
    }
    Ok(page)
}

impl Index {
    /// A shared message may supplement one listener's original delivery.
    /// Return only current appearances, and release the grant lock before
    /// the caller takes the message index. Pre-installation message IDs are
    /// disjoint and their shares belong to the ordinary history renderer.
    pub(crate) fn message_grants(
        &self,
        cid: &str,
        listeners: &[MemberView],
    ) -> Result<HashMap<String, std::collections::HashSet<(String, u64)>>> {
        let mut grants = HashMap::<String, std::collections::HashSet<_>>::new();
        if listeners.is_empty() {
            return Ok(grants);
        }
        let state = self.0.read().map_err(storage)?;
        let room = state.rooms.get(cid).ok_or_else(Error::forbidden)?;
        if room.grants.is_empty() {
            return Ok(grants);
        }
        let active: std::collections::HashSet<_> = listeners
            .iter()
            .filter(|m| {
                m.active
                    && m.conversation_id == cid
                    && room.members.get(&m.identity_id).is_some_and(|a| {
                        a.member.active
                            && a.member.participant_id == m.participant_id
                            && a.member.membership_epoch == m.membership_epoch
                    })
            })
            .map(|m| (m.participant_id.as_str(), m.membership_epoch))
            .collect();
        for (kind, id, pid, epoch) in room.grants.keys() {
            if kind == ContentKind::Message.as_str() && active.contains(&(pid.as_str(), *epoch)) {
                grants
                    .entry(id.clone())
                    .or_default()
                    .insert((pid.clone(), *epoch));
            }
        }
        Ok(grants)
    }
}

/// History shares are attached to a participant appearance, not merely an
/// identity. Re-admission must not extend a grant to a later appearance.
pub(crate) fn session_history(
    c: &Connection,
    index: &Index,
    cid: &str,
    tenant: &str,
    limit: u64,
) -> Result<HashMap<String, Vec<String>>> {
    let state = index.0.read().map_err(storage)?;
    let room = state.rooms.get(cid).ok_or_else(Error::forbidden)?;
    if room.parent.as_ref().is_none_or(|r| r.tenant != tenant) {
        return Err(Error::forbidden());
    }
    let mut recipients = HashMap::<String, std::collections::BTreeSet<String>>::new();
    let inherited = room.inherited.iter().filter_map(|(key, names)| {
        names
            .iter()
            .any(|name| room.shares.get(name).is_none_or(|s| s.revoked.is_none()))
            .then_some(key)
    });
    for (kind, id, pid, epoch) in room.grants.keys().chain(inherited) {
        if kind != "session" {
            continue;
        }
        let Some((_, who)) = state
            .participants
            .get(pid)
            .filter(|(bound, _)| bound == cid)
        else {
            continue;
        };
        let Some(a) = room.members.get(who) else {
            continue;
        };
        if !a.member.active
            || a.member.membership_epoch != *epoch
            || a.member.participant_id != *pid
        {
            continue;
        }
        let identity = crate::identity::directory::lookup(c, who)?;
        if identity.revoked || identity.tenant_id != tenant {
            continue;
        }
        recipients
            .entry(id.clone())
            .or_default()
            .insert(who.clone());
        if recipients.len() as u64 > limit {
            return Err(Error::new(
                "capacity-exceeded",
                "Session history exceeds configured Session limit",
            ));
        }
    }
    Ok(recipients
        .into_iter()
        .map(|(id, who)| (id, who.into_iter().collect()))
        .collect())
}
