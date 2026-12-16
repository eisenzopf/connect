//! A participant ID binds one room and one identity for its lifetime. Load the
//! bootstrap appearances once, then advance the same entries on grant replay.
//! A revoked identity never becomes visible through an older room appearance.
use super::*;

#[derive(Clone)]
pub(crate) struct RoomInfo {
    pub(crate) tenant: String,
    pub(crate) key: i64,
    pub(crate) policy: String,
    pub(crate) revision: u64,
    pub(crate) closed: bool,
    pub(crate) created: i64,
}

fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<RoomInfo> {
    Ok(RoomInfo {
        tenant: row.get(0)?,
        key: row.get(1)?,
        policy: row.get(2)?,
        revision: row.get(3)?,
        closed: row.get(4)?,
        created: row.get(5)?,
    })
}

pub(super) fn bootstrap(c: &Connection, state: &mut State) -> Result<()> {
    let mut rooms = c.prepare("SELECT tenant_id,conversation_k,policy,revision,closed,opened_at,id FROM main.conversations").map_err(storage)?;
    let mut rows = rooms.query([]).map_err(storage)?;
    while let Some(row) = rows.next().map_err(storage)? {
        let value = read(row).map_err(storage)?;
        if value.key <= 0
            || state
                .rooms
                .entry(row.get(6).map_err(storage)?)
                .or_default()
                .parent
                .replace(value)
                .is_some()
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
        return c.query_row("SELECT tenant_id,conversation_k,policy,revision,closed,opened_at FROM conversations WHERE id=?1", [cid], read).optional().map_err(storage)?.ok_or_else(Error::forbidden);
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
