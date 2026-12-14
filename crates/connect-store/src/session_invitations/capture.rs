//! One writer savepoint owns the original invitation, its audience and presence.
//! Bind only resolved members. The receipt still retains the caller's references.
use super::*;
use rusqlite::{params_from_iter, ToSql};

// Even the widest statement uses fewer than 999 SQLite parameters.
const BATCH: usize = 256;

fn rows(tuple: &str, size: usize) -> String {
    std::iter::repeat_n(tuple, size)
        .collect::<Vec<_>>()
        .join(",")
}

fn epochs(members: &[MemberView]) -> impl Iterator<Item = &dyn ToSql> {
    members
        .iter()
        .flat_map(|m| [&m.participant_id as &dyn ToSql, &m.membership_epoch])
}

fn require_all(count: rusqlite::Result<usize>, expected: usize) -> Result<()> {
    if count.ok() == Some(expected) {
        Ok(())
    } else {
        Err(Error::storage())
    }
}

pub(crate) fn insert_presence(
    c: &Connection,
    r: &Request,
    members: &[MemberView],
    state: &str,
    existing_session: bool,
) -> Result<()> {
    for batch in members.chunks(BATCH) {
        let pairs = rows("(?,?)", batch.len());
        let statement = format!(
            "INSERT INTO session_participants(session_id,conversation_id,tenant_id,participant_id,membership_epoch,role,state)
             SELECT ?1,p.conversation_id,p.tenant_id,p.participant_id,p.membership_epoch,'participant',?2
             FROM (VALUES {pairs}) proposed JOIN participants p
               ON p.participant_id=proposed.column1 AND p.membership_epoch=proposed.column2
             WHERE p.active=1
             ON CONFLICT(session_id,participant_id,membership_epoch) DO UPDATE SET state=excluded.state,role=excluded.role"
        );
        let args = [&r.session_id as &dyn ToSql, &state];
        require_all(
            c.execute(
                &statement,
                params_from_iter(args.into_iter().chain(epochs(batch))),
            ),
            batch.len(),
        )?;

        let audience = rows("('session',?1,?2,?,?)", batch.len());
        let args = [&r.session_id as &dyn ToSql, &r.conversation_id];
        c.execute(
            &format!("INSERT OR IGNORE INTO resource_audiences VALUES {audience}"),
            params_from_iter(args.into_iter().chain(epochs(batch))),
        )
        .map_err(|_| Error::storage())?;

        // An entirely new Session cannot have prior capabilities (presence FK).
        if !existing_session {
            continue;
        }
        let args = [&r.session_id as &dyn ToSql];
        c.execute(
            &format!(
                "DELETE FROM session_presence_capabilities WHERE session_id=?1
              AND (participant_id,membership_epoch) IN (VALUES {pairs})"
            ),
            params_from_iter(args.into_iter().chain(epochs(batch))),
        )
        .map_err(|_| Error::storage())?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn freeze(
    c: &Connection,
    store: &Store,
    actor: &Actor,
    r: &Request,
    from: &MemberView,
    targets: &[MemberView],
    medium: &str,
    intent: &str,
    capabilities: &Value,
) -> Result<(String, i64)> {
    let created_at = crate::now();
    let source = format!("sinv_{}", uuid::Uuid::new_v4().simple());
    require_all(c.execute(
        "INSERT INTO session_invitation_sources(id,tenant_id,owner_id,operation_id,conversation_id,
         session_id,from_participant_id,from_epoch,medium,intent,capabilities_json,created_at)
         SELECT ?1,tenant_id,?2,?3,id,?5,?6,?7,?8,?9,?10,?11 FROM conversations WHERE id=?4",
        params![source,actor.identity_id,r.operation_id,r.conversation_id,r.session_id,
            from.participant_id,from.membership_epoch,medium,intent,
            crate::provisioning::canonical_json(capabilities)?,created_at]), 1)?;
    for batch in targets.chunks(BATCH) {
        let values = rows("(?1,?2,?,?,?)", batch.len());
        let statement = format!(
            "INSERT INTO session_invitation_targets(
            source_id,session_id,participant_id,identity_id,membership_epoch) VALUES {values}"
        );
        let args = [&source as &dyn ToSql, &r.session_id];
        let members = batch.iter().flat_map(|m| {
            [
                &m.participant_id as &dyn ToSql,
                &m.identity_id,
                &m.membership_epoch,
            ]
        });
        require_all(
            c.execute(
                &statement,
                params_from_iter(args.into_iter().chain(members)),
            ),
            batch.len(),
        )?;
    }
    crate::session_gateways::freeze(c, store, &source, r, targets)?;
    Ok((source, created_at))
}
