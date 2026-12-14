//! Resolve an ordinary invitation with one bounded set of indexed probes.
//! Ambiguous references are rejected before filtering stale appearances.
use super::*;
use rusqlite::{params_from_iter, ToSql};

pub(super) fn resolve(
    c: &Connection,
    conversation: &str,
    references: &[String],
) -> Result<Vec<Option<MemberView>>> {
    if references.is_empty() {
        return Ok(Vec::new());
    }
    if references.len() > 256 {
        return Err(Error::new("invalid-request", "Too many invitation targets"));
    }
    let inputs = (0..references.len())
        .map(|position| format!("({position},?)"))
        .collect::<Vec<_>>()
        .join(",");
    // The same text can denote both a participant and a different identity.
    // Match both names within this conversation, then resolve one current
    // participant. No global identity, tenant or active-member scan.
    let sql = format!(
        "WITH invite_targets(pos,name) AS (VALUES {inputs})
         SELECT t.pos,p.participant_id,p.identity_id,p.kind,p.role,p.membership_epoch,p.removal_reason
         FROM invite_targets t
         LEFT JOIN participants alias ON alias.conversation_id=:cid AND alias.participant_id=t.name
         LEFT JOIN participants principal ON principal.conversation_id=:cid AND principal.identity_id=t.name
         CROSS JOIN participants p
         JOIN identities i ON i.id=p.identity_id AND i.tenant_id=p.tenant_id
         JOIN conversations v ON v.id=p.conversation_id AND v.tenant_id=p.tenant_id
         WHERE p.conversation_id=:cid
           AND p.identity_id=COALESCE(alias.identity_id,principal.identity_id)
           AND (alias.identity_id IS NULL OR principal.identity_id IS NULL OR alias.identity_id=principal.identity_id)
           AND i.revoked=0 AND p.active=1"
    );
    let mut statement = c.prepare_cached(&sql).map_err(|_| Error::storage())?;
    let args = references
        .iter()
        .map(|reference| reference as &dyn ToSql)
        .chain(std::iter::once(&conversation as &dyn ToSql));
    let mut rows = statement
        .query(params_from_iter(args))
        .map_err(|_| Error::storage())?;
    let mut ordered = vec![None; references.len()];
    while let Some(row) = rows.next().map_err(|_| Error::storage())? {
        let position: usize = row.get(0).map_err(|_| Error::storage())?;
        let kind: String = row.get(3).map_err(|_| Error::storage())?;
        let target = MemberView {
            participant_id: row.get(1).map_err(|_| Error::storage())?,
            identity_id: row.get(2).map_err(|_| Error::storage())?,
            conversation_id: conversation.into(),
            kind: serde_json::from_value(kind.into()).map_err(|_| Error::storage())?,
            role: row.get(4).map_err(|_| Error::storage())?,
            membership_epoch: row.get(5).map_err(|_| Error::storage())?,
            active: true,
            removal_reason: row.get(6).map_err(|_| Error::storage())?,
        };
        let slot = ordered.get_mut(position).ok_or_else(Error::storage)?;
        if slot.replace(target).is_some() {
            return Err(Error::forbidden());
        }
    }
    Ok(ordered)
}
