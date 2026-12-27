//! Committed device replacements preserve a handoff's original directed roles.
//! A staged or stopped replacement never enters this lineage.
use super::*;

const SETTLED_REPLACEMENTS: &str = "
 FROM native_replacements replacement
 JOIN current_native_operations o ON o.record_id=replacement.operation_record_id
 JOIN native_replacement_lifetimes n ON n.operation_record_id=o.record_id
 JOIN current_native_lifetimes child_life ON child_life.operation_record_id=o.record_id
  AND child_life.runtime_epoch=n.attempt_runtime AND child_life.generation=n.generation
 JOIN current_native_connections child ON child.id=child_life.connection_id
  AND child.id=replacement.candidate_connection_id AND child.replaces=o.connection_id
  AND child.session_id=o.session_id AND child.participant_id=n.participant_id
  AND child.membership_epoch=n.membership_epoch AND child.endpoint_id=n.endpoint_id
 JOIN current_native_connections parent ON parent.id=child.replaces AND parent.session_id=child.session_id
  AND parent.participant_id=child.participant_id AND parent.membership_epoch=child.membership_epoch
  AND parent.identity_id=child.identity_id
 JOIN current_native_lifetimes parent_life ON parent_life.connection_id=parent.id
  AND parent_life.runtime_epoch=n.attempt_runtime AND parent_life.generation+1=n.generation
  AND parent_life.retired=1
 JOIN current_native_offers child_offer ON child_offer.connection_id=child.id
  AND child_offer.runtime_connection_id=replacement.candidate_runtime_id
 JOIN current_native_offers parent_offer ON parent_offer.connection_id=parent.id
  AND parent_offer.runtime_connection_id=json_extract(replacement.plan_json,'$.expected_preparation.source')
 JOIN devices d ON d.id=n.device_id AND d.identity_id=child.identity_id
 JOIN peer_signing_keys k ON k.key_id=n.key_id AND k.device_id=n.device_id
 JOIN current_native_effects e ON e.id=n.effect_id AND e.operation_record_id=o.record_id
  AND e.provider='native-replacement-commit' AND e.state='confirmed'
 WHERE replacement.runtime_epoch=?1 AND n.attempt_runtime=?1
   AND o.command_type='connection.replace' AND o.state='completed'
   AND replacement.original_digest=o.digest AND replacement.generation=n.generation
   AND json_extract(replacement.plan_json,'$.source_generation')=parent_life.generation";

pub(super) fn predecessors(
    store: &Store,
    c: &Connection,
    origin: &NativeMediaOrigin,
) -> Result<Vec<String>> {
    if let Some(slot) = held_slot(origin) {
        return Ok(slot.to_vec());
    }
    if journal_connection(c, origin.connection_id())? {
        return Ok(vec![origin.connection_id().into()]);
    }
    // Only committed replacements are read, so the owner keeps each answer
    // until a row it read changes.
    let sql = format!(
        "SELECT /*completed replacements only*/ parent.id, parent_life.generation {SETTLED_REPLACEMENTS}
         AND child.id=?2 AND n.generation=?3"
    );
    let mut connections = vec![origin.connection_id().to_owned()];
    let mut generation = origin.generation();
    while generation > 1 {
        let previous = crate::authority_facts::row(
            c,
            &sql,
            params![store.runtime_epoch(), connections.last(), generation],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, u64>(1)?)),
        )?;
        let Some((previous, previous_generation)) = previous else {
            break;
        };
        connections.push(previous);
        generation = previous_generation;
    }
    Ok(connections)
}

pub(super) fn latest_slot(
    store: &Store,
    c: &Connection,
    session: &str,
    mut slot: serde_json::Value,
) -> Result<serde_json::Value> {
    let id = slot["connection_id"].as_str().ok_or_else(Error::storage)?;
    if let Some(now) = held_occupant(c, session, id)? {
        let now = now.origin();
        if now.connection_id() == id {
            return Ok(slot);
        }
        if slot["participant_id"] != now.participant_id()
            || slot["membership_epoch"] != now.membership_epoch()
            || slot["generation"]
                .as_u64()
                .is_none_or(|before| before >= now.generation())
        {
            return Err(Error::forbidden());
        }
        return Ok(returns::describe(now));
    }
    if journal_connection(c, id)? {
        return Ok(slot);
    }
    let sql = format!(
        "SELECT /*completed replacements only*/ child.id, child_offer.runtime_connection_id, n.generation, n.credential_id,
                n.key_id, k.algorithm, k.public_key, n.device_id, d.kind, d.platform,
                n.endpoint_id, n.source_expires_at
         {SETTLED_REPLACEMENTS}
         AND parent.id=?2 AND parent_offer.runtime_connection_id=?3 AND parent_life.generation=?4
         LIMIT 2"
    );
    type Next = (
        String,
        String,
        u64,
        String,
        String,
        String,
        Vec<u8>,
        String,
        String,
        String,
        String,
        i64,
    );
    loop {
        let found: Vec<Next> = crate::authority_facts::all(
            c,
            &sql,
            params![
                store.runtime_epoch(),
                slot["connection_id"].as_str().ok_or_else(Error::storage)?,
                slot["runtime_connection_id"]
                    .as_str()
                    .ok_or_else(Error::storage)?,
                slot["generation"].as_u64().ok_or_else(Error::storage)?,
            ],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                    r.get(7)?,
                    r.get(8)?,
                    r.get(9)?,
                    r.get(10)?,
                    r.get(11)?,
                ))
            },
        )?;
        let next = match found.as_slice() {
            [] => return Ok(slot),
            [next] => next.clone(),
            _ => return Err(Error::forbidden()),
        };
        slot = serde_json::json!({
            "connection_id": next.0,
            "runtime_connection_id": next.1,
            "participant_id": slot["participant_id"],
            "membership_epoch": slot["membership_epoch"],
            "generation": next.2,
            "credential_id": next.3,
            "key_id": next.4,
            "key_algorithm": next.5,
            "public_key_sha256": hex::encode(Sha256::digest(&next.6)),
            "device_id": next.7,
            "device_kind": next.8,
            "device_platform": next.9,
            "endpoint_id": next.10,
            "physical_expires_at": next.11,
        });
    }
}

// Published replacements are resolved by the Session owner above. The sealed
// SQL namespace cannot contain a parent or child born after the mount.
pub(super) fn journal_connection(c: &Connection, id: &str) -> Result<bool> {
    Ok(crate::operations::application::history::installed(c)?
        .is_some_and(|names| !names.prior_connection(id)))
}
