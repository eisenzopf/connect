//! A Session writer takes over the last standalone generation of each
//! resource. Later generations live in the signed movement receipts. Only
//! an unresolved standalone worker can still change a historical decision.
use super::*;
use std::collections::HashMap;

const MAX: u64 = 9_007_199_254_740_991;
type Key = (String, String, String);

/// The latest holder of one resource. `released` marks a claim that was given
/// back while its operation stays `unknown`.
struct Claim {
    record: String,
    generation: u64,
    state: String,
    released: bool,
}

struct Floor {
    generation: u64,
    unresolved: Option<String>,
}

pub(crate) struct InitialFences(HashMap<Key, Floor>);

fn released(state: &str) -> bool {
    matches!(state, "completed" | "failed" | "cancelled")
}

impl InitialFences {
    /// The caller holds session_activation. No standalone generation can
    /// cross this point, even through another Store handle on the same file.
    pub(crate) fn load(c: &Connection, receipts: u64) -> Result<Self> {
        let mut query = c
            .prepare(
                "SELECT r.tenant_id,r.resource_kind,r.resource_id,r.fencing_generation,
                        r.operation_record_id,o.state
                 FROM main.operation_resources r LEFT JOIN main.operations o
                   ON o.tenant_id=r.tenant_id AND o.record_id=r.operation_record_id",
            )
            .map_err(|_| Error::storage())?;
        let rows = query
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, u64>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?,
                ))
            })
            .map_err(|_| Error::storage())?;
        let mut floors = HashMap::new();
        for row in rows {
            // One Session, two physical connections and an optional room.
            if floors.len() as u64 >= receipts.saturating_mul(4) {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Movement reservation limit exceeded",
                ));
            }
            let (tenant, kind, key, generation, record, state) =
                row.map_err(|_| Error::storage())?;
            if !(1..=MAX).contains(&generation)
                || !matches!(kind.as_str(), "session" | "connection" | "conversation")
            {
                return Err(Error::storage());
            }
            let floor = Floor {
                generation,
                unresolved: (!released(&state)).then_some(record),
            };
            if floors.insert((tenant, kind, key), floor).is_some() {
                return Err(Error::storage());
            }
        }
        Ok(Self(floors))
    }

    fn next(
        &self,
        c: &Connection,
        key: &Key,
        current: Option<Claim>,
        returning: Option<&str>,
    ) -> Result<u64> {
        let Some(floor) = self.0.get(key) else {
            return advance(current, returning);
        };
        if let Some(claim) = &current {
            if claim.generation > floor.generation {
                return advance(current, returning);
            }
            if claim.generation == floor.generation {
                return Err(Error::storage());
            }
        }
        let Some(record) = floor.unresolved.as_deref() else {
            return increment(floor.generation);
        };
        if returning != Some(record) {
            let state: String = crate::authority_facts::one(
                c,
                "SELECT COALESCE(connect_topology_state_v1(record_id),state)
                 FROM main.operations WHERE tenant_id=?1 AND record_id=?2",
                params![key.0, record],
                |r| r.get(0),
            )?;
            if !released(&state) {
                return Err(conflict());
            }
        }
        increment(floor.generation)
    }
}

fn increment(generation: u64) -> Result<u64> {
    if generation >= MAX {
        return Err(conflict());
    }
    Ok(generation + 1)
}

fn advance(previous: Option<Claim>, returning: Option<&str>) -> Result<u64> {
    let Some(claim) = previous else {
        return Ok(1);
    };
    if !claim.released && !released(&claim.state) && returning != Some(claim.record.as_str()) {
        return Err(conflict());
    }
    increment(claim.generation)
}

pub(crate) fn footprint<'a>(
    session: &'a str,
    source: Option<&'a str>,
    conversation: &'a str,
    intent: &'a TransitionIntent,
) -> impl Iterator<Item = (&'a str, &'a str)> {
    let transfer = matches!(
        intent,
        TransitionIntent::Handoff {
            role_scope: RoleScope::Conversation,
            ..
        }
    );
    [
        Some(("session", session)),
        source.map(|id| ("connection", id)),
        Some(("connection", intent.retained())),
        transfer.then_some(("conversation", conversation)),
    ]
    .into_iter()
    .flatten()
}

pub(in crate::transitions) fn reservations(
    c: &Connection,
    tenant: &str,
    r: &TransitionRequest,
) -> Result<Vec<(String, String, u64)>> {
    let owner = crate::authority_facts::active_owner(c);
    let installed = owner.as_ref().and_then(|o| o.session_writer.get());
    let returning = match &r.intent {
        TransitionIntent::ConsultReturn {
            consultation_record_id,
            ..
        } => Some(consultation_record_id.as_str()),
        _ => None,
    };
    let mut result = Vec::with_capacity(4);
    for (kind, id) in footprint(
        &r.session_id,
        r.connection_id.as_deref(),
        &r.conversation_id,
        &r.intent,
    ) {
        let current = native_control::reservation(c, tenant, kind, id)?.map(|held| Claim {
            record: held.record,
            generation: held.generation,
            state: held.state.as_str().into(),
            released: held.released,
        });
        let generation = if let Some(binding) = installed {
            if binding.movement_fences.0.is_empty() {
                advance(current, returning)?
            } else {
                binding.movement_fences.next(
                    c,
                    &(tenant.into(), kind.into(), id.into()),
                    current,
                    returning,
                )?
            }
        } else {
            let historical: Option<Claim> = crate::authority_facts::row(
                c,
                "SELECT r.operation_record_id,r.fencing_generation,COALESCE(connect_topology_state_v1(o.record_id),o.state)
                 FROM operation_resources r JOIN operations o ON o.record_id=r.operation_record_id
                 WHERE r.tenant_id=?1 AND r.resource_kind=?2 AND r.resource_id=?3",
                params![tenant,kind,id], |r|Ok(Claim {
                    record: r.get(0)?,
                    generation: r.get(1)?,
                    state: r.get(2)?,
                    released: false,
                }),
            )?;
            advance(
                historical
                    .into_iter()
                    .chain(current)
                    .max_by_key(|x| x.generation),
                returning,
            )?
        };
        result.push((kind.into(), id.into(), generation));
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn historical_floor_is_immutable_and_a_newer_live_owner_cannot_be_crossed() {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(
            "CREATE TABLE operations(record_id,tenant_id,state);
             CREATE TABLE operation_resources(tenant_id,resource_kind,resource_id,fencing_generation,operation_record_id);
             INSERT INTO operations VALUES('old','t','completed');
             INSERT INTO operation_resources VALUES('t','session','s',7,'old');",
        ).unwrap();
        let floors = InitialFences::load(&c, 1).unwrap();
        // Neither an old completed generation nor a fresh resource requires a
        // SQL read after activation. Any accidental query now fails the test.
        c.execute_batch("DROP TABLE operation_resources; DROP TABLE operations;")
            .unwrap();
        let key = ("t".into(), "session".into(), "s".into());
        assert_eq!(floors.next(&c, &key, None, None).unwrap(), 8);
        let new = ("other".into(), "session".into(), "s".into());
        assert_eq!(floors.next(&c, &new, None, None).unwrap(), 1);
        let latest = |state: &str| {
            Some(Claim {
                record: "private".into(),
                generation: 8,
                state: state.into(),
                released: false,
            })
        };
        for state in ["preparing", "committing", "unknown"] {
            assert!(floors.next(&c, &key, latest(state), None).is_err());
            assert!(floors.next(&c, &key, latest(state), Some("other")).is_err());
        }
        assert_eq!(
            floors
                .next(&c, &key, latest("preparing"), Some("private"))
                .unwrap(),
            9
        );
        assert_eq!(floors.next(&c, &key, latest("completed"), None).unwrap(), 9);
        // A claim that was given back lets the next one follow it.
        let given_back = Claim {
            released: true,
            ..latest("unknown").unwrap()
        };
        assert_eq!(floors.next(&c, &key, Some(given_back), None).unwrap(), 9);
        assert!(increment(MAX).is_err());
    }

    #[test]
    fn only_the_matching_unsettled_standalone_owner_can_be_returned() {
        let c = Connection::open_in_memory().unwrap();
        c.create_scalar_function(
            "connect_topology_state_v1",
            1,
            rusqlite::functions::FunctionFlags::SQLITE_UTF8,
            |_| Ok(None::<String>),
        )
        .unwrap();
        c.execute_batch(
            "CREATE TABLE operations(record_id,tenant_id,state);
             CREATE TABLE operation_resources(tenant_id,resource_kind,resource_id,fencing_generation,operation_record_id);
             INSERT INTO operations VALUES('held','t','unknown');
             INSERT INTO operation_resources VALUES('t','connection','remote',2,'held');",
        ).unwrap();
        let key = ("t".into(), "connection".into(), "remote".into());
        let floors = InitialFences::load(&c, 1).unwrap();
        assert!(floors.next(&c, &key, None, None).is_err());
        assert!(floors.next(&c, &key, None, Some("wrong")).is_err());
        assert_eq!(floors.next(&c, &key, None, Some("held")).unwrap(), 3);
        c.execute("UPDATE operations SET state='failed'", [])
            .unwrap();
        assert_eq!(floors.next(&c, &key, None, None).unwrap(), 3);
    }
}
