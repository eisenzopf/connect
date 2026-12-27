//! Target-owned isolated native preparation, independent of a caller's handoff.
//! The original signed offer, preparation receipt and native attempt already
//! retain this exact intent and physical identity; no caller-selected grant or
//! additional mutable registration/ready row is authoritative.
use super::*;

pub(crate) fn current(c: &Connection, actor: &Actor, intent: &OfferIntent) -> Result<bool> {
    if !validate(actor, intent)? {
        return Ok(false);
    }
    let request = PrepareRequest::new(intent.clone(), "scope-only".into());
    own(c, actor, &request)?;
    crate::audience::require_original(
        c,
        actor,
        &intent.conversation_id,
        ContentKind::Session,
        &intent.session_id,
    )?;
    Ok(true)
}

pub(crate) fn validate(actor: &Actor, intent: &OfferIntent) -> Result<bool> {
    let Some(marker) = intent.offer.get("handoff_preparation") else {
        return Ok(false);
    };
    if intent.offer.get("private_consultation").is_some()
        || marker.as_object().map(|o| o.len()) != Some(1)
        || marker["profile"] != "connect-handoff-preparation-v1"
    {
        return Err(Error::new(
            "unsupported-media-profile",
            "Unknown native handoff preparation profile",
        ));
    }
    actor.require("connection.offer")?;
    actor.require("session.handoff")?;
    let streams = intent.offer["streams_offered"]
        .as_array()
        .ok_or_else(Error::forbidden)?;
    if streams.len() != 1 || streams[0]["kind"] != "audio" || streams[0]["direction"] != "sendrecv"
    {
        return Err(Error::new(
            "unsupported-media-profile",
            "Handoff preparation requires one duplex audio stream",
        ));
    }
    Ok(true)
}

struct Preparation {
    session: String,
    participant: String,
    epoch: u64,
    runtime: String,
}

// Resolve one offer by its original public name. A snapshot must not ask
// SQLite to serialize all issued SIP children or all tenant preparations.
fn preparation(c: &Connection, connection: &str) -> Result<Option<Preparation>> {
    if let Some(original) = super::preparation::get(c, connection)? {
        return Ok((original.offer["handoff_preparation"]["profile"]
            == "connect-handoff-preparation-v1")
            .then(|| Preparation {
                session: original.value.session_id.clone(),
                participant: original.value.participant_id.clone(),
                epoch: original.value.membership_epoch,
                runtime: original.runtime_connection_id.clone(),
            }));
    }
    // A signed Session offer never installs a Store preparation. Its owner
    // keeps the profile that the target signed, also before readiness and
    // after the end. An owner that cannot be resolved refuses.
    if let Some(hidden) = crate::peer_authority::hidden_preparation(c, connection)? {
        return Ok(Some(Preparation {
            session: hidden.session,
            participant: hidden.participant,
            epoch: hidden.epoch,
            runtime: hidden.runtime,
        }));
    }
    if let Some(index) = crate::participant_routes::bindings::installed(c) {
        return Ok(index.routing.physical.preparation(connection)?.map(
            |(session, participant, epoch, runtime)| Preparation {
                session,
                participant,
                epoch,
                runtime,
            },
        ));
    }
    crate::authority_facts::row(
        c,
        "SELECT v.session_id,v.participant_id,v.membership_epoch,m.runtime_connection_id
         FROM main.connections v JOIN main.connection_offers m ON m.connection_id=v.id
         WHERE v.id=?1 AND json_extract(m.offer_json,'$.handoff_preparation.profile')='connect-handoff-preparation-v1'",
        rusqlite::params![connection], |r| Ok(Preparation {
            session: r.get(0)?, participant: r.get(1)?, epoch: r.get(2)?, runtime: r.get(3)?,
        }),
    )
}

/// Connection metadata only. Original preparation events still have their own
/// target-only recipients; a captured handoff never republishes those events.
pub(crate) fn visible(c: &Connection, actor: &Actor, connection: &str) -> Result<bool> {
    let source = match preparation(c, connection) {
        Ok(Some(source)) => source,
        Ok(None) => return Ok(true),
        Err(error) if error.code == "forbidden" => return Ok(false),
        Err(error) => return Err(error),
    };
    let view = crate::runtime_membership::adapters::live(c, &source.session)?;
    let member =
        match crate::audience::member(c, &actor.identity_id, &view.session.conversation_id, true) {
            Ok(member) => member,
            Err(error) if error.code == "forbidden" => return Ok(false),
            Err(error) => return Err(error),
        };
    Ok(allowed_receivers(c, source)?.contains(&(member.participant_id, member.membership_epoch)))
}

pub(crate) fn observation_allowed(
    c: &Connection,
    connection: &str,
    selected: &[(String, u64)],
) -> Result<bool> {
    Ok(observation_audience(c, connection)?
        .is_none_or(|allowed| selected.iter().all(|member| allowed.contains(member))))
}
/// A prepared physical source starts isolated and only gains the audience of
/// its latest confirmed handoff. Session presence alone does not include a
/// different target that is still preparing on the same Session.
pub(crate) fn observation_audience(
    c: &Connection,
    connection: &str,
) -> Result<Option<Vec<(String, u64)>>> {
    preparation(c, connection)?
        .map(|source| allowed_receivers(c, source))
        .transpose()
}

/// The people a confirmed handoff left this connection with, whichever side of
/// it the connection was on. `None` when no handoff named it.
pub(crate) fn handed_audience(
    c: &Connection,
    session: &str,
    runtime: &str,
) -> Result<Option<Vec<(String, u64)>>> {
    if crate::operations::application::installed(c).is_none() {
        return Ok(None);
    }
    let named =
        crate::runtime_membership::topology::attempts::receivers::current(c, session, runtime)?;
    Ok((!named.is_empty()).then_some(named))
}

fn allowed_receivers(c: &Connection, source: Preparation) -> Result<Vec<(String, u64)>> {
    let Preparation {
        session,
        participant,
        epoch,
        runtime,
    } = source;
    let mut allowed = vec![(participant, epoch)];
    if crate::operations::application::installed(c).is_some() {
        allowed.extend(
            crate::runtime_membership::topology::attempts::receivers::current(
                c, &session, &runtime,
            )?,
        );
        return Ok(allowed);
    }
    let applied: Option<(String, String, String)> = c
        .query_row(
            "SELECT n.plan_json,n.selection_json,o.record_id FROM issued_native_handoffs n
             JOIN handoff_operations o ON o.record_id=n.operation_record_id
             JOIN handoff_effects e ON e.id=n.effect_id AND e.operation_record_id=n.operation_record_id
             WHERE o.session_id=?2 AND o.command_type='session.handoff'
               AND e.state='confirmed' AND n.applied_json IS NOT NULL
               AND EXISTS(SELECT 1 FROM json_each(n.plan_json,'$.receivers') receiver WHERE receiver.key=?1)
             ORDER BY json_extract(n.applied_json,'$.audience_revision') DESC,o.created_at DESC,o.record_id DESC LIMIT 1",
            params![runtime, session],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(|_| Error::storage())?;
    if let Some((plan, slots, record)) = applied {
        let plan: Value = serde_json::from_str(&plan).map_err(|_| Error::storage())?;
        let slots: Value = serde_json::from_str(&slots).map_err(|_| Error::storage())?;
        let group = plan["private_connections"]
            .as_array()
            .ok_or_else(Error::storage)?;
        for slot in slots.as_array().ok_or_else(Error::storage)? {
            if group.contains(&slot["runtime_connection_id"])
                || slot["runtime_connection_id"] == plan["handoff"]["outgoing"]
            {
                allowed.push((
                    slot["participant_id"]
                        .as_str()
                        .ok_or_else(Error::storage)?
                        .into(),
                    slot["membership_epoch"]
                        .as_u64()
                        .ok_or_else(Error::storage)?,
                ));
            }
        }
        // The controller need not occupy a media slot. Retain exactly the
        // admission appearance, even after a later rejoin by the same issuer.
        let owner = if let Some(parent) =
            crate::runtime_membership::topology::attempts::control::parent(c, &record)?
        {
            let p = parent.progress;
            if p.record != record
                || p.command != "session.handoff"
                || p.session != session
                || parent.admission.members.get(&p.participant) != Some(&(p.issuer, p.epoch))
            {
                return Err(Error::storage());
            }
            Some((p.participant, p.epoch))
        } else {
            crate::authority_facts::row(
                c,
                "SELECT m.participant_id,m.membership_epoch FROM main.operations o
                 JOIN main.operation_members m ON m.operation_record_id=o.record_id AND m.identity_id=o.owner_id
                 WHERE o.record_id=?1 AND o.session_id=?2 AND o.command_type='session.handoff'",
                params![record, session],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?
        };
        allowed.extend(owner);
    }
    Ok(allowed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_confirmed_handoff_in_the_original_session_adds_its_controller() -> Result<()> {
        let c = Connection::open_in_memory().map_err(|_| Error::storage())?;
        c.execute_batch(
            r#"CREATE TABLE operations(record_id,owner_id,session_id,command_type,created_at);
               CREATE TABLE operation_members(operation_record_id,identity_id,participant_id,membership_epoch);
               CREATE TABLE handoff_effects(id,operation_record_id,state);
               CREATE VIEW handoff_operations AS SELECT * FROM operations;
               CREATE TABLE issued_native_handoffs(operation_record_id,effect_id,plan_json,selection_json,applied_json);
               INSERT INTO operations VALUES('ok','person','room-a','session.handoff',1),
                   ('other','second','room-b','session.handoff',2),
                   ('pending','third','room-a','session.handoff',3);
               INSERT INTO operation_members VALUES('ok','person','original',4),
                   ('ok','outsider','unrelated',5),
                   ('other','second','foreign',6),('pending','third','pending',7);
               INSERT INTO handoff_effects VALUES('x','ok','confirmed'),('y','other','confirmed'),
                   ('z','pending','submitting');
               INSERT INTO issued_native_handoffs
                   SELECT o.record_id,e.id,'{"receivers":{"media":{}},"private_connections":[]}',
                          '[]',json_object('audience_revision',o.created_at)
                   FROM operations o JOIN handoff_effects e ON e.operation_record_id=o.record_id;"#,
        )
        .map_err(|_| Error::storage())?;
        let source = Preparation {
            session: "room-a".into(),
            participant: "target".into(),
            epoch: 1,
            runtime: "media".into(),
        };
        assert_eq!(
            allowed_receivers(&c, source)?,
            vec![("target".into(), 1), ("original".into(), 4)]
        );
        Ok(())
    }
}
