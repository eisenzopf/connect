//! Shared resolution for native and server-routed assistant voice Sessions.
use connect_protocol::{Error, Result};
use rusqlite::{params, Connection};

/// A configured connector credential remains a ceiling on model context.
/// Voice-only operator routes have no delegated credential to broaden from.
pub(crate) fn context_actor(
    c: &Connection,
    conversation: &str,
    identity: &str,
) -> Result<Option<crate::Actor>> {
    let ids = if let Some(index) = crate::participant_routes::bindings::installed(c) {
        let mut values = index
            .routing
            .messages(conversation)?
            .into_iter()
            .filter(|r| r.enabled && r.identity_id == identity && r.connector == "vapi")
            .map(|r| r.credential_id)
            .collect::<Vec<_>>();
        values.sort_unstable();
        values.dedup();
        values
    } else {
        let mut st=c.prepare("SELECT DISTINCT credential_id FROM connector_routes WHERE conversation_id=?1 AND identity_id=?2 AND connector='vapi' AND enabled=1 LIMIT 2").map_err(|_|Error::storage())?;
        let ids = st
            .query_map(params![conversation, identity], |r| r.get::<_, String>(0))
            .map_err(|_| Error::storage())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|_| Error::storage())?;
        ids
    };
    if ids.len() > 1 {
        return Err(Error::new(
            "conflict",
            "Session has ambiguous context credentials",
        ));
    }
    ids.first()
        .map(|id| {
            let actor = crate::identity::actor_from_connection(c, id)?;
            if actor.identity_id != identity {
                return Err(Error::forbidden());
            }
            crate::audience::member(c, identity, conversation, true)?;
            Ok(actor)
        })
        .transpose()
}

/// Resolve a single enabled assistant from either supported Vapi route kind.
/// The parent conversation and assistant identity remain the authority boundary.
pub(crate) fn vapi_assistant(
    connection: &Connection,
    conversation_id: &str,
    assistant_identity_id: &str,
) -> Result<Option<String>> {
    let mut assistants =
        if let Some(index) = crate::participant_routes::bindings::installed(connection) {
            let mut values = index
                .routing
                .voices(Some(conversation_id))?
                .into_iter()
                .filter(|r| r.enabled && r.identity_id == assistant_identity_id)
                .map(|r| r.assistant_id)
                .collect::<Vec<_>>();
            values.extend(
                index
                    .routing
                    .messages(conversation_id)?
                    .into_iter()
                    .filter(|r| {
                        r.enabled && r.identity_id == assistant_identity_id && r.connector == "vapi"
                    })
                    .map(|r| r.target),
            );
            values.sort_unstable();
            values.dedup();
            values
        } else {
            let mut statement = connection
                .prepare(
                    "SELECT assistant_id FROM voice_routes
             WHERE conversation_id=?1 AND identity_id=?2 AND enabled=1
             UNION
             SELECT target FROM connector_routes
             WHERE conversation_id=?1 AND identity_id=?2 AND connector='vapi' AND enabled=1
             LIMIT 2",
                )
                .map_err(|_| Error::storage())?;
            let assistants = statement
                .query_map(params![conversation_id, assistant_identity_id], |row| {
                    row.get::<_, String>(0)
                })
                .map_err(|_| Error::storage())?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|_| Error::storage())?;
            assistants
        };
    if assistants.len() > 1 {
        return Err(Error::new(
            "conflict",
            "Session has more than one enabled assistant route",
        ));
    }
    Ok(assistants.pop())
}
