//! Check an original connection.offer event under today's actor. The
//! acceptance is the one immutable audience snapshot. Later entries refer
//! to that revision, so an event never borrows a newer grant by operation ID.
use super::*;
use connect_protocol::membership::ContentKind;
use rusqlite::{params, OptionalExtension};
use serde_json::Value;

pub(crate) fn matches_subjects(actor: &crate::Actor, data: &Value) -> bool {
    if data.get("session_subjects").is_some() {
        return false;
    }
    matches_names(actor, data, "offer_subjects")
}

fn matches_names(actor: &crate::Actor, data: &Value, key: &str) -> bool {
    let Some(names) = data[key].as_array() else {
        return false;
    };
    if names.is_empty() || names.len() > 256 || !data["replacement_subjects"].is_null() {
        return false;
    }
    let mut previous = None;
    for subject in names {
        let Some(id) = subject.as_str() else {
            return false;
        };
        if id.is_empty()
            || id.len() > 256
            || previous.is_some_and(|p: &str| p >= id)
            || !actor.permits_recipient(id)
        {
            return false;
        }
        previous = Some(id);
    }
    names
        .iter()
        .any(|id| id.as_str() == Some(actor.identity_id.as_str()))
}

/// The server can only realize an existing receive selection. Status and
/// cancellation still require the original selector permission.
pub(crate) fn permission(command: &str) -> &str {
    match command {
        "stream.reconcile" => connect_protocol::native_streams::Command::Reconcile.required_scope(),
        name => name,
    }
}

/// The page and direct operation read must classify the same commands.
pub(crate) fn scoped_command(command: &str) -> bool {
    command == "session.end" || connection_command(command)
}

pub(crate) fn connection_command(command: &str) -> bool {
    matches!(
        command,
        "connection.offer"
            | "connection.end"
            | "connection.update"
            | "stream.subscribe"
            | "stream.unsubscribe"
            | "stream.reconcile"
            | "capability.advertise"
    )
}

pub(crate) fn visible(
    c: &Connection,
    actor: &crate::Actor,
    conversation: &str,
    participant: &str,
    epoch: u64,
    data: &Value,
) -> Result<bool> {
    let Some(command) = data["command_type"].as_str().filter(|s| scoped_command(s)) else {
        return Ok(false);
    };
    if !actor.permits("operation.get") || !actor.permits(permission(command)) || data[MARKER] != true {
        return Ok(false);
    }
    let text = |field: &str| {
        data[field]
            .as_str()
            .filter(|v| !v.is_empty())
            .ok_or_else(Error::storage)
    };
    let accepted_revision = data["accepted_revision"]
        .as_u64()
        .filter(|v| *v > 0)
        .ok_or_else(Error::storage)?;
    Acceptance {
        command,
        conversation,
        participant,
        epoch,
        accepted_revision,
        operation: text("operation_id")?,
        record: text("record_id")?,
        session: text("session_id")?,
        connection: if command == "session.end" {
            if data.get("connection_id").is_some()
                || data.get("control_binding").is_some()
                || data.get("offer_subjects").is_some()
            {
                return Ok(false);
            }
            None
        } else {
            Some(text("connection_id")?)
        },
    }
    .permits(c, actor, None, None)
}

/// Resolve the exact acceptance for both the historical event page and a
/// cold operation request. The caller checks the requested action.
pub(crate) struct Acceptance<'a> {
    pub command: &'a str,
    pub conversation: &'a str,
    pub participant: &'a str,
    pub epoch: u64,
    pub accepted_revision: u64,
    pub operation: &'a str,
    pub record: &'a str,
    pub session: &'a str,
    pub connection: Option<&'a str>,
}

impl Acceptance<'_> {
    pub(crate) fn permits(
        &self,
        c: &Connection,
        actor: &crate::Actor,
        receipt: Option<&crate::RuntimeOffer>,
        wire: Option<&connect_protocol::native_streams::Intent>,
    ) -> Result<bool> {
        let session_end = self.command == "session.end";
        if !scoped_command(self.command)
            || !actor.permits(permission(self.command))
            || self.connection.is_none() != session_end
            || (session_end && (receipt.is_some() || wire.is_some()))
        {
            return Ok(false);
        }
        let (record, conversation, participant, epoch, revision, session) = (
            self.record,
            self.conversation,
            self.participant,
            self.epoch,
            self.accepted_revision,
            self.session,
        );
        let id = format!("rt-{record}-{revision}-0");
        // The recipient, conversation, exact actor incarnation and logical
        // command must all identify this very admission. Missing history is
        // never interpreted as an empty (unrestricted) set of subjects.
        let raw: Option<String> = c
            .prepare_cached(
                "SELECT data_json FROM journal
         WHERE id=?1 AND recipient=?2 AND conversation_id=?3 AND kind='operation_accepted'
         AND recipient_participant_id=?4 AND recipient_epoch=?5 AND resource_revision=?6
         AND operation_record_id IS NULL",
            )
            .and_then(|mut q| {
                q.query_row(
                    params![
                        id,
                        actor.identity_id,
                        conversation,
                        participant,
                        epoch,
                        revision
                    ],
                    |r| r.get(0),
                )
                .optional()
            })
            .map_err(|_| Error::storage())?;
        let Some(raw) = raw else { return Ok(false) };
        let original: Value = serde_json::from_str(&raw).map_err(|_| Error::storage())?;
        if original[MARKER] != true
            || original["state"] != "accepted"
            || original["accepted_revision"] != revision
            || if session_end {
                [
                    "offer_subjects",
                    "connection_id",
                    "control_binding",
                    "control_memberships",
                ]
                .iter()
                .any(|key| original.get(*key).is_some())
                    || !matches_names(actor, &original, "session_subjects")
            } else {
                !matches_subjects(actor, &original)
            }
        {
            return Ok(false);
        }
        if original["command_type"] != self.command
            || original["record_id"] != record
            || original["operation_id"] != self.operation
            || original["session_id"] != session
            || original.get("connection_id").and_then(Value::as_str) != self.connection
        {
            return Ok(false);
        }
        if matches!(
            self.command,
            "stream.subscribe" | "stream.unsubscribe" | "stream.reconcile" | "capability.advertise"
        ) && !publisher_epochs(c, conversation, session, &original, &raw)?
        {
            return Ok(false);
        }
        let current = match crate::audience::member(c, &actor.identity_id, conversation, true) {
            Ok(member) => member,
            Err(error) if matches!(error.code.as_str(), "forbidden" | "gone") => return Ok(false),
            Err(error) => return Err(error),
        };
        if current.participant_id != participant || current.membership_epoch != epoch {
            return Ok(false);
        }
        match crate::audience::require_original(
            c,
            actor,
            conversation,
            ContentKind::Session,
            session,
        ) {
            // Changed-intent conflicts identify an earlier operation.
            // Only a currently authorized caller can learn that distinction.
            Ok(()) if session_end || self.command == "connection.offer" => Ok(true),
            Ok(()) => self.control(&original, receipt, wire),
            Err(error) if matches!(error.code.as_str(), "forbidden" | "gone") => Ok(false),
            Err(error) => Err(error),
        }
    }
}

mod control;

/// Cold status and event reads check the whole captured publisher ceiling
/// in one bounded join. An identity rejoining with a new epoch does not count.
fn publisher_epochs(
    c: &Connection,
    cid: &str,
    sid: &str,
    event: &Value,
    raw: &str,
) -> Result<bool> {
    let Some(epochs) = event["control_memberships"].as_array() else {
        return Ok(false);
    };
    let Some(names) = event["offer_subjects"].as_array() else {
        return Ok(false);
    };
    if epochs.is_empty()
        || epochs.len() != names.len()
        || epochs.len() > 256
        || epochs.iter().any(|entry| {
            entry.as_array().is_none_or(|pair| {
                pair.len() != 2
                    || pair[0]
                        .as_str()
                        .is_none_or(|id| id.is_empty() || id.len() > 256)
                    || pair[1]
                        .as_u64()
                        .is_none_or(|epoch| epoch == 0 || epoch > i64::MAX as u64)
            })
        })
    {
        return Ok(false);
    }
    let mut command=c.prepare_cached(
        "SELECT j.key,p.identity_id,p.participant_id,p.membership_epoch
         FROM json_each(?1,'$.control_memberships') j
         JOIN participants p ON p.participant_id=json_extract(j.value,'$[0]') AND p.conversation_id=?2 AND p.active=1
         JOIN resource_audiences a ON a.kind='session' AND a.id=?3 AND a.conversation_id=?2
           AND a.participant_id=p.participant_id AND a.membership_epoch=p.membership_epoch
         JOIN identities i ON i.id=p.identity_id AND i.tenant_id=p.tenant_id AND i.revoked=0"
    ).map_err(|_|Error::storage())?;
    let mut rows = command
        .query(params![raw, cid, sid])
        .map_err(|_| Error::storage())?;
    let mut seen = vec![false; epochs.len()];
    while let Some(row) = rows.next().map_err(|_| Error::storage())? {
        let at: usize = row.get(0).map_err(|_| Error::storage())?;
        let Some(false) = seen.get(at) else {
            return Ok(false);
        };
        let name: String = row.get(1).map_err(|_| Error::storage())?;
        let member: String = row.get(2).map_err(|_| Error::storage())?;
        let epoch: u64 = row.get(3).map_err(|_| Error::storage())?;
        if names[at] != name || epochs[at] != serde_json::json!([member, epoch]) {
            return Ok(false);
        }
        seen[at] = true;
    }
    Ok(seen.into_iter().all(|v| v))
}
