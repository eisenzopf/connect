//! A recipient answers a delivered task question under their own send authority.
//! Task identity is derived from the durable effect, never supplied by the sender.
use super::{authority, replies, storage};
use crate::{conversations::authorized_conversation, Actor, Store};
use connect_protocol::{
    tasks::{TaskEventData, TaskOutcome, TaskReply, MAX_TASK_INBOX_EVENTS},
    Error, Operation, Result,
};
use rusqlite::{params, Connection};

pub(super) struct Input<'a> {
    pub request_id: &'a str,
    pub conversation_id: &'a str,
    /// The message ID of the question, obtained from the recipient's own inbox.
    pub reply_to: &'a str,
    pub body: &'a str,
    /// Typed Invoke sends keep their complete requested audience and content.
    pub message: Option<&'a connect_protocol::messages::MessageDraft>,
    pub settlement: Option<crate::messages::journal::providers::Progress>,
}
pub(super) fn execute(
    c: &Connection,
    actor: &Actor,
    input: Input<'_>,
    intent: &str,
    timestamp: i64,
    store: &Store,
) -> Result<TaskOutcome> {
    let conversation = authorized_conversation(c, actor, input.conversation_id)?;
    let task = question(c, actor, input.conversation_id, input.reply_to)?;
    if let Some((_, outcome)) = storage::saved(c, actor, input.request_id, intent)? {
        // This is the sender's communication receipt, not the owner's effect
        // authority. Current sender membership/send scope was checked above.
        if let TaskOutcome::ReplyAccepted { message_id, .. } = &outcome {
            crate::audience::require_original(
                c,
                actor,
                input.conversation_id,
                connect_protocol::membership::ContentKind::Message,
                message_id,
            )?;
        }
        return Ok(outcome);
    }
    if conversation.closed {
        return Err(Error::new(
            "conversation-closed",
            "Conversation no longer accepts messages",
        ));
    }
    let active = match authority::continuation(c, &task, timestamp, false) {
        Ok(()) => task.record.scope.recipients.contains(&actor.identity_id),
        Err(error) if matches!(error.code.as_str(), "forbidden" | "unauthorized") => false,
        Err(error) => return Err(error),
    };
    if active {
        let pending = crate::messages::journal::reply_count(c, &task.record.id)?;
        if pending >= MAX_TASK_INBOX_EVENTS {
            return Err(Error::new("capacity-exceeded", "Task reply inbox is full"));
        }
    }
    let owner = crate::audience::member(c, &task.record.owner_id, input.conversation_id, true)?;
    let mut draft = input.message.cloned().unwrap_or_else(|| {
        connect_protocol::messages::MessageDraft::text(
            connect_protocol::messages::MessageAudience::Participants(vec![owner.participant_id]),
            input.body,
        )
    });
    if draft
        .in_reply_to_msg
        .as_deref()
        .is_some_and(|id| id != input.reply_to)
    {
        return Err(Error::forbidden());
    }
    draft.in_reply_to_msg = Some(input.reply_to.into());
    let recipients = crate::messages::recipients(c, actor, input.conversation_id, &draft)?;
    if !recipients
        .iter()
        .any(|member| member.identity_id == task.record.owner_id)
    {
        return Err(Error::forbidden());
    }
    if crate::messages::journal::index(c).is_some()
        && (input.settlement.is_some() || !input.request_id.starts_with("provider-reply:"))
    {
        use crate::messages::journal::{event_name, Reply};
        let owner = recipients
            .iter()
            .find(|m| m.identity_id == task.record.owner_id)
            .ok_or_else(Error::forbidden)?;
        let message_id = draft
            .msg_id
            .clone()
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        draft.msg_id = Some(message_id.clone());
        let reply = TaskReply {
            event_id: event_name(
                input.conversation_id,
                &message_id,
                &owner.participant_id,
                owner.membership_epoch,
            )?,
            conversation_id: input.conversation_id.into(),
            task_id: active.then(|| task.record.id.clone()),
            reply_to: Some(input.reply_to.into()),
            assigned_by: None,
            consumed: false,
        };
        let receipt = Reply::create(
            c,
            actor,
            input.request_id,
            intent,
            &task.record,
            Some(message_id),
            reply,
            timestamp,
        )?;
        let outcome = receipt.outcome()?;
        let op = Operation::Send {
            request_id: format!("task_reply_{}", uuid::Uuid::new_v4()),
            conversation_id: input.conversation_id.into(),
            message: draft,
        };
        store.stage_send(c, actor, op, None, Some(receipt), input.settlement, None)?;
        return Ok(outcome);
    }
    let message_id = crate::messages::write(c, actor, input.conversation_id, draft, store)?;
    let event_id: String = c
        .query_row(
            "SELECT id FROM visible_journal WHERE message_id=?1 AND recipient=?2",
            params![message_id, task.record.owner_id],
            |r| r.get(0),
        )
        .map_err(|_| Error::storage())?;
    let reply = TaskReply {
        event_id,
        conversation_id: input.conversation_id.into(),
        task_id: active.then(|| task.record.id.clone()),
        reply_to: Some(input.reply_to.into()),
        assigned_by: None,
        consumed: false,
    };
    c.execute(
        "INSERT INTO task_replies(event_id,task_id,reply_to) VALUES(?1,?2,?3)",
        params![reply.event_id, reply.task_id, reply.reply_to],
    )
    .map_err(|_| Error::storage())?;
    if active {
        let record = replies::touch(c, actor, task.record.clone(), timestamp, store)?;
        storage::event_data(
            c,
            actor,
            &record,
            &TaskEventData::Reply(reply.clone()),
            store,
        )?;
    }
    let outcome = TaskOutcome::ReplyAccepted {
        request_id: input.request_id.into(),
        message_id,
        reply,
    };
    storage::save_outcome(
        c,
        actor,
        input.request_id,
        intent,
        &task.record.id,
        &outcome,
        store,
    )?;
    Ok(outcome)
}
fn question(
    c: &Connection,
    actor: &Actor,
    conversation_id: &str,
    message: &str,
) -> Result<storage::StoredTask> {
    let from =
        crate::messages::journal::delivered(c, conversation_id, message, &actor.identity_id)?;
    let delivered:bool = from.is_some() || c.query_row::<bool,_,_>("SELECT EXISTS(SELECT 1 FROM visible_journal WHERE message_id=?1 AND recipient=?2 AND conversation_id=?3 AND kind='message')",params![message,actor.identity_id,conversation_id],|r|r.get(0)).map_err(|_|Error::storage())?;
    if !delivered {
        return Err(Error::forbidden());
    }
    // The effect and accepted Send receipt are written in the same transaction
    // before external provider dispatch. Conflicting mappings fail closed.
    let (task_id, operation) = if let Some(index) = super::effect_journal::installed(c) {
        let id = index
            .unique("message", message)?
            .ok_or_else(Error::forbidden)?;
        let task = index.task(&id)?;
        let operation = super::effect_journal::operation(c, &id, &task)?;
        (task, operation)
    } else {
        let mut statement = c.prepare("SELECT task_id,operation_json FROM task_effects WHERE json_extract(outcome_json,'$.kind')='accepted' AND json_extract(outcome_json,'$.data.message_id')=?1 LIMIT 2").map_err(|_|Error::storage())?;
        let rows = statement
            .query_map([message], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
            .map_err(|_| Error::storage())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|_| Error::storage())?;
        let [(task_id, operation)] = rows.as_slice() else {
            return Err(Error::forbidden());
        };
        let operation: Operation = serde_json::from_str(operation).map_err(|_| Error::storage())?;
        (task_id.clone(), operation)
    };
    let task = storage::load(c, &task_id)?;
    authority::owner_epoch(c, &task)?;

    let Operation::Send {
        conversation_id: cid,
        ..
    } = operation
    else {
        return Err(Error::forbidden());
    };
    let sender: String = match from {
        Some(sender) => sender,
        None => c
            .query_row("SELECT sender FROM messages WHERE id=?1", [message], |r| {
                r.get(0)
            })
            .map_err(|_| Error::storage())?,
    };
    if cid != conversation_id
        || task.record.conversation_id != conversation_id
        || sender != task.record.owner_id
        || sender == actor.identity_id
    {
        return Err(Error::forbidden());
    }
    Ok(task)
}
