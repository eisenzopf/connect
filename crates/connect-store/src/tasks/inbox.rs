//! Paged journal catch-up. Cursors are authenticated, task-specific checkpoints.
use super::storage;
use crate::{conversations::page_limit, cursor, Actor, Store};
use connect_protocol::{
    tasks::{TaskEvent, TaskEventData, TaskOutcome, TaskRecord, TASK_CONTEXT_BYTES},
    Error, Result,
};
use rusqlite::{params, Connection};

pub(super) fn read(
    c: &Connection,
    actor: &Actor,
    task: &TaskRecord,
    after: Option<&str>,
    limit: u32,
    store: &Store,
) -> Result<TaskOutcome> {
    page_limit(limit, store.limits.page_size)?;
    let resource = format!("task-inbox:{}", task.id);
    let position = cursor::decode(c, &actor.identity_id, &resource, after)?;
    let (maximum, page) = if let Some(index) = super::effect_journal::installed(c) {
        index.page(&task.id, position, limit)?
    } else {
        unmounted_page(c, &task.id, position, limit)?
    };
    if position > maximum {
        return Err(Error::new(
            "invalid-request",
            "Cursor is newer than this task snapshot",
        ));
    }
    let mut events = Vec::new();
    let mut next = after.map(str::to_owned);
    let mut bytes = 0;
    for event in page {
        let length = storage::json(&event)?.len();
        if bytes + length > TASK_CONTEXT_BYTES {
            break;
        }
        bytes += length;
        events.push(event);
    }
    if let Some(last) = events.last() {
        let sequence = i64::try_from(last.sequence).map_err(|_| Error::storage())?;
        next = Some(cursor::encode(c, &actor.identity_id, &resource, sequence)?);
    }
    Ok(TaskOutcome::Inbox { events, next })
}

pub(super) fn historical(row: &rusqlite::Row<'_>) -> Result<TaskEvent> {
    let err = |_| Error::storage();
    let sequence: i64 = row.get(0).map_err(err)?;
    let data: String = row.get(5).map_err(err)?;
    let mut data: TaskEventData = serde_json::from_str(&data).map_err(|_| Error::storage())?;
    // Inbox projects effect metadata. Only authorized effect reads return
    // outcomes, including artifact payloads that exceed the inbox budget.
    if let TaskEventData::Effect(effect) = &mut data {
        effect.outcome = None;
    }
    Ok(TaskEvent {
        id: row.get(1).map_err(err)?,
        task_id: row.get(2).map_err(err)?,
        actor_id: row.get(3).map_err(err)?,
        sequence: sequence.try_into().map_err(|_| Error::storage())?,
        created_at: row.get(4).map_err(err)?,
        data,
    })
}

fn unmounted_page(
    c: &Connection,
    task: &str,
    position: i64,
    limit: u32,
) -> Result<(i64, Vec<TaskEvent>)> {
    let err = |_| Error::storage();
    let maximum = c
        .query_row(
            "SELECT COALESCE(MAX(sequence),0) FROM task_events",
            [],
            |row| row.get(0),
        )
        .map_err(err)?;
    let mut statement = c
        .prepare(
            "SELECT sequence,id,task_id,actor_id,created_at,data_json FROM task_events
         WHERE task_id=?1 AND sequence>?2 ORDER BY sequence LIMIT ?3",
        )
        .map_err(err)?;
    let mut rows = statement
        .query(params![task, position, limit])
        .map_err(err)?;
    let mut events = Vec::new();
    while let Some(row) = rows.next().map_err(err)? {
        events.push(historical(row)?);
    }
    Ok((maximum, events))
}
