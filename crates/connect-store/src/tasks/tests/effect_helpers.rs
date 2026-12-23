use super::{fixture::Fixture, grants};
use connect_protocol::{tasks::*, Operation, Outcome};

pub(super) fn send(
    f: &Fixture,
    task: &TaskRecord,
    id: &str,
    body: &str,
    wait: bool,
) -> TaskRequest {
    TaskRequest::new(TaskCommand::Invoke {
        request_id: id.into(),
        task_id: task.id.clone(),
        step_id: "step".into(),
        operation: Box::new(Operation::Send {
            request_id: id.into(),
            conversation_id: f.cid.clone(),
            message: connect_protocol::messages::MessageDraft::text_all(body),
        }),
        reply_to: None,
        wait_for_reply: wait,
    })
}
pub(super) fn retired_count(f: &Fixture, table: &str) -> u64 {
    f.store
        .connection()
        .unwrap()
        .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
        .unwrap()
}
pub(super) fn count(f: &Fixture, table: &str) -> u64 {
    use crate::messages::journal::providers::test_projection;
    use connect_durable::session_journal::{
        SUBJECT_MEMBERSHIP, SUBJECT_MESSAGE, SUBJECT_TASK_EFFECT,
    };
    let c = f.store.connection().unwrap();
    let facts = |subject: i64| {
        c.query_row::<u64, _, _>(
            "SELECT count(*) FROM durable_journal_facts WHERE subject_kind=?1",
            [subject],
            |r| r.get(0),
        )
        .unwrap()
    };
    let actual = match table {
        "messages" => {
            let n = test_projection(&c).unwrap().messages;
            assert_eq!(n, facts(SUBJECT_MESSAGE));
            n
        }
        "provider_jobs" => test_projection(&c).unwrap().jobs.len() as u64,
        "connector_receipt_events" => test_projection(&c).unwrap().receipts,
        "connector_observations" => test_projection(&c).unwrap().jobs.iter().filter(|j| j.observation.is_some()).count() as u64,
        "task_effects" => crate::tasks::effect_journal::installed(&c).unwrap().count().unwrap(),
        "task_effect_authority" => c.query_row(
            "SELECT count(DISTINCT json_extract(CAST(body AS TEXT),'$.decision.original.wire_request_id'))
             FROM durable_journal_facts WHERE subject_kind=?1
             AND json_extract(CAST(body AS TEXT),'$.decision.original.credential_id')=?2",
            rusqlite::params![SUBJECT_TASK_EFFECT, f.key.id], |r| r.get(0)).unwrap(),
        // The only control operations in these fixtures are creating the
        // conversation and sending each distinct task message.
        "operation_control_receipts" => facts(SUBJECT_MEMBERSHIP) + facts(SUBJECT_MESSAGE),
        _ => {
            // `retired_count` takes the Store connection again.
            drop(c);
            return retired_count(f, table);
        }
    };
    drop(c);
    assert_eq!(retired_count(f, table), 0, "wrote retired {table}");
    actual
}
/// The original decision of the one effect this task dispatched.
fn original(f: &Fixture, task: &str, path: &str) -> String {
    let c = f.store.connection().unwrap();
    let mut q = c
        .prepare(
            "SELECT json_extract(CAST(body AS TEXT),?2) FROM durable_journal_facts
             WHERE subject_kind=?1 AND json_extract(CAST(body AS TEXT),'$.decision.task')=?3
             AND json_extract(CAST(body AS TEXT),'$.decision.original') IS NOT NULL",
        )
        .unwrap();
    let found: Vec<String> = q
        .query_map(
            rusqlite::params![
                connect_durable::session_journal::SUBJECT_TASK_EFFECT,
                path,
                task
            ],
            |r| r.get(0),
        )
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(found.len(), 1, "one original effect decision");
    found.into_iter().next().unwrap()
}
pub(super) fn effect_id(f: &Fixture, task: &str) -> String {
    original(f, task, "$.decision.effect")
}
pub(super) fn wire_request_id(f: &Fixture, task: &str) -> String {
    original(f, task, "$.decision.original.wire_request_id")
}
/// Reply events the task inbox owner holds, including after its grantor's
/// credential is revoked and the inbox command itself is refused.
pub(super) fn reply_events(f: &Fixture, task: &str) -> Vec<TaskReply> {
    let c = f.store.connection().unwrap();
    crate::tasks::effect_journal::installed(&c)
        .unwrap()
        .page(task, 0, 1_000)
        .unwrap()
        .1
        .into_iter()
        .filter_map(|e| match e.data {
            TaskEventData::Reply(r) => Some(r),
            _ => None,
        })
        .collect()
}
pub(super) fn task_state(f: &Fixture, task: &str) -> TaskState {
    let c = f.store.connection().unwrap();
    crate::tasks::journal::task(&c, task)
        .unwrap()
        .unwrap()
        .0
        .state
}
pub(super) fn effect(f: &Fixture, task: &TaskRecord) -> TaskEffect {
    let TaskOutcome::Effect(effect) = f
        .run(&TaskRequest::new(TaskCommand::EffectGet {
            task_id: task.id.clone(),
            effect_id: effect_id(f, &task.id),
        }))
        .unwrap()
    else {
        panic!("effect")
    };
    effect
}
pub(super) fn message(outcome: &TaskOutcome) -> String {
    let TaskOutcome::Tool(TaskToolResult::Completed { outcome, .. }) = outcome else {
        panic!("completed")
    };
    let Outcome::Accepted { message_id, .. } = outcome.as_ref() else {
        panic!("message")
    };
    message_id.clone()
}
pub(super) fn handle(f: &Fixture, task: &TaskRecord) -> crate::TaskInvocation {
    let grant = grants::grant(f, task);
    f.store
        .authenticate_task_grant(grant.expose_secret(), &grant.grant.binding)
        .unwrap()
}
