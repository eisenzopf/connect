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
        _ => return retired_count(f, table),
    };
    drop(c);
    assert_eq!(retired_count(f, table), 0, "wrote retired {table}");
    actual
}
pub(super) fn effect(f: &Fixture, task: &TaskRecord) -> TaskEffect {
    let id: String = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT id FROM task_effects WHERE task_id=?1",
            [&task.id],
            |r| r.get(0),
        )
        .unwrap();
    let TaskOutcome::Effect(effect) = f
        .run(&TaskRequest::new(TaskCommand::EffectGet {
            task_id: task.id.clone(),
            effect_id: id,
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
