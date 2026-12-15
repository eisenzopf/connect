//! Live finishes and restart close-outs use the same compact journal
//! projection. A delivery carries authority subjects and a result address.
//! The operation owns the result bytes once, independent of delivery count.
use super::{durable, DurableRecord, DurableState, Finish, JournalNote, RuntimeJournalEntry};

#[derive(serde::Serialize)]
struct Fact<'a> {
    operation_id: &'a str,
    record_id: &'a str,
    session_id: &'a str,
    connection_id: &'a str,
    command_type: &'static str,
    replacement_subjects: [&'a str; 2],
    state: &'a str,
    code: Option<&'a str>,
}

fn fact(
    record: &durable::OperationRecord,
    record_id: &str,
    state: &str,
    code: Option<&str>,
) -> durable::Result<(String, (String, u64))> {
    let (source, scope) = super::replacement_source(record)?;
    let operation_id = std::str::from_utf8(&record.operation_id)
        .map_err(|_| durable::Error::Invalid("journal operation ID"))?;
    let body = serde_json::to_string(&Fact {
        operation_id,
        record_id,
        session_id: &source.session_id,
        connection_id: &scope.source_connection_id,
        command_type: "connection.replace",
        replacement_subjects: [&scope.initiator_identity, &scope.retained_identity],
        state,
        code,
    })
    .map_err(|_| durable::Error::Invalid("journal operation fact"))?;
    Ok((body, scope.membership()))
}

pub(crate) fn closeout_entry(
    record: &durable::OperationRecord,
    record_id: &str,
    recipient: &str,
    conversation: &str,
) -> durable::Result<RuntimeJournalEntry> {
    if record.command == durable::Command::SessionEnd {
        return crate::session_runtime::ending::terminal(record, record_id, recipient);
    }
    if matches!(
        record.command,
        durable::Command::ConnectionOffer
            | durable::Command::ConnectionEnd
            | durable::Command::ConnectionUpdate
            | durable::Command::CapabilityAdvertise
            | durable::Command::StreamSubscribe
            | durable::Command::StreamUnsubscribe
            | durable::Command::StreamReconcile
    ) {
        return crate::session_runtime::offer_journal::terminal(record, record_id, recipient);
    }
    let (state, code) = match record.status()? {
        durable::Status::Unknown => ("unknown", None),
        durable::Status::Expired => ("failed", Some("expired")),
        durable::Status::Interrupted => ("failed", Some("interrupted")),
        // A confirmed pre-cut withdrawal may outlive its terminal
        // delivery. A generic refusal cannot stand in for that evidence.
        durable::Status::Failed(durable::FailureCode::Refused)
            if crate::session_runtime::replace_finish::problem(record)
                == Some(connect_media::replace::FinishProblem::TargetLost) =>
        {
            (
                "failed",
                Some(connect_media::replace::FinishProblem::TargetLost.code()),
            )
        }
        _ => return Err(durable::Error::Invalid("invalid journal close-out")),
    };
    let (data_json, membership) = fact(record, record_id, state, code)?;
    Ok(RuntimeJournalEntry::operation(
        format!("rt-{record_id}-{}-0", record.revision),
        recipient.to_owned(),
        conversation.to_owned(),
        "operation_updated".into(),
        data_json,
        record.revision,
        Some(membership),
    ))
}

pub(super) fn entries_of(
    record: &durable::OperationRecord,
    view: &DurableRecord,
    conversation: &str,
    journal: &[JournalNote],
) -> durable::Result<Vec<RuntimeJournalEntry>> {
    if journal.is_empty() {
        return Ok(Vec::new());
    }
    let state = match view.state {
        DurableState::Completed => "completed",
        DurableState::Failed => "failed",
        DurableState::Cancelled => "cancelled",
        DurableState::Unknown => "unknown",
        _ => return Err(durable::Error::Invalid("unfinished journal operation")),
    };
    let code = view.outcome.as_ref().and_then(Finish::code);
    let record_id = &view.accepted.record_id;
    let (data, captured) = fact(record, record_id, state, code)?;
    let mut previous: Option<&std::sync::Arc<str>> = None;
    journal
        .iter()
        .enumerate()
        .map(|(n, note)| {
            // A corrupt note still aborts the transaction. A shared body needs
            // validation once, regardless of the number of recipients.
            if previous.is_none_or(|body| !std::sync::Arc::ptr_eq(body, &note.body_json)) {
                if !matches!(
                    serde_json::from_str(&note.body_json),
                    Ok(serde_json::Value::Object(_))
                ) {
                    return Err(durable::Error::Invalid("invalid journal outcome"));
                }
                previous = Some(&note.body_json);
            }
            if note
                .membership
                .as_ref()
                .is_some_and(|actual| actual != &captured)
            {
                return Err(durable::Error::Invalid("journal membership changed"));
            }
            Ok(RuntimeJournalEntry::operation(
                format!("rt-{record_id}-{}-{n}", record.revision),
                note.recipient.clone(),
                conversation.to_owned(),
                note.kind.to_owned(),
                data.clone(),
                record.revision,
                Some(captured.clone()),
            ))
        })
        .collect()
}
