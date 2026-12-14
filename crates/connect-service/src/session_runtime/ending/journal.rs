//! The original acceptance freezes all recipient checks. Later records
//! reference that exact acceptance, including after restart.
use super::{durable, Admission};
use connect_store::RuntimeJournalEntry;

#[derive(serde::Serialize)]
struct Fact<'a> {
    operation_id: &'a str,
    record_id: &'a str,
    session_id: &'a str,
    command_type: &'static str,
    accepted_revision: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_subjects: Option<&'a [String]>,
    state: &'static str,
    code: Option<&'static str>,
}

impl Fact<'_> {
    fn entry(
        &self,
        scope: &durable::OperationSource,
        revision: u64,
    ) -> durable::Result<RuntimeJournalEntry> {
        let issuer = scope
            .session_end()
            .ok_or(durable::Error::Invalid("Session end issuer"))?;
        Ok(RuntimeJournalEntry::operation(
            format!("rt-{}-{revision}-0", self.record_id),
            issuer.initiator_identity.clone(),
            scope.conversation_id.clone(),
            if self.session_subjects.is_some() {
                "operation_accepted"
            } else {
                "operation_updated"
            }
            .into(),
            serde_json::to_string(self)
                .map_err(|_| durable::Error::Invalid("Session end event"))?,
            revision,
            Some((issuer.actor_participant_id.clone(), issuer.actor_epoch)),
        ))
    }
}

pub(super) fn accepted(
    original: &Admission,
    id: &str,
    revision: u64,
) -> durable::Result<RuntimeJournalEntry> {
    Fact {
        operation_id: &original.operation,
        record_id: id,
        session_id: &original.scope.session_id,
        command_type: "session.end",
        accepted_revision: revision,
        session_subjects: Some(&original.subjects),
        state: "accepted",
        code: None,
    }
    .entry(&original.scope, revision)
}

pub(crate) fn terminal(
    row: &durable::OperationRecord,
    id: &str,
    recipient: &str,
) -> durable::Result<RuntimeJournalEntry> {
    let (scope, issuer) = super::source(row)?;
    if recipient != issuer.initiator_identity {
        return Err(durable::Error::Invalid(
            "Session end principal differs from original",
        ));
    }
    use durable::Status;
    let (state, code) = match row.status()? {
        Status::Unknown => ("unknown", None),
        Status::Interrupted => ("failed", Some("interrupted")),
        Status::Expired => ("failed", Some("expired")),
        Status::Failed(code) => (
            "failed",
            Some(crate::session_runtime::offer_journal::failure(code)),
        ),
        Status::Cancelled => ("cancelled", None),
        Status::Succeeded => ("completed", None),
        _ => return Err(durable::Error::Invalid("unfinished Session end")),
    };
    Fact {
        operation_id: std::str::from_utf8(&row.operation_id)
            .map_err(|_| durable::Error::Invalid("Session end original"))?,
        record_id: id,
        session_id: &scope.session_id,
        command_type: "session.end",
        accepted_revision: row.accepted_revision,
        session_subjects: None,
        state,
        code,
    }
    .entry(scope, row.revision)
}
