//! The installed device ledger owns connection.offer and signed controls.
//! Acceptance freezes the audience. A settled result and any public lifetime
//! observation share one append, with distinct ranks for the owner's events.
use super::durable_binding::JournalWriter;
use connect_durable as durable;
use connect_store::RuntimeJournalEntry;
use std::sync::Arc;
mod attempt;
pub(crate) use attempt::GIVEN_BACK;
#[cfg(feature = "test-support")]
pub(crate) mod catalog_probe;
mod control;
pub(crate) use control::CodecSelection;
mod delivery;
mod device;
mod finish;
mod live;
mod observation;
pub(crate) use live::{Confirmation, Operations, Registered};
pub(super) use observation::failure;
pub(crate) use observation::Observation;
mod pending;
mod ready;
mod signed;
pub(crate) use pending::Pending;
#[cfg(test)]
pub(in crate::session_runtime) mod tests;

/// Only this module can attach an owner to an accepted handle.
/// A replay never provides permission to dispatch or to finish.
pub(crate) enum Reservation {
    New(Open),
    Replay(durable::OperationRecord),
}

#[derive(Clone)]
pub(crate) struct Open {
    writer: std::sync::Weak<durable::Durable>,
    journal: Arc<dyn JournalWriter>,
    handle: Arc<durable::Accepted>,
    request: Arc<Admission>,
    attempt: Arc<attempt::Attempt>,
    committed: Arc<std::sync::OnceLock<durable::OperationRecord>>,
}

#[derive(Clone)]
pub(crate) struct Admission {
    owner: durable::PrincipalKey,
    identity: String,
    operation: String,
    digest: [u8; 32],
    source: durable::OperationSource,
    ready: Option<ready::Scope>,
    parent: Option<Arc<connect_store::ControlBinding>>,
    /// Only a revision-matching end, under the live control slot.
    pub(crate) current_end: bool,
    subjects: Vec<String>,
    audience: Option<Arc<connect_store::OfferAudience>>,
    conversation: i64,
    until: i64,
}

pub(super) fn source(
    record: &durable::OperationRecord,
) -> durable::Result<(&durable::OperationSource, &durable::OfferAuthority)> {
    let scope = record
        .source
        .as_deref()
        .ok_or(durable::Error::Invalid("missing offer source"))?;
    let authority = control::issuer(scope, record.command)
        .ok_or(durable::Error::Invalid("missing original offer authority"))?;
    Ok((scope, authority))
}

#[derive(serde::Serialize)]
struct Fact<'a> {
    operation_id: &'a str,
    record_id: &'a str,
    session_id: &'a str,
    connection_id: &'a str,
    command_type: &'static str,
    accepted_revision: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    offer_subjects: Option<&'a [String]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    control_memberships: Option<&'a [(String, u64)]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    control_binding: Option<&'a connect_store::ControlBinding>,
    state: &'a str,
    code: Option<&'a str>,
}

impl Fact<'_> {
    fn entry(
        &self,
        who: &str,
        conversation: &str,
        actor: &durable::OfferAuthority,
        revision: u64,
    ) -> durable::Result<RuntimeJournalEntry> {
        Ok(RuntimeJournalEntry::operation(
            format!("rt-{}-{revision}-0", self.record_id),
            who.into(),
            conversation.into(),
            if self.offer_subjects.is_some() {
                "operation_accepted"
            } else {
                "operation_updated"
            }
            .into(),
            serde_json::to_string(self).map_err(|_| durable::Error::Invalid("offer fact"))?,
            revision,
            Some((actor.actor_participant_id.clone(), actor.actor_epoch)),
        ))
    }
}

pub(super) fn terminal(
    record: &durable::OperationRecord,
    record_id: &str,
    owner: &str,
) -> durable::Result<RuntimeJournalEntry> {
    let (scope, authority) = source(record)?;
    if authority.initiator_identity != owner {
        return Err(durable::Error::Invalid(
            "offer owner differs from accepted issuer",
        ));
    }
    let (state, code) = match record.status()? {
        durable::Status::Unknown => ("unknown", None),
        durable::Status::Interrupted => ("failed", Some("interrupted")),
        durable::Status::Expired => ("failed", Some("expired")),
        durable::Status::Cancelled => ("cancelled", None),
        durable::Status::Succeeded => ("completed", None),
        durable::Status::Failed(code) => ("failed", Some(observation::failure(code))),
        _ => return Err(durable::Error::Invalid("unfinished offer")),
    };
    Fact {
        operation_id: std::str::from_utf8(&record.operation_id)
            .map_err(|_| durable::Error::Invalid("offer ID"))?,
        record_id,
        session_id: &scope.session_id,
        connection_id: scope
            .connection_id
            .as_deref()
            .ok_or(durable::Error::Invalid("offer connection"))?,
        command_type: control::kind(record.command, record.digest)?.name(),
        accepted_revision: record.accepted_revision,
        offer_subjects: None,
        control_memberships: None,
        control_binding: None,
        state,
        code,
    }
    .entry(owner, &scope.conversation_id, authority, record.revision)
}

pub(super) use durable::offer_audience_digest as audience_digest;

impl Admission {
    // begin_effect_kept also returns an issuance from this exact job.
    // Use the writer's one late guard for either new checkpoint. A replay
    // creates no issuance and must use the caller's current read grant.
    fn guard_issuance(
        &self,
        tx: &mut durable::Tx<'_>,
        handle: &durable::Accepted,
    ) -> durable::Result<()> {
        let until = self.until;
        let audience = self.audience.clone();
        tx.guard_accept_commit(handle, move || {
            chrono::Utc::now().timestamp_millis() < until
                && match &audience {
                    Some(audience) => audience.issuance_current(),
                    None => cfg!(test),
                }
        })
    }

    async fn reserve(
        self,
        writer: &Arc<durable::Durable>,
        journal: Arc<dyn JournalWriter>,
    ) -> durable::Result<durable::Done<Reservation>> {
        let names = &self.subjects;
        if names.is_empty()
            || names.len() > 256
            || names.iter().any(|id| id.is_empty() || id.len() > 256)
            || !names.windows(2).all(|w| w[0] < w[1])
            || names.binary_search(&self.identity).is_err()
        {
            return Err(durable::Error::Invalid("invalid offer audience"));
        }
        let command = self.command()?;
        let kind = control::kind(command, self.digest)?;
        if control::issuer(&self.source, command).map(|a| &a.initiator_identity)
            != Some(&self.identity)
        {
            return Err(durable::Error::Invalid("ordinary offer principal"));
        }
        let digest = self.record_digest()?;
        let recipients = self.journal_recipients()?;
        let reserve = self.ready.is_some().then_some(1 + names.len() as u16);
        let ids = writer.ids().clone();
        let issuing_writer = Arc::downgrade(writer);
        let guard = journal.unit().map_err(|_| durable::Error::Storage)?;
        let result = writer
            .write_retained(move |tx| {
                let actor = control::issuer(&self.source, command)
                    .ok_or(durable::Error::Invalid("missing offer authority"))?;
                if self.until <= chrono::Utc::now().timestamp_millis() {
                    return Err(durable::Error::Forbidden("expired before offer acceptance"));
                }
                let intent = durable::AcceptIntent {
                    owner: self.owner,
                    operation_id: self.operation.as_bytes(),
                    command,
                    digest: &digest,
                    session: None,
                    terminal_reserve: reserve,
                    expires_at: Some(self.until),
                    journal: Some(self.conversation),
                };
                let scope = durable::device_ledger::Scope {
                    target: recipients
                        .as_ref()
                        .and_then(|_| self.ready.as_ref().map(ready::Scope::target)),
                    request_digest: &self.digest,
                    subjects: &self.subjects,
                    recipients: recipients.as_deref(),
                };
                let answer = if self.current_end {
                    tx.accept_current_connection_end(intent, &self.source, scope)?
                } else {
                    tx.accept_device_with_source(intent, &self.source, scope)?
                };
                if let durable::Accept::New(handle) = &answer {
                    let id = ids.encode(handle.op());
                    let row = Fact {
                        operation_id: &self.operation,
                        record_id: &id,
                        session_id: &self.source.session_id,
                        connection_id: self
                            .source
                            .connection_id
                            .as_deref()
                            .ok_or(durable::Error::Invalid("offer connection"))?,
                        command_type: kind.name(),
                        accepted_revision: handle.revision(),
                        offer_subjects: Some(&self.subjects),
                        control_binding: self.parent.as_deref(),
                        control_memberships: self
                            .audience
                            .as_deref()
                            .and_then(connect_store::OfferAudience::control_memberships),
                        state: "accepted",
                        code: None,
                    }
                    .entry(
                        &self.identity,
                        &self.source.conversation_id,
                        actor,
                        handle.revision(),
                    )?;
                    journal.append_in(tx, &[row])?;
                    self.guard_issuance(tx, handle)?;
                }
                let reservation = match answer {
                    durable::Accept::New(handle) => Reservation::New(Open {
                        writer: issuing_writer,
                        journal,
                        handle: Arc::new(handle),
                        request: Arc::new(self),
                        attempt: Arc::default(),
                        committed: Arc::default(),
                    }),
                    durable::Accept::Replay(existing) => Reservation::Replay(existing),
                };
                Ok((reservation, guard))
            })
            .await?;
        Ok(durable::Done {
            value: result.value.0,
            cost: result.cost,
            group: result.group,
        })
    }
}
