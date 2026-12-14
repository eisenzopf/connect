//! Durable connection.offer results. One operation row and the existing
//! owner event commit together. The acceptance is the only journal event
//! carrying the frozen audience. A retry cannot add names to its scope.
use super::durable_binding::JournalWriter;
use connect_durable as durable;
use connect_store::RuntimeJournalEntry;
use std::sync::Arc;
mod finish;
mod live;
mod observation;
pub(crate) use live::{Operations, Registered};
pub(crate) use observation::Observation;
mod pending;
mod signed;
pub(crate) use pending::Pending;
#[cfg(test)]
mod tests;

/// Only this module can attach an owner to an accepted handle.
/// A replay never provides permission to dispatch or to finish.
pub(crate) enum Reservation {
    New(Open),
    Replay(durable::OperationRecord),
}

#[derive(Clone)]
pub(crate) struct Open {
    writer: std::sync::Weak<durable::Durable>,
    handle: Arc<durable::Accepted>,
    request: Arc<Admission>,
    committed: Arc<std::sync::OnceLock<durable::OperationRecord>>,
}

#[derive(Clone)]
pub(crate) struct Admission {
    owner: durable::PrincipalKey,
    identity: String,
    operation: String,
    digest: [u8; 32],
    source: durable::OperationSource,
    subjects: Vec<String>,
    audience: Option<Arc<connect_store::OfferAudience>>,
    conversation: i64,
    until: i64,
}

pub(super) fn source(
    record: &durable::OperationRecord,
) -> durable::Result<(&durable::OperationSource, &durable::OfferAuthority)> {
    if record.command != durable::Command::ConnectionOffer {
        return Err(durable::Error::Invalid("wrong offer command"));
    }
    let scope = record
        .source
        .as_deref()
        .ok_or(durable::Error::Invalid("missing offer source"))?;
    let authority = scope
        .offer()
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
        Ok(RuntimeJournalEntry {
            id: format!("rt-{}-{revision}-0", self.record_id),
            recipient: who.into(),
            conversation_id: conversation.into(),
            kind: if self.offer_subjects.is_some() {
                "operation_accepted"
            } else {
                "operation_updated"
            }
            .into(),
            data_json: serde_json::to_string(self)
                .map_err(|_| durable::Error::Invalid("offer fact"))?,
            resource_revision: revision,
            membership: Some((actor.actor_participant_id.clone(), actor.actor_epoch)),
        })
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
        durable::Status::Failed(_) => ("failed", None),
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
        command_type: "connection.offer",
        accepted_revision: record.accepted_revision,
        offer_subjects: None,
        state,
        code,
    }
    .entry(owner, &scope.conversation_id, authority, record.revision)
}

/// Bind an interrupted retry to exactly the identities frozen at its original
/// acceptance. The request digest already covers the signed command. Lengths
/// keep differently segmented identity lists distinct. No extra SQL on accept.
pub(super) fn audience_digest(request: &[u8; 32], subjects: &[String]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    digest.update(b"connect:connection.offer:audience:v1\0");
    digest.update(request);
    for identity in subjects {
        digest.update((identity.len() as u64).to_be_bytes());
        digest.update(identity.as_bytes());
    }
    digest.finalize().into()
}

impl Admission {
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
        if self.source.offer().map(|a| &a.initiator_identity) != Some(&self.identity) {
            return Err(durable::Error::Invalid("ordinary offer principal"));
        }
        let digest = audience_digest(&self.digest, names);
        let reserve = 1 + names.len() as u16;
        let ids = writer.ids().clone();
        let issuing_writer = Arc::downgrade(writer);
        let mut guard = journal.unit(0).map_err(|_| durable::Error::Storage)?;
        let result = writer
            .write_retained(move |tx| {
                let actor = self
                    .source
                    .offer()
                    .ok_or(durable::Error::Invalid("missing offer authority"))?;
                if self.until <= chrono::Utc::now().timestamp_millis() {
                    return Err(durable::Error::Forbidden("expired before offer acceptance"));
                }
                let answer = tx.accept_with_source(
                    durable::AcceptIntent {
                        owner: self.owner,
                        operation_id: self.operation.as_bytes(),
                        command: durable::Command::ConnectionOffer,
                        digest: &digest,
                        session: None,
                        terminal_reserve: Some(reserve),
                        expires_at: Some(self.until),
                        journal: Some(self.conversation),
                    },
                    Some(&self.source),
                )?;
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
                        command_type: "connection.offer",
                        accepted_revision: handle.revision(),
                        offer_subjects: Some(&self.subjects),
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
                    if let Some(unit) = guard.as_mut() {
                        unit.appended(1);
                    }
                }
                let reservation = match answer {
                    durable::Accept::New(handle) => Reservation::New(Open {
                        writer: issuing_writer,
                        handle: Arc::new(handle),
                        request: Arc::new(self),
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
