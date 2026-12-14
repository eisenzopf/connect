//! Session termination lives in the same issuer-scoped operation namespace
//! as other runtime commands. It never acquires a Connection's authority.
use super::durable_binding::JournalWriter;
use connect_durable as durable;
use connect_protocol::session_control::{Action, Request};
use std::sync::Arc;

mod dispatch;
mod entry;
mod holds;
pub(crate) use holds::EndHolds;
mod journal;
mod local;
mod observation;
mod physical;
mod recovery;
pub(crate) use recovery::UnresolvedEnds;
mod routing;
pub(crate) use routing::{admit, Input};
pub(super) use journal::terminal;
pub(crate) use observation::Observation;

pub(super) fn source(
    row: &durable::OperationRecord,
) -> durable::Result<(&durable::OperationSource, &durable::OfferAuthority)> {
    let scope = row
        .source
        .as_deref()
        .filter(|s| {
            row.command == durable::Command::SessionEnd
                && s.connection_id.is_none()
                && s.expected_revision.is_some()
                && row.expires_at.is_some()
                && row.journal.is_some()
        })
        .ok_or(durable::Error::Invalid("missing Session end scope"))?;
    Ok((
        scope,
        scope
            .session_end()
            .ok_or(durable::Error::Invalid("missing Session issuer"))?,
    ))
}

pub(crate) enum Reservation<T = durable::Accepted> {
    New(T),
    Replay(durable::OperationRecord),
}

/// Created under the issuer and Session fences. Only immutable subjects
/// travel to the writer. The physical owner rechecks its grant at dispatch.
pub(crate) struct Admission {
    owner: durable::PrincipalKey,
    operation: String,
    digest: [u8; 32],
    scope: durable::OperationSource,
    subjects: Vec<String>,
    conversation: i64,
    until: i64,
}

impl Admission {
    pub(super) fn from_grant(
        grant: &connect_store::RuntimeSessionEnd,
    ) -> durable::Result<Arc<Self>> {
        let expires = grant
            .expires_at()
            .checked_mul(1_000)
            .ok_or(durable::Error::Invalid("Session end expiry"))?;
        Self::new(
            grant.principal(),
            grant.issuer(),
            grant.request().clone(),
            grant.subjects().to_vec(),
            grant.conversation_key(),
            expires,
        )
        .map(Arc::new)
    }

    pub(crate) fn new(
        owner: durable::PrincipalKey,
        issuer: durable::OfferAuthority,
        mut request: Request,
        subjects: Vec<String>,
        conversation: i64,
        until: i64,
    ) -> durable::Result<Self> {
        request
            .normalize()
            .map_err(|_| durable::Error::Invalid("Session end input"))?;
        if !matches!(request.action, Action::End { .. })
            || request
                .by_participant
                .as_ref()
                .is_some_and(|id| id != &issuer.actor_participant_id)
            || request
                .expected_revision
                .is_none_or(|v| v >= 9_007_199_254_740_991)
            || subjects.is_empty()
            || subjects.len() > 256
            || subjects.iter().any(|id| id.is_empty() || id.len() > 256)
            || !subjects.windows(2).all(|w| w[0] < w[1])
            || subjects.binary_search(&issuer.initiator_identity).is_err()
        {
            return Err(durable::Error::Invalid("invalid Session end or audience"));
        }
        let digest = durable::session_end_digest(
            &serde_json::to_vec(&request)
                .map_err(|_| durable::Error::Invalid("Session end digest"))?,
        );
        Ok(Self {
            owner,
            operation: request.operation_id,
            digest,
            scope: durable::OperationSource {
                conversation_id: request.conversation_id,
                session_id: request.session_id,
                connection_id: None,
                expected_revision: request.expected_revision,
                authority: Some(durable::OperationAuthority::SessionEnd(issuer)),
            },
            subjects,
            conversation,
            until,
        })
    }

    #[cfg(test)]
    pub(crate) async fn reserve(
        self: Arc<Self>,
        writer: &durable::Durable,
        journal: Arc<dyn JournalWriter>,
    ) -> durable::Result<Reservation> {
        self.accept_with(writer, journal, |_, handle| Ok(handle))
            .await
    }

    // The production dispatch is part of the accepting transaction. An
    // expired grant or a refused effect cannot strand an accepted command.
    async fn accept_with<T: Send + 'static>(
        self: Arc<Self>,
        writer: &durable::Durable,
        journal: Arc<dyn JournalWriter>,
        begin: impl FnOnce(&mut durable::Tx<'_>, durable::Accepted) -> durable::Result<T>
            + Send
            + 'static,
    ) -> durable::Result<Reservation<T>> {
        let ids = writer.ids().clone();
        let mut unit = journal.unit(1).map_err(|_| durable::Error::Storage)?;
        let original = writer
            .write_retained(move |tx| {
                if self.until <= chrono::Utc::now().timestamp_millis() {
                    return Err(durable::Error::Forbidden("expired Session end"));
                }
                let input = durable::AcceptIntent {
                    owner: self.owner,
                    command: durable::Command::SessionEnd,
                    operation_id: self.operation.as_bytes(),
                    digest: &self.digest,
                    session: None,
                    terminal_reserve: None,
                    expires_at: Some(self.until),
                    journal: Some(self.conversation),
                };
                let admission = match tx.accept_with_source(input, Some(&self.scope))? {
                    durable::Accept::Replay(saved) => Reservation::Replay(saved),
                    durable::Accept::New(handle) => {
                        let event =
                            journal::accepted(&self, &ids.encode(handle.op()), handle.revision())?;
                        journal.append_in(tx, &[event])?;
                        if let Some(unit) = unit.as_mut() {
                            unit.appended(1);
                        }
                        Reservation::New(begin(tx, handle)?)
                    }
                };
                Ok((admission, unit))
            })
            .await?;
        Ok(original.value.0)
    }
}

#[cfg(test)]
mod tests;
