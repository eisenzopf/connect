//! Atomic R2 invitation turns and cold lookup under current membership.
use crate::{
    membership::SessionRoster,
    session_invitations::{Action, Original, Record, Request},
    session_invitees::{self, Slots},
    session_receipt::Receipt,
    Accept, AcceptIntent, Basis, Error, EventKind, JournalEvent, Membership, Outcome, Reads,
    Recipient, Resource, ResourceKind, Result, Source, SourceKind, Tx, MAX_MEMBERS,
};
use std::collections::BTreeSet;

impl Tx<'_> {
    /// Record an authorized Session owner's complete turn. This checks the
    /// durable scope, never grants manager or delivery permissions.
    /// A post-accept refusal rolls back even when a caller catches the error.
    pub fn session_invitation(&mut self, mut request: Request) -> Result<Record> {
        if request.audience.is_empty() || request.audience.len() > MAX_MEMBERS {
            return Err(Error::Invalid("invitation audience"));
        }
        request.audience.sort_unstable();
        request.action.validate()?;
        let original = &request.original;
        let intent = AcceptIntent {
            owner: original.actor.principal,
            operation_id: &original.operation_id,
            command: request.action.command(),
            digest: &original.digest,
            session: Some(original.session),
            terminal_reserve: None,
            expires_at: None,
            journal: Some(original.conversation.get()),
        };
        let accepted = self.accept(intent)?;
        let result = self.apply_invitation(request, accepted);
        match result {
            Ok(record) => Ok(record),
            Err(e) => self.poison(e),
        }
    }

    fn apply_invitation(&mut self, request: Request, accepted: Accept) -> Result<Record> {
        let original = &request.original;
        let roster = original.roster(&self.reads())?;
        let revision = match request.base_revision {
            Some(base) => base
                .checked_add(1)
                .filter(|r| *r <= 9_007_199_254_740_991)
                .ok_or(Error::Invalid("Session revision"))?,
            None => 0,
        };
        let handle = match accepted {
            Accept::Replay(op) => {
                let old = Receipt::restore(&self.reads(), original, &roster, op)?;
                if old.revision != revision
                    || old.action != request.action
                    || old.audience != request.audience
                {
                    return Err(Error::Conflict("different invitation original"));
                }
                return Ok(old);
            }
            Accept::New(h) if h.revision() == 1 => h,
            _ => return Err(Error::Conflict("unrelated original attempt")),
        };
        if roster.revision != request.conversation_revision {
            return Err(Error::Stale {
                current: roster.revision,
            });
        }
        if roster.terminal.is_some() || roster.session_revision != request.base_revision {
            return Err(Error::Conflict("stale or ended Session invitation"));
        }
        match &request.action {
            Action::Issue { offer, .. } if revision > 0 => {
                let raw = session_invitees::initial_offer(&self.reads(), original.session.get())?;
                Receipt::same_offer(&raw, offer)?;
            }
            Action::Decline { source, .. }
                if roster.members.get(&source.issuer.principal) != Some(&source.issuer.epoch) =>
            {
                return Err(Error::Forbidden("stale original issuer"));
            }
            _ => {}
        }
        let mut slots = if revision == 0 {
            Slots::new()
        } else {
            session_invitees::current(&self.reads(), original, &roster)?
        };
        let ended = request.validate_targets(&mut slots, handle.op().get(), revision)?;
        let members = &request.audience;
        if !slots.values().map(|s| &s.member).eq(members.iter())
            || members
                .iter()
                .any(|m| roster.members.get(&m.principal) != Some(&m.epoch))
            || members
                .iter()
                .map(|m| &m.participant)
                .collect::<BTreeSet<_>>()
                .len()
                != members.len()
        {
            return Err(Error::Forbidden("Session invitation audience"));
        }
        let key = handle.op().get();
        self.advance_invitation(
            original.conversation,
            original.session,
            request.base_revision,
            revision,
            ended.then_some(key),
        )?;
        session_invitees::write(self, &request, key, revision, &slots)?;
        let payload = Receipt::encode(&request, revision, ended, &slots)?;
        let operation = self.finish(handle, Outcome::Succeeded(Some(&payload)))?;
        let recipients: Vec<_> = members
            .iter()
            .map(|m| Recipient {
                recipient: m.principal,
                epoch: Some(m.epoch),
                membership: Some(Membership { epoch: m.epoch }),
            })
            .collect();
        // The first topology revision is zero. Durable journal revisions start
        // at one. No private operation name or pending audience goes on the wire.
        let resource_revision = revision + 1;
        self.append(&JournalEvent {
            tenant: original.actor.principal.tenant(),
            conversation: original.conversation,
            kind: EventKind::SessionControl,
            resource: Resource {
                kind: ResourceKind::Session,
                key: original.session.get(),
            },
            resource_revision,
            operation: Some(&operation.link()),
            source: Some(Source {
                kind: SourceKind::OperationLedger,
                correlation: &key.to_be_bytes(),
            }),
            body: None,
            observed_at: None,
            basis: Basis { resource_revision },
            recipients: &recipients,
        })?;
        Ok(Record {
            operation,
            actor: request.original.actor,
            audience: request.audience,
            revision,
            ended,
            action: request.action,
        })
    }
}

impl Original {
    fn roster(&self, reads: &Reads<'_>) -> Result<SessionRoster> {
        let roster = reads.session_roster(
            self.actor.principal.tenant(),
            self.conversation,
            self.session,
        )?;
        if roster.members.get(&self.actor.principal) != Some(&self.actor.epoch) {
            return Err(Error::Forbidden("inactive invitation actor"));
        }
        Ok(roster)
    }
}

impl Reads<'_> {
    /// Cold historical receipt, scoped to the original actor, Session and
    /// digest. This cannot mint a current credential or delivery permission.
    pub fn session_invitation(&self, original: &Original) -> Result<Option<Record>> {
        let Some(operation) = self.operation(original.actor.principal, &original.operation_id)?
        else {
            return Ok(None);
        };
        let roster = original.roster(self)?;
        Receipt::restore(self, original, &roster, operation).map(Some)
    }
}
