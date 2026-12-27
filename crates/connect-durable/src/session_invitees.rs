//! Immutable invitation originals and a reversible Rust view of open targets.
use crate::{
    check,
    membership::{bytes, Directory},
    originals::Name,
    session_invitations::{Action, Member, Offer, Origin, Original, Record, Request},
    session_journal::{expiry_key, Delivery, Entry, Fact, Phase, SUBJECT_INVITATION},
    session_receipt::Receipt,
    Error, OpKey, OperationRecord, OperationState, PrincipalKey, Result, SessionKey, MAX_MEMBERS,
};
use connect_orchestration::typed::{
    connection_selection::{GuardValues, SessionEngagement as Engagement},
    invitation, Refusal,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};

pub(crate) type Slots = BTreeMap<PrincipalKey, Slot>;
#[derive(Clone)]
pub(crate) struct Slot {
    pub member: Member,
    pub issue: i64,
    pub source: Origin,
    pub creator: bool,
    pub resolved: Option<i64>,
}
impl Slot {
    pub(crate) fn pending(&self) -> bool {
        !self.creator && self.resolved.is_none()
    }
}

#[derive(Default)]
pub(crate) struct Book {
    sessions: HashMap<SessionKey, LiveSession>,
    /// Sequence of the public delivery in the library's period cursor.
    inbox: HashMap<(i64, crate::ConversationKey), BTreeMap<i64, (OpKey, u64)>>,
    pub(crate) last_cursor: i64,
    pub(crate) issued: HashMap<String, OpKey>,
    pub(crate) records: HashMap<OpKey, Record>,
    names: HashMap<Name, OpKey>,
    pub(crate) decisions: HashMap<(OpKey, PrincipalKey), OpKey>,
}
struct LiveSession {
    // Reconstructed from the authenticated reservation on replay. Pending
    // target changes alone supply neither acceptance nor media readiness.
    engagement: Engagement,
    revision: u64,
    slots: Slots,
    offer: Offer,
}
pub(crate) struct Prior {
    session: SessionKey,
    old: Option<LiveSession>,
    old_cursor: i64,
    conversation: crate::ConversationKey,
    op: OpKey,
    decisions: Vec<(OpKey, PrincipalKey)>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Turn {
    pub request: Request,
    pub owner_epoch: u64,
    pub cursor: i64,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Payload<T> {
    turn: T,
    witness: [u8; 32],
}

pub(crate) fn name(o: &Original) -> Name {
    Name::new(
        o.actor.principal.tenant().get(),
        o.actor.principal.get(),
        &o.operation_id,
    )
}
impl Turn {
    pub fn normalize(&mut self) -> Result<()> {
        check::key_bytes(&self.request.original.operation_id, "operation_id")?;
        if self.owner_epoch == 0
            || self.owner_epoch > i64::MAX as u64
            || self.request.audience.is_empty()
            || self.request.audience.len() > MAX_MEMBERS
        {
            return Err(Error::Invalid("invitation audience"));
        }
        self.request.audience.sort_unstable();
        self.request.action.validate()
    }

    pub fn revision(&self) -> Result<u64> {
        self.request.base_revision.map_or(Ok(0), |base| {
            base.checked_add(1)
                .filter(|r| *r <= 9_007_199_254_740_991)
                .ok_or(Error::Invalid("Session revision"))
        })
    }

    pub fn fact(
        &self,
        ids: &crate::IdCodec,
        installation: &[u8; 16],
        seq: i64,
        op: OpKey,
        at: i64,
    ) -> Result<Fact> {
        let witness = ids.close_witness(
            installation,
            &bytes(&("invite/v1", seq, op.get(), at, self))?,
        );
        let original = &self.request.original;
        Ok(Fact {
            tenant_k: original.actor.principal.tenant().get(),
            conversation_k: Some(original.conversation.get()),
            session_k: Some(original.session.get()),
            subject_kind: SUBJECT_INVITATION,
            subject_k: op.get(),
            actor_k: original.actor.principal.get(),
            revision: Some(self.revision()? as i64),
            occurred_ms: at,
            phase: Phase::Immediate {
                mutation_id: expiry_key(&original.operation_id)?,
                digest: original.digest,
            },
            deliveries: self
                .request
                .audience
                .iter()
                .map(|m| Delivery {
                    recipient_k: m.principal.get(),
                    membership_epoch: Some(m.epoch as i64),
                    projection: 1,
                })
                .collect(),
            body: bytes(&Payload {
                turn: self,
                witness,
            })?,
        })
    }
}
impl Book {
    pub(crate) fn lookup(&self, name: Name) -> Option<&OperationRecord> {
        self.record(*self.names.get(&name)?)
    }
    pub(crate) fn record(&self, key: OpKey) -> Option<&OperationRecord> {
        self.records.get(&key).map(|r| &r.operation)
    }
    pub(crate) fn original(&self, o: &Original, directory: &Directory) -> Result<Option<&Record>> {
        let Some(op) = self.names.get(&name(o)) else {
            return Ok(None);
        };
        let record = self.records.get(op).ok_or(Error::Storage)?;
        if record.actor != o.actor
            || record.operation.digest != o.digest
            || record.operation.session != Some(o.session)
            || record.operation.journal != Some(o.conversation.get())
        {
            return Err(Error::Conflict("different invitation original"));
        }
        if record
            .audience
            .iter()
            .any(|m| !directory.active(o.conversation, o.session, m.principal, m.epoch))
        {
            return Err(Error::Forbidden("inactive invitation actor"));
        }
        Ok(Some(record))
    }
    pub(crate) fn restore(
        &mut self,
        entry: &Entry,
        directory: &Directory,
        ids: &crate::IdCodec,
        installation: &[u8; 16],
    ) -> Result<()> {
        let Payload { mut turn, .. }: Payload<Turn> =
            serde_json::from_slice(&entry.fact.body).map_err(|_| Error::Storage)?;
        turn.normalize()?;
        let op = OpKey(entry.fact.subject_k);
        let at = entry.fact.occurred_ms;
        if turn.fact(ids, installation, entry.seq, op, at)? != entry.fact {
            return Err(Error::Storage);
        }
        self.apply(&turn, directory, &entry.fact)?;
        Ok(())
    }

    pub(crate) fn apply(
        &mut self,
        turn: &Turn,
        directory: &Directory,
        fact: &Fact,
    ) -> Result<Prior> {
        let op = OpKey(fact.subject_k);
        let at = fact.occurred_ms;
        let request = &turn.request;
        let o = &request.original;
        let actor = &o.actor;
        let roster = directory.roster(actor.principal.tenant(), o.conversation, o.session)?;
        let current_actor = roster.members.get(&actor.principal) == Some(&actor.epoch);
        if !current_actor {
            return Err(Error::Forbidden("inactive invitation actor"));
        }
        if turn.cursor <= self.last_cursor
            || op.get() <= 0
            || self.records.contains_key(&op)
            || self.names.contains_key(&name(o))
        {
            return Err(Error::Conflict("different invitation original"));
        }
        if roster.revision != request.conversation_revision {
            return Err(Error::Stale {
                current: roster.revision,
            });
        }
        let previous = self.sessions.get(&o.session);
        if previous.is_some_and(|s| matches!(s.engagement, Engagement::Ending | Engagement::Ended))
            || previous.map(|s| s.revision) != request.base_revision
        {
            return Err(Error::Conflict("stale or ended Session invitation"));
        }
        let revision = turn.revision()?;
        let mut slots = previous.map(|s| s.slots.clone()).unwrap_or_default();
        slots.retain(|p, s| roster.members.get(p) == Some(&s.member.epoch));
        if let Action::Decline { source, .. } = &request.action {
            if roster.members.get(&source.issuer.principal) != Some(&source.issuer.epoch) {
                return Err(Error::Forbidden("stale original issuer"));
            }
        }
        request.validate_targets(&mut slots, op.get(), revision)?;
        if !slots
            .values()
            .map(|s| &s.member)
            .eq(request.audience.iter())
            || request
                .audience
                .iter()
                .any(|m| roster.members.get(&m.principal) != Some(&m.epoch))
            || request
                .audience
                .iter()
                .map(|m| &m.participant)
                .collect::<BTreeSet<_>>()
                .len()
                != request.audience.len()
        {
            return Err(Error::Forbidden("Session invitation audience"));
        }
        let mut decisions = Vec::new();
        let mut engagement = previous.map_or(Engagement::Absent, |s| s.engagement);
        let offer = match &request.action {
            Action::Issue {
                invitation_id,
                offer,
                targets,
            } => {
                // Only an absent Session has no base revision, as checked
                // above. Its initial chart revision is zero.
                engagement = invitation::reserve(
                    engagement,
                    targets.len(),
                    GuardValues {
                        fact_current_authority: current_actor,
                        event_revision: Some(request.base_revision.unwrap_or(0)),
                        fact_revision: Some(previous.map_or(0, |s| s.revision)),
                        fact_reserved_capacity: slots.len() <= MAX_MEMBERS,
                        ..Default::default()
                    },
                )
                .map_err(|error| match error {
                    Refusal::GuardRejected("hasInvitees" | "finiteCapacity") => {
                        Error::Invalid("invitation offer")
                    }
                    Refusal::GuardRejected("currentAuthority") => {
                        Error::Forbidden("inactive invitation actor")
                    }
                    Refusal::GuardRejected("currentRevision") | Refusal::OutOfState => {
                        Error::Conflict("Session invitation state")
                    }
                    _ => Error::Storage,
                })?;
                if self.issued.contains_key(invitation_id) {
                    return Err(Error::Conflict("invitation ID already issued"));
                }
                if previous.is_some_and(|s| {
                    s.offer.medium != offer.medium
                        || s.offer.intent != offer.intent
                        || s.offer.capabilities != offer.capabilities
                }) {
                    return Err(Error::Conflict("changed Session invitation offer"));
                }
                offer.clone()
            }
            _ => {
                engagement = request.apply_decision(
                    &mut slots,
                    engagement,
                    current_actor,
                    fact,
                    &mut decisions,
                )?;
                if decisions.iter().any(|key| self.decisions.contains_key(key)) {
                    return Err(Error::Storage);
                }
                previous.ok_or(Error::Storage)?.offer.clone()
            }
        };
        // Terminal for the invitation ledger. The Session owner performs
        // any physical fencing and joining required by the ending row.
        let ended = engagement == Engagement::Ending;
        let operation = OperationRecord {
            op,
            owner: actor.principal,
            operation_id: o.operation_id.clone(),
            command: request.action.command(),
            digest: o.digest,
            session: Some(o.session),
            state: OperationState::Succeeded,
            code: None,
            revision: 2,
            owner_epoch: turn.owner_epoch,
            terminal_reserve: None,
            expires_at: None,
            accepted_at: at,
            accepted_revision: 1,
            updated_at: at,
            source: None,
            finished_at: Some(at),
            journal: Some(o.conversation.get()),
            outcome: Some(Receipt::encode(request, revision, ended, &slots)?),
            attempts: Vec::new(),
        };
        if let Action::Issue { invitation_id, .. } = &request.action {
            self.issued.insert(invitation_id.clone(), op);
        }
        for key in &decisions {
            self.decisions.insert(*key, op);
        }
        let old_cursor = std::mem::replace(&mut self.last_cursor, turn.cursor);
        for m in &request.audience {
            self.inbox
                .entry((m.principal.get(), o.conversation))
                .or_default()
                .insert(turn.cursor, (op, m.epoch));
        }
        self.names.insert(name(o), op);
        self.records.insert(
            op,
            Record {
                operation,
                actor: actor.clone(),
                audience: request.audience.clone(),
                conversation_revision: request.conversation_revision,
                revision,
                ended,
                action: request.action.clone(),
            },
        );
        let old = self.sessions.insert(
            o.session,
            LiveSession {
                engagement,
                revision,
                slots,
                offer,
            },
        );
        Ok(Prior {
            session: o.session,
            old,
            op,
            decisions,
            old_cursor,
            conversation: o.conversation,
        })
    }
    pub(crate) fn after(
        &self,
        recipient: i64,
        conversation: crate::ConversationKey,
        cursor: i64,
        limit: usize,
        into: &mut Vec<crate::JournalRecord>,
    ) -> Result<()> {
        use std::ops::Bound::{Excluded, Unbounded};
        let Some(entries) = self.inbox.get(&(recipient, conversation)) else {
            return Ok(());
        };
        for (&seq, &(op, epoch)) in entries.range((Excluded(cursor), Unbounded)).take(limit) {
            let o = self.records.get(&op).ok_or(Error::Storage)?;
            into.push(crate::JournalRecord {
                seq,
                recipient_epoch: Some(epoch),
                conversation,
                kind: crate::EventKind::SessionControl,
                op: Some(op),
                resource_kind: crate::ResourceKind::Session,
                resource_key: o.operation.session.ok_or(Error::Storage)?.get(),
                resource_revision: o.revision + 1,
                source_kind: crate::SourceKind::OperationLedger,
                correlation: op.get().to_be_bytes().to_vec(),
                body: None,
                observed_at: o.operation.updated_at,
            });
        }
        Ok(())
    }

    pub(crate) fn undo(&mut self, prior: Prior) {
        if let Some(record) = self.records.remove(&prior.op) {
            if let Action::Issue { invitation_id, .. } = record.action {
                self.issued.remove(&invitation_id);
            }
            for m in &record.audience {
                let key = (m.principal.get(), prior.conversation);
                if let Some(entries) = self.inbox.get_mut(&key) {
                    entries.remove(&self.last_cursor);
                    if entries.is_empty() {
                        self.inbox.remove(&key);
                    }
                }
            }
            self.last_cursor = prior.old_cursor;
            let p = record.actor.principal;
            self.names.remove(&Name::new(
                p.tenant().get(),
                p.get(),
                &record.operation.operation_id,
            ));
        }
        for key in prior.decisions {
            self.decisions.remove(&key);
        }
        if let Some(old) = prior.old {
            self.sessions.insert(prior.session, old);
        } else {
            self.sessions.remove(&prior.session);
        }
    }
}
