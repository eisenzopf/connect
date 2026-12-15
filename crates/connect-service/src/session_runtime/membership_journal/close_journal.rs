//! Encoding and verified recovery for explicit Conversation close. The
//! installation owns the subject number and historical roster. A terminal
//! Session row, never a timeout or an empty live slot, proves a child release.
use super::*;
use connect_durable::session_journal::Entry;
use connect_protocol::conversations::CloseOptions;
use connect_session_runtime::membership::close::{Child, Plan, Recovery, Scope, Ticket};
use std::collections::BTreeMap;

#[path = "close_journal/ordered.rs"]
mod ordered;
pub(super) use ordered::{Cut, Ordered};

/// Registration is explicit. No opaque value from a journal row can opt a
/// reader into this codec, and it must not shadow an installed Session kind.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Subject(i64);

impl Subject {
    pub(super) fn register(kind: i64) -> Result<Self, Refusal> {
        if kind <= 0 || matches!(kind, SUBJECT_SESSION | delivery::SUBJECT_LIFECYCLE) {
            return Err(Refusal::InvalidRequest);
        }
        Ok(Self(kind))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Reservation {
    tenant: String,
    conversation: String,
    issuer: String,
    epoch: u64,
    options: CloseOptions,
    // Each operation is the original end of the exact Session generation.
    children: Vec<(String, u64, String)>,
    recipients: Vec<(i64, i64)>,
}

pub(super) struct Checkpoint<'a> {
    pub subject: Subject,
    /// Verified directory and still-owned Sessions *at the original cut*.
    /// Do not substitute the current, possibly smaller set after restart.
    pub original: &'a Directory,
    pub owned: &'a [(SessionId, i64)],
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>, Refusal> {
    serde_jcs::to_vec(value).map_err(|_| Refusal::InvalidRequest)
}

impl Checkpoint<'_> {
    pub(super) fn scope(
        &self,
        actor: &str,
        operation: &str,
        options: &CloseOptions,
    ) -> Result<Scope, Refusal> {
        let dir = self.original;
        let issuer = dir.member(actor)?;
        if issuer.identity != actor
            || dir.closed
            || options.reason_code.is_some_and(|v| v > u16::MAX as u64)
            || options.validate().is_err()
        {
            return Err(Refusal::InvalidRequest);
        }
        let bytes = encode(&(
            "conversation.close",
            dir.tenant.as_str(),
            dir.tenant_k,
            dir.conversation.as_str(),
            dir.conversation_k,
            actor,
            issuer.principal,
            issuer.epoch,
            operation,
            options,
        ))?;
        Ok(Scope {
            actor: IdentityId::new(actor).map_err(|_| Refusal::InvalidRequest)?,
            epoch: issuer.epoch,
            conversation: dir.conversation.clone(),
            conversation_key: dir.conversation_k,
            tenant: dir.tenant.clone(),
            original: Original {
                id: OriginalId::new(operation).map_err(|_| Refusal::InvalidRequest)?,
                digest: hex::encode(Sha256::digest(bytes)),
            },
        })
    }

    pub(super) fn first(
        &self,
        ticket: &Ticket,
        options: CloseOptions,
        occurred_ms: i64,
    ) -> Result<Fact, Refusal> {
        self.encode_first(ticket.plan(), options, occurred_ms)
    }

    fn encode_first(
        &self,
        plan: &Plan,
        options: CloseOptions,
        occurred_ms: i64,
    ) -> Result<Fact, Refusal> {
        let dir = self.original;
        let issuer = plan.scope.actor.as_str();
        let mutation_id = plan.scope.original.id.as_str().to_owned();
        if self.scope(issuer, &mutation_id, &options)? != plan.scope
            || dir.revision() != plan.revision
            || options
                .expected_revision
                .is_some_and(|r| r != plan.revision)
            || plan.children.len() != self.owned.len()
        {
            return Err(Refusal::WrongScope);
        }
        let mut owned = self.owned.iter().cloned().collect::<BTreeMap<_, _>>();
        let mut children = Vec::with_capacity(plan.children.len());
        for child in &plan.children {
            let key = i64::try_from(child.generation).map_err(|_| Refusal::WrongScope)?;
            if key <= 0 || owned.remove(&child.session) != Some(key) {
                return Err(Refusal::WrongScope);
            }
            children.push((
                child.session.as_str().into(),
                child.generation,
                child.operation.as_str().into(),
            ));
        }
        let mut recipients = Vec::new();
        for (alias, member) in &dir.members {
            if alias == &member.identity {
                recipients.push((
                    member.principal,
                    i64::try_from(member.epoch).map_err(|_| Refusal::StaleEpoch)?,
                ));
            }
        }
        recipients.sort_unstable();
        let immediate = children.is_empty();
        let body = Reservation {
            tenant: dir.tenant.as_str().into(),
            conversation: dir.conversation.as_str().into(),
            issuer: issuer.into(),
            epoch: plan.scope.epoch,
            options,
            children,
            recipients,
        };
        let mut digest = [0; 32];
        hex::decode_to_slice(&plan.scope.original.digest, &mut digest)
            .map_err(|_| Refusal::InvalidRequest)?;
        Ok(Fact {
            tenant_k: dir.tenant_k,
            conversation_k: Some(dir.conversation_k),
            session_k: None,
            subject_kind: self.subject.0,
            subject_k: dir.conversation_k,
            actor_k: dir.member(issuer)?.principal,
            revision: Some(plan.revision as i64 + i64::from(immediate)),
            occurred_ms,
            phase: if immediate {
                Phase::Immediate {
                    mutation_id,
                    digest,
                }
            } else {
                Phase::Admission {
                    mutation_id,
                    digest,
                }
            },
            body: encode(&body)?,
            deliveries: if immediate { body.deliveries() } else { vec![] },
        })
    }

    /// Verify every row before installing a fence. The caller passes only
    /// releases from the validated Session history. The returned Final still
    /// requires a guarded append before the owner may observe Closed.
    pub(super) fn restore(
        &self,
        owner: &mut Conversation,
        first: &Entry,
        ends: &[Entry],
        committed: Option<&Entry>,
        capacity: usize,
        now_ms: i64,
    ) -> Result<(Recovery, Option<Fact>), Refusal> {
        let (id, immediate) = match &first.fact.phase {
            Phase::Immediate { mutation_id, .. } => (mutation_id, true),
            Phase::Admission { mutation_id, .. } => (mutation_id, false),
            _ => return Err(Refusal::WrongState),
        };
        let body: Reservation =
            serde_json::from_slice(&first.fact.body).map_err(|_| Refusal::InvalidRequest)?;
        if first.seq <= 0
            || (immediate && committed.is_some())
            || body.children.len() >= capacity
            || ends.len() > body.children.len()
        {
            return Err(Refusal::WrongScope);
        }
        let mut children = Vec::with_capacity(body.children.len());
        for (session, generation, operation) in &body.children {
            children.push(Child {
                session: SessionId::new(session).map_err(|_| Refusal::WrongScope)?,
                generation: *generation,
                operation: OriginalId::new(operation).map_err(|_| Refusal::WrongScope)?,
            });
        }
        let plan = Plan {
            scope: self.scope(&body.issuer, id, &body.options)?,
            revision: self.original.revision(),
            children,
        };
        if self.encode_first(&plan, body.options.clone(), first.fact.occurred_ms)? != first.fact {
            return Err(Refusal::WrongScope);
        }
        let mut joined = Vec::with_capacity(ends.len());
        for entry in ends {
            let child = body.release(&first.fact, &entry.fact)?;
            joined.push((child, entry.seq));
        }
        let mut append = None;
        if !immediate && ends.len() == plan.children.len() {
            let mut fact = first.fact.clone();
            fact.phase = Phase::Final {
                original_seq: first.seq,
            };
            fact.revision = Some(plan.revision as i64 + 1);
            fact.occurred_ms = committed.map_or(now_ms, |row| row.fact.occurred_ms);
            fact.body = encode(&serde_json::json!({
                "closed":true, "options":body.options,
                "joined":joined.iter().map(|(_, seq)| *seq).collect::<Vec<_>>()
            }))?;
            fact.deliveries = body.deliveries();
            if let Some(row) = committed {
                if row.fact != fact {
                    return Err(Refusal::WrongScope);
                }
            } else {
                append = Some(fact);
            }
        }
        let state = owner.recover_close(
            plan,
            (!immediate).then_some(first.seq),
            &joined,
            if immediate {
                Some(first.seq)
            } else {
                committed.map(|row| row.seq)
            },
            capacity,
        )?;
        Ok((state, append))
    }
}

impl Reservation {
    fn deliveries(&self) -> Vec<Delivery> {
        self.recipients
            .iter()
            .map(|&(recipient_k, epoch)| Delivery {
                recipient_k,
                membership_epoch: Some(epoch),
                projection: 1,
            })
            .collect()
    }

    fn release(&self, first: &Fact, row: &Fact) -> Result<Child, Refusal> {
        let body: Body = serde_json::from_slice(&row.body).map_err(|_| Refusal::InvalidRequest)?;
        let id = &body.request.operation_id;
        if row.tenant_k != first.tenant_k
            || row.conversation_k != first.conversation_k
            || row.subject_kind != SUBJECT_SESSION
            || row.session_k != Some(row.subject_k)
            || row.actor_k != first.actor_k
            || row.revision != Some(body.revision as i64)
            || !matches!(&row.phase, Phase::Immediate { mutation_id, .. } if mutation_id == id)
            || body.issuer.principal != first.actor_k
            || body.issuer.identity != self.issuer
            || body.issuer.epoch != self.epoch
            || body.tenant != self.tenant
            || body.request.conversation_id != self.conversation
            || !body.terminal
            || body.initial
            || body.record_retention.is_none()
            || !matches!(body.request.action, Action::End { .. })
        {
            return Err(Refusal::WrongScope);
        }
        Ok(Child {
            session: SessionId::new(&body.request.session_id).map_err(|_| Refusal::WrongScope)?,
            generation: row.subject_k.try_into().map_err(|_| Refusal::WrongScope)?,
            operation: OriginalId::new(id).map_err(|_| Refusal::WrongScope)?,
        })
    }
}
