//! Encoding and verified recovery for explicit Conversation close. The
//! installation owns the subject number and historical roster. A terminal
//! Session row, never a timeout or an empty live slot, proves a child release.
use super::*;
use connect_durable::session_journal::{Entry, SUBJECT_CONVERSATION_CLOSE};
use connect_protocol::conversations::CloseOptions;
use connect_session_runtime::membership::close::{Child, Plan, Recovery, Scope, Ticket};
use std::collections::BTreeMap;

#[path = "close_journal/driver.rs"]
mod driver;
#[path = "close_journal/installed.rs"]
mod installed;
pub(super) use installed::Record;
#[path = "close_journal/ordered.rs"]
mod ordered;
#[path = "close_journal/status.rs"]
mod status;
pub(super) use driver::Command;
#[cfg(test)]
pub(super) use driver::CHILD_OUT_OF_STATE;
pub(super) use ordered::{Cut, Ordered};

/// Registration is explicit. No opaque value from a journal row can opt a
/// reader into this codec, and it must not shadow an installed Session kind.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Subject(i64);

impl Subject {
    pub(super) fn register(kind: i64) -> Result<Self, Refusal> {
        (kind == SUBJECT_CONVERSATION_CLOSE)
            .then_some(Self(kind))
            .ok_or(Refusal::InvalidRequest)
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
    // Authenticated protocol of this cut. Absence of a child receipt in
    // a reservation predating write-before-IO cannot prove non-issuance.
    end_attempts: EndAttempts,
    // Each operation is the original end of the exact Session generation.
    children: Vec<(String, u64, String)>,
    // Only the original active appearances. No history shares, profile
    // labels, credential material or live grants are stored here.
    owner: String,
    tenant_label: String,
    roster: Vec<Member>,
    witness: String,
}

#[derive(Serialize, Deserialize)]
enum EndAttempts {
    BeforeExternalIo,
}

pub(super) struct Checkpoint<'a> {
    pub subject: Subject,
    pub journal: &'a Durable,
    /// Verified directory and still-owned Sessions *at the original cut*.
    /// Do not substitute the current, possibly smaller set after restart.
    pub original: &'a Directory,
    pub owned: &'a [(SessionId, i64)],
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>, Refusal> {
    // The private address, generation and sequence fields are full-width
    // integers. JCS rounds them through f64, which can bind two distinct
    // children to the same witness. Keep stable field order and exact IDs.
    let mut data = serde_json::to_value(value).map_err(|_| Refusal::InvalidRequest)?;
    data.sort_all_objects();
    serde_json::to_vec(&data).map_err(|_| Refusal::InvalidRequest)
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
        let revoked = dir.revoked.read().map_err(|_| Refusal::Unavailable)?;
        let mut roster: Vec<_> = dir
            .members
            .iter()
            .filter(|(alias, member)| {
                alias.as_str() == member.identity && !revoked.contains(&member.identity)
            })
            .map(|(_, member)| member.as_ref().clone())
            .collect();
        drop(revoked);
        roster.sort_unstable_by_key(|member| member.principal);
        if roster.is_empty()
            || roster
                .iter()
                .any(|member| i64::try_from(member.epoch).is_err())
        {
            return Err(Refusal::StaleEpoch);
        }
        let immediate = children.is_empty();
        let mut body = Reservation {
            tenant: dir.tenant.as_str().into(),
            conversation: dir.conversation.as_str().into(),
            issuer: issuer.into(),
            epoch: plan.scope.epoch,
            options,
            end_attempts: EndAttempts::BeforeExternalIo,
            children,
            owner: dir.owner_identity.as_str().into(),
            tenant_label: dir.tenant_label.clone(),
            roster,
            witness: String::new(),
        };
        let mut digest = [0; 32];
        hex::decode_to_slice(&plan.scope.original.digest, &mut digest)
            .map_err(|_| Refusal::InvalidRequest)?;
        let mut fact = Fact {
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
            body: Vec::new(),
            deliveries: if immediate { body.deliveries() } else { vec![] },
        };
        let bytes = body.canonical(&fact)?;
        body.witness = hex::encode(
            self.journal
                .ids()
                .close_witness(&self.journal.installation_id(), &bytes),
        );
        fact.body = encode(&body)?;
        Ok(fact)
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
        let body = Reservation::verified(self.journal, &first.fact)?;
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
            let fact = body.final_fact(
                self.journal,
                first,
                &joined.iter().map(|(_, seq)| *seq).collect::<Vec<_>>(),
                committed.map_or(now_ms, |row| row.fact.occurred_ms),
            )?;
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
    // Sign only an empty witness slot and an explicit immutable envelope.
    // The phase and mutation name are bound separately from the request
    // digest. The inbox rows are regenerated from the same sealed roster.
    fn canonical(&self, first: &Fact) -> Result<Vec<u8>, Refusal> {
        first
            .close_witness_input(serde_json::to_value(self).map_err(|_| Refusal::InvalidRequest)?)
            .map_err(|_| Refusal::WrongScope)
    }

    fn verified(journal: &Durable, first: &Fact) -> Result<Self, Refusal> {
        let mut body: Self =
            serde_json::from_slice(&first.body).map_err(|_| Refusal::InvalidRequest)?;
        if first.subject_kind != SUBJECT_CONVERSATION_CLOSE
            || first.session_k.is_some()
            || first.conversation_k != Some(first.subject_k)
            || body.roster.is_empty()
            || body
                .roster
                .iter()
                .any(|m| m.epoch == 0 || m.epoch > i64::MAX as u64)
            || !body
                .roster
                .windows(2)
                .all(|p| p[0].principal < p[1].principal)
            || encode(&body)? != first.body
        {
            return Err(Refusal::WrongScope);
        }
        let witness = std::mem::take(&mut body.witness);
        let mut tag = [0u8; 32];
        hex::decode_to_slice(&witness, &mut tag).map_err(|_| Refusal::WrongScope)?;
        if !journal.ids().verify_close_witness(
            &journal.installation_id(),
            &body.canonical(first)?,
            &tag,
        ) {
            return Err(Refusal::WrongScope);
        }
        body.witness = witness;
        Ok(body)
    }

    fn historical(self, cut: Cut) -> Result<Directory, Refusal> {
        let mut directory = Directory::new(
            TenantId::new(self.tenant).map_err(|_| Refusal::WrongScope)?,
            cut.tenant_k,
            ConversationId::new(self.conversation).map_err(|_| Refusal::WrongScope)?,
            cut.conversation_k,
            IdentityId::new(self.owner).map_err(|_| Refusal::WrongScope)?,
            cut.revision,
            self.roster,
        )?;
        directory.tenant_label = self.tenant_label;
        Ok(directory)
    }

    fn final_fact(
        &self,
        journal: &Durable,
        first: &Entry,
        joined: &[i64],
        occurred_ms: i64,
    ) -> Result<Fact, Refusal> {
        if !matches!(first.fact.phase, Phase::Admission { .. })
            || first.seq <= 0
            || joined.len() != self.children.len()
            || joined.first().is_none_or(|seq| *seq <= first.seq)
            || !joined.windows(2).all(|s| s[0] < s[1])
        {
            return Err(Refusal::WrongScope);
        }
        let mut fact = first.fact.clone();
        fact.phase = Phase::Final {
            original_seq: first.seq,
        };
        fact.revision = Some(
            first
                .fact
                .revision
                .and_then(|r| r.checked_add(1))
                .ok_or(Refusal::WrongScope)?,
        );
        fact.occurred_ms = occurred_ms;
        fact.deliveries = self.deliveries();
        let mut body = serde_json::json!({
            "closed":true, "options":self.options, "joined":joined,
            "reservation": self.witness, "witness": "",
        });
        let evidence = fact
            .close_witness_input(body.clone())
            .map_err(|_| Refusal::InvalidRequest)?;
        body["witness"] = hex::encode(
            journal
                .ids()
                .close_witness(&journal.installation_id(), &evidence),
        )
        .into();
        fact.body = encode(&body)?;
        Ok(fact)
    }

    fn deliveries(&self) -> Vec<Delivery> {
        self.roster
            .iter()
            .map(|member| Delivery {
                recipient_k: member.principal,
                membership_epoch: Some(member.epoch as i64),
                projection: 1,
            })
            .collect()
    }

    fn release(&self, first: &Fact, row: &Fact) -> Result<Child, Refusal> {
        let body: Body = serde_json::from_slice(&row.body).map_err(|_| Refusal::InvalidRequest)?;
        let id = &body.request.operation_id;
        // Catalog restores only a verified terminal settlement to this
        // original form. Never accept an unverified raw settlement.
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
            || body.request.action != driver::end_action(&self.options)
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
