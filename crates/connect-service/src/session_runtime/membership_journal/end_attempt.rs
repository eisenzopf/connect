//! JRN-008. One private admission and attempt before independent teardown.
//! Only the exact joined original can produce a public Session receipt.
//! The operation name belongs to the admission for the entire lifetime.
use super::*;
use connect_durable::{
    session_journal::{Delivery, Entry},
    IdCodec,
};

type Scope = (i64, i64);

#[derive(Clone, Debug, Eq, PartialEq)]
struct Issued {
    original: Entry,
    attempt: Option<Attempt>,
}

/// One physical holder outside this process that a restart cannot release.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::session_runtime) struct Leg {
    pub owner: String,
    pub id: String,
}

/// What physically held the Session when its end was issued, signed in the
/// private attempt so recovery reads its rule from the row it settles.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(in crate::session_runtime) enum Release {
    /// Only in-process core media: a restart itself proves release.
    Core,
    /// External telephone or provider legs: their owner must prove absence.
    Legs(Vec<Leg>),
}

/// What a leg's owner can say about that leg after a restart.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::session_runtime) enum Holder {
    Absent,
    Present,
    /// The owner cannot tell, or there is no owner adapter at all.
    Unknown,
}

/// Only a definite "absent" from the owner of every leg proves release. An
/// owner that cannot answer leaves the end fenced, like one that still holds it.
pub(in crate::session_runtime) fn proven_absent(
    legs: &[Leg],
    owner: &dyn Fn(&Leg) -> Holder,
) -> bool {
    !legs.is_empty() && legs.iter().all(|leg| owner(leg) == Holder::Absent)
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct Fold {
    open: HashMap<Scope, Issued>,
    expecting: Option<Scope>,
}

// Private: only Fold and the restart resolver decode this body. The exact
// addressed publication is kept here so an interrupted end can be settled
// with its frozen audience, never a recovered roster (OPS-005).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Attempt {
    fingerprint: [u8; 32],
    witness: [u8; 32],
    deliveries: Vec<Delivery>,
    release: Release,
    // Private signed draft, never a published task outcome. Only a proven
    // End can bind this to the final Session witness (OPS-006).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    task: Option<String>,
    // Addressed departures must survive a crash after issue but before
    // release. Only a proven settlement may append them to the public stream.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    departures: Vec<String>,
}

pub(super) enum Recovery {
    Sessions(Vec<Fact>),
    Task(Vec<Fact>),
}

fn invalid() -> Storage {
    Storage::Invalid("unmatched Session end attempt")
}

fn encode<T: Serialize>(value: &T) -> connect_durable::Result<Vec<u8>> {
    // Private integer addresses can span all 63 positive SQLite bits.
    let mut data = serde_json::to_value(value).map_err(|_| invalid())?;
    data.sort_all_objects();
    serde_json::to_vec(&data).map_err(|_| invalid())
}

// Fingerprint the original, including the complete addressed publication.
// A retry can renew the admission lease, but cannot change the projection.
fn fingerprint(fact: &Fact) -> connect_durable::Result<[u8; 32]> {
    Ok(Sha256::digest(encode(&(
        "session.end/v1",
        fact.tenant_k,
        fact.conversation_k,
        fact.session_k,
        fact.subject_kind,
        fact.subject_k,
        fact.actor_k,
        fact.revision,
        fact.occurred_ms,
        &fact.phase,
        <[u8; 32]>::from(Sha256::digest(&fact.body)),
        &fact.deliveries,
    ))?)
    .into())
}

fn bound(fact: &Fact, departures: &[String]) -> connect_durable::Result<[u8; 32]> {
    let hash = fingerprint(fact)?;
    if departures.is_empty() {
        return Ok(hash);
    }
    Ok(Sha256::digest(encode(&("session.end/departures/v1", hash, departures))?).into())
}

fn prefix(fact: &Fact, departures: &[String]) -> connect_durable::Result<Vec<Fact>> {
    use connect_protocol::events::JournalData;
    if departures.is_empty() {
        return Ok(Vec::new());
    }
    let body = command(fact)?;
    let address = [
        fact.tenant_k,
        fact.conversation_k.ok_or_else(invalid)?,
        fact.subject_k,
    ];
    let mut seen = std::collections::HashSet::new();
    departures
        .iter()
        .map(|encoded| {
            let published: delivery::Published =
                serde_json::from_str(encoded).map_err(|_| invalid())?;
            let JournalData::SessionParticipantLeft(left) = &published.data else {
                return Err(invalid());
            };
            if !seen.insert(left.participant_id.clone())
                || left.membership_epoch == 0
                || left.left_at != fact.occurred_ms / 1000
                || left.session.id != body.request.session_id
                || left.session.conversation_id != body.request.conversation_id
            {
                return Err(invalid());
            }
            let row = published
                .seal(address, fact.actor_k, fact.occurred_ms)
                .map_err(|_| invalid())?;
            if row.body != encoded.as_bytes()
                || row.deliveries.iter().any(|d| !fact.deliveries.contains(d))
            {
                return Err(invalid());
            }
            Ok(row)
        })
        .collect()
}

// The same envelope is emitted for a live join and a recovered End.
// Neither sequence changes the serialized body or the settlement charge.
fn settlement(
    fact: &mut Fact,
    body: &mut Body,
    first: i64,
    witness: [u8; 32],
) -> connect_durable::Result<()> {
    body.end_witness = Some(witness);
    fact.phase = Phase::Settlement {
        original_seq: first,
        attempt_seq: first.checked_add(1).ok_or_else(invalid)?,
        terminal: true,
    };
    fact.body = encode(body)?;
    Ok(())
}

// Store's staged and final Task envelopes differ only at the parent
// digest and the signature. Charge the actual draft, with both byte
// arrays at their widest JSON encoding, including the mutation name.
fn task_bytes(task: &Fact, parent: &Fact) -> Result<usize, Refusal> {
    #[derive(Deserialize)]
    struct Signed {
        decision: Binding,
        witness: [u8; 32],
    }
    #[derive(Deserialize)]
    struct Binding {
        paired: (i64, i64, [u8; 32]),
    }
    let signed: Signed = serde_json::from_slice(&task.body).map_err(|_| Refusal::WrongScope)?;
    if task.subject_kind != connect_durable::session_journal::SUBJECT_TASK_EFFECT
        || !task.deliveries.is_empty()
        || !matches!(task.phase, Phase::Immediate { .. })
        || signed.decision.paired
            != (
                parent.subject_k,
                parent.occurred_ms,
                <[u8; 32]>::from(Sha256::digest(&parent.body)),
            )
    {
        return Err(Refusal::WrongScope);
    }
    let width = |value: &[u8; 32]| {
        serde_json::to_vec(value)
            .map(|bytes| bytes.len())
            .map_err(|_| Refusal::InvalidRequest)
    };
    Ok(task.append_bytes() + 2 * width(&[u8::MAX; 32])?
        - width(&signed.decision.paired.2)?
        - width(&signed.witness)?)
}

// The Conversation close owner settles each child in its own End
// batch. A delegated End alone adds a private Task receipt and no extra
// deliveries. History-only readers receive the parent, never each Left.
pub(super) fn capacity(
    appearances: usize,
    deliveries: usize,
    task: bool,
    bytes: usize,
) -> Result<(), Refusal> {
    use connect_durable::session_journal::{MAX_BATCH_BYTES, MAX_DELIVERIES, MAX_FACTS};
    if appearances.saturating_add(1 + usize::from(task)) > MAX_FACTS
        || deliveries > MAX_DELIVERIES
        || bytes > MAX_BATCH_BYTES
    {
        return Err(Refusal::Capacity);
    }
    Ok(())
}

fn preflight(fact: &Fact, rows: &[Fact], task: Option<&Fact>) -> Result<(), Refusal> {
    let mut body = command(fact).map_err(|_| Refusal::WrongScope)?;
    if body.task_intent.is_some() != task.is_some() {
        return Err(Refusal::WrongScope);
    }
    let mut parent = fact.clone();
    // Charge the final phase (no mutation name), including its widest
    // possible witness, before signing an issue or touching physical media.
    settlement(&mut parent, &mut body, 1, [u8::MAX; 32]).map_err(|_| Refusal::InvalidRequest)?;
    let paired = task
        .map(|draft| task_bytes(draft, fact))
        .transpose()?
        .unwrap_or(0);
    capacity(
        rows.len(),
        rows.iter().map(|f| f.deliveries.len()).sum::<usize>() + parent.deliveries.len(),
        task.is_some(),
        rows.iter().map(Fact::append_bytes).sum::<usize>() + parent.append_bytes() + paired,
    )
}

pub(super) fn freeze(
    fact: &Fact,
    departures: &[delivery::Published],
    task: Option<&Fact>,
) -> Result<(Vec<String>, Vec<Fact>), Refusal> {
    let frozen = departures
        .iter()
        .map(serde_json::to_string)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| Refusal::InvalidRequest)?;
    let rows = prefix(fact, &frozen).map_err(|_| Refusal::Conflict)?;
    preflight(fact, &rows, task)?;
    Ok((frozen, rows))
}

fn issue_input(
    original: &Fact,
    expected: &[u8; 32],
    release: &Release,
    task: Option<&str>,
) -> connect_durable::Result<Vec<u8>> {
    if let Some(draft) = task {
        return encode(&(
            "session.end/task-issue/v1",
            fingerprint(original)?,
            expected,
            release,
            draft,
        ));
    }
    encode(&(
        "session.end/issue/v1",
        fingerprint(original)?,
        expected,
        release,
    ))
}

// Recovery provenance: a Settlement made by the restart resolver signs a
// different input than one joined to a live physical release.
fn recovered_input(seq: i64, expected: &[u8; 32]) -> connect_durable::Result<Vec<u8>> {
    encode(&(
        "session.end/recovered/v1",
        seq,
        seq.checked_add(1).ok_or_else(invalid)?,
        expected,
    ))
}

// The exact original command, rebuilt from the private admission and the
// signed copy of its addressed publication.
fn rebuilt(admission: &Fact, attempt: &Attempt) -> connect_durable::Result<Fact> {
    let Phase::Admission {
        mutation_id,
        digest,
    } = &admission.phase
    else {
        return Err(invalid());
    };
    let mut fact = admission.clone();
    fact.phase = Phase::Immediate {
        mutation_id: mutation_id.clone(),
        digest: *digest,
    };
    fact.deliveries.clone_from(&attempt.deliveries);
    if bound(&fact, &attempt.departures)? != attempt.fingerprint {
        return Err(invalid());
    }
    Ok(fact)
}

fn joined_input(seq: i64, expected: &[u8; 32]) -> connect_durable::Result<Vec<u8>> {
    encode(&(
        "session.end/joined/v1",
        seq,
        seq.checked_add(1).ok_or_else(invalid)?,
        expected,
    ))
}

fn command(f: &Fact) -> connect_durable::Result<Body> {
    let body: Body = serde_json::from_slice(&f.body).map_err(|_| invalid())?;
    if !body.terminal
        || body.initial
        || body.codec.is_some()
        || !matches!(body.request.action, Action::End { .. })
        || body.issuer.principal != f.actor_k
        || f.session_k != Some(f.subject_k)
        || f.subject_kind != SUBJECT_SESSION
        || f.conversation_k.is_none()
        || i64::try_from(body.revision).ok() != f.revision
        || body.base_revision.checked_add(1) != Some(body.revision)
        || body.request.expected_revision != Some(body.base_revision)
    {
        return Err(invalid());
    }
    Ok(body)
}

fn private_batch(
    journal: &Durable,
    fact: &Fact,
    release: Release,
    task: Option<&Fact>,
    departures: &[String],
) -> connect_durable::Result<([Fact; 2], [u8; 32])> {
    let body = command(fact)?;
    if body.task_intent.is_some() != task.is_some() {
        return Err(invalid());
    }
    let draft = task
        .map(|f| std::str::from_utf8(&f.body))
        .transpose()
        .map_err(|_| invalid())?;
    let Phase::Immediate {
        mutation_id,
        digest,
    } = &fact.phase
    else {
        return Err(invalid());
    };
    if mutation_id != &body.request.operation_id || body.end_witness.is_some() {
        return Err(invalid());
    }
    let expected = bound(fact, departures)?;
    let mut original = fact.clone();
    original.deliveries.clear();
    original.phase = Phase::Admission {
        mutation_id: mutation_id.clone(),
        digest: *digest,
    };
    let mut attempt = original.clone();
    attempt.phase = Phase::BatchAttempt { admission: 0 };
    attempt.body = encode(&Attempt {
        fingerprint: expected,
        witness: journal.ids().close_witness(
            &journal.installation_id(),
            &issue_input(&original, &expected, &release, draft)?,
        ),
        deliveries: fact.deliveries.clone(),
        release,
        task: draft.map(str::to_owned),
        departures: departures.to_vec(),
    })?;
    Ok(([original, attempt], expected))
}

#[cfg(test)]
pub(super) async fn issue(
    journal: &Durable,
    fact: &Fact,
    stamp: &MembershipStamp,
    clock: Instant,
    release: Release,
    current: impl Fn() -> bool + Send + 'static,
) -> Result<Cost, Refusal> {
    issue_bound(journal, fact, stamp, clock, release, None, &[], current).await
}

pub(super) async fn issue_bound(
    journal: &Durable,
    fact: &Fact,
    stamp: &MembershipStamp,
    clock: Instant,
    release: Release,
    task: Option<&Fact>,
    departures: &[String],
    current: impl Fn() -> bool + Send + 'static,
) -> Result<Cost, Refusal> {
    let (batch, hash) =
        private_batch(journal, fact, release, task, departures).map_err(|_| Refusal::WrongScope)?;
    // The private issue carries escaped strings for the exact public
    // prefix and Task draft. Account for its own encoded size as well.
    if batch.iter().map(Fact::append_bytes).sum::<usize>()
        > connect_durable::session_journal::MAX_BATCH_BYTES
    {
        return Err(Refusal::Capacity);
    }
    let deadline = stamp.deadline();
    let at = fact.occurred_ms;
    let issued = stamp.clone();
    let done = journal
        .write_retained(move |tx| {
            let seq = tx.append_session_facts(&batch)?;
            let first = match seq.as_slice() {
                [first, second] if first.checked_add(1) == Some(*second) => *first,
                _ => return Err(invalid()),
            };
            // Remember uncertainty before COMMIT. Only a successful response
            // permits IO. A lost acknowledgement must retain the exclusive slot.
            tx.guard_session_commit(move || {
                tick(clock) < deadline
                    && current()
                    && issued.record_end_issue(first, at, hash).is_ok()
            })?;
            Ok(first)
        })
        .await
        .map_err(|error| match error {
            Storage::Forbidden(_) => Refusal::Forbidden,
            Storage::Conflict(_) => Refusal::Conflict,
            _ => Refusal::Unavailable,
        })?;
    if stamp.end_issue() != Some((done.value, at, hash)) {
        return Err(Refusal::Unavailable);
    }
    Ok(done.cost)
}

#[cfg(test)]
pub(super) fn settle(
    journal: &Durable,
    fact: &mut Fact,
    stamp: &MembershipStamp,
) -> Result<(), Refusal> {
    settle_bound(journal, fact, stamp, &[])
}

pub(super) fn settle_bound(
    journal: &Durable,
    fact: &mut Fact,
    stamp: &MembershipStamp,
    departures: &[String],
) -> Result<(), Refusal> {
    let (first, at, expected) = stamp.end_issue().ok_or(Refusal::Unavailable)?;
    fact.occurred_ms = at;
    if bound(fact, departures).map_err(|_| Refusal::WrongScope)? != expected {
        return Err(Refusal::Conflict);
    }
    let mut body = command(fact).map_err(|_| Refusal::WrongScope)?;
    let witness = journal.ids().close_witness(
        &journal.installation_id(),
        &joined_input(first, &expected).map_err(|_| Refusal::WrongScope)?,
    );
    settlement(fact, &mut body, first, witness).map_err(|_| Refusal::InvalidRequest)
}

impl Fold {
    // The catalog scans all subjects in order. Require the entire
    // signed prefix, contiguous and in its original order. Point recovery
    // otherwise sees only the Session subject and lifecycle fold separately.
    pub(super) fn check_prefix(
        &self,
        read: &connect_durable::Reads<'_>,
        entry: &Entry,
    ) -> connect_durable::Result<()> {
        let fact = &entry.fact;
        if fact.subject_kind != SUBJECT_SESSION
            || !matches!(fact.phase, Phase::Settlement { terminal: true, .. })
        {
            return Ok(());
        }
        let attempt = self
            .open
            .get(&(fact.tenant_k, fact.subject_k))
            .and_then(|o| o.attempt.as_ref())
            .ok_or_else(invalid)?;
        let expected = prefix(fact, &attempt.departures)?;
        if expected.is_empty() {
            return Ok(());
        }
        let start = entry
            .seq
            .checked_sub(expected.len() as i64 + 1)
            .ok_or_else(invalid)?;
        let rows = read.session_recovery(start, expected.len())?;
        if rows.len() != expected.len()
            || rows
                .iter()
                .zip(expected)
                .enumerate()
                .any(|(i, (row, fact))| row.seq != start + i as i64 + 1 || row.fact != fact)
        {
            return Err(invalid());
        }
        Ok(())
    }

    pub(super) fn unresolved(&self, tenant: i64, session: i64) -> bool {
        self.open.contains_key(&(tenant, session))
    }

    /// Terminal Settlements for interrupted ends whose signed release class
    /// is proven after a restart: in-process core media always, external legs
    /// only when `absent` proves their owner no longer holds them. Every other
    /// interrupted end stays fenced, reported as needing reconciliation.
    pub(super) fn recovered_settlements(
        &self,
        journal: &Durable,
        absent: &dyn Fn(&[Leg]) -> bool,
    ) -> connect_durable::Result<(Vec<Recovery>, usize)> {
        let mut settled = Vec::new();
        let mut fenced = 0;
        let mut open: Vec<_> = self.open.values().collect();
        open.sort_unstable_by_key(|issued| issued.original.seq);
        for issued in open {
            let Some(attempt) = &issued.attempt else {
                fenced += 1;
                continue;
            };
            let proven = match &attempt.release {
                Release::Core => true,
                Release::Legs(legs) => !legs.is_empty() && absent(legs),
            };
            if !proven {
                fenced += 1;
                continue;
            }
            let first = issued.original.seq;
            let mut fact = rebuilt(&issued.original.fact, attempt)?;
            let mut body = command(&fact)?;
            let witness = journal.ids().close_witness(
                &journal.installation_id(),
                &recovered_input(first, &attempt.fingerprint)?,
            );
            settlement(&mut fact, &mut body, first, witness)?;
            let mut batch = prefix(&fact, &attempt.departures)?;
            match (&body.task_intent, &attempt.task) {
                (Some(_), Some(draft)) => {
                    let receipt =
                        connect_store::RuntimeTaskSession::recover_end(journal, &fact, draft)
                            .map_err(|_| invalid())?;
                    batch.extend([fact, receipt]);
                    settled.push(Recovery::Task(batch));
                }
                // An older interrupted issue without a frozen task receipt
                // must stay fenced. Never append an orphan Session outcome.
                (Some(_), None) => fenced += 1,
                (None, Some(_)) => return Err(invalid()),
                (None, None) => {
                    batch.push(fact);
                    settled.push(Recovery::Sessions(batch));
                }
            }
        }
        Ok((settled, fenced))
    }

    pub(super) fn complete(&self) -> connect_durable::Result<()> {
        if self.expecting.is_some() {
            return Err(invalid());
        }
        Ok(())
    }

    /// Private rows consume no public revision. Convert a verified settlement
    /// back to its command for the normal typed replay and digest comparison.
    pub(super) fn observe(
        &mut self,
        entry: &mut Entry,
        ids: &IdCodec,
        installation: &[u8; 16],
    ) -> connect_durable::Result<bool> {
        let f = &entry.fact;
        let scope = (f.tenant_k, f.subject_k);
        if let Some(waiting) = self.expecting {
            if scope != waiting
                || f.subject_kind != SUBJECT_SESSION
                || !matches!(f.phase, Phase::Attempt { .. })
            {
                return Err(invalid());
            }
        }
        if f.subject_kind != SUBJECT_SESSION {
            return Ok(false);
        }
        match &f.phase {
            Phase::Immediate { .. } => {
                if self.open.contains_key(&scope)
                    && (serde_json::from_slice::<Body>(&f.body).is_ok()
                        || serde_json::from_slice::<super::topology::Movement>(&f.body).is_ok())
                {
                    return Err(invalid());
                }
                Ok(false)
            }
            Phase::Admission { mutation_id, .. } => {
                let body = command(f)?;
                if !f.deliveries.is_empty()
                    || body.end_witness.is_some()
                    || *mutation_id != body.request.operation_id
                    || self.open.contains_key(&scope)
                {
                    return Err(invalid());
                }
                self.open.insert(
                    scope,
                    Issued {
                        original: entry.clone(),
                        attempt: None,
                    },
                );
                self.expecting = Some(scope);
                Ok(true)
            }
            Phase::Attempt { original_seq } => {
                let pending = self.open.get_mut(&scope).ok_or_else(invalid)?;
                let source = &pending.original;
                let mut expected = source.fact.clone();
                expected.phase = Phase::Attempt {
                    original_seq: source.seq,
                };
                expected.body.clone_from(&f.body);
                let proof: Attempt = serde_json::from_slice(&f.body).map_err(|_| invalid())?;
                if self.expecting != Some(scope)
                    || pending.attempt.is_some()
                    || *original_seq != source.seq
                    || source.seq.checked_add(1) != Some(entry.seq)
                    || *f != expected
                    || !ids.verify_close_witness(
                        installation,
                        &issue_input(
                            &source.fact,
                            &proof.fingerprint,
                            &proof.release,
                            proof.task.as_deref(),
                        )?,
                        &proof.witness,
                    )
                {
                    return Err(invalid());
                }
                // A tampered audience cannot match the signed fingerprint.
                rebuilt(&source.fact, &proof)?;
                pending.attempt = Some(proof);
                self.expecting = None;
                Ok(true)
            }
            Phase::Settlement {
                original_seq,
                attempt_seq,
                terminal: true,
            } => {
                let pending = self.open.get(&scope).ok_or_else(invalid)?;
                let first = pending.original.seq;
                let original = &pending.original.fact;
                let hash = pending
                    .attempt
                    .as_ref()
                    .map(|a| a.fingerprint)
                    .ok_or_else(invalid)?;
                let mut body = command(f)?;
                let witness = body.end_witness.take().ok_or_else(invalid)?;
                let signed = |input: connect_durable::Result<Vec<u8>>| {
                    input.map(|input| ids.verify_close_witness(installation, &input, &witness))
                };
                if *original_seq != first
                    || first.checked_add(1) != Some(*attempt_seq)
                    || entry.seq <= *attempt_seq
                    || serde_jcs::to_vec(&body).map_err(|_| invalid())? != original.body
                    || !(signed(joined_input(first, &hash))?
                        || signed(recovered_input(first, &hash))?)
                {
                    return Err(invalid());
                }
                let Phase::Admission {
                    mutation_id,
                    digest,
                } = &original.phase
                else {
                    return Err(invalid());
                };
                let mut restored = f.clone();
                restored.phase = Phase::Immediate {
                    mutation_id: mutation_id.clone(),
                    digest: *digest,
                };
                restored.body.clone_from(&original.body);
                if bound(
                    &restored,
                    &pending.attempt.as_ref().ok_or_else(invalid)?.departures,
                )? != hash
                {
                    return Err(invalid());
                }
                entry.fact = restored;
                self.open.remove(&scope);
                Ok(false)
            }
            _ => Err(invalid()),
        }
    }
}

impl Writer {
    pub(super) fn end_unresolved(&self, tenant: i64, session: i64) -> bool {
        self.catalog.ends.unresolved(tenant, session)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn adjacent_large_generation_and_sequence_ids_sign_different_bytes() {
        let first = 1_i64 << 53;
        assert_ne!(
            joined_input(first, &[9; 32]),
            joined_input(first + 1, &[9; 32])
        );
        assert_ne!(encode(&(first, 1)), encode(&(first + 1, 1)));
    }
}
