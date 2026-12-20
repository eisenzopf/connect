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

fn issue_input(
    original: &Fact,
    expected: &[u8; 32],
    release: &Release,
) -> connect_durable::Result<Vec<u8>> {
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
    if fingerprint(&fact)? != attempt.fingerprint {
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
) -> connect_durable::Result<([Fact; 2], [u8; 32])> {
    let body = command(fact)?;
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
    let expected = fingerprint(fact)?;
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
            &issue_input(&original, &expected, &release)?,
        ),
        deliveries: fact.deliveries.clone(),
        release,
    })?;
    Ok(([original, attempt], expected))
}

pub(super) async fn issue(
    journal: &Durable,
    fact: &Fact,
    stamp: &MembershipStamp,
    clock: Instant,
    release: Release,
    current: impl Fn() -> bool + Send + 'static,
) -> Result<Cost, Refusal> {
    let (batch, hash) = private_batch(journal, fact, release).map_err(|_| Refusal::WrongScope)?;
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

pub(super) fn settle(
    journal: &Durable,
    fact: &mut Fact,
    stamp: &MembershipStamp,
) -> Result<(), Refusal> {
    let (first, at, expected) = stamp.end_issue().ok_or(Refusal::Unavailable)?;
    fact.occurred_ms = at;
    if fingerprint(fact).map_err(|_| Refusal::WrongScope)? != expected {
        return Err(Refusal::Conflict);
    }
    let mut body = command(fact).map_err(|_| Refusal::WrongScope)?;
    body.end_witness = Some(journal.ids().close_witness(
        &journal.installation_id(),
        &joined_input(first, &expected).map_err(|_| Refusal::WrongScope)?,
    ));
    fact.phase = Phase::Settlement {
        original_seq: first,
        attempt_seq: first + 1,
        terminal: true,
    };
    fact.body = encode(&body).map_err(|_| Refusal::InvalidRequest)?;
    Ok(())
}

impl Fold {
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
    ) -> connect_durable::Result<(Vec<Fact>, usize)> {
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
            body.end_witness = Some(journal.ids().close_witness(
                &journal.installation_id(),
                &recovered_input(first, &attempt.fingerprint)?,
            ));
            fact.phase = Phase::Settlement {
                original_seq: first,
                attempt_seq: first.checked_add(1).ok_or_else(invalid)?,
                terminal: true,
            };
            fact.body = encode(&body)?;
            settled.push(fact);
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
                        &issue_input(&source.fact, &proof.fingerprint, &proof.release)?,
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
                if fingerprint(&restored)? != hash {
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
