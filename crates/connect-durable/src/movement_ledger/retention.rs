//! Expiry of journal-owned operations. Keep the original admission and
//! every observed effect immutable. A single private fact retires a bounded
//! list of completed answers for one principal. Replay and live retirement
//! use the same eligibility and identity checks.
use super::*;
use crate::{
    originals::Originals,
    replacement_expiry::Witness,
    session_journal::{MAX_FACTS, SUBJECT_RETENTION},
};
use std::collections::{BTreeMap, HashSet};

const INVALID: Error = Error::Invalid("unverified device retention");
const VERSION: u8 = 1;

#[derive(Default)]
pub(crate) struct Retention {
    pub(crate) pinned: HashSet<(i64, OpKey)>,
    pub(crate) closed: HashSet<(i64, i64)>,
    pub(crate) expired: HashSet<OpKey>,
}

impl Ledger {
    fn eligible(&self, op: OpKey, cutoff: i64) -> bool {
        let Some(original) = self.by_key.get(&op) else {
            return false;
        };
        let row = &original.row;
        if self.retention.expired.contains(&op)
            || self.retention.pinned.contains(&(row.owner.tenant, op))
            || row.finished_at.is_none_or(|t| t > cutoff)
            || original.pending().is_some()
            || original.active.is_some()
            || !matches!(
                row.status(),
                Ok(Status::Succeeded | Status::Failed(_) | Status::Expired | Status::Cancelled)
            )
        {
            return false;
        }
        // A success can still own a live connection. Its audience, public
        // topology and dependent controls stay available until room closure.
        if let Some(unresolved) = original.receipt {
            return unresolved.pending == 0;
        }
        if row.state == OperationState::Succeeded
            && !self
                .retention
                .closed
                .contains(&(row.owner.tenant, row.journal.unwrap_or_default()))
        {
            return false;
        }
        original.device.as_ref().is_none_or(|d| d.can_expire())
    }

    fn retirement(&self, installation: &[u8; 16], ops: &[OpKey], at: i64) -> Result<Fact> {
        let first = *ops.first().ok_or(INVALID)?;
        let owner = self.by_key.get(&first).ok_or(INVALID)?.row.owner;
        if ops.len() > MAX_FACTS || !ops.windows(2).all(|v| v[0] < v[1]) {
            return Err(INVALID);
        }
        let mut body = vec![VERSION];
        let mut proof = Vec::new();
        proof.extend_from_slice(&owner.tenant.to_be_bytes());
        proof.extend_from_slice(&owner.key.to_be_bytes());
        proof.extend_from_slice(&at.to_be_bytes());
        for op in ops {
            let o = self.by_key.get(op).ok_or(INVALID)?;
            if o.row.owner != owner || !self.eligible(*op, at) {
                return Err(INVALID);
            }
            body.extend_from_slice(&op.get().to_be_bytes());
            proof.extend_from_slice(&op.get().to_be_bytes());
            proof.extend_from_slice(&o.seq.to_be_bytes());
            proof.extend_from_slice(&o.last.to_be_bytes());
            proof.extend_from_slice(&o.row.command.code().to_be_bytes());
            proof.extend_from_slice(&name(&o.row).0);
            proof.extend_from_slice(&o.row.digest);
            proof.extend_from_slice(&o.row.state.code().to_be_bytes());
            proof.extend_from_slice(&o.row.code.map_or(0, FailureCode::code).to_be_bytes());
            proof.extend_from_slice(&Sha256::digest(
                o.row.outcome.as_deref().unwrap_or_default(),
            ));
        }
        let digest = self
            .ids
            .as_ref()
            .ok_or(INVALID)?
            .retention_witness(installation, &proof);
        let mutation_id = format!("\u{2}{}", first.get());
        Ok(Fact {
            tenant_k: owner.tenant,
            actor_k: owner.key,
            conversation_k: None,
            session_k: None,
            subject_k: first.get(),
            subject_kind: SUBJECT_RETENTION,
            revision: None,
            occurred_ms: at,
            body,
            phase: Phase::Immediate {
                mutation_id,
                digest,
            },
            deliveries: Vec::new(),
        })
    }

    pub(super) fn restore_retired(
        &mut self,
        entry: &Entry,
        installation: &[u8; 16],
        closed: i64,
        originals: &mut Originals,
        retained: &mut crate::session_journal::Retention,
    ) -> Result<()> {
        let body = &entry.fact.body;
        if body.first() != Some(&VERSION)
            || body.len() > 1 + 8 * MAX_FACTS
            || (body.len() - 1) % 8 != 0
        {
            return Err(INVALID);
        }
        let ops: Vec<_> = body[1..]
            .chunks_exact(8)
            .map(|b| OpKey(i64::from_be_bytes(b.try_into().expect("eight bytes"))))
            .collect();
        if ops.last().is_none_or(|op| op.get() > closed)
            || self.retirement(installation, &ops, entry.fact.occurred_ms)? != entry.fact
        {
            return Err(INVALID);
        }
        for op in ops {
            let original = Arc::make_mut(self.by_key.get_mut(&op).ok_or(INVALID)?);
            let witness = retired_scope(original)?;
            let row = &mut original.row;
            let key = name(row);
            originals.retire(key, row.command, row.digest)?;
            if let Some(witness) = witness {
                originals.retired.restore(key, witness);
            }
            row.outcome = None;
            self.retention.expired.insert(op);
            retained.count += 1;
            *retained.tenants.entry(row.owner.tenant).or_default() += 1;
        }
        Ok(())
    }
}

fn retired_scope(original: &Original) -> Result<Option<Witness>> {
    if original.receipt.is_some() {
        return Ok(None);
    }
    let row = &original.row;
    if row.command != Command::ConnectionReplace {
        let source = row.source.clone().ok_or(INVALID)?;
        if source.device_subject(row.command).is_none() {
            return Err(INVALID);
        }
        return Ok(Some(Witness::Device(Arc::new(device::Expired {
            op: row.op,
            command: row.command,
            digest: row.digest,
            accepted_revision: row.accepted_revision,
            source,
        }))));
    }
    let mut source = row.source.as_deref().cloned().ok_or(INVALID)?;
    let Some(OperationAuthority::Replacement(scope)) = &mut source.authority else {
        return Err(INVALID);
    };
    scope.video = None;
    scope.private_consultation = None;
    scope.transport = None;
    source.expected_revision = None;
    Ok(Some(Witness::Scoped(Arc::new(crate::ExpiredReplacement {
        op: row.op,
        digest: row.digest,
        source,
    }))))
}

impl Tx<'_> {
    pub(crate) fn retire_journal_range(&mut self, low: i64, high: i64, before: i64) -> Result<i64> {
        if high < low {
            return Ok(0);
        }
        let now = now_ms();
        let mut groups = BTreeMap::<PrincipalKey, Vec<OpKey>>::new();
        for (&op, original) in self.live.moves.by_key.range(OpKey(low)..=OpKey(high)) {
            if self.live.moves.eligible(op, before.min(now)) {
                groups.entry(original.row.owner).or_default().push(op);
            }
        }
        if groups.is_empty() {
            return Ok(0);
        }
        let mut facts = Vec::new();
        let mut count = 0;
        for ops in groups.values() {
            for chunk in ops.chunks(MAX_FACTS) {
                facts.push(self.live.moves.retirement(self.installation, chunk, now)?);
                for &op in chunk {
                    let original = self.live.moves.by_key.get(&op).ok_or(INVALID)?;
                    let row = &original.row;
                    let tenant = row.owner.tenant;
                    self.expire_original(
                        name(row),
                        row.command,
                        row.digest,
                        retired_scope(original)?,
                    )?;
                    let row =
                        &mut Arc::make_mut(self.live.moves.by_key.get_mut(&op).ok_or(INVALID)?).row;
                    self.undo.push(Undo::JournalExpiry(op, row.outcome.take()));
                    self.live.moves.retention.expired.insert(op);
                    self.tenant_purged(tenant, 1);
                    count += 1;
                }
            }
        }
        self.session_appended = true;
        for chunk in facts.chunks(MAX_FACTS) {
            self.write_batch(chunk)?;
        }
        self.tally.purged_total += count;
        Ok(count)
    }
}

impl Fact {
    /// Bind release authority to the exact installation, room, phase,
    /// revision, original and addressed recipients. Keep 64-bit counters
    /// exact in the private envelope, including in nested Session IDs.
    pub fn close_witness_input(&self, body: serde_json::Value) -> Result<Vec<u8>> {
        if self.subject_kind != crate::session_journal::SUBJECT_CONVERSATION_CLOSE
            || self.session_k.is_some()
            || self.conversation_k != Some(self.subject_k)
            || body.get("witness").and_then(|s| s.as_str()) != Some("")
        {
            return Err(INVALID);
        }
        let mut data = serde_json::to_value((
            "conversation-close-v1",
            self.tenant_k,
            self.conversation_k,
            self.subject_kind,
            self.subject_k,
            self.revision,
            self.actor_k,
            self.occurred_ms,
            &self.phase,
            &self.deliveries,
            body,
        ))
        .map_err(|_| INVALID)?;
        data.sort_all_objects();
        serde_json::to_vec(&data).map_err(|_| INVALID)
    }

    /// For the ordered membership fold only. This authenticates the revision
    /// increment. The Service still owns child validation and close visibility.
    pub fn sealed_close_revision(&self, journal: &crate::Durable) -> Option<u64> {
        if self.subject_kind != crate::session_journal::SUBJECT_CONVERSATION_CLOSE
            || !matches!(self.phase, Phase::Immediate { .. } | Phase::Final { .. })
            || !self.sealed_release(journal.ids(), &journal.installation_id())
        {
            return None;
        }
        u64::try_from(self.revision?).ok().filter(|r| *r > 0)
    }

    /// The Service verifies the child history before making a close
    /// visible. A raw journal entry alone must never allow earlier purge.
    fn sealed_release(&self, ids: &crate::IdCodec, installation: &[u8; 16]) -> bool {
        let Ok(mut body) = serde_json::from_slice::<serde_json::Value>(&self.body) else {
            return false;
        };
        body.sort_all_objects();
        if self.deliveries.is_empty()
            || serde_json::to_vec(&body).as_deref().ok() != Some(self.body.as_slice())
        {
            return false;
        }
        let Some(slot) = body.get_mut("witness") else {
            return false;
        };
        let serde_json::Value::String(witness) =
            std::mem::replace(slot, serde_json::Value::String(String::new()))
        else {
            return false;
        };
        if witness.len() != 64
            || !witness
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return false;
        }
        let mut tag = [0; 32];
        for (i, octet) in tag.iter_mut().enumerate() {
            let Ok(byte) = u8::from_str_radix(&witness[2 * i..2 * i + 2], 16) else {
                return false;
            };
            *octet = byte;
        }
        self.close_witness_input(body)
            .is_ok_and(|bytes| ids.verify_close_witness(installation, &bytes, &tag))
    }
}

impl Ledger {
    pub(crate) fn observe_retention(
        &mut self,
        f: &Fact,
        installation: &[u8; 16],
    ) -> Result<Option<Undo>> {
        let ids = self.ids.as_ref().ok_or(INVALID)?;
        self.retention.observe(f, ids, installation)
    }
}

impl Retention {
    /// Observe only release and dependency evidence, never use delivery
    /// presence or an elapsed deadline as proof of cleanup.
    fn observe(
        &mut self,
        f: &Fact,
        ids: &crate::IdCodec,
        installation: &[u8; 16],
    ) -> Result<Option<Undo>> {
        match f.subject_kind {
            crate::session_journal::SUBJECT_DECISION => {
                let key = (f.tenant_k, OpKey(f.subject_k));
                if self.expired.contains(&key.1) {
                    return Err(INVALID);
                }
                Ok(self.pinned.insert(key).then_some(Undo::JournalPin(key)))
            }
            crate::session_journal::SUBJECT_CONVERSATION_CLOSE
                if matches!(f.phase, Phase::Immediate { .. } | Phase::Final { .. }) =>
            {
                let key = (f.tenant_k, f.conversation_k.ok_or(INVALID)?);
                if key.1 != f.subject_k {
                    return Err(INVALID);
                }
                if !f.sealed_release(ids, installation) {
                    return Ok(None);
                }
                Ok(self.closed.insert(key).then_some(Undo::RoomClosed(key)))
            }
            _ => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_a_sealed_release_can_unlock_retirement_for_its_exact_room() {
        let ids = crate::IdCodec::new(&[53; 32]).unwrap();
        let installation = [7; 16];
        for phase in [
            Phase::Immediate {
                mutation_id: "close".into(),
                digest: [5; 32],
            },
            Phase::Final {
                original_seq: (1_i64 << 53) + 1,
            },
        ] {
            let mut fact = Fact {
                tenant_k: 1,
                actor_k: 2,
                subject_kind: crate::session_journal::SUBJECT_CONVERSATION_CLOSE,
                subject_k: 3,
                conversation_k: Some(3),
                session_k: None,
                revision: Some(4),
                occurred_ms: 42,
                phase,
                body: Vec::new(),
                deliveries: vec![Delivery {
                    recipient_k: 2,
                    membership_epoch: Some(1),
                    projection: 1,
                }],
            };
            let mut value = json!({"witness":"","joined":[(1_u64<<53)+1]});
            let input = fact.close_witness_input(value.clone()).unwrap();
            let tag = ids.close_witness(&installation, &input);
            value["witness"] = tag
                .iter()
                .map(|v| format!("{v:02x}"))
                .collect::<String>()
                .into();
            value.sort_all_objects();
            fact.body = serde_json::to_vec(&value).unwrap();
            let mut retained = Retention::default();
            for i in 0..7 {
                let mut crossed = fact.clone();
                let mut scope = installation;
                match i {
                    0 => crossed.actor_k += 1,
                    1 => crossed.deliveries[0].membership_epoch = Some(2),
                    2 => scope[0] ^= 1,
                    3 => {
                        crossed.phase = Phase::Final {
                            original_seq: 1_i64 << 53,
                        }
                    }
                    4 => {
                        crossed.subject_k = 4;
                        crossed.conversation_k = Some(4);
                    }
                    5 => {
                        value["joined"][0] = json!(1_u64 << 53);
                        crossed.body = serde_json::to_vec(&value).unwrap();
                    }
                    _ => crossed.session_k = Some(6),
                }
                assert!(retained.observe(&crossed, &ids, &scope).unwrap().is_none());
                assert!(retained.closed.is_empty());
            }
            assert!(retained
                .observe(&fact, &ids, &installation)
                .unwrap()
                .is_some());
            assert!(retained.closed.contains(&(1, 3)));
        }
    }
}
