//! Context receipts of private consultations, by each original reader. They
//! have their own journal order and never take a public rank, so a caller on
//! hold cannot see one in a list, a total or a cursor.
use super::*;
use connect_protocol::{
    ContextDelivery, ContextDeliveryDestination, ContextDeliveryLifecycle, ContextDeliveryPhase,
    ContextDeliveryProblem, ContextDeliveryPurpose,
};
use std::collections::BTreeMap;

pub(super) type Pair = [(String, String, u64); 2];
/// Conversation, identity, participant and membership epoch.
type Reader = (String, String, String, u64);

/// The receipt's number is its place in `sequences`, counted from one.
#[derive(Default)]
pub(super) struct Receipts {
    sequences: Vec<i64>,
    // The other party of the pair decides whether a credential may read it.
    readers: HashMap<Reader, BTreeMap<String, Vec<(i64, String)>>>,
}
impl Receipts {
    /// Everything that can refuse, before the reservation commits.
    pub(super) fn check(&self, audience: &str, sequence: i64) -> Result<Pair> {
        let pair: Pair = serde_json::from_str(audience).map_err(err)?;
        if pair[0].0 == pair[1].0
            || pair[0].1 == pair[1].1
            || sequence <= self.sequences.last().copied().unwrap_or(0)
        {
            return Err(Error::storage());
        }
        Ok(pair)
    }
    pub(super) fn install(&mut self, room: &str, root: &str, pair: Pair, sequence: i64) {
        self.sequences.push(sequence);
        let number = self.sequences.len() as i64;
        let [a, b] = pair;
        for (reader, other) in [(a.clone(), b.0.clone()), (b, a.0)] {
            self.readers
                .entry((room.into(), reader.0, reader.1, reader.2))
                .or_default()
                .entry(other)
                .or_default()
                .push((number, root.into()));
        }
    }
    /// The reader's total and newest entries. Only their own are visited.
    fn select(
        &self,
        reader: &Reader,
        permits: impl Fn(&str) -> bool,
        before: i64,
        limit: u32,
    ) -> (u64, Vec<&(i64, String)>) {
        let mut total = 0;
        let mut selected = Vec::new();
        for (other, entries) in self.readers.get(reader).into_iter().flatten() {
            if !permits(other) {
                continue;
            }
            total += entries.len() as u64;
            let end = entries.partition_point(|(n, _)| *n < before);
            selected.extend(entries[..end].iter().rev().take(limit as usize));
        }
        selected.sort_unstable_by_key(|(n, _)| std::cmp::Reverse(*n));
        selected.truncate(limit as usize);
        (total, selected)
    }
}

fn index(c: &Connection) -> Result<Option<Arc<Index>>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(None);
    };
    let Some(bound) = owner.session_writer.get() else {
        return Ok(None);
    };
    if !owner.current() {
        return Err(Error::forbidden());
    }
    crate::authority_facts::used_process_state();
    Ok(Some(bound.private_executions.clone()))
}

/// The number that the next private receipt after this journal entry has.
pub(crate) fn number_after(c: &Connection, sequence: i64) -> Result<i64> {
    let Some(index) = index(c)? else { return Ok(1) };
    let s = index.0.read().map_err(err)?;
    let older = s.receipts.sequences.partition_point(|v| *v < sequence);
    Ok(older as i64 + 1)
}
/// The journal entry that created one numbered receipt.
pub(crate) fn sequence(c: &Connection, number: i64) -> Result<Option<i64>> {
    let Some(index) = index(c)? else {
        return Ok(None);
    };
    let s = index.0.read().map_err(err)?;
    let at = usize::try_from(number).ok().and_then(|n| n.checked_sub(1));
    Ok(at.and_then(|i| s.receipts.sequences.get(i)).copied())
}

pub(crate) struct Entry {
    pub(crate) number: i64,
    pub(crate) sequence: i64,
    pub(crate) receipt: ContextDelivery,
}
/// The reader's total, and their newest receipts numbered below `before`.
pub(crate) fn contexts(
    c: &Connection,
    actor: &crate::Actor,
    cid: &str,
    before: i64,
    limit: u32,
) -> Result<(u64, Vec<Entry>)> {
    let Some(index) = index(c)? else {
        return Ok((0, vec![]));
    };
    let m = crate::audience::member(c, &actor.identity_id, cid, true)?;
    let s = index.0.read().map_err(err)?;
    let reader = (
        cid.to_owned(),
        m.identity_id,
        m.participant_id,
        m.membership_epoch,
    );
    let (total, selected) = s.receipts.select(
        &reader,
        |other| actor.permits_recipient(other),
        before,
        limit,
    );
    let list = selected
        .into_iter()
        .map(|(number, root)| {
            Ok(Entry {
                number: *number,
                sequence: s.receipts.sequences[*number as usize - 1],
                receipt: s
                    .providers
                    .get(root)
                    .ok_or_else(Error::storage)?
                    .receipt()?,
            })
        })
        .collect::<Result<_>>()?;
    Ok((total, list))
}

#[test]
fn a_reader_pages_newest_first_over_every_peer_they_may_reach_at_one_exact_epoch() {
    let mut index = Receipts::default();
    let party = |id: &str, epoch| (id.to_string(), format!("p-{id}"), epoch);
    let audience = |a, b| serde_json::to_string(&[a, b]).unwrap();
    for (sequence, root, a, b) in [
        (4, "one", party("owner", 1), party("human", 1)),
        (5, "two", party("owner", 1), party("ai", 1)),
        (9, "other", party("remote", 1), party("ai", 1)),
        (11, "three", party("human", 1), party("owner", 1)),
        (12, "later", party("owner", 2), party("human", 1)),
    ] {
        let pair = index.check(&audience(a, b), sequence).unwrap();
        index.install("room", root, pair, sequence);
    }
    // One place in the order belongs to one committed reservation.
    let pair = audience(party("owner", 1), party("human", 1));
    assert!(index.check(&pair, 12).is_err() && index.check(&pair, 13).is_ok());
    let same = audience(party("owner", 1), party("owner", 1));
    assert!(index.check(&same, 13).is_err());
    let read = |room: &str, id: &str, epoch, permits: &[&str], before, limit| {
        let (id, participant, epoch) = party(id, epoch);
        let reader = (room.to_string(), id, participant, epoch);
        let (total, rows) = index.select(&reader, |v| permits.contains(&v), before, limit);
        let rows: Vec<_> = rows
            .into_iter()
            .map(|(n, root)| (*n, root.clone()))
            .collect();
        (total, rows)
    };
    let row = |n: i64, root: &str| (n, root.to_string());
    let all = ["owner", "human", "ai", "remote"];
    assert_eq!(
        read("room", "owner", 1, &all, i64::MAX, 2),
        (3, vec![row(4, "three"), row(2, "two")])
    );
    assert_eq!(
        read("room", "owner", 1, &all, 2, 2),
        (3, vec![row(1, "one")])
    );
    assert_eq!(
        read("room", "owner", 1, &["human"], i64::MAX, 9),
        (2, vec![row(4, "three"), row(1, "one")])
    );
    assert_eq!(read("room", "human", 1, &all, i64::MAX, 9).0, 3);
    assert_eq!(read("room", "owner", 2, &all, i64::MAX, 9).0, 1);
    assert_eq!(read("room", "owner", 3, &all, i64::MAX, 9), (0, vec![]));
    assert_eq!(
        read("elsewhere", "owner", 1, &all, i64::MAX, 9),
        (0, vec![])
    );
    assert_eq!(read("room", "remote", 2, &all, i64::MAX, 9), (0, vec![]));
}

/// The public form of one private delivery, from its own observations.
pub(super) struct Observed<'a> {
    pub reservation: &'a provider::Reservation,
    pub session: &'a str,
    pub reference: Option<&'a str>,
    pub reserved: i64,
    pub updated: i64,
    pub started: bool,
    pub created: bool,
    pub exported: bool,
    pub delivered: bool,
    pub uncertain: bool,
    pub closed: bool,
}
impl Observed<'_> {
    pub(super) fn state(delivered: bool, uncertain: bool) -> &'static str {
        if delivered {
            "delivered"
        } else if uncertain {
            "uncertain"
        } else {
            "pending"
        }
    }
    pub(super) fn view(self) -> Result<ContextDelivery> {
        let r = self.reservation;
        // The generation is the one captured with the original selection.
        let selection = json(&r.selection)?;
        let generation = selection["private"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|peer| peer["connection_id"] == r.candidate)
            .and_then(|peer| peer["generation"].as_u64())
            .filter(|n| (1..=9_007_199_254_740_991).contains(n))
            .ok_or_else(Error::storage)?;
        let state = Self::state(self.delivered, self.uncertain);
        Ok(ContextDelivery {
            id: r.id.clone(),
            session_id: Some(self.session.into()),
            provider: "vapi".into(),
            watermark: r.watermark,
            state: state.into(),
            provider_ref: self.reference.filter(|_| self.delivered).map(str::to_owned),
            created_at: self.reserved,
            updated_at: self.updated,
            destination: Some(ContextDeliveryDestination {
                connection_id: r.candidate.clone(),
                generation,
                purpose: ContextDeliveryPurpose::PrivateConsultation,
            }),
            problem: (state == "uncertain").then_some(ContextDeliveryProblem::Unknown),
            lifecycle: Some(ContextDeliveryLifecycle {
                phase: ContextDeliveryPhase::PostCreation,
                parent_delivery_id: None,
                creation_admitted: self.started,
                creation_confirmed: self.created,
                export_admitted: self.exported,
                delivery_confirmed: self.delivered,
                cleanup_admitted: None,
                cleanup_uncertain: None,
                closed: self.closed,
            }),
        })
    }
}
