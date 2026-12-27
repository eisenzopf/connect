//! The validated original owns the endpoint, issuer and addressed appearances.
//! Keep one reference per delivery, never a rendered event, outcome or access
//! decision. Operation expiry does not remove the public lifetime from history.
use super::*;
use std::sync::RwLock;

const PAGE: usize = 32;
type Audience = (PrincipalKey, i64, u64);

#[derive(Default)]
pub(super) struct Index {
    by_address: RwLock<HashMap<Audience, Vec<Arc<Observation>>>>,
}

pub(in crate::movement_ledger) struct Observation {
    seq: i64,
    release: Option<OpKey>,
    owner: PrincipalKey,
    room: i64,
    seed: Arc<Seed>,
    generation: u64,
    revision: u64,
    streams: Vec<EndedStream>,
}

/// A candidate for snapshot disclosure, never evidence of live custody.
pub struct RetiredOffer {
    pub issuer: String,
    pub owner: i64,
    pub session: String,
    pub connection: String,
    pub participant: String,
    pub epoch: u64,
    pub endpoint: String,
    pub device: String,
    pub revision: u64,
    /// Empty when the release did not observe them. Never a guess.
    pub streams: Vec<EndedStream>,
}

/// Even an empty page may have earlier observations. The bound counts
/// addressed facts examined, including skipped current-incarnation Ready.
pub struct RetiredPage {
    pub offers: Vec<RetiredOffer>,
    pub earlier: Option<i64>,
}

impl Observation {
    pub(super) fn new(
        row: &OperationRecord,
        seq: i64,
        seed: &Arc<Seed>,
        generation: u64,
        revision: u64,
        streams: Vec<EndedStream>,
    ) -> Result<Self> {
        if row.revision < 3 || !matches!((generation, revision), (1, 1) | (2, 1 | 2)) {
            return Err(BAD);
        }
        Ok(Self {
            seq,
            // The fold requires a prior committed Ready for precisely this
            // branch. Failure, Unknown and restart projections cannot prove it.
            release: (generation == 2 && revision == 2 && row.state == OperationState::Succeeded)
                .then_some(row.op),
            owner: row.owner,
            room: row.journal.ok_or(BAD)?,
            seed: seed.clone(),
            generation,
            revision,
            streams,
        })
    }

    pub(super) fn release(&self) -> Option<(&str, OpKey)> {
        self.release.map(|op| (self.seed.connection.as_str(), op))
    }

    fn retired(&self, who: &Recipient, cid: &str, previous: i64) -> Option<RetiredOffer> {
        if self.generation == 1 && self.seq > previous {
            return None;
        }
        let seed = &self.seed;
        let position = seed.subjects.binary_search(&who.identity).ok()?;
        let address = seed.delivery.as_ref()?.get(position)?;
        if seed.conversation != cid
            || address.principal != who.principal.get()
            || address.participant != who.participant
            || address.epoch != who.epoch
            || (seed.issuer == who.identity) != (self.owner == who.principal)
        {
            return None;
        }
        let (endpoint, device) = seed.target.as_ref()?;
        Some(RetiredOffer {
            issuer: seed.issuer.clone(),
            owner: self.owner.get(),
            session: seed.session.clone(),
            connection: seed.connection.clone(),
            participant: seed.participant.clone(),
            epoch: seed.epoch,
            endpoint: endpoint.clone(),
            device: device.clone(),
            // A previous Ready without a release lost physical custody at
            // restart. Its later explicit release yields this same revision.
            revision: if self.generation == 1 {
                2
            } else {
                self.revision
            },
            streams: self.streams.clone(),
        })
    }
}

impl Index {
    pub(super) fn publish(&self, value: Observation) {
        let fact = Arc::new(value);
        let mut index = self.by_address.write().unwrap_or_else(|e| e.into_inner());
        // Both recovery and the writer's committed undo steps are ordered
        // by immutable Session sequence. No sorting on the reader path.
        for address in fact.seed.delivery.iter().flatten() {
            let key = PrincipalKey::new(fact.owner.tenant(), address.principal);
            let entries = index.entry((key, fact.room, address.epoch)).or_default();
            debug_assert!(entries.last().is_none_or(|last| last.seq < fact.seq));
            entries.push(fact.clone());
        }
    }
}

impl Names {
    pub(crate) fn retired(
        &self,
        who: &Recipient,
        room: i64,
        conversation: &str,
        previous: i64,
        through: i64,
    ) -> Result<RetiredPage> {
        let (page, earlier) = {
            let index = self.2.by_address.read().map_err(|_| Error::Storage)?;
            let facts = index
                .get(&(who.principal, room, who.epoch))
                .map_or(&[][..], Vec::as_slice);
            let end = facts.partition_point(|fact| fact.seq <= through);
            let start = end.saturating_sub(PAGE);
            (
                facts[start..end].to_vec(),
                start.checked_sub(1).map(|i| facts[i].seq),
            )
        };
        let offers = page
            .iter()
            .rev()
            .filter_map(|fact| fact.retired(who, conversation, previous))
            .collect();
        Ok(RetiredPage { offers, earlier })
    }
}

#[test]
fn skipped_ready_page_keeps_the_older_addressed_release_and_its_cut() {
    let names = Names::default();
    let tenant = crate::TenantKey::new(1);
    let viewer = Recipient {
        identity: "guest".into(),
        principal: PrincipalKey::new(tenant, 2),
        participant: "guest-leg".into(),
        epoch: 3,
    };
    let append = |seq, generation| {
        let seed = Seed {
            command: Command::ConnectionOffer,
            request: [0; 32],
            conversation: "room".into(),
            session: "call".into(),
            connection: format!("conn-{seq}"),
            revision: None,
            participant: "issuer-leg".into(),
            epoch: 1,
            issuer: "host".into(),
            subscription: None,
            subjects: vec!["guest".into(), "host".into()],
            delivery: Some(vec![
                Address {
                    principal: 2,
                    participant: "guest-leg".into(),
                    epoch: 3,
                },
                Address {
                    principal: 1,
                    participant: "issuer-leg".into(),
                    epoch: 1,
                },
            ]),
            target: Some(("endpoint".into(), "device".into())),
            reserve: Some(3),
        };
        names.publish(Publication::Lifetime(Observation {
            seq,
            release: None,
            owner: PrincipalKey::new(tenant, 1),
            room: 5,
            seed: Arc::new(seed),
            generation,
            revision: 1,
            streams: Vec::new(),
        }));
    };
    append(1, 2);
    let cut = PAGE as i64 + 1;
    for seq in 2..=cut {
        append(seq, 1);
    }
    let read = |through| names.retired(&viewer, 5, "room", 0, through).unwrap();
    let page = read(cut);
    assert!(page.offers.is_empty());
    assert_eq!(page.earlier, Some(1));
    append(cut + 1, 2);
    let page = read(page.earlier.unwrap());
    assert_eq!(page.earlier, None);
    assert_eq!(page.offers.len(), 1);
    assert_eq!(page.offers[0].connection, "conn-1");
    assert_eq!(page.offers[0].revision, 1);
    assert_eq!(page.offers[0].issuer, "host");
    assert!(read(cut).offers.is_empty());
    let recovered = names.retired(&viewer, 5, "room", cut, cut).unwrap();
    assert_eq!(recovered.offers.len(), PAGE);
    assert!(recovered.offers.iter().all(|offer| offer.revision == 2));
    assert_eq!(recovered.earlier, Some(1));
}
