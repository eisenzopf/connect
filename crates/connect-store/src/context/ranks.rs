//! One newest-first order over receipts that several journals create. Each
//! source remembers how many receipts lay below its own when it was created,
//! so a rank never moves. The journal sequence places every receipt against
//! the private ones, which take no rank that another reader could notice.

struct Row {
    below: i64,
    rank: i64,
    sequence: i64,
}
#[derive(Default)]
pub(crate) struct Ranks(Vec<Row>);
impl Ranks {
    pub(crate) fn len(&self) -> i64 {
        self.0.len() as i64
    }
    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    /// The rank a receipt above `below` older ones would take next.
    pub(crate) fn next(&self, below: i64) -> Option<i64> {
        if below < self.0.last().map_or(0, |r| r.below) {
            return None;
        }
        below.checked_add(self.len() + 1)
    }
    /// Only after `next` accepted the same position.
    pub(crate) fn push(&mut self, below: i64, sequence: i64) -> i64 {
        let rank = below + self.len() + 1;
        self.0.push(Row {
            below,
            rank,
            sequence,
        });
        rank
    }
    /// How many receipts of this source come before one merged rank.
    pub(crate) fn before(&self, rank: i64) -> i64 {
        self.0.partition_point(|r| r.rank < rank) as i64
    }
    /// The merged rank of a receipt at `rank` in the order below this source.
    pub(crate) fn lift(&self, rank: i64) -> Option<i64> {
        rank.checked_add(self.0.partition_point(|r| r.below < rank) as i64)
    }
    /// How many receipts of this source one journal entry follows.
    pub(crate) fn before_entry(&self, sequence: i64) -> i64 {
        self.0.partition_point(|r| r.sequence < sequence) as i64
    }
    /// The journal entry that created the receipt at exactly this rank.
    pub(crate) fn entry(&self, rank: i64) -> Option<i64> {
        self.0
            .binary_search_by_key(&rank, |r| r.rank)
            .ok()
            .map(|i| self.0[i].sequence)
    }
}

#[test]
fn every_rank_and_journal_entry_agree_across_two_sources_and_the_imported_prefix() {
    // Two sources above two imported receipts, in one journal order.
    let (mut lower, mut upper) = (Ranks::default(), Ranks::default());
    let mut expected = vec![0, 0];
    for (sequence, source) in [(3, 1), (5, 0), (6, 0), (9, 1), (12, 1), (13, 0)] {
        let below = 2 + if source == 1 { lower.len() } else { 0 };
        let ranks = if source == 1 { &mut upper } else { &mut lower };
        assert_eq!(ranks.next(below), Some(ranks.push(below, sequence)));
        expected.push(sequence);
    }
    for (i, sequence) in expected.iter().enumerate() {
        let rank = i as i64 + 1;
        let under = rank - upper.before(rank);
        let entry = upper.entry(rank).or_else(|| lower.entry(under));
        assert_eq!(entry.unwrap_or(0), *sequence);
        if upper.entry(rank).is_none() {
            assert_eq!(upper.lift(under), Some(rank));
        }
    }
    for sequence in 1..16 {
        assert_eq!(
            2 + lower.before_entry(sequence) + upper.before_entry(sequence),
            expected.iter().filter(|s| **s < sequence).count() as i64
        );
    }
    assert_eq!(upper.next(3), None, "a later receipt cannot sink");
    assert_eq!(upper.next(i64::MAX), None);
}
