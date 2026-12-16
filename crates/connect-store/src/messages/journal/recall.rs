//! Immutable message-address positions. An admission only considers the
//! current appearance and senders inside the task's own recipient ceiling.
use super::*;
use std::{cmp::Reverse, collections::BinaryHeap};

type DeliveryKey = (String, String, String, u64);
#[derive(Default)]
pub(super) struct Positions(HashMap<DeliveryKey, HashMap<String, Vec<i64>>>);
impl Positions {
    pub(super) fn install(&mut self, cid: &str, v: &Change, seq: i64) {
        for r in &v.recipients {
            self.0
                .entry((
                    cid.into(),
                    r.identity.clone(),
                    r.participant.clone(),
                    r.epoch,
                ))
                .or_default()
                .entry(v.actor.identity.clone())
                .or_default()
                .push(seq);
        }
    }
    /// Count and merge addressed senders newest-first. Public sends only
    /// require a pair of partition points and the bounded output page.
    pub(super) fn context(
        &self,
        actor: &Actor,
        delegate: Option<&Actor>,
        owner: &MemberView,
        listeners: &[MemberView],
        first: i64,
        last: i64,
        limit: usize,
    ) -> Result<(u64, Vec<i64>)> {
        let key = |m: &MemberView| {
            (
                m.conversation_id.clone(),
                m.identity_id.clone(),
                m.participant_id.clone(),
                m.membership_epoch,
            )
        };
        let Some(senders) = self.0.get(&key(owner)) else {
            return Ok((0, vec![]));
        };
        let viewers = listeners
            .iter()
            .filter(|m| m.identity_id != owner.identity_id)
            .map(|m| self.0.get(&key(m)))
            .collect::<Option<Vec<_>>>();
        let Some(viewers) = viewers else {
            return Ok((0, vec![]));
        };
        let mut total = 0u64;
        let mut page = BinaryHeap::new();
        for (sender, entries) in senders {
            if !actor.permits_recipient(sender)
                || delegate.is_some_and(|d| !d.permits_recipient(sender))
            {
                continue;
            }
            let Some(groups) = viewers
                .iter()
                .map(|v| v.get(sender))
                .collect::<Option<Vec<_>>>()
            else {
                continue;
            };
            let lower = entries.partition_point(|&s| s < first);
            let upper = entries.partition_point(|&s| s <= last);
            let range = &entries[lower..upper];
            if groups.is_empty() {
                total = total
                    .checked_add(range.len() as u64)
                    .ok_or_else(Error::storage)?;
            }
            for &seq in range.iter().rev() {
                if !groups.is_empty() {
                    if !groups.iter().all(|v| v.binary_search(&seq).is_ok()) {
                        continue;
                    }
                    total = total.checked_add(1).ok_or_else(Error::storage)?;
                }
                if page.len() >= limit && page.peek().is_none_or(|&Reverse(n)| n >= seq) {
                    if groups.is_empty() {
                        break;
                    }
                    continue;
                }
                page.push(Reverse(seq));
                if page.len() > limit {
                    page.pop();
                }
            }
        }
        Ok((
            total,
            page.into_sorted_vec()
                .into_iter()
                .map(|Reverse(seq)| seq)
                .collect(),
        ))
    }

    fn page(
        &self,
        actor: &Actor,
        m: &MemberView,
        first: i64,
        last: i64,
        limit: usize,
    ) -> Result<(Vec<i64>, u64)> {
        let empty = || Ok((Vec::new(), 0));
        if !m.active
            || m.identity_id != actor.identity_id
            || !actor.permits("history")
            || first >= last
        {
            return empty();
        }
        let Some(senders) = self.0.get(&(
            m.conversation_id.clone(),
            m.identity_id.clone(),
            m.participant_id.clone(),
            m.membership_epoch,
        )) else {
            return empty();
        };
        let mut count = 0u64;
        let mut ranges = Vec::new();
        let mut heap = BinaryHeap::new();
        for (sender, items) in senders {
            if !actor.permits_recipient(sender) {
                continue;
            }
            let start = items.partition_point(|&seq| seq <= first);
            let end = items.partition_point(|&seq| seq <= last);
            if start == end {
                continue;
            }
            count = count
                .checked_add((end - start) as u64)
                .ok_or_else(Error::storage)?;
            heap.push(Reverse((items[start], ranges.len())));
            ranges.push(items[start + 1..end].iter());
        }
        let mut selected = Vec::new();
        while selected.len() < limit {
            let Some(Reverse((seq, index))) = heap.pop() else {
                break;
            };
            selected.push(seq);
            if let Some(next) = ranges[index].next() {
                heap.push(Reverse((*next, index)));
            }
        }
        Ok((selected, count))
    }
}

pub(crate) fn recall_page(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    first: i64,
    last: i64,
    limit: usize,
) -> Result<(Vec<(i64, String)>, u64)> {
    let index = index(c).ok_or_else(Error::storage)?;
    let state = index.0.read().map_err(storage)?;
    let (seqs, total) = state.positions.page(actor, member, first, last, limit)?;
    let mut selected = Vec::with_capacity(seqs.len());
    for seq in seqs {
        let change = state.public.get(&seq).ok_or_else(Error::storage)?;
        let rank = seq
            .checked_add(change.ordinary_anchor.unwrap_or(0))
            .ok_or_else(Error::storage)?;
        let message = change.message.clone().ok_or_else(Error::storage)?;
        selected.push((rank, message));
    }
    Ok((selected, total))
}

#[cfg(test)]
mod tests {
    use super::super::tests::{address, send};
    use super::*;
    #[test]
    fn a_small_page_counts_all_in_scope_messages_and_no_other_epoch() {
        let mut index = Positions::default();
        let mut change = send();
        for seq in 1..=13 {
            change.actor = address(if seq % 2 == 0 { 3 } else { 1 });
            index.install("room", &change, seq);
        }
        let mut member = MemberView {
            identity_id: address(2).identity,
            participant_id: address(2).participant,
            conversation_id: "room".into(),
            membership_epoch: 1,
            role: "participant".into(),
            active: true,
            kind: connect_protocol::provisioning::IdentityKind::Human,
            removal_reason: None,
        };
        let mut actor = Actor {
            identity_id: member.identity_id.clone(),
            credential_id: "owner".into(),
            expires_at: 100,
            scope: crate::Scope {
                operations: vec!["history".into()],
                recipients: vec![address(1).identity],
            },
        };
        assert_eq!(
            index.page(&actor, &member, 2, 11, 2).unwrap(),
            (vec![3, 5], 5)
        );
        actor.scope.recipients.push(address(3).identity);
        assert_eq!(
            index.page(&actor, &member, 2, 11, 2).unwrap(),
            (vec![3, 4], 9)
        );
        assert_eq!(
            index.context(&actor, None, &member, &[], 3, 11, 2).unwrap(),
            (9, vec![11, 10])
        );
        let mut listener = member.clone();
        listener.identity_id = address(3).identity;
        listener.participant_id = address(3).participant;
        assert_eq!(
            index
                .context(&actor, None, &member, &[listener.clone()], 3, 11, 2)
                .unwrap(),
            (9, vec![11, 10])
        );
        listener.membership_epoch += 1;
        assert_eq!(
            index
                .context(&actor, None, &member, &[listener], 3, 11, 2)
                .unwrap(),
            (0, vec![])
        );
        member.membership_epoch = 2;
        assert_eq!(
            index.page(&actor, &member, 2, 11, 2).unwrap(),
            (Vec::new(), 0)
        );
    }
}
