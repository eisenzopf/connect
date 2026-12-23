//! Credential binding of live entries, and the revocation index that fences
//! exactly the entries a revocation or source lease expiry affects.
//!
//! This replaces the authority columns that SQLite keeps today on
//! `native_offer_operations` (and reads back through `native_admission_sources`
//! and `native_media_credential_bindings`):
//!
//! | Today (SQL)                                         | Here (memory)                      |
//! |-----------------------------------------------------|------------------------------------|
//! | `credential_id`, `key_id`, `device_id`, owner identity, tenant | [`Binding`] fields      |
//! | `source_expires_at` (checked as `> now()` in every query) | [`Binding::source_expires_at`], one deadline per entry |
//! | `resources_json`                                    | [`Resources`] (sorted, at most 256) |
//! | `preparation_record_id`                             | [`Binding::preparation`]           |
//! | `k.revoked=0`, `i.revoked=0`, `d.revoked=0` joins re-run per query | [`BindingIndex::revoke`] fences once, at the event |
//! | credential refresh (`native_media_credential_bindings` applied) | [`BindingIndex::refresh`] with a credential epoch |
//!
//! The old code asked SQLite "is this credential still good?" whenever a path
//! remembered to ask (`session_reconnect.rs` `permitted_negotiation`,
//! `native_replacements/presence.rs` source check). Here the question is
//! turned around: a revocation is an event, and the index answers "which live
//! entries does it touch?" in work proportional to those entries. Nothing is
//! re-checked per packet and nothing is polled.
//!
//! The index is generic over the holder key `H`, so Connection, handoff and
//! consultation entries all bind through one index and one revocation reaches
//! all of them. A holder is expected to name its Session (for example
//! `(SessionKey, Entry)`), so the host can deliver each [`Fence`] to the turn
//! of the Session that owns it.
//!
//! Seams (joins are the integrator's; this module edits no other file):
//! * Connection: bind at offer admission (the preparation record and the
//!   peer proof are in hand), [`BindingIndex::release`] at `Retired`. A
//!   [`Fence`] for a Connection entry closes that connection's send and
//!   receive permission at the Session gate (today `Session::detach`) and
//!   retires the book entry with `RetireCause::Revoked`.
//! * Handoff and consultation: bind the entry under its original; a
//!   [`Fence`] for it calls `Handoffs::binding_lost`.
//! * Membership: [`Revocation::member`] is set for an identity revocation;
//!   the host turns it into a removal at every conversation the identity is
//!   a member of, which then fences dependent Sessions by its own
//!   `Revocation`.
//! * Install sites: [`BindingIndex::grant`] at attach, cut and audience
//!   apply refuses a lease that passed before its timer turn ran.
//! * Host: deliver a revocation to [`BindingIndex::revoke`] as its own
//!   event, not batched behind durable work, and deliver each Session's
//!   fences as the next turn of that Session. Arm one timer at
//!   [`BindingIndex::next_deadline`] and call [`BindingIndex::expire`] when
//!   it fires.
//!
//! Every change of a lease is decided by the generated `binding_lease` rows
//! of `orchestration/connect.yaml` (YAML-211..215). This index resolves their
//! guards and carries out their effects.
//!
//! Pure memory: no I/O, clock, storage or locking. Ticks are passed in.
//! All subjects of one binding belong to one tenant, and every revocation
//! names a tenant, so a host can shard indexes by tenant with no
//! cross-shard operation.
mod types;

#[cfg(test)]
mod properties;
#[cfg(test)]
mod tests;

pub use types::{
    BindError, Binding, CredentialId, DeviceId, DurableKeys, Fence, FenceCause, IdentityId, KeyId,
    MemberNotice, PreparationId, Refresh, Refusal, ResourceId, Resources, Revocation, Subject,
    SubjectKind, MAX_RESOURCES,
};

use connect_orchestration::{
    typed::{
        binding_lease::{step, BindingLease, Event, GuardValues, State},
        Refusal as Denied,
    },
    Effect,
};
use std::collections::{BTreeSet, HashMap};
use std::fmt::Debug;
use std::hash::Hash;

/// What a holder key must support. Implemented for every suitable type.
pub trait Holder: Clone + Ord + Hash + Debug {}
impl<T: Clone + Ord + Hash + Debug> Holder for T {}

struct Bound {
    binding: Binding,
    /// Credential epoch: 0 at bind, advanced by every applied refresh.
    epoch: u64,
}

/// Counters for the "work proportional to the affected entries" proofs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IndexWork {
    /// Holders visited by revocations and expiries.
    pub holders_visited: u64,
    /// Subject index entries inserted or removed.
    pub index_updates: u64,
}

/// One index for a tenant shard (or the whole process).
pub struct BindingIndex<H: Holder> {
    entries: HashMap<H, Bound>,
    by_subject: HashMap<Subject, BTreeSet<H>>,
    deadlines: BTreeSet<(u64, H)>,
    /// Revoked subjects and how long to refuse late binds of them.
    revoked: HashMap<Subject, u64>,
    revoked_until: BTreeSet<(u64, Subject)>,
    work: IndexWork,
}

impl<H: Holder> Default for BindingIndex<H> {
    fn default() -> Self {
        Self::new()
    }
}

impl<H: Holder> BindingIndex<H> {
    pub fn new() -> Self {
        Self {
            entries: HashMap::new(),
            by_subject: HashMap::new(),
            deadlines: BTreeSet::new(),
            revoked: HashMap::new(),
            revoked_until: BTreeSet::new(),
            work: IndexWork::default(),
        }
    }

    /// Bind `holder` to the authority that admitted it.
    ///
    /// Refused when the source lease has already passed, when any of its
    /// subjects was revoked (a revocation that raced the admission), or when
    /// the holder is already bound. Returns the new earliest deadline when it
    /// moved, so the host re-arms its one timer; `None` means the armed timer
    /// is still right.
    pub fn bind(
        &mut self,
        holder: H,
        binding: Binding,
        now: u64,
    ) -> Result<Option<u64>, BindError> {
        self.prune(now);
        let revoked = self.revoked_subject(&binding);
        let guards = GuardValues {
            event_now: Some(now),
            fact_lease_deadline: Some(binding.source_expires_at),
            fact_credential_current: revoked.is_none(),
            ..Default::default()
        };
        let effects = self
            .decide(&holder, Event::BindingBind, &guards)
            .map_err(|why| denied(why, revoked, BindError::AlreadyBound))?;
        let before = self.next_deadline();
        self.insert(holder, binding, 0);
        Ok(self.rearm(effects, before))
    }

    /// Apply a credential refresh: the live entry now rests on another
    /// credential, key and device of the same identity, with a new source
    /// lease. The epoch must advance, so a late or repeated refresh changes
    /// nothing. Old subjects stop reaching this holder in the same step.
    pub fn refresh(
        &mut self,
        holder: &H,
        refresh: Refresh,
        now: u64,
    ) -> Result<Option<u64>, BindError> {
        self.prune(now);
        let Some(bound) = self.entries.get(holder) else {
            return Err(BindError::Unbound);
        };
        let epoch = bound.epoch;
        let mut next = bound.binding.clone();
        next.credential = refresh.credential;
        next.key = refresh.key;
        next.device = refresh.device;
        next.source_expires_at = refresh.source_expires_at;
        let revoked = self.revoked_subject(&next);
        let guards = GuardValues {
            event_epoch: Some(refresh.epoch),
            fact_epoch: Some(epoch),
            event_now: Some(now),
            fact_lease_deadline: Some(next.source_expires_at),
            fact_credential_current: revoked.is_none(),
            ..Default::default()
        };
        let effects = self
            .decide(holder, Event::BindingRefresh, &guards)
            .map_err(|why| denied(why, revoked, BindError::Unbound))?;
        let before = self.next_deadline();
        self.remove(holder);
        self.insert(holder.clone(), next, refresh.epoch);
        Ok(self.rearm(effects, before))
    }

    /// The holder ended for its own reasons (retired, released, settled).
    /// Nothing is fenced. Returns its binding, if it was bound.
    pub fn release(&mut self, holder: &H) -> Option<Binding> {
        let guards = GuardValues {
            // The holder key names the exact entry it releases.
            event_binding_matches_fact_binding: self.entries.contains_key(holder),
            ..Default::default()
        };
        self.decide(holder, Event::BindingRelease, &guards).ok()?;
        self.remove(holder)
    }

    /// A subject was revoked. Every holder bound to it is unbound and returned
    /// as a [`Fence`] in this one step; holders not bound to it are untouched.
    ///
    /// `refuse_until` is how long to keep refusing late binds of the subject:
    /// pass the subject's own expiry when it has one (a credential, a key), or
    /// `now` plus the admission horizon (the longest an admission checked
    /// before this revocation can take to reach [`bind`](Self::bind)). The
    /// durable store refuses later admissions on its own; this only closes the
    /// race. A repeated revocation fences nothing more and may extend the
    /// window.
    pub fn revoke(&mut self, subject: Subject, refuse_until: u64, now: u64) -> Revocation<H> {
        self.prune(now);
        if refuse_until > now {
            let until = self
                .revoked
                .get(&subject)
                .copied()
                .map_or(refuse_until, |u| u.max(refuse_until));
            if let Some(old) = self.revoked.insert(subject.clone(), until) {
                self.revoked_until.remove(&(old, subject.clone()));
            }
            self.revoked_until.insert((until, subject.clone()));
        }
        let holders: Vec<H> = self
            .by_subject
            .get(&subject)
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default();
        let mut fences = Vec::with_capacity(holders.len());
        for holder in holders {
            self.work.holders_visited += 1;
            let guards = GuardValues {
                event_binding_matches_fact_binding: self
                    .entries
                    .get(&holder)
                    .is_some_and(|b| b.binding.subjects().contains(&subject)),
                ..Default::default()
            };
            let cause = FenceCause::Revoked(subject.clone());
            fences.extend(self.fence(holder, Event::BindingRevoke, &guards, cause));
        }
        let member = match &subject.kind {
            SubjectKind::Identity(identity) => Some(MemberNotice {
                tenant: subject.tenant.clone(),
                identity: identity.clone(),
            }),
            _ => None,
        };
        Revocation {
            subject,
            fences,
            member,
        }
    }

    /// The host's timer fired at `now`. Every holder whose source lease has
    /// passed is unbound and fenced. Returns the fences and the next deadline
    /// to arm (if any).
    pub fn expire(&mut self, now: u64) -> (Vec<Fence<H>>, Option<u64>) {
        self.prune(now);
        let mut fences = Vec::new();
        while let Some((at, holder)) = self.deadlines.first().cloned() {
            if at > now {
                break;
            }
            // Pop the deadline before anything else, so each pass shrinks the
            // set and the loop ends even if an entry and its deadline ever
            // disagree.
            self.deadlines.pop_first();
            self.work.holders_visited += 1;
            // Only the binding's current lease may fence it: a stale deadline
            // (one a refresh replaced) must never cut a live call.
            let current = self
                .entries
                .get(&holder)
                .map(|b| b.binding.source_expires_at);
            let guards = GuardValues {
                event_timer_matches_fact_lease_timer: current == Some(at),
                event_now: Some(now),
                fact_lease_deadline: current,
                ..Default::default()
            };
            let cause = FenceCause::Expired { at };
            fences.extend(self.fence(holder, Event::BindingLeaseExpiry, &guards, cause));
        }
        (fences, self.next_deadline())
    }

    /// The guard for every place that installs routes or activates an entry
    /// (attach, cut, consultation audience, refresh apply). It needs no timer
    /// to have fired: a lease that has passed refuses even if its expiry turn
    /// has not run yet.
    pub fn grant(&self, holder: &H, now: u64) -> Result<&Binding, Refusal> {
        match self.entries.get(holder) {
            None => Err(Refusal::Unbound),
            Some(b) if b.binding.source_expires_at <= now => Err(Refusal::Expired),
            Some(b) => Ok(&b.binding),
        }
    }

    pub fn get(&self, holder: &H) -> Option<&Binding> {
        self.entries.get(holder).map(|b| &b.binding)
    }

    pub fn epoch(&self, holder: &H) -> Option<u64> {
        self.entries.get(holder).map(|b| b.epoch)
    }

    /// Holders bound to `subject`, in order.
    pub fn holders(&self, subject: &Subject) -> impl Iterator<Item = &H> {
        self.by_subject.get(subject).into_iter().flatten()
    }

    /// Whether late binds of `subject` are still refused.
    pub fn is_revoked(&self, subject: &Subject) -> bool {
        self.revoked.contains_key(subject)
    }

    pub fn next_deadline(&self) -> Option<u64> {
        self.deadlines.first().map(|(at, _)| *at)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Revoked subjects still remembered.
    pub fn remembered_revocations(&self) -> usize {
        self.revoked.len()
    }

    pub fn work(&self) -> IndexWork {
        self.work
    }

    fn revoked_subject(&self, binding: &Binding) -> Option<Subject> {
        binding
            .subjects()
            .into_iter()
            .find(|s| self.revoked.contains_key(s))
    }

    /// Take the holder's lease through its generated row.
    fn decide(
        &self,
        holder: &H,
        event: Event,
        guards: &GuardValues,
    ) -> Result<&'static [Effect], Denied> {
        let lease = |bound| {
            if bound {
                BindingLease::Bound
            } else {
                BindingLease::Absent
            }
        };
        let state = State {
            binding_lease: lease(self.entries.contains_key(holder)),
        };
        let (next, row) = step(state, event, guards)?;
        // Each caller applies a fixed change. Refuse a row that reaches
        // another state instead of applying something it did not decide.
        let bound = matches!(event, Event::BindingBind | Event::BindingRefresh);
        if next.binding_lease != lease(bound) {
            return Err(Denied::OutOfState);
        }
        Ok(row.effects)
    }

    /// Unbind a holder whose row orders its fence.
    fn fence(
        &mut self,
        holder: H,
        event: Event,
        guards: &GuardValues,
        cause: FenceCause,
    ) -> Option<Fence<H>> {
        let effects = self.decide(&holder, event, guards).ok()?;
        let binding = self.remove(&holder)?;
        effects
            .contains(&Effect::AuthorityFenceBindingHolders)
            .then_some(Fence {
                holder,
                binding,
                cause,
            })
    }

    fn insert(&mut self, holder: H, binding: Binding, epoch: u64) {
        for subject in binding.subjects() {
            self.work.index_updates += 1;
            self.by_subject
                .entry(subject)
                .or_default()
                .insert(holder.clone());
        }
        self.deadlines
            .insert((binding.source_expires_at, holder.clone()));
        self.entries.insert(holder, Bound { binding, epoch });
    }

    fn remove(&mut self, holder: &H) -> Option<Binding> {
        let bound = self.entries.remove(holder)?;
        for subject in bound.binding.subjects() {
            self.work.index_updates += 1;
            if let Some(set) = self.by_subject.get_mut(&subject) {
                set.remove(holder);
                if set.is_empty() {
                    self.by_subject.remove(&subject);
                }
            }
        }
        self.deadlines
            .remove(&(bound.binding.source_expires_at, holder.clone()));
        Some(bound.binding)
    }

    /// The host owns one timer, so arming is a new earliest deadline.
    fn rearm(&self, effects: &[Effect], before: Option<u64>) -> Option<u64> {
        let after = self.next_deadline();
        (effects.contains(&Effect::ExecutorArmLeaseTimer) && after != before)
            .then_some(after)
            .flatten()
    }

    /// Forget revocations whose refusal window has passed. Amortized: each
    /// remembered revocation is removed once.
    fn prune(&mut self, now: u64) {
        while let Some((until, subject)) = self.revoked_until.first().cloned() {
            if until > now {
                break;
            }
            self.revoked_until.remove(&(until, subject.clone()));
            self.revoked.remove(&subject);
        }
    }
}

/// Name the refused row in the index's own terms.
fn denied(why: Denied, revoked: Option<Subject>, out_of_state: BindError) -> BindError {
    match (why, revoked) {
        (Denied::GuardRejected("newerEpoch"), _) => BindError::StaleEpoch,
        (Denied::GuardRejected("credentialCurrent"), Some(subject)) => BindError::Revoked(subject),
        (Denied::GuardRejected("leaseInTime"), _) => BindError::Expired,
        _ => out_of_state,
    }
}
