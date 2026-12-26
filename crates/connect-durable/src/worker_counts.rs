//! Committed counter views and the per-job rollback ledger.
use super::Durable;
use crate::journal::TenantCounts;
use crate::keys::{Keys, TenantKey};
use crate::Result;
use std::collections::HashMap;
use std::sync::atomic::Ordering;

/// The counters, as last published after a commit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    /// Live operation originals, including journal-owned receipts.
    pub live_operations: i64,
    /// Rows in `durable_journal_events`.
    pub journal_events: i64,
    /// Rows in `durable_journal_deliveries`: the journal budget unit.
    pub journal_deliveries: i64,
}

/// The expiry count and the period catalog's bounds, mirrored in memory.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Tally {
    /// Number of answers retired, including grouped retirement facts.
    pub purged_total: i64,
    /// `delivery_total` of the newest event.
    pub last_delivery_total: i64,
    /// The open journal period.
    pub period: i64,
    /// Highest `op_k` of the newest closed period: purge stops there.
    pub closed_op_k: i64,
    /// Every event at or below this sequence is in a dropped period.
    pub dropped_seq: i64,
    /// `delivery_total` at `dropped_seq`.
    pub dropped_total: i64,
}

impl Tally {
    pub(crate) fn counters(&self, keys: &Keys) -> Counters {
        Counters {
            live_operations: keys.op - self.purged_total,
            journal_events: keys.seq - self.dropped_seq,
            journal_deliveries: self.last_delivery_total - self.dropped_total,
        }
    }
}

/// In-memory state that must be undone when a job rolls back.
pub(crate) enum Undo {
    Directory(crate::membership::Prior),
    Invitation(Box<crate::session_invitees::Prior>),
    Move(Box<crate::movement_ledger::Prior>),
    JournalExpiry(crate::OpKey, Option<Vec<u8>>),
    JournalPin((i64, crate::OpKey)),
    RoomClosed((i64, i64)),
    Principal(i64),
    StoreName,
    Original(crate::originals::Name, bool),
    Expired(
        crate::originals::Name,
        Option<crate::replacement_expiry::Witness>,
    ),
    Tenant {
        tenant: i64,
        operations: i64,
        deliveries: i64,
        /// Also counted in the current period (accepts and deliveries, not
        /// purges).
        in_period: bool,
    },
}

/// Live operation ownership and per-tenant operation and delivery counts.
pub(crate) struct Live {
    /// One-way handoff to the installation's signed provisioning directory.
    pub(crate) store_identities: bool,
    pub(crate) moves: crate::movement_ledger::Ledger,
    pub(crate) originals: crate::originals::Originals,
    pub tenants: HashMap<i64, TenantCounts>,
    /// The current period's per-tenant accepts and deliveries, written as
    /// the period's totals rows when it closes (no scan) and then cleared.
    pub period: HashMap<i64, TenantCounts>,
}

impl Live {
    pub(super) fn tenant_add(
        &mut self,
        tenant: i64,
        operations: i64,
        deliveries: i64,
        in_period: bool,
    ) {
        add_counts(&mut self.tenants, tenant, operations, deliveries);
        if in_period {
            add_counts(&mut self.period, tenant, operations, deliveries);
        }
    }

    pub(super) fn undo(&mut self, undo: Vec<Undo>) {
        for entry in undo.into_iter().rev() {
            match entry {
                Undo::JournalExpiry(op, old) => self.moves.undo_expiry(op, old),
                Undo::JournalPin(key) => {
                    self.moves.retention.pinned.remove(&key);
                }
                Undo::RoomClosed(key) => {
                    self.moves.retention.closed.remove(&key);
                }
                Undo::Move(prior) => self.moves.undo(*prior),
                Undo::Directory(prior) => self.moves.directory.undo(prior),
                Undo::Invitation(prior) => self.moves.invitations.undo(*prior),
                Undo::StoreName => {
                    self.originals.pending.pop();
                }
                Undo::Principal(key) => {
                    self.originals.principals.remove(&key);
                }
                Undo::Original(name, _) => self.originals.release(name),
                Undo::Expired(name, _) => self.originals.undo_expiry(name),
                Undo::Tenant {
                    tenant,
                    operations,
                    deliveries,
                    in_period,
                } => self.tenant_add(tenant, -operations, -deliveries, in_period),
            }
        }
    }
}

fn add_counts(map: &mut HashMap<i64, TenantCounts>, tenant: i64, operations: i64, deliveries: i64) {
    let entry = map.entry(tenant).or_default();
    entry.operations += operations;
    entry.deliveries += deliveries;
    if *entry == TenantCounts::default() {
        map.remove(&tenant);
    }
}

/// Sizes of the live maps, for tests and metrics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LiveSizes {
    /// Tenants with live operations or deliveries.
    pub tenants: usize,
}

impl Durable {
    /// One tenant's live counts, as of the last commit.
    pub async fn tenant_counts(&self, tenant: TenantKey) -> Result<TenantCounts> {
        self.other(move |state| {
            Ok(state
                .live
                .tenants
                .get(&tenant.0)
                .copied()
                .unwrap_or_default())
        })
        .await
    }

    /// Every tenant's live counts, as of the last commit.
    pub async fn all_tenant_counts(&self) -> Result<HashMap<TenantKey, TenantCounts>> {
        self.other(|state| {
            Ok(state
                .live
                .tenants
                .iter()
                .map(|(k, v)| (TenantKey(*k), *v))
                .collect())
        })
        .await
    }

    /// Passive checkpoints the writer has asked its checkpoint thread for:
    /// one every [`crate::Config::checkpoint_every`] commits.
    pub fn checkpoint_requests(&self) -> i64 {
        self.published.checkpoint_requests.load(Ordering::Acquire)
    }

    /// Journal period closes at [`crate::Config::period_rows`] that failed (each is
    /// also logged). The period stays open and the close is retried one
    /// threshold later.
    pub fn period_close_failures(&self) -> i64 {
        self.published.period_close_failures.load(Ordering::Acquire)
    }

    /// Catch-up checkpoints after which the next transaction restarts the
    /// WAL (see [`crate::Config::checkpoint_every`]).
    pub fn wal_restarts(&self) -> i64 {
        self.published.wal_restarts.load(Ordering::Acquire)
    }

    /// The counters as of the last commit: one atomic load each.
    pub fn counters(&self) -> Counters {
        Counters {
            live_operations: self.published.live_operations.load(Ordering::Acquire),
            journal_events: self.published.journal_events.load(Ordering::Acquire),
            journal_deliveries: self.published.journal_deliveries.load(Ordering::Acquire),
        }
    }

    /// Entries in the live maps.
    pub async fn live_sizes(&self) -> Result<LiveSizes> {
        self.other(|state| {
            Ok(LiveSizes {
                tenants: state.live.tenants.len(),
            })
        })
        .await
    }
}
