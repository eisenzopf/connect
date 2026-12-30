//! Fresh authorized views over the journal, with bounded ephemeral snapshot pages.
pub(crate) mod admission;
mod connection_revision;
mod continuation_slots;
mod device_inbox;
pub(crate) use device_inbox::{addressed, delivery_address};
mod history;
pub(crate) use history::History;
mod journal;
mod movement_inbox;
pub(crate) mod order;
use order::{Through, Window};
mod publications;
mod session_inbox;
pub use publications::RuntimePublication;
pub(crate) use session_inbox::context_event;
#[cfg(test)]
pub(crate) use session_inbox::history_for_test;
pub(crate) mod session_journal;
pub(crate) use connection_revision::stream_revision;
pub(crate) mod observations;
pub(crate) mod snapshot_reader;
mod snapshots;
pub(crate) use snapshot_reader::SnapshotReader;
#[cfg(test)]
pub(crate) mod snapshot_test_probe;
pub use observations::{SessionObservationActivity, SessionObservationSource};
#[cfg(test)]
mod tests;
use crate::{audience, cursor, identity::actor_from_connection, Actor, Store};
use connect_protocol::{events::*, Error, Result};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::Mutex;
// Bound independent recovery jobs and preemptible ordinary permits. A single
// fact keeps its entire audience together, even above this window.
pub(crate) const JOURNAL_WRITE_BATCH: usize = 128;
const MAX_SNAPSHOT_BYTES: usize = 8 * 1024 * 1024;
const MAX_CACHE_BYTES: usize = 64 * 1024 * 1024;
const MAX_SNAPSHOTS: usize = 32;
#[derive(Default)]
pub(crate) struct Runtime {
    snapshots: continuation_slots::Slots,
    publications: publications::Reader,
    snapshot_sequence: std::sync::atomic::AtomicU64,
    observations: Mutex<observations::Buffer>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Position {
    purpose: String,
    identity: String,
    conversation: String,
    epoch: u64,
    #[serde(default)]
    ceiling: String,
    through: Through,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Lease {
    purpose: String,
    identity: String,
    credential: String,
    conversation: String,
    epoch: u64,
    ceiling: String,
    runtime: String,
    expires_at: i64,
}
fn invalid() -> Error {
    Error::new(
        "invalid-request",
        "Invalid snapshot or subscription request",
    )
}
fn resync() -> Error {
    Error::new(
        "resync-required",
        "Snapshot expired or was evicted; request a fresh conversation snapshot",
    )
}
pub(crate) fn scope(actor: &Actor) -> Result<String> {
    let mut ops = actor.scope.operations.clone();
    ops.sort();
    ops.dedup();
    let mut recipients = actor.scope.recipients.clone();
    recipients.sort();
    recipients.dedup();
    Ok(hex::encode(Sha256::digest(
        serde_json::to_vec(&(ops, recipients)).map_err(|_| Error::storage())?,
    )))
}
fn authorize(c: &Connection, actor: &Actor, cid: &str, permission: &str) -> Result<u64> {
    connect_protocol::transitions::id(cid)?;
    actor.require(permission)?;
    Ok(audience::member(c, &actor.identity_id, cid, true)?.membership_epoch)
}
pub(crate) fn high_watermark(c: &Connection) -> Result<i64> {
    if let Some(cut) = order::mounted_cut(c, 0)? {
        return Ok(cut.ordinary);
    }
    c.query_row(
        "SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name='journal'),0)",
        [],
        |r| r.get(0),
    )
    .map_err(|_| Error::storage())
}
fn position(
    tokens: &cursor::EventKey<'_>,
    actor: &Actor,
    cid: &str,
    epoch: u64,
    ceiling: &str,
    through: Through,
) -> Result<String> {
    tokens.seal(&Position {
        purpose: "journal".into(),
        identity: actor.identity_id.clone(),
        conversation: cid.into(),
        epoch,
        ceiling: ceiling.into(),
        through,
    })
}
impl Store {
    /// Resolves once a snapshot metadata reader is returned after this call.
    /// A signed read that found every reader in use waits for this, holding
    /// nothing of the Store, and is then taken again.
    pub fn snapshot_reader_returned(
        &self,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        self.snapshot_reader.returned()
    }
}
#[cfg(any(test, feature = "test-positions"))]
impl Store {
    /// The same journal position held by `credential` under its current
    /// membership, as a snapshot taken there would have returned. Reads
    /// from it keep every production check.
    pub fn rebind_position_for_test(
        &self,
        credential: &str,
        cid: &str,
        cursor: &str,
    ) -> Result<String> {
        let c = self.connection()?;
        let actor = actor_from_connection(&c, credential)?;
        let epoch = authorize(&c, &actor, cid, "conversation.get")?;
        let tokens = cursor::EventKey::new(&c);
        let from: Position = tokens.open(cursor)?;
        position(&tokens, &actor, cid, epoch, &scope(&actor)?, from.through)
    }
}
fn limit(store: &Store, requested: Option<u32>) -> Result<usize> {
    let value = requested.unwrap_or(100.min(store.limits.page_size));
    crate::conversations::page_limit(value, store.limits.page_size.min(500))?;
    Ok(value as usize)
}
/// Compare the held page with its one fresh actor check, including the
/// exact participant incarnation and the credential’s complete ceiling.
fn check_page_actor(
    c: &Connection,
    cid: &str,
    actor: &Actor,
    fresh: &Actor,
    participant: &str,
    epoch: u64,
) -> Result<()> {
    let member = audience::member(c, &fresh.identity_id, cid, true)?;
    // Both actors come from this SQL snapshot. Equal vectors avoid
    // sorting, serializing and hashing two identical scope lists.
    let exact = fresh.scope.operations == actor.scope.operations
        && fresh.scope.recipients == actor.scope.recipients;
    if fresh.credential_id != actor.credential_id
        || fresh.identity_id != actor.identity_id
        || (!exact && scope(fresh)? != scope(actor)?)
        || member.participant_id != participant
        || member.membership_epoch != epoch
    {
        return Err(Error::forbidden());
    }
    Ok(())
}
fn current(c: &Connection, actor: &Actor) -> Result<()> {
    let fresh = actor_from_connection(c, &actor.credential_id)?;
    if scope(&fresh)? != scope(actor)? {
        return Err(Error::forbidden());
    }
    Ok(())
}
impl Store {
    /// Hold the real Conversation reader capacity during one isolated control test.
    #[cfg(feature = "test-support")]
    pub fn with_conversation_readers_held_for_test<T>(
        &self,
        test: impl FnOnce() -> T,
    ) -> Result<T> {
        self.snapshot_reader.with_all_held_for_test(test)
    }

    pub fn conversation_snapshot(
        &self,
        credential: &str,
        cid: &str,
        query: SnapshotQuery,
    ) -> Result<SnapshotPage> {
        self.conversation_snapshot_with_peer(credential, cid, query, None)
    }
    pub fn conversation_snapshot_with_peer(
        &self,
        credential: &str,
        cid: &str,
        query: SnapshotQuery,
        peer: Option<&crate::PeerAuthorityGuard>,
    ) -> Result<SnapshotPage> {
        let wait = crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
        wait.check()?;
        // Authority and reader admission wait for their own release signals.
        // A suspended roster has no such signal here. Return the refusal to
        // the caller without repeatedly rediscovering the same sources. Only
        // a completed offer that is not listed yet earns another attempt, and
        // each attempt takes and releases its own authority. A peer's grant
        // belongs to its caller, whose admission has already waited.
        if peer.is_some() {
            return self
                .snapshot_attempt(credential, cid, query, peer, &wait)
                .map_err(Self::unlisted_is_busy);
        }
        self.after_listing(cid, &wait, || {
            self.snapshot_attempt(credential, cid, query.clone(), None, &wait)
        })
    }
    /// One read, which does not wait for an unlisted offer.
    #[cfg(test)]
    pub(crate) fn snapshot_once_for_test(
        &self,
        credential: &str,
        cid: &str,
    ) -> Result<SnapshotPage> {
        let wait = crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
        self.snapshot_attempt(credential, cid, Default::default(), None, &wait)
    }
    fn snapshot_attempt(
        &self,
        credential: &str,
        cid: &str,
        query: SnapshotQuery,
        peer: Option<&crate::PeerAuthorityGuard>,
        wait: &crate::AuthorityWait,
    ) -> Result<SnapshotPage> {
        // A read connection is never authority. Retain the actual installation
        // owner through this same bounded snapshot and recheck before return.
        let owner = self.runtime_ownership.permit(&self.path)?;
        let owned = if peer.is_none() {
            // Discover once, then release the reader before waiting for
            // authority. The actual capture below derives and checks every
            // returned source again under the acquired interval.
            let scopes = {
                let c = self.snapshot_reader.take(Some(wait))?;
                let _facts = crate::authority_facts::Interval::begin(&c, owner.as_ref());
                crate::authority_facts::steady(&c, |tx| {
                    let actor = actor_from_connection(tx, credential)?;
                    admission::snapshot_scopes(tx, &actor, cid, &query, self)
                })?
            };
            #[cfg(test)]
            snapshot_test_probe::discovered();
            Some(self.acquire_authority(&scopes, wait)?)
        } else {
            None
        };
        let held = match peer {
            Some(proof) => Self::peer_scopes(proof),
            None => owned.as_ref().ok_or_else(Error::forbidden)?,
        };
        let c = self
            .snapshot_reader
            .take(if peer.is_none() { Some(wait) } else { None })?;
        let _facts = crate::authority_facts::Interval::begin(&c, owner.as_ref());
        let sources = owner
            .as_ref()
            .map(|o| o.memberships.event_read())
            .transpose()?;
        let (result, pending, deadline) = crate::authority_facts::steady(&c, |tx| {
            // Capture before the first possible SQL read in the deferred
            // transaction. A later durable commit must never advance this
            // cursor beyond what the frozen projection can contain.
            let cut = query
                .page
                .is_none()
                .then(|| Through::capture(tx))
                .transpose()?;
            let read_actor = || match peer {
                Some(proof) => self.snapshot_page_actor(tx, proof, credential, cid, &query),
                None => actor_from_connection(tx, credential),
            };
            let actor = read_actor()?;
            connect_protocol::transitions::id(cid)?;
            actor.require("conversation.get")?;
            let member = audience::member(tx, &actor.identity_id, cid, true)?;
            let epoch = member.membership_epoch;
            let size = limit(self, query.limit)?;
            // One read-only deferred snapshot freezes the SQL projection while current
            // source fences exclude authority changes. Validate the very items we
            // return instead of capturing the entire topology three times. The
            // final actor/key/peer checks and both coverage checks remain current.
            let (result, pending, scopes) = if let Some(page) = &query.page {
                let result = snapshots::page(tx, &actor, cid, epoch, page, size, self)?;
                let scopes = admission::snapshot_projection_scopes(tx, &actor, cid, &result.items)?;
                if !self.authority_covers(held, &scopes) {
                    return Err(admission::changed());
                }
                (result, None, scopes)
            } else {
                let (captured, scopes) =
                    snapshots::read_sources(tx, &actor, cid, cut.ok_or_else(Error::storage)?)?;
                if !self.authority_covers(held, &scopes) {
                    return Err(admission::changed());
                }
                let (result, pending) = snapshots::create_captured(
                    tx,
                    &actor,
                    cid,
                    epoch,
                    size,
                    self,
                    captured,
                    &cursor::EventKey::new(tx),
                )?;
                (result, pending, scopes)
            };
            let fresh = read_actor()?;
            check_page_actor(tx, cid, &actor, &fresh, &member.participant_id, epoch)?;
            if !self.authority_covers(held, &scopes) {
                return Err(admission::changed());
            }
            #[cfg(test)]
            snapshot_test_probe::checkpoint();
            Ok((result, pending, actor.expires_at.min(fresh.expires_at)))
        })?;
        // Check file custody after the read transaction as well as at
        // admission. A retired owner cannot publish a continuation.
        if let Some(owner) = &owner {
            owner.check(&self.path)?;
            if owner.session_media.get().is_some_and(|source| {
                !source
                    .upgrade()
                    .is_some_and(|media| media.snapshot_ready(cid))
            }) {
                return Err(admission::unsettled());
            }
        }
        if let Some(sources) = sources {
            sources.verify()?;
        }
        let now = crate::now();
        if now >= deadline || peer.is_some_and(|proof| !proof.current()) {
            return Err(Error::forbidden());
        }
        if result.expires_at <= now {
            return Err(resync());
        }
        snapshots::publish(self, pending)?;
        Ok(result)
    }
    /// One bounded catch-up page. A live transport can long-poll this same read;
    /// it never queues payloads or pins a SQLite read transaction while waiting.
    pub fn conversation_events(
        &self,
        credential: &str,
        cid: &str,
        query: EventQuery,
    ) -> Result<EventPage> {
        let wait = crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
        wait.check()?;
        // No authority is held between two attempts.
        self.after_listing(cid, &wait, || {
            // As for standalone snapshots, check the captured, authorized
            // prefix under the guard instead of preparing a third projection.
            let scopes = {
                let c = self.connection()?;
                let actor = actor_from_connection(&c, credential)?;
                admission::event_scopes(&c, &actor, cid, &query, self)?
            };
            #[cfg(test)]
            snapshot_test_probe::discovered();
            let held = self.acquire_authority(&scopes, &wait)?;
            // A changed source refuses this page. Only the caller can resume
            // from the same cursor after a change or a new explicit request.
            self.events_attempt(credential, cid, query.clone(), &held, None)
        })
    }
    pub fn conversation_events_with_authority(
        &self,
        credential: &str,
        cid: &str,
        query: EventQuery,
        held: &std::sync::Arc<crate::AuthorityGuardSet>,
    ) -> Result<EventPage> {
        self.events_held(credential, cid, query, held, None)
    }
    pub fn conversation_events_with_peer(
        &self,
        credential: &str,
        command: &crate::PeerSubscriptionCommand,
        peer: &crate::PeerAuthorityGuard,
    ) -> Result<EventPage> {
        self.events_held(
            credential,
            &command.conversation_id,
            command.query.clone(),
            Self::peer_scopes(peer),
            Some((command, peer)),
        )
    }
    fn events_held(
        &self,
        credential: &str,
        cid: &str,
        query: EventQuery,
        held: &std::sync::Arc<crate::AuthorityGuardSet>,
        peer: Option<(&crate::PeerSubscriptionCommand, &crate::PeerAuthorityGuard)>,
    ) -> Result<EventPage> {
        // The caller's authority cannot be released here, so never wait.
        self.events_attempt(credential, cid, query, held, peer)
            .map_err(Self::unlisted_is_busy)
    }
    fn events_attempt(
        &self,
        credential: &str,
        cid: &str,
        query: EventQuery,
        held: &std::sync::Arc<crate::AuthorityGuardSet>,
        peer: Option<(&crate::PeerSubscriptionCommand, &crate::PeerAuthorityGuard)>,
    ) -> Result<EventPage> {
        let mut c = self.connection()?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        // Scope discovery preceded the held guard. Under this immediate
        // transaction project exactly one page and check *its* source set.
        // No projection or derived cursor key crosses a read boundary.
        let owner = crate::authority_facts::active_owner(&tx);
        let sources = owner
            .as_ref()
            .map(|o| o.memberships.event_read())
            .transpose()?;
        let read_actor = || match peer {
            Some((command, proof)) => self.subscription_page_actor(&tx, proof, credential, command),
            None => actor_from_connection(&tx, credential),
        };
        let actor = read_actor()?;
        let tokens = cursor::EventKey::new(&tx);
        let plan = admission::prepare(
            &tx,
            &actor,
            cid,
            &query,
            self,
            &tokens,
            peer.map(|(command, _)| command),
        )?;
        let epoch = plan.member.membership_epoch;
        let maximum = plan.maximum;
        let needs_resync = plan.needs_resync;
        let lease = &plan.lease;
        let (result, pending, scopes) = if plan.after.is_none() || needs_resync {
            actor.require("conversation.get")?;
            let (captured, scopes) = snapshots::read_sources(&tx, &actor, cid, maximum.end)?;
            if !self.authority_covers(held, &scopes) {
                return Err(admission::changed());
            }
            let (snapshot, pending) = snapshots::create_captured(
                &tx, &actor, cid, epoch, plan.size, self, captured, &tokens,
            )?;
            (
                EventPage {
                    conversation_id: cid.into(),
                    events: vec![],
                    cursor: snapshot.cursor.clone(),
                    has_more: snapshot.has_more,
                    lease: if needs_resync {
                        None
                    } else {
                        Some(tokens.seal(lease)?)
                    },
                    expires_at: (!needs_resync).then_some(lease.expires_at),
                    resync_required: needs_resync,
                    snapshot: Some(snapshot),
                },
                pending,
                scopes,
            )
        } else {
            let (events, through, has_more) = journal::page(&tx, &actor, cid, &plan, &tokens)?;
            let scopes = admission::event_projection_scopes(&tx, &actor, cid, &events)?;
            if !self.authority_covers(held, &scopes) {
                return Err(admission::changed());
            }
            (
                EventPage {
                    conversation_id: cid.into(),
                    events: events
                        .into_iter()
                        .map(|projection| projection.event)
                        .collect(),
                    cursor: position(&tokens, &actor, cid, epoch, &lease.ceiling, through)?,
                    has_more,
                    lease: Some(tokens.seal(lease)?),
                    expires_at: Some(lease.expires_at),
                    resync_required: false,
                    snapshot: None,
                },
                None,
                scopes,
            )
        };
        if serde_json::to_vec(&result)
            .map_err(|_| Error::storage())?
            .len()
            > connect_protocol::MAX_PAGE_BYTES
        {
            return Err(Error::new(
                "capacity-exceeded",
                "Event page exceeds encoded byte budget",
            ));
        }
        // SQL sources cannot change beneath the read, but installation,
        // peer, live Session generation and time can. Reauthorize without
        // regenerating ciphertext or substituting a different page.
        let fresh = read_actor()?;
        check_page_actor(&tx, cid, &actor, &fresh, &plan.member.participant_id, epoch)?;
        if !self.authority_covers(held, &scopes) {
            return Err(admission::changed());
        }
        tx.commit().map_err(|_| Error::storage())?;
        if let Some(owner) = &owner {
            owner.check(&self.path)?;
            if (result.snapshot.is_some()
                || (actor.permits("session_get") && maximum.session_after < maximum.session_end))
                && owner.session_media.get().is_some_and(|source| {
                    !source
                        .upgrade()
                        .is_some_and(|media| media.snapshot_ready(cid))
                })
            {
                return Err(admission::unsettled());
            }
        }
        if let Some(sources) = sources {
            sources.verify()?;
        }
        let now = crate::now();
        if now >= actor.expires_at.min(fresh.expires_at)
            || peer.is_some_and(|(_, proof)| !proof.current())
        {
            return Err(Error::forbidden());
        }
        if result.expires_at.is_some_and(|expiry| expiry <= now)
            || result
                .snapshot
                .as_ref()
                .is_some_and(|s| s.expires_at <= now)
        {
            return Err(resync());
        }
        snapshots::publish(self, pending)?;
        Ok(result)
    }
    /// Keep at least 30 days on the persistent profile. The cursor
    /// floor advances once, in the same transaction.
    pub fn prune_conversation_journal(&self, before: i64, maximum: u32) -> Result<u32> {
        if before > crate::now() - 30 * 86400 || maximum == 0 || maximum > 1000 {
            return Err(invalid());
        }
        self.prune_journal_before(before.saturating_sub(1), maximum)
    }

    pub(crate) fn prune_journal_before(&self, cutoff: i64, limit: u32) -> Result<u32> {
        let mut c = self.try_connection()?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let (rows, permit) = self
            .authority_writer_boundary
            .capture_journal_retention(self, &tx, cutoff, limit)?;
        let (mut count, mut highest) = (0, 0);
        {
            let mut delete = tx
                .prepare_cached("DELETE FROM journal WHERE sequence=?1")
                .map_err(|_| Error::storage())?;
            for sequence in rows {
                let deleted = delete.execute([sequence]).map_err(|_| Error::storage())?;
                if deleted != 0 {
                    highest = highest.max(sequence);
                }
                count += deleted;
            }
        }
        order::pruned(&tx, count, highest)?;
        drop(permit);
        tx.commit().map_err(|_| Error::storage())?;
        Ok(count as u32)
    }
}

#[cfg(test)]
pub(crate) fn snapshot_capture_count() -> usize {
    snapshots::capture_count()
}

/// Differential assertion shared by topology, record and operation fixtures.
/// The reference uses the actual captured output and its final coverage planner.
#[cfg(test)]
#[allow(clippy::unwrap_used)]
pub(crate) fn assert_snapshot_scope_plan_for_test(
    store: &Store,
    credential: &str,
    cid: &str,
) -> Vec<SnapshotItem> {
    let c = store.connection().unwrap();
    let actor = actor_from_connection(&c, credential).unwrap();
    let before = snapshot_capture_count();
    let planned = admission::snapshot_scopes(
        &c,
        &actor,
        cid,
        &SnapshotQuery {
            page: None,
            limit: Some(100),
        },
        store,
    )
    .unwrap();
    assert_eq!(snapshot_capture_count(), before);
    let items = snapshots::capture(&c, &actor, cid).unwrap().1;
    let actual = admission::snapshot_projection_scopes(&c, &actor, cid, &items).unwrap();
    assert!(
        planned == actual,
        "source plan differs from actual snapshot footprint"
    );
    items
}

#[cfg(feature = "memory-diagnostics")]
impl Runtime {
    pub(crate) fn memory_counts(&self) -> serde_json::Value {
        // No guard crosses another acquisition, JSON serialization, SQL or await.
        let snapshots = self
            .snapshots
            .try_lock()
            .ok()
            .map(|cache| snapshots::memory_numbers(&cache));
        let observations = self
            .observations
            .try_lock()
            .ok()
            .map(|buffer| buffer.memory_numbers());
        let snapshots = snapshots.map(snapshots::memory_value);
        let observations = observations.map(observations::Buffer::memory_value);
        serde_json::json!({"snapshot_cache":snapshots,"observations":observations,
            "unavailable_is_null":true,"concurrent_snapshot":true})
    }
}

#[cfg(all(test, feature = "memory-diagnostics"))]
mod memory_diagnostic_tests {
    use super::*;
    #[test]
    fn contended_cache_diagnostic_is_unknown_and_releases_no_original_cache() {
        let runtime = Runtime::default();
        let snapshots = runtime.snapshots.lock().unwrap();
        let observations = runtime.observations.lock().unwrap();
        let value = runtime.memory_counts();
        assert!(value["snapshot_cache"].is_null());
        assert!(value["observations"].is_null());
        drop((snapshots, observations));
        let value = runtime.memory_counts();
        assert_eq!(value["snapshot_cache"]["entries"], 0);
        assert_eq!(value["observations"]["entries"], 0);
    }
}
