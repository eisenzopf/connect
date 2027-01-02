//! Installation bindings, owned by the same host as the Session shards.
//! The provisioning witness wakes the owner on invalidation. It does not
//! confer Session presence or authorize a replay.
use super::*;
use crate::back_reference::BackRef;
use crate::canonical_consultation::{answered, store_call};
use crate::canonical_runtime::Runtime as Server;
use crate::session_runtime::SessionRuntime;
use connect_protocol::{transitions::OperationRecord, Error, Result as ApiResult};
use connect_session_runtime::membership::RevocationCause;
use connect_store::{RuntimeSessionAdmission, RuntimeSessionDirectory as Provisioning, Store};
use std::sync::Weak;
use tokio::sync::{Mutex as AsyncMutex, OnceCell};

/// What a read of a conversation meets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReadState {
    /// No Session change is under way.
    Ready,
    /// A Session change is being saved or published. It ends by itself.
    Changing,
    /// The conversation is not in use here, or a change could not be
    /// published. Waiting does not help.
    Unready,
}

pub(super) struct Activated {
    pub(super) provision: Provisioning,
    pub(super) directory: Arc<Directory>,
}
/// How long the people in a call may wait, without hearing each other, for
/// storage to show who still belongs to it. After that their access is gone.
const RENEWAL_LIMIT: std::time::Duration = std::time::Duration::from_secs(30);
type Room = Arc<super::counted::Cell>;

#[derive(Default)]
pub(crate) struct Host {
    pub(super) store: Option<Weak<Store>>,
    pub(super) server: std::sync::OnceLock<BackRef<Server>>,
    owner: BackRef<SessionRuntime>,
    rooms: Mutex<HashMap<String, Room>>,
    pub(super) closes: std::sync::RwLock<HashMap<String, close_journal::Record>>,
    pub(super) close_receipts: AtomicU64,
    ready: OnceCell<()>,
    #[cfg(feature = "test-support")]
    end_rows: std::sync::OnceLock<tokio::sync::mpsc::UnboundedSender<(String, &'static str)>>,
    #[cfg(feature = "fault-injection")]
    saved_hold: Mutex<Option<SavedHold>>,
    #[cfg(test)]
    pub(super) silenced: std::sync::atomic::AtomicUsize,
    /// A test holds back the renewal, so that only a request can publish.
    #[cfg(test)]
    renewal: tokio::sync::Mutex<()>,
    /// A test lets every read of a member list fail, lets a renewal give up
    /// sooner, and counts the attempts after that.
    #[cfg(test)]
    unread: std::sync::atomic::AtomicBool,
    /// Or lets an activation fail after it withdrew people.
    #[cfg(test)]
    unwatched: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    limit: Mutex<Option<std::time::Duration>>,
    #[cfg(test)]
    owed: std::sync::atomic::AtomicUsize,
    pub(super) turns: switch_turn::Turns,
    /// A switch took its Session's turn.
    pub(super) switched: tokio::sync::Notify,
    pub(super) ahead: switch_turn::Ahead,
}

/// The named fault point between a command's lookup and its turn.
#[cfg(test)]
pub(in crate::session_runtime) const PUT_AWAY_AFTER_LOOKUP: &str = "session.command/put-away";

/// The named fault point after an end's private attempt is committed.
#[cfg(any(test, feature = "fault-injection"))]
pub const END_AFTER_ISSUE: &str = "session.end/after-issue";

#[cfg(feature = "fault-injection")]
struct SavedHold {
    operation: String,
    saved: tokio::sync::oneshot::Sender<()>,
    go: std::sync::mpsc::Receiver<()>,
}

/// What the Store loses if one change is saved but its roster never gets
/// there, or if nobody can say whether it was saved. The roster is computed
/// from the staged change before the commit, so no command needs a list of
/// the people it may silence.
pub(super) struct Loss {
    host: Arc<Host>,
    session: String,
    /// `None` proves nothing, so everybody in the Session loses.
    next: Option<connect_store::RuntimeRoster>,
}

impl Loss {
    /// Runs on the journal's own thread, after COMMIT and before the live
    /// Session hears of it. The database is free again at this point.
    #[cfg(feature = "fault-injection")]
    pub(super) fn hold_saved_for_test(&self, operation: &str) {
        let held = {
            let mut armed = self.host.saved_hold.lock().unwrap();
            armed.take_if(|hold| hold.operation == operation)
        };
        if let Some(hold) = held {
            let _ = hold.saved.send(());
            let _ = hold.go.recv();
        }
    }

    pub(super) fn new(
        host: &Arc<Host>,
        session: &str,
        next: Option<connect_store::RuntimeRoster>,
    ) -> Arc<Self> {
        Arc::new(Self {
            host: host.clone(),
            session: session.into(),
            next,
        })
    }

    /// Every command and movement in these tests compares what was foreseen
    /// before its commit with the roster it really published.
    #[cfg(test)]
    pub(super) fn assert_foreseen(&self, views: &projection::Views, dir: &Directory, k: i64) {
        type Row = (String, u64, String, String, Option<serde_json::Value>);
        let rows = |roster: &connect_store::RuntimeRoster| -> Vec<Row> {
            let row = |m: &connect_store::RuntimeRosterMember| {
                (
                    m.member.participant_id.clone(),
                    m.member.membership_epoch,
                    m.state.clone(),
                    m.role.clone(),
                    m.accepted.clone(),
                )
            };
            roster.members.iter().map(row).collect()
        };
        let Ok(actual) = views.snapshot(dir, k) else {
            return;
        };
        let Some(next) = &self.next else {
            // Only an opening has no earlier roster to start from.
            assert_eq!(actual.session.topology_revision, 0);
            return;
        };
        assert_eq!(rows(next), rows(&actual));
        assert_eq!(next.session.media, actual.session.media);
        assert_eq!(
            next.session.capabilities_offer,
            actual.session.capabilities_offer
        );
        assert_eq!(
            next.session.topology_revision,
            actual.session.topology_revision
        );
    }

    /// `projected` says that this owner's own views hold the change.
    pub(super) fn silence(&self, projected: bool) {
        #[cfg(test)]
        self.host.silenced.fetch_add(1, MemoryOrder::AcqRel);
        // Without a Store no media was ever granted from this roster.
        let Some(store) = self.host.store.as_ref().and_then(Weak::upgrade) else {
            return;
        };
        if let Err(error) = store.lose_runtime_roster(&self.session, self.next.clone(), projected) {
            tracing::error!(code = %error.code, "Lost Session roster could not end its audio");
        }
    }
}

#[cfg(test)]
impl Host {
    /// Every roster this host publishes is lost.
    pub(super) fn without_store() -> Self {
        Self {
            store: Some(Weak::new()),
            ..Self::default()
        }
    }
}

impl Host {
    /// A role receipt advances only the bindings captured before its append.
    pub(super) fn role_update(
        &self,
        slot: SlotRef,
        action: &Action,
    ) -> Option<impl FnOnce(u64) + Send + 'static + use<>> {
        let Action::Role {
            participant_id,
            role,
        } = action
        else {
            return None;
        };
        let owner = self.owner.upgrade()?;
        let registrations = owner.capture_role_bindings(slot, participant_id);
        let participant = participant_id.clone();
        let role = role.clone();
        let owner = Arc::downgrade(&owner);
        Some(move |revision| {
            if let Some(owner) = owner.upgrade() {
                owner.publish_role_bindings(slot, revision, &participant, &role, registrations);
            }
        })
    }

    pub(super) fn pending_registration(
        &self,
        sid: &str,
        record: &str,
        public: &str,
        generation: u64,
    ) -> Option<(connect_session_runtime::ConnectionId, u64)> {
        self.owner
            .upgrade()?
            .publications
            .pending_registration(sid, record, public, generation)
    }

    /// The published cut of this exact handoff record, if the owner holds one.
    pub(super) fn handoff_reservation(
        &self,
        record: &str,
        operation: &str,
    ) -> Option<connect_session_runtime::CutAttempt> {
        let owner = self.owner.upgrade()?;
        let held = owner.handoff_reservations.lock().ok()?;
        held.get(record)?.for_command(record, operation)
    }
}

pub(crate) fn refused(r: Refusal) -> Error {
    Error::new(r.code(), "Session membership command refused")
}

// Declare before the receipt guard so readers wake only after publication
// and release, even when the initiating client disappears.
pub(super) struct Published(Option<Arc<crate::canonical_subscriptions::JournalSignal>>);
impl Drop for Published {
    fn drop(&mut self) {
        if let Some(signal) = &self.0 {
            signal.notify_waiters();
        }
    }
}

impl Host {
    /// The installed server's stop signal. A standalone owner has none and
    /// is bounded by the request deadline alone.
    pub(super) fn stop(&self) -> Option<tokio_util::sync::CancellationToken> {
        self.server
            .get()
            .and_then(BackRef::upgrade)
            .map(|server| server.stop.clone())
    }

    pub(super) fn publication(&self) -> Published {
        Published(
            self.server
                .get()
                .and_then(BackRef::upgrade)
                .and_then(|server| server.journal_changes.get().cloned()),
        )
    }

    /// Reserve the selected v3 end, commit its private attempt, then fence
    /// and join. No physical effect is emitted on an uncommitted issue.
    pub(super) async fn join_end(
        &self,
        slot: SlotRef,
        stamp: &MembershipStamp,
        admission: &Admission,
        request: &Request,
        routed_shutdown: bool,
        clock: Instant,
        journal: &Durable,
        fact: &mut Fact,
        task: Option<&Fact>,
        departures: &[String],
        current: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Result<Cost, Refusal> {
        use rvoip_core::{adapter::EndReason, ids::SessionId as CoreId, SessionState};
        let runtime = self
            .server
            .get()
            .and_then(BackRef::upgrade)
            .ok_or(Refusal::Unavailable)?;
        let owner = self.owner.upgrade().ok_or(Refusal::Unavailable)?;
        let key = SessionKey {
            tenant: admission.directory.tenant.clone(),
            session: SessionId::new(&request.session_id).map_err(|_| Refusal::WrongScope)?,
        };
        if runtime.stop.is_cancelled() || owner.resolve(&key) != Ok(slot) {
            return Err(Refusal::Unavailable);
        }
        if admission.directory.withdrawing.load(MemoryOrder::Acquire) != 0
            || admission
                .directory
                .propagation_failed
                .load(MemoryOrder::Acquire)
        {
            return Err(Refusal::Forbidden);
        }
        admission.directory.live_actor(admission, request)?;
        if owner
            .read(slot, |s| s.staged_end_confirmed(stamp))
            .map_err(|_| Refusal::Unavailable)?
        {
            end_attempt::settle_bound(journal, fact, stamp, departures)?;
            return Ok(Cost::default());
        }
        let sid = CoreId::from_string(request.session_id.clone());
        let core = runtime.core.session(&sid);
        if let Some(room) = &core {
            let s = room.try_read().map_err(|_| Refusal::Unavailable)?;
            if s.id != sid
                || s.conversation_id.as_str() != request.conversation_id
                || !matches!(s.state, SessionState::Initiating | SessionState::Active)
            {
                return Err(Refusal::WrongScope);
            }
        }
        let caller = admission.caller()?;
        let turn = owner
            .turn(slot, |s| {
                // This physical use can outlive the admission guards. Check the
                // original in-memory pins inside the turn that issues the fence.
                // A retry joining a confirmed end never invokes the adapter.
                if tick(clock) >= stamp.deadline() || runtime.stop.is_cancelled() {
                    return (Err(Refusal::Unavailable), Vec::new());
                }
                if !current() {
                    return (Err(Refusal::Forbidden), Vec::new());
                }
                // Read the holders in the same turn that reserves the end:
                // from here no device can attach until the end settles.
                let reserved = if routed_shutdown {
                    s.reserve_staged_shutdown(
                        stamp,
                        &caller,
                        request.expected_revision,
                        &request.operation_id,
                    )
                } else {
                    s.reserve_staged_end(stamp, &caller, request.expected_revision)
                };
                (reserved.map(|turn| (turn, s.attachment_ids())), Vec::new())
            })
            .map_err(|_| Refusal::Unavailable)??;
        let (turn, attached) = turn;
        #[cfg(feature = "test-support")]
        if let Some(rows) = self.end_rows.get() {
            let _ = rows.send((request.session_id.clone(), turn.selected_row()));
        }
        // Record what physically holds this Session in the signed attempt, so
        // a restart settles it only by the rule of the row it settles.
        let release = {
            let mut legs = Vec::new();
            // Core's connections plus every attachment the runtime admitted
            // before the reserving turn, even one Core has not recorded yet.
            let mut holders: std::collections::BTreeSet<String> =
                attached.iter().map(|id| id.as_str().to_owned()).collect();
            if let Some(room) = &core {
                let s = room.try_read().map_err(|_| Refusal::Unavailable)?;
                holders.extend(s.connections.keys().map(|id| id.to_string()));
            }
            {
                for raw in &holders {
                    use rvoip_core::Transport;
                    let id = rvoip_core::ids::ConnectionId::from_string(raw.clone());
                    let owner = match runtime.core.connection_transport(&id) {
                        Ok(Transport::Sip) => "sip",
                        Ok(Transport::AmazonConnect) => "amazon_connect",
                        Ok(Transport::Vapi) => "vapi",
                        Ok(_) => continue,
                        // An unknown holder can never be proven absent.
                        Err(_) => "unknown",
                    };
                    legs.push(end_attempt::Leg {
                        owner: owner.into(),
                        id: raw.clone(),
                    });
                }
            }
            legs.sort_unstable_by(|a, b| (&a.owner, &a.id).cmp(&(&b.owner, &b.id)));
            if legs.is_empty() {
                end_attempt::Release::Core
            } else {
                end_attempt::Release::Legs(legs)
            }
        };
        let at_commit = current.clone();
        let issue_cost = end_attempt::issue_bound(
            journal,
            fact,
            stamp,
            clock,
            release,
            task,
            departures,
            move || at_commit(),
        )
        .await?;
        // Test fault: hold an issued end, neither fenced nor settled, until the
        // server stops, as a crash between the two appends would leave it.
        #[cfg(any(test, feature = "fault-injection"))]
        if connect_durable::fault::hit(END_AFTER_ISSUE, &request.operation_id) {
            runtime.stop.cancelled().await;
            return Err(Refusal::Unavailable);
        }
        // Keep the incarnation fenced even if withdrawal wins immediately
        // after COMMIT. A fresh authorization cannot issue this attempt again.
        let release = owner
            .turn(slot, |s| match s.fence_staged_end(stamp) {
                Ok(effects) => (Ok(owner.joins.fence(slot)), effects),
                Err(error) => (Err(error), Vec::new()),
            })
            .map_err(|_| Refusal::Unavailable)??;
        // The attempt is committed and the incarnation fenced: the fresh
        // precommit check in `issue` was this decision's one authorization
        // (OPS-006). Losing the caller's pin now must not strand an issued end
        // that was never dispatched, so only stop and the deadline remain.
        // Disclosure to the caller stays gated where it is published.
        if runtime.stop.is_cancelled() || tick(clock) >= stamp.deadline() {
            return Err(Refusal::Forbidden);
        }
        match (&core, runtime.core.session(&sid)) {
            (None, None) => {}
            (Some(prior), Some(now)) if Arc::ptr_eq(prior, &now) => {}
            _ => return Err(Refusal::WrongScope),
        }
        let end = async {
            if core.is_some() {
                runtime
                    .core
                    .end_session(sid.clone(), EndReason::Normal)
                    .await
                    .map_err(|_| Refusal::Unavailable)?;
            }
            Ok::<(), Refusal>(())
        };
        let (ended, released, initialized) = tokio::join!(
            biased;
            end,
            release.joined(),
            runtime.join_session_initializers(&request.conversation_id, &request.session_id),
        );
        ended?;
        released.map_err(|_| Refusal::Unavailable)?;
        initialized.map_err(|_| Refusal::Unavailable)?;
        // The effect has already completed. Contention and withdrawal must
        // not erase its witness or require a second call to end_session.
        let same = loop {
            match (&core, runtime.core.session(&sid)) {
                (None, None) => break true,
                (Some(first), Some(now)) if Arc::ptr_eq(first, &now) => {
                    let (observed, refused) =
                        rvoip_core::staged_streams::metadata_release::recording(|| {
                            now.try_read().ok().map(|s| {
                                s.id == sid
                                    && s.conversation_id.as_str() == request.conversation_id
                                    && s.state == SessionState::Ended
                                    && s.ended_at.is_some()
                            })
                        });
                    if let Some(same) = observed {
                        break same;
                    }
                    if refused.is_empty() {
                        return Err(Refusal::Unavailable);
                    }
                    refused.released().await;
                }
                _ => break false,
            }
        };
        let correlated = owner.resolve(&key) == Ok(slot);
        owner
            .turn(slot, |s| {
                (
                    s.confirm_staged_end(stamp, &turn, correlated, same),
                    Vec::new(),
                )
            })
            .map_err(|_| Refusal::Unavailable)??;
        end_attempt::settle_bound(journal, fact, stamp, departures)?;
        Ok(issue_cost)
    }

    pub(super) fn withdrawal_policy(
        &self,
        intent: &connect_session_runtime::membership::Intent,
    ) -> Result<Option<connect_protocol::record_retention::Policy>, Refusal> {
        if !projection::is_terminal(intent) {
            return Ok(None);
        }
        // The standalone library writer has no installation policy.
        let Some(store) = &self.store else {
            return Ok(Some(Default::default()));
        };
        store
            .upgrade()
            .ok_or(Refusal::Unavailable)?
            .runtime_record_retention()
            .map(Some)
            .map_err(|_| Refusal::Unavailable)
    }

    pub(super) fn retire_if_complete(&self, slot: SlotRef) {
        if let Some(owner) = self.owner.upgrade() {
            // Re-enter the generation-checked turn after delivery publication.
            // Only a physically released slot with no roster hold can retire.
            if owner.read(slot, |s| s.can_release()).unwrap_or(false) {
                let _ = owner.turn(slot, |_| ((), Vec::new()));
            }
        }
    }

    /// A test lets the last holder go right after a command looked this slot up.
    #[cfg(test)]
    pub(super) fn put_away_for_test(&self, slot: SlotRef, operation: &str) {
        if connect_durable::fault::hit(PUT_AWAY_AFTER_LOOKUP, operation) {
            let owner = self.owner.upgrade().unwrap();
            owner.close(slot).unwrap();
        }
    }

    pub(super) fn close_history_ready(&self) -> bool {
        self.ready.get().is_some()
    }

    pub(crate) fn snapshot_ready(&self, cid: &str) -> bool {
        matches!(self.read_state(cid), ReadState::Ready)
    }

    /// Whether a read of this conversation may be taken now. It looks at the
    /// counts of the holders and takes neither the room cell nor the
    /// receipts turn, so it refuses no other read and no save.
    pub(crate) fn read_state(&self, cid: &str) -> ReadState {
        let Ok(rooms) = self.rooms.lock() else {
            return ReadState::Unready;
        };
        let Some(room) = rooms.get(cid).cloned() else {
            return ReadState::Ready;
        };
        drop(rooms);
        if room.tally().held() {
            return ReadState::Changing;
        }
        let Some(seen) = room.seen() else {
            return ReadState::Unready;
        };
        let dir = &seen.directory;
        let failed = dir.propagation_failed.load(MemoryOrder::Acquire);
        if failed || !seen.provision.current() {
            // A holder that came meanwhile may be replacing what was seen.
            // Before that, the watcher of a generation that a provisioning
            // change retired loads the next one and holds nothing here yet.
            // It takes the cell to install it, or to give up, so a caller
            // that waits for the cell's notice hears of either end.
            let renewing = !failed && seen.provision.watched();
            return if renewing || room.tally().held() {
                ReadState::Changing
            } else {
                ReadState::Unready
            };
        }
        if dir.withdrawing.load(MemoryOrder::Acquire) != 0
            || dir.receipts.tally().held()
            || room.tally().held()
        {
            return ReadState::Changing;
        }
        ReadState::Ready
    }

    /// Wait until something that `read_state` looks at has changed, for a
    /// caller that holds nothing. The notices are taken before the look, so
    /// a change during it is not missed, and the wait ends at once unless
    /// the look answers `Changing`. The answer is the state afterwards.
    pub(crate) async fn read_settles(&self, cid: &str) -> ReadState {
        let room = match self.rooms.lock() {
            Ok(rooms) => rooms.get(cid).cloned(),
            Err(_) => return ReadState::Unready,
        };
        let Some(room) = room else {
            return ReadState::Ready;
        };
        let seen = room.seen();
        let cell = room.tally().notice();
        tokio::pin!(cell);
        cell.as_mut().enable();
        let receipts = seen.map(|seen| seen.directory.receipts.tally().clone());
        let turn = receipts.as_ref().map(|tally| tally.notice());
        tokio::pin!(turn);
        if let Some(notice) = turn.as_mut().as_pin_mut() {
            notice.enable();
        }
        let state = self.read_state(cid);
        if !matches!(state, ReadState::Changing) {
            return state;
        }
        tokio::select! {
            _ = cell => {}
            _ = async {
                match turn.as_pin_mut() {
                    Some(notice) => notice.await,
                    None => std::future::pending().await,
                }
            } => {}
        }
        self.read_state(cid)
    }

    pub(super) fn installed(&self) -> bool {
        self.store.is_some()
    }

    pub(super) fn attached(&self) -> bool {
        self.store.as_ref().and_then(Weak::upgrade).is_some()
    }

    pub(crate) fn new(store: &Arc<Store>, owner: &Arc<SessionRuntime>) -> Self {
        Self {
            store: Some(Arc::downgrade(store)),
            owner: Arc::downgrade(owner).into(),
            ..Default::default()
        }
    }

    pub(super) fn publish(
        &self,
        views: &projection::Views,
        directory: &Directory,
        session_k: i64,
    ) -> Result<(), Refusal> {
        let Some(store) = &self.store else {
            return Ok(());
        };
        let store = store.upgrade().ok_or(Refusal::Unavailable)?;
        // The Store may show this Session under a newer directory already.
        // Never take that back.
        let ahead = self.ahead.of(directory, session_k)?;
        let (directory, mut roster) = match &ahead {
            Some(newer) => (newer.as_ref(), views.snapshot_ahead(newer, session_k)?),
            None => (directory, views.snapshot(directory, session_k)?),
        };
        if matches!(
            roster.session.state.as_str(),
            "active" | "ready" | "accepted"
        ) {
            roster.reconnect_deadline = self.owner.upgrade().and_then(|owner| {
                owner
                    .membership
                    .get()
                    .and_then(|writer| writer.delivery.deadline(&roster.session.id))
            });
        }
        if matches!(
            roster.session.state.as_str(),
            "ended" | "rejected" | "cancelled" | "failed"
        ) {
            if let Some(owner) = self.owner.upgrade() {
                if let Some(writer) = owner.membership.get() {
                    roster.record_connections =
                        writer.delivery.record_connections(&roster.session.id);
                    if roster.record_retention.is_none() {
                        roster.record_retention = writer.delivery.retention(&roster.session.id);
                    }
                }
            }
        }
        let provisioning = directory.provisioning.as_ref();
        store
            .publish_provisioned_roster(roster, provisioning.ok_or(Refusal::Unavailable)?)
            .map_err(|error| match error.code.as_str() {
                "capacity-exceeded" => Refusal::Capacity,
                _ => Refusal::Unavailable,
            })
    }

    pub(crate) fn dispatch(&self, slot: SlotRef, decision: Decision) {
        if let Some(owner) = self.owner.upgrade() {
            connect_session_runtime::route(&owner.lanes, slot, decision.effects);
            owner.deadlines.wake(slot.shard());
        }
    }

    /// Core scopes a Conversation by the same installation as its signed
    /// principals. The business tenant label belongs to API projections only.
    pub(crate) async fn projection_namespace(&self, cid: &str) -> ApiResult<TenantId> {
        let room = self.room(cid)?;
        let active = room.lock().await;
        active
            .as_ref()
            .filter(|a| a.provision.current())
            .map(|a| a.directory.tenant.clone())
            .ok_or_else(Error::forbidden)
    }

    pub(super) fn room(&self, conversation: &str) -> ApiResult<Room> {
        let mut rooms = self.rooms.lock().map_err(|_| Error::storage())?;
        Ok(rooms.entry(conversation.to_string()).or_default().clone())
    }
}

impl Directory {
    #[cfg(test)]
    pub(crate) fn test_provisioned(tenant: &TenantId, input: &Provisioning) -> ApiResult<Self> {
        Self::from_provisioning(tenant, input)
    }

    pub(super) fn from_provisioning(tenant: &TenantId, input: &Provisioning) -> ApiResult<Self> {
        let rows = input
            .members
            .iter()
            .filter(|m| m.member.active)
            .map(|m| {
                let current = &m.member;
                Member {
                    principal: m.principal_k,
                    identity: current.identity_id.clone(),
                    participant: current.participant_id.clone(),
                    kind: current.kind.clone(),
                    epoch: current.membership_epoch,
                    role: current.role.clone(),
                }
            })
            .collect();
        let mut directory = Directory::new(
            tenant.clone(),
            input.tenant_k,
            ConversationId::new(&input.conversation).map_err(|_| Error::storage())?,
            input.conversation_k,
            IdentityId::new(&input.owner_identity).map_err(|_| Error::storage())?,
            input.revision,
            rows,
        )
        .map_err(refused)?;
        directory.provisioning = Some(input.clone());
        for row in input.members.iter().filter(|r| r.member.active) {
            if let Some(name) = &row.display_name {
                directory
                    .display_names
                    .insert(row.member.participant_id.clone(), name.clone());
            }
        }
        for (sid, identities) in &input.history {
            let readers = identities
                .iter()
                .map(|id| directory.member(id).cloned().map_err(refused))
                .collect::<ApiResult<Vec<_>>>()?;
            directory.history.insert(sid.clone(), readers);
        }
        directory.tenant_label = input.tenant.clone();
        directory.closed = input.closed;
        directory
            .generation
            .store(input.generation, MemoryOrder::Release);
        Ok(directory)
    }
}

impl Writer {
    /// Derive an installation-local address for a new public Session. A
    /// collision is rejected in both directions before admitting an opening.
    pub(super) fn allocate(directory: &Directory, id: &SessionId) -> i64 {
        connect_durable::movement_ledger::session_address(
            directory.tenant_k,
            directory.conversation_k,
            id.as_str(),
        )
    }

    async fn reconcile(
        &self,
        old: &Arc<Directory>,
        next: &mut Directory,
        closed: bool,
    ) -> ApiResult<()> {
        old.generation.fetch_add(1, MemoryOrder::AcqRel);
        for (alias, prior) in &old.members {
            if *alias != prior.identity {
                continue;
            }
            if (!closed || old.closed)
                && next.members.get(alias).is_some_and(|n| {
                    n.identity == prior.identity
                        && n.principal == prior.principal
                        && n.epoch == prior.epoch
                        && n.participant == prior.participant
                })
            {
                continue;
            }
            let original = withdrawal::binding_loss(old, prior).map_err(refused)?;
            self.withdraw_before(
                old,
                next.provisioning.as_ref(),
                &original,
                &IdentityId::new(alias).map_err(|_| Error::storage())?,
                RevocationCause::IdentityRevoked,
                chrono::Utc::now().timestamp_millis(),
                |slot, d| self.host.dispatch(slot, d),
            )
            .await
            .map_err(refused)?;
        }
        let _receipts = old.receipts.write().await;
        if old.propagation_failed.load(MemoryOrder::Acquire)
            || old.withdrawing.load(MemoryOrder::Acquire) != 0
        {
            return Err(Error::storage());
        }
        // Keep the same owner allocation and all unaffected reverse grants.
        let mut owner = old.owner.lock().map_err(|_| Error::storage())?;
        for (alias, m) in &next.members {
            if alias != &m.identity || closed {
                continue;
            }
            let id = ParticipantId::new(&m.participant).map_err(|_| Error::storage())?;
            owner
                .restore_member(
                    id,
                    RuntimeMember {
                        identity: IdentityId::new(&m.identity).map_err(|_| Error::storage())?,
                        epoch: m.epoch,
                        role: Role::new(&m.role).map_err(|_| Error::storage())?,
                        active: true,
                    },
                )
                .map_err(refused)?;
        }
        if !closed {
            owner.members_changed(next.revision());
        }
        next.owner = old.owner.clone();
        next.receipts = old.receipts.clone();
        Ok(())
    }

    pub(crate) async fn activate(
        &self,
        runtime: &Arc<Server>,
        input: Provisioning,
    ) -> ApiResult<Arc<Directory>> {
        let cell = self.host.room(&input.conversation)?;
        let mut room = cell.lock().await;
        if !input.current() || runtime.stop.is_cancelled() {
            return Err(Error::forbidden());
        }
        if let Some(old) = room.as_ref() {
            if old.provision.generation == input.generation && old.provision.current() {
                return Ok(old.directory.clone());
            }
        }
        let mut directory = Directory::from_provisioning(&runtime.session_namespace, &input)?;
        if let Some(old) = room.as_ref() {
            self.reconcile(&old.directory, &mut directory, input.closed)
                .await?;
        }
        if !input.current() {
            return Err(Error::forbidden());
        }
        let directory = Arc::new(directory);
        self.host.ahead.caught_up(&directory)?;
        if room.is_some() {
            for (sid, k) in self.directory_sessions(&directory).map_err(refused)? {
                // Membership writes fence every indexed Session in this room.
                // A terminal slot can already have been released. Refresh its
                // retained metadata under the new directory, without allocating
                // a slot or restoring any former participant's authority.
                let key = SessionKey {
                    tenant: directory.tenant.clone(),
                    session: sid,
                };
                if self.never_saved(&key).map_err(refused)? {
                    continue;
                }
                match self.runtime.resolve(&key) {
                    Ok(_) => {}
                    Err(connect_session_runtime::RuntimeError::UnknownSession) => {
                        if !self
                            .views
                            .session(key.session.as_str())
                            .is_some_and(|view| {
                                view.conversation_id == directory.conversation.as_str()
                                    && crate::canonical_sessions::terminal(&view.state)
                            })
                        {
                            // No owner is left to publish this Session again.
                            runtime.media.store.refuse_awaited_rosters(
                                directory.conversation.as_str(),
                                Some(key.session.as_str()),
                            )?;
                            continue;
                        }
                    }
                    Err(_) => return Err(Error::storage()),
                }
                self.host
                    .publish(&self.views, &directory, k)
                    .map_err(refused)?;
            }
        }
        self.delivery.rebind(&directory).map_err(refused)?;
        // At once, for what a Session could not save under the former directory:
        // a later step can fail, and nobody would look again.
        self.delivery.signal_all(&directory);
        #[cfg(test)]
        if self.host.unwatched.load(MemoryOrder::Acquire) {
            return Err(Error::storage());
        }
        // An activation that failed before this leaves nobody watching.
        runtime.media.store.watch_runtime_rosters(&input)?;
        *room = Some(Activated {
            provision: input.clone(),
            directory: directory.clone(),
        });
        drop(room);
        drop(self.host.publication());
        Self::watch(runtime, input);
        Ok(directory)
    }

    fn watch(runtime: &Arc<Server>, input: Provisioning) {
        let weak = Arc::downgrade(runtime);
        let stop = runtime.stop.clone();
        tokio::spawn(async move {
            tokio::select! { _=stop.cancelled()=>return, _=input.invalidated()=>{} }
            let Some(server) = weak.upgrade() else { return };
            if let Err(error) = server.renew_membership(&input.conversation).await {
                tracing::warn!(target:"connect_service::membership",code=%error.code,"Session authority invalidated. Access remains fenced");
                if let Err(error) = server.abandon_membership(&input).await {
                    tracing::warn!(target:"connect_service::membership",code=%error.code,"Retired Session rosters keep their readers waiting");
                }
                server.owe_membership(&input).await;
            }
        });
    }

    pub(crate) fn admission(
        &self,
        directory: Arc<Directory>,
        proof: &RuntimeSessionAdmission,
        request: &Request,
        pending: Option<PendingInvitation>,
        timeout: u64,
    ) -> ApiResult<Admission> {
        let now = chrono::Utc::now().timestamp_millis();
        let left = proof.expires_at.saturating_mul(1000).saturating_sub(now);
        if left <= 0 || proof.closed || directory.closed {
            return Err(Error::forbidden());
        }
        let actor = actor(proof)?;
        let sid = SessionId::new(&request.session_id).map_err(|_| Error::forbidden())?;
        let known = self.lookup_address(&directory, &sid).map_err(refused)?;
        let prior = self
            .views
            .operation(actor.identity.as_str(), &request.operation_id);
        let initial = matches!(request.action, Action::Invite { .. })
            && match prior {
                Some(record) => projection::control(&record)?.session.topology_revision == 0,
                None => {
                    known.is_none()
                        || self
                            .runtime
                            .resolve(&SessionKey {
                                tenant: directory.tenant.clone(),
                                session: sid.clone(),
                            })
                            .ok()
                            .is_some_and(|slot| {
                                self.runtime
                                    .read_membership(slot, |m| {
                                        m.phase()
                                            == connect_session_runtime::membership::Phase::Reserved
                                    })
                                    .unwrap_or(false)
                            })
                }
            };
        if !initial && known.is_none() {
            return Err(Error::forbidden());
        }
        let session_k = known.unwrap_or_else(|| Self::allocate(&directory, &sid));
        let record_retention = if matches!(
            request.action,
            Action::Reject { .. }
                | Action::Cancel { .. }
                | Action::Leave { .. }
                | Action::End { .. }
        ) {
            Some(
                self.host
                    .store
                    .as_ref()
                    .and_then(Weak::upgrade)
                    .ok_or_else(Error::storage)?
                    .runtime_record_retention()?,
            )
        } else {
            None
        };
        Ok(Admission {
            codec: None,
            closing: None,
            record_retention,
            original_request: None,
            follows: None,
            silences: None,
            intervals: Some(proof.intervals()),
            gateway_digest: proof.gateway_digest(),
            actor,
            directory,
            session_k,
            occurred_ms: now,
            initial,
            pending,
            // Only the caller's authority expires with the credential. An
            // End still checks it at the private issue commit and disclosure,
            // but a released Session must have time to settle (OPS-006).
            deadline: tick(self.clock).saturating_add(
                if matches!(request.action, Action::End { .. }) {
                    timeout
                } else {
                    timeout.min(left as u64)
                },
            ),
        })
    }
}

pub(crate) fn actor(proof: &RuntimeSessionAdmission) -> ApiResult<Actor> {
    Ok(Actor {
        identity: IdentityId::new(&proof.actor.identity_id).map_err(|_| Error::forbidden())?,
        admin: proof.actor.permits("admin"),
        manage_sessions: proof.actor.permits("session.manage"),
        place: None,
    })
}

impl Host {
    /// Be a Session change of this conversation for a set time: hold its
    /// room cell as a command does, then let go.
    #[cfg(feature = "test-support")]
    pub(crate) async fn hold_change_for_test(&self, cid: &str, time: std::time::Duration) -> bool {
        let room = self
            .rooms
            .lock()
            .ok()
            .and_then(|rooms| rooms.get(cid).cloned());
        let Some(room) = room else {
            return false;
        };
        let _held = room.lock().await;
        tokio::time::sleep(time).await;
        true
    }
}
impl Server {
    /// See `Host::read_state`. Without a Session journal nothing changes.
    pub(crate) fn read_state(&self, cid: &str) -> ReadState {
        match self.membership_writer() {
            Ok(writer) => writer.host.read_state(cid),
            Err(_) => ReadState::Ready,
        }
    }
    /// Returns once no published cut of this conversation waits for its
    /// outcome, and at once when no Session owner runs here.
    pub(crate) async fn publications_settle(&self, cid: &str) {
        if let Some(owner) = self.session_owner.get() {
            owner.publications_settle(cid).await;
        }
    }
    /// See `Host::read_settles`.
    pub(crate) async fn read_settles(&self, cid: &str) -> ReadState {
        match self.membership_writer() {
            Ok(writer) => writer.host.read_settles(cid).await,
            Err(_) => ReadState::Unready,
        }
    }
    pub(crate) fn membership_writer(&self) -> ApiResult<&Writer> {
        self.session_owner
            .get()
            .and_then(|owner| owner.membership.get())
            .ok_or_else(Error::storage)
    }
    pub(crate) fn session_operation(
        &self,
        identity: &str,
        operation: &str,
    ) -> Option<OperationRecord> {
        self.membership_writer()
            .ok()?
            .views
            .operation(identity, operation)
    }

    pub(super) async fn provision(&self, conversation: &str) -> ApiResult<Provisioning> {
        let store = self.media.store.clone();
        let cid = conversation.to_owned();
        tokio::task::spawn_blocking(move || store.runtime_session_directory(&cid))
            .await
            .map_err(|_| Error::storage())?
    }

    async fn refresh_membership(self: &Arc<Self>, conversation: &str) -> ApiResult<Arc<Directory>> {
        let provision = self.provision(conversation).await?;
        self.membership_writer()?.activate(self, provision).await
    }

    /// Replace provisioning that a committed change retired. A further change
    /// can retire the replacement before it is installed. That change has no
    /// owner of its own yet, so this one follows it. Each pass needs another
    /// commit. A slow or failed read is not an answer yet: the people in the
    /// call wait for it instead of being hung up, up to one limit for all reads
    /// of this renewal. Installing what was read is outside that limit, because
    /// stopping halfway would leave some people withdrawn and nobody published.
    /// Every other failure is final.
    ///
    /// Some requests publish the next roster themselves meanwhile: a command on
    /// the call itself (invite, accept, leave, end, role), the status of one,
    /// closing the conversation and starting a private consultation. Others
    /// only wait for this renewal: mute, subscriptions, key presses, device
    /// moves and handoffs.
    async fn renew_membership(self: &Arc<Self>, conversation: &str) -> ApiResult<()> {
        #[cfg(test)]
        let _turn = self.membership_writer()?.host.renewal.lock().await;
        let until = tokio::time::Instant::now() + RENEWAL_LIMIT;
        #[cfg(test)]
        let until = match *self
            .membership_writer()?
            .host
            .limit
            .lock()
            .unwrap_or_else(|p| p.into_inner())
        {
            Some(limit) => tokio::time::Instant::now() + limit,
            None => until,
        };
        loop {
            let provision = answered(&self.media.store, &self.stop, until, || {
                self.provision_in_scope(conversation)
            })
            .await?;
            match self
                .membership_writer()?
                .activate(self, provision.clone())
                .await
            {
                Err(_) if !provision.current() && !self.stop.is_cancelled() => {}
                outcome => return outcome.map(|_| ()),
            }
        }
    }

    /// Readers of the retired rosters were told to wait for a publication that
    /// has just failed. Only the owner that nobody replaced may refuse them: a
    /// newer activation watches the conversation and answers for itself.
    async fn abandon_membership(&self, last: &Provisioning) -> ApiResult<()> {
        let room = self.membership_writer()?.host.room(&last.conversation)?;
        let active = room.lock().await;
        if active
            .as_ref()
            .is_some_and(|a| a.provision.generation != last.generation)
        {
            return Ok(());
        }
        self.media.store.abandon_runtime_rosters(last)
    }

    /// The renewal gave up and its readers were refused. The Sessions still owe
    /// their records: who left, and the end of a call that everybody left.
    /// Nobody in such a call would ask again. The next commit does, whatever it
    /// is, or, when a lock was in the way, its release. There is no timer. An
    /// attempt that withdrew people and then failed is followed by one more at
    /// most, which finds nobody left to withdraw and so commits nothing.
    async fn owe_membership(self: &Arc<Self>, last: &Provisioning) {
        let mut commits = self.media.commits();
        let mut locks = crate::canonical_consultation::MovementWait::new(&self.media.store);
        loop {
            commits.arm();
            let armed = locks.arm();
            if self.stop.is_cancelled() {
                return;
            }
            // In this attempt's own release scope, so that what it lets go of
            // itself does not bring the next one.
            let error = match locks.turn(self.publish_owed(last)).await {
                Ok(()) => return,
                Err(error) => error,
            };
            // A lock that somebody holds is let go again. Whatever else refused
            // it can pass too, but only a commit brings that try: the locks that
            // another owed list lets go of must not, or the two would wake each
            // other without end.
            let held = armed.is_ok() && error.code == "authority-busy";
            tokio::select! { biased;
                _ = self.stop.cancelled() => return,
                _ = commits.committed() => {}
                _ = locks.changed(true), if held => {}
            }
        }
    }

    async fn publish_owed(self: &Arc<Self>, last: &Provisioning) -> ApiResult<()> {
        let cid = &last.conversation;
        let writer = self.membership_writer()?;
        let settled = writer
            .host
            .room(cid)?
            .lock()
            .await
            .as_ref()
            .is_none_or(|active| {
                // A newer activation watches the conversation itself.
                active.provision.generation != last.generation
                    // Only a restart can tell what was saved.
                    || active
                        .directory
                        .propagation_failed
                        .load(MemoryOrder::Acquire)
            });
        if settled {
            return Ok(());
        }
        #[cfg(test)]
        writer.host.owed.fetch_add(1, MemoryOrder::AcqRel);
        let provision = self.provision_in_scope(cid).await?;
        writer.activate(self, provision).await.map(drop)
    }

    async fn provision_in_scope(&self, conversation: &str) -> ApiResult<Provisioning> {
        #[cfg(test)]
        if self
            .membership_writer()?
            .host
            .unread
            .load(MemoryOrder::Acquire)
        {
            return Err(Error::storage());
        }
        let store = self.media.store.clone();
        let cid = conversation.to_owned();
        store_call(move || store.runtime_session_directory(&cid)).await
    }

    pub(crate) async fn activate_memberships(self: &Arc<Self>) -> ApiResult<()> {
        self.ensure_session_owner();
        let writer = self.membership_writer()?;
        writer
            .host
            .server
            .get_or_init(|| Arc::downgrade(self).into());
        writer
            .host
            .ready
            .get_or_try_init(|| async {
                // Only installations with explicit closes need the ordered
                // cross-subject cut. Keep it private until all typed replays
                // and all terminal deliveries agree.
                let mut close_history = if writer.catalog.has_closes {
                    let capacity = usize::try_from(self.media.store.limits().operation_receipts)
                        .map_err(|_| Error::storage())?;
                    let (candidate, ordered) = Catalog::load_registered(&writer.journal, capacity)
                        .await
                        .map_err(|_| Error::storage())?;
                    if candidate != *writer.catalog {
                        return Err(Error::storage());
                    }
                    Some(ordered)
                } else {
                    None
                };
                for (key, conversation, k) in writer.subjects() {
                    if key.tenant != self.session_namespace {
                        return Err(Error::storage());
                    }
                    let directory = self.refresh_membership(conversation.as_str()).await?;
                    if writer.runtime.resolve(&key).is_ok() {
                        continue;
                    }
                    let cell = writer.host.room(conversation.as_str())?;
                    let active = cell.lock().await;
                    let generation = active
                        .as_ref()
                        .filter(|v| Arc::ptr_eq(&v.directory, &directory))
                        .ok_or_else(Error::forbidden)?
                        .provision
                        .clone();
                    let slot = if let Some(history) = close_history.as_mut() {
                        history
                            .recover_session(writer, directory, key.session, k, move || {
                                generation.current()
                            })
                            .await
                    } else {
                        writer
                            .recover(directory, key.session, k, move || generation.current())
                            .await
                    }
                    .map_err(refused)?;
                    writer.host.retire_if_complete(slot);
                }
                writer.restore_lifecycle().await.map_err(refused)?;
                if let Some(ordered) = close_history {
                    let reserved = self
                        .media
                        .store
                        .limits()
                        .operation_receipts
                        .checked_sub(ordered.remaining() as u64)
                        .ok_or_else(Error::storage)?;
                    let recovered = ordered
                        .restore(
                            |_, directory| {
                                if directory.tenant != self.session_namespace {
                                    return Err(Refusal::WrongScope);
                                }
                                Ok(())
                            },
                            chrono::Utc::now().timestamp_millis(),
                        )
                        .await
                        .map_err(refused)?;
                    let mut records = HashMap::new();
                    for room in recovered {
                        let cid = room.directory.conversation.as_str().to_owned();
                        let active = self.refresh_membership(&cid).await?;
                        if active.tenant_k != room.directory.tenant_k
                            || active.conversation_k != room.directory.conversation_k
                            || active.owner_identity != room.directory.owner_identity
                            || active.tenant_label != room.directory.tenant_label
                            || active.revision() < room.directory.revision()
                            || active.closed
                            || records
                                .insert(cid, room.record().map_err(refused)?)
                                .is_some()
                        {
                            return Err(Error::storage());
                        }
                    }
                    *writer.host.closes.write().map_err(|_| Error::storage())? = records;
                    writer
                        .host
                        .close_receipts
                        .store(reserved, MemoryOrder::Release);
                }
                self.codec_book.finish_recovery(&self.durable).await?;
                self.install_routed_adapter()?;
                self.install_topology_adapter()?;
                Ok::<(), Error>(())
            })
            .await?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "host/tests.rs"]
mod tests;

#[cfg(feature = "test-support")]
impl crate::Service {
    /// One observer per installation. Capture actual successful reservations,
    /// before any journal or join result, without a process-global subscriber.
    pub fn session_end_rows_for_test(
        &self,
    ) -> Option<tokio::sync::mpsc::UnboundedReceiver<(String, &'static str)>> {
        let writer = self
            .canonical_runtime
            .get()?
            .session_owner
            .get()?
            .membership
            .get()?;
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        writer.host.end_rows.set(sender).ok()?;
        Some(receiver)
    }

    /// The next withdrawal of a person from a Session fails at its commit.
    #[cfg(feature = "fault-injection")]
    pub fn fail_next_withdrawal_for_test(&self) -> Option<()> {
        let writer = self
            .canonical_runtime
            .get()?
            .session_owner
            .get()?
            .membership
            .get()?;
        writer.journal.fault_fail_next_commit(|facts| {
            facts.iter().any(|fact| {
                serde_json::from_slice::<super::withdrawal::Withdrawal>(&fact.body).is_ok()
            })
        });
        Some(())
    }

    /// The change of a Session that this operation asks for fails at its commit.
    #[cfg(feature = "fault-injection")]
    pub fn fail_session_change_for_test(&self, operation: &str) -> Option<()> {
        let writer = self
            .canonical_runtime
            .get()?
            .session_owner
            .get()?
            .membership
            .get()?;
        let operation = operation.to_owned();
        writer.journal.fault_fail_next_commit(move |facts| {
            facts.iter().any(|fact| {
                serde_json::from_slice::<super::Body>(&fact.body)
                    .is_ok_and(|body| body.request.operation_id == operation)
            })
        });
        Some(())
    }

    /// Stop the journal's thread once, between the COMMIT of the Session
    /// change `operation` and its publication to the live Session. The first
    /// part resolves there. Sending on, or dropping, the second goes on.
    #[cfg(feature = "fault-injection")]
    pub fn hold_saved_change_for_test(
        &self,
        operation: &str,
    ) -> Option<(
        tokio::sync::oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    )> {
        let runtime = self.canonical_runtime.get()?;
        let writer = runtime.session_owner.get()?.membership.get()?;
        let (saved, reached) = tokio::sync::oneshot::channel();
        let (release, go) = std::sync::mpsc::channel();
        *writer.host.saved_hold.lock().ok()? = Some(SavedHold {
            operation: operation.into(),
            saved,
            go,
        });
        Some((reached, release))
    }
}
