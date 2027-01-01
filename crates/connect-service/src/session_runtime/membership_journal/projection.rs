//! Protocol projections of confirmed Session decisions. The roster owner
//! decides which transition can happen. This module retains the metadata
//! needed on the wire and the immutable response at the original revision.
//! It never loads a projection from a Store table.
use super::{Action, Actor, Admission, Catalog, Directory, Member, Refusal, Request};
use connect_protocol::{
    membership::MemberView,
    session_control::{ControlOutcome, SessionView},
    transitions::{OperationRecord, OperationState},
    Outcome,
};
use connect_session_runtime::membership::{
    EndKind, Ending, Fact as Change, Intent, MembershipOriginal, MembershipStamp, Phase,
};
use connect_store::{PeerSessionProjection, RuntimeRoster, RuntimeRosterMember};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, RwLock},
};

#[path = "projection/capacity.rs"]
mod capacity;
#[path = "projection/prepare.rs"]
mod prepare;
#[path = "projection/read.rs"]
mod read;
#[path = "projection/receipts.rs"]
mod receipts;
pub(crate) use receipts::{control, record_id};

type Key = (i64, i64); // installation tenant and numeric Session
type Room = (i64, i64); // installation tenant and numeric conversation

/// A parallel Session never becomes main merely because its sibling ends.
/// The next opening can replace a retired main. Remember the old selection
/// for its historical replies, even if subjects hydrate in a different order.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct Mains {
    current: HashMap<Room, (Key, bool)>,
    original: HashSet<Key>,
}

impl Mains {
    pub(super) fn observe(&mut self, key: Key, conversation: i64, opening: bool, terminal: bool) {
        let room = (key.0, conversation);
        if opening && self.current.get(&room).is_none_or(|(_, retired)| *retired) {
            self.current.insert(room, (key, false));
            self.original.insert(key);
        }
        if terminal {
            if let Some((main, retired)) = self.current.get_mut(&room) {
                if *main == key {
                    *retired = true;
                }
            }
        }
    }

    fn current(&self, key: Key, conversation: i64) -> bool {
        self.current
            .get(&(key.0, conversation))
            .is_some_and(|(main, _)| *main == key)
    }
}

/// Only the durable command's original actor can request the response.
/// Re-evaluate the authenticated conversation epoch on every protected read.
struct Receipt {
    original: Arc<MembershipOriginal>,
    // Reject and Cancel carry DecisionOutcome on the command channel.
    // Keep their original Session snapshot separately for the journal.
    decision_session: Option<Box<SessionView>>,
    key: Key,
    actor: String,
    participant: String,
    epoch: u64,
    source: Option<(String, Option<(String, u64)>)>,
    recipients: Vec<String>,
    manager: bool,
    seq: i64,
    record: OperationRecord,
    /// The revision it applied to, when that is one switch after the revision
    /// its caller named.
    followed: Option<u64>,
}

#[derive(Clone)]
struct Appearance {
    member: Member,
    state: &'static str,
    invitation: Option<Arc<connect_store::RuntimeInvitation>>,
    cancelled_pending: bool,
    role: String,
    accepted: Option<Value>,
}

#[derive(Clone)]
struct Live {
    // Only a committed local opening proves absence of a prior incarnation's
    // cuts. Scratch recovery and projected history never grant this witness.
    local_opening: Option<connect_session_runtime::SlotRef>,
    // A shared turn only for competing decisions on this exact Session.
    invitation_turn: std::sync::OnceLock<Arc<tokio::sync::Mutex<()>>>,

    codec_policy: Option<connect_store::RuntimeCodecPolicy>,
    retention: Option<connect_protocol::record_retention::Policy>,
    reason_code: Option<u64>,
    session: SessionView,
    initiator: String,
    counterpart: String,
    conversation_k: i64,
    participants: HashMap<String, Appearance>,
    seq: i64,
    /// The widest audience one of this Session's facts has had.
    width: u64,
}

#[derive(Default)]
struct State {
    sessions: HashMap<Key, Live>,
    // Media observations carry public Session IDs. An ambiguous name
    // cannot authorize an observation for either tenant.
    names: HashMap<String, Option<Key>>,
    receipts: HashMap<String, HashMap<String, Arc<Receipt>>>,
}

impl State {
    fn index(&mut self, id: &str, key: Key) {
        self.names
            .entry(id.into())
            .and_modify(|known| {
                if *known != Some(key) {
                    *known = None;
                }
            })
            .or_insert(Some(key));
    }

    fn receipt(&self, actor: &str, operation: &str) -> Option<&Arc<Receipt>> {
        self.receipts.get(actor)?.get(operation)
    }

    fn save(&mut self, receipt: Arc<Receipt>) {
        self.receipts
            .entry(receipt.actor.clone())
            .or_default()
            .insert(receipt.record.operation_id.clone(), receipt);
    }
}

/// One projection index per installation. Scratch recovery uses an isolated
/// index and the installation's ordered main selection for historical views.
#[derive(Default)]
pub(crate) struct Views {
    state: RwLock<State>,
    budget: Arc<capacity::Budget>,
    mains: Arc<RwLock<Mains>>,
    restoring: bool,
}

pub(crate) struct Proposal {
    codec: Option<connect_protocol::session_codecs::ReconciliationReference>,
    retention: Option<connect_protocol::record_retention::Policy>,
    key: Key,
    conversation_k: i64,
    tenant: String,
    issuer: Member,
    request: Request,
    asked_revision: Option<u64>,
    initial: bool,
    seq_base: Option<i64>,
    reservation: Option<capacity::Reservation>,
    recipients: Vec<String>,
    /// The issuer had no place in the call, so only a manager could do this.
    not_present: bool,
    session: SessionView,
    changes: Vec<Appearance>,
    source: Option<(String, Option<(String, u64)>)>,
    /// The Session's promise before this command, and what remains after.
    promised_before: connect_durable::SessionPromise,
    promised_facts: u64,
    width: u64,
    /// Its own write transaction already told the capacity ledger.
    charged: bool,
}

pub(super) fn is_terminal(intent: &Intent) -> bool {
    ending(&intent.fact).is_some()
}

fn ending(fact: &Change) -> Option<&Ending> {
    match fact {
        Change::InvitationRejected { ending, .. }
        | Change::ParticipantLeft { ending, .. }
        | Change::ParticipantRemoved { ending, .. } => ending.as_ref(),
        Change::Cancelled { ending, .. } | Change::SessionEnded { ending, .. } => Some(ending),
        _ => None,
    }
}

fn terminal(state: &str) -> bool {
    matches!(state, "ended" | "failed" | "cancelled" | "rejected")
}

fn finish(session: &mut SessionView, end: &Ending) {
    session.state = match end.kind {
        EndKind::Ended => "ended",
        EndKind::Cancelled => "cancelled",
        EndKind::Rejected => "rejected",
    }
    .into();
    session.ended_reason = Some(end.reason.to_string());
}

impl Views {
    // A new End that waited on the winning receipt has no reason to
    // reactivate its retired actor. Always defer exact originals to the
    // ordinary replay checks, including receipt ownership and epoch.
    pub(super) fn competing_end(
        &self,
        admission: &Admission,
        request: &Request,
    ) -> Result<Option<Refusal>, Refusal> {
        let state = self.state.read().map_err(|_| Refusal::Unavailable)?;
        let actor = &admission.actor;
        if state
            .receipt(actor.identity.as_str(), &request.operation_id)
            .is_some()
        {
            return Ok(None);
        }
        let key = (admission.directory.tenant_k, admission.session_k);
        let Some(live) = state.sessions.get(&key) else {
            return Ok(None);
        };
        if !terminal(&live.session.state) {
            return Ok(None);
        }
        Ok(Some(
            if live.initiator == actor.identity.as_str() || actor.admin || actor.manage_sessions {
                Refusal::Conflict
            } else {
                Refusal::Forbidden
            },
        ))
    }

    /// Who started this live Session.
    pub(super) fn initiator(&self, dir: &Directory, sid: &str) -> Option<String> {
        let state = self.state.read().ok()?;
        let key = (*state.names.get(sid)?)?;
        let live = state.sessions.get(&key)?;
        (key.0 == dir.tenant_k
            && live.conversation_k == dir.conversation_k
            && !terminal(&live.session.state))
        .then(|| live.initiator.clone())
    }

    pub(super) fn invitation_turn(
        &self,
        admission: &Admission,
        request: &Request,
    ) -> Result<Option<Arc<tokio::sync::Mutex<()>>>, Refusal> {
        // Only an opening invitation has no prior decision to join. A Role,
        // Leave or codec update must not consume an issued cut's revision.
        if admission.initial && matches!(request.action, Action::Invite { .. }) {
            return Ok(None);
        }
        if request.conversation_id != admission.directory.conversation.as_str() {
            return Err(Refusal::WrongScope);
        }
        self.session_turn(
            &admission.directory,
            admission.session_k,
            &request.session_id,
        )
    }

    pub(super) fn session_turn(
        &self,
        directory: &Directory,
        session_k: i64,
        sid: &str,
    ) -> Result<Option<Arc<tokio::sync::Mutex<()>>>, Refusal> {
        let key = (directory.tenant_k, session_k);
        let state = self.state.read().map_err(|_| Refusal::Unavailable)?;
        let Some(live) = state.sessions.get(&key) else {
            return Ok(None);
        };
        if live.session.id != sid
            || live.session.conversation_id != directory.conversation.as_str()
            || live.conversation_k != directory.conversation_k
        {
            return Err(Refusal::WrongScope);
        }
        Ok(Some(
            live.invitation_turn.get_or_init(Default::default).clone(),
        ))
    }

    pub(crate) fn seed(&self, catalog: &Catalog) {
        *self.mains.write().unwrap_or_else(|e| e.into_inner()) = catalog.mains.clone();
    }

    pub(crate) fn scratch(&self) -> Views {
        Self {
            state: RwLock::default(),
            budget: self.budget.clone(),
            mains: self.mains.clone(),
            restoring: true,
        }
    }

    /// Publish all reconstructed rows together. A refusal cannot expose
    /// a prefix, overwrite newer state, or alias another actor's original.
    pub(crate) fn install(&self, scratch: Views) -> Result<(), Refusal> {
        let staged = scratch
            .state
            .into_inner()
            .map_err(|_| Refusal::Unavailable)?;
        let mut state = self.state.write().map_err(|_| Refusal::Unavailable)?;
        // Only a Session that is open holds a place under the Session limit.
        let mut opened = 0;
        let mut ended = 0;
        let mut new_receipts = 0;
        let mut recovered = connect_durable::SessionCharge::default();
        let add = |total: &mut connect_durable::SessionPromise, live: &Live| {
            let promised = live.promised();
            total.rows = total.rows.saturating_add(promised.rows);
            total.receipts = total.receipts.saturating_add(promised.receipts);
        };
        for (key, live) in &staged.sessions {
            let open = !terminal(&live.session.state);
            match state.sessions.get(key) {
                Some(old) => {
                    add(&mut recovered.before, old);
                    if !terminal(&old.session.state) && !open {
                        ended += 1;
                    }
                }
                None => opened += u64::from(open),
            }
            add(&mut recovered.after, live);
            if state.sessions.get(key).is_some_and(|old| {
                old.session.id != live.session.id
                    || old.conversation_k != live.conversation_k
                    || old.seq > live.seq
                    || old.session.topology_revision > live.session.topology_revision
            }) {
                return Err(Refusal::Conflict);
            }
        }
        for receipt in staged.receipts.values().flat_map(|r| r.values()) {
            if state
                .receipt(&receipt.actor, &receipt.record.operation_id)
                .is_none()
            {
                new_receipts += 1;
            }
            if state
                .receipt(&receipt.actor, &receipt.record.operation_id)
                .is_some_and(|old| old.seq != receipt.seq || old.key != receipt.key)
            {
                return Err(Refusal::Conflict);
            }
        }
        self.restored(opened, ended, new_receipts)?;
        recovered.receipts = new_receipts;
        self.budget.adjust(&recovered);
        for (key, mut live) in staged.sessions {
            if let Some(previous) = state.sessions.get_mut(&key) {
                live.invitation_turn = std::mem::take(&mut previous.invitation_turn);
            }
            state.index(&live.session.id, key);
            state.sessions.insert(key, live);
        }
        for receipt in staged.receipts.into_values().flat_map(HashMap::into_values) {
            state.save(receipt);
        }
        #[cfg(any(test, feature = "test-support"))]
        self.recount(&state);
        Ok(())
    }

    /// Successful journal completion is the sole publication point. Update
    /// only the appearances affected by this command. Historical replies
    /// retain their own Session metadata when the next command publishes.
    pub(crate) fn commit(
        &self,
        proposal: Proposal,
        seq: i64,
        stamp: &MembershipStamp,
    ) -> Result<(), Refusal> {
        let mut state = self.state.write().map_err(|_| Refusal::Unavailable)?;
        self.commit_locked(&mut state, proposal, seq, stamp)
    }

    pub(super) fn commit_live(
        &self,
        proposal: Proposal,
        seq: i64,
        stamp: &MembershipStamp,
        slot: connect_session_runtime::SlotRef,
    ) -> Result<(), Refusal> {
        if !proposal.initial || self.restoring {
            return self.commit(proposal, seq, stamp);
        }
        let key = proposal.key;
        let mut state = self.state.write().map_err(|_| Refusal::Unavailable)?;
        let fresh = !state.sessions.contains_key(&key);
        self.commit_locked(&mut state, proposal, seq, stamp)?;
        if fresh {
            state
                .sessions
                .get_mut(&key)
                .ok_or(Refusal::Unavailable)?
                .local_opening = Some(slot);
        }
        Ok(())
    }

    pub(crate) fn local_opening(
        &self,
        conversation: i64,
        cid: &str,
        sid: &str,
    ) -> Option<connect_session_runtime::SlotRef> {
        let state = self.state.read().ok()?;
        let key = (*state.names.get(sid)?)?;
        let live = state.sessions.get(&key)?;
        if live.conversation_k != conversation
            || live.session.conversation_id != cid
            || live.session.id != sid
            || terminal(&live.session.state)
        {
            return None;
        }
        live.local_opening
    }

    /// One projection writer holds the Session across both confirmed rows.
    pub(super) fn commit_consultation(
        &self,
        invite: Proposal,
        mut accept: Proposal,
        seq: i64,
        first: &MembershipStamp,
        second: &MembershipStamp,
    ) -> Result<(), Refusal> {
        let mut state = self.state.write().map_err(|_| Refusal::Unavailable)?;
        let next = seq.checked_add(1).ok_or(Refusal::Capacity)?;
        if invite.key != accept.key
            || invite.seq_base != accept.seq_base
            || second.confirmed_consultation_accept().is_none()
        {
            return Err(Refusal::Conflict);
        }
        self.commit_locked(&mut state, invite, seq, first)?;
        accept.seq_base = Some(seq);
        self.commit_locked(&mut state, accept, next, second)
    }

    /// A routed incoming call: the opening invitation and its one answer
    /// were saved together, so readers see both or neither.
    pub(super) fn commit_opening(
        &self,
        invite: Proposal,
        mut accept: Proposal,
        seq: i64,
        first: &MembershipStamp,
        second: &MembershipStamp,
        slot: connect_session_runtime::SlotRef,
    ) -> Result<(), Refusal> {
        let mut state = self.state.write().map_err(|_| Refusal::Unavailable)?;
        let next = seq.checked_add(1).ok_or(Refusal::Capacity)?;
        let key = invite.key;
        if !invite.initial
            || accept.initial
            || key != accept.key
            || invite.seq_base.is_some()
            || accept.seq_base != Some(0)
            || state.sessions.contains_key(&key)
            || second.confirmed_consultation_accept().is_none()
        {
            return Err(Refusal::Conflict);
        }
        self.commit_locked(&mut state, invite, seq, first)?;
        if !self.restoring {
            state
                .sessions
                .get_mut(&key)
                .ok_or(Refusal::Unavailable)?
                .local_opening = Some(slot);
        }
        accept.seq_base = Some(seq);
        self.commit_locked(&mut state, accept, next, second)
    }

    fn commit_locked(
        &self,
        state: &mut State,
        mut proposal: Proposal,
        seq: i64,
        stamp: &MembershipStamp,
    ) -> Result<(), Refusal> {
        let original = stamp.confirmed_original().ok_or(Refusal::Unavailable)?;
        let key = proposal.key;
        // A recovered roster reports once, when it is installed.
        let settled = proposal.settled().filter(|_| !self.restoring);
        if seq <= 0
            || stamp.issuer().as_str() != proposal.issuer.identity
            || stamp.original().id.as_str() != proposal.request.operation_id
            || state.sessions.get(&key).map(|live| live.seq) != proposal.seq_base
            || state
                .receipt(&proposal.issuer.identity, &proposal.request.operation_id)
                .is_some()
        {
            return Err(Refusal::Conflict);
        }
        if let Some(current) = state.sessions.get(&key) {
            if current.session.topology_revision.checked_add(1)
                != Some(proposal.session.topology_revision)
                || terminal(&current.session.state)
            {
                return Err(Refusal::StaleRevision);
            }
            // An acknowledged media observation may have advanced the
            // Session while the command waited for the durable receipt.
            // Preserve its state and order the command after it.
            if current.session.revision >= proposal.session.revision {
                proposal.session.revision = current
                    .session
                    .revision
                    .checked_add(1)
                    .ok_or(Refusal::Capacity)?;
                proposal.session.updated_at =
                    proposal.session.updated_at.max(current.session.updated_at);
                if !terminal(&proposal.session.state) {
                    proposal.session.state = current.session.state.clone();
                }
            }
        }
        let mut mains = self.mains.write().map_err(|_| Refusal::Unavailable)?;
        if !self.restoring {
            mains.observe(
                key,
                proposal.conversation_k,
                proposal.initial,
                terminal(&proposal.session.state),
            );
        }
        proposal.session.is_main = mains.original.contains(&key);
        let receipt = Arc::new(proposal.receipt(seq, original)?);
        if proposal.initial {
            state.index(&proposal.session.id, key);
        }
        let live = state
            .sessions
            .entry(key)
            .or_insert_with(|| Live::opened(&proposal, seq));
        if matches!(proposal.request.action, Action::Renegotiate { .. }) {
            live.codec_policy = Some(connect_store::RuntimeCodecPolicy {
                request: proposal.request.clone(),
                issuer: proposal.issuer.identity.clone(),
                participant: proposal.issuer.participant.clone(),
                epoch: proposal.issuer.epoch,
                revision: proposal.session.topology_revision,
            });
        }
        live.seq = seq;
        live.width = proposal.width;
        live.session = proposal.session;
        for appearance in proposal.changes {
            live.participants
                .insert(appearance.member.participant.clone(), appearance);
        }
        if terminal(&live.session.state) {
            live.retention = proposal.retention;
            live.reason_code = Some(proposal.request.action.reason().0);
            live.retire();
            // Its earlier state was not terminal, or this commit was refused.
            self.ended();
        }
        state.save(receipt);
        if let Some(held) = proposal.reservation {
            held.retain();
        }
        #[cfg(any(test, feature = "test-support"))]
        self.recount(state);
        if let Some(charge) = settled {
            self.budget.adjust(&charge);
        }
        Ok(())
    }

    /// Somebody of this Session, for a record that the server makes on its own
    /// when everybody was removed from the conversation.
    pub(super) fn witness(&self, sid: &str) -> Result<i64, Refusal> {
        let state = self.state.read().map_err(|_| Refusal::Unavailable)?;
        let key = state.names.get(sid).copied().flatten();
        key.and_then(|key| state.sessions.get(&key))
            .and_then(|live| live.participants.values().map(|p| p.member.principal).min())
            .ok_or(Refusal::WrongScope)
    }

    pub(crate) fn withdraw(
        &self,
        directory: &Directory,
        session_k: i64,
        intent: &Intent,
        occurred_ms: i64,
        retention: Option<connect_protocol::record_retention::Policy>,
    ) -> Result<(), Refusal> {
        let Change::ParticipantRemoved {
            participant, epoch, ..
        } = &intent.fact
        else {
            return Err(Refusal::WrongState);
        };
        let key = (directory.tenant_k, session_k);
        let mut state = self.state.write().map_err(|_| Refusal::Unavailable)?;
        let live = state.sessions.get_mut(&key).ok_or(Refusal::Unavailable)?;
        live.check(directory, intent)?;
        let open = !terminal(&live.session.state);
        let before = live.promised();
        let member = live
            .participants
            .get_mut(participant.as_str())
            .ok_or(Refusal::UnknownParticipant)?;
        if member.member.epoch != *epoch {
            return Err(Refusal::StaleEpoch);
        }
        member.state = "removed";
        member.accepted = None;
        live.session.updated_at = occurred_ms / 1000;
        live.session.topology_revision = intent.revision;
        live.session.revision = live.session.revision.saturating_add(1);
        if let Some(end) = ending(&intent.fact) {
            live.retention = retention;
            finish(&mut live.session, end);
            live.retire();
            if open {
                self.ended();
            }
            if !self.restoring {
                self.mains
                    .write()
                    .map_err(|_| Refusal::Unavailable)?
                    .observe(key, directory.conversation_k, false, true);
            }
        }
        self.settle(before, live.promised());
        #[cfg(any(test, feature = "test-support"))]
        self.recount(&state);
        Ok(())
    }
}

impl Live {
    /// A Session as its opening invitation describes it, before any row.
    fn opened(proposal: &Proposal, seq: i64) -> Self {
        Live {
            local_opening: None,
            invitation_turn: Default::default(),
            codec_policy: None,
            retention: None,
            reason_code: None,
            session: proposal.session.clone(),
            conversation_k: proposal.conversation_k,
            initiator: proposal.issuer.identity.clone(),
            counterpart: proposal
                .changes
                .iter()
                .find(|m| m.state == "invited")
                .map_or_else(
                    || proposal.issuer.identity.clone(),
                    |m| m.member.identity.clone(),
                ),
            participants: HashMap::new(),
            seq,
            width: proposal.width,
        }
    }

    fn check(&self, dir: &Directory, intent: &Intent) -> Result<(), Refusal> {
        if self.conversation_k != dir.conversation_k
            || intent.conversation != dir.conversation
            || self.session.conversation_id != dir.conversation.as_str()
            || intent.session.as_ref().map(|id| id.as_str()) != Some(&self.session.id[..])
        {
            return Err(Refusal::WrongScope);
        }
        if intent.base_revision != self.session.topology_revision
            || intent.revision != intent.base_revision.saturating_add(1)
        {
            return Err(Refusal::StaleRevision);
        }
        Ok(())
    }

    fn retire(&mut self) {
        self.codec_policy = None;
        for entry in self.participants.values_mut() {
            entry.cancelled_pending = self.session.state == "cancelled" && entry.state == "invited";
            if entry.state != "removed" {
                entry.state = "left";
            }
            entry.accepted = None;
        }
    }
}

impl Views {
    pub(super) fn topology(
        &self,
        dir: &Directory,
        k: i64,
        effect: &connect_store::ConfirmedTopology,
        seq: i64,
        at: i64,
    ) -> Result<(), Refusal> {
        let mut state = self.state.write().map_err(|_| Refusal::Unavailable)?;
        let live = state
            .sessions
            .get_mut(&(dir.tenant_k, k))
            .ok_or(Refusal::WrongScope)?;
        if live.seq >= seq {
            return Err(Refusal::Conflict);
        }
        let before = live.promised();
        live.moved(effect, at)?;
        live.seq = seq;
        self.settle(before, live.promised());
        Ok(())
    }
}

impl Live {
    fn moved(&mut self, effect: &connect_store::ConfirmedTopology, at: i64) -> Result<(), Refusal> {
        let live = self;
        if live.session.id != effect.session
            || live.session.conversation_id != effect.conversation
            || live.session.topology_revision != effect.base
            || terminal(&live.session.state)
        {
            return Err(Refusal::Conflict);
        }
        if let Some(h) = &effect.handoff {
            for (id, epoch) in [(&h.incoming, h.epoch), (&h.outgoing, h.prior_epoch)] {
                if live
                    .participants
                    .get(id)
                    .is_none_or(|m| m.state != "present" || m.member.epoch != epoch)
                {
                    return Err(Refusal::StaleEpoch);
                }
            }
            live.participants
                .get_mut(&h.incoming)
                .ok_or(Refusal::Forbidden)?
                .role = h.role.clone();
            let old = live
                .participants
                .get_mut(&h.outgoing)
                .ok_or(Refusal::Forbidden)?;
            old.role = "observer".into();
            if h.leave {
                old.state = "left";
                old.accepted = None;
            }
        }
        live.session.topology_revision = effect.base.checked_add(1).ok_or(Refusal::Conflict)?;
        live.session.revision = live
            .session
            .revision
            .checked_add(1)
            .ok_or(Refusal::Conflict)?;
        live.session.updated_at = at.div_euclid(1000);
        Ok(())
    }
}
