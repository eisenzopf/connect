//! Public observations are separate from private preparation, transport
//! grants and the Session's attachment generations. Readers use the exact
//! signed live source until terminal release, then the committed outcome.
mod history;
mod successor;
mod telephone;
use super::{ConnectionId, Session, SessionRuntime, SlotRef};
use crate::canonical_media::owner_telephone::line::Line;
use connect_protocol::{events::ConnectionState, Error, Result};
use connect_store::{NativeMediaOrigin, PeerConnectionProjection, RuntimePublication};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};

pub(crate) use history::install;
pub(crate) use successor::{retained_receipt, RetainedReceiver};

#[derive(Clone)]
enum Origin {
    Native(Weak<NativeMediaOrigin>, Option<Arc<RetainedReceiver>>),
    Retired,
    Telephone(Weak<Line>),
}
impl Origin {
    fn refresh(&self, target: &mut ConnectionState) -> bool {
        match self {
            Self::Retired => false,
            Self::Native(origin, _) => {
                let Some(revision) = origin.upgrade().and_then(|o| o.successor_stream_revision())
                else {
                    return false;
                };
                target.stream_revision = Some(revision);
                true
            }
            Self::Telephone(line) => line.upgrade().is_some_and(|l| l.published_present()),
        }
    }
}

#[derive(Clone)]
struct Observation {
    topology: u64,
    target: ConnectionState,
    runtime: ConnectionId,
    generation: u64,
    /// The device's stay in the call when it was published.
    stay: u64,
    identity: Arc<str>,
    origin: Origin,
    claimed_candidate: bool,
}

impl Observation {
    /// The same physical device of the same member still serves. A changed
    /// right to speak advances its generation, never its stay.
    fn attached(&self, s: &Session) -> bool {
        s.attachment(&self.runtime).is_some_and(|a| {
            a.stay == self.stay
                && a.membership_epoch == self.target.membership_epoch
                && a.participant.as_str() == self.target.participant_id
                && matches!(a.state, connect_session_runtime::AttachmentState::Active)
        })
    }
}

/// One committed, attached and still connected telephone.
pub(crate) struct PublishedTelephone {
    pub(crate) line: Arc<Line>,
    pub(crate) conversation: String,
    pub(crate) identity: Arc<str>,
    pub(crate) target: ConnectionState,
}

struct Series {
    slot: SlotRef,
    key: i64,
    conversation: String,
    cuts: Vec<Observation>,
    pending: HashMap<String, usize>,
    closed: bool,
}

#[derive(Default)]
struct Published {
    sessions: HashMap<String, Series>,
    slots: HashMap<SlotRef, String>,
}

/// The answer to a read that meets a cut whose outcome is not saved yet.
pub(crate) const UNCOMMITTED: &str = "Session publication has not committed";
/// The answer to a read whose two looks at the publications differ.
pub(crate) const CHANGED: &str = "Session publication changed";

/// The second field is raised each time a staged cut is settled, so that a
/// read which met it can wait for that instead of being refused.
#[derive(Default)]
pub(super) struct Publications(
    Mutex<Published>,
    tokio::sync::Notify,
    /// Test support: the next settlement of a cut waits here.
    #[cfg(feature = "test-support")]
    Mutex<Option<std::sync::mpsc::Receiver<()>>>,
);

impl Publications {
    /// Test support: the next move's outcome is saved, and its owner told,
    /// but its cut stays unsettled until the returned sender is used or
    /// dropped.
    #[cfg(feature = "test-support")]
    pub(crate) fn hold_next_settlement(&self) -> std::sync::mpsc::Sender<()> {
        let (release, held) = std::sync::mpsc::channel();
        *self.2.lock().unwrap_or_else(|p| p.into_inner()) = Some(held);
        release
    }
    #[cfg(feature = "test-support")]
    pub(crate) fn held_for_test(&self) {
        let held = self.2.lock().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(held) = held {
            let _ = held.recv();
        }
    }

    /// Whether a cut of this conversation still waits for its outcome.
    fn unsettled(&self, cid: &str) -> bool {
        let published = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let mut series = published.sessions.values();
        series.any(|series| series.conversation == cid && !series.pending.is_empty())
    }

    /// Returns once no cut of this conversation waits for its outcome: at
    /// once when none does. A settlement during the look is not missed.
    pub(super) async fn settles(&self, cid: &str) {
        loop {
            let settled = self.1.notified();
            tokio::pin!(settled);
            settled.as_mut().enable();
            if !self.unsettled(cid) {
                return;
            }
            settled.await;
        }
    }

    fn stage(
        &self,
        slot: SlotRef,
        key: i64,
        cid: &str,
        record: &str,
        observation: Observation,
    ) -> bool {
        let sid = &observation.target.session_id;
        let Ok(mut published) = self.0.lock() else {
            return false;
        };
        if published
            .slots
            .get(&slot)
            .is_some_and(|session| session != sid)
        {
            return false;
        }
        let series = published
            .sessions
            .entry(sid.clone())
            .or_insert_with(|| Series {
                slot,
                key,
                conversation: cid.into(),
                cuts: Vec::new(),
                pending: HashMap::new(),
                closed: false,
            });
        if series.closed
            || series.slot != slot
            || series.key != key
            || series.conversation != cid
            || series
                .cuts
                .last()
                .is_some_and(|last| last.topology >= observation.topology)
            || series.pending.contains_key(record)
        {
            return false;
        }
        series.pending.insert(record.into(), series.cuts.len());
        published.slots.entry(slot).or_insert_with(|| sid.clone());
        let Some(series) = published.sessions.get_mut(sid) else {
            return false;
        };
        series.cuts.push(observation);
        true
    }

    /// Releasing the owner must not open a gap between observing the cut
    /// and committing its outcome. A pending record keeps only its index.
    pub(super) fn close(&self, slot: SlotRef) {
        let mut published = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let Some(sid) = published.slots.remove(&slot) else {
            return;
        };
        let Some(series) = published.sessions.get_mut(&sid) else {
            return;
        };
        series.closed = true;
        for cut in &series.cuts {
            if let Origin::Telephone(line) = &cut.origin {
                if let Some(line) = line.upgrade() {
                    line.retire();
                }
            }
        }
        series.cuts.clear();
        if series.pending.is_empty() {
            published.sessions.remove(&sid);
        }
    }

    /// A telephone can only start receiving tones after its cut commits.
    /// Hand the exact line acknowledgement to settlement before waking it.
    pub(super) fn committed(
        &self,
        sid: &str,
        record: &str,
    ) -> Option<tokio_util::sync::CancellationToken> {
        let mut published = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let series = published.sessions.get_mut(sid)?;
        let index = series.pending.remove(record)?;
        let starting = match series.cuts.get_mut(index).map(|cut| &mut cut.origin) {
            Some(Origin::Native(_, retained)) => {
                *retained = None;
                None
            }
            Some(Origin::Telephone(line)) => line.upgrade().map(|line| line.tone_start()),
            _ => None,
        };
        if series.pending.is_empty() && series.closed {
            published.sessions.remove(sid);
        }
        drop(published);
        self.1.notify_waiters();
        starting
    }

    /// One device goes on with a new sign-in. Its row now follows the origin of
    /// that sign-in, so a list still shows a moved device as present.
    fn signed_in_anew(&self, old: &Arc<NativeMediaOrigin>, next: &Arc<NativeMediaOrigin>) {
        let mut published = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let Some(series) = published.sessions.get_mut(old.session_id()) else {
            return;
        };
        for cut in &mut series.cuts {
            if let Origin::Native(origin, _) = &mut cut.origin {
                if std::ptr::eq(origin.as_ptr(), Arc::as_ptr(old)) {
                    *origin = Arc::downgrade(next);
                }
            }
        }
    }

    /// The Ready attempt was rolled back under the installed port pin.
    /// Only the pending, identical physical generation may become history.
    pub(super) fn stopped_after_seal(
        &self,
        slot: SlotRef,
        sid: &str,
        record: &str,
        target: &ConnectionId,
        generation: u64,
    ) -> bool {
        let mut published = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let Some(series) = published.sessions.get_mut(sid) else {
            return false;
        };
        let Some(&index) = series.pending.get(record) else {
            return false;
        };
        let Some(cut) = series.cuts.get_mut(index) else {
            return false;
        };
        if series.slot != slot
            || &cut.runtime != target
            || cut.generation != generation
            || cut.target.state != "ready"
            || !matches!(cut.origin, Origin::Native(..))
        {
            return false;
        }
        cut.target.state = "stopped".into();
        cut.origin = Origin::Retired;
        true
    }

    /// A committed non-success cannot expose a speculative cut or keep
    /// readers waiting for it. Only the matching staging record is removed.
    /// A closed series has already dropped its observations and slot.
    pub(super) fn discard(&self, sid: &str, record: &str) {
        let mut published = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let Some(series) = published.sessions.get_mut(sid) else {
            return;
        };
        let Some(index) = series.pending.remove(record) else {
            return;
        };
        self.1.notify_waiters();
        if !series.closed {
            series.cuts.remove(index);
            for later in series.pending.values_mut() {
                if *later > index {
                    *later -= 1;
                }
            }
        }
        if series.cuts.is_empty() && series.pending.is_empty() {
            let slot = series.slot;
            if !series.closed {
                published.slots.remove(&slot);
            }
            published.sessions.remove(sid);
        }
    }

    /// The telephones that are on this call now. A cut still being committed,
    /// a closed Session and an attachment that has ended name nobody.
    fn telephones(&self, owner: &SessionRuntime, sid: &str) -> Result<Vec<PublishedTelephone>> {
        let (slot, cuts) = {
            let published = self.0.lock().map_err(|_| Error::storage())?;
            let Some(series) = published.sessions.get(sid).filter(|s| !s.closed) else {
                return Ok(Vec::new());
            };
            let cuts = series
                .cuts
                .iter()
                .enumerate()
                .filter(|(index, cut)| {
                    matches!(cut.origin, Origin::Telephone(_))
                        && !series.pending.values().any(|pending| pending == index)
                })
                .map(|(_, cut)| (series.conversation.clone(), cut.clone()))
                .collect::<Vec<_>>();
            (series.slot, cuts)
        };
        if cuts.is_empty() {
            return Ok(Vec::new());
        }
        let found = owner.read(slot, |s| {
            cuts.into_iter()
                .filter_map(|(conversation, cut)| {
                    let Origin::Telephone(line) = &cut.origin else {
                        return None;
                    };
                    let line = line.upgrade().filter(|line| line.published_present())?;
                    cut.attached(s).then(|| PublishedTelephone {
                        line,
                        conversation,
                        identity: cut.identity.clone(),
                        target: cut.target,
                    })
                })
                .collect()
        });
        match found {
            Ok(found) => Ok(found),
            Err(connect_session_runtime::RuntimeError::Stale) => Ok(Vec::new()),
            Err(_) => Err(Error::new("unavailable", "Session incarnation changed")),
        }
    }

    fn live(
        &self,
        owner: &SessionRuntime,
        key: i64,
        cid: &str,
        sid: &str,
    ) -> Result<Option<Vec<RuntimePublication>>> {
        let (slot, cuts) = {
            let published = self.0.lock().map_err(|_| Error::storage())?;
            let Some(series) = published.sessions.get(sid) else {
                // Only trust a missing first cut for the exact locally opened
                // incarnation. Never hold the publication lock across a read
                // of the membership view or the Session owner.
                drop(published);
                let Some(slot) = owner
                    .membership
                    .get()
                    .and_then(|writer| writer.views.local_opening(key, cid, sid))
                else {
                    return Ok(None);
                };
                if !owner
                    .read(slot, |s| {
                        s.has_membership_owner() && s.conversation() == Some(cid)
                    })
                    .unwrap_or(false)
                {
                    return Ok(None);
                }
                // A first cut can stage between the two observations. Let its
                // pending/committed state win over the earlier absence.
                let published = self.0.lock().map_err(|_| Error::storage())?;
                if published.sessions.contains_key(sid) {
                    return Err(Error::new("unavailable", CHANGED));
                }
                return Ok(Some(Vec::new()));
            };
            if series.key != key || series.conversation != cid {
                return Err(Error::forbidden());
            }
            if !series.pending.is_empty() || series.closed {
                return Err(Error::new("unavailable", UNCOMMITTED));
            }
            (series.slot, series.cuts.clone())
        };
        let observations = owner.read(slot, |s| {
            cuts.into_iter()
                .map(|mut cut| {
                    let current = cut.attached(s) && cut.origin.refresh(&mut cut.target);
                    RuntimePublication {
                        topology_revision: cut.topology,
                        target: cut.target,
                        current_identity: current.then(|| cut.identity.to_string()),
                        claimed_candidate: cut.claimed_candidate,
                    }
                })
                .collect()
        });
        match observations {
            Ok(observations) => Ok(Some(observations)),
            Err(connect_session_runtime::RuntimeError::Stale) => {
                // Only a proven lost incarnation can retire the physical
                // observations. A newly staged cut or pending finish still
                // fences the historical read, including across this race.
                self.close(slot);
                let published = self.0.lock().map_err(|_| Error::storage())?;
                if published.sessions.contains_key(sid) {
                    return Err(Error::new("unavailable", CHANGED));
                }
                Ok(None)
            }
            Err(_) => Err(Error::new("unavailable", "Session incarnation changed")),
        }
    }
}

impl SessionRuntime {
    /// See `Publications::hold_next_settlement`.
    #[cfg(feature = "test-support")]
    pub(crate) fn hold_next_move_settlement(&self) -> std::sync::mpsc::Sender<()> {
        self.publications.hold_next_settlement()
    }
    /// See `Publications::settles`.
    pub(crate) async fn publications_settle(&self, cid: &str) {
        self.publications.settles(cid).await
    }
    pub(crate) fn published_telephones(&self, sid: &str) -> Result<Vec<PublishedTelephone>> {
        self.publications.telephones(self, sid)
    }

    pub(crate) fn signed_in_anew(
        &self,
        old: &Arc<NativeMediaOrigin>,
        next: &Arc<NativeMediaOrigin>,
    ) {
        self.publications.signed_in_anew(old, next);
    }

    /// Record a historical admission and retirement without publishing a
    /// public owner, stream reader or successor activation capability.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn project_stopped_successor(
        &self,
        slot: SlotRef,
        s: &Session,
        runtime: &ConnectionId,
        old: &PeerConnectionProjection,
        moved: &PeerConnectionProjection,
        origin: &NativeMediaOrigin,
        stream_revision: u64,
    ) -> bool {
        let c = &moved.connection;
        let p = &old.connection;
        let v = &moved.session;
        let Some(a) = s.attachment(runtime) else {
            return false;
        };
        if !matches!(a.state, connect_session_runtime::AttachmentState::Retired)
            || a.participant.as_str() != c.participant_id
            || a.membership_epoch != c.membership_epoch
            || s.conversation() != Some(c.conversation_id.as_str())
            || s.topology_revision() != v.session.topology_revision
            || runtime.as_str() != moved.runtime_connection_id
            || origin.runtime_connection_id() != runtime.as_str()
            || origin.connection_id() != c.connection_id
            || origin.session_id() != c.session_id
            || origin.generation() != c.generation
            || !origin.runtime_successor_endpoint(
                &v.actor.identity_id,
                &c.endpoint_id,
                &moved.device_id,
            )
            || c.connection_id == p.connection_id
            || c.session_id != p.session_id
            || c.conversation_id != p.conversation_id
            || c.participant_id != p.participant_id
            || c.membership_epoch != p.membership_epoch
            || p.generation.checked_add(1) != Some(c.generation)
            || c.revision != 2
            || !(1..=9_007_199_254_740_991).contains(&stream_revision)
        {
            return false;
        }
        self.publications.stage(
            slot,
            v.conversation_k,
            &c.conversation_id,
            origin.offer_record_id(),
            Observation {
                topology: s.topology_revision(),
                target: ConnectionState {
                    connection_id: c.connection_id.clone(),
                    session_id: c.session_id.clone(),
                    participant_id: c.participant_id.clone(),
                    membership_epoch: c.membership_epoch,
                    endpoint_id: c.endpoint_id.clone(),
                    device_id: moved.device_id.clone(),
                    generation: c.generation,
                    revision: c.revision,
                    stream_revision: Some(stream_revision),
                    state: "stopped".into(),
                    replaces: Some(p.connection_id.clone()),
                },
                runtime: runtime.clone(),
                generation: a.generation,
                stay: a.stay,
                identity: v.actor.identity_id.as_str().into(),
                origin: Origin::Retired,
                claimed_candidate: origin.runtime_claimed_candidate(),
            },
        )
    }

    /// Called under the publishing shard after the observed activation has
    /// acquired this exact public ID and origin. No lookups leave memory.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn project_publication(
        &self,
        slot: SlotRef,
        s: &Session,
        old: &PeerConnectionProjection,
        ready: &PeerConnectionProjection,
        origin: Arc<NativeMediaOrigin>,
        stream_revision: u64,
        retained: Option<Arc<RetainedReceiver>>,
    ) -> bool {
        let c = &ready.connection;
        let p = &old.connection;
        let v = &ready.session;
        let Some(bound) = self.attached(&c.connection_id) else {
            return false;
        };
        let Some(a) = s.attachment(&bound.runtime) else {
            return false;
        };
        if bound.slot != slot
            || bound.conversation.as_ref() != c.conversation_id
            || bound.conversation_k != Some(v.conversation_k)
            || bound.identity.as_ref() != v.actor.identity_id
            || bound.membership_epoch != Some(c.membership_epoch)
            || bound.runtime.as_str() != ready.runtime_connection_id
            || !origin.runtime_successor_endpoint(
                &v.actor.identity_id,
                &c.endpoint_id,
                &ready.device_id,
            )
            || origin.runtime_successor_current() != Some(true)
            || origin.connection_id() != c.connection_id
            || origin.runtime_connection_id() != ready.runtime_connection_id
            || origin.session_id() != c.session_id
            || origin.conversation_id() != c.conversation_id
            || origin.participant_id() != c.participant_id
            || origin.membership_epoch() != c.membership_epoch
            || origin.generation() != c.generation
            || origin.offer_record_id().is_empty()
            || c.state != "ready"
            || c.revision != 2
            || c.connection_id == p.connection_id
            || c.session_id != p.session_id
            || c.conversation_id != p.conversation_id
            || c.participant_id != p.participant_id
            || c.membership_epoch != p.membership_epoch
            || p.generation.checked_add(1) != Some(c.generation)
            || a.participant.as_str() != c.participant_id
            || a.membership_epoch != c.membership_epoch
            || !matches!(a.state, connect_session_runtime::AttachmentState::Active)
            || s.conversation() != Some(c.conversation_id.as_str())
            || s.topology_revision() != v.session.topology_revision
            || !(1..=9_007_199_254_740_991).contains(&stream_revision)
        {
            return false;
        }
        let target = ConnectionState {
            connection_id: c.connection_id.clone(),
            session_id: c.session_id.clone(),
            participant_id: c.participant_id.clone(),
            membership_epoch: c.membership_epoch,
            endpoint_id: c.endpoint_id.clone(),
            device_id: ready.device_id.clone(),
            generation: c.generation,
            revision: c.revision,
            stream_revision: Some(stream_revision),
            state: c.state.clone(),
            replaces: Some(p.connection_id.clone()),
        };
        self.publications.stage(
            slot,
            v.conversation_k,
            &c.conversation_id,
            origin.offer_record_id(),
            Observation {
                topology: s.topology_revision(),
                target,
                runtime: bound.runtime,
                generation: a.generation,
                stay: a.stay,
                identity: bound.identity,
                origin: Origin::Native(Arc::downgrade(&origin), retained),
                claimed_candidate: origin.runtime_claimed_candidate(),
            },
        )
    }
}

#[cfg(test)]
mod tests;
