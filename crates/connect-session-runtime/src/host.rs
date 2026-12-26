//! Effect routing for whoever embeds the runtime.
//!
//! A turn returns effects in decision order. The host hands them to three
//! carriers with one rule: media work goes first and never waits for a
//! durable write. A held or slow Store therefore delays only the durable
//! record and the receipt, never a fence, a drain or established media.
//! This follows the make-before-break practice of ICE restart, SIP re-INVITE
//! and `RTCRtpSender.replaceTrack`: the old path keeps flowing until the new
//! one is proven, and authority loss stops sending at once.
use crate::directory::{Runtime, RuntimeError, SlotRef};
use crate::ids::OriginalId;
use crate::session::{Effect, Session};

/// Who carries out an effect.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Lane {
    /// The rvoip adapter: prepare, discard, drain, retire and fence.
    Media,
    /// The owner itself: a move became runnable and needs a cut turn.
    Owner,
    /// The ordered durable writer.
    Store,
    /// Participant hints, after the decision is final.
    Notice,
    /// Already queued by the directory's deadline queue; nothing to carry.
    Timer,
}

impl Effect {
    pub fn lane(&self) -> Lane {
        match self {
            Effect::Prepare { .. }
            | Effect::Discard { .. }
            | Effect::ArmDrain { .. }
            | Effect::RetireReceiver { .. }
            | Effect::FenceSenders { .. }
            | Effect::FenceRoutes { .. }
            | Effect::Consultation { .. } => Lane::Media,
            Effect::Runnable { .. } => Lane::Owner,
            Effect::RecordIntent { .. }
            | Effect::ReleaseReservation { .. }
            | Effect::Settle { .. }
            | Effect::Reconcile { .. } => Lane::Store,
            Effect::Hint { .. } => Lane::Notice,
            Effect::Schedule { .. } => Lane::Timer,
        }
    }
}

/// The embedding service's carriers. Every method must return without
/// waiting for I/O: enqueue and return. The host calls them while no shard
/// lock is held.
pub trait Dispatch {
    fn media(&self, slot: SlotRef, effect: Effect);
    fn runnable(&self, slot: SlotRef, original: OriginalId);
    fn store(&self, slot: SlotRef, effect: Effect);
    fn notice(&self, slot: SlotRef, effect: Effect);
}

/// Route one turn's effects. Media effects keep their relative order and go
/// before any durable or notice effect; the other lanes keep theirs.
pub fn route<D: Dispatch + ?Sized>(dispatch: &D, slot: SlotRef, effects: Vec<Effect>) {
    let mut later = Vec::with_capacity(effects.len());
    for effect in effects {
        match effect.lane() {
            Lane::Media => dispatch.media(slot, effect),
            Lane::Timer => {}
            _ => later.push(effect),
        }
    }
    for effect in later {
        match effect {
            Effect::Runnable { original } => dispatch.runnable(slot, original),
            effect if effect.lane() == Lane::Store => dispatch.store(slot, effect),
            effect => dispatch.notice(slot, effect),
        }
    }
}

/// A runtime plus its carriers.
pub struct Host<D> {
    runtime: Runtime,
    dispatch: D,
}

impl<D: Dispatch> Host<D> {
    pub fn new(runtime: Runtime, dispatch: D) -> Self {
        Self { runtime, dispatch }
    }

    pub fn runtime(&self) -> &Runtime {
        &self.runtime
    }

    pub fn dispatch(&self) -> &D {
        &self.dispatch
    }

    /// Run one turn whose closure returns its effects with a value, then
    /// route the effects after the shard lock is released.
    pub fn turn<T>(
        &self,
        slot: SlotRef,
        now: u64,
        f: impl FnOnce(&mut Session) -> (T, Vec<Effect>),
    ) -> Result<T, RuntimeError> {
        let (value, effects) = self.runtime.turn(slot, now, f)?;
        route(&self.dispatch, slot, effects);
        Ok(value)
    }

    /// Fire due deadlines and route what they produce.
    pub fn tick(&self, now: u64) -> Result<usize, RuntimeError> {
        let fired = self.runtime.fire_due(now)?;
        let n = fired.len();
        for (slot, effects) in fired {
            route(&self.dispatch, slot, effects);
        }
        Ok(n)
    }

    /// Close a Session and route its fences and settlements.
    pub fn close(&self, slot: SlotRef) -> Result<(), RuntimeError> {
        let effects = self.runtime.close(slot)?;
        route(&self.dispatch, slot, effects);
        Ok(())
    }
}
