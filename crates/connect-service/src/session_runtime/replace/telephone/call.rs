//! The original local call. Its leases and answer observations belong to
//! one accepted Session attachment until handoff or confirmed teardown.
mod cut;
mod preparation;
mod worker;
use super::super::*;
use super::{Physical, Registration};
use crate::canonical_media::owner_telephone::{dialog::Dialog, TelephoneMove};
use crate::session_runtime::replace_wiring::ServiceReplacer;
use connect_media::replace::{
    telephone::{Dispatch, Gate, Leg, Stage},
    Lease, LeaseKind,
};
use connect_protocol::{Error, Result};
pub(crate) use cut::RecordedCut;
use tokio_util::sync::CancellationToken;

/// Constructed only when C4 has consumed the exact positive journal reply.
/// A raw Call-ID cannot authorize the adapter to issue a request.
pub(crate) struct RecordedDial<'a> {
    plan: &'a Arc<TelephoneMove>,
    stamp: &'a Registration,
    call_id: &'a str,
}

impl RecordedDial<'_> {
    pub(crate) fn matches(
        &self,
        plan: &Arc<TelephoneMove>,
        generation: u64,
        record: &str,
        call_id: &str,
    ) -> bool {
        Arc::ptr_eq(self.plan, plan)
            && self.stamp.slot == plan.pair.slot
            && self.stamp.original == plan.pair.original
            && self.stamp.generation == generation
            && self.stamp.accepted.record_id == record
            && self.stamp.candidate.as_str() == plan.pair.candidate.as_str()
            && self.call_id == call_id
    }
}

pub(crate) struct Call {
    owner: Arc<ServiceReplacer>,
    stamp: Registration,
    destination: Arc<TelephoneMove>,
    stop: CancellationToken,
    preparation: Lease,
    scene: Lease,
    leg: Leg,
    dialog: Option<Dialog>,
    ended: Option<bool>,
    joined: bool,
}

impl Call {
    pub(crate) fn register(
        owner: Arc<ServiceReplacer>,
        slot: SlotRef,
        original: &OriginalId,
        candidate: &ConnectionId,
        generation: u64,
    ) -> Option<Self> {
        let (destination, accepted) = {
            let live = owner.carriers.lock();
            let entry = live.get(original)?;
            let destination = entry.scope.telephone.clone()?;
            let pair = &destination.pair;
            if pair.slot != slot
                || &pair.original != original
                || pair.candidate.as_str() != candidate.as_str()
            {
                return None;
            }
            (destination, entry.accepted.clone()?)
        };
        let stamp = Registration {
            slot,
            original: original.clone(),
            accepted,
            candidate: candidate.clone(),
            generation,
        };
        let stop = owner.start_telephone(&stamp)?;
        let (preparation, scene) = {
            let mut leases = owner
                .carriers
                .leases
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            (
                leases.issue(LeaseKind::Preparation, original.as_str()),
                leases.issue(LeaseKind::SceneSnapshot, original.as_str()),
            )
        };
        Some(Self {
            owner,
            stamp,
            destination,
            stop,
            preparation,
            scene,
            leg: Leg::default(),
            dialog: None,
            ended: None,
            joined: false,
        })
    }

    fn current(&self) -> Result<ReplaceLive> {
        self.destination.current()?;
        let stamp = &self.stamp;
        let live = self.owner.carriers.snapshot(Some(&stamp.original));
        if self.stop.is_cancelled()
            || !live.current(&self.preparation)
            || !live.current(&self.scene)
            || live.route.as_ref() != Some(&self.destination.route)
            || live
                .origin
                .as_ref()
                .is_none_or(|o| o.record_id != stamp.accepted.record_id)
            || live.membership.as_ref().is_none_or(|m| {
                !m.present
                    || !m.current
                    || m.membership_epoch != self.destination.pair.source.origin.membership_epoch()
            })
        {
            return Err(Error::forbidden());
        }
        Ok(live)
    }

    fn begin(&mut self, live: &ReplaceLive, stage: Stage) -> Result<()> {
        let gate = Gate {
            lease: self.scene.clone(),
            expected_revision: live.revision,
            busy: false,
        };
        self.leg
            .begin(live, &gate, stage)
            .map_err(|_| Error::forbidden())?;
        Ok(())
    }

    /// The dormant reservation cannot originate traffic. The Call-ID and
    /// candidate must be proven before the client may see Preparing.
    pub(crate) async fn allocate(&mut self) -> Result<()> {
        let revision = self.destination.observe_participants(&self.stop).await?;
        let mut live = self.current()?;
        let control = self.destination.reserve(
            &mut live,
            &self.preparation,
            self.stamp.generation,
            self.stop.clone(),
            revision,
        )?;
        self.begin(&live, Stage::Allocation)?;
        let dialog = self.dialog.insert(control.allocate()?);
        self.leg
            .allocated(true, Some(&dialog.reference()?))
            .map_err(|_| Error::forbidden())?;
        let mut index = self.owner.carriers.lock();
        let entry = index
            .get_mut(&self.stamp.original)
            .ok_or_else(Error::forbidden)?;
        if self.stop.is_cancelled()
            || !self.stamp.matches(entry)
            || entry.cancel_requested
            || entry
                .scope
                .telephone
                .as_ref()
                .is_none_or(|leg| !Arc::ptr_eq(leg, &self.destination))
        {
            return Err(Error::forbidden());
        }
        entry.prepared = true;
        entry.revision += 1;
        drop(index);
        self.owner.carriers.sink.announce_replacement(
            &self.stamp.accepted,
            connect_protocol::transitions::OperationState::Preparing,
        );
        Ok(())
    }

    /// Await the exact journal completion even on cancellation. Neither
    /// success nor failure can initiate another attempt for this call.
    pub(crate) async fn submit(&mut self) -> Result<()> {
        let live = self.scene(Stage::Submission)?;
        let writes = self.leg.take_durable();
        let [write] = writes.as_slice() else {
            return Err(Error::forbidden());
        };
        let (begun, recorded) = self
            .owner
            .telephone_begin(&self.stamp, write)
            .await
            .ok_or_else(Error::forbidden)?;
        let (dispatch, _) = self
            .leg
            .recorded(&begun, recorded)
            .map_err(|_| Error::forbidden())?;
        let Dispatch::Invite { call_id } = dispatch else {
            return Err(Error::forbidden());
        };
        let dialog = self.dialog.as_ref().ok_or_else(Error::forbidden)?;
        let receipt = RecordedDial {
            plan: &self.destination,
            stamp: &self.stamp,
            call_id: &call_id,
        };
        let withdraw = async {
            tokio::select! {
                biased;
                _ = self.stop.cancelled() => {}
                _ = self.destination.pair.cancel.cancelled() => {}
                _ = dialog.invalidated() => {
                    let _ = self.owner.owner.turn(self.stamp.slot, |s| {
                        ((), s.revoke_preparation(&self.stamp.original))
                    });
                }
            }
        };
        let refs = match super::activation::submit(
            dialog.start(&live, &self.preparation, receipt),
            withdraw,
            dialog.teardown(),
        )
        .await
        {
            Ok(submitted) => submitted?,
            Err(gone) => {
                self.ended = Some(gone);
                return Err(Error::forbidden());
            }
        };
        self.current()?;
        self.leg.submitted(&refs).map_err(|_| Error::forbidden())?;
        Ok(())
    }

    /// The Session alone decides the terminal receipt. A physical cleanup
    /// failure can only downgrade that receipt to Unknown.
    pub(crate) async fn close(mut self) {
        let gone = match (self.ended, &self.dialog) {
            (Some(gone), _) => gone,
            (None, Some(dialog)) => dialog.teardown().await,
            (None, None) => {
                self.destination.pair.discard();
                !self.leg.invite_sent()
            }
        };
        // A 200 to CANCEL and local teardown can both succeed even if
        // the INVITE final was lost. Join the same dialog's wire evidence.
        let resolved = self.dialog.as_ref().is_none_or(Dialog::dial_resolved);
        self.joined = self.owner.carriers.telephone_done(
            &self.stamp,
            if gone && resolved {
                Physical::Gone
            } else {
                Physical::Uncertain
            },
        );
    }
}

impl Drop for Call {
    fn drop(&mut self) {
        {
            let mut leases = self
                .owner
                .carriers
                .leases
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            for lease in [&self.preparation, &self.scene] {
                if leases.current(lease) {
                    leases.revoke(lease.kind, &lease.original);
                }
            }
        }
        if self.joined {
            return;
        }
        if self
            .destination
            .pair
            .prepared
            .get()
            .is_some_and(|handle| handle.is_committed())
        {
            self.destination.retirement_failed();
            // A worker lost between physical publication and handoff
            // cannot certify installation, or leave its terminal ticket parked.
            self.owner
                .carriers
                .telephone_done(&self.stamp, Physical::Uncertain);
            return;
        }
        self.stop.cancel();
        // A worker that could not join cleanup has no proof that the
        // adapter retired. Never turn an interruption into cancellation.
        self.destination.pair.discard();
        let _ = self
            .owner
            .owner
            .prepare_refused(self.stamp.slot, &self.stamp.original);
        self.owner
            .carriers
            .telephone_done(&self.stamp, Physical::Uncertain);
    }
}
