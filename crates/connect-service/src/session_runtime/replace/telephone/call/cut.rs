//! A worker receives only the owner's immutable token. Even an exact
//! token cannot publish without the writer's positive acknowledgement.
use super::super::handoff::Issued;
use super::*;
use crate::canonical_media::owner_telephone::{preparation::Ready, Outcome};
use connect_media::replace::Begun;

pub(crate) struct RecordedCut<'a> {
    plan: &'a Arc<TelephoneMove>,
    stamp: &'a Registration,
    begun: &'a Begun,
}
impl RecordedCut<'_> {
    pub(crate) fn attempt(
        &self,
        plan: &Arc<TelephoneMove>,
        generation: u64,
        record: &str,
        token: &CutAttempt,
    ) -> Option<ExternalAttempt> {
        if !Arc::ptr_eq(plan, self.plan)
            || plan.pair.slot != self.stamp.slot
            || self.stamp.generation != generation
            || self.stamp.accepted.record_id != record
            || self.stamp.original != token.original
            || self.stamp.candidate.as_str() != plan.pair.candidate.as_str()
            || !matches!(self.begun,Begun::Cut{attempt,..} if attempt==token)
        {
            return None;
        }
        Some(ExternalAttempt::telephone(&self.stamp.original, self.begun))
    }
}
impl Call {
    pub(super) async fn publish(&mut self, ready: &Ready) -> Result<(Issued, Outcome)> {
        let root = &self.destination.pair;
        let observed = self
            .owner
            .telephone_ready(&self.stamp)
            .ok_or_else(Error::forbidden)?;
        let dialog = self.dialog.as_ref().ok_or_else(Error::forbidden)?;
        let handle = root.prepared.get().ok_or_else(Error::forbidden)?;
        let cancel = handle.cancellation();
        let mut issued = tokio::select! {
            biased;
            _=self.stop.cancelled()=>return Err(Error::forbidden()),
            _=cancel.cancelled()=>return Err(Error::forbidden()),
            _=dialog.invalidated()=>return Err(Error::forbidden()),
            _=dialog.context.route_retired(&root.candidate,handle.prepared_binding().generation())=>return Err(Error::forbidden()),
            _=tokio::time::sleep_until(root.deadline)=>return Err(Error::forbidden()),
            claim=observed=>claim.map_err(|_|Error::forbidden())?,
        };
        let (sid, base) = {
            let mut live = self.owner.carriers.lock();
            let entry = live
                .get_mut(&self.stamp.original)
                .filter(|entry| self.stamp.matches(entry))
                .ok_or_else(Error::forbidden)?;
            (
                entry.record.session.clone(),
                entry
                    .record
                    .expected_revision
                    .ok_or_else(Error::forbidden)?,
            )
        };
        let writer = self
            .owner
            .owner()
            .membership
            .get()
            .ok_or_else(Error::forbidden)?;
        // Reserve the revision before recording the cut. Any refusal, abandoned
        // worker or unproved outcome drops this local turn without a write.
        let turn = tokio::select! {
            biased;
            _ = self.stop.cancelled() => return Err(Error::forbidden()),
            _ = cancel.cancelled() => return Err(Error::forbidden()),
            _ = dialog.invalidated() => return Err(Error::forbidden()),
            result = writer.replacement_turn(&sid, self.stamp.slot, base, root.deadline) =>
                result.map_err(|_| Error::forbidden())?,
        };
        let live = self.scene(Stage::Commit)?;
        self.leg
            .bind_cut(&live, &issued.plan.attempt)
            .map_err(|_| Error::forbidden())?;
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
        if !matches!(dispatch, Dispatch::Cut) {
            return Err(Error::forbidden());
        }
        self.current()?;
        let proof = RecordedCut {
            plan: &self.destination,
            stamp: &self.stamp,
            begun: &begun,
        };
        if !issued.mark_attempted(&self.stamp) {
            return Err(Error::forbidden());
        }
        let outcome = ready.commit(&issued.plan, proof, &mut self.leg).await;
        if matches!(&outcome, Err(_) | Ok(Outcome::Unpublished)) {
            issued.possible = false;
        }
        let outcome = outcome?;
        if matches!(&outcome, Outcome::Moved(_)) {
            // A revoked successor cannot undo this cut. Keep the exact turn
            // through its correlated success or witnessed Unknown, including
            // any delayed callback or retry of that same Finish.
            let mut live = self.owner.carriers.lock();
            let call = live
                .get_mut(&self.stamp.original)
                .filter(|entry| self.stamp.matches(entry))
                .and_then(|entry| entry.telephone.as_mut())
                .filter(|call| {
                    call.running.as_ref() == Some(&self.stamp)
                        && call.physical.is_none()
                        && call.turn.is_none()
                        && call.issued(&issued.plan.attempt)
                })
                .ok_or_else(Error::forbidden)?;
            call.turn = Some(turn);
        }
        Ok((issued, outcome))
    }
}
