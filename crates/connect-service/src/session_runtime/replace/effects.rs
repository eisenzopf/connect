//! Route media effects and serialize durable acknowledgments.
use super::*;

pub(super) enum Write {
    Media(SlotRef, MediaEffect),
    Telephone(Box<telephone::Request>),
}

impl<S: DurableSink, M: ReplaceMedia> ReplaceCarriers<S, M> {
    /// Keep what the media path returned for the owner to apply.
    pub(super) fn take_effects(
        &self,
        slot: SlotRef,
        original: Option<&OriginalId>,
        effects: Vec<MediaEffect>,
    ) {
        // Durable effects go to the durable lane; the rest is owner memory.
        let (durable, effects): (Vec<_>, Vec<_>) =
            effects.into_iter().partition(MediaEffect::is_durable);
        for effect in durable {
            self.enqueue(Write::Media(slot, effect));
        }
        if effects.is_empty() {
            return;
        }
        let mut live = self.lock();
        match original.and_then(|o| live.get_mut(o)) {
            Some(entry) if entry.closed => return,
            Some(entry) => {
                entry.revision += 1;
                let prepared = !entry.prepared
                    && effects
                        .iter()
                        .any(|e| matches!(e, MediaEffect::Prepared { .. }));
                entry.prepared |= prepared;
                entry.media_effects.extend(effects);
                if prepared && !entry.cancel_requested && entry.finished.is_none() {
                    let accepted = entry.accepted.clone();
                    drop(live);
                    if let Some(accepted) = accepted {
                        self.sink.announce_replacement(
                            &accepted,
                            connect_protocol::transitions::OperationState::Preparing,
                        );
                    }
                }
            }
            None => tracing::debug!(
                target: "connect_service::replace",
                count = effects.len(),
                "Media effects for no live replace dropped"
            ),
        }
    }

    /// Hand durable effects to the durable lane, in order. Always the lane,
    /// on the service runtime held since construction, whichever thread
    /// calls (a media or rvoip thread outside tokio included): there is no
    /// inline write.
    pub(super) fn enqueue(&self, job: Write) {
        let lane = self.lane.get_or_init(|| {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
            self.runtime.spawn(durable_lane(self.me.clone(), rx));
            tx
        });
        if let Err(refused) = lane.send(job) {
            // A failed send drops a private telephone acknowledgement,
            // which can never grant an INVITE or cut.
            if let Write::Media(slot, effect) = refused.0 {
                self.recorded(slot, &effect, false);
            }
        }
    }

    /// A durable effect's write ended. A dial or cut begin is reported to
    /// the media path, which sends the INVITE or the cut only when it was
    /// recorded (M2). A failed finish is already kept and retried with the
    /// same handle by [`Self::finish`].
    fn recorded(&self, slot: SlotRef, effect: &MediaEffect, recorded: bool) {
        if let Some((original, begun)) = connect_media::replace::Begun::of(effect) {
            if !recorded {
                tracing::warn!(target: "connect_service::replace",
                    "Begin record failed; the step is not sent");
            }
            self.deliver(
                slot,
                OwnerEvent::BeginRecorded {
                    original: original.to_owned(),
                    begun,
                    recorded,
                },
            );
        }
    }

    /// Record one durable media effect and wait for the writer: dial begin
    /// (with its Call-ID) and cut begin as the replace's external attempts,
    /// and its one finish. Blocking: call it only on the durable lane or a
    /// blocking thread, never on a media, notice or event call. Owner-only
    /// effects are refused.
    pub(crate) fn record_durable(&self, effect: &MediaEffect) -> Result<(), DurableError> {
        let (original, begun) = match effect {
            MediaEffect::DialBegun { .. } | MediaEffect::CutBegun { .. } => {
                connect_media::replace::Begun::of(effect).ok_or(DurableError::NotOpen)?
            }
            MediaEffect::Finished { original, outcome } => {
                let original = OriginalId::new(original).map_err(|_| DurableError::NotOpen)?;
                let finish = match outcome {
                    FinishOutcome::Committed { result_json } => Finish::Completed {
                        result_json: result_json.clone(),
                    },
                    // The problem code is what the record carries; the
                    // stage is diagnostic.
                    // An expired finish from the path follows its proven
                    // teardown (C4): nothing took effect.
                    FinishOutcome::Failed {
                        problem: connect_media::replace::FinishProblem::Expired,
                        ..
                    } => Finish::ExpiredAfterTeardown,
                    FinishOutcome::Failed { problem, .. } => Finish::Failed { problem: *problem },
                    FinishOutcome::Cancelled => Finish::Cancelled,
                    // Closed out as recovery does: retryable, never final.
                    FinishOutcome::Interrupted => Finish::Interrupted,
                    FinishOutcome::Unknown => Finish::Unknown,
                };
                return match self.finish(&original, finish) {
                    DurableOutcome::Committed => Ok(()),
                    DurableOutcome::Unknown => Err(DurableError::Unknown),
                    _ => Err(DurableError::Refused),
                };
            }
            _ => return Err(DurableError::Refused),
        };
        let original = OriginalId::new(original).map_err(|_| DurableError::NotOpen)?;
        let accepted = self
            .lock()
            .get(&original)
            .filter(|entry| entry.telephone.is_none())
            .and_then(|entry| entry.accepted.clone())
            .ok_or(DurableError::NotOpen)?;
        self.sink
            .begin_external(&accepted, &ExternalAttempt::telephone(&original, &begun))?;
        if matches!(begun, connect_media::replace::Begun::Cut { .. }) {
            self.sink.announce_replacement(
                &accepted,
                connect_protocol::transitions::OperationState::Committing,
            );
        }
        Ok(())
    }

    /// Effects the media path reported after its call returned.
    pub(crate) fn report(&self, slot: SlotRef, effects: Vec<MediaEffect>) {
        for effect in effects {
            let original = OriginalId::new(effect_original(&effect)).ok();
            self.take_effects(slot, original.as_ref(), vec![effect]);
        }
    }
}

/// The durable lane's worker: one write at a time on the blocking pool, in
/// the order the media path returned them. Ends with the carriers.
async fn durable_lane<S: DurableSink, M: ReplaceMedia>(
    me: Weak<ReplaceCarriers<S, M>>,
    mut rx: tokio::sync::mpsc::UnboundedReceiver<Write>,
) {
    while let Some(work) = rx.recv().await {
        let Some(carriers) = me.upgrade() else { return };
        let (slot, effect) = match work {
            Write::Media(slot, effect) => (slot, effect),
            Write::Telephone(job) => {
                let _ = tokio::task::spawn_blocking(move || carriers.record_telephone(*job)).await;
                continue;
            }
        };
        let job = effect.clone();
        let recorded = tokio::task::spawn_blocking(move || carriers.record_durable(&job).is_ok())
            .await
            .unwrap_or(false);
        let Some(carriers) = me.upgrade() else { return };
        carriers.recorded(slot, &effect, recorded);
    }
}

/// The replace a media effect belongs to.
pub(super) fn effect_original(effect: &MediaEffect) -> &str {
    use MediaEffect as M;
    match effect {
        M::PreparationSnapshotRegistered { lease }
        | M::SceneSnapshotRegistered { lease }
        | M::AllocationBegun { lease }
        | M::StartBegun { lease } => &lease.original,
        M::PreflightFailed { original, .. }
        | M::CandidateClaimed { original, .. }
        | M::CandidateRetirementBegun { original, .. }
        | M::CandidateRetirementUncertain { original, .. }
        | M::CandidateRetired { original, .. }
        | M::PreparationBegun { original, .. }
        | M::PreparationUncertain { original, .. }
        | M::PreparationAborted { original, .. }
        | M::Prepared { original, .. }
        | M::PreparationStopped { original, .. }
        | M::CandidateActivationBegun { original, .. }
        | M::MediaPhaseBegun { original, .. }
        | M::MediaPhaseRecorded { original, .. }
        | M::AllocationUncertain { original, .. }
        | M::Allocated { original, .. }
        | M::AllocationStopped { original, .. }
        | M::StartUncertain { original, .. }
        | M::Started { original, .. }
        | M::StartedCandidateStopped { original, .. }
        | M::UncertainStartStopped { original, .. }
        | M::CommitPrepared { original, .. }
        | M::Committed { original, .. }
        | M::CommitUncertain { original, .. }
        | M::CommitNotSubmitted { original, .. }
        | M::TelephonePhase { original, .. }
        | M::TelephoneResources { original, .. }
        | M::TelephoneAllocated { original, .. }
        | M::TelephoneSubmitted { original, .. }
        | M::TelephoneUncertain { original, .. }
        | M::TelephoneCommitUncertain { original, .. }
        | M::TelephoneAbandoned { original, .. }
        | M::TelephoneProgrammeStaged { original, .. }
        | M::TelephoneProgrammeCommitted { original, .. }
        | M::RoutePublicationPrepared { original, .. }
        | M::RoutePublicationCompleted { original, .. }
        | M::TelephoneConnectionCleanupSettled { original, .. }
        | M::SipEstablishedInstalled { original, .. }
        | M::PacketObserversRetained { original, .. }
        | M::Progress { original, .. }
        | M::DialBegun { original, .. }
        | M::Finished { original, .. } => original,
        M::CutBegun { attempt, .. } => attempt.original.as_str(),
    }
}
