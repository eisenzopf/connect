//! The final synchronous Core invocation has no external awaits. Only an
//! explicit StillUnpublished can return the original linear token to us.
use super::{
    owner_continuation::Invocation, owner_cut::Prepared, owner_final_current::Current,
    owner_program::Pair, *,
};
use crate::session_runtime::durable_sink::ExternalAttempt;
use connect_protocol::{Error, Result};
use connect_session_runtime::{CutPlan, Edge};
use rvoip_core::{
    ids::ConversationId,
    orchestrator::participant_control::{
        FinalControlGrant, ManagedAttemptBinding, ManagedAudioDeviceReplacementPlan,
        ManagedCutAttempt, ManagedCutPostCompletion, ManagedCutPostFinishError,
        ManagedCutPostPublication, ManagedCutPublished, ParticipantControlError,
        ParticipantReplacementLease, ParticipantReplacementScope, PreparedManagedCut,
        ReplacementPhase,
    },
    staged_streams::{
        device_replacement::{AudioDeviceReplacementHandle, AudioDeviceReplacementOutcome},
        metadata_release,
    },
};
use std::sync::atomic::Ordering;

pub(crate) struct Publication {
    pub(super) pair: Pair,
    pub(super) observed: AudioDeviceReplacementOutcome,
    pub(super) handle: AudioDeviceReplacementHandle,
    pub(super) retained_before: Option<u64>,
    pub(super) sip_before: Option<u64>,
    pub(super) private_before: Option<std::collections::BTreeMap<ConnectionId, u64>>,
    /// Everybody else in the call, at the revision the plan was made for.
    pub(super) others_before: std::collections::BTreeMap<ConnectionId, u64>,
    /// The phone beside the move stands still until [`Self::phone_goes_on`].
    pub(super) phone_stands: Option<crate::initial_telephone::policy::SwitchBeside>,
}

impl Publication {
    /// The new line is installed, or is not going to be. What follows, such as
    /// saving the move, never holds the phone back.
    pub(crate) fn phone_goes_on(&mut self) {
        drop(self.phone_stands.take());
    }

    pub(super) fn others(
        plan: &ManagedAudioDeviceReplacementPlan,
        moved: &AudioDeviceReplacementOutcome,
        phone: Option<&ConnectionId>,
    ) -> std::collections::BTreeMap<ConnectionId, u64> {
        plan.media()
            .audience()
            .expected_receiver_revisions()
            .iter()
            .filter(|(id, _)| {
                ![&moved.replaced, &moved.admitted, &moved.retained].contains(id)
                    && Some(*id) != phone
            })
            .map(|(id, revision)| (id.clone(), *revision))
            .collect()
    }

    /// Whether Core moved this other person on by this one switch and nothing
    /// else. The rules on who may hear whom now name the new device, which
    /// counts as one step even for somebody whose own choice stays the same.
    pub(super) fn kept(&self, id: &ConnectionId) -> bool {
        let after = self.observed.media.receiver_revisions.get(id).copied();
        self.others_before.get(id).is_some_and(|before| {
            *before != 0 && (after == Some(*before) || after == before.checked_add(1))
        })
    }
}

pub(crate) enum Outcome {
    Unpublished,
    Uncertain,
    Moved(Box<Publication>),
}

// Only these pre-entry failures are safe to retry, and only following a
// recorded release. A consumed Core token has its own explicit outcome.
fn metadata_contended(error: &ParticipantControlError) -> bool {
    matches!(
        error,
        ParticipantControlError::Media(
            StreamControlError::MetadataBusy | StreamControlError::Backpressure
        )
    )
}

/// Say why one move was not applied. Names no person, account or number.
pub(super) fn cut_refused(stage: &'static str, error: &ParticipantControlError) {
    tracing::warn!(
        stage,
        reason = reason(error),
        ?error,
        "Replacement cut refused"
    );
}

pub(super) fn reason(error: &ParticipantControlError) -> &'static str {
    match error {
        ParticipantControlError::Authority => "authority",
        ParticipantControlError::Cancelled => "cancelled",
        ParticipantControlError::Deadline => "deadline",
        ParticipantControlError::Media(StreamControlError::Authority) => "media-authority",
        ParticipantControlError::Media(StreamControlError::NotReady) => "media-not-ready",
        ParticipantControlError::Media(StreamControlError::MetadataBusy) => "metadata-busy",
        ParticipantControlError::Media(StreamControlError::Backpressure) => "backpressure",
        ParticipantControlError::Media(_) => "media",
        ParticipantControlError::Core(_) => "core",
        ParticipantControlError::Transition(_) => "transition",
        ParticipantControlError::Unsupported => "unsupported",
    }
}

/// A wait with nothing recorded ends the move, so name what was busy.
fn waiting(stage: &'static str, busy: &StreamControlError, refused: &metadata_release::Refused) {
    tracing::debug!(
        stage,
        reason = %busy,
        recorded = refused.len(),
        "Replacement cut waits for a busy resource"
    );
}

fn resources(
    token: &PreparedManagedCut,
    held: &Invocation,
    issued: &CutPlan,
    successor: &Arc<Connection>,
) -> ControlResult<(FinalResourceBank, Pair)> {
    let requirements = token.try_final_replacement_packet_requirements()?;
    if let Some(sip) = &held.root.sip {
        // Match the exact controller before the cut. After publication the
        // physical leg may retire without erasing Core's original observation.
        let controller = sip.controller().ok_or(StreamControlError::Authority)?;
        let mut selected = requirements
            .controls
            .iter()
            .filter(|(id, _, _)| sip.names(id));
        if !selected
            .next()
            .is_some_and(|(_, c, _)| Arc::ptr_eq(c, &controller))
            || selected.next().is_some()
        {
            return Err(StreamControlError::Authority);
        }
    }
    let start = &held.started()?.start;
    // Core and the Session name the same people, or somebody changed since.
    if held.root.moves_others() {
        let (new, name) = (
            &held.root.candidate,
            |id: &connect_session_runtime::ConnectionId| ConnectionId::from_string(id.as_str()),
        );
        // Somebody may only see the device that moves, or only be seen on it.
        let sound = |edge: &&Edge| edge.track.as_str() == "audio";
        let heard = issued.add_receivers.iter().filter(sound);
        let heard = heard.map(|e| (new.clone(), name(&e.source)));
        let hearing = issued.switch_sources.iter().filter(sound);
        let hearing = hearing.map(|e| (name(&e.receiver), new.clone()));
        // The Session has no route of a called phone. The programme below asks
        // for both of its directions and for nothing else.
        let phone = held
            .root
            .sip
            .as_ref()
            .filter(|_| held.root.retained.is_phone());
        let selected = requirements
            .replacement_audio_edges
            .iter()
            .filter(|(to, from)| !phone.is_some_and(|sip| sip.names(to) || sip.names(from)))
            .cloned();
        if heard.chain(hearing).collect::<BTreeSet<_>>() != selected.collect() {
            tracing::warn!(stage = "carried-edges", "Replacement cut refused");
            return Err(StreamControlError::Authority);
        }
    }
    // The pictures are compared by themselves. Core may still name one that a
    // person lost their part in. It gets no route, so nothing flows for it.
    let mut edges = requirements.replacement_rtp_edges.clone();
    if held.root.moves_others() {
        let mut shown = held.root.issued_pictures(issued);
        let others = held.root.edges.others();
        let mut known = true;
        edges.retain(|edge| {
            if edge.source.binding.negotiated.requested.medium != Medium::Video {
                return true;
            }
            let pair = (&edge.target.connection, &edge.source.connection);
            if shown.remove(&(pair.0.clone(), pair.1.clone())) {
                return true;
            }
            known &= others.names_picture(pair.1, pair.0);
            false
        });
        if !known || !shown.is_empty() {
            tracing::warn!(stage = "carried-pictures", "Replacement cut refused");
            return Err(StreamControlError::Authority);
        }
    }
    let pair = Pair::stage(
        held,
        &issued.attempt,
        successor,
        &edges,
        &requirements.replacement_rtp_publishers,
    )?;
    let bank = FinalResourceBank::capture(requirements, |id| {
        if id == &held.root.candidate {
            return Ok(FinalResourceOwner::Canonical {
                activation: start
                    .activation
                    .get()
                    .cloned()
                    .ok_or(StreamControlError::NotReady)?,
                generation: start.pending.generation(),
            });
        }
        if let Some(line) = held
            .root
            .source
            .phone()
            .filter(|line| line.connection() == id)
        {
            return Ok(FinalResourceOwner::Sip {
                generation: line.generation,
            });
        }
        if let Some(sip) = held.root.phone(id) {
            return Ok(FinalResourceOwner::RetainedSip(sip.phone.clone()));
        }
        let entry = held.entry(id)?;
        Ok(FinalResourceOwner::Canonical {
            activation: entry.activation()?.ok_or(StreamControlError::NotReady)?,
            generation: entry.origin.generation(),
        })
    })?;
    Ok((bank, pair))
}

impl Prepared {
    /// Caller has recorded this exact external attempt once, outside Core.
    pub(super) async fn commit(
        self,
        issued: &CutPlan,
        successor: &Arc<Connection>,
        record: &str,
        attempt: &ExternalAttempt,
    ) -> Result<(Outcome, Option<ManagedCutPostCompletion>)> {
        let Prepared {
            runtime,
            held,
            cancel,
            plan,
            mut token,
            ..
        } = self;
        let root = &held.root;
        let until = root.deadline;
        let started = root.started.get().ok_or_else(Error::forbidden)?;
        let start = &started.start;
        let conversation =
            ConversationId::from_string(start.target.connection.conversation_id.clone());
        let session = SessionId::from_string(start.target.connection.session_id.clone());
        let binding = ManagedAttemptBinding {
            record,
            attempt_id: &attempt.id,
            effect_id: &attempt.idempotency_key,
        };
        // Tries that Core refused only because the new device's packet had
        // grown too old. Each waits for one further packet, and the move's own
        // deadline and its cancellation, awaited first below, end them all.
        let route = root.source.route_guard(record, attempt)?;
        let mut too_old_rounds = 0_u32;
        loop {
            let claim = tokio::select! {
                _ = root.cancel.cancelled() => Err("cancelled"),
                _ = cancel.cancelled() => Err("cancelled"),
                _ = tokio::time::sleep_until(until) => Err("deadline"),
                result = token.wait_for_current_warm_claim() => result.map_err(|_| "packet"),
            };
            if let Err(ended) = claim {
                if too_old_rounds > 0 {
                    tracing::warn!(
                        stage = "core",
                        rounds = too_old_rounds,
                        ended,
                        "Replacement cut ended while it waited for a packet that is not too old"
                    );
                }
                return Err(Error::forbidden());
            }
            #[cfg(feature = "test-support")]
            runtime.media.switch_faults.before_cut().await;
            root.check_cut(issued)?;
            // Held until this turn ends, so nobody can lose a right between
            // the proof and the switch.
            let proofs = root.prove_others(&runtime, successor, &cancel).await?;

            let (selected, refused) =
                metadata_release::recording(|| resources(&token, &held, issued, successor));
            let (bank, pair) = match selected {
                Ok(resources) => resources,
                Err(
                    error @ (StreamControlError::MetadataBusy | StreamControlError::Backpressure),
                ) => {
                    waiting("resources", &error, &refused);
                    drop(proofs);
                    #[cfg(feature = "test-support")]
                    runtime.media.switch_faults.found_busy().await;
                    root.wait_release(&cancel, refused).await?;
                    continue;
                }
                Err(error) => {
                    tracing::warn!(
                        stage = "resources",
                        reason = reason(&error.into()),
                        "Replacement cut refused"
                    );
                    return Err(Error::forbidden());
                }
            };
            // Neither owner capture nor role verification consumes the Core
            // token. A temporary refusal here used to end a ready move.
            let mut entering = Some(token);
            let phone_stands = root.sip.as_ref().and_then(|sip| sip.switching());
            let (result, refused) = metadata_release::recording(|| {
                super::owner_source::with_route(route.as_ref(), |proof| {
                    let scope = ParticipantReplacementScope {
                        conversation: &conversation,
                        session: &session,
                        principal: root.credential.principal(),
                        intent: start.pending.intent(),
                        phase: ReplacementPhase::Commit,
                        plan: Some(plan.media()),
                    };
                    let current = Current::capture(&held, binding, &bank, &pair, &proofs, proof)?;
                    let authority = held.current(&scope)?;
                    Ok::<_, ParticipantControlError>(runtime.core.try_commit_prepared_managed_cut(
                        entering.take().ok_or(ParticipantControlError::Authority)?,
                        FinalControlGrant::Replacement {
                            authority: &authority,
                            attempt: binding,
                            held: &held,
                            current: &current,
                            cancellation: &cancel,
                            deadline: until,
                        },
                    ))
                })
            });
            drop(bank);
            drop(proofs);
            let (outcome, post) = match result {
                Err(error) if metadata_contended(&error) => {
                    if let ParticipantControlError::Media(busy) = &error {
                        waiting("final-authority", busy, &refused);
                    }
                    token = entering.take().ok_or_else(Error::forbidden)?;
                    drop(pair);
                    drop(phone_stands);
                    #[cfg(feature = "test-support")]
                    runtime.media.switch_faults.found_busy().await;
                    root.wait_release(&cancel, refused).await?;
                    continue;
                }
                Err(error) => {
                    tracing::warn!(
                        stage = "final-authority",
                        reason = reason(&error),
                        "Replacement cut refused"
                    );
                    return Err(Error::forbidden());
                }
                Ok(ManagedCutAttempt::StillUnpublished(same)) => {
                    waiting("core", same.reason(), &refused);
                    // Nothing was locked. The new device's next packet, for
                    // which the next turn waits first, is the only way on.
                    let too_old = same.packet_too_old();
                    token = same.into_prepared();
                    drop(pair);
                    drop(phone_stands);
                    if too_old {
                        too_old_rounds += 1;
                        tracing::debug!(
                            stage = "core",
                            round = too_old_rounds,
                            "Replacement cut waits for the next packet: the claimed one grew too old"
                        );
                        #[cfg(feature = "test-support")]
                        runtime.media.switch_faults.found_too_old().await;
                        continue;
                    }
                    #[cfg(feature = "test-support")]
                    runtime.media.switch_faults.found_busy().await;
                    root.wait_release(&cancel, refused).await?;
                    continue;
                }
                Ok(ManagedCutAttempt::Refused { post, error }) => {
                    tracing::warn!(
                        stage = "core",
                        reason = reason(&error),
                        "Replacement cut refused"
                    );
                    (Outcome::Unpublished, post)
                }
                Ok(ManagedCutAttempt::EffectPossible { post, error }) => {
                    tracing::warn!(
                        stage = "core",
                        reason = reason(&error),
                        "Replacement cut uncertain"
                    );
                    (Outcome::Uncertain, post)
                }
                Ok(ManagedCutAttempt::Published(ManagedCutPublished::Replacement {
                    outcome,
                    handle,
                    post,
                })) => (
                    Outcome::Moved(Box::new(Publication {
                        pair,
                        retained_before: plan
                            .media()
                            .audience()
                            .expected_receiver_revisions()
                            .get(&outcome.retained)
                            .copied(),
                        sip_before: root.sip.as_ref().and_then(|sip| {
                            plan.media()
                                .audience()
                                .expected_receiver_revisions()
                                .get(sip.phone.owner.connection.connection())
                                .copied()
                        }),
                        others_before: if root.private.is_none() {
                            Publication::others(
                                &plan,
                                &outcome,
                                root.sip
                                    .as_ref()
                                    .map(|sip| sip.phone.owner.connection.connection()),
                            )
                        } else {
                            Default::default()
                        },
                        phone_stands,
                        observed: outcome,
                        handle,
                        // Keep the same plan's immutable pre-cut observations.
                        // Cleanup can close either physical receiver before recording.
                        private_before: root.private.as_ref().map(|_| {
                            plan.media()
                                .audience()
                                .expected_receiver_revisions()
                                .clone()
                        }),
                    })),
                    post,
                ),
                Ok(ManagedCutAttempt::Published(ManagedCutPublished::Handoff { post, .. })) => {
                    (Outcome::Uncertain, post)
                }
            };
            if matches!(outcome, Outcome::Moved(_)) {
                #[cfg(feature = "test-support")]
                tracing::debug!(target: "connect_service::core_replacement_publication",
                    operation_record = record, attempt_id = attempt.id.as_str(), "Core published replacement");
                // Core cannot complete an armed drain until the successor has
                // presented, authority ends, or the original deadline expires.
                // Submit its reserved worker now. The same control worker must
                // project the move and release B before joining that worker.
                let drains = root.prepared.get().and_then(|p| p.receive_drain());
                if drains.is_some() {
                    return Ok(match start_post(&runtime, binding, post) {
                        Some(completion) => (outcome, Some(completion)),
                        None => (Outcome::Uncertain, None),
                    });
                }
            }
            if !finish_post(&runtime, binding, post).await && matches!(outcome, Outcome::Moved(_)) {
                return Ok((Outcome::Uncertain, None));
            }
            return Ok((outcome, None));
        }
    }
}

fn start_post(
    runtime: &Arc<crate::canonical_runtime::Runtime>,
    binding: ManagedAttemptBinding<'_>,
    post: ManagedCutPostPublication,
) -> Option<ManagedCutPostCompletion> {
    match runtime.core.start_managed_cut_publication(post) {
        Ok(completion) => Some(completion),
        Err(failure) => {
            // Core already consumed the final token. A rejected submission
            // returns the original post. Retain it until the host has joined
            // every admitted job. Never start another cut or release B.
            runtime.retirement_failed.store(true, Ordering::Release);
            runtime.stop.cancel();
            if let ManagedCutPostFinishError::SubmissionFailed { post, .. } = failure {
                runtime
                    .consultation_jobs
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .retain_failed_move(binding, post);
            }
            tracing::error!(
                record = binding.record,
                "Managed move cleanup remains unconfirmed"
            );
            None
        }
    }
}

pub(super) async fn finish_post(
    runtime: &Arc<crate::canonical_runtime::Runtime>,
    binding: ManagedAttemptBinding<'_>,
    post: ManagedCutPostPublication,
) -> bool {
    let Some(completion) = start_post(runtime, binding, post) else {
        return false;
    };
    if completion.wait().await.is_err() {
        runtime.retirement_failed.store(true, Ordering::Release);
        runtime.stop.cancel();
        return false;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_metadata_contention_can_keep_an_unconsumed_cut_token() {
        for error in [
            StreamControlError::MetadataBusy,
            StreamControlError::Backpressure,
        ] {
            assert!(metadata_contended(&ParticipantControlError::Media(error)));
        }
        for error in [
            ParticipantControlError::Authority,
            ParticipantControlError::Deadline,
            ParticipantControlError::Cancelled,
            ParticipantControlError::Media(StreamControlError::Authority),
            ParticipantControlError::Media(StreamControlError::NotReady),
        ] {
            assert!(!metadata_contended(&error));
        }
    }
}
