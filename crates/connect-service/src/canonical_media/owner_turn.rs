//! The final synchronous Core invocation has no external awaits. Only an
//! explicit StillUnpublished can return the original linear token to us.
use super::{
    owner_continuation::Invocation, owner_cut::Prepared, owner_final_current::Current,
    owner_program::Pair, *,
};
use crate::session_runtime::durable_sink::ExternalAttempt;
use connect_protocol::{Error, Result};
use connect_session_runtime::CutPlan;
use rvoip_core::{
    ids::ConversationId,
    orchestrator::participant_control::{
        FinalControlGrant, ManagedAttemptBinding, ManagedCutAttempt, ManagedCutPostPublication,
        ManagedCutPublished, ParticipantReplacementLease, ParticipantReplacementScope,
        PreparedManagedCut, ReplacementPhase,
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
}

pub(crate) enum Outcome {
    Unpublished,
    Uncertain,
    Moved(Box<Publication>),
}

fn resources(
    token: &PreparedManagedCut,
    held: &Invocation,
    issued: &CutPlan,
    successor: &Arc<NativeMediaOrigin>,
) -> ControlResult<(FinalResourceBank, Pair)> {
    let requirements = token.try_final_replacement_packet_requirements()?;
    let start = &held.started()?.start;
    let pair = Pair::stage(
        held,
        &issued.attempt,
        successor,
        &requirements.replacement_rtp_edges,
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
        successor: &Arc<NativeMediaOrigin>,
        record: &str,
        attempt: &ExternalAttempt,
    ) -> Result<Outcome> {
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
        loop {
            tokio::select! {
                _ = root.cancel.cancelled() => return Err(Error::forbidden()),
                _ = cancel.cancelled() => return Err(Error::forbidden()),
                _ = tokio::time::sleep_until(until) => return Err(Error::forbidden()),
                result = token.wait_for_current_warm_claim() => result.map_err(|_| Error::forbidden())?,
            }
            root.check_cut(issued)?;
            let (selected, refused) =
                metadata_release::recording(|| resources(&token, &held, issued, successor));
            let (bank, pair) = match selected {
                Ok(resources) => resources,
                Err(StreamControlError::MetadataBusy | StreamControlError::Backpressure) => {
                    root.wait_release(&cancel, refused).await?;
                    continue;
                }
                Err(_) => return Err(Error::forbidden()),
            };
            let (result, refused) = metadata_release::recording(|| {
                let scope = ParticipantReplacementScope {
                    conversation: &conversation,
                    session: &session,
                    principal: root.credential.principal(),
                    intent: start.pending.intent(),
                    phase: ReplacementPhase::Commit,
                    plan: Some(plan.media()),
                };
                let current = Current::capture(&held, binding, &bank, &pair.publication)
                    .map_err(|_| Error::forbidden())?;
                let authority = held.current(&scope).map_err(|_| Error::forbidden())?;
                started.lifecycle.begin_movement();
                Ok::<_, Error>(runtime.core.try_commit_prepared_managed_cut(
                    token,
                    FinalControlGrant::Replacement {
                        authority: &authority,
                        attempt: binding,
                        held: &held,
                        current: &current,
                        cancellation: &cancel,
                        deadline: until,
                    },
                ))
            });
            drop(bank);
            let (outcome, post) = match result? {
                ManagedCutAttempt::StillUnpublished(same) => {
                    token = same.into_prepared();
                    drop(pair);
                    root.wait_release(&cancel, refused).await?;
                    continue;
                }
                ManagedCutAttempt::Refused { post, .. } => (Outcome::Unpublished, post),
                ManagedCutAttempt::EffectPossible { post, .. } => (Outcome::Uncertain, post),
                ManagedCutAttempt::Published(ManagedCutPublished::Replacement {
                    outcome,
                    handle,
                    post,
                }) => (
                    Outcome::Moved(Box::new(Publication {
                        pair,
                        observed: outcome,
                        handle,
                    })),
                    post,
                ),
                ManagedCutAttempt::Published(ManagedCutPublished::Handoff { post, .. }) => {
                    (Outcome::Uncertain, post)
                }
            };
            finish_post(&runtime, post).await;
            return Ok(outcome);
        }
    }
}

pub(super) async fn finish_post(
    runtime: &Arc<crate::canonical_runtime::Runtime>,
    post: ManagedCutPostPublication,
) {
    // Every consumed final token has a cleanup obligation even on refusal.
    // Cleanup failure cannot turn publication into a new send opportunity.
    if runtime
        .core
        .finish_managed_cut_publication(post)
        .await
        .is_err()
    {
        runtime.retirement_failed.store(true, Ordering::Release);
    }
}
