//! One recorded SIP cut. Enter Core with the exact admitted SIP route,
//! consume cleanup after leaving its locks and never retry a possible cut.
use super::{
    commit::{Commit, Owners},
    preparation::Ready,
};
use crate::canonical_media::{
    owner_final_current::Current,
    owner_program::Pair,
    owner_turn::{cut_refused, finish_post, Outcome, Publication},
    *,
};
use crate::session_runtime::replace::RecordedCut;
use connect_media::replace::telephone::Leg;
use connect_protocol::{Error, Result};
use connect_session_runtime::CutPlan;
use rvoip_core::{
    orchestrator::participant_control::{
        FinalControlGrant, ManagedAttemptBinding, ManagedCutAttempt, ManagedCutPublished,
        ParticipantControlError, ParticipantReplacementScope, PreparedManagedCut, ReplacementPhase,
    },
    staged_streams::metadata_release,
};
use rvoip_sip::adapter::{SipManagedRouteRole, SipManagedRouteScope};

fn resources(
    token: &PreparedManagedCut,
    bound: &Owners,
    issued: &CutPlan,
) -> ControlResult<(FinalResourceBank, Pair)> {
    let requirements = token.try_final_replacement_packet_requirements()?;
    let pair = Pair::telephone(
        bound,
        &issued.attempt,
        &requirements.replacement_rtp_edges,
        &requirements.replacement_rtp_publishers,
    )?;
    let bank = FinalResourceBank::capture(requirements, |id| {
        if id == &bound.root.candidate {
            return Ok(FinalResourceOwner::Sip {
                generation: bound.audio.pending.generation(),
            });
        }
        if let Some(phone) = bound.root.phone(id) {
            return Ok(FinalResourceOwner::RetainedSip(phone.phone.clone()));
        }
        let entry = bound.entry(id)?;
        Ok(FinalResourceOwner::Canonical {
            activation: entry.activation()?.ok_or(StreamControlError::NotReady)?,
            generation: entry.origin.generation(),
        })
    })?;
    Ok((bank, pair))
}
fn refused_at(stage: &'static str) -> impl FnOnce(ParticipantControlError) -> Error {
    move |error| {
        cut_refused(stage, &error);
        Error::forbidden()
    }
}
impl Ready {
    pub(crate) async fn commit(
        &self,
        issued: &CutPlan,
        recorded: RecordedCut<'_>,
        leg: &mut Leg,
    ) -> Result<Outcome> {
        let audio = &self.muted.audio;
        let permit = &audio.control.permit;
        let root = &permit.leg.pair;
        let runtime = root.check_cut(issued)?;
        let record = &audio.control.intent.operation_id;
        let external = recorded
            .attempt(&permit.leg, permit.generation, record, &issued.attempt)
            .ok_or_else(Error::forbidden)?;
        let binding = ManagedAttemptBinding {
            record,
            attempt_id: &external.id,
            effect_id: &external.idempotency_key,
        };
        let route = SipManagedRouteScope::new(
            (binding.record, binding.attempt_id, binding.effect_id),
            root.candidate.clone(),
            audio.pending.generation(),
            SipManagedRouteRole::ReplacementTarget,
        )
        .map_err(|_| Error::forbidden())?;
        let held_route = audio.context.capture_managed_route_resource();
        let handle = root.prepared.get().ok_or_else(Error::forbidden)?;
        let cancel = handle.cancellation();
        let plan = root
            .when_available(&cancel, || {
                runtime.core.plan_staged_device_replacement(handle, None)
            })
            .await?;
        let plan = match plan.media().private_predecessor() {
            None => plan,
            // The current pair rights name both people and rule out a private
            // talk. Whoever took a phone caller over may go on from there.
            Some(handoff) if root.retained.is_phone() => {
                root.after_handoff(&runtime, plan.clone(), handoff)?
            }
            Some(_) => return Err(Error::forbidden()),
        };
        let facts = root
            .when_available(&cancel, || {
                let bound = Owners::capture(audio, issued, &plan)
                    .map_err(ParticipantControlError::Media)?;
                audio
                    .context
                    .try_with_managed_final_route(&held_route, &route, |proof| {
                        let held = Commit {
                            bound,
                            view: proof.view(),
                        };
                        runtime.core.capture_staged_replacement_cut_facts(
                            &plan,
                            root.deadline,
                            cancel.clone(),
                            &held,
                        )
                    })
                    .map_err(|failure| {
                        let error = failure.error();
                        failure.finish();
                        ParticipantControlError::Media(error)
                    })?
            })
            .await?;
        let mut token = tokio::select! {
            _=cancel.cancelled()=>return Err(Error::forbidden()),
            _=permit.stop.cancelled()=>return Err(Error::forbidden()),
            _=tokio::time::sleep_until(root.deadline)=>return Err(Error::forbidden()),
            _=permit.invalidated()=>return Err(Error::forbidden()),
            result=runtime.core.prepare_staged_managed_cut(facts)=>result.map_err(refused_at("preparation"))?,
        };
        let mut staged = false;
        loop {
            tokio::select! {
                _=cancel.cancelled()=>return Err(Error::forbidden()),
                _=permit.stop.cancelled()=>return Err(Error::forbidden()),
                _=tokio::time::sleep_until(root.deadline)=>return Err(Error::forbidden()),
                _=permit.invalidated()=>return Err(Error::forbidden()),
                result=token.wait_for_current_warm_claim()=>result.map_err(|error|refused_at("programme")(error.into()))?,
            }
            if !self.preparation.has_duplex_io() {
                return Err(Error::forbidden());
            }
            let bound = Owners::capture(audio, issued, &plan)
                .map_err(|error| refused_at("members")(error.into()))?;
            let (prepared, refused) =
                metadata_release::recording(|| resources(&token, &bound, issued));
            let (bank, pair) = match prepared {
                Ok(value) => value,
                Err(StreamControlError::MetadataBusy | StreamControlError::Backpressure) => {
                    root.wait_release(&cancel, refused).await?;
                    continue;
                }
                Err(error) => return Err(refused_at("resources")(error.into())),
            };
            if !staged {
                leg.programme_staged().map_err(|_| Error::forbidden())?;
                staged = true;
            }
            #[cfg(feature = "test-support")]
            let readers = runtime
                .media
                .stage_sip_readers_for_test(root, &pair, record);
            // If metadata prevents entering the managed turn, keep this
            // exact prepared token. Never reacquire a new external attempt.
            let mut entering = Some(token);
            let phone_stands = root.sip.as_ref().and_then(|sip| sip.switching());
            let (result, refused) = metadata_release::recording(|| {
                audio
                    .context
                    .try_with_managed_final_route(&held_route, &route, |proof| {
                        let held = Commit {
                            bound,
                            view: proof.view(),
                        };
                        let current = Current::telephone(&held, &proof, binding, &bank, &pair)
                            .map_err(|_| Error::forbidden())?;
                        let scope = ParticipantReplacementScope {
                            conversation: audio.control.target.member.conversation(),
                            session: audio.pending.appearance().session(),
                            principal: root.credential.principal(),
                            intent: handle.intent(),
                            phase: ReplacementPhase::Commit,
                            plan: Some(plan.media()),
                        };
                        let authority =
                            held.current_role(&scope).map_err(|_| Error::forbidden())?;
                        Ok::<_, Error>(runtime.core.try_commit_prepared_managed_cut(
                            entering.take().ok_or_else(Error::forbidden)?,
                            FinalControlGrant::Replacement {
                                authority: &authority,
                                attempt: binding,
                                held: &held,
                                current: &current,
                                cancellation: &cancel,
                                deadline: root.deadline,
                            },
                        ))
                    })
            });
            drop(bank);
            let result = match result {
                Ok(entered) => entered?,
                Err(failure) => {
                    let retry = failure.is_busy();
                    let error = failure.error();
                    drop(pair);
                    drop(phone_stands);
                    failure.finish();
                    if !retry {
                        return Err(refused_at("route")(error.into()));
                    }
                    token = entering.take().ok_or_else(Error::forbidden)?;
                    root.wait_release(&cancel, refused).await?;
                    continue;
                }
            };
            let (outcome, post) = match result {
                ManagedCutAttempt::StillUnpublished(same) => {
                    token = same.into_prepared();
                    drop(pair);
                    drop(phone_stands);
                    root.wait_release(&cancel, refused).await?;
                    continue;
                }
                ManagedCutAttempt::Refused { post, error } => {
                    cut_refused("core", &error);
                    (Outcome::Unpublished, post)
                }
                ManagedCutAttempt::EffectPossible { post, .. } => (Outcome::Uncertain, post),
                ManagedCutAttempt::Published(ManagedCutPublished::Replacement {
                    outcome,
                    handle,
                    post,
                }) => (
                    Outcome::Moved(Box::new(Publication {
                        pair,
                        retained_before: plan
                            .media()
                            .audience()
                            .expected_receiver_revisions()
                            .get(&outcome.retained)
                            .copied(),
                        others_before: Publication::others(&plan, &outcome, None),
                        phone_stands,
                        observed: outcome,
                        sip_before: None,
                        private_before: None,
                        handle,
                    })),
                    post,
                ),
                ManagedCutAttempt::Published(ManagedCutPublished::Handoff { post, .. }) => {
                    (Outcome::Uncertain, post)
                }
            };
            if !finish_post(&runtime, binding, post).await && matches!(outcome, Outcome::Moved(_)) {
                return Ok(Outcome::Uncertain);
            }
            #[cfg(feature = "test-support")]
            if let (Some(readers), Outcome::Moved(_)) = (readers, &outcome) {
                runtime
                    .replacer
                    .get()
                    .expect("Session owner")
                    .lose_sip_finish_reply(readers.clone());
                runtime.media.await_sip_cut_for_test(root, readers).await;
            } else if root.retained.is_phone() && matches!(outcome, Outcome::Moved(_)) {
                runtime.media.await_cut_beside_phone_for_test(root).await;
            }
            return Ok(outcome);
        }
    }
}
