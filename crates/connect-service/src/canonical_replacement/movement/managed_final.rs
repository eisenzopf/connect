//! Same started attempt; only the opaque Core pre-effect return permits retry.
use super::*;
use crate::canonical_media::{
    final_post::{ObservationCustody, ObservedCut, PostCustody},
    FinalResourceBank, FinalResourceOwner, FinalTurnResources,
};
use rvoip_core::{
    ids::{ConversationId, SessionId},
    orchestrator::participant_control::{
        FinalControlGrant, ManagedAttemptBinding, ManagedCutAttempt, ManagedCutPublished,
        ParticipantReplacementLease, ParticipantReplacementScope, ReplacementPhase,
    },
    staged_streams::{
        device_replacement::{AudioDeviceReplacementHandle, AudioDeviceReplacementOutcome},
        StreamControlError,
    },
};

pub(super) enum Outcome {
    NeverInvoked {
        attempt: connect_store::NativeReplacementCommitAttempt,
        error: Error,
    },
    Uncertain {
        attempt: connect_store::NativeReplacementCommitAttempt,
        error: Error,
    },
    Refused {
        attempt: connect_store::NativeReplacementCommitAttempt,
        error: Error,
    },
    Published {
        attempt: connect_store::NativeReplacementCommitAttempt,
        outcome: AudioDeviceReplacementOutcome,
        handle: AudioDeviceReplacementHandle,
        revisions: Result<connect_store::NativeReplacementAudienceCapture>,
        adoption: Arc<crate::canonical_media::replacement::ReplacementAdoption>,
        observed: ObservationCustody,
        cleanup: Result<()>,
    },
}
enum Turn {
    JournalBegun,
    BeforeEntryBusy,
    Still(rvoip_core::orchestrator::participant_control::PreparedManagedCut),
    Published {
        commit_effect: String,
        outcome: AudioDeviceReplacementOutcome,
        handle: AudioDeviceReplacementHandle,
        revisions: Result<connect_store::NativeReplacementAudienceCapture>,
        observed: ObservationCustody,
    },
    Refused(Error),
    Terminal(Error),
}
impl Turn {
    fn is_refused(result: &Result<Self>) -> bool {
        matches!(result, Ok(Self::Refused(_)))
    }
}
fn may_retire_refused_original(refused: bool, begin_unknown: bool, cleanup: &Result<()>) -> bool {
    refused && !begin_unknown && cleanup.is_ok()
}
fn temporary(error: &Error) -> bool {
    matches!(
        error.code.as_str(),
        "authority-busy" | "storage-unavailable"
    )
}
impl Runtime {
    pub(super) async fn commit_prepared_native_cut(
        self: &Arc<Self>,
        root: &Arc<PreparedReplacement>,
        started: &Arc<StartedReplacement>,
        until: tokio::time::Instant,
    ) -> Result<Outcome> {
        let cold = self
            .prepare_native_managed_cut(root, started, until)
            .await?;
        let cold::ColdCommit {
            plan,
            metadata,
            prepared: cut,
            adoption,
            source_phone,
            route_resource,
            #[cfg(feature = "test-support")]
            control_probe,
        } = cold;
        let cancel = root.handle.cancellation();
        // OUTER post owner predates every final frame. The original admitted
        // operation entry is reserved before durable begin and cannot disappear.
        let mut turn_resources: Option<FinalTurnResources> = None;
        let mut post = PostCustody::new(self, metadata.attempt_binding())?;
        #[cfg(feature = "test-support")]
        post.observe_for_test(control_probe.clone());
        let mut prepared = Some(cut);
        let mut after_unpublished = false;
        let mut attempt: Option<connect_store::NativeReplacementCommitAttempt> = None;
        let mut invoked = false;
        let mut movement_events =
            crate::canonical_consultation::MovementWait::new(&self.media.store);
        movement_events.arm()?;
        loop {
            let mut deferred = None;
            let mut cut_failure = None;
            // Per-turn controller/resource owners are captured BEFORE any
            // purpose Writer. They drop after its lexical frame, before pause.
            let step: Result<Turn> = movement_events.turn(async {
                if self.stop.is_cancelled()
                    || cancel.is_cancelled()
                    || tokio::time::Instant::now() >= until
                {
                    return Err(Error::forbidden());
                }
                // An earlier WebRTC input can expire during Store admission or
                // a retry. Renew the input on the same prepared cut before taking
                // the role or Store guard. The incumbent stays live meanwhile.
                let cut = prepared.as_mut().expect("same linear cut");
                tokio::select! { biased;
                    _ = self.stop.cancelled() => return Err(Error::forbidden()),
                    _ = cancel.cancelled() => return Err(Error::forbidden()),
                    _ = tokio::time::sleep_until(until) => return Err(Error::forbidden()),
                    result = cut.wait_for_current_warm_claim() => {
                        result.map_err(|error| super::super::projection::core_plan_error(error.into()))?;
                    }
                }
                if after_unpublished {
                    // Availability only, AFTER a genuine same-token Still return.
                    // No grant/role/Writer/bank exists here; full final fences
                    // still decide permission and commit after this hint.
                    let observed = self.observe_managed_retry_model(
                        root.handle.prepared_binding().appearance().session(),
                    );
                    #[cfg(feature = "test-support")]
                    if observed.as_ref().is_err_and(|e| e.code == "authority-busy") {
                        if let Some(probe) = &control_probe {
                            probe.note_model_retry_busy();
                        }
                    }
                    observed?;
                }
                let cut = prepared.as_ref().expect("same linear cut");
                let native_quic = adoption.has_native_quic_candidate() && source_phone.is_none();
                let private_parent = plan.media().private_predecessor();
                let mut requirements = if native_quic || private_parent.is_some() {
                    cut.try_final_replacement_packet_requirements()
                } else {
                    cut.try_final_resource_requirements()
                }
                .map_err(|e| {
                        if matches!(
                            e,
                            StreamControlError::MetadataBusy | StreamControlError::Backpressure
                        ) {
                            Error::new("authority-busy", "Current selected resource metadata busy")
                        } else {
                            Error::forbidden()
                        }
                    })?;
                let edges = std::mem::take(&mut requirements.replacement_rtp_edges);
                let publishers = std::mem::take(&mut requirements.replacement_rtp_publishers);
                let sip_paths = if native_quic && private_parent.is_none() {
                    self.media.sip_paths_for_native_cut(adoption.packet_candidate(), &edges)
                        .map_err(crate::canonical_media::sip_installed::packet_prepare_error)?
                } else {
                    Vec::new()
                };
                let retained_sip = Arc::new(sip_paths.iter().map(|route| {
                    (route.owner.owner.connection.connection().clone(), route.owner.clone())
                }).collect::<std::collections::BTreeMap<_, _>>());
                let entries = self
                    .media
                    .scene_entries(&root.origin.request().session_id)
                    .map_err(|_| Error::forbidden())?;
                let bank = FinalResourceBank::capture(requirements, |id| {
                    if id == started.policy.pending.binding().connection() {
                        return Ok(FinalResourceOwner::Canonical {
                            activation: started
                                .policy
                                .activation
                                .get()
                                .cloned()
                                .ok_or(StreamControlError::NotReady)?,
                            generation: started.policy.pending.generation(),
                        });
                    }
                    if let Some(phone) = source_phone
                        .as_ref()
                        .filter(|phone| id == &phone.pending.intent().replacement)
                    {
                        return Ok(FinalResourceOwner::Sip {
                            generation: phone.pending.generation(),
                        });
                    }
                    if let Some(retained) = retained_sip.get(id) {
                        return Ok(FinalResourceOwner::RetainedSip(retained.clone()));
                    }
                    let entry = entries.get(id).ok_or(StreamControlError::Authority)?;
                    Ok(FinalResourceOwner::Canonical {
                        activation: entry.activation()?.ok_or(StreamControlError::NotReady)?,
                        generation: entry.origin.generation(),
                    })
                })
                .map_err(|e| {
                    if matches!(
                        e,
                        StreamControlError::MetadataBusy | StreamControlError::Backpressure
                    ) {
                        Error::new("authority-busy", "Exact resource witness busy")
                    } else {
                        Error::forbidden()
                    }
                })?;
                let sources = entries
                    .values()
                    .map(|entry| entry.origin.clone())
                    .collect::<Vec<_>>();
                turn_resources = Some(FinalTurnResources::new(bank, entries));
                let resources = turn_resources.as_ref().expect("outer exact turn owners");
                #[cfg(feature = "test-support")]
                resources.observe_for_test(&control_probe);
                let bank = &resources.bank;
                let entries = &resources.entries;
                let roles = tokio::select! {biased;
                    _=self.stop.cancelled()=>return Err(Error::forbidden()),
                    _=cancel.cancelled()=>return Err(Error::forbidden()),
                    _=tokio::time::sleep_until(until)=>return Err(Error::forbidden()),
                    roles=root.role_projection.lock()=>roles,
                };
                #[cfg(feature = "test-support")]
                if let Some(probe) = &control_probe {
                    probe.note_final_writer_call();
                }
                let store = self.media.store.clone();
                let wait = connect_store::AuthorityWait::new(
                    until.saturating_duration_since(tokio::time::Instant::now()),
                );
                let _cancel_wait = wait.cancel_on_drop();
                let read = if let Some(original) = attempt.as_ref() {
                    let admission = original.admission();
                    let sip_requests = sip_paths.iter().map(|path| path.request.clone()).collect::<Vec<_>>();
                    let read = store_call(move || {
                        store.try_native_replacement_commit_attempt_physical_cut_with_sip(
                            &admission,
                            &sources,
                            &sip_requests,
                            &wait,
                        )
                    })
                    .await?;
                    #[cfg(feature = "test-support")]
                    if let Some(probe) = &control_probe {
                        probe.note_final_writer_returned();
                    }
                    read
                } else {
                    // RT-6 step 4b: the Session owner decides the cut first.
                    // The Store commit begins only after the owner's guarded
                    // decision; the Store still journals the original and
                    // supplies the media read until step 5.
                    let decision = match root.owner_shadow.get() {
                        Some(owner_move) => owner_move.decide(),
                        None => crate::session_runtime::shadow_replace::Decision::Refused(
                            "not-followed",
                        ),
                    };
                    match decision {
                        crate::session_runtime::shadow_replace::Decision::Cut => {}
                        crate::session_runtime::shadow_replace::Decision::NotYet => {
                            drop(roles);
                            return Ok(Turn::BeforeEntryBusy);
                        }
                        crate::session_runtime::shadow_replace::Decision::Refused(_) => {
                            drop(roles);
                            return Ok(Turn::Refused(Error::forbidden()));
                        }
                    }
                    let facts = metadata.clone();
                    let dispatch = post.begin_dispatch();
                    #[cfg(feature = "test-support")]
                    let store_probe = control_probe.clone();
                    // Reserve primary SQL before taking any Writer. Ordinary
                    // native moves write the journal Record while the current
                    // media owners keep their original packet snapshots.
                    let result = store_call(move || {
                        let begin = || {
                            store.try_admit_and_begin_prepared_native_replacement_commit(
                                &facts,
                                &sources,
                                &wait,
                                || dispatch.issue(),
                            )
                        };
                        #[cfg(feature = "test-support")]
                        let begun = if let Some(observation) = store_probe
                            .as_ref()
                            .and_then(|probe| probe.native_begin_observation())
                        {
                            store.with_native_prepared_admission_observation_for_test(
                                observation,
                                &wait,
                                begin,
                            )?
                        } else {
                            begin()?
                        };
                        #[cfg(not(feature = "test-support"))]
                        let begun = begin()?;
                        Ok(begun)
                    })
                    .await?;
                    post.begin_returned_definite();
                    let Some((read, original)) = result else {
                        drop(roles);
                        return Ok(Turn::BeforeEntryBusy);
                    };
                    attempt = Some(original);
                    if let Some(shadow) = root.owner_shadow.get() {
                        shadow.store_began_commit();
                    }
                    let Some(read) = read else {
                        drop(roles);
                        return Ok(Turn::JournalBegun);
                    };
                    #[cfg(feature = "test-support")]
                    if let Some(probe) = &control_probe {
                        probe.note_final_writer_returned();
                    }
                    read
                };
                let mut i = Invocation {
                    entries: entries.clone(),
                    policy: started.policy.clone(),
                    source_phone: source_phone.clone(),
                    read: Arc::new(read),
                    root: root.clone(),
                    phase: Phase::Commit(plan.clone()),
                    deadline: until,
                    final_turn: true,
                    managed_capture: false,
                    final_sip_route: None,
                    retained_sip,
                };
                #[cfg(feature = "test-support")]
                if let Some(probe) = &control_probe {
                    probe.record_final_read(
                        crate::canonical_media::preparation_custody_fixture::FinalRead::Native(
                            Arc::downgrade(&i.read),
                        ),
                    );
                }
                let original = attempt.as_ref().expect("same actual started attempt");
                let private = if let Some(parent) = private_parent {
                    adoption.stage_private_rtp_cut(parent, entries, &edges, original, &i.read)?
                } else {
                    None
                };
                let mut installed = if native_quic && private_parent.is_none() {
                    adoption.stage_native_quic_cut(entries, &edges, publishers, original, &i.read)?
                } else {
                    None
                };
                if !sip_paths.is_empty() {
                    let cut = installed.as_mut().ok_or_else(Error::forbidden)?;
                    for path in &sip_paths {
                        let route = path.stage(
                            adoption.packet_candidate(), &self.media.store,
                            original, &i.read, cut.publication(),
                        )?;
                        cut.stage_sip(route);
                    }
                }
                // Same durable Started with Native bindings staged privately.
                // A definite refusal must drop those bindings without selecting
                // the candidate or interrupting the incumbent.
                #[cfg(feature = "test-support")]
                if !invoked {
                    self.media
                        .check_replacement_adoption_fault_for_test(root.origin.record_id())
                        .map_err(|error| {
                            if matches!(error, StreamControlError::MetadataBusy) {
                                Error::new(
                                    "authority-busy",
                                    "Original pre-Core fault metadata busy",
                                )
                            } else {
                                Error::forbidden()
                            }
                        })?;
                }
                let binding = original.attempt_binding();
                let conversation =
                    ConversationId::from_string(root.origin.request().conversation_id.clone());
                let session = SessionId::from_string(root.origin.request().session_id.clone());
                let mut enter = |i: &Invocation,
                                 sip: Option<&rvoip_sip::adapter::SipCurrentMediaRoute<'_>>|
                 -> Result<Turn> {
                    let scope = ParticipantReplacementScope {
                        conversation: &conversation,
                        session: &session,
                        principal: &root.operator,
                        intent: root.handle.intent(),
                        phase: ReplacementPhase::Commit,
                        plan: Some(plan.media()),
                    };
                    let current = final_current::Current::capture(i, binding, bank, sip, installed.as_ref(), private.as_deref()).map_err(
                        |error| {
                            if matches!(
                                error,
                                StreamControlError::MetadataBusy | StreamControlError::Backpressure
                            ) {
                                Error::new("authority-busy", "Current final owner metadata busy")
                            } else {
                                Error::forbidden()
                            }
                        },
                    )?;
                    let authority = i
                        .current(&scope)
                        .map_err(super::super::projection::core_plan_error)?;
                    if !invoked {
                        started.lifecycle.begin_movement();
                    }
                    invoked = true;
                    // Set invocation truth BEFORE Core entry. No public error
                    // may later reconstruct a NeverInvoked disposition.
                    match self.core.try_commit_prepared_managed_cut(
                        prepared.take().expect("one linear cut"),
                        FinalControlGrant::Replacement {
                            authority: &authority,
                            attempt: ManagedAttemptBinding {
                                record: binding.0,
                                attempt_id: binding.1,
                                effect_id: binding.2,
                            },
                            held: i,
                            current: &current,
                            cancellation: &cancel,
                            deadline: until,
                        },
                    ) {
                        ManagedCutAttempt::StillUnpublished(same) => {
                            #[cfg(feature = "test-support")]
                            if let Some(probe) = &control_probe {
                                probe.note_actual_unpublished();
                            }
                            Ok(Turn::Still(same.into_prepared()))
                        }
                        ManagedCutAttempt::Published(ManagedCutPublished::Replacement {
                            outcome,
                            handle,
                            post: obligation,
                        }) => {
                            #[cfg(feature = "test-support")]
                            tracing::debug!(target: "connect_service::core_replacement_publication",
                                operation_record = root.origin.record_id(), "Core published replacement");
                            post.install(obligation);
                            let observed = post.observe(ObservedCut::Replacement {
                                outcome: outcome.clone(),
                                handle: handle.clone(),
                            });
                            #[cfg(feature = "test-support")]
                            if let Some(probe) = &control_probe {
                                probe.panic_after_publication();
                            }
                            let revisions = i.read.capture_commit_revisions(
                                outcome
                                    .media
                                    .receiver_revisions
                                    .iter()
                                    .map(|(id, r)| (id.as_str().to_owned(), *r))
                                    .collect(),
                            );
                            Ok(Turn::Published {
                                commit_effect: binding.2.to_owned(),
                                outcome,
                                handle,
                                revisions,
                                observed,
                            })
                        }
                        ManagedCutAttempt::Published(ManagedCutPublished::Handoff {
                            outcome,
                            handle,
                            post: obligation,
                        }) => {
                            post.install(obligation);
                            let _observed = post.observe(ObservedCut::Handoff { outcome, handle });
                            Ok(Turn::Terminal(Error::storage()))
                        }
                        ManagedCutAttempt::Refused {
                            error,
                            post: obligation,
                        } => {
                            let boundary = obligation.failure_boundary();
                            post.install(obligation);
                            cut_failure = Some(("core-cut-refused", boundary, error));
                            Ok(Turn::Refused(Error::forbidden()))
                        }
                        ManagedCutAttempt::EffectPossible {
                            error,
                            post: obligation,
                        } => {
                            let boundary = obligation.failure_boundary();
                            post.install(obligation);
                            cut_failure = Some(("core-cut-effect-possible", boundary, error));
                            Ok(Turn::Terminal(Error::forbidden()))
                        }
                    }
                };
                let result = if let Some(phone) = source_phone.as_ref() {
                    let context = phone
                        .final_route_context()
                        .map_err(|_| Error::forbidden())?;
                    let scope = rvoip_sip::adapter::SipManagedRouteScope::new(
                        binding,
                        phone.pending.intent().replacement.clone(),
                        phone.pending.generation(),
                        rvoip_sip::adapter::SipManagedRouteRole::ReplacementSource,
                    )
                    .map_err(|_| Error::forbidden())?;
                    match context.try_with_managed_final_route(
                        route_resource.as_ref().ok_or_else(Error::forbidden)?,
                        &scope,
                        |proof| {
                            i.final_sip_route = Some(proof.view());
                            enter(&i, Some(&proof))
                        },
                    ) {
                        Ok(result) => result,
                        Err(failure) => {
                            let retry = failure.is_busy();
                            deferred = Some(failure);
                            if retry {
                                Ok(Turn::BeforeEntryBusy)
                            } else {
                                Ok(Turn::Terminal(Error::forbidden()))
                            }
                        }
                    }
                } else {
                    enter(&i, None)
                };
                // Drops ALL returned callback leases through sync Core return,
                // then actual Invocation/authority/role before bank/controller Arcs.
                drop(installed);
                drop(private);
                drop(i);
                drop(roles);
                result
            })
            .await;
            if let Some(failure) = deferred.take() {
                failure.finish();
            }
            if let Some((stage, boundary, error)) = cut_failure {
                tracing::debug!(target: "connect_service::canonical_replacement",
                    operation_record = root.origin.record_id(), stage, boundary = boundary.unwrap_or("unrecorded"), ?error,
                    "Original managed replacement cut failed");
            }
            let begin_unknown = post.begin_is_unconfirmed();
            let terminal = begin_unknown
                || matches!(
                    &step,
                    Ok(Turn::Published { .. }) | Ok(Turn::Refused(_) | Turn::Terminal(_))
                )
                || step.as_ref().is_err_and(|error| !temporary(error));
            if !terminal {
                drop(turn_resources.take());
            }
            match step {
                Ok(Turn::JournalBegun) => continue,
                Ok(Turn::Still(same)) => {
                    prepared = Some(same);
                    after_unpublished = true;
                }
                Ok(Turn::BeforeEntryBusy) => {}
                Ok(Turn::Published {
                    commit_effect,
                    outcome,
                    handle,
                    revisions,
                    observed,
                }) => {
                    let observer = post.release();
                    drop(turn_resources.take());
                    drop(route_resource);
                    drop(source_phone);
                    if root.public_video.required() {
                        #[cfg(feature = "test-support")]
                        if let Err(error) = self
                            .media
                            .await_replacement_projection_for_test(
                                &format!("receiver-video-release:{}", root.origin.record_id()),
                                false,
                                root.deadline,
                                &self.stop,
                            )
                            .await
                        {
                            tracing::debug!(code = %error.code, "Original release test pause ended");
                        }
                        if let Err(error) = root.public_video.enqueue_receiver_video_release(
                            root,
                            &adoption,
                            &commit_effect,
                            &self.stop,
                        ) {
                            tracing::debug!(
                                target: "connect_service::canonical_replacement",
                                operation = %root.origin.request().operation_id,
                                code = %error.code,
                                "Original published receiver video notice was not queued"
                            );
                        }
                    }
                    // Publication already happened. All original transient
                    // resource owners are gone. Start metadata activation on
                    // the SAME turn alongside, not after, the existing cleanup
                    // observation; never await it before the actual Core cut.
                    let ((), cleanup) = tokio::join! {biased;
                        self.activate_dormant_replacement_routes(&adoption,until),
                        observer.wait(),
                    };
                    return Ok(Outcome::Published {
                        attempt: attempt.take().expect("published actual attempt"),
                        outcome,
                        handle,
                        revisions,
                        adoption,
                        observed,
                        cleanup,
                    });
                }
                result => {
                    let refused = Turn::is_refused(&result);
                    let error = match result {
                        Ok(Turn::Refused(error) | Turn::Terminal(error)) | Err(error) => error,
                        _ => unreachable!(),
                    };
                    let error = if begin_unknown {
                        Error::new("reconciliation-required","Original Store begin outcome is uncertain; same IDs retained without retry")
                    } else {
                        error
                    };
                    if !begin_unknown && temporary(&error) && prepared.is_some() {
                        if self
                            .managed_cut_metadata_pause(until, &cancel, &mut movement_events)
                            .await
                            .is_ok()
                        {
                            continue;
                        }
                    }
                    let observer = post.release();
                    drop(turn_resources.take());
                    drop(route_resource);
                    drop(source_phone);
                    let cleanup = observer.wait().await;
                    let Some(attempt) = attempt.take() else {
                        return Err(error);
                    };
                    return Ok(
                        if may_retire_refused_original(refused, begin_unknown, &cleanup) {
                            Outcome::Refused { attempt, error }
                        } else if invoked {
                            Outcome::Uncertain { attempt, error }
                        } else {
                            Outcome::NeverInvoked { attempt, error }
                        },
                    );
                }
            }
            if let Err(error) = self
                .managed_cut_metadata_pause(until, &cancel, &mut movement_events)
                .await
            {
                let observer = post.release();
                drop(turn_resources.take());
                drop(route_resource);
                drop(source_phone);
                let _cleanup = observer.wait().await;
                let Some(attempt) = attempt.take() else {
                    return Err(error);
                };
                return Ok(if invoked {
                    Outcome::Uncertain { attempt, error }
                } else {
                    Outcome::NeverInvoked { attempt, error }
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_typed_refusal_with_confirmed_post_cut_cleanup_can_retire_original() {
        let refused = Ok(Turn::Refused(Error::forbidden()));
        let effect_possible = Ok(Turn::Terminal(Error::forbidden()));
        let outer_error = Err(Error::forbidden());

        assert!(may_retire_refused_original(
            Turn::is_refused(&refused),
            false,
            &Ok(())
        ));
        assert!(!may_retire_refused_original(
            Turn::is_refused(&effect_possible),
            false,
            &Ok(())
        ));
        assert!(!may_retire_refused_original(
            Turn::is_refused(&outer_error),
            false,
            &Ok(())
        ));
        assert!(!may_retire_refused_original(
            Turn::is_refused(&refused),
            true,
            &Ok(())
        ));
        assert!(!may_retire_refused_original(
            Turn::is_refused(&refused),
            false,
            &Err(Error::storage()),
        ));
    }
}
