//! One original Handoff lease/token; final grants never span cold preparation.
mod publication;
use super::*;
use crate::canonical_media::{
    final_post::{ObservationCustody, ObservedCut, PostCustody},
    FinalResourceBank, FinalResourceOwner, FinalTurnResources,
};
use crate::session_runtime::membership_journal::SwitchTurn;
use rvoip_core::staged_streams::MediaActivation;
use rvoip_core::{
    ids::ConversationId,
    orchestrator::participant_control::{
        FinalControlGrant, HandoffFinalCurrent, ManagedAttemptBinding, ManagedAudioHandoffPlan,
        ManagedCutAttempt, ManagedCutPublished, ParticipantHandoffLease, ParticipantHandoffScope,
    },
    staged_streams::{
        handoff::{AudioHandoffHandle, AudioHandoffOutcome},
        MediaControlIntent, MediaOwner, MediaParticipantSource, MediaPurpose, MediaScope,
        MediaSource, StreamController,
    },
    AuthenticatedPrincipal,
};
struct Current<'a> {
    i: &'a HandoffInvocation,
    binding: (&'a str, &'a str, &'a str),
    bank: &'a FinalResourceBank,
    owners: BTreeMap<ConnectionId, MediaOwner>,
    principals: BTreeMap<ConnectionId, AuthenticatedPrincipal>,
    parties: &'a super::parties::Parties,
    private_exit: Option<Box<dyn rvoip_core::staged_streams::PrivateAudioPublication>>,
    public_rtp: crate::canonical_media::NativeQuicCut,
}
impl Current<'_> {
    fn current(&self, attempt: ManagedAttemptBinding<'_>) -> bool {
        !self.parties.ended()
            && self.binding == (attempt.record, attempt.attempt_id, attempt.effect_id)
            && attempt.record == self.i.read.context().operation_record_id
            && self.i.read.current()
            && !self.i.cancel.is_cancelled()
    }
    fn intent(&self, intent: &MediaControlIntent<'_>) -> bool {
        matches!(intent,MediaControlIntent::Handoff {plan}if self.i.plan.media().audience().same_intent(plan))
    }
    fn owner_matches(&self, source: &MediaSource) -> bool {
        self.owners.get(&source.connection).is_some_and(|o| {
            o.member.conversation() == &source.conversation
                && o.presence.session() == &source.session
                && o.member.participant() == &source.participant
                && o.member.epoch() == source.membership_epoch
                && o.connection.connection() == &source.connection
                && o.connection.generation() == source.connection_generation
        })
    }
}
impl HandoffFinalCurrent for Current<'_> {
    fn peer_cut_publication(
        &self,
    ) -> rvoip_core::staged_streams::ControlResult<
        Option<rvoip_core::orchestrator::participant_control::PeerCutPublication>,
    > {
        #[cfg(feature = "test-support")]
        self.i.policy.switch_faults.inside()?;
        if !self.parties.ended()
            && self.public_rtp.is_current()
            && self.private_exit.as_ref().is_none_or(|exit| exit.current())
            && self.i.read.current()
            && !self.i.cancel.is_cancelled()
        {
            Ok(Some(self.public_rtp.publication()))
        } else {
            Err(StreamControlError::Authority)
        }
    }

    fn is_current(
        &self,
        scope: &ParticipantHandoffScope<'_>,
        attempt: ManagedAttemptBinding<'_>,
    ) -> bool {
        self.current(attempt) && self.i.final_role_scope_current(scope).is_ok()
    }
    fn media_is_current(
        &self,
        controller: &Arc<StreamController>,
        scope: &MediaScope<'_>,
        intent: &MediaControlIntent<'_>,
        attempt: ManagedAttemptBinding<'_>,
    ) -> bool {
        self.current(attempt)
            && self.intent(intent)
            && matches!(scope.purpose, MediaPurpose::Control)
            && self.owners.get(scope.connection).is_some_and(|o| {
                scope.conversation == o.member.conversation()
                    && scope.session == o.presence.session()
            })
            && self.principals.get(scope.connection).is_some_and(|p| {
                rvoip_core::staged_streams::reliable_data::same_credential(scope.principal, p)
            })
            && self
                .bank
                .control_current(scope.connection, controller, None)
    }
    fn source_is_current(
        &self,
        controller: &Arc<StreamController>,
        source: &MediaSource,
        intent: &MediaControlIntent<'_>,
        attempt: ManagedAttemptBinding<'_>,
    ) -> bool {
        self.current(attempt)
            && self.intent(intent)
            && self.owner_matches(source)
            && self.bank.source_current(controller, source, None)
    }
    fn participant_source_is_current(
        &self,
        controller: &Arc<StreamController>,
        source: &MediaParticipantSource,
        intent: &MediaControlIntent<'_>,
        attempt: ManagedAttemptBinding<'_>,
    ) -> bool {
        self.current(attempt)
            && self.intent(intent)
            && self.owners.get(&source.connection).is_some_and(|o| {
                o.member.conversation() == &source.conversation
                    && o.presence.session() == &source.session
                    && o.member.participant() == &source.participant
                    && o.member.identity() == &source.identity
                    && o.member.epoch() == source.membership_epoch
                    && o.member
                        .revalidate_principal(&source.principal, chrono::Utc::now())
                        .is_ok()
            })
            && source.medium == rvoip_core::stream_lifecycle::Medium::Audio
            && self.bank.participant_current(controller, source, None)
    }
}
/// What Core said about the one switch of this attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Switch {
    /// Core was never entered, or answered that it published nothing.
    Unchanged,
    /// Core was entered and has not answered.
    Entered,
    /// Core answered that part of the switch may have happened.
    Possible,
}
impl Switch {
    /// An ended attempt changed nothing only if Core said so, its begin is
    /// certain, and the prepared switch and its resources are gone. Until then
    /// the same object could still switch.
    fn proves_no_effect(self, begin_unknown: bool, retired: bool) -> bool {
        self == Self::Unchanged && !begin_unknown && retired
    }
}
/// Ends the Session when this handoff stops after Core was entered and before
/// anybody knows and has saved what it changed. That covers a worker that
/// panics and a Store that refuses the result for good. A stopping server
/// ends all its Sessions anyway.
pub(super) struct HalfSwitched {
    runtime: Arc<Runtime>,
    session: String,
    switch: Switch,
    saved: std::sync::atomic::AtomicBool,
}
impl HalfSwitched {
    fn new(runtime: &Arc<Runtime>, session: &SessionId) -> Self {
        Self {
            runtime: runtime.clone(),
            session: session.as_str().to_owned(),
            switch: Switch::Unchanged,
            saved: Default::default(),
        }
    }
    /// The Store has what Core changed.
    pub(super) fn saved(&self) {
        self.saved.store(true, std::sync::atomic::Ordering::Release);
    }
}
impl Drop for HalfSwitched {
    fn drop(&mut self) {
        if self.switch == Switch::Unchanged
            || *self.saved.get_mut()
            || self.runtime.stop.is_cancelled()
        {
            return;
        }
        tracing::error!(target: "connect_service::canonical_handoff", session = self.session,
            switch = ?self.switch, "A handoff stopped half way, so its Session ends");
        self.runtime.end_half_switched(&self.session);
    }
}
pub(super) enum Outcome {
    /// Nobody's audio, role or connection changed.
    NotApplied {
        attempt: connect_store::NativeHandoffAttempt,
        error: Error,
    },
    Uncertain {
        attempt: connect_store::NativeHandoffAttempt,
        error: Error,
        half: HalfSwitched,
    },
    Published {
        attempt: connect_store::NativeHandoffAttempt,
        outcome: AudioHandoffOutcome,
        handle: AudioHandoffHandle,
        observed: ObservationCustody,
        cleanup: Result<()>,
        half: HalfSwitched,
    },
}
enum Turn {
    BeforeEntryBusy,
    Still(rvoip_core::orchestrator::participant_control::StillUnpublishedManagedCut),
    Published {
        outcome: AudioHandoffOutcome,
        handle: AudioHandoffHandle,
        observed: ObservationCustody,
        private_exit: Option<Box<dyn rvoip_core::staged_streams::PrivateAudioPublication>>,
    },
    Terminal(Error),
}
fn temporary(error: &Error) -> bool {
    matches!(
        error.code.as_str(),
        "authority-busy" | "storage-unavailable"
    )
}

// Store persists whole seconds. Project the instant first, then conservatively
// round it once and keep the original lease ceiling.
fn handoff_cutoff_epoch(
    wall_now: chrono::DateTime<chrono::Utc>,
    remaining: Duration,
    lease_expires_at: i64,
) -> Result<i64> {
    let remaining = chrono::Duration::from_std(remaining).map_err(|_| Error::forbidden())?;
    let cutoff = wall_now
        .checked_add_signed(remaining)
        .ok_or_else(Error::forbidden)?;
    Ok(cutoff.timestamp().min(lease_expires_at))
}

struct CutTiming {
    entered: tokio::time::Instant,
    deadline: tokio::time::Instant,
    sql_deadline_epoch_s: i64,
    first_wait_after_begin: Option<&'static str>,
    last_wait: Option<(&'static str, &'static str, u64)>,
}

impl CutTiming {
    fn note_wait(&mut self, phase: &'static str, reason: &'static str, started: bool) {
        tracing::debug!(target: "connect_service::handoff_timing", phase, reason, started,
            elapsed_us = self.entered.elapsed().as_micros() as u64,
            "Final handoff turn retried");
        if started {
            self.first_wait_after_begin.get_or_insert(phase);
        }
        let remaining_ms = self
            .deadline
            .saturating_duration_since(tokio::time::Instant::now())
            .as_millis() as u64;
        self.last_wait = Some((phase, reason, remaining_ms));
    }

    fn report(
        &self,
        lease: &connect_store::NativeHandoffLease,
        phase: &'static str,
        error: &Error,
        core_failure: Option<(&'static str, Option<&'static str>, ParticipantControlError)>,
        cleanup_confirmed: bool,
    ) {
        let (record, attempt_id, effect) = lease.attempt_binding();
        let (wait_phase, wait_reason, wait_remaining_ms) = self
            .last_wait
            .map_or((None, None, None), |(phase, reason, remaining)| {
                (Some(phase), Some(reason), Some(remaining))
            });
        tracing::debug!(
            target: "connect_service::canonical_handoff",
            record, attempt = attempt_id, effect, phase, code = %error.code, detail = %error.message,
            final_turn_elapsed_ms = self.entered.elapsed().as_millis() as u64,
            sql_deadline_epoch_s = self.sql_deadline_epoch_s,
            first_wait_after_begin = ?self.first_wait_after_begin,
            ?wait_phase, ?wait_reason, ?wait_remaining_ms, ?core_failure, cleanup_confirmed,
            "Original native handoff returned without a published cut"
        );
    }
}

impl Runtime {
    /// One pause of the final switch between two tries: for the Session role
    /// turn when that refused the try, else for a Store event or the release
    /// of the lock that refused it.
    async fn handoff_pause(
        &self,
        until: tokio::time::Instant,
        cancel: &tokio_util::sync::CancellationToken,
        events: &mut crate::canonical_consultation::MovementWait<'_>,
        roles: &RoleTurns,
    ) -> Result<()> {
        let other = self.managed_cut_metadata_pause(until, cancel, events);
        if roles.pause(until, [&self.stop, cancel], other).await? {
            events.arm()?;
        }
        Ok(())
    }

    /// The Session's turn for one switch, waited for like any other command.
    async fn switch_turn(
        &self,
        record: &str,
        sid: &SessionId,
        base: u64,
        until: tokio::time::Instant,
    ) -> Result<Option<SwitchTurn>> {
        use connect_session_runtime::membership::Refusal;
        // Only an installation without a Session owner has no turns.
        let Some(writer) = self.session_owner.get().and_then(|o| o.membership.get()) else {
            return Ok(None);
        };
        writer
            .switch_turn(record, sid.as_str(), base, until)
            .await
            .map(Some)
            .map_err(|refusal| match refusal {
                Refusal::Unavailable | Refusal::Deadline => {
                    Error::new("authority-busy", "Session is changing")
                }
                other => crate::session_runtime::membership_journal::host::refused(other),
            })
    }

    pub(super) async fn commit_prepared_handoff(
        self: &Arc<Self>,
        sid: &SessionId,
        principal: AuthenticatedPrincipal,
        plan: ManagedAudioHandoffPlan,
        lease: Arc<connect_store::NativeHandoffLease>,
        until: tokio::time::Instant,
        worker_pin: crate::orchestration_owner::effects::HandoffWorkerPin,
        parties: Arc<super::parties::Parties>,
        owner_shadow: Option<Arc<crate::session_runtime::shadow_replace::ShadowReplace>>,
        held_turn: &std::sync::OnceLock<SwitchTurn>,
    ) -> Result<Outcome> {
        if parties.ended() {
            return Err(Error::forbidden());
        }
        let roles = RoleTurns::new(self.role_scopes.session(sid.as_str())?);
        let until_epoch = handoff_cutoff_epoch(
            chrono::Utc::now(),
            until.saturating_duration_since(tokio::time::Instant::now()),
            lease.expires_at(),
        )?;
        let cancel = self.stop.child_token();
        let expected_revision = lease.publication_origin().request().expected_revision;
        // Same original plan and lease survive every effect-free planning retry.
        let mut movement_events =
            crate::canonical_consultation::MovementWait::new(&self.media.store);
        movement_events.arm()?;
        let (facts, proof_expires_at) = loop {
            let result: Result<_> = movement_events
                .turn(async {
                    if cancel.is_cancelled() || tokio::time::Instant::now() >= until {
                        return Err(Error::forbidden());
                    }
                    let store = self.media.store.clone();
                    let lease = lease.clone();
                    // The Store read comes first, so that waiting for it
                    // leaves the Session role free.
                    let read = handoff_store_call("capture_physical_facts", {
                        let worker_pin = worker_pin.clone();
                        move || {
                            let _pin = worker_pin;
                            store.native_handoff_attempt_read_until(&lease, until_epoch)
                        }
                    })
                    .await?;
                    let turn = roles.try_turn()?;
                    if cancel.is_cancelled()
                        || tokio::time::Instant::now() >= until
                        || !read.current()
                    {
                        return Err(Error::forbidden());
                    }
                    let i = HandoffInvocation {
                        policy: self.media.clone(),
                        plan: plan.clone(),
                        read: Arc::new(read),
                        principal: principal.clone(),
                        cancel: cancel.clone(),
                    };
                    let facts = self
                        .core
                        .capture_staged_handoff_cut_facts(
                            sid,
                            principal.clone(),
                            &plan,
                            until,
                            cancel.clone(),
                            &i,
                        )
                        .map_err(|e| {
                            if matches!(
                                e,
                                ParticipantControlError::Media(
                                    StreamControlError::MetadataBusy
                                        | StreamControlError::Backpressure
                                )
                            ) {
                                Error::new("authority-busy", "Handoff planning metadata busy")
                            } else {
                                plan_error(e)
                            }
                        });
                    let proof_expires_at = i.read.expires_at();
                    drop(i);
                    drop(turn);
                    facts.map(|facts| (facts, proof_expires_at))
                })
                .await;
            if let Err(error) = &result {
                tracing::debug!(target: "connect_service::canonical_handoff",
                    record = lease.record_id(), phase = "capture-physical-facts",
                    code = %error.code, "Handoff fact capture refused before Begin");
            }
            match result {
                Ok(facts) => break facts,
                Err(error) if temporary(&error) => {
                    self.handoff_pause(until, &cancel, &mut movement_events, &roles)
                        .await?
                }
                Err(error) => return Err(error),
            }
        };
        let prepared_writer = lease.has_prepared_writer_scopes();
        let until_epoch = if prepared_writer {
            until_epoch.min(proof_expires_at)
        } else {
            until_epoch
        };
        let cut = self
            .core
            .prepare_staged_managed_cut(facts)
            .await
            .inspect_err(|error| {
                tracing::debug!(target: "connect_service::canonical_handoff",
                record = lease.record_id(), phase = "prepare-managed-cut", ?error,
                "Handoff preparation refused before Begin")
            })
            .map_err(plan_error)?;
        let mut publication = publication::Publication::prepare(&lease, &plan, until)?;
        pilot_mark("adapter_prepared");
        let mut turn_resources: Option<FinalTurnResources> = None;
        let mut post = PostCustody::new(self, lease.attempt_binding())?;
        let mut prepared = Some(cut);
        let mut after_unpublished = false;
        let mut half = HalfSwitched::new(self, sid);
        let mut attempt: Option<connect_store::NativeHandoffAttempt> = None;
        let mut timing = CutTiming {
            entered: tokio::time::Instant::now(),
            deadline: until,
            sql_deadline_epoch_s: until_epoch,
            first_wait_after_begin: None,
            last_wait: None,
        };
        let mut movement_events =
            crate::canonical_consultation::MovementWait::new(&self.media.store);
        movement_events.arm()?;
        loop {
            let mut phase = "final-cutoff";
            let mut core_failure = None;
            let step: Result<Turn> = movement_events
                .turn(async {
                    if self.stop.is_cancelled()
                        || cancel.is_cancelled()
                        || tokio::time::Instant::now() >= until
                    {
                        return Err(Error::forbidden());
                    }
                    if after_unpublished {
                        phase = "retry-model-observation";
                        // Availability only, AFTER a genuine same-token Still return.
                        // No grant/role/Writer/bank exists here; full final fences
                        // still decide permission and commit after this hint.
                        let observed = self.observe_managed_retry_model(sid);
                        observed?;
                    }
                    phase = "selected-rtp-requirements";
                    let requirements = prepared
                        .as_ref()
                        .expect("same linear handoff cut")
                        .try_final_handoff_packet_requirements()
                        .map_err(|e| {
                            if matches!(
                                e,
                                StreamControlError::MetadataBusy | StreamControlError::Backpressure
                            ) {
                                Error::new("authority-busy", "Handoff resource metadata busy")
                            } else {
                                Error::forbidden()
                            }
                        })?;
                    // Exact outer owners survive all callback and Writer aliases.
                    phase = "final-resource-bank";
                    let entries = self.media.scene_entries(sid.as_str()).map_err(denied)?;
                    let routes = self.media.select_public_handoff_routes(
                        &entries,
                        &requirements.replacement_rtp_edges,
                        &requirements.replacement_rtp_publishers,
                    )?;
                    let phones = routes.phones();
                    let bank = FinalResourceBank::capture(requirements, |id| {
                        if let Some(phone) = phones.get(id) {
                            return Ok(FinalResourceOwner::RetainedSip(phone.clone()));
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
                            Error::new("authority-busy", "Handoff exact resource witness busy")
                        } else {
                            Error::forbidden()
                        }
                    })?;
                    turn_resources = Some(FinalTurnResources::new(bank, entries));
                    let resources = turn_resources.as_ref().expect("outer exact turn owners");
                    let bank = &resources.bank;
                    let entries = &resources.entries;
                    // Avoid a durable Begin if the Session role is already busy. The
                    // ephemeral guard is never carried across a Store call.
                    phase = "preflight-role-owner";
                    drop(roles.try_turn()?);
                    let wait = connect_store::AuthorityWait::new(
                        until.saturating_duration_since(tokio::time::Instant::now()),
                    );
                    let _cancel_wait = wait.cancel_on_drop();
                    let (read, sealed) = if let Some(original) = attempt.as_ref() {
                        phase = "started-scene-writer";
                        let admission = original.admission();
                        let store = self.media.store.clone();
                        let pin = worker_pin.clone();
                        handoff_store_call("started_scene_and_seal", move || {
                            let _pin = pin;
                            let read =
                                store.try_native_handoff_started_scene_write(&admission, &wait)?;
                            let sealed = routes.seal(&store, &admission, &read);
                            Ok((read, sealed))
                        })
                        .await?
                    } else {
                        // From here to its record the switch keeps the
                        // Session's turn. An end, a leave or a removal that
                        // came first has already stopped it. Nothing of the
                        // Store is held while this waits.
                        phase = "session-turn";
                        let turn = self
                            .switch_turn(lease.record_id(), sid, expected_revision, until)
                            .await?;
                        let read = if prepared_writer {
                            None
                        } else {
                            phase = "pre-begin-scene-read";
                            let store = self.media.store.clone();
                            let source_lease = lease.clone();
                            let pin = worker_pin.clone();
                            Some(
                                handoff_store_call("pre_begin_scene", move || {
                                    let _pin = pin;
                                    store.native_handoff_attempt_read_until(
                                        &source_lease,
                                        until_epoch,
                                    )
                                })
                                .await?,
                            )
                        };
                        let store = self.media.store.clone();
                        let lease = lease.clone();
                        phase = "begin-scene-writer";
                        if cancel.is_cancelled() || tokio::time::Instant::now() >= until {
                            return Err(Error::forbidden());
                        }
                        drop(roles.try_turn()?);
                        // RT-7: a followed handoff's durable Begin waits for the
                        // owner's guarded cut decision (as RT-6 step 4b does for a
                        // replacement). A handoff the owner could not follow is
                        // counted and left to the Store in this first slice.
                        if let Some(shadow) = &owner_shadow {
                            use crate::session_runtime::shadow_replace::Decision;
                            match shadow.decide() {
                                Decision::Cut => {}
                                Decision::NotYet => return Ok(Turn::BeforeEntryBusy),
                                Decision::Refused(_) => {
                                    return Ok(Turn::Terminal(Error::forbidden()))
                                }
                            }
                        }
                        let dispatch = post.begin_dispatch();
                        let begin_cancel = cancel.clone();
                        let begin_parties = parties.clone();
                        let pin = worker_pin.clone();
                        let result = handoff_store_call("begin_and_seal", move || {
                            let _pin = pin;
                            let issue = || {
                                if begin_cancel.is_cancelled()
                                    || begin_parties.ended()
                                    || tokio::time::Instant::now() >= until
                                {
                                    return Err(Error::forbidden());
                                }
                                dispatch.issue()
                            };
                            let began = match read {
                                Some(read) => store.try_begin_native_handoff_with_dispatch(
                                    &lease,
                                    read,
                                    until_epoch,
                                    &wait,
                                    issue,
                                )?,
                                None => store.try_begin_prepared_native_handoff(
                                    &lease,
                                    until_epoch,
                                    &wait,
                                    issue,
                                )?,
                            };
                            Ok(began.map(|(original, read)| {
                                pilot_mark("durable_begin");
                                // Preserve a successful Begin even if sealing reports contention.
                                let sealed = routes.seal(&store, &original.admission(), &read);
                                (original, read, sealed)
                            }))
                        })
                        .await?;
                        post.begin_returned_definite();
                        let Some((original, read, sealed)) = result else {
                            return Ok(Turn::BeforeEntryBusy);
                        };
                        attempt = Some(original);
                        if let Some(turn) = turn {
                            let _ = held_turn.set(turn);
                        }
                        if let Some(shadow) = &owner_shadow {
                            shadow.store_began_commit();
                        }
                        (read, sealed)
                    };
                    phase = "seal-public-rtp";
                    let sealed = sealed?;
                    // From here through Core's synchronous compare-and-publish we
                    // need both authorities. If roles changed during Store admission,
                    // release the Writer immediately and retry only this original.
                    phase = "final-role-owner";
                    if cancel.is_cancelled()
                        || tokio::time::Instant::now() >= until
                        || !read.current()
                    {
                        return Err(Error::forbidden());
                    }
                    let turn = roles.try_turn()?;
                    phase = "final-activation-owners";
                    let i = HandoffInvocation {
                        policy: self.media.clone(),
                        plan: plan.clone(),
                        read: Arc::new(read),
                        principal: principal.clone(),
                        cancel: cancel.clone(),
                    };
                    let binding = attempt
                        .as_ref()
                        .expect("same actual handoff attempt")
                        .attempt_binding();
                    let mut owners = BTreeMap::new();
                    let mut principals = BTreeMap::new();
                    for id in bank.connections() {
                        if let Some(phone) = phones.get(id) {
                            if !phone.is_current()
                                || i.read
                                    .sip(&i.read.context().retained_connection_id)
                                    .is_none_or(|read| !read.current())
                            {
                                return Err(Error::forbidden());
                            }
                            owners.insert(id.clone(), phone.owner.clone());
                            principals.insert(id.clone(), phone.principal.clone());
                            continue;
                        }
                        let entry = entries.get(id).ok_or_else(Error::forbidden)?;
                        let read = i
                            .read
                            .media(entry.origin.connection_id(), None)
                            .ok_or_else(Error::forbidden)?;
                        let owner = entry
                            .owner(read.target(), &entry.principal, false)
                            .map_err(denied)?;
                        owners.insert(
                            id.clone(),
                            entry
                                .activation()
                                .map_err(denied)?
                                .ok_or_else(Error::forbidden)?
                                .current(owner)
                                .map_err(denied)?,
                        );
                        principals.insert(id.clone(), entry.principal.clone());
                    }
                    phase = "stage-private-exit";
                    let private_exit =
                        self.media.stage_private_handoff_exit(&i).map_err(|error| {
                            if matches!(error, StreamControlError::MetadataBusy) {
                                Error::new("authority-busy", "Private handoff exit metadata busy")
                            } else {
                                Error::forbidden()
                            }
                        })?;
                    let release = private_exit
                        .as_ref()
                        .map(|exit| exit.publication())
                        .unwrap_or_default();
                    phase = "stage-public-rtp";
                    let public_rtp = sealed.stage(entries, release)?;
                    let mut current = Current {
                        parties: &parties,
                        i: &i,
                        binding,
                        bank,
                        owners,
                        principals,
                        private_exit,
                        public_rtp,
                    };
                    let conversation =
                        ConversationId::from_string(i.read.context().conversation_id.clone());
                    let scope = ParticipantHandoffScope {
                        conversation: &conversation,
                        session: sid,
                        principal: &principal,
                        plan: &plan,
                    };
                    phase = "final-role-grant";
                    let authority = i.current(&scope).map_err(plan_error)?;
                    phase = "core-managed-cut";
                    // An observer needs a fresh receipt grant. Leaving revokes that
                    // path at the cut and cannot be used to request dual delivery.
                    let observe =
                        plan.media().request().old_disposition == OldHandoffDisposition::Observer;
                    publication.authorize(
                        binding,
                        authority.incoming_may_send_audio
                            && authority.outgoing_may_receive_audio == observe,
                        current.current(ManagedAttemptBinding {
                            record: binding.0,
                            attempt_id: binding.1,
                            effect_id: binding.2,
                        }),
                    )?;
                    let mut commit = || {
                        pilot_mark("physical_enter");
                        half.switch = Switch::Entered;
                        // Hold the real Session model through this one attempt.
                        // Core itself then reports the contention.
                        #[cfg(feature = "test-support")]
                        let held = self
                            .busy_handoff_cuts
                            .fetch_update(
                                std::sync::atomic::Ordering::AcqRel,
                                std::sync::atomic::Ordering::Acquire,
                                |left| left.checked_sub(1),
                            )
                            .ok()
                            .and_then(|_| self.core.session(sid));
                        #[cfg(feature = "test-support")]
                        let _held = held.as_ref().map(|session| session.try_read());
                        pilot_scope("physical_cut", || {
                            self.core.try_commit_prepared_managed_cut(
                                prepared.take().expect("one linear handoff cut"),
                                FinalControlGrant::Handoff {
                                    authority: &authority,
                                    attempt: ManagedAttemptBinding {
                                        record: binding.0,
                                        attempt_id: binding.1,
                                        effect_id: binding.2,
                                    },
                                    held: &i,
                                    current: &current,
                                    cancellation: &cancel,
                                    deadline: until,
                                },
                            )
                        })
                    };
                    let physical = if let Some(reservation) = lease.session_owner_reservation() {
                        let published = |result: &ManagedCutAttempt| {
                            matches!(
                                result,
                                ManagedCutAttempt::Published(ManagedCutPublished::Handoff { .. })
                            )
                        };
                        let result = reservation.with_cut(commit, published)?;
                        if published(&result) {
                            pilot_mark("rust_session_owner_published");
                        }
                        result
                    } else {
                        commit()
                    };
                    let result = match physical {
                        ManagedCutAttempt::StillUnpublished(same) => {
                            half.switch = Switch::Unchanged;
                            Turn::Still(same)
                        }
                        ManagedCutAttempt::Published(ManagedCutPublished::Handoff {
                            outcome,
                            handle,
                            post: obligation,
                        }) => {
                            pilot_mark("physical_published");
                            post.install(obligation);
                            let observed = post.observe(ObservedCut::Handoff {
                                outcome: outcome.clone(),
                                handle: handle.clone(),
                            });
                            Turn::Published {
                                outcome,
                                handle,
                                observed,
                                private_exit: current.private_exit.take(),
                            }
                        }
                        ManagedCutAttempt::Published(ManagedCutPublished::Replacement {
                            outcome,
                            handle,
                            post: obligation,
                        }) => {
                            post.install(obligation);
                            let _observed =
                                post.observe(ObservedCut::Replacement { outcome, handle });
                            Turn::Terminal(Error::storage())
                        }
                        ManagedCutAttempt::Refused {
                            error,
                            post: obligation,
                        } => {
                            half.switch = Switch::Unchanged;
                            core_failure = Some(("refused", obligation.failure_boundary(), error));
                            post.install(obligation);
                            Turn::Terminal(Error::forbidden())
                        }
                        ManagedCutAttempt::EffectPossible {
                            error,
                            post: obligation,
                        } => {
                            half.switch = Switch::Possible;
                            core_failure =
                                Some(("effect-possible", obligation.failure_boundary(), error));
                            post.install(obligation);
                            Turn::Terminal(Error::forbidden())
                        }
                    };
                    drop(current);
                    drop(authority);
                    drop(i);
                    drop(turn);
                    Ok(result)
                })
                .await;
            let begin_unknown = post.begin_is_unconfirmed();
            let terminal = begin_unknown
                || matches!(&step, Ok(Turn::Published { .. }) | Ok(Turn::Terminal(_)))
                || step.as_ref().is_err_and(|error| !temporary(error));
            if !terminal {
                drop(turn_resources.take());
            }
            match step {
                Ok(Turn::Still(same)) => {
                    let reason = match same.reason() {
                        StreamControlError::MetadataBusy => "metadata-busy",
                        StreamControlError::Backpressure => "backpressure",
                        _ => "unexpected-unpublished-reason",
                    };
                    timing.note_wait(phase, reason, attempt.is_some());
                    prepared = Some(same.into_prepared());
                    after_unpublished = true;
                }
                Ok(Turn::BeforeEntryBusy) => {
                    timing.note_wait(phase, "authority-busy", attempt.is_some())
                }
                Ok(Turn::Published {
                    outcome,
                    handle,
                    observed,
                    private_exit,
                }) => {
                    let observer = post.release();
                    drop(turn_resources.take());
                    // Core already switched visibility. Retire the old private
                    // registry entry after releasing the Writer and Session role.
                    let retired = if let Some(exit) = private_exit {
                        let pin = worker_pin.clone();
                        crate::runtime_retention::spawn_blocking(
                            crate::runtime_retention::Kind::NativeRetirement,
                            move || {
                                let _pin = pin;
                                drop(exit);
                            },
                        )
                        .await
                        .map_err(|_| Error::storage())
                    } else {
                        Ok(())
                    };
                    let cleanup = observer.wait().await.and(retired);
                    return Ok(Outcome::Published {
                        attempt: attempt.take().expect("actual published handoff"),
                        outcome,
                        handle,
                        observed,
                        cleanup,
                        half,
                    });
                }
                result => {
                    let error = match result {
                        Ok(Turn::Terminal(error)) | Err(error) => error,
                        _ => unreachable!(),
                    };
                    let error = if begin_unknown {
                        Error::new("reconciliation-required","Original Store begin outcome is uncertain; same IDs retained without retry")
                    } else {
                        error
                    };
                    if temporary(&error) {
                        let code = if error.code == "authority-busy" {
                            "authority-busy"
                        } else {
                            "storage-unavailable"
                        };
                        timing.note_wait(phase, code, attempt.is_some());
                    }
                    if !begin_unknown
                        && temporary(&error)
                        && prepared.is_some()
                        && self
                            .handoff_pause(until, &cancel, &mut movement_events, &roles)
                            .await
                            .is_ok()
                    {
                        continue;
                    }
                    let observer = post.release();
                    drop(turn_resources.take());
                    drop(prepared.take());
                    let cleanup_confirmed = observer.wait().await.is_ok();
                    timing.report(&lease, phase, &error, core_failure, cleanup_confirmed);
                    let Some(attempt) = attempt.take() else {
                        return Err(error);
                    };
                    return Ok(
                        if half
                            .switch
                            .proves_no_effect(begin_unknown, cleanup_confirmed)
                        {
                            Outcome::NotApplied { attempt, error }
                        } else {
                            Outcome::Uncertain {
                                attempt,
                                error,
                                half,
                            }
                        },
                    );
                }
            }
            if let Err(error) = self
                .handoff_pause(until, &cancel, &mut movement_events, &roles)
                .await
            {
                let observer = post.release();
                drop(turn_resources.take());
                drop(prepared.take());
                let cleanup_confirmed = observer.wait().await.is_ok();
                timing.report(
                    &lease,
                    "retry-cutoff",
                    &error,
                    core_failure,
                    cleanup_confirmed,
                );
                let Some(attempt) = attempt.take() else {
                    return Err(error);
                };
                return Ok(
                    if half
                        .switch
                        .proves_no_effect(begin_unknown, cleanup_confirmed)
                    {
                        Outcome::NotApplied { attempt, error }
                    } else {
                        Outcome::Uncertain {
                            attempt,
                            error,
                            half,
                        }
                    },
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_finished_switch_that_core_never_published_proves_no_effect() {
        assert!(Switch::Unchanged.proves_no_effect(false, true));
        // The begin may still commit, or the same prepared switch still act.
        assert!(!Switch::Unchanged.proves_no_effect(true, true));
        assert!(!Switch::Unchanged.proves_no_effect(false, false));
        for unclear in [Switch::Entered, Switch::Possible] {
            assert!(!unclear.proves_no_effect(false, true), "{unclear:?}");
        }
    }

    #[test]
    fn native_handoff_clock_projection_keeps_crossed_second_and_original_lease_ceiling() {
        let wall = chrono::DateTime::from_timestamp(100, 800_000_000).unwrap();
        let remaining = Duration::from_millis(4_999);
        assert_eq!(handoff_cutoff_epoch(wall, remaining, 130).unwrap(), 105);
        let later = chrono::DateTime::from_timestamp(101, 900_000_000).unwrap();
        assert_eq!(
            handoff_cutoff_epoch(later, Duration::from_millis(3_899), 130).unwrap(),
            105
        );
        assert_eq!(handoff_cutoff_epoch(wall, remaining, 103).unwrap(), 103);
        assert_eq!(
            handoff_cutoff_epoch(wall, Duration::ZERO, 130).unwrap(),
            100
        );
        assert_eq!(
            handoff_cutoff_epoch(wall, Duration::from_millis(100), 130).unwrap(),
            100
        );
    }
}
