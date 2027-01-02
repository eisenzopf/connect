//! Custody of one native switch from the issued Session token through
//! physical publication and installation. No task can send a second cut
//! because it lost an answer to the first.
use super::{owner_cut::Unprepared, owner_move::NativeMove, owner_turn::Outcome, *};
use crate::session_runtime::{replace::ProjectionResult, replace_wiring::ServiceReplacer};
use connect_session_runtime::{CutOutcome, CutPlan};
use rvoip_core::orchestrator::participant_control::ManagedCutPostCompletion;
use std::sync::atomic::Ordering;

type Settlement = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

struct PublishedMove {
    root: Arc<NativeMove>,
    draining: Option<ManagedCutPostCompletion>,
    settlement: Option<Settlement>,
}

struct Completion {
    owner: Arc<ServiceReplacer>,
    root: Arc<NativeMove>,
    plan: CutPlan,
    possible: bool,
    answered: bool,
    /// The Session decides again and may dispatch another cut of this move.
    again: bool,
}

impl Drop for Completion {
    fn drop(&mut self) {
        if self.again {
            return;
        }
        // A lost physical reply ends private preparation, but the exact
        // target must stay subscribed until that cut has a definite owner.
        self.root.watch.end_preparation();
        if self.answered {
            return;
        }
        let root = &self.root;
        let owner = self.owner.owner();
        let attempt = &self.plan.attempt;
        if self.possible {
            self.owner
                .complete_cut(root.slot, attempt, CutOutcome::Uncertain);
            return;
        }
        // Definite pre-publication refusal. Close only this issued attempt
        // and abandon the inaccessible preparation in the same owner turn.
        let now = owner.now();
        let _ = owner.turn(root.slot, |session| {
            let Ok(mut effects) = session.complete_cut(attempt, CutOutcome::Unpublished, now)
            else {
                return ((), vec![]);
            };
            effects.extend(session.prepare_refused(&attempt.original));
            ((), effects)
        });
    }
}

impl Completion {
    // Return custody only for a known physical move. Dropping this
    // invocation releases the incumbent's projection guard. Only the
    // exact successor registration may stay pinned during settlement.
    async fn run(mut self) -> Option<PublishedMove> {
        let moved = self.attempt().await;
        if moved.is_none() && !self.possible && !self.answered && !self.again {
            self.plan_again_if_changed().await;
        }
        moved
    }

    /// Core has published nothing. If somebody else in the call changed since
    /// the plan was made, the Session may issue another one. That change is the
    /// only reason, and the operation keeps its original deadline.
    async fn plan_again_if_changed(&mut self) {
        let Ok(runtime) = self.root.current() else {
            return;
        };
        if self.root.others_changed(&runtime).await {
            self.issue_again(&runtime, None).await;
        }
    }

    async fn issue_again(
        &mut self,
        runtime: &crate::canonical_runtime::Runtime,
        behind: Option<Arc<Connection>>,
    ) {
        let owner = self.owner.owner();
        let Some(retry) = self.root.plan_again(owner, &self.plan) else {
            tracing::warn!(stage = "plan-again", "The Session no longer holds this cut");
            return;
        };
        // The attempt is closed as not made. A selection reaches the Session
        // only while no cut is in flight.
        self.answered = true;
        if !retry {
            return;
        }
        if let Some(person) = behind {
            if !self.root.catch_up(runtime, &person).await {
                self.root.refuse_preparation(owner);
                return;
            }
        }
        self.again = true;
        self.root.reconsider(owner);
    }

    async fn attempt(&mut self) -> Option<PublishedMove> {
        let root = self.root.clone();
        let root = &root;
        #[cfg(feature = "test-support")]
        root.listens_on_for_test();
        let prepared = match root.prepare_cut(&self.plan).await {
            Ok(prepared) => prepared,
            Err(Unprepared::Behind(person)) => {
                if let Ok(runtime) = root.current() {
                    self.issue_again(&runtime, Some(person)).await;
                }
                return None;
            }
            Err(Unprepared::Refused) => {
                tracing::warn!(stage = "private-preparation", "Replacement cut refused");
                return None;
            }
        };
        self.plan = prepared.issued.clone();
        let Ok(successor) = prepared.successor() else {
            tracing::warn!(stage = "successor", "Replacement cut refused");
            return None;
        };
        let runtime = prepared.runtime.clone();
        // Reserve capacity before issuing an external attempt. No registry
        // guard crosses an await or the physical cut.
        let slot = if root.source.phone().is_some() {
            match root
                .when_available(&prepared.cancel, || {
                    Ok(runtime.media.reserve_takeback(&root.candidate)?)
                })
                .await
            {
                Ok(slot) => Some(slot),
                Err(_) => return None,
            }
        } else {
            None
        };
        let attempt = &self.plan.attempt.clone();
        // Core may close OLD inside commit. Protect only its Session
        // entry until we project the answer, never its physical route.
        let Some(_projection) = root.source.physical_retirement.before_projection() else {
            tracing::warn!(stage = "incumbent-retirement", "Replacement cut refused");
            return None;
        };
        let Some((accepted, external)) = self.owner.begin_native(root, attempt).await else {
            tracing::warn!(stage = "external-attempt", "Replacement cut refused");
            return None;
        };
        #[cfg(feature = "test-support")]
        if self
            .owner
            .refuse_native_send_for_test(&accepted.record_id, root.deadline)
            .await
        {
            return None;
        }
        #[cfg(feature = "test-support")]
        if runtime
            .media
            .check_replacement_adoption_fault_for_test(&accepted.record_id)
            .is_err()
        {
            // The exact attempt is issued, but Core has never received it.
            // Drop must settle it as unpublished and release preparation.
            return None;
        }
        self.possible = true;
        let outcome = prepared
            .commit(&self.plan, &successor.entry, &accepted.record_id, &external)
            .await;
        let (mut published, draining) = match outcome {
            Ok((Outcome::Moved(moved), draining)) => (moved, draining),
            Ok((Outcome::Uncertain, _)) => return None,
            Ok((Outcome::Unpublished, _)) => {
                self.possible = false;
                return None;
            }
            Err(_) => {
                tracing::warn!(stage = "pre-publication", "Replacement cut refused");
                self.possible = false;
                return None;
            }
        };

        let moved = |settlement| {
            Some(PublishedMove {
                root: root.clone(),
                draining,
                settlement,
            })
        };
        if let Some(overlap) = root.video.as_ref().and_then(|v| v.overlap()) {
            runtime.receiver_drains.follow(overlap.control());
            if !self
                .owner
                .owner()
                .bind_video_drain(root.slot, attempt, overlap.until)
            {
                runtime.retirement_failed.store(true, Ordering::Release);
                runtime.stop.cancel();
                self.owner
                    .unobserved_publication(root.slot, &self.plan, &successor.id);
                self.answered = true;
                return moved(None);
            }
        }
        // Capture the physical result before any delayed projection. No
        // later absence can reconstruct this witness or justify a retry.
        let observed = root.observation(&published, &successor.entry.origin);
        // Asked for now: the end of the move takes its entry away.
        let over = runtime
            .replacer
            .get()
            .and_then(|replacer| replacer.saved_move(&root.original));
        // The new device is confirmed gone after the switch, and the old one
        // went with the switch. The move serves nobody any more, whether or
        // not its stop could be recorded. The programme of the person beside
        // it ends, as after a saved move whose other device ended, and the
        // people who stay are heard on their ordinary routes again. Those
        // routes make every check of their own.
        let gone = move |device: &super::Connection| {
            device.physical_retirement.detach();
            if let Some(over) = &over {
                over.store(true, Ordering::Release);
            }
        };
        #[cfg(feature = "test-support")]
        runtime
            .media
            .await_cut_successor_for_test(
                &accepted.record_id,
                &successor.entry,
                false,
                root,
                &runtime.stop,
            )
            .await;

        let unobserved = |stage: &'static str| {
            runtime.retirement_failed.store(true, Ordering::Release);
            tracing::warn!(stage, "Replacement publication could not be sealed");
            self.owner
                .unobserved_publication(root.slot, &self.plan, &successor.id);
        };
        let Ok(mut physical) = observed else {
            unobserved("observation");
            self.answered = true;
            return moved(None);
        };
        // Hold the same incarnation for public and private successors. The
        // custodian can still deny packets, close the driver and report its
        // physical join. Only removal of this Arc waits for projection.
        let target_guard = successor.entry.physical_retirement.before_projection();
        let installation = if target_guard.is_some() {
            successor.install(&runtime, root, &published, slot)
        } else {
            drop(slot);
            Err(connect_protocol::Error::forbidden())
        };
        published.phone_goes_on();
        let installed = installation.is_ok();
        if let Ok(witness) = installation {
            #[cfg(feature = "test-support")]
            runtime
                .media
                .await_cut_successor_for_test(
                    &accepted.record_id,
                    &successor.entry,
                    true,
                    root,
                    &runtime.stop,
                )
                .await;
            let receipt = physical.to_string();
            let (answer, confirmed) = tokio::sync::oneshot::channel();
            let result = successor
                .publish_installed(root, &runtime.media, answer, |pin| {
                    self.owner.publish_installed(
                        root.slot,
                        attempt,
                        receipt,
                        Some(pin),
                        || successor.custody_current(root),
                        |session| successor.project(self.owner.owner(), root, session, &published),
                    )
                })
                .await;
            match result {
                ProjectionResult::Sealed => {
                    // CO-R046: the physical switch and current owner fence
                    // authorize release even when the terminal writer is busy.
                    if let Some(video) = root.video.as_ref().filter(|v| v.requires_public()) {
                        if video.publish_release(root, &external.id).is_err() {
                            runtime.retirement_failed.store(true, Ordering::Release);
                        }
                    }
                    let owner = self.owner.clone();
                    let original = attempt.original.clone();
                    let movement = root.clone();
                    let settlement: Settlement = Box::pin(async move {
                        // Keep exactly this incarnation registered for the
                        // answer. A late refusal after the preparation deadline
                        // still has to resolve this original durable attempt.
                        let _custody = target_guard;
                        let root = &movement;
                        tokio::select! {
                            biased;
                            answer = confirmed => if !matches!(answer, Ok(false)) {
                                if matches!(answer, Ok(true)) {
                                    // This closed publication links the public operation to
                                    // its physical sender. It never grants or delays media.
                                    if let Some(bindings) = witness {
                                        use crate::canonical_media::source_binding_witness::{emit, Phase};
                                        emit(&successor.entry.origin, &bindings, &root.operation, Phase::ReplacementPublished);
                                    }
                                    // Only the saved result proves the new
                                    // device's own rights. One that is already
                                    // gone has nothing left to announce.
                                    if let Some(started) = root.started.get() {
                                        if let Err(error) = started.lifecycle.announce() {
                                            tracing::debug!(code = %error.code, "Moved device ended before its notices");
                                        }
                                    }
                                    root.hand_over_others(&runtime).await;
                                }
                                return;
                            },
                            _ = runtime.stop.cancelled() => return,
                        }
                        let stopped = successor
                            .stopped_after_loss(&runtime, root, &published, true, true)
                            .await;
                        let historical = stopped.then(|| {
                            physical["activation_state"] = "stopped".into();
                            physical["readiness"] = serde_json::Value::Null;
                            physical["retired_connection_ids"] = serde_json::json!([
                                root.source.origin.connection_id(),
                                successor.entry.origin.connection_id()
                            ]);
                            physical.to_string()
                        });
                        if !owner.settle_unpublished_target(
                            root.slot,
                            &original,
                            &accepted,
                            &successor.id,
                            successor.entry.registered_attachment().map(Arc::as_ref),
                            historical,
                        ) {
                            runtime.retirement_failed.store(true, Ordering::Release);
                        }
                        if stopped {
                            gone(&successor.entry);
                            root.hand_over_others(&runtime).await;
                        }
                    });
                    self.answered = true;
                    return moved(Some(settlement));
                }
                ProjectionResult::Unobserved | ProjectionResult::AppliedWithoutSeal => {
                    unobserved("projection");
                    self.answered = true;
                    return moved(None);
                }
                // The owner's cut is still in flight. Settle exactly the
                // captured observation only after confirmed physical absence.
                ProjectionResult::CustodyLost => {}
            }
        }

        if !successor
            .stopped_after_loss(&runtime, root, &published, installed, false)
            .await
        {
            unobserved("installation");
            self.answered = true;
            return moved(None);
        }
        physical["activation_state"] = "stopped".into();
        physical["readiness"] = serde_json::Value::Null;
        physical["retired_connection_ids"] = serde_json::json!([
            root.source.origin.connection_id(),
            successor.entry.origin.connection_id()
        ]);
        let recorded = self.owner.stopped_publication(
            root.slot,
            &self.plan,
            &successor.id,
            physical.to_string(),
            |session| {
                self.owner.owner().project_stopped_successor(
                    root.slot,
                    session,
                    &successor.id,
                    &root.source.original_view,
                    &successor.entry.original_view,
                    &successor.entry.origin,
                    published.observed.media.receiver_revisions[&root.candidate],
                )
            },
        );
        if !recorded {
            unobserved("retirement");
        }
        gone(&successor.entry);
        root.hand_over_others(&runtime).await;
        self.answered = true;
        moved(None)
    }
}

impl NativeMove {
    pub(crate) fn dispatch_cut(self: Arc<Self>, owner: Arc<ServiceReplacer>, plan: CutPlan) {
        let task = Completion {
            owner,
            root: self.clone(),
            plan,
            possible: false,
            answered: false,
            again: false,
        };
        if let Ok(runtime) = self.current() {
            // A rejected submission drops the same completion guard.
            let host = runtime.clone();
            let attempt = task.plan.attempt.clone();
            let run: std::pin::Pin<
                Box<dyn std::future::Future<Output = Option<PublishedMove>> + Send>,
            > = Box::pin(task.run());
            if let Err(error) = runtime.spawn_native_control(async move {
                let Some(PublishedMove {
                    root: published,
                    draining,
                    settlement,
                }) = run.await
                else {
                    return;
                };
                // A signed takeover can end the drain before terminal SQL.
                // Both jobs remain under this original control worker.
                let cleanup = async move {
                    if let Some(completion) = draining {
                        let overlap = published.video.as_ref().and_then(|v| v.overlap());
                        if let Some(overlap) = &overlap {
                            overlap.wait(&host.stop, &published).await;
                        }
                        // Record the exact end before a slower audience cleanup
                        // can let an unrelated deadline overtake a signed takeover.
                        if let (Some(owner), Some(reason), Some((track, _))) = (
                            host.session_owner.get(),
                            overlap.and_then(|o| o.ended()),
                            published.video_overlap(),
                        ) {
                            owner.finish_video_drain(published.slot, &attempt, reason, track);
                        }
                        if completion.wait().await.is_err() {
                            host.retirement_failed.store(true, Ordering::Release);
                            host.stop.cancel();
                        }
                        host.receiver_drains.release_finished();
                    }
                    published.retire_source().await;
                };
                tokio::join!(cleanup, async move {
                    if let Some(answer) = settlement {
                        answer.await;
                    }
                });
            }) {
                tracing::warn!(code = %error.code, "Native replacement worker refused");
            }
        }
    }
}

#[cfg(feature = "test-support")]
impl NativeMove {
    /// Freeze the receive drain that a browser's ready would have frozen.
    fn listens_on_for_test(&self) {
        use rvoip_core::staged_streams::receive_drain::ReceiveDrainLimit;
        let (Ok(runtime), Some(prepared)) = (self.current(), self.prepared.get()) else {
            return;
        };
        let Some(duration) = runtime.update_probe.listens_on.get().copied() else {
            return;
        };
        if prepared.receive_drain().is_none() {
            let not_after = tokio::time::Instant::now() + duration;
            let limit = ReceiveDrainLimit {
                duration,
                not_after,
            };
            let _ = prepared.freeze_receive_drain(limit);
        }
    }
}
