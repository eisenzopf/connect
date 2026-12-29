//! One tracked custodian handles an offer through final physical release.
use super::*;
use rvoip_core::staged_streams::metadata_release;

impl Runtime {
    pub(super) async fn native_worker(
        self: Arc<Self>,
        a: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        credential: String,
        tx: tokio::sync::oneshot::Sender<Result<Reply>>,
        registration: Option<&workers::Registration>,
    ) -> Result<()> {
        let cancellation = registration.map(workers::Registration::cancellation);
        if let Some(marker) = a.envelope().original()["payload"].get("replacement_preparation") {
            let outcome = match target::classify(marker) {
                Ok(target::Step::Allocate) => {
                    tokio::task::spawn_blocking(move || self.allocate_session_target(&a, &physical))
                        .await
                        .map_err(|_| Error::storage())
                        .and_then(|r| r)
                }
                Ok(target::Step::Media) => {
                    let original: OriginalWorker<'_, ()> =
                        Box::pin(self.session_target_worker(a, physical, tx));
                    return original.await;
                }
                Ok(target::Step::VideoReady) => self.session_public_video_ready(&a, &physical),
                Ok(target::Step::Ready) => self.session_target_ready(&a, &physical),
                Err(error) => Err(error),
            };
            let _ = tx.send(outcome);
            return Ok(());
        }
        if registration.is_none() {
            // A movement has closed this exact lane. Never reserve new work
            // or invoke a different preparation owner on a late replay.
            let result = Running::closed_replay(&self, &a, &physical, &credential).await;
            let _ = tx.send(result);
            return Ok(());
        }
        if physical.binding.transport() == rvoip_core::Transport::WebSocket {
            // The registration can cancel exactly this preparation.
            let operation_stop = cancellation.as_ref().unwrap_or(&self.stop).child_token();
            let original: OriginalWorker<'_, ()> =
                Box::pin(self.webrtc_worker(a, physical, credential, tx, operation_stop));
            return original.await;
        }
        let native = match self.native_adapter(physical.binding.transport()) {
            Ok(native) => native,
            Err(error) => {
                let _ = tx.send(Err(error));
                return Ok(());
            }
        };
        let mut lease = None;
        let mut stage = "source";
        let invocation_stop = a.invocation_cancellation();
        let session = a.envelope().scope(Scope::Session).map(str::to_owned);
        // The controller may cancel just this invocation. Never propagate
        // that decision into a sibling worker with the same connection ID.
        let operation_stop = cancellation.as_ref().unwrap_or(&self.stop).child_token();
        let outcome = {
            let mut negotiation: OriginalWorker<'_, Reply> = Box::pin(self.native_start(
                a,
                physical.clone(),
                &credential,
                &mut lease,
                &mut stage,
                registration,
                &invocation_stop,
                operation_stop.clone(),
            ));
            tokio::select! {
                    biased;
                    _ = operation_stop.cancelled() => {
                        invocation_stop.cancel();
                        // Retain and join the original preparation/Store call;
                        // cancellation cannot detach a late activation grant.
                        let _ = negotiation.await;
                        Err(Error::new("cancelled", "Native offer worker was cancelled"))
                    },
                    result = &mut negotiation => result,
            }
        };
        // A replacement consumes a pending negotiation under its lane lock.
        // Its original signed request must receive the correlated rejection.
        // Ordinary caller cancellation instead settles via operation status.
        let outcome = match outcome {
            Err(_) if registration.is_some_and(workers::Registration::claimed_for_move) => {
                Err(Error::new(
                    "offer-replaced",
                    "Provisional offer selected for replacement",
                ))
            }
            result => result,
        };
        if let Err(error) = &outcome {
            tracing::debug!(stage,code = %error.code, "Native offer did not complete");
        }

        let succeeded = outcome.is_ok();
        let end_custody = lease.as_ref().and_then(|offer| {
            if !matches!(&offer.lease, Attempt::Session(_)) {
                return None;
            }
            offer
                .retirement
                .clone()
                .map(crate::canonical_native_streams::end::Custody)
        });
        // Correlate a newly issued public lease with its Core incarnation
        // once on the control path. Neither the wire result nor the journal
        // can expose or restore process-local routing identities.
        if succeeded {
            if let Some(Attempt::Session(running)) = lease.as_ref().map(|offer| &offer.lease) {
                let origin = running.lease.origin();
                tracing::debug!(
                    target: "connect_service::native_offer_custody",
                    record = origin.offer_record_id(),
                    connection = origin.connection_id(),
                    runtime_connection = origin.runtime_connection_id(),
                    "Public native offer acquired its physical binding"
                );
            }
        }
        let _ = tx.send(outcome);
        // The person has their result before the call moves to their device.
        let answered = registration.and_then(workers::Registration::answered);
        match answered {
            Some(original) if succeeded => self.switch_to_consultant(original),
            Some(original) => self.end_unanswered(original, "private-leg-failed"),
            None => {}
        }
        // No idle original command/reader survives negotiation or durable commit.
        let Some(OfferCustody {
            lease,
            retirement: retirement_notice,
            mut transport,
        }) = lease
        else {
            return Ok(());
        };
        let id = ConnectionId::from_string(lease.runtime_id().to_owned());
        let mut cleanup_cutoff = None;
        let mut explicit_end = None;
        if succeeded {
            let cancel = if matches!(&lease, Attempt::Session(_)) {
                Some(&operation_stop)
            } else {
                cancellation.as_ref()
            };
            loop {
                self.follow_native_offer(
                    &native,
                    &id,
                    &physical,
                    cancel,
                    retirement_notice.as_ref(),
                )
                .await;
                self.check_custodian_stop_deadline(&mut cleanup_cutoff)?;
                let Some(mut claim) = end_custody.as_ref().and_then(|c| c.0.end.take()) else {
                    break;
                };
                if !native.is_connection_live(&id)
                    || cancel.is_some_and(|stop| stop.is_cancelled())
                    || claim.begin(&self, &physical).is_err()
                {
                    continue;
                }
                if self
                    .core
                    .end_connection(id.clone(), rvoip_core::adapter::EndReason::Normal)
                    .await
                    .is_ok()
                {
                    explicit_end = Some(claim);
                    break;
                }
                // A rejected/ambiguous call never becomes a positive End
                // receipt. Retain an existing live physical owner until
                // an independent lifetime or shutdown signal.
            }
        }
        drop(end_custody);
        // Actual end is scoped to this Core route. An unconfirmed drain keeps
        // custody/quota; no other Connection or the physical peer is closed.
        let mut end_refusal_logged = false;
        let mut retirement_attempt = 0_u64;
        let mut cleanup = custody::Cleanup::new(
            offer_deadline(lease.expires_at(), Instant::now(), chrono::Utc::now()).ok(),
        );
        loop {
            self.check_custodian_stop_deadline(&mut cleanup_cutoff)?;
            // Arm before checking the current owner. Removal is latched by
            // the exact adapter route. Neither peer EOF nor a controller
            // response by itself proves absence across all adapters.
            let removed = native.route_removal(&id);
            let peer_live = !physical.lifetime.is_cancelled();
            let mut changed = retirement_notice
                .as_ref()
                .map(|ours| Box::pin(ours.changed.notified()));
            if let Some(signal) = &mut changed {
                signal.as_mut().enable();
            }
            let mut blocked = metadata_release::Refused::default();
            let mut uncertain = false;
            if explicit_end.is_none()
                && native.is_connection_live(&id)
                && retirement_notice.as_ref().is_some_and(|ours| {
                    self.media
                        .entry(&id)
                        .is_ok_and(|current| Arc::ptr_eq(ours, &current.physical_retirement))
                })
            {
                let (ended, refused) = metadata_release::recording_async(
                    self.core
                        .end_connection(id.clone(), rvoip_core::adapter::EndReason::Normal),
                )
                .await;
                if let Err(error) = ended {
                    uncertain = refused.is_empty();
                    blocked = refused;
                    if !end_refusal_logged {
                        tracing::debug!(stage = "core-end-first-refusal", connection = %id,
                            error = %error, "Native offer cleanup stage");
                        end_refusal_logged = true;
                    }
                }
            }
            // Core and the transport already removed this original route.
            // When its exact SIP successor is playing, keep its participant's
            // joined appearance until the known movement projects or terminates.
            if !self.stop.is_cancelled() && !native.is_connection_live(&id) {
                if let Some(original) = &retirement_notice {
                    original.before_detach(&self.stop).await;
                    self.check_custodian_stop_deadline(&mut cleanup_cutoff)?;
                }
                if let (Attempt::Private(private), Some(session)) = (&lease, session.as_deref()) {
                    if let Some(projection) = self
                        .media
                        .pending_telephone_projection_for(session, private)
                    {
                        retirement::await_projection_or_stop(&projection, &self.stop).await;
                        self.check_custodian_stop_deadline(&mut cleanup_cutoff)?;
                    }
                }
            }
            let absent = Absent {
                natives: self.media_adapters(),
                id: id.clone(),
                generation: match &lease {
                    Attempt::Session(operation) => operation.lease.origin().generation(),
                    Attempt::Private(original) => original.generation(),
                },
            };
            if absent.observe().is_ok() {
                break;
            }
            let progress = async {
                tokio::select! {
                    _ = custody::wait_for(removed) => {},
                    _ = custody::wait_for(changed) => {},
                    _ = physical.lifetime.cancelled(), if peer_live => {},
                    _ = blocked.released() => {},
                }
            };
            cleanup
                .wait(progress, uncertain, &self.stop, cleanup_cutoff)
                .await;
        }
        if let Some(original) = answered.filter(|_| succeeded) {
            self.end_unanswered(original, "private-leg-ended");
        }
        // From here on only metadata may be retried. In particular, a busy
        // writer can never reissue a Core end or detach another incarnation.
        if let Attempt::Session(operation) = &lease {
            let (fact, settlement) = transport
                .take()
                .map(|offer| offer.released(&self))
                .transpose()?
                .unwrap_or_default();
            // After confirmed absence on every adapter and release of the
            // exact negotiation, a lost peer is no longer on this call.
            // A consultation can be reserving while its writer holds the
            // journal. It must see the departure before that writer returns.
            // Neither EOF alone nor a pending explicit End proves release.
            if succeeded && fact.is_some() && explicit_end.is_none() && !self.stop.is_cancelled() {
                if let Some(original) = &retirement_notice {
                    self.media.project_released_peer(&id, original);
                }
            }
            let command = explicit_end.as_ref().map(|claim| claim.deadline());
            operation.released(&self, fact.as_ref(), command).await?;
            if let Some(notice) = &retirement_notice {
                notice.committed();
            }
            if let (Some(claim), Some(fact)) = (explicit_end.take(), fact) {
                claim.released(fact);
            }
            if let Some(held) = settlement {
                held.committed();
            }
        }
        if let Attempt::Private(lease) = &lease {
            loop {
                self.check_custodian_stop_deadline(&mut cleanup_cutoff)?;
                // Cleanup takes current authority fences and may wait behind a live
                // command's reader. Blocking this executor prevents that command's
                // reply from releasing its reader, starving unrelated peers too.
                // The tracked native worker awaits each bounded Store attempt and
                // retains its exact opaque lease until actual cleanup is settled.
                let store = self.media.store.clone();
                let natives = self.media_adapters();
                let retired = id.clone();
                let attempt = lease.clone();
                let budget = Duration::from_millis(500);
                let remaining = cleanup_cutoff
                    .map(|cutoff| cutoff.saturating_duration_since(Instant::now()))
                    .unwrap_or(budget);
                // Queueing for a blocking worker consumes this same attempt's
                // budget, narrowed by the original runtime-stop cutoff if present.
                let wait = connect_store::AuthorityWait::new(remaining.min(budget));
                retirement_attempt = retirement_attempt.saturating_add(1);
                // Control-plane diagnostics only. Elapsed includes blocking-pool
                // queueing and the same original Store attempt, never a new budget.
                let retirement_began = tracing::enabled!(tracing::Level::DEBUG).then(Instant::now);
                let settled = crate::runtime_retention::spawn_blocking(
                    crate::runtime_retention::Kind::NativeRetirement,
                    move || {
                        let absent = Absent {
                            natives,
                            id: retired,
                            generation: attempt.generation(),
                        };
                        // The original SQL/authority attempt must have a chance to
                        // finish while current snapshot readers overlap. The one wait
                        // remains bounded through every metadata admission, and never
                        // replays Core termination or waits on a SQLite busy timeout.
                        let mut wake = connect_store::NativeRecoveryWait::default();
                        let result = store.settle_native_offer_cleanup_recovering(
                            &attempt, &absent, &wait, &mut wake,
                        );
                        (result, wake)
                    },
                )
                .await;
                match settled {
                    Ok((Ok(()), _)) => {
                        if let Some(notice) = &retirement_notice {
                            notice.committed();
                        }
                        tracing::debug!(
                            stage = "durable-retirement-recorded",
                            connection = %id,
                            retirement_attempt,
                            elapsed_us = retirement_began.map(|began| began.elapsed().as_micros()),
                            "Native offer cleanup stage"
                        );
                        break;
                    }
                    Ok((Err(error), wake)) => {
                        tracing::debug!(stage="durable-retirement-retry", connection=%id,
                            retirement_attempt,
                            elapsed_us=retirement_began.map(|began| began.elapsed().as_micros()),
                            code=%error.code, detail=%error.message, "Native offer cleanup stage");
                        cleanup
                            .failed_write(error, wake, &self.stop, cleanup_cutoff)
                            .await?;
                    }
                    Err(_) => {
                        tracing::debug!(
                            stage = "durable-retirement-join",
                            connection = %id,
                            retirement_attempt,
                            elapsed_us = retirement_began.map(|began| began.elapsed().as_micros()),
                            code = "join-error",
                            "Native offer cleanup stage"
                        );
                        return Err(Error::storage());
                    }
                }
            }
        }
        if let Some(ours) = retirement_notice {
            self.media.remove_physical(&id, &ours);
        }
        Ok(())
    }
}
