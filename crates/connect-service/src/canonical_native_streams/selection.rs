//! A public Session owns the only subscription attempt. The adapter
//! performs the actual selection. Retrying settlement never re-enters it.
use super::update::Unchanged;
use super::*;
use crate::canonical_media::streams::{PendingFormats, StreamInvocation};
use crate::canonical_native::{Reply, Saving};
use crate::lock_release;
use connect_protocol::native_streams::SelectionObservation;
use connect_session_runtime::connection::OfferOutcome;
use control::{Armed, Start};
use engine::Engine;
use rvoip_core::staged_streams::metadata_release;
use rvoip_uctp::v2::{
    auth_dispatch::DispatchError,
    native::CanonicalNativeAdapter,
    native_negotiation::NativeOfferError,
    native_subscriptions::{NativeSubscriptionOutcome, NativeSubscriptionPlan},
};
mod disclosure;
mod resources;
use disclosure::Disclosure;

fn refused(error: NativeOfferError) -> Error {
    match error {
        NativeOfferError::NotReady => Error::new("not-found", "Selected source is unavailable"),
        NativeOfferError::Unsupported => Error::new(
            "incompatible-capabilities",
            "Subscription capabilities have no usable intersection",
        ),
        NativeOfferError::RevisionConflict { .. } | NativeOfferError::Conflict => {
            Error::new("conflict", "Selection revision or catalog changed")
        }
        NativeOfferError::NegotiationBusy => Error::new("busy", "Media negotiation in progress"),
        // Another holder has the route installation right now. That is not a
        // refusal of this caller, and nothing has been changed yet.
        NativeOfferError::Dispatch(DispatchError::StorageUnavailable) => {
            Error::new("busy", "Media route installation is in use")
        }
        NativeOfferError::Dispatch(DispatchError::AuthorityBusy) => {
            Error::new("authority-busy", "Current authority admission is busy")
        }
        // These deny the caller or its scope, or report a broken invariant.
        // A stop or deadline is labelled from the operation, not from here.
        NativeOfferError::Invalid
        | NativeOfferError::Scope
        | NativeOfferError::Authority
        | NativeOfferError::Capacity
        | NativeOfferError::Cancelled
        | NativeOfferError::Deadline
        | NativeOfferError::Confirmation
        | NativeOfferError::CleanupUnconfirmed
        | NativeOfferError::Dispatch(_) => Error::forbidden(),
    }
}

/// For a change that is made in one last step, or not at all.
fn changed_nothing(error: &Error) -> Unchanged {
    if error.code == "conflict" {
        Unchanged::Conflict
    } else {
        Unchanged::Refused
    }
}

#[cfg(test)]
mod refusal_codes {
    use super::*;

    #[test]
    fn resource_refusal_distinguishes_dropped_envelope_cancel_and_expiry() {
        use OfferOutcome::{Cancelled, Expired, Refused};
        for (error, expected, code) in [
            (NativeOfferError::NotReady, Refused, "not-found"),
            (NativeOfferError::Conflict, Refused, "conflict"),
            (
                NativeOfferError::Unsupported,
                Refused,
                "incompatible-capabilities",
            ),
            (NativeOfferError::Authority, Refused, "forbidden"),
            (NativeOfferError::Deadline, Expired, "forbidden"),
            (NativeOfferError::Cancelled, Cancelled, "forbidden"),
        ] {
            let mut disclosure = Disclosure::Preparing;
            let failure = disclosure.prepare_error(error);
            let Disclosure::PreparationFailed(observed) = disclosure else {
                panic!("a failed exchange cannot disclose a reply")
            };
            assert_eq!(observed, expected);
            if observed == Refused {
                assert_eq!(failure.code, code);
            }
            assert_eq!(Disclosure::broker_outcome(observed, false, false), expected);
            assert_eq!(Disclosure::broker_outcome(observed, true, false), Cancelled);
            assert_eq!(
                Disclosure::broker_outcome(observed, false, true),
                if observed == Cancelled {
                    Cancelled
                } else {
                    Expired
                }
            );
        }
    }

    #[test]
    fn a_contended_installation_is_busy_and_never_forbidden() {
        let busy = refused(NativeOfferError::Dispatch(
            DispatchError::StorageUnavailable,
        ));
        assert_eq!(busy.code, "busy");
        let admission = refused(NativeOfferError::Dispatch(DispatchError::AuthorityBusy));
        assert_eq!(admission.code, "authority-busy");
        assert_eq!(refused(NativeOfferError::NegotiationBusy).code, "busy");
        assert_eq!(refused(NativeOfferError::Authority).code, "forbidden");
        assert_eq!(
            refused(NativeOfferError::Dispatch(DispatchError::Authority)).code,
            "forbidden"
        );
    }
}

struct Selection<'a> {
    runtime: &'a Arc<Runtime>,
    engine: Engine,
    physical: Arc<Physical>,
    armed: Armed,
    id: ConnectionId,
    deadline: Instant,
    attempted: bool,
    /// What is known about an attempt that returned an error.
    unchanged: Unchanged,
    formats: Option<PendingFormats>,
    observation: Option<
        Arc<rvoip_core::staged_streams::subscription_observation::SubscriptionCommitObservation>,
    >,
    disclosure: Disclosure,
}

impl Runtime {
    pub(super) async fn session_selection(
        self: &Arc<Self>,
        a: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        credential: &str,
        answer: &Answer,
    ) -> Result<Reply> {
        let engine = Engine::of(self, &physical)?;
        let started = self
            .start_control(&a, &physical, credential, answer, |armed| {
                self.selection_valid(&engine, &a, &physical, armed)
            })
            .await?;
        let (armed, refusal) = match started {
            Start::Reply(reply) => return Ok(reply),
            Start::Settle(settling) => {
                drop(a);
                return settling.finish(self).await;
            }
            Start::Refused(armed, error) => (*armed, Some(error)),
            Start::Dispatch(armed) => (armed, None),
        };
        let deadline = armed.deadline();
        let id = ConnectionId::from_string(armed.prepared.origin().runtime_connection_id());
        let mut selection = Selection {
            runtime: self,
            engine,
            physical,
            armed,
            id,
            attempted: false,
            unchanged: Unchanged::Unknown,
            formats: None,
            observation: None,
            disclosure: Disclosure::Original(a),
            deadline,
        };
        let result = match refusal {
            Some(error) => Err(error),
            None => selection.perform().await,
        };
        selection.finish(result, answer).await
    }

    /// Whether this selection could be carried out now: the sources it names
    /// exist and may be chosen, they have a medium and format in common with
    /// the receiver, and the revision is current. The same plan and reads as
    /// the real attempt; nothing is reserved, enrolled or sent.
    fn selection_valid(
        self: &Arc<Self>,
        engine: &Engine,
        a: &Arc<AuthorizedEnvelope>,
        physical: &Physical,
        armed: &Armed,
    ) -> Result<()> {
        armed.check(self, a, physical)?;
        let control = &armed.prepared;
        let id = ConnectionId::from_string(control.origin().runtime_connection_id());
        let plan = match engine {
            Engine::Native(native) => native
                .plan_native_subscriptions(&self.core, &id, a)
                .map_err(refused)?
                .into(),
            Engine::Rtc(_) => self
                .rtc_subscription_plan(
                    a,
                    &id,
                    control.origin().session_id(),
                    control.stream_revision(),
                )?
                .into(),
        };
        self.media
            .selection_sources(
                &self.core,
                &id,
                a.clone(),
                plan,
                control,
                armed.deadline(),
                None,
            )
            .map(drop)
    }
}

impl Selection<'_> {
    async fn finish(
        mut self,
        result: Result<NativeSubscriptionOutcome>,
        answer: &Answer,
    ) -> Result<Reply> {
        let plan = &self.armed.prepared;
        let open = &self.armed.open;
        let store = &self.runtime.media.store;
        #[cfg(feature = "test-support")]
        let metadata = super::selection_probe::watch(self.runtime, plan)
            .filter(|_| result.is_ok())
            .and_then(|probe| {
                let controller = self.engine.controller(&self.id).ok()?;
                Some(probe.hold_metadata(controller))
            });
        let committed = result.map(|outcome| {
            let bindings = self.observation.as_ref().and_then(|observation| {
                committed_projection(observation, plan.stream_revision(), outcome.revision)
            });
            (outcome, bindings)
        });
        #[cfg(feature = "test-support")]
        let committed = committed.map(|(outcome, bindings)| {
            let lost = super::selection_probe::watch(self.runtime, plan).is_some_and(|p| p.lost);
            (outcome, bindings.filter(|_| !lost))
        });
        let pending = match committed {
            // The effect happened but cannot be described completely.
            Ok((_, None)) => open.settle(store.clone(), OfferOutcome::Unknown)?,
            Ok((outcome, Some(bindings))) => {
                let observed = SelectionObservation {
                    connection_id: plan.origin().connection_id().to_owned(),
                    command_type: plan.intent().command,
                    connection_generation: plan.origin().generation(),
                    expected_revision: plan.stream_revision(),
                    stream_revision: outcome.revision,
                    resources_changed: outcome.resources_changed,
                    stream_bindings: Some(bindings),
                };
                open.selection(store.clone(), plan, &observed)
                    .or_else(|_| open.settle(store.clone(), OfferOutcome::Unknown))?
            }
            Err(error) => {
                tracing::debug!(code=%error.code,attempted=self.attempted,"Session subscription stopped");
                let outcome = if self.attempted {
                    match self.unchanged {
                        Unchanged::Unknown => OfferOutcome::Unknown,
                        _ => OfferOutcome::Refused,
                    }
                } else if let Disclosure::PreparationFailed(observed) = &self.disclosure {
                    Disclosure::broker_outcome(
                        *observed,
                        self.runtime.stop.is_cancelled()
                            || self.physical.lifetime.is_cancelled()
                            || self.armed.registered.cancellation_requested()?,
                        Instant::now() >= self.deadline,
                    )
                } else {
                    self.armed.refused()
                };
                if self.attempted && outcome == OfferOutcome::Refused {
                    // A refusal that changed nothing is a definite result.
                    // Told as unknown it would close this connection to every
                    // later command, the next mute and its end included.
                    open.gates_refused(store.clone(), self.unchanged == Unchanged::Conflict)
                        .or_else(|_| open.settle(store.clone(), OfferOutcome::Unknown))?
                } else if matches!(outcome, OfferOutcome::Refused) {
                    open.selection_refused(store.clone(), plan, &error.code)?
                } else {
                    open.settle(store.clone(), outcome)?
                }
            }
        };
        #[cfg(feature = "test-support")]
        drop(metadata);
        let (committed, owed) = match self.armed.attempt(self.runtime, pending).await? {
            Saving::Saved(row) => (row, false),
            Saving::Owed(owed) => {
                let wanted = self.armed.owe()?;
                let reply = self.armed.owed_reply();
                let reply = match reply {
                    Ok(reply) => self.authorize_reply(&reply).await.map(|()| reply),
                    refused => refused,
                };
                answer.send(reply);
                // Neither the signed command nor its observation may stay on
                // the connection while the save waits.
                self.disclosure = Disclosure::Preparing;
                self.observation = None;
                let saved = self.armed.save_owed(self.runtime, owed, wanted);
                (saved.await?, true)
            }
        };
        let (reply, _) = self.armed.publish(self.runtime, committed, None)?;
        if reply.record.state == OperationState::Completed {
            if let Some(formats) = self.formats.take() {
                formats.publish();
            }
            self.runtime.refresh_native_quic_routes(&self.id);
        }
        #[cfg(feature = "test-support")]
        if let Some(probe) = super::selection_probe::watch(self.runtime, &self.armed.prepared) {
            probe.pause(&reply.record).await;
        }
        // An owed result has no caller left to disclose it to.
        if !owed {
            self.authorize_reply(&reply).await?;
        }
        Ok(reply)
    }

    fn check_lifetime(&self) -> Result<()> {
        if Instant::now() >= self.deadline
            || self.physical.lifetime.is_cancelled()
            || self.runtime.stop.is_cancelled()
            || self.armed.stop.is_cancelled()
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    fn committing(&mut self, invocation: &StreamInvocation) -> Result<()> {
        self.check_lifetime()?;
        // Without an observer the commit could not be described later.
        let controller = self.engine.controller(&self.id)?;
        self.observation = Some(
            invocation
                .begin_subscription_observation(&controller)
                .ok_or_else(Error::forbidden)?,
        );
        self.armed.committing(
            self.runtime,
            connect_session_runtime::connection::ControlEffect::ReplaceProgram,
        )?;
        self.attempted = true;
        Ok(())
    }

    async fn perform(&mut self) -> Result<NativeSubscriptionOutcome> {
        match self.engine {
            Engine::Native(_) => self.perform_native().await,
            Engine::Rtc(_) => self.perform_rtc().await,
        }
    }

    /// Only ports this browser already negotiated can carry the selection,
    /// so there is never a parameter exchange before the one Core commit.
    async fn perform_rtc(&mut self) -> Result<NativeSubscriptionOutcome> {
        let Disclosure::Original(a) = &self.disclosure else {
            return Err(Error::forbidden());
        };
        let a = a.clone();
        self.armed.check(self.runtime, &a, &self.physical)?;
        let session = self.armed.prepared.origin().session_id().to_owned();
        let revision = self.armed.prepared.stream_revision();
        let (plan, invocation) = self
            .runtime
            .media
            .selection_invocation(
                &self.runtime.core,
                a.clone(),
                || {
                    self.runtime
                        .rtc_subscription_plan(&a, &self.id, &session, revision)
                },
                &self.armed.prepared,
                self.deadline,
                None,
                [
                    &self.runtime.stop,
                    &self.physical.lifetime,
                    &self.armed.stop,
                ],
            )
            .await?;
        self.armed.check(self.runtime, &a, &self.physical)?;
        invocation.selection_current()?;
        self.committing(&invocation)?;
        self.issued().await;
        let revision = self
            .runtime
            .rtc_select(&session, &self.id, &plan, &a, &invocation, self.deadline)
            .await
            .inspect_err(|error| self.unchanged = changed_nothing(error))?;
        Ok(NativeSubscriptionOutcome {
            revision,
            resources_changed: false,
        })
    }

    async fn perform_native(&mut self) -> Result<NativeSubscriptionOutcome> {
        let Disclosure::Original(a) = &self.disclosure else {
            return Err(Error::forbidden());
        };
        self.armed.check(self.runtime, a, &self.physical)?;
        let native = self.engine.native()?.clone();
        let (plan, invocation) = self
            .runtime
            .media
            .selection_invocation(
                &self.runtime.core,
                a.clone(),
                || {
                    native
                        .plan_native_subscriptions(&self.runtime.core, &self.id, a)
                        .map_err(refused)
                },
                &self.armed.prepared,
                self.deadline,
                None,
                [
                    &self.runtime.stop,
                    &self.physical.lifetime,
                    &self.armed.stop,
                ],
            )
            .await?;
        crate::peer_authority::bind_native_stream_plan(
            a,
            plan.media(),
            self.physical.binding.transport(),
        )?;
        if plan.changes_resources() {
            return self.exchange(plan, invocation).await;
        }
        self.armed.check(self.runtime, a, &self.physical)?;
        invocation.selection_current()?;
        let a = a.clone();
        self.committing(&invocation)?;
        self.issued().await;
        #[cfg(feature = "test-support")]
        selection_probe::occupy_route(self.runtime, &self.armed.prepared, &native, &self.id);
        let result =
            self.select_native(&native, a, &invocation)
                .await
                .map_err(|(unchanged, error)| {
                    self.unchanged = unchanged;
                    error
                })?;
        self.formats = invocation.pending_formats();
        Ok(result)
    }

    /// Noted as issued, and the engine has not been asked yet.
    async fn issued(&self) {
        #[cfg(feature = "test-support")]
        update_probe::pause(
            self.runtime,
            &self.armed.prepared,
            update_probe::UpdateStep::Issued,
        )
        .await;
    }

    /// The adapter asks for the connection's route once more before it
    /// changes anything, and only tries those locks. One in use is no
    /// verdict on the command. This waits for that holder to let go, asks
    /// the present rights again and goes on.
    ///
    /// This selection keeps every port, so Core makes one routing change as
    /// the last step that can fail. Each refusal therefore changed nothing.
    async fn select_native(
        &self,
        native: &Arc<CanonicalNativeAdapter>,
        a: Arc<AuthorizedEnvelope>,
        invocation: &Arc<StreamInvocation>,
    ) -> std::result::Result<NativeSubscriptionOutcome, (Unchanged, Error)> {
        let call = a.invocation_cancellation();
        let stops = [
            &self.runtime.stop,
            &self.physical.lifetime,
            &self.armed.stop,
            &call,
        ];
        let told = |error: Error| (changed_nothing(&error), error);
        loop {
            let (result, held) = metadata_release::recording_async(native.subscribe_native_media(
                &self.runtime.core,
                &self.id,
                a.clone(),
                invocation.clone(),
                self.deadline,
            ))
            .await;
            match result {
                Err(NativeOfferError::Dispatch(DispatchError::StorageUnavailable))
                    if !held.is_empty() =>
                {
                    #[cfg(feature = "test-support")]
                    selection_probe::route_in_use(self.runtime, &self.armed.prepared);
                    lock_release::released(held, &stops, Some(self.deadline))
                        .await
                        .map_err(|_| told(Error::forbidden()))?;
                    self.armed
                        .check(self.runtime, &a, &self.physical)
                        .and_then(|()| invocation.selection_current())
                        .map_err(told)?;
                }
                result => return result.map_err(|error| (Unchanged::from(&error), refused(error))),
            }
        }
    }
}
