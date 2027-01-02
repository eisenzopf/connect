//! One signed connection.update attempt on the current physical peer.
//! Only the adapter performs the effect. A retry sees the receipt.
use super::*;
use crate::{
    canonical_media::streams::StreamInvocation, canonical_native::Reply,
    canonical_native_quality::Invocation, session_runtime::offer_journal::CodecSelection,
};
use connect_protocol::{native_gates::GateObservation, native_streams::CodecObservation};
use connect_session_runtime::connection::OfferOutcome;
use control::{Armed, Start};
use engine::Engine;
use rvoip_core::staged_streams::StagedRtpAuthority;
use rvoip_uctp::v2::native_negotiation::NativeOfferError;

enum Update {
    Quality(Invocation),
    Gates(Arc<StreamInvocation>),
    Codecs(Arc<StreamInvocation>),
}

struct Target<'a> {
    host: &'a Arc<Runtime>,
    engine: Engine,
    physical: Arc<Physical>,
    id: ConnectionId,
    signed: Arc<AuthorizedEnvelope>,
    deadline: Instant,
}

/// Whether the engine could carry out this update on the connection as it
/// stands. Only plans are made: nothing is reserved, bound or sent.
fn valid(
    host: &Arc<Runtime>,
    engine: &Engine,
    a: &AuthorizedEnvelope,
    physical: &Physical,
    armed: &Armed,
) -> Result<()> {
    armed.check(host, a, physical)?;
    let control = &armed.prepared;
    let id = ConnectionId::from_string(control.origin().runtime_connection_id());
    let wire = control.intent();
    if wire.quality_interval_ms().is_some() {
        engine.native()?;
    } else if wire.codec_update() {
        engine
            .native()?
            .plan_native_codec_update(&id, a)
            .map_err(|_| Error::forbidden())?;
    } else if connect_protocol::native_gates::is_gate(&wire.payload) {
        match engine {
            Engine::Native(native) => {
                native.plan_native_control(&id, a).map_err(plan_refusal)?;
            }
            Engine::Rtc(_) => {
                host.rtc_gate_plan(a, &id, control.stream_revision())?;
            }
        }
    } else {
        return Err(Error::forbidden());
    }
    Ok(())
}

impl Target<'_> {
    fn prepare(&self, armed: &mut Armed) -> Result<Update> {
        let a = &self.signed;
        let control = &armed.prepared;
        armed.check(self.host, a, &self.physical)?;
        let wire = control.intent();
        let update = if wire.quality_interval_ms().is_some() {
            self.engine.native()?;
            Update::Quality(Invocation::prepare(
                self.host,
                a.clone(),
                metadata::Source::Session(control),
                &self.physical,
                self.deadline,
            )?)
        } else if wire.codec_update() {
            let plan = self
                .engine
                .native()?
                .plan_native_codec_update(&self.id, a)
                .map_err(|_| Error::forbidden())?;
            let invocation = self.host.media.codec_invocation(
                a.clone(),
                plan.clone(),
                control,
                self.deadline,
            )?;
            crate::peer_authority::bind_native_stream_plan(
                a,
                &plan,
                self.physical.binding.transport(),
            )?;
            invocation.selection_current()?;
            let selected = crate::canonical_media::reconciliation::selected_streams(&plan)
                .map_err(|_| Error::forbidden())?;
            armed
                .open
                .bind_codec_selection(&wire.operation_id, CodecSelection::capture(selected)?)?;
            Update::Codecs(invocation)
        } else if connect_protocol::native_gates::is_gate(&wire.payload) {
            let plan = match &self.engine {
                Engine::Native(native) => Plan::Gates(
                    native
                        .plan_native_control(&self.id, a)
                        .map_err(plan_refusal)?,
                ),
                Engine::Rtc(_) => Plan::RtcGates(self.host.rtc_gate_plan(
                    a,
                    &self.id,
                    control.stream_revision(),
                )?),
            };
            Update::Gates(self.host.media.gate_invocation(
                a.clone(),
                plan,
                control,
                self.deadline,
            )?)
        } else {
            return Err(Error::forbidden());
        };
        armed.check(self.host, a, &self.physical)?;
        use connect_session_runtime::connection::ControlEffect;
        let action = match &update {
            Update::Gates(_) => ControlEffect::ReplaceProgram,
            Update::Codecs(_) => ControlEffect::PrepareParameters,
            Update::Quality(_) => ControlEffect::PublishQuality,
        };
        armed.committing(self.host, action)?;
        Ok(update)
    }
}

/// Somebody else's device move may raise the revision between the check of a
/// command and its plan. That is no verdict on the command itself.
fn plan_refusal(error: NativeOfferError) -> Error {
    match error {
        NativeOfferError::Conflict | NativeOfferError::RevisionConflict { .. } => {
            Error::new("conflict", "The stream revision has changed")
        }
        _ => Error::forbidden(),
    }
}

/// Why the engine did not carry out a change that was noted as issued.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Unchanged {
    /// Another step took the revision this command names.
    Conflict,
    Refused,
    /// Nobody can say whether the ports changed.
    Unknown,
}

impl From<NativeOfferError> for Unchanged {
    fn from(error: NativeOfferError) -> Self {
        Self::from(&error)
    }
}

impl From<&NativeOfferError> for Unchanged {
    fn from(error: &NativeOfferError) -> Self {
        match error {
            NativeOfferError::Conflict | NativeOfferError::RevisionConflict { .. } => {
                Self::Conflict
            }
            NativeOfferError::CleanupUnconfirmed => Self::Unknown,
            _ => Self::Refused,
        }
    }
}

/// Exactly one gate change on the engine that owns the ports. The engine
/// changes the model and the ports in one step that cannot fail halfway, so
/// each of its refusals comes before any effect.
async fn change_gates(
    engine: &Engine,
    id: &ConnectionId,
    signed: Arc<AuthorizedEnvelope>,
    invocation: Arc<StreamInvocation>,
    deadline: Instant,
) -> std::result::Result<(u64, Vec<rvoip_core::stream_lifecycle::LogicalStream>), Unchanged> {
    match engine {
        Engine::Native(native) => native
            .control_native_media(id, signed, invocation, deadline)
            .await
            .map(|outcome| (outcome.revision, outcome.streams))
            .map_err(Unchanged::from),
        Engine::Rtc(_) => {
            let plan = invocation.rtc_gates().ok_or(Unchanged::Refused)?.clone();
            engine
                .controller(id)
                .map_err(|_| Unchanged::Refused)?
                .set_media_gate_with_held(
                    plan.expected,
                    &plan.streams,
                    plan.action,
                    deadline,
                    invocation,
                )
                .await
                .map_err(|error| NativeOfferError::from(error).into())
        }
    }
}

impl Runtime {
    /// Give a camera that came along closed its route before its gate opens.
    /// A lock in use for a moment says nothing about this command: wait for
    /// the release of exactly that lock, within the command's own deadline.
    async fn stage_moved_camera(
        &self,
        engine: &Engine,
        id: &ConnectionId,
        invocation: &StreamInvocation,
        deadline: Instant,
    ) -> Result<Option<impl StagedRtpAuthority>> {
        use rvoip_core::staged_streams::metadata_release;
        let controller = engine.controller(id)?;
        loop {
            let scope = self.media.store.release_scope();
            let (staged, refused) = scope
                .scoped(async {
                    metadata_release::recording(|| invocation.stage_moved_camera(&controller))
                })
                .await;
            let busy = match staged {
                Err(error) if error.code == "authority-busy" => error,
                staged => return staged,
            };
            let (core, store) = (!refused.is_empty(), scope.refused());
            if !core && !store {
                return Err(busy);
            }
            tokio::select! { biased;
                _ = tokio::time::sleep_until(deadline) => return Err(busy),
                _ = refused.released(), if core => (),
                _ = scope.busy(), if store => (),
            }
        }
    }

    pub(super) async fn session_update(
        self: &Arc<Self>,
        a: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        credential: &str,
        answer: &Answer,
    ) -> Result<Reply> {
        let engine = Engine::of(self, &physical)?;
        let started = self
            .start_control(&a, &physical, credential, answer, |armed| {
                valid(self, &engine, &a, &physical, armed)
            })
            .await?;
        let mut armed = match started {
            Start::Reply(reply) => return Ok(reply),
            Start::Settle(settling) => {
                drop(a);
                return settling.finish(self).await;
            }
            Start::Refused(armed, error) => {
                let refusal = armed.refused();
                drop(a);
                if refusal == OfferOutcome::Refused && error.code == "conflict" {
                    let pending = armed.open.stale_revision(self.media.store.clone())?;
                    return armed.finish(self, pending).await;
                }
                return armed.fail(self, refusal).await;
            }
            Start::Dispatch(armed) => armed,
        };
        let id = ConnectionId::from_string(armed.prepared.origin().runtime_connection_id());
        let deadline = armed.deadline();
        let target = Target {
            host: self,
            engine,
            physical,
            id,
            signed: a,
            deadline,
        };
        let update = match target.prepare(&mut armed) {
            Ok(update) => update,
            Err(error) => {
                let refusal = armed.refused();
                drop(target);
                if refusal == OfferOutcome::Refused && error.code == "conflict" {
                    let pending = armed.open.update_conflict(self.media.store.clone())?;
                    return armed.finish(self, pending).await;
                }
                return armed.fail(self, refusal).await;
            }
        };
        let Target {
            engine, id, signed, ..
        } = target;
        let store = self.media.store.clone();
        let plan = &armed.prepared;
        let origin = plan.origin();
        let refresh = !matches!(&update, Update::Quality(_));
        let mut confirmed = None;
        let pending = match update {
            // All returned errors precede this synchronous setter's mutation.
            Update::Quality(policy) => {
                let applied = engine
                    .native()?
                    .configure_native_quality(&id, &signed, &policy);
                // A save that has to wait must not keep the signed command's
                // rights. The other updates hand theirs to the adapter.
                drop((policy, signed));
                match applied {
                    Ok(interval) => armed.open.quality(store, plan, interval),
                    Err(NativeOfferError::Conflict) => armed.open.update_conflict(store),
                    Err(_) => return armed.fail(self, OfferOutcome::Refused).await,
                }
            }
            Update::Gates(invocation) => {
                let camera = tokio::select! {
                    camera = self.stage_moved_camera(&engine, &id, &invocation, deadline) => camera,
                    _ = self.stop.cancelled() => Err(Error::storage()),
                    _ = armed.stop.cancelled() => Err(Error::forbidden()),
                };
                // The gate is still closed, so the camera is still muted.
                let Ok(mut camera) = camera else {
                    // A save that has to wait must not keep these rights.
                    drop((invocation, signed));
                    let pending = armed.open.gates_refused(store, false)?;
                    return armed.finish(self, pending).await;
                };
                #[cfg(feature = "test-support")]
                update_probe::pause(self, plan, update_probe::UpdateStep::Issued).await;
                let result = tokio::select! {
                    result = change_gates(&engine, &id, signed, invocation, deadline) => result,
                    _ = self.stop.cancelled() => Err(Unchanged::Unknown),
                };
                if let (Ok(_), Some(camera)) = (&result, &mut camera) {
                    camera.commit();
                }
                #[cfg(feature = "test-support")]
                update_probe::pause(self, plan, update_probe::UpdateStep::Changed).await;
                // A refusal that changed nothing is a definite result. Told
                // as unknown it would close this connection to every later
                // command, the next mute included.
                match result {
                    Err(reason @ (Unchanged::Conflict | Unchanged::Refused)) => {
                        let conflict = reason == Unchanged::Conflict;
                        let pending = armed.open.gates_refused(store, conflict)?;
                        return armed.finish(self, pending).await;
                    }
                    Ok(changed) => Ok(changed),
                    Err(Unchanged::Unknown) => Err(Error::storage()),
                }
                .and_then(|(revision, streams)| {
                    let observed = GateObservation {
                        connection_id: origin.connection_id().into(),
                        connection_generation: origin.generation(),
                        action: plan.intent().payload["action"]
                            .as_str()
                            .ok_or_else(Error::storage)?
                            .into(),
                        stream_revision: revision,
                        resources_changed: false,
                        gate_streams: gate_streams(&streams, origin.generation())?,
                    };
                    armed.open.gates(store, plan, &observed)
                })
            }
            Update::Codecs(invocation) => {
                let native = engine.native()?;
                let result = tokio::select! {
                    result = native.renegotiate_native_codecs(&id, signed, invocation.clone(), deadline) => result.ok(),
                    _ = self.stop.cancelled() => None,
                };
                result.ok_or_else(Error::storage).and_then(|outcome| {
                    let observed = CodecObservation {
                        connection_id: origin.connection_id().into(),
                        stream_revision: outcome.revision,
                        resources_changed: true,
                        codec_bindings: codec_bindings(&outcome.bindings)?,
                    };
                    let pending = armed.open.codecs(store, plan, &observed)?;
                    confirmed = invocation.pending_formats();
                    Ok(pending)
                })
            }
        };
        // After dispatch, an interruption or malformed adapter observation
        // cannot serve as proof that the original action had no effect.
        let Ok(receipt) = pending else {
            return armed.fail(self, OfferOutcome::Unknown).await;
        };
        let reply = armed.finish(self, receipt).await?;
        if reply.record.state == OperationState::Completed {
            if let Some(formats) = confirmed {
                formats.publish();
            }
            if refresh {
                self.refresh_native_quic_routes(&id);
            }
        }
        Ok(reply)
    }
}
