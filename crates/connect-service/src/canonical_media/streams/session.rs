//! One signed Session selection. Resolve only the exact issued origins
//! attached to this Session. Never scan the process-wide media directory.
use super::*;
use tokio_util::sync::CancellationToken;
pub(crate) mod capture;
use connect_protocol::{Error, Result};
use connect_store::{PreparedControl, RuntimeOffer};
use rvoip_uctp::v2::auth_dispatch::ResourceActivationAuthority;

/// The signed unmute of a device that took over a call with its voice alone.
/// Its camera has no route yet, and only this command installs one.
fn moved_camera_gate<'a>(
    plan: &'a Plan,
    connection: &Connection,
) -> Option<&'a rvoip_uctp::v2::native_control::NativeControlPlan> {
    match plan {
        Plan::Gates(plan)
            if plan.action() == rvoip_core::stream_lifecycle::StreamGateAction::Unmute
                && connection.moved_with_voice_alone() =>
        {
            Some(plan)
        }
        _ => None,
    }
}

impl StreamInvocation {
    pub(crate) fn selection_current(&self) -> Result<()> {
        self.current().map_err(|_| Error::forbidden())?;
        for (id, source) in &self.sources {
            let current = match source {
                StreamSource::Native(_, read) => read.current(),
                StreamSource::Initial(leg, read) => {
                    read.current()
                        && read.phone().is_connected()
                        && read.native().permits_subscriptions()
                        && read.native().target().session_lifetime
                            == self.target.target().session_lifetime
                        && !leg.cancel.is_cancelled()
                        && leg.admitted_dialog_is_live()
                        && self
                            .policy
                            .initial_target(id)
                            .map_err(|_| Error::forbidden())?
                            .is_some_and(|installed| Arc::ptr_eq(leg, &installed))
                }
                StreamSource::Telephone(..) => false,
                StreamSource::Moved(phone, read) => read.current() && phone.current(),
            };
            if !current {
                return Err(Error::forbidden());
            }
        }
        Ok(())
    }
}

impl Policy {
    /// Hold/resume and mute/unmute change the installed target's own
    /// controller. They cannot stage another source or borrow an RTP grant.
    pub(crate) fn gate_invocation(
        self: &Arc<Self>,
        authorized: Arc<AuthorizedEnvelope>,
        plan: Plan,
        control: &PreparedControl,
        deadline: tokio::time::Instant,
    ) -> Result<Arc<StreamInvocation>> {
        let proof = authorized
            .authority::<StoreInvocationAuthority>()
            .and_then(|grant| grant.peer_guard())
            .ok_or_else(Error::forbidden)?;
        if !connect_protocol::native_gates::is_gate(&control.intent().payload)
            || plan.gate_revision() != Some(control.stream_revision())
        {
            return Err(Error::forbidden());
        }
        let id = ConnectionId::from_string(control.origin().runtime_connection_id());
        let connection = self.entry(&id).map_err(|_| Error::forbidden())?;
        if !Arc::ptr_eq(&connection.origin, control.origin()) {
            return Err(Error::forbidden());
        }
        let target = if moved_camera_gate(&plan, &connection).is_some() {
            control.camera_update_read(&self.store, proof)?
        } else {
            control.local_update_read(&self.store, proof)?
        };
        let invocation = Arc::new(StreamInvocation {
            policy: self.clone(),
            connection,
            authorized,
            resumed: None,
            plan,
            revision: control.stream_revision(),
            subscription_observation: None,
            target: Arc::new(target),
            sources: BTreeMap::new(),
            deadline,
        });
        invocation.current().map_err(|_| Error::forbidden())?;
        Ok(invocation)
    }

    /// Who and what this planned selection would receive, or why it cannot,
    /// such as video in a format the receiver does not take. It enrolls no
    /// reader.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn selection_sources(
        self: &Arc<Self>,
        core: &rvoip_core::Orchestrator,
        id: &ConnectionId,
        authorized: Arc<AuthorizedEnvelope>,
        plan: Plan,
        control: &PreparedControl,
        deadline: tokio::time::Instant,
        resumed: Option<(Arc<ResourceActivationAuthority>, &RuntimeOffer)>,
    ) -> Result<(Arc<StreamInvocation>, BTreeSet<ConnectionId>)> {
        let invocation = self.prepared_invocation(authorized, plan, control, deadline, resumed)?;
        let sources = self.validate_session_selection(core, id, &invocation)?;
        Ok((invocation, sources))
    }

    pub(crate) async fn selection_invocation<P: Clone + Into<Plan>>(
        self: &Arc<Self>,
        core: &rvoip_core::Orchestrator,
        authorized: Arc<AuthorizedEnvelope>,
        plan: impl FnMut() -> Result<P>,
        control: &PreparedControl,
        deadline: tokio::time::Instant,
        resumed: Option<(Arc<ResourceActivationAuthority>, &RuntimeOffer)>,
        stops: [&CancellationToken; 3],
    ) -> Result<(P, Arc<StreamInvocation>)> {
        let id = ConnectionId::from_string(control.origin().runtime_connection_id());
        let (plan, (invocation, sources)) =
            capture::planned_sources(deadline, stops, plan, |plan| {
                self.selection_sources(
                    core,
                    &id,
                    authorized.clone(),
                    plan.clone().into(),
                    control,
                    deadline,
                    resumed.clone(),
                )
            })
            .await?;
        self.enroll_subscription_sources(
            core,
            &id,
            &invocation.connection,
            &invocation.sources,
            sources,
            || capture::current(deadline, stops),
        )?;
        capture::current(deadline, stops)?;
        invocation.current().map_err(|_| Error::forbidden())?;
        Ok((plan, invocation))
    }

    pub(crate) fn codec_invocation(
        self: &Arc<Self>,
        authorized: Arc<AuthorizedEnvelope>,
        plan: NativeOfferPlan,
        control: &PreparedControl,
        deadline: tokio::time::Instant,
    ) -> Result<Arc<StreamInvocation>> {
        if !control.intent().codec_update() {
            return Err(Error::forbidden());
        }
        self.prepared_invocation(authorized, Plan::Codecs(plan), control, deadline, None)
    }

    fn prepared_invocation(
        self: &Arc<Self>,
        authorized: Arc<AuthorizedEnvelope>,
        plan: Plan,
        control: &PreparedControl,
        deadline: tokio::time::Instant,
        resumed: Option<(Arc<ResourceActivationAuthority>, &RuntimeOffer)>,
    ) -> Result<Arc<StreamInvocation>> {
        let authority = match resumed.as_ref() {
            None => authorized.authority::<StoreInvocationAuthority>(),
            Some((grant, _)) if grant.current() => grant.authority::<StoreInvocationAuthority>(),
            Some(_) => None,
        };
        let proof = authority
            .and_then(|grant| grant.peer_guard())
            .ok_or_else(Error::forbidden)?;
        let observation = if let Some(media) = plan.default_media() {
            let kinds = media
                .iter()
                .map(|m| {
                    match m {
                        Medium::Audio => "audio",
                        Medium::Video => "video",
                        Medium::Screen => "screen",
                        Medium::Data => "data",
                    }
                    .to_owned()
                })
                .collect::<Vec<_>>();
            control.validate_selection_sources(
                &self.store,
                proof,
                resumed.as_ref().map(|(_, receipt)| *receipt),
                &kinds,
            )?;
            Some(Arc::new(std::sync::OnceLock::new()))
        } else {
            None
        };
        let (target, reads) = control.selection_reads(
            &self.store,
            proof,
            resumed.as_ref().map(|(_, receipt)| *receipt),
        )?;
        let id = ConnectionId::from_string(control.origin().runtime_connection_id());
        let installed = self.entries.snapshot().map_err(|_| Error::storage())?;
        let connection = installed
            .get(&id)
            .filter(|item| Arc::ptr_eq(&item.origin, control.origin()))
            .cloned()
            .ok_or_else(Error::forbidden)?;
        let mut sources = BTreeMap::new();
        for (origin, read) in reads {
            let source = ConnectionId::from_string(origin.runtime_connection_id());
            let Some(item) = installed
                .get(&source)
                .filter(|item| Arc::ptr_eq(&item.origin, &origin))
            else {
                // Omission refuses selection of this particular source. No
                // replacement with the same public name may inherit the grant.
                continue;
            };
            if sources
                .insert(source, StreamSource::Native(item.clone(), Arc::new(read)))
                .is_some()
            {
                return Err(Error::forbidden());
            }
        }
        drop(installed);
        // The Session's native origin index excludes SIP. Resolve only the
        // matching room's installed initial dialogs before entering Core.
        // A resumed resource exchange constructs fresh pairs here as well.
        for leg in self.initial_sources(&connection)? {
            if leg.cancel.is_cancelled() || !leg.admitted_dialog_is_live() {
                continue;
            }
            let origin = leg.origin().map_err(|_| Error::forbidden())?;
            let Some(read) = control.initial_selection_source(&self.store, &target, origin)? else {
                continue;
            };
            let id = leg.connection();
            if sources
                .insert(id, StreamSource::Initial(leg, Arc::new(read)))
                .is_some()
            {
                return Err(Error::forbidden());
            }
        }
        let target = Arc::new(target);
        // A completed move leaves exactly one phone beside this device. It is
        // found through the device's own programme, never by its public name.
        if let Some(phone) = self.moved_source(&connection) {
            let id = phone.connection().clone();
            if sources
                .insert(id, StreamSource::Moved(phone, target.clone()))
                .is_some()
            {
                return Err(Error::forbidden());
            }
        }
        let invocation = Arc::new(StreamInvocation {
            policy: self.clone(),
            connection,
            authorized,
            resumed: resumed.map(|(grant, _)| grant),
            plan,
            revision: control.stream_revision(),
            subscription_observation: observation,
            target,
            sources,
            deadline,
        });
        invocation.current().map_err(|_| Error::forbidden())?;
        Ok(invocation)
    }
}

impl StreamInvocation {
    /// The camera of a device that took over a call with its voice alone has
    /// no route until its own signed unmute. That command installs exactly the
    /// cameras it names, under its own held read and before their gate opens.
    /// Dropping the result without a commit takes the routes back.
    pub(crate) fn stage_moved_camera(
        &self,
        controller: &rvoip_core::staged_streams::StreamController,
    ) -> Result<Option<impl rvoip_core::staged_streams::StagedRtpAuthority>> {
        use rvoip_core::stream_lifecycle::StreamDirection;
        let Some(plan) = moved_camera_gate(&self.plan, &self.connection) else {
            return Ok(None);
        };
        let named = |binding: &rvoip_core::stream_lifecycle::ReadyMediaBinding| {
            let stream = &binding.negotiated.requested;
            stream.medium == Medium::Video
                && stream.direction != StreamDirection::Send
                && plan.streams().contains(&stream.logical_id)
        };
        let cameras: Vec<_> = controller
            .try_selected_rtp_publishers()
            .map_err(established_native::established_preparation_error)?
            .into_iter()
            .filter(|port| named(&port.binding))
            .collect();
        if cameras.len()
            != controller
                .active_bindings()
                .iter()
                .filter(|b| named(b))
                .count()
        {
            return Err(Error::forbidden());
        }
        if cameras.is_empty() {
            return Ok(None);
        }
        self.connection
            .stage_selected_rtp(&self.policy.store, Some(&self.target), &cameras, [])
    }
}
