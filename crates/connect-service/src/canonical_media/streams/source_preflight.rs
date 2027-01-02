//! Read-only source authorization before creating a durable stream attempt.
//! This type cannot supply MediaControl or be used by an engine effect.
use super::*;
use rvoip_core::staged_streams::MediaParticipantSource;

type Activation = rvoip_uctp::v2::auth_dispatch::ResourceActivationAuthority;

struct SourcePreflight<'a> {
    policy: &'a Arc<Policy>,
    connection: &'a Arc<Connection>,
    authorized: &'a AuthorizedEnvelope,
    resumed: Option<&'a Activation>,
    target: &'a NativeMediaRead,
    sources: &'a BTreeMap<ConnectionId, StreamSource>,
    deadline: tokio::time::Instant,
}
impl SourcePreflight<'_> {
    fn current(&self) -> ControlResult<()> {
        let authority = match self.resumed {
            Some(activation) if activation.current() => {
                activation.authority::<StoreInvocationAuthority>()
            }
            Some(_) => None,
            None => self.authorized.authority::<StoreInvocationAuthority>(),
        };
        if !authority
            .and_then(|a| a.peer_guard())
            .is_some_and(|p| p.current())
            || !self.target.current()
            || self.authorized.invocation_cancellation().is_cancelled()
            || tokio::time::Instant::now() >= self.deadline
        {
            return Err(StreamControlError::Authority);
        }
        Ok(())
    }
    fn source(&self, id: &ConnectionId) -> ControlResult<&StreamSource> {
        self.current()?;
        self.sources.get(id).ok_or_else(|| {
            // Somebody who joined after the move has no sound path to the
            // phone. Say so, instead of claiming that they lack a right.
            if self.policy.moved_beside_others(self.connection, id) {
                StreamControlError::Unsupported
            } else {
                StreamControlError::Authority
            }
        })
    }
    fn receive(&self, source: &MediaSource, medium: Medium) -> ControlResult<()> {
        let owner = self.source(&source.connection)?.receive(
            &self.connection,
            self.authorized.principal(),
            source,
        )?;
        if !owner.may_route_source || !owner.send_media.contains(&medium) {
            return Err(StreamControlError::Authority);
        }
        self.current()
    }
    fn participant(&self, source: &MediaParticipantSource) -> ControlResult<()> {
        let owner = self.source(&source.connection)?.participant(
            &self.policy,
            &self.connection,
            self.authorized.principal(),
            source,
        )?;
        if !owner.may_route_source || !owner.send_media.contains(&source.medium) {
            return Err(StreamControlError::Authority);
        }
        self.current()
    }
}
impl Policy {
    pub(crate) fn preflight_subscription_sources(
        self: &Arc<Self>,
        core: &rvoip_core::Orchestrator,
        a: Arc<AuthorizedEnvelope>,
        id: &ConnectionId,
        plan: &rvoip_core::staged_streams::subscription_plan::MediaSubscriptionPlan,
        deadline: tokio::time::Instant,
    ) -> connect_protocol::Result<()> {
        use connect_protocol::Error;
        let proof = a
            .authority::<StoreInvocationAuthority>()
            .and_then(|h| h.peer_guard())
            .ok_or_else(Error::forbidden)?;
        let connection = self.entry(id).map_err(|error| match error {
            StreamControlError::NotReady => {
                Error::new("authority-busy", "Subscription source metadata is busy")
            }
            _ => Error::forbidden(),
        })?;
        let entries = self
            .entries
            .lock()
            .map_err(|_| Error::storage())?
            .session(connection.origin.session_id())
            .filter(|s| {
                s.origin.conversation_id() == connection.origin.conversation_id()
                    && s.origin.session_id() == connection.origin.session_id()
            })
            .cloned()
            .collect::<Vec<_>>();
        let origins = entries
            .iter()
            .map(|s| s.origin.as_ref())
            .collect::<Vec<_>>();
        let (target, reads) = self.store.native_stream_preflight_media_reads_with_peer(
            &connection.origin,
            &origins,
            proof,
        )?;
        let mut sources = BTreeMap::new();
        for (source, read) in entries.into_iter().zip(reads) {
            if let Some(read) = read {
                sources.insert(
                    ConnectionId::from_string(source.origin.runtime_connection_id().to_owned()),
                    StreamSource::Native(source, Arc::new(read)),
                );
            }
        }
        for phone in self.telephone_sources(&connection)? {
            let origin = phone.established_origin().ok_or_else(Error::forbidden)?;
            let id = ConnectionId::from_string(origin.snapshot().runtime_connection_id.clone());
            match self.store.telephone_native_stream_preflight_read_with_peer(
                origin,
                &connection.origin,
                proof,
            ) {
                Ok(read) => {
                    sources.insert(id, StreamSource::Telephone(phone, Arc::new(read)));
                }
                Err(error) if error.code == "forbidden" => (),
                Err(error) => return Err(error),
            }
        }
        for phone in self.initial_sources(&connection)? {
            let origin = phone.origin().map_err(|_| Error::forbidden())?;
            match self
                .store
                .try_initial_telephone_native_read(origin, connection.origin.clone())
            {
                Ok(read) => {
                    sources.insert(
                        phone.connection(),
                        StreamSource::Initial(phone, Arc::new(read)),
                    );
                }
                Err(error) if error.code == "forbidden" => (),
                Err(error) => return Err(error),
            }
        }
        let preflight = SourcePreflight {
            policy: self,
            connection: &connection,
            authorized: &a,
            resumed: None,
            target: &target,
            sources: &sources,
            deadline,
        };
        let selected = self.validate_subscription_sources(core, id, plan, &preflight)?;
        self.enroll_subscription_sources(core, id, &connection, &sources, selected, || {
            preflight.current().map_err(|_| Error::forbidden())
        })?;
        preflight.current().map_err(|_| Error::forbidden())
    }

    pub(super) fn validate_session_selection(
        self: &Arc<Self>,
        core: &rvoip_core::Orchestrator,
        id: &ConnectionId,
        invocation: &StreamInvocation,
    ) -> connect_protocol::Result<BTreeSet<ConnectionId>> {
        let selection = invocation
            .plan
            .selection()
            .ok_or_else(connect_protocol::Error::forbidden)?;
        self.validate_subscription_sources(
            core,
            id,
            selection,
            &SourcePreflight {
                policy: self,
                connection: &invocation.connection,
                authorized: &invocation.authorized,
                resumed: invocation.resumed.as_deref(),
                target: &invocation.target,
                sources: &invocation.sources,
                deadline: invocation.deadline,
            },
        )
    }

    fn validate_subscription_sources(
        &self,
        core: &rvoip_core::Orchestrator,
        id: &ConnectionId,
        plan: &rvoip_core::staged_streams::subscription_plan::MediaSubscriptionPlan,
        preflight: &SourcePreflight<'_>,
    ) -> connect_protocol::Result<BTreeSet<ConnectionId>> {
        use connect_protocol::Error;
        preflight.current().map_err(|_| Error::forbidden())?;
        let sid = SessionId::from_string(preflight.connection.origin.session_id().to_owned());
        let selected = std::cell::RefCell::new(BTreeSet::new());
        core.validate_staged_media_selection_sources(
            &sid,
            id,
            plan,
            |source, medium| {
                preflight.receive(source, medium)?;
                selected.borrow_mut().insert(source.connection.clone());
                Ok(())
            },
            |source| {
                preflight.participant(source)?;
                selected.borrow_mut().insert(source.connection.clone());
                Ok(())
            },
        )
        .map_err(|error| match error {
            rvoip_core::orchestrator::participant_control::ParticipantControlError::Media(
                StreamControlError::Backpressure | StreamControlError::MetadataBusy,
            ) => Error::new("authority-busy", "Subscription source metadata is busy"),
            rvoip_core::orchestrator::participant_control::ParticipantControlError::Media(
                StreamControlError::Unsupported,
            ) => Error::new(
                "incompatible-capabilities",
                "Subscription capabilities have no usable intersection",
            ),
            rvoip_core::orchestrator::participant_control::ParticipantControlError::Media(
                StreamControlError::Model(
                    rvoip_core::stream_lifecycle::MediaTransitionError::Conflict,
                ),
            ) => Error::new(
                "conflict",
                "Subscription source revision or binding changed",
            ),
            _ => Error::forbidden(),
        })?;
        preflight.current().map_err(|_| Error::forbidden())?;
        Ok(selected.into_inner())
    }

    // Enrollment can change installed packet readers. It must run only once,
    // after the complete read-only source check succeeded.
    pub(super) fn enroll_subscription_sources(
        &self,
        core: &rvoip_core::Orchestrator,
        id: &ConnectionId,
        connection: &Connection,
        sources: &BTreeMap<ConnectionId, StreamSource>,
        selected: BTreeSet<ConnectionId>,
        current: impl Fn() -> connect_protocol::Result<()>,
    ) -> connect_protocol::Result<()> {
        use connect_protocol::Error;
        let sid = SessionId::from_string(connection.origin.session_id().to_owned());
        for source in selected {
            if matches!(sources.get(&source), Some(StreamSource::Moved(..))) {
                // The move installed both ports of this pair. There is no
                // other route that a choice could enroll.
                continue;
            }
            let stages_source = match sources.get(&source) {
                Some(StreamSource::Native(entry, _)) => entry.stages_control_rtp(),
                Some(StreamSource::Initial(leg, _)) => leg.uses_installed_rtp(),
                _ => false,
            };
            if stages_source && connection.stages_control_rtp() {
                // stage_command_rtp binds the selected pair under the fresh
                // held command. Enrolling the incumbent would use old Ports.
                continue;
            }
            // A prior source may have completed while the operation was cancelled.
            current()?;
            self.enroll_selected_route(core, &sid, id, Some(&source))
                .map_err(|error| match error {
                    StreamControlError::MetadataBusy | StreamControlError::NotReady => {
                        Error::new("authority-busy", "Subscription route enrollment is pending")
                    }
                    _ => Error::forbidden(),
                })?;
        }
        Ok(())
    }
}
