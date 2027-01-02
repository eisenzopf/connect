//! A registry observation belongs to one exact Session incarnation and one
//! physical attachment. Neither identifier can be recovered from public names
//! on a late disconnect.
use super::*;
use connect_session_runtime::AttachmentState;

/// Shared by the registered physical connection and the Session projection.
/// A role transition changes the Session generation while delivery keeps
/// the original physical registration. Reusing a public ID creates a new Arc.
pub(crate) struct NativeAttachment {
    pub(crate) slot: SlotRef,
    pub(crate) registered: u64,
    current: AtomicU64,
    // Only the successfully unlinked registration can attest to the
    // generation produced by its in-flight detach.
    detached: std::sync::OnceLock<u64>,
    replacement: Option<OriginalId>,
}

impl NativeAttachment {
    fn matches_cut(
        self: &Arc<Self>,
        slot: SlotRef,
        generation: u64,
        live: Option<&Arc<Self>>,
    ) -> bool {
        self.slot == slot
            && match live {
                Some(current) => Arc::ptr_eq(current, self) && self.snapshot().1 == generation,
                None => self.detached.get() == Some(&generation),
            }
    }

    pub(crate) fn new(slot: SlotRef, generation: u64) -> Arc<Self> {
        Self::registered(slot, generation, None)
    }

    pub(crate) fn successor(slot: SlotRef, generation: u64, original: OriginalId) -> Arc<Self> {
        Self::registered(slot, generation, Some(original))
    }

    fn registered(slot: SlotRef, generation: u64, replacement: Option<OriginalId>) -> Arc<Self> {
        Arc::new(Self {
            slot,
            registered: generation,
            current: AtomicU64::new(generation),
            detached: Default::default(),
            replacement,
        })
    }

    /// The publication and physical registration share the generation at
    /// the cut. Revocation advances the live fence before physical retirement.
    /// Only historical settlement may use this original generation.
    pub(super) fn publication_generation(
        &self,
        slot: SlotRef,
        original: &OriginalId,
    ) -> Option<u64> {
        (self.slot == slot && self.replacement.as_ref() == Some(original))
            .then_some(self.registered)
    }

    pub(crate) fn snapshot(&self) -> (SlotRef, u64) {
        (self.slot, self.current.load(Ordering::Acquire))
    }
}

struct Registration<'a> {
    native: Option<&'a std::sync::OnceLock<Arc<NativeAttachment>>>,
    public: &'a str,
    identity: &'a str,
    role: &'a str,
}

impl SessionRuntime {
    #[cfg(test)]
    pub(crate) fn project_attach(
        &self,
        key: SessionKey,
        connection: ConnectionId,
        participant: ParticipantId,
        membership_epoch: u64,
        conversation: &str,
        topology_revision: u64,
    ) -> Result<SlotRef, ProjectError> {
        self.install_attachment(
            key,
            connection,
            participant,
            membership_epoch,
            conversation,
            topology_revision,
            None,
        )
        .map(|(slot, _)| slot)
    }

    pub(crate) fn project_attachment(
        &self,
        a: Attachment<'_>,
    ) -> Result<(SlotRef, u64), ProjectError> {
        self.project_bound_attachment(a, None)
    }

    pub(crate) fn project_bound_attachment(
        &self,
        a: Attachment<'_>,
        native: Option<&std::sync::OnceLock<Arc<NativeAttachment>>>,
    ) -> Result<(SlotRef, u64), ProjectError> {
        self.install_attachment(
            a.key,
            a.connection,
            a.participant,
            a.membership_epoch,
            a.conversation,
            a.topology_revision,
            Some(Registration {
                native,
                public: a.public,
                identity: a.identity,
                role: a.role,
            }),
        )
    }

    fn install_attachment(
        &self,
        key: SessionKey,
        connection: ConnectionId,
        participant: ParticipantId,
        membership_epoch: u64,
        conversation: &str,
        topology_revision: u64,
        registration: Option<Registration<'_>>,
    ) -> Result<(SlotRef, u64), ProjectError> {
        let slot = match self.runtime.resolve(&key) {
            Ok(slot) => slot,
            Err(RuntimeError::UnknownSession) => match self.open(key.clone()) {
                Ok(slot) => slot,
                Err(RuntimeError::AlreadyOpen) => self.runtime.resolve(&key)?,
                Err(error) => return Err(error.into()),
            },
            Err(error) => return Err(error.into()),
        };
        self.turn(slot, |s| {
            let existing = if let Some(known) = s.attachment(&connection) {
                if known.participant != participant {
                    return (Err(MoveError::WrongParticipant), Vec::new());
                }
                if known.membership_epoch != membership_epoch
                    || known.state != AttachmentState::Active
                {
                    return (Err(MoveError::Conflict), Vec::new());
                }
                Some(known.generation)
            } else {
                None
            };
            // Refuse a different physical registration before touching
            // the participant's permit or the Session topology.
            if let Some(bound) = registration.as_ref().and_then(|r| r.native) {
                let valid = match (existing, bound.get()) {
                    (None, None) => true,
                    (Some(generation), Some(current)) => {
                        let owners = self.owners.lock().unwrap_or_else(|p| p.into_inner());
                        owners.native(slot, &connection).is_some_and(|prior| {
                            Arc::ptr_eq(prior, current) && prior.snapshot() == (slot, generation)
                        })
                    }
                    _ => false,
                };
                if !valid {
                    return (Err(MoveError::Conflict), Vec::new());
                }
            }
            let (accepted, effects) = Self::project_admission(
                s,
                &participant,
                membership_epoch,
                conversation,
                topology_revision,
            );
            if let Err(refused) = accepted {
                return (Err(refused), effects);
            }
            if let Some(generation) = existing {
                // An exact duplicate cannot overwrite the signed origin, or
                // replace a newer role with the initial attachment's role.
                return (Ok((slot, generation)), effects);
            }
            let attached = if s.has_membership_owner() {
                s.check_member_device(
                    &participant,
                    membership_epoch,
                    conversation,
                    topology_revision,
                    registration.as_ref().map(|r| r.identity),
                )
                .and_then(|_| s.attach_member(connection.clone(), &participant))
            } else {
                s.attach(connection.clone(), participant)
            };
            let generation = match attached {
                Ok(generation) => generation,
                Err(refused) => return (Err(refused), effects),
            };
            if let Some(r) = registration {
                let native = if let Some(binding) = r.native {
                    let physical = NativeAttachment::new(slot, generation);
                    if binding.set(physical.clone()).is_err() {
                        let mut effects = effects;
                        effects.extend(s.detach_device(&connection));
                        return (Err(MoveError::Conflict), effects);
                    }
                    Some(physical)
                } else {
                    None
                };
                self.project_bound_owner(
                    connection.clone(),
                    r.public,
                    r.identity,
                    slot,
                    conversation,
                    native,
                );
                self.project_role(connection, r.role);
            }
            (Ok((slot, generation)), effects)
        })?
        .map_err(ProjectError::Refused)
    }

    /// Snapshot only registrations already present when the signed role
    /// change was staged. The roster can fence or restore their send gates
    /// during settlement, which changes their Session generations.
    pub(super) fn capture_role_bindings(
        &self,
        slot: SlotRef,
        participant: &str,
    ) -> Vec<(ConnectionId, Arc<NativeAttachment>, u64, u64)> {
        self.read(slot, |s| {
            let owners = self.owners.lock().unwrap_or_else(|p| p.into_inner());
            s.attachment_ids()
                .into_iter()
                .filter_map(|id| {
                    let a = s.attachment(&id)?;
                    let binding = owners.native(slot, &id)?;
                    (a.participant.as_str() == participant
                        && a.state == AttachmentState::Active
                        && binding.snapshot() == (slot, a.generation))
                        .then(|| (id, binding.clone(), a.generation, a.membership_epoch))
                })
                .collect()
        })
        .unwrap_or_default()
    }

    pub(super) fn publish_role_bindings(
        &self,
        slot: SlotRef,
        revision: u64,
        participant: &str,
        role: &str,
        prior: Vec<(ConnectionId, Arc<NativeAttachment>, u64, u64)>,
    ) {
        if prior.is_empty() {
            return;
        }
        let _ = self.read(slot, |s| {
            if s.topology_revision() != revision {
                return;
            }
            let sends = connect_protocol::session_control::role_permits_rtp_source(role);
            let mut owners = self.owners.lock().unwrap_or_else(|p| p.into_inner());
            for (id, binding, generation, epoch) in prior {
                let Some(a) = s.attachment(&id) else { continue };
                if a.state == AttachmentState::Active
                    && a.participant.as_str() == participant
                    && a.membership_epoch == epoch
                    && a.sends == sends
                    && s.permit_of(&a.participant)
                        .is_some_and(|p| p.epoch == epoch && p.may_send == sends)
                    && owners
                        .native(slot, &id)
                        .is_some_and(|b| Arc::ptr_eq(b, &binding))
                    && binding.snapshot() == (slot, generation)
                {
                    binding.current.store(a.generation, Ordering::Release);
                    owners.record_role(&id, Some(role.to_owned()));
                }
            }
        });
    }

    /// The line of a phone that somebody moved to keeps no registration here.
    /// It asks for itself once its saved role has changed, and is recorded by
    /// the same rule as a device: this attachment, its member and the Session
    /// already stand at that change, with the right to speak that it leaves.
    pub(crate) fn record_telephone_role(
        &self,
        slot: SlotRef,
        connection: &ConnectionId,
        generation: u64,
        conversation: &str,
        revision: u64,
        role: &str,
    ) -> bool {
        let sends = connect_protocol::session_control::role_permits_rtp_source(role);
        self.read(slot, |s| {
            let stands = s.conversation() == Some(conversation)
                && s.topology_revision() == revision
                && s.attachment(connection).is_some_and(|a| {
                    a.state == AttachmentState::Active
                        && a.generation == generation
                        && a.sends == sends
                        && s.permit_of(&a.participant)
                            .is_some_and(|p| p.epoch == a.membership_epoch && p.may_send == sends)
                });
            if stands {
                self.project_role(connection.clone(), role);
            }
            stands
        })
        .unwrap_or(false)
    }

    /// A published transfer advances the permissions of two existing
    /// attachments. Keep the new generation only on those same physical
    /// registrations. No late callback can discover a successor by name.
    pub(super) fn complete_transfer(
        &self,
        slot: SlotRef,
        attempt: &CutAttempt,
        endpoints: [&ConnectionId; 2],
        roles: Option<[(&str, u64, Option<String>); 2]>,
        candidate: Option<&crate::canonical_media::Connection>,
    ) -> Result<Result<(), MoveError>, RuntimeError> {
        let now = self.now();
        self.turn(slot, |s| {
            let prior = endpoints.map(|id| s.attachment(id).cloned());
            let target = endpoints[1];
            // A disconnected registration can already be unlinked. The
            // issued cut still owns its exact slot and attachment generation.
            let revoked = candidate.and_then(|entry| {
                let bound = entry.registered_attachment()?;
                let old = prior[1].as_ref()?;
                if s.issued_cut(&attempt.original) != Some(attempt)
                    || entry.origin.runtime_connection_id() != target.as_str()
                    || !entry.origin.handoff_credential_fenced()
                    || !bound.matches_cut(
                        slot,
                        old.generation,
                        self.owners
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .native(slot, target),
                    )
                {
                    return None;
                }
                Some(bound)
            });
            let mut effects = if revoked.is_some() {
                s.fence_connection(target)
            } else {
                Vec::new()
            };
            let result = s.complete_cut(attempt, CutOutcome::Published, now);
            if let Some((bound, new)) = revoked.zip(s.attachment(target)) {
                bound.current.store(new.generation, Ordering::Release);
            }
            match result {
                Ok(more) => effects.extend(more),
                Err(error) => return (Err(error), effects),
            }
            let Some(roles) = roles else {
                return (Ok(()), effects);
            };
            if let Some(connect_session_runtime::MovePhase::Alone { retired, .. }) =
                s.phase(&attempt.original)
            {
                let lost = *retired == connect_session_runtime::RetireReason::Revoked;
                let mut owners = self.owners.lock().unwrap_or_else(|p| p.into_inner());
                for ((id, before), (participant, epoch, role)) in
                    endpoints.into_iter().zip(prior).zip(roles)
                {
                    // Revocation still moved the outgoing attachment.
                    // The incoming role never takes effect in this case.
                    if lost && id == target {
                        continue;
                    }
                    let (Some(old), Some(new), Some(binding)) =
                        (before, s.attachment(id), owners.native(slot, id))
                    else {
                        continue;
                    };
                    // Leave retires the attachment. Its last generation is
                    // still required to unlink the exact physical callback.
                    let matches_role =
                        match role.as_deref() {
                            Some(name) => new.state == AttachmentState::Active
                                && new.sends
                                    == connect_protocol::session_control::role_permits_rtp_source(
                                        name,
                                    ),
                            None => new.state == AttachmentState::Retired && !new.sends,
                        };
                    if matches_role
                        && old.state == AttachmentState::Active
                        && old.participant == new.participant
                        && old.membership_epoch == new.membership_epoch
                        && new.participant.as_str() == participant
                        && new.membership_epoch == epoch
                        && binding.snapshot() == (slot, old.generation)
                    {
                        binding.current.store(new.generation, Ordering::Release);
                        owners.record_role(id, role);
                    }
                }
            }
            (Ok(()), effects)
        })
    }

    /// Internal owner events can detach a candidate for a named slot.
    pub(crate) fn project_detach(
        &self,
        slot: SlotRef,
        connection: &ConnectionId,
    ) -> Result<(), RuntimeError> {
        self.detach_current(slot, connection, None, None)
    }

    /// Registry callbacks require the generation originally returned by attach.
    pub(crate) fn project_disconnect(
        &self,
        slot: SlotRef,
        connection: &ConnectionId,
        generation: u64,
    ) -> Result<(), RuntimeError> {
        self.detach_current(slot, connection, Some(generation), None)
    }

    /// The immediate route fence advances the generation. Preserve custody
    /// for the matching physical disconnect without granting it to a stale Arc.
    pub(crate) fn remote_offer_ended(
        &self,
        bound: &Arc<NativeAttachment>,
        offer: &connect_session_runtime::Negotiation,
    ) -> Result<(), RuntimeError> {
        let connection = offer.attachment_id();
        self.turn(bound.slot, |s| {
            let owners = self.owners.lock().unwrap_or_else(|p| p.into_inner());
            if !owners
                .native(bound.slot, connection)
                .is_some_and(|current| Arc::ptr_eq(current, bound))
                || !s
                    .attachment(connection)
                    .is_some_and(|a| a.generation == bound.snapshot().1)
            {
                return (Err(RuntimeError::Stale), Vec::new());
            }
            let Ok(effects) = s.remote_offer_ended(offer, true) else {
                return (Err(RuntimeError::Stale), Vec::new());
            };
            if let Some(a) = s.attachment(connection) {
                bound.current.store(a.generation, Ordering::Release);
            }
            (Ok(()), effects)
        })?
    }

    /// The original replacement record may already have left the hot
    /// service index. Its installed registration owns this physical stay.
    pub(crate) fn withdraw_installed_target(
        &self,
        connection: &ConnectionId,
        bound: &Arc<NativeAttachment>,
    ) -> Result<(), RuntimeError> {
        let Some(original) = &bound.replacement else {
            return Err(RuntimeError::Stale);
        };
        self.turn(bound.slot, |s| {
            let owners = self.owners.lock().unwrap_or_else(|p| p.into_inner());
            if !owners
                .native(bound.slot, connection)
                .is_some_and(|live| Arc::ptr_eq(live, bound))
                || !s
                    .attachment(connection)
                    .is_some_and(|a| a.generation == bound.snapshot().1)
                || !matches!(
                    s.phase(original),
                    Some(
                        connect_session_runtime::MovePhase::Draining { .. }
                            | connect_session_runtime::MovePhase::Alone { .. }
                    )
                )
            {
                return (Err(RuntimeError::Stale), Vec::new());
            }
            let effects = s.withdraw_move_target(original, connection);
            // A credential fence advances the generation before the physical
            // join. Only this registration may detach the retired incarnation.
            if let Some(a) = s.attachment(connection).filter(|_| s.is_fenced(connection)) {
                bound.current.store(a.generation, Ordering::Release);
            }
            (Ok(()), effects)
        })?
    }

    pub(crate) fn disconnect_native(
        &self,
        connection: &ConnectionId,
        binding: &Arc<NativeAttachment>,
    ) -> Result<(), RuntimeError> {
        self.detach_current(binding.slot, connection, None, Some(binding))
    }

    fn detach_current(
        &self,
        slot: SlotRef,
        connection: &ConnectionId,
        expected: Option<u64>,
        native: Option<&Arc<NativeAttachment>>,
    ) -> Result<(), RuntimeError> {
        self.turn(slot, |s| {
            let mut owners = self.owners.lock().unwrap_or_else(|p| p.into_inner());
            let expected = if let Some(bound) = native {
                if !owners
                    .native(slot, connection)
                    .is_some_and(|current| Arc::ptr_eq(current, bound))
                {
                    return (Err(RuntimeError::Stale), Vec::new());
                }
                Some(bound.snapshot().1)
            } else {
                expected
            };
            let removed = owners.native(slot, connection).cloned();
            if expected.is_some_and(|generation| {
                // A cut can finish a pending detach after the physical
                // fence advanced this registration. Only the same Arc can
                // unlink that already retired and permanently fenced stay.
                s.attachment(connection).is_none_or(|a| {
                    a.generation != generation
                        && !(native.is_some()
                            && s.is_fenced(connection)
                            && a.state == AttachmentState::Retired)
                })
            }) || !owners.remove(slot, connection)
            {
                return (Err(RuntimeError::Stale), Vec::new());
            }
            drop(owners);
            let effects = s.detach_device(connection);
            if let Some((bound, after)) = removed.zip(s.attachment(connection)) {
                let _ = bound.detached.set(after.generation);
            }
            (Ok(()), effects)
        })?
    }
}

#[cfg(test)]
mod revoked;
