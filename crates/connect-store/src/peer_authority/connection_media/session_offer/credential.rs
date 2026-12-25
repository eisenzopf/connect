//! Rebinding changes the signer of one physical connection. The offer,
//! membership, selected streams and the lease owning retirement survive.
//! Old observations keep their original credential and become invalid.
use super::*;
use crate::peer_authority::connection_projection::DirectSignature;
use crate::runtime_membership::ConnectionScope;

impl Active {
    pub(in crate::peer_authority::connection_media) fn refresh_revision(&self) -> Result<u64> {
        if !self.current()
            || self.phase.load(Ordering::Acquire) != READY
            || self.credential_phase.load(Ordering::Acquire) != READY
            || !self.presence.active()
        {
            return Err(Error::forbidden());
        }
        let slot = self.control.lock().map_err(|_| Error::storage())?;
        // A private ICE attempt holds the same slot, an uncertain one too.
        if slot.held.is_some() || slot.ice.is_some() {
            return Err(Error::new(
                "authority-busy",
                "An earlier control still owns this connection",
            ));
        }
        self.revision()
    }
}

impl NativeMediaOrigin {
    /// The signer this Connection rests on, whether or not it is published.
    pub(in crate::peer_authority::connection_media) fn lease_signer(
        &self,
    ) -> Option<lease_rule::Credential> {
        let active = match &self.attempt {
            NativeMediaAdmission::Session(active) => active,
            NativeMediaAdmission::Runtime(runtime) => runtime.activated.active(),
            _ => return None,
        };
        let witness = active.custody_credential(active.phase.load(Ordering::Acquire));
        Some(lease_rule::Credential {
            epoch: active.credential_epoch,
            until: witness.deadline(),
            revoked: witness.revoked(),
        })
    }

    pub(in crate::peer_authority::connection_media) fn retire_unpublished_credential(&self) {
        if let Some(active) = self.session_active() {
            if active
                .credential_phase
                .compare_exchange(PENDING, RETIRED, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                active.phase_changed.notify(usize::MAX);
            }
        }
    }

    #[cfg(feature = "test-support")]
    pub fn retained_stream_revision_for_test(&self) -> Result<u64> {
        self.session_active()
            .ok_or_else(Error::forbidden)?
            .revision()
    }

    /// Commit the exact retained receiver revision observed by the adapter
    /// on a published public cut. A later or unrelated lease cannot move.
    /// `gates` are the streams whose state that same cut changed.
    pub fn observe_replacement_receiver(
        self: &Arc<Self>,
        before: u64,
        after: u64,
        gates: &[connect_protocol::native_audience::AudienceStreamState],
    ) -> Result<()> {
        let active = self.session_active().ok_or_else(Error::forbidden)?;
        let owner = self.owner.upgrade().ok_or_else(Error::forbidden)?;
        check_original_runtime(self, &owner)?;
        if self.rtp_credential_projection.is_some()
            || active.phase.load(Ordering::Acquire) != READY
            || !(after == before || before.checked_add(1) == Some(after))
            || !owner
                .session_offers
                .lookup(self.session_id(), self.connection_id())?
                .is_some_and(|registered| Arc::ptr_eq(&registered, self))
        {
            return Err(Error::forbidden());
        }
        let control = active.control.lock().map_err(|_| Error::storage())?;
        if control.held.is_some() || control.ice.is_some() {
            return Err(Error::forbidden());
        }
        active
            .stream_revision
            .compare_exchange(before, after, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| Error::forbidden())?;
        if after != before {
            active.streams()?.audience(before, after, gates);
        }
        Ok(())
    }

    pub(in crate::peer_authority::connection_media) fn same_session_lease(
        &self,
        other: &Self,
    ) -> bool {
        matches!((self.session_active(), other.session_active()),
            (Some(a), Some(b)) if Arc::ptr_eq(&a.phase, &b.phase))
    }

    pub(in crate::peer_authority::connection_media) fn credential_matches(&self) -> bool {
        match self.session_active() {
            Some(a) => {
                self.credential_epoch == a.credential_epoch
                    && self.binding.credentials.last() == Some(&a.actor.credential_id)
                    && match a.credential_phase.load(Ordering::Acquire) {
                        READY => true,
                        PENDING => self.rtp_credential_projection.is_some(),
                        _ => false,
                    }
            }
            None => self.credential_epoch == 0,
        }
    }

    pub(in crate::peer_authority::connection_media) fn stage_session_credential(
        &mut self,
        owner: &Arc<InstallationOwnership>,
        meta: &CredentialMetadata,
        key: &PeerSigningKey,
    ) -> Result<u64> {
        let old = self.session_active().ok_or_else(Error::forbidden)?;
        let revision = old.refresh_revision()?;
        let audience = old.control_audience()?;
        // Consent may keep key presses only. Such a signer renews the
        // connection, and `media_facts` then refuses all of its media.
        if !["connection.offer", "dtmf.send", "dtmf.receive"]
            .iter()
            .any(|operation| meta.actor.permits(operation))
        {
            return Err(Error::forbidden());
        }
        if !audience.matches_principal(meta)
            || old.credential_epoch + 1 != self.credential_epoch
            || old.endpoint.tenant != meta.tenant_id
            || self.public_key != key.public_key
        {
            return Err(Error::forbidden());
        }
        owner.memberships.connection(
            &meta.actor,
            ConnectionScope {
                tenant: &meta.tenant_id,
                conversation: self.conversation_id(),
                session: self.session_id(),
                participant: self.participant_id(),
                epoch: self.membership_epoch(),
                subjects: audience.recipients,
                epochs: Some(audience.epochs),
            },
        )?;
        let mut sources = credential_witness::Sources::default();
        sources.signed(meta, &self.binding);
        let credentials = sources
            .pin(owner, self.expires_at)?
            .ok_or_else(Error::forbidden)?;
        let signed = if meta.enrollment.is_none() && meta.user_authorization.is_none() {
            let signature = DirectSignature {
                installation: meta.installation_id.clone(),
                issued: meta.issued_at,
                algorithm: key.algorithm,
                not_before: key.not_before,
                expires: key.expires_at,
            };
            Some(signed::Live::pin(
                signature,
                &meta.actor,
                owner,
                self.expires_at,
                &credentials,
            )?)
        } else {
            None
        };
        let control = old.control.lock().map_err(|_| Error::storage())?;
        if control.ice.is_some() || control.held.is_some() || old.revision()? != revision {
            return Err(Error::forbidden());
        }
        let next = Arc::new(Active {
            record: old.record.clone(),
            slot: old.slot.clone(),
            ready_sequence: old.ready_sequence.clone(),
            ready_streams: old.ready_streams.clone(),
            actor: meta.actor.clone(),
            signed,
            view: old.view.clone(),
            endpoint: old.endpoint.clone(),
            credentials: credentials.clone(),
            generation: old.generation.clone(),
            presence: old.presence.clone(),
            scopes: old.scopes.clone(),
            until: old.until,
            phase: old.phase.clone(),
            phase_changed: old.phase_changed.clone(),
            credential_epoch: self.credential_epoch,
            credential_phase: AtomicU8::new(PENDING),
            admission: old.admission.clone(),
            pending_controller: old.pending_controller.clone(),
            stream_revision: revision.into(),
            revision_changed: old.revision_changed.clone(),
            catalog: arc_swap::ArcSwapOption::new(old.catalog.load_full()),
            control: std::sync::Mutex::new(control.clone()),
            streams: old.streams.clone(),
            audience: old.audience.clone(),
            topology_floor: old.topology_floor.clone(),
            first_flow: old.first_flow.clone(),
        });
        drop(control);
        // A moved device keeps its own provenance: the device it replaced,
        // its private pair and its topology floor outlive this signer.
        let attempt = match &self.attempt {
            NativeMediaAdmission::Runtime(moved) => {
                NativeMediaAdmission::Runtime(Arc::new(moved.renewed(next, credentials)))
            }
            _ => NativeMediaAdmission::Session(next),
        };
        self.attempt = attempt;
        Ok(revision)
    }

    pub(in crate::peer_authority::connection_media) fn bind_session_credential<'a>(
        &'a self,
        next: &'a Self,
        revision: u64,
    ) -> Result<impl FnOnce() + 'a> {
        let (Some(old), Some(new)) = (self.session_active(), next.session_active()) else {
            return Err(Error::forbidden());
        };
        if !self.same_session_lease(next)
            || !new.current()
            || old.refresh_revision()? != revision
            || new.revision()? != revision
            || new.credential_epoch != old.credential_epoch + 1
            || new.credential_phase.load(Ordering::Acquire) != PENDING
        {
            return Err(Error::forbidden());
        }
        Ok(move || {
            old.credential_phase.store(RETIRED, Ordering::Release);
            new.credential_phase.store(READY, Ordering::Release);
        })
    }

    pub(in crate::peer_authority::connection_media) fn credential_changed(&self) {
        if let Some(active) = self.session_active() {
            active.phase_changed.notify(usize::MAX);
        }
    }
}
