//! Separate installed authority for the two sides of the original private cut.
use super::*;
use crate::connection_control::private_consultation::active;
use crate::sip_established::{PreparedSipPair, SipPrivateRequest};
use crate::transitions::private_execution::links::media::registration;
use std::sync::Weak;
mod credential_refresh;

/// Original durable Started invitation and its exact captured audience.
/// This is control metadata. It owns neither SQL nor the original Writer,
/// and cannot publish a route until the host stages the actual Core cut.
#[derive(Clone)]
pub struct NativePrivateConsultationSeal {
    owner: Weak<InstallationOwnership>,
    record: String,
    attempt: String,
    effect: String,
    digest: String,
    execution_expires_at: i64,
    pub(super) selection: String,
    pub(super) audience: String,
    members: BTreeSet<String>,
    predecessor: Option<ConsultationPredecessor>,
    credential_origins: std::collections::BTreeMap<String, Arc<NativeMediaOrigin>>,
    cut: crate::transitions::private_execution::AudienceCut,
}

/// The call of one begun consultation is closed to everybody but the
/// consulted person, from the step before the media engine publishes its
/// switch. Whoever holds this says so when the engine published nothing.
pub struct PublicAudienceClosed(crate::transitions::private_execution::AudienceCut);
impl PublicAudienceClosed {
    /// The media engine published nothing for this ask: the call is as it
    /// was. Call it only when that is certain. One atomic write, no lock.
    pub fn nothing_published(&self) {
        self.0.nothing_published();
    }
}

#[cfg(feature = "test-support")]
impl NativePrivateConsultationSeal {
    /// A seal without an installation. Every authority read refuses it.
    pub fn detached_for_test(record: &str) -> Self {
        Self {
            owner: Weak::new(),
            record: record.into(),
            attempt: String::new(),
            effect: String::new(),
            digest: String::new(),
            execution_expires_at: 0,
            selection: String::new(),
            audience: String::new(),
            members: BTreeSet::new(),
            predecessor: None,
            credential_origins: Default::default(),
            cut: crate::transitions::private_execution::AudienceCut::detached(),
        }
    }
}

// Owned only by the bounded, post-Begin consultation read. Long-lived private
// media grants retain their own selected seal, never this whole preparation.
pub(crate) struct PreparedPrivateAudio {
    private: Arc<NativePrivateConsultationSeal>,
    routes: Vec<Seal>,
    phones: Vec<PreparedSipPair>,
}

impl PreparedPrivateAudio {
    pub(crate) fn bind(
        self,
        read: &crate::NativeConsultationRead,
    ) -> Result<Arc<NativePrivateConsultationSeal>> {
        if !read.current() {
            return Err(Error::forbidden());
        }
        let current = self.private.clone();
        let bound = &read.private_audio.get_or_init(|| self).private;
        if !Weak::ptr_eq(&bound.owner, &current.owner)
            || bound.attempt != current.attempt
            || bound.record != current.record
            || bound.effect != current.effect
            || bound.digest != current.digest
        {
            return Err(Error::forbidden());
        }
        Ok(bound.clone())
    }
}

impl NativePrivateConsultationSeal {
    pub(crate) fn capture(
        store: &Store,
        c: &Connection,
        owner: &Arc<InstallationOwnership>,
        record: &str,
        attempt: &str,
        effect: &str,
        digest: &str,
        selection: &str,
        execution_expires_at: i64,
        read: &crate::NativeConsultationRead,
    ) -> Result<PreparedPrivateAudio> {
        let audience = if let Some(bound) = registration(c, record, store.runtime_epoch())? {
            bound.candidate.audience
        } else {
            c
            .query_row(
                "SELECT audience_json FROM consultation_candidate_bindings WHERE operation_record_id=?1 AND runtime_epoch=?2",
                params![record, store.runtime_epoch()],
                |row| row.get(0),
            )
            .optional()
            .map_err(|_| Error::storage())?
            .ok_or_else(Error::forbidden)?
        };
        let selected: serde_json::Value =
            serde_json::from_str(selection).map_err(|_| Error::storage())?;
        let members = selected["private"]
            .as_array()
            .ok_or_else(Error::forbidden)?
            .iter()
            .map(|binding| {
                binding["connection_id"]
                    .as_str()
                    .map(str::to_owned)
                    .ok_or_else(Error::forbidden)
            })
            .collect::<Result<BTreeSet<_>>>()?;
        if members.len() != 2 {
            return Err(Error::forbidden());
        }
        let sealed = Self {
            owner: Arc::downgrade(owner),
            record: record.into(),
            attempt: attempt.into(),
            effect: effect.into(),
            digest: digest.into(),
            execution_expires_at,
            selection: selection.into(),
            audience,
            members,
            predecessor: read.predecessor().cloned(),
            credential_origins: Default::default(),
            cut: crate::transitions::private_execution::audience_cut(c, record, attempt)?,
        };
        let scene = sealed.current(store, c, owner)?;
        let private = Arc::new(sealed);
        let mut routes = Vec::with_capacity(4);
        for target in read.private_native_origins() {
            let sources = read
                .private_native_origins()
                .filter(|s| s.connection_id() != target.connection_id());
            for source in std::iter::once(None).chain(sources.map(Some)) {
                let held = read
                    .media(
                        target.connection_id(),
                        source.map(NativeMediaOrigin::connection_id),
                    )
                    .ok_or_else(Error::forbidden)?;
                let facts = private.checked_scene_route(store, c, target, source, owner, &scene)?;
                routes.push(store.private_audio_base_seal(target, source, held, &private, facts)?);
            }
        }
        let mut phones = Vec::new();
        for (phone, native) in read.private_sip_pairs() {
            let (_, held) = read
                .sip_receive(native.connection_id(), phone.connection_id())
                .ok_or_else(Error::forbidden)?;
            for format in session_media_formats(held.target())
                .into_iter()
                .filter(|format| format.medium == "audio")
            {
                let request = SipPrivateRequest::for_pair(phone.clone(), native.clone(), format)?;
                phones.push(store.prepare_sip_private_audio(c, owner, request, &private, read)?);
            }
        }
        if !read.current() {
            return Err(Error::forbidden());
        }
        Ok(PreparedPrivateAudio {
            private,
            routes,
            phones,
        })
    }

    pub(super) fn credential_origin<'a>(
        &'a self,
        original: &'a NativeMediaOrigin,
    ) -> &'a NativeMediaOrigin {
        self.credential_origins
            .get(original.connection_id())
            .map(AsRef::as_ref)
            .unwrap_or(original)
    }

    /// Close the call to everybody but the consulted person, before the media
    /// engine is given anything to publish. From here on the Store refuses
    /// the caller every other partner, also for rights asked or renewed since
    /// the begin. Only this process knows it. It is one atomic write: it
    /// takes no lock and cannot wait for anything the engine's switch holds.
    pub fn close_public_audience(&self) -> Result<PublicAudienceClosed> {
        self.installation_owner()?;
        self.cut.close();
        Ok(PublicAudienceClosed(self.cut.clone()))
    }

    pub fn depends_on_connection(&self, connection: &str) -> bool {
        serde_json::from_str::<serde_json::Value>(&self.selection)
            .ok()
            .is_some_and(|selection| {
                selection["private"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .chain(std::iter::once(&selection["remote"]))
                    .any(|member| member["connection_id"].as_str() == Some(connection))
            })
    }

    pub fn retains_remote_connection(&self, connection: &str) -> bool {
        serde_json::from_str::<serde_json::Value>(&self.selection)
            .ok()
            .is_some_and(|selection| {
                selection["remote"]["connection_id"].as_str() == Some(connection)
            })
    }

    pub(in crate::peer_authority::connection_media) fn binds_pair(
        &self,
        selection: &str,
        audience: &str,
    ) -> bool {
        self.selection == selection && self.audience == audience
    }

    pub fn record_id(&self) -> &str {
        &self.record
    }

    pub(crate) fn installation_owner(&self) -> Result<Arc<InstallationOwnership>> {
        self.owner
            .upgrade()
            .filter(|owner| owner.current())
            .ok_or_else(Error::forbidden)
    }

    /// Check the exact original reciprocal pair before creating any private
    /// grant. No unused retained endpoint becomes an audio source.
    pub fn selected_pair(&self, target: &str, source: Option<&str>) -> bool {
        self.members.contains(target)
            && source.is_none_or(|source| source != target && self.members.contains(source))
    }

    pub(super) fn require_original(
        &self,
        store: &Store,
        c: &Connection,
        owner: &Arc<InstallationOwnership>,
    ) -> Result<()> {
        if !self
            .owner
            .upgrade()
            .is_some_and(|current| Arc::ptr_eq(&current, owner))
            || !owner.current()
        {
            return Err(Error::forbidden());
        }
        if let Some(bound) = registration(c, &self.record, store.runtime_epoch())? {
            return bound.require_route(
                c,
                &self.record,
                &self.attempt,
                &self.effect,
                &self.digest,
                &self.selection,
                &self.audience,
            );
        }
        let live: bool = c.query_row(
            "SELECT EXISTS(
             SELECT 1 FROM issued_native_consultations n
             JOIN private_execution_operations o ON o.record_id=n.operation_record_id
             JOIN issued_consultation_effects e ON e.operation_record_id=o.record_id AND e.id=n.effect_id
             JOIN consultation_candidate_bindings a ON a.operation_record_id=o.record_id
             WHERE n.operation_record_id=?1 AND n.attempt_id=?2 AND n.effect_id=?3 AND
                   n.plan_digest=?4 AND n.selection_json=?5 AND a.audience_json=?6
               AND n.runtime_epoch=?7 AND a.runtime_epoch=n.runtime_epoch AND n.started=1
               AND n.media_failure IS NULL AND o.cancel_requested=0
               AND o.state IN ('preparing','ready','committing','completed')
               AND e.provider='native-consultation' AND e.attempt=1 AND e.submission_generation=1
               AND e.state IN ('submitting','confirmed')
               AND NOT EXISTS(SELECT 1 FROM issued_native_returns r
                   JOIN issued_consultation_effects f ON f.id=r.effect_id AND f.state='confirmed'
                   WHERE r.consultation_record_id=o.record_id AND r.applied_json IS NOT NULL)
               AND NOT EXISTS(SELECT 1 FROM issued_native_handoffs h
                   JOIN handoff_operations move ON move.record_id=h.operation_record_id
                   JOIN handoff_effects f ON f.id=h.effect_id AND f.operation_record_id=h.operation_record_id AND f.state='confirmed'
                   WHERE h.applied_json IS NOT NULL
                     AND json_extract(move.intent_json,'$.payload_extensions.consultation_record_id')=o.record_id))",
            params![self.record,self.attempt,self.effect,self.digest,self.selection,self.audience,store.runtime_epoch()],
            |row| row.get(0),
        ).map_err(|_| Error::storage())?;
        if !live {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    pub(crate) fn current(
        &self,
        store: &Store,
        c: &Connection,
        owner: &Arc<InstallationOwnership>,
    ) -> Result<active::Established> {
        self.require_original(store, c, owner)?;
        let current = match active::current_switched(store, c, &self.record)? {
            Some(current) => current,
            None => {
                let mut current = active::validate_installed(
                    store,
                    c,
                    &self.record,
                    &self.selection,
                    &self.audience,
                )?;
                active::require_provider(
                    store,
                    c,
                    &self.record,
                    &self.selection,
                    &self.audience,
                    &mut current,
                )?;
                current.expires_at = current.expires_at.min(self.execution_expires_at);
                current
            }
        };
        if !self.members.contains(&current.primary)
            || !self.members.contains(&current.candidate)
            || current.primary == current.candidate
            || crate::now() >= current.expires_at
        {
            return Err(Error::forbidden());
        }
        Ok(current)
    }

    pub(super) fn checked_route(
        &self,
        store: &Store,
        c: &Connection,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        owner: &Arc<InstallationOwnership>,
    ) -> Result<CheckedFacts> {
        let private = self.current(store, c, owner)?;
        self.checked_scene_route(store, c, target, source, owner, &private)
    }

    fn checked_scene_route(
        &self,
        store: &Store,
        c: &Connection,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        owner: &Arc<InstallationOwnership>,
        private: &active::Established,
    ) -> Result<CheckedFacts> {
        if !self.selected_pair(
            target.connection_id(),
            source.map(NativeMediaOrigin::connection_id),
        ) || private.session != target.session_id()
        {
            return Err(Error::forbidden());
        }
        let may_subscribe = subscription_permission(c, target)?;
        if source.is_some() && !may_subscribe {
            return Err(Error::forbidden());
        }
        let (target_view, source_view, mut scopes, view_expiry) =
            if let Some(prior) = &self.predecessor {
                // The private seal's Started selection and full physical audience
                // are already revalidated above. Bind the exact new candidate.
                prior.views(
                    store,
                    c,
                    &self.record,
                    &private.candidate,
                    target,
                    source,
                    ReadPurpose::InstalledPrivateMedia,
                    Some(owner),
                )?
            } else {
                views_for_with_runtime(
                    store,
                    c,
                    target,
                    source,
                    ReadPurpose::InstalledPrivateMedia,
                    Some(owner),
                )?
            };
        scopes.extend_from_slice(&private.scopes);
        let mut keys = BTreeSet::from([Key::new("private-consultation", &self.record, None)]);
        attach_keys(c, target, &target_view, &mut keys)?;
        if let Some((source, view)) = source.zip(source_view.as_ref()) {
            attach_keys(c, source, view, &mut keys)?;
        }
        self.attach_physical_dependencies(c, &mut keys, None, private.remote_checked)?;
        Ok(CheckedFacts {
            captured: Capture {
                target: Rights::capture_selected(&target_view)?,
                source: source_view
                    .as_ref()
                    .map(Rights::capture_selected)
                    .transpose()?,
                may_subscribe,
                // Keep the original per-side delegated, enrollment and
                // physical expiry. Receipt progress cannot extend this epoch.
                expires_at: private.expires_at.min(view_expiry),
            },
            target: target_view,
            source: source_view,
            scopes: AuthorityScope::merged(&scopes)?,
            keys,
            may_subscribe,
        })
    }

    pub(super) fn attach_physical_dependencies(
        &self,
        c: &Connection,
        keys: &mut BTreeSet<Key>,
        exclude: Option<&str>,
        with_remote: bool,
    ) -> Result<()> {
        let selected: serde_json::Value =
            serde_json::from_str(&self.selection).map_err(|_| Error::storage())?;
        let session: String = c
            .query_row(
                "SELECT session_id FROM private_execution_operations WHERE record_id=?1",
                [&self.record],
                |row| row.get(0),
            )
            .map_err(|_| Error::storage())?;
        attach_physical_bindings(
            c,
            &session,
            &selected,
            &self.credential_origins,
            exclude,
            with_remote,
            keys,
        )
    }
}

/// Everything the physical members of one private selection depend on: both
/// private people and, unless the pair alone is asked for, the person who
/// waits outside.
pub(crate) fn attach_physical_bindings(
    c: &Connection,
    session: &str,
    selected: &serde_json::Value,
    origins: &std::collections::BTreeMap<String, Arc<NativeMediaOrigin>>,
    exclude: Option<&str>,
    with_remote: bool,
    keys: &mut BTreeSet<Key>,
) -> Result<()> {
    let private = selected["private"].as_array().ok_or_else(Error::storage)?;
    for binding in private
        .iter()
        .chain(with_remote.then_some(&selected["remote"]))
    {
        let connection = binding["connection_id"]
            .as_str()
            .ok_or_else(Error::storage)?;
        if exclude == Some(connection) {
            continue;
        }
        keys.insert(Key::new("connection", connection, None));
        let held = crate::peer_authority::held_connection(c, session, connection)?;
        let credential = if let Some(origin) = origins
            .get(connection)
            .map(AsRef::as_ref)
            .or_else(|| held.as_ref().map(|live| live.origin()))
        {
            Some((
                origin
                    .binding
                    .credentials
                    .last()
                    .ok_or_else(Error::forbidden)?
                    .clone(),
                origin.offer_record_id().to_owned(),
                origin.credential_epoch(),
            ))
        } else {
            c.query_row("SELECT n.credential_id,n.operation_record_id,COALESCE((SELECT max(b.epoch) FROM current_native_rotations b WHERE b.parent_record_id=n.operation_record_id AND b.runtime_epoch=n.attempt_runtime AND b.state='applied'),0) FROM current_native_sources n WHERE n.connection_id=?1", [connection], |row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,u64>(2)?))).optional().map_err(|_|Error::storage())?
        };
        if let Some((credential, parent, epoch)) = &credential {
            keys.insert(Key::new("credential", credential, None));
            keys.insert(Key::new(
                "credential-epoch",
                parent,
                Some(&epoch.to_string()),
            ));
        }
        for (relation, field) in [
            ("credential", "credential_id"),
            ("signing-key", "key_id"),
            ("device", "device_id"),
            ("endpoint", "endpoint_id"),
            ("participant", "participant_id"),
        ] {
            if relation == "credential" && credential.is_some() {
                continue;
            }
            if let Some(id) = binding[field].as_str() {
                keys.insert(Key::new(relation, id, None));
            }
        }
        let identity: Option<String> = match &held {
            Some(live) => Some(live.identity()?.to_owned()),
            None => c
                .query_row(
                    "SELECT identity_id FROM current_native_connections WHERE id=?1",
                    [connection],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|_| Error::storage())?,
        };
        if let Some(identity) = identity {
            keys.insert(Key::new("identity", &identity, None));
        }
    }
    Ok(())
}

impl Store {
    /// Actual decoded confirmation establishes a physical lifetime. Reissue
    /// only this original selected route under current signed physical facts,
    /// so the execution operation's short cutoff does not mute an established
    /// consultation. Its earlier epoch keeps the original expiry.
    pub fn install_confirmed_native_private_audio<T: Send + Sync + 'static>(
        &self,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        private: &Arc<NativePrivateConsultationSeal>,
        footprint: &EstablishedRtpFootprint,
        install: impl FnOnce(&NativeEstablishedMediaFacts<'_>) -> Result<T>,
    ) -> Result<NativeEstablishedMedia<T>> {
        let owner = current_owner(self, target)?;
        let confirmed = |c: &Connection| {
            // The recorded switch, never Core's word alone, renews a route.
            if active::current_switched(self, c, private.record_id())?.is_none() {
                return Err(Error::forbidden());
            }
            private.checked_route(self, c, target, source, &owner)
        };
        let scopes = {
            let c = self.try_connection()?;
            confirmed(&c)?.scopes
        };
        let interval = self.try_acquire_authority(&scopes)?;
        // Re-read this consultation under its complete authority interval. A
        // physical speaker can still carry a previous public handoff's history.
        let facts = snapshot::current_under(self, &interval, |c| {
            let facts = confirmed(c)?;
            let scopes = facts.scopes.clone();
            Ok((facts, scopes))
        })?;
        let held = NativeMediaRead {
            target: facts.target.clone(),
            source: facts.source.clone(),
            _scopes: interval,
            owner,
            expires_at: facts.captured.expires_at,
            may_subscribe: facts.may_subscribe,
            _live: None,
            _source_live: None,
            established: None,
        };
        let seal = self
            .private_audio_base_seal(target, source, &held, private, facts)?
            .selected_private_audio(footprint)?;
        self.publish_native_established(&held, seal, install)
    }

    /// Stage only a selected duplex-private side or its exact directed pair.
    /// Service must keep the returned epoch hidden behind the actual Core cut.
    pub fn stage_native_private_audio<T: Send + Sync + 'static>(
        &self,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        read: &crate::NativeConsultationRead,
        private: &Arc<NativePrivateConsultationSeal>,
        footprint: &EstablishedRtpFootprint,
        install: impl FnOnce(&NativeEstablishedMediaFacts<'_>) -> Result<T>,
    ) -> Result<NativeEstablishedMedia<T>> {
        if read.origin().record_id() != private.record_id() || !read.current() {
            return Err(Error::forbidden());
        }
        let held = read
            .media(
                target.connection_id(),
                source.map(NativeMediaOrigin::connection_id),
            )
            .ok_or_else(Error::forbidden)?;
        let prepared = read.prepared_private_audio(private)?;
        // Only the Store-issued origins originally selected for this read can
        // narrow its capture to the actual codec/port footprint supplied by Core.
        let sealed = prepared
            .routes
            .iter()
            .find(|r| {
                same_origin(&r.target, target)
                    && match (r.source.as_ref(), source) {
                        (Some(original), Some(actual)) => same_origin(original, actual),
                        (None, None) => true,
                        _ => false,
                    }
            })
            .ok_or_else(Error::forbidden)?;
        self.publish_native_established(held, sealed.selected_private_audio(footprint)?, install)
    }

    fn private_audio_base_seal(
        &self,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        held: &NativeMediaRead,
        private: &Arc<NativePrivateConsultationSeal>,
        facts: CheckedFacts,
    ) -> Result<Seal> {
        if !self.authority_covers(held.interval(), &facts.scopes)
            || facts.target.runtime_connection_id != held.target().runtime_connection_id
            || facts
                .source
                .as_ref()
                .map(|view| &view.runtime_connection_id)
                != held.source().map(|view| &view.runtime_connection_id)
        {
            return Err(Error::forbidden());
        }
        Ok(Seal {
            captured: facts.captured,
            target: target.clone(),
            source: source.cloned(),
            keys: facts.keys,
            replacement: None,
            private: Some(private.clone()),
            private_replacement: None,
            private_return: None,
            handoff: None,
        })
    }
}

impl crate::NativeConsultationRead {
    fn prepared_private_audio(
        &self,
        private: &Arc<NativePrivateConsultationSeal>,
    ) -> Result<&PreparedPrivateAudio> {
        self.private_audio
            .get()
            .filter(|p| Arc::ptr_eq(&p.private, private))
            .ok_or_else(Error::forbidden)
    }

    /// The phone facts captured before the Core cut for this exact pair.
    pub(crate) fn prepared_sip_pair(
        &self,
        private: &Arc<NativePrivateConsultationSeal>,
        request: &SipPrivateRequest,
    ) -> Result<&PreparedSipPair> {
        self.prepared_private_audio(private)?
            .phones
            .iter()
            .find(|pair| pair.matches(request))
            .ok_or_else(Error::forbidden)
    }
}

pub(crate) fn same_origin(original: &NativeMediaOrigin, actual: &NativeMediaOrigin) -> bool {
    Arc::ptr_eq(&original.metadata, &actual.metadata)
        && original.credential_epoch() == actual.credential_epoch()
        && original.runtime_connection_id() == actual.runtime_connection_id()
        && original.generation() == actual.generation()
}

impl Seal {
    fn selected_private_audio(&self, footprint: &EstablishedRtpFootprint) -> Result<Arc<Seal>> {
        if footprint.target.is_empty()
            || footprint
                .target
                .iter()
                .chain(footprint.source.iter().flatten())
                .any(|f| f.medium != "audio")
        {
            return Err(Error::forbidden());
        }
        self.selected(footprint)
    }
}
