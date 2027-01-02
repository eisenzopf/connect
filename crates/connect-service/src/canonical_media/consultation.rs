//! Exact scene-issued private audience approval under one bounded current read.
use super::*;
use connect_store::{NativeConsultationRead, NativeHandoffRead, NativeMediaRead, NativeReturnRead};

#[derive(Clone)]
pub(crate) enum AudienceRead {
    Consult(
        Arc<NativeConsultationRead>,
        Arc<connect_store::NativePrivateConsultationSeal>,
    ),
    Return(Arc<NativeReturnRead>),
    Handoff(Arc<NativeHandoffRead>),
}
impl AudienceRead {
    pub(super) fn current(&self) -> bool {
        match self {
            Self::Consult(r, _) => r.current(),
            Self::Return(r) => r.current(),
            Self::Handoff(r) => r.current(),
        }
    }
    pub fn expires_at(&self) -> i64 {
        match self {
            Self::Consult(r, _) => r.expires_at(),
            Self::Return(r) => r.expires_at(),
            Self::Handoff(r) => r.expires_at(),
        }
    }
    fn sip(&self, id: &str) -> Option<Arc<connect_store::SipAudienceRead>> {
        match self {
            Self::Consult(r, _) => r.sip(id),
            Self::Return(r) => r.sip(id),
            Self::Handoff(r) => r.sip(id),
        }
    }
    fn sip_receive(
        &self,
        native: &str,
        sip: &str,
    ) -> Option<(&connect_store::SipAudienceRead, &NativeMediaRead)> {
        match self {
            Self::Consult(r, _) => r.sip_receive(native, sip),
            Self::Return(r) => r.sip_receive(native, sip),
            Self::Handoff(r) => r.sip_receive(native, sip),
        }
    }
    fn sip_send(
        &self,
        sip: &str,
        native: &str,
    ) -> Option<(&connect_store::SipAudienceRead, &NativeMediaRead)> {
        match self {
            Self::Consult(r, _) => r.sip_send(sip, native),
            Self::Return(r) => r.sip_send(sip, native),
            Self::Handoff(r) => r.sip_send(sip, native),
        }
    }
    /// A handoff of devices alone never waits for the telephone registry.
    fn has_phones(&self) -> bool {
        !matches!(self, Self::Handoff(r) if !r.keeps_phone())
    }
    fn media(&self, target: &str, source: Option<&str>) -> Option<&NativeMediaRead> {
        match self {
            Self::Consult(r, _) => r.media(target, source),
            Self::Return(r) => r.media(target, source),
            Self::Handoff(r) => r.media(target, source),
        }
    }
}
use rvoip_core::staged_streams::audience::AudioAudiencePlan;

/// Core publishes video inside an audience change only for a device replacement,
/// and that is the one step there that can fail after the change has begun. A
/// plan without one therefore changed nothing whenever Core returns an error.
pub(crate) fn changes_nothing_on_error(plan: &AudioAudiencePlan) -> connect_protocol::Result<()> {
    if plan.replacement_request().is_some() {
        return Err(connect_protocol::Error::forbidden());
    }
    Ok(())
}

pub(crate) struct AudienceInvocation {
    pub policy: Arc<Policy>,
    pub plan: AudioAudiencePlan,
    pub read: AudienceRead,
    pub cancel: tokio_util::sync::CancellationToken,
}
impl AudienceInvocation {
    pub(crate) fn sip_read(
        &self,
        connection: &rvoip_core::ids::ConnectionId,
        source: &str,
        intent: &MediaControlIntent<'_>,
    ) -> ControlResult<Arc<connect_store::SipAudienceRead>> {
        let plan = match (intent, &self.read) {
            (
                MediaControlIntent::AudioAudience { plan },
                AudienceRead::Consult(..) | AudienceRead::Return(_),
            )
            | (MediaControlIntent::Handoff { plan }, AudienceRead::Handoff(_)) => *plan,
            _ => return Err(StreamControlError::Authority),
        };
        if !self.read.current() || self.cancel.is_cancelled() || !self.plan.same_intent(plan) {
            return Err(StreamControlError::Authority);
        }
        let private = plan.request().private_connections.contains(connection);
        let changed = plan.request().receivers.get(connection);
        let allowed = match &self.read {
            AudienceRead::Consult(r, _) if r.is_private_sip(source) => private && changed.is_some(),
            AudienceRead::Consult(r, _) if r.is_retained_sip(source) => {
                !private && changed.is_some_and(|s| s.is_empty())
            }
            AudienceRead::Return(r) if r.is_primary_sip(source) || r.is_candidate_sip(source) => {
                private && changed.is_none()
            }
            AudienceRead::Consult(..) | AudienceRead::Return(_) => !private && changed.is_none(),
            // The kept caller is in the new audience and hears someone new.
            AudienceRead::Handoff(_) => private && changed.is_some(),
        };
        if !allowed {
            return Err(StreamControlError::Authority);
        }
        self.read.sip(source).ok_or(StreamControlError::Authority)
    }
    pub(crate) fn expires_at(&self) -> i64 {
        self.read.expires_at()
    }
    fn owner(&self, target: &Connection, route: bool) -> ControlResult<MediaOwner> {
        if !self.read.current() || self.cancel.is_cancelled() {
            return Err(StreamControlError::Authority);
        }
        let read = self
            .read
            .media(target.origin.connection_id(), None)
            .ok_or(StreamControlError::Authority)?;
        let owner = target.owner(read.target(), &target.principal, route)?;
        target
            .activation()?
            .ok_or(StreamControlError::NotReady)?
            .current(owner)
    }
}
struct HeldAudience {
    invocation: Arc<AudienceInvocation>,
    target: Arc<Connection>,
    owner: MediaOwner,
}
impl MediaAuthorityLease for HeldAudience {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn control_owner(&self) -> ControlResult<Box<MediaOwner>> {
        Ok(Box::new(self.invocation.owner(&self.target, false)?))
    }
    fn control_receive(&self, source: &MediaSource) -> ControlResult<Box<MediaOwner>> {
        let i = &self.invocation;
        let sip = if i.read.has_phones() {
            i.policy.sip_audience_target(&source.connection)?
        } else {
            None
        };
        if let Some(leg) = sip {
            let (phone, target) = i
                .read
                .sip_receive(self.target.origin.connection_id(), &leg.source_id()?)
                .ok_or(StreamControlError::Authority)?;
            if !i.read.current()
                || !phone.current()
                || !target.current()
                || !target.permits_subscriptions()
            {
                return Err(StreamControlError::Authority);
            }
            leg.source_matches(source, phone)?;
            return Ok(Box::new(i.owner(&self.target, true)?));
        }
        let source_entry = i.policy.entry(&source.connection)?;
        let read = i
            .read
            .media(
                self.target.origin.connection_id(),
                Some(source_entry.origin.connection_id()),
            )
            .ok_or(StreamControlError::Authority)?;
        if !read.permits_subscriptions() {
            return Err(StreamControlError::Authority);
        }
        source_matches(
            source,
            &source_entry,
            read.source().ok_or(StreamControlError::Authority)?,
        )?;
        Ok(Box::new(i.owner(&self.target, true)?))
    }
    fn control_participant_receive(
        &self,
        source: &rvoip_core::staged_streams::MediaParticipantSource,
    ) -> ControlResult<Box<MediaOwner>> {
        let i = &self.invocation;
        let sip = if i.read.has_phones() {
            i.policy.sip_audience_target(&source.connection)?
        } else {
            None
        };
        if let Some(leg) = sip {
            let (phone, target) = i
                .read
                .sip_receive(self.target.origin.connection_id(), &leg.source_id()?)
                .ok_or(StreamControlError::Authority)?;
            if !i.read.current()
                || !phone.current()
                || !target.current()
                || !target.permits_subscriptions()
            {
                return Err(StreamControlError::Authority);
            }
            leg.participant_source_matches(source, phone)?;
            return Ok(Box::new(i.owner(&self.target, true)?));
        }
        let source_entry = i.policy.entry(&source.connection)?;
        let read = i
            .read
            .media(
                self.target.origin.connection_id(),
                Some(source_entry.origin.connection_id()),
            )
            .ok_or(StreamControlError::Authority)?;
        if !i.read.current() || !read.permits_subscriptions() {
            return Err(StreamControlError::Authority);
        }
        Ok(Box::new(i.policy.participant_receive_owner(
            &self.target,
            read.target(),
            &self.target.principal,
            source,
            &source_entry,
            read.source().ok_or(StreamControlError::Authority)?,
        )?))
    }
}
impl Policy {
    /// A line that the running Session moved a call to, once it is on the call.
    pub(super) fn moved_line(
        &self,
        id: &rvoip_core::ids::ConnectionId,
    ) -> ControlResult<Option<(Arc<owner_telephone::line::Line>, owner_program::Party)>> {
        Ok(match self.staged_targets.active(id)? {
            Some(owner_targets::Active::Telephone(line)) => {
                owner_program::Party::of(&line).map(|party| (line, party))
            }
            _ => None,
        })
    }
    fn moved_audience_target(
        &self,
        id: &rvoip_core::ids::ConnectionId,
    ) -> ControlResult<Option<SipAudienceLeg>> {
        let line = self.moved_line(id)?;
        Ok(line.map(|(line, party)| SipAudienceLeg::Installed(line, party)))
    }
    fn sip_audience_target(
        &self,
        id: &rvoip_core::ids::ConnectionId,
    ) -> ControlResult<Option<SipAudienceLeg>> {
        if let Some(leg) = self.initial_target(id)? {
            return Ok(Some(SipAudienceLeg::Initial(leg)));
        }
        if let Some(leg) = self
            .telephone_target(id)?
            .filter(|leg| leg.established_origin().is_some())
        {
            return Ok(Some(SipAudienceLeg::Established(leg)));
        }
        self.moved_audience_target(id)
    }
    pub(crate) fn observe_sip_audio_audience_commit(
        &self,
        connection: &rvoip_core::ids::ConnectionId,
        commit: &rvoip_core::staged_streams::audience::AudioAudienceCommit,
        invocation: &AudienceInvocation,
    ) -> ControlResult<Option<()>> {
        let Some(leg) = self.sip_audience_target(connection)? else {
            return Ok(None);
        };
        let intent = MediaControlIntent::AudioAudience {
            plan: &invocation.plan,
        };
        let read = invocation.sip_read(connection, &leg.source_id()?, &intent)?;
        let previous = invocation
            .plan
            .expected_receiver_revisions()
            .get(connection)
            .copied()
            .ok_or(StreamControlError::Authority)?;
        match (&leg, read.as_ref()) {
            (SipAudienceLeg::Initial(leg), connect_store::SipAudienceRead::Initial(read)) => {
                leg.observe_audio_audience_commit(read, commit, previous)?
            }
            (
                SipAudienceLeg::Established(leg),
                connect_store::SipAudienceRead::Established(read),
            ) => {
                leg.established_owner(read)?;
                let controller = leg.controller()?;
                let (before, after) = commit.revisions_for(&controller)?;
                if before != previous || before.checked_add(1) != Some(after) {
                    return Err(StreamControlError::Authority);
                }
                leg.observe_audience(commit)?;
            }
            (
                SipAudienceLeg::Installed(line, _),
                connect_store::SipAudienceRead::Installed(read),
            ) => {
                leg.owner(&connect_store::SipAudienceRead::Installed(read.clone()))?;
                line.observe_audience(commit, previous)?;
            }
            _ => return Err(StreamControlError::Authority),
        }
        Ok(Some(()))
    }
    /// The phone's side of a finished handoff. A device answers `None`.
    pub(crate) fn observe_phone_handoff_commit(
        &self,
        connection: &rvoip_core::ids::ConnectionId,
        commit: &rvoip_core::staged_streams::audience::AudioAudienceCommit,
        previous: Option<u64>,
    ) -> ControlResult<Option<()>> {
        let Some(leg) = self.sip_audience_target(connection)? else {
            return Ok(None);
        };
        let previous = previous.ok_or(StreamControlError::Authority)?;
        match &leg {
            SipAudienceLeg::Initial(leg) => leg.observe_commit(commit, previous)?,
            SipAudienceLeg::Established(leg) => {
                let (before, after) = commit.revisions_for(&leg.controller()?)?;
                if before != previous || before.checked_add(1) != Some(after) {
                    return Err(StreamControlError::Authority);
                }
                leg.observe_audience(commit)?;
            }
            SipAudienceLeg::Installed(line, _) => line.observe_audience(commit, previous)?,
        }
        Ok(Some(()))
    }
    /// The Store's name for a party of a switch, on a device or on a phone.
    pub(crate) fn scene_connection_id(
        &self,
        id: &rvoip_core::ids::ConnectionId,
    ) -> ControlResult<String> {
        if let Some(leg) = self.sip_audience_target(id)? {
            return leg.source_id();
        }
        Ok(self.entry(id)?.origin.connection_id().to_owned())
    }
    pub(super) fn consultation_control(
        &self,
        scope: &MediaScope<'_>,
        intent: &MediaControlIntent<'_>,
        i: &AudienceInvocation,
    ) -> ControlResult<MediaControl> {
        if !std::ptr::eq(self, Arc::as_ptr(&i.policy)) || !i.read.current() {
            return Err(StreamControlError::Authority);
        }
        let plan = match (intent, &i.read) {
            (MediaControlIntent::Handoff { plan }, AudienceRead::Handoff(_)) => *plan,
            (
                MediaControlIntent::AudioAudience { plan },
                AudienceRead::Consult(..) | AudienceRead::Return(_),
            ) => *plan,
            _ => return Err(StreamControlError::Authority),
        };
        if !i.plan.same_intent(plan) {
            return Err(StreamControlError::Authority);
        }
        // Every other phone has its own policy, which asks for itself.
        if let Some(leg) = self.moved_audience_target(scope.connection)? {
            return i.sip_control(leg, scope, intent);
        }
        let target = self.entry(scope.connection)?;
        self.scope(scope, &target)?;
        let owner = i.owner(&target, false)?;
        let remaining = (i.read.expires_at() - chrono::Utc::now().timestamp()).max(0) as u64;
        let invocation = Arc::new(AudienceInvocation {
            policy: i.policy.clone(),
            plan: i.plan.clone(),
            read: i.read.clone(),
            cancel: i.cancel.clone(),
        });
        MediaControl::new(
            Box::new(HeldAudience {
                invocation,
                target,
                owner,
            }),
            i.cancel.clone(),
            tokio::time::Instant::now() + Duration::from_secs(remaining),
        )
    }
    pub(crate) fn scene_sip_origins(
        &self,
        session: &str,
    ) -> ControlResult<Vec<connect_store::SipAudienceOrigin>> {
        let initial = self
            .initial_targets
            .lock()
            .map_err(denied)?
            .session(session);
        let mut origins = initial
            .owners()
            .filter(|leg| !leg.cancel.is_cancelled())
            .filter_map(|leg| leg.media.get().cloned())
            .filter(|source| source.source().session_id == session)
            .map(connect_store::SipAudienceOrigin::Initial)
            .collect::<Vec<_>>();
        let established = self
            .telephone_targets
            .lock()
            .map_err(denied)?
            .session(session);
        origins.extend(
            established
                .owners()
                .filter_map(|leg| leg.established_origin())
                .filter(|source| source.snapshot().session_id == session)
                .map(connect_store::SipAudienceOrigin::Established),
        );
        Ok(origins)
    }
    pub(crate) fn scene_origins(
        &self,
        session: &str,
    ) -> ControlResult<Vec<Arc<NativeMediaOrigin>>> {
        Ok(self
            .scene_entries(session)?
            .values()
            .map(|v| v.origin.clone())
            .collect())
    }
    /// An original private receive depends on at most three physical owners.
    pub(crate) fn private_route_entries(
        &self,
        session: &str,
        mut ids: [&ConnectionId; 3],
    ) -> ControlResult<PrivateRouteEntries> {
        ids.sort_unstable();
        let map = self.entries.snapshot().map_err(denied)?;
        Ok(std::array::from_fn(|i| {
            if i > 0 && ids[i] == ids[i - 1] {
                return None;
            }
            map.get(ids[i])
                .filter(|entry| entry.origin.session_id() == session)
                .cloned()
        }))
    }
    /// Retain exact registry incarnations before acquiring Store readers or
    /// entering Core. These objects carry no current authorization by themselves.
    pub(crate) fn scene_entries(
        &self,
        session: &str,
    ) -> ControlResult<BTreeMap<ConnectionId, Arc<Connection>>> {
        // Control and packet callers retain exact incarnations from the last
        // complete immutable publication. No writer mutex spans this metadata
        // lookup; existing Store/Core current checks still grant actual IO.
        Ok(self
            .entries
            .snapshot()
            .map_err(denied)?
            .session(session)
            .filter(|v| v.origin.session_id() == session)
            .map(|v| {
                (
                    ConnectionId::from_string(v.origin.runtime_connection_id()),
                    v.clone(),
                )
            })
            .collect())
    }
}

#[derive(Clone)]
enum SipAudienceLeg {
    Initial(Arc<crate::initial_telephone::policy::Leg>),
    Established(Arc<crate::telephone_replacement::media::Policy>),
    Installed(Arc<owner_telephone::line::Line>, owner_program::Party),
}
impl SipAudienceLeg {
    fn source_id(&self) -> ControlResult<String> {
        match self {
            Self::Initial(leg) => Ok(leg.signal.origin().connection_id().into()),
            Self::Established(leg) => Ok(leg
                .established_origin()
                .ok_or(StreamControlError::NotReady)?
                .snapshot()
                .connection_id
                .clone()),
            Self::Installed(line, _) => Ok(line.public().into()),
        }
    }
    fn owner(&self, read: &connect_store::SipAudienceRead) -> ControlResult<MediaOwner> {
        match (self, read) {
            (Self::Initial(leg), connect_store::SipAudienceRead::Initial(read)) => leg.owner(read),
            (Self::Established(leg), connect_store::SipAudienceRead::Established(read)) => {
                leg.established_owner(read)
            }
            (Self::Installed(line, party), connect_store::SipAudienceRead::Installed(read)) => {
                let facts = read.origin().facts();
                let owner = party.owner();
                if !read.current()
                    || !line.published_present()
                    || facts.runtime_connection_id != line.connection().as_str()
                    || facts.generation != line.generation
                    || read.member().participant_id != owner.member.participant().as_str()
                    || read.member().membership_epoch != owner.member.epoch()
                    || read.member().identity_id != owner.member.identity().as_str()
                {
                    return Err(StreamControlError::Authority);
                }
                Ok(owner)
            }
            _ => Err(StreamControlError::Authority),
        }
    }
    fn source_matches(
        &self,
        source: &MediaSource,
        read: &connect_store::SipAudienceRead,
    ) -> ControlResult<()> {
        self.owner(read)?;
        match (self, read) {
            (Self::Initial(leg), connect_store::SipAudienceRead::Initial(read)) => {
                leg.physical_source_matches(source, read)
            }
            (Self::Established(leg), connect_store::SipAudienceRead::Established(_)) => {
                leg.source_matches(source)
            }
            (Self::Installed(_, party), connect_store::SipAudienceRead::Installed(_)) => party
                .publishes(source)
                .then_some(())
                .ok_or(StreamControlError::Authority),
            _ => Err(StreamControlError::Authority),
        }
    }
    fn participant_source_matches(
        &self,
        source: &rvoip_core::staged_streams::MediaParticipantSource,
        read: &connect_store::SipAudienceRead,
    ) -> ControlResult<()> {
        match (self, read) {
            (Self::Initial(leg), connect_store::SipAudienceRead::Initial(read)) => {
                leg.validate_participant_source(source, read)
            }
            (Self::Established(leg), connect_store::SipAudienceRead::Established(read)) => {
                leg.participant_source_matches(source, read)
            }
            (Self::Installed(_, party), connect_store::SipAudienceRead::Installed(_)) => {
                self.owner(read)?;
                party.speaks(source)
            }
            _ => Err(StreamControlError::Authority),
        }
    }
}
struct HeldSipAudience {
    policy: Arc<Policy>,
    cancel: tokio_util::sync::CancellationToken,
    leg: SipAudienceLeg,
    read: Arc<connect_store::SipAudienceRead>,
    owner: MediaOwner,
    invocation: AudienceRead,
}
impl MediaAuthorityLease for HeldSipAudience {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn control_owner(&self) -> ControlResult<Box<MediaOwner>> {
        if !self.invocation.current() || self.cancel.is_cancelled() {
            return Err(StreamControlError::Authority);
        }
        self.leg.owner(&self.read).map(Box::new)
    }
    fn control_receive(&self, source: &MediaSource) -> ControlResult<Box<MediaOwner>> {
        let (native, read, owner) = self.receiving_owner(&source.connection)?;
        source_matches(source, &native, read.target())?;
        let source_owner = native.owner(read.target(), &native.principal, false)?;
        native
            .activation()?
            .ok_or(StreamControlError::NotReady)?
            .current(source_owner)?;
        Ok(Box::new(owner))
    }
    fn control_participant_receive(
        &self,
        source: &rvoip_core::staged_streams::MediaParticipantSource,
    ) -> ControlResult<Box<MediaOwner>> {
        let (native, read, owner) = self.receiving_owner(&source.connection)?;
        let view = read.target();
        if source.medium != Medium::Audio
            || source.conversation.as_str() != native.origin.conversation_id()
            || source.session.as_str() != native.origin.session_id()
            || source.connection.as_str() != native.origin.runtime_connection_id()
            || source.participant.as_str() != view.connection.participant_id
            || source.membership_epoch != view.connection.membership_epoch
            || source.identity.as_str() != view.session.actor.identity_id
            || !rvoip_core::staged_streams::reliable_data::same_credential(
                &source.principal,
                &native.principal,
            )
        {
            return Err(StreamControlError::Authority);
        }
        let source_owner = native.owner(view, &source.principal, false)?;
        native
            .activation()?
            .ok_or(StreamControlError::NotReady)?
            .current(source_owner)?;
        Ok(Box::new(owner))
    }
}
impl HeldSipAudience {
    fn receiving_owner(
        &self,
        source: &rvoip_core::ids::ConnectionId,
    ) -> ControlResult<(Arc<Connection>, &NativeMediaRead, MediaOwner)> {
        if !self.invocation.current() || self.cancel.is_cancelled() {
            return Err(StreamControlError::Authority);
        }
        let native = self.policy.entry(source)?;
        let (phone, read) = self
            .invocation
            .sip_send(&self.leg.source_id()?, native.origin.connection_id())
            .ok_or(StreamControlError::Authority)?;
        if !std::ptr::eq(phone, self.read.as_ref()) || !phone.may_receive() || !read.current() {
            return Err(StreamControlError::Authority);
        }
        let mut owner = self.leg.owner(phone)?;
        owner.may_route_source = true;
        Ok((native, read, owner))
    }
}
impl AudienceInvocation {
    pub(crate) fn telephone_control(
        &self,
        policy: &crate::telephone_replacement::media::Policy,
        scope: &MediaScope<'_>,
        intent: &MediaControlIntent<'_>,
    ) -> ControlResult<MediaControl> {
        let Some(SipAudienceLeg::Established(leg)) =
            self.policy.sip_audience_target(scope.connection)?
        else {
            return Err(StreamControlError::Authority);
        };
        if !std::ptr::eq(policy, Arc::as_ptr(&leg)) {
            return Err(StreamControlError::Authority);
        }
        self.sip_control(SipAudienceLeg::Established(leg), scope, intent)
    }
    pub(crate) fn initial_control(
        &self,
        policy: &crate::initial_telephone::policy::Leg,
        scope: &MediaScope<'_>,
        intent: &MediaControlIntent<'_>,
    ) -> ControlResult<MediaControl> {
        let Some(SipAudienceLeg::Initial(leg)) =
            self.policy.sip_audience_target(scope.connection)?
        else {
            return Err(StreamControlError::Authority);
        };
        if !std::ptr::eq(policy, Arc::as_ptr(&leg)) {
            return Err(StreamControlError::Authority);
        }
        self.sip_control(SipAudienceLeg::Initial(leg), scope, intent)
    }
    fn sip_control(
        &self,
        leg: SipAudienceLeg,
        scope: &MediaScope<'_>,
        intent: &MediaControlIntent<'_>,
    ) -> ControlResult<MediaControl> {
        let read = self.sip_read(scope.connection, &leg.source_id()?, intent)?;
        if let (SipAudienceLeg::Initial(leg), connect_store::SipAudienceRead::Initial(read)) =
            (&leg, read.as_ref())
        {
            if read.source() != leg.signal.origin().source() {
                return Err(StreamControlError::Authority);
            }
        }
        if let SipAudienceLeg::Installed(_, party) = &leg {
            party.scope(scope)?;
        }
        let owner = leg.owner(&read)?;
        let remaining = (self.expires_at() - chrono::Utc::now().timestamp()).max(0) as u64;
        MediaControl::new(
            Box::new(HeldSipAudience {
                policy: self.policy.clone(),
                cancel: self.cancel.clone(),
                leg,
                read,
                owner,
                invocation: self.read.clone(),
            }),
            self.cancel.clone(),
            tokio::time::Instant::now() + Duration::from_secs(remaining),
        )
    }
}
