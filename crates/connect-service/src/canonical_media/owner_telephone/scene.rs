//! Fresh controls for the exact closed candidate scene. Core rechecks
//! its sealed adapter event before asking us for the current logical owner.
use super::audio::Audio;
use crate::canonical_media::{
    owner_members::{active, published_medium, require_participant, require_scope},
    sip_installed::Retained,
    Connection, Policy,
};
use crate::canonical_runtime::Runtime;
use connect_protocol::{Error, Result};
use rvoip_core::{
    orchestrator::participant_control::{
        ControlResult as RoleResult, DeviceReplacementEndpointEvent, DeviceReplacementSignalScope,
        DeviceReplacementSignalSource, ParticipantControlError, ParticipantReplacementControl,
        ParticipantReplacementScope, ReplacementPhase,
    },
    staged_streams::{
        audience::{AudioAudienceCommit, AudioAudiencePlan},
        *,
    },
    stream_lifecycle::Medium,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
#[derive(Clone)]
pub(super) enum Phase {
    Attach,
    Activate(AudioAudiencePlan),
    Signal(DeviceReplacementEndpointEvent),
}
#[derive(Clone)]
pub(in crate::canonical_media) struct Scene {
    pub(super) audio: Arc<Audio>,
    pub(super) phase: Phase,
    /// Who was answered for, at which connection generation. It only checks
    /// Core's receipt; no later answer is taken from it.
    pub(super) answered: Arc<Mutex<Answered>>,
}
type Answered = BTreeMap<rvoip_core::ids::ConnectionId, u64>;

/// A receipt must list exactly the connections answered for, each at the
/// generation it had then.
fn receipt_matches<'a>(
    answered: &'a Answered,
    listed: impl Iterator<Item = (&'a rvoip_core::ids::ConnectionId, u64)>,
) -> bool {
    answered
        .iter()
        .map(|(id, generation)| (id, *generation))
        .eq(listed)
}
impl Scene {
    pub(in crate::canonical_media) fn role(
        &self,
        policy: &Policy,
        scope: &ParticipantReplacementScope<'_>,
    ) -> RoleResult<ParticipantReplacementControl> {
        let mut command = self.audio.control.clone();
        command.phase = match &self.phase {
            Phase::Attach => ReplacementPhase::Attach,
            Phase::Activate(plan) if plan.is_muted_endpoint_preparation() => {
                ReplacementPhase::Activate
            }
            _ => return Err(ParticipantControlError::Authority),
        };
        command.control(policy, scope)
    }
    pub(in crate::canonical_media) fn media(
        &self,
        policy: &Policy,
        scope: &MediaScope<'_>,
        intent: &MediaControlIntent<'_>,
    ) -> ControlResult<MediaControl> {
        let lease = self.lease(policy, scope, intent)?;
        if matches!(self.phase, Phase::Activate(_)) {
            let generation = lease.authority().connection.generation();
            let mut answered = self
                .answered
                .lock()
                .map_err(|_| StreamControlError::Authority)?;
            if *answered
                .entry(scope.connection.clone())
                .or_insert(generation)
                != generation
            {
                return Err(StreamControlError::Authority);
            }
        }
        let pair = &self.audio.control.permit.leg.pair;
        MediaControl::new(
            lease,
            pair.prepared
                .get()
                .ok_or(StreamControlError::Authority)?
                .cancellation(),
            pair.deadline,
        )
    }
    pub(in crate::canonical_media) fn lease(
        &self,
        policy: &Policy,
        scope: &MediaScope<'_>,
        intent: &MediaControlIntent<'_>,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        if !std::ptr::eq(self.audio.policy.as_ptr(), policy) || self.audio.binding.get().is_none() {
            return Err(StreamControlError::Authority);
        }
        let pair = &self.audio.control.permit.leg.pair;
        // Core publishes the muted leg against the whole call, so it asks for
        // every member. Nobody but the leg itself takes part in other phases.
        let member = scope.connection != &pair.candidate;
        if !member {
            self.audio.scope(scope)?;
        }
        let ok = match (&self.phase, intent) {
            (Phase::Attach, MediaControlIntent::PreparePrivateAudio { expected, .. }) => {
                !member && *expected == 2
            }
            (Phase::Activate(initial), MediaControlIntent::AudioAudience { plan }) => {
                initial.is_muted_endpoint_preparation() && initial.same_intent(plan)
            }
            _ => false,
        };
        if !ok {
            return Err(StreamControlError::Authority);
        }
        if member {
            Member::answer(&self.audio, scope)
        } else {
            self.held()
        }
    }
    /// Core's receipt covers the people answered for and nobody else. Only
    /// the muted leg moved; everyone else is where the plan found them.
    pub(super) fn require_receipt(
        &self,
        runtime: &Runtime,
        commit: &AudioAudienceCommit,
        leg: &Arc<StreamController>,
    ) -> Result<()> {
        let deny = |_| Error::forbidden();
        let pair = &self.audio.control.permit.leg.pair;
        let mut listed = BTreeMap::new();
        for id in commit.connections() {
            let generation = if id == &pair.candidate {
                let (_, revision) = commit.revisions_for(leg).map_err(deny)?;
                if leg.revision() != revision {
                    return Err(Error::forbidden());
                }
                self.audio.owner().map_err(deny)?.connection.generation()
            } else if let Some(phone) = pair.phone(id) {
                let (before, after) = phone
                    .observe_audience(commit)
                    .ok_or_else(Error::forbidden)?;
                if before != after {
                    return Err(Error::forbidden());
                }
                phone.control_owner().map_err(deny)?.connection.generation()
            } else {
                let controller = runtime.connection_media_controller(id)?;
                let (before, after) = commit.revisions_for(&controller).map_err(deny)?;
                if before != after {
                    return Err(Error::forbidden());
                }
                let entry = pair.member(runtime, id).map_err(deny)?;
                active(&entry).map_err(deny)?.connection.generation()
            };
            listed.insert(id.clone(), generation);
        }
        let answered = self.answered.lock().map_err(|_| Error::forbidden())?;
        if !answered.contains_key(&pair.candidate)
            || !receipt_matches(&answered, listed.iter().map(|(id, at)| (id, *at)))
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    pub(in crate::canonical_media) fn signal(
        &self,
        policy: &Policy,
        scope: &DeviceReplacementSignalScope<'_>,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        let audio = &self.audio;
        let principal = &audio.control.target.principal;
        if !std::ptr::eq(audio.policy.as_ptr(), policy)
            || !audio.line.current()
            || !matches!(&self.phase,Phase::Signal(e) if e==scope.event)
            || !matches!(scope.source, DeviceReplacementSignalSource::Adapter(_))
            || scope.pending.intent() != audio.pending.intent()
            || scope.pending.binding().connection() != audio.pending.binding().connection()
            || scope.pending.generation() != audio.pending.generation()
            || scope.session != audio.pending.appearance().session()
            || scope.conversation != audio.control.target.member.conversation()
            || !reliable_data::same_credential(scope.principal, principal)
            || scope
                .target_principal
                .is_some_and(|p| !reliable_data::same_credential(p, principal))
        {
            return Err(StreamControlError::Authority);
        }
        self.held()
    }
    fn held(&self) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        Ok(Box::new(Held {
            audio: self.audio.clone(),
            owner: self.audio.owner()?,
        }))
    }
}
struct Held {
    audio: Arc<Audio>,
    owner: MediaOwner,
}
impl MediaAuthorityLease for Held {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn control_owner(&self) -> ControlResult<Box<MediaOwner>> {
        self.audio.owner().map(Box::new)
    }
}

/// Whoever answers is on a device, or on a phone that this server called.
enum Person<'a> {
    Device(Arc<Connection>),
    Phone(&'a Retained),
}
impl Person<'_> {
    fn owner(&self) -> ControlResult<MediaOwner> {
        match self {
            Self::Device(entry) => active(entry),
            Self::Phone(phone) => phone.control_owner(),
        }
    }
    fn principal(&self) -> &rvoip_core::identity::AuthenticatedPrincipal {
        match self {
            Self::Device(entry) => &entry.principal,
            Self::Phone(phone) => &phone.phone.principal,
        }
    }
}

/// Somebody else in the call. Their own owner and credential answer, and
/// only for what they already hear. The muted leg adds nothing to it.
struct Member {
    audio: Arc<Audio>,
    owner: MediaOwner,
}
impl Member {
    fn answer(
        audio: &Arc<Audio>,
        scope: &MediaScope<'_>,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        if !matches!(scope.purpose, MediaPurpose::Control) {
            return Err(StreamControlError::Authority);
        }
        let (_, person) = Self::current(audio, scope.connection)?;
        let owner = person.owner()?;
        require_scope(scope, &owner, person.principal())?;
        Ok(Box::new(Self {
            audio: audio.clone(),
            owner,
        }))
    }
    /// This exact transfer is still being prepared and `id` is still in it.
    fn current<'a>(
        audio: &'a Audio,
        id: &rvoip_core::ids::ConnectionId,
    ) -> ControlResult<(Arc<Runtime>, Person<'a>)> {
        let permit = &audio.control.permit;
        let runtime = permit
            .current()
            .map_err(|_| StreamControlError::Authority)?;
        let person = match permit.leg.pair.phone(id) {
            Some(phone) => Person::Phone(phone),
            None => Person::Device(permit.leg.pair.member(&runtime, id)?),
        };
        Ok((runtime, person))
    }
    fn id(&self) -> &rvoip_core::ids::ConnectionId {
        self.owner.connection.connection()
    }
    fn hears(
        &self,
        runtime: &Runtime,
        source: &rvoip_core::ids::ConnectionId,
        medium: Medium,
    ) -> ControlResult<Box<MediaOwner>> {
        let pair = &self.audio.control.permit.leg.pair;
        if medium != Medium::Audio {
            return Err(StreamControlError::Authority);
        }
        pair.hears(runtime, source, self.id(), medium)?;
        let (_, listener) = Self::current(&self.audio, self.id())?;
        let mut owner = listener.owner()?;
        owner.may_route_source = true;
        Ok(Box::new(owner))
    }
}
impl MediaAuthorityLease for Member {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn control_owner(&self) -> ControlResult<Box<MediaOwner>> {
        let (_, person) = Self::current(&self.audio, self.id())?;
        person.owner().map(Box::new)
    }
    fn control_receive(&self, source: &MediaSource) -> ControlResult<Box<MediaOwner>> {
        let (runtime, speaker) = Self::current(&self.audio, &source.connection)?;
        let medium = match &speaker {
            Person::Device(entry) => published_medium(source, entry, &active(entry)?)?,
            Person::Phone(phone) if phone.source(source) => Medium::Audio,
            Person::Phone(_) => return Err(StreamControlError::Authority),
        };
        self.hears(&runtime, &source.connection, medium)
    }
    fn control_participant_receive(
        &self,
        source: &MediaParticipantSource,
    ) -> ControlResult<Box<MediaOwner>> {
        let (runtime, speaker) = Self::current(&self.audio, &source.connection)?;
        match &speaker {
            Person::Device(entry) => require_participant(source, &active(entry)?)?,
            Person::Phone(phone) if phone.participant_source(source) => (),
            Person::Phone(_) => return Err(StreamControlError::Authority),
        }
        self.hears(&runtime, &source.connection, source.medium)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rvoip_core::ids::ConnectionId;

    fn people(list: &[(&str, u64)]) -> Answered {
        list.iter()
            .map(|(id, at)| (ConnectionId::from_string(*id), *at))
            .collect()
    }

    #[test]
    fn a_receipt_lists_exactly_the_people_answered_for() {
        let answered = people(&[("caller", 1), ("guest", 4), ("phone", 1)]);
        let accepts = |list: &[(&str, u64)]| {
            receipt_matches(&answered, people(list).iter().map(|(id, at)| (id, *at)))
        };
        assert!(accepts(&[("phone", 1), ("guest", 4), ("caller", 1)]));
        for (case, list) in [
            ("only the phone", &[("phone", 1)][..]),
            ("without the phone", &[("caller", 1), ("guest", 4)]),
            ("someone missing", &[("caller", 1), ("phone", 1)]),
            (
                "an extra member",
                &[("caller", 1), ("guest", 4), ("phone", 1), ("stranger", 1)],
            ),
            (
                "another connection",
                &[("caller", 1), ("guest-again", 4), ("phone", 1)],
            ),
            (
                "another generation",
                &[("caller", 1), ("guest", 5), ("phone", 1)],
            ),
            ("nobody", &[]),
        ] {
            assert!(!accepts(list), "{case}");
        }
    }
}
