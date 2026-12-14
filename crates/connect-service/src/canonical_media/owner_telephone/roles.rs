//! Follow the two admitted physical presences. Every old sender grant stays
//! revoked. A later promotion must pass a new Core and Session publication.
use super::line::Line;
use crate::canonical_media::{owner_program::renewal::Sender, Policy};
use crate::canonical_runtime::{participant_role, Runtime};
use connect_store::RuntimeTelephoneRole;
use rvoip_core::{
    orchestrator::participant_control::{
        ControlResult, ParticipantAuthority, ParticipantControl, ParticipantControlError,
        ParticipantControlLease, ParticipantScope,
    },
    participant_transitions::{ParticipantChange, ParticipantMutation},
    staged_streams::reliable_data::same_credential,
    stream_lifecycle::Medium,
};
use sha2::{Digest, Sha256};
use std::sync::{atomic::Ordering, Arc};
use tokio::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub(in crate::canonical_media) struct Projection {
    line: Arc<Line>,
    sender: Sender,
    target: bool,
    role: RuntimeTelephoneRole,
    mutation: ParticipantMutation,
    deadline: Instant,
    cancellation: CancellationToken,
}

impl Projection {
    pub(in crate::canonical_media) fn control(
        &self,
        policy: &Policy,
        scope: &ParticipantScope<'_>,
    ) -> ControlResult<ParticipantControl> {
        if !self
            .line
            .policy
            .upgrade()
            .is_some_and(|p| std::ptr::eq(policy, Arc::as_ptr(&p)))
        {
            return Err(ParticipantControlError::Authority);
        }
        self.current(scope)?;
        ParticipantControl::new(
            Box::new(self.clone()),
            self.cancellation.clone(),
            self.deadline,
        )
    }
}

impl ParticipantControlLease for Projection {
    fn current(&self, scope: &ParticipantScope<'_>) -> ControlResult<ParticipantAuthority> {
        let deny = || ParticipantControlError::Authority;
        let owner = self.sender.owner();
        let ParticipantChange::SetSessionRole { role } = &scope.mutation.change else {
            return Err(deny());
        };
        if self.cancellation.is_cancelled()
            || Instant::now() >= self.deadline
            || !self
                .line
                .membership
                .telephone_role_current(self.target, &self.role)
            || !self.role.observed()
            || !self.sender.installed(&self.line)
            || scope.connection_generation.is_some()
            || scope.session != owner.presence.session()
            || scope.session.as_str() != self.role.session()
            || scope.conversation != owner.member.conversation()
            || scope.conversation.as_str() != self.role.conversation()
            || &scope.mutation.participant != owner.member.participant()
            || scope.mutation.operation_id != self.mutation.operation_id
            || scope.mutation.correlation_id != self.mutation.correlation_id
            || scope.mutation.expected_revision != self.mutation.expected_revision
            || *role != participant_role(self.role.role())
            || !same_credential(self.sender.principal(), scope.principal)
        {
            return Err(deny());
        }
        owner
            .member
            .revalidate_principal(scope.principal, chrono::Utc::now())
            .map_err(|_| deny())?;
        Ok(ParticipantAuthority {
            actor: owner.member.clone(),
            target: owner.member.clone(),
            endpoint: None,
            may_send_audio: owner.receive_media.contains(&Medium::Audio),
            may_receive_audio: owner.send_media.contains(&Medium::Audio),
            confirmation_required: false,
            confirmed_generation: None,
        })
    }
}

async fn project(
    host: &Runtime,
    line: &Arc<Line>,
    target: bool,
    role: &RuntimeTelephoneRole,
) -> Option<()> {
    let _serial = host
        .role_scopes
        .session(role.session())
        .ok()?
        .try_lock_owned()
        .ok()?;
    let sender = Sender::capture(line, target)?;
    let source = sender.owner();
    let member = &source.member;
    let sid = source.presence.session();
    let pid = member.participant();
    if !role.observed()
        || !line.membership.telephone_role_current(target, role)
        || role.session() != sid.as_str()
        || role.conversation() != member.conversation().as_str()
    {
        return None;
    }
    let generations = sender.generations(line.slot, *line.active.get()?)?;
    let owner = line.session.upgrade()?;
    if !Arc::ptr_eq(&owner, host.session_owner.get()?) {
        return None;
    }
    let projected = || {
        owner.role_of(sender.origin()).as_deref() == Some(role.role())
            && owner
                .read(line.slot, |s| {
                    s.topology_revision() == role.topology()
                        && s.attachment(sender.origin()).is_some_and(|a| {
                            a.generation == generations[0]
                                && a.participant.as_str() == pid.as_str()
                                && a.membership_epoch == member.epoch()
                                && a.state == connect_session_runtime::AttachmentState::Active
                        })
                })
                .unwrap_or(false)
    };
    if !projected() {
        host.replacer.get()?.role_changed_at(
            sender.origin(),
            role.conversation(),
            role.topology(),
            role.role(),
            Some((line.slot, generations[0])),
        );
        if !projected() {
            return None;
        }
    }
    let desired = participant_role(role.role());
    let (revision, previous) = host.core.try_participant_role_snapshot(sid, pid).ok()?;
    if previous.as_ref() != Some(&desired) {
        let digest = serde_json::to_vec(&(
            role.conversation(),
            role.session(),
            pid.as_str(),
            member.epoch(),
            role.topology(),
            role.role(),
        ))
        .ok()?;
        let op = format!("connection-role-{}", hex::encode(Sha256::digest(digest)));
        let mutation = ParticipantMutation {
            operation_id: op.clone(),
            correlation_id: op,
            expected_revision: revision,
            participant: pid.clone(),
            change: ParticipantChange::SetSessionRole {
                role: desired.clone(),
            },
        };
        let projection = Projection {
            line: line.clone(),
            sender: sender.clone(),
            target,
            role: role.clone(),
            mutation: mutation.clone(),
            deadline: Instant::now() + Duration::from_millis(250),
            cancellation: host.stop.child_token(),
        };
        host.core
            .try_project_session_role_with_held(
                sid,
                sender.principal().clone(),
                mutation,
                projection.deadline,
                projection.cancellation.clone(),
                &projection,
            )
            .await
            .ok()?;
        if !role.observed()
            || !projected()
            || !sender.installed(line)
            || host.core.try_participant_role_snapshot(sid, pid).ok()?.1 != Some(desired)
        {
            return None;
        }
        host.role_projections.fetch_add(1, Ordering::Relaxed);
    }
    if connect_protocol::session_control::role_permits_rtp_source(role.role()) {
        sender.issue(host, line, role, line.slot, generations)?;
    }
    Some(())
}

/// The outer physical-retirement watch remains armed through every role turn.
/// A completed or denied turn sleeps on its role generation. Short retries
/// cover a busy coordinator or a compatible concurrent Session refresh.
pub(super) async fn follow(line: &Arc<Line>, target: bool) {
    line.membership.telephone_role_changed().await;
    let mut retry = 0u32;
    loop {
        let Some(role) = line.membership.telephone_role(target) else {
            tokio::time::sleep(Duration::from_millis(10)).await;
            continue;
        };
        let done = if line.membership.telephone_sender_current(target) {
            true
        } else if let Some(host) = line.host.upgrade() {
            project(&host, line, target, &role).await.is_some()
        } else {
            return;
        };
        if done || (retry >= 8 && role.observed()) {
            role.changed().await;
            retry = 0;
            continue;
        }
        retry = (retry + 1).min(8);
        tokio::select! {
            _=role.changed()=> retry=0,
            _=tokio::time::sleep(Duration::from_millis(4 << retry)) => {}
        }
    }
}
