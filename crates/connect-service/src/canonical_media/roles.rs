//! Project already authorized durable roles into the disposable coordinator.
//! Physical sources retain their own principals and one complete current read.
use super::*;
use crate::canonical_runtime::{role_scopes::RoleWake, Runtime};
use connect_store::{SessionRoleMediaRead, TelephoneMediaRead};
use rvoip_core::{
    ids::ParticipantId,
    orchestrator::participant_control::{
        ControlResult as ParticipantResult, ParticipantAuthority, ParticipantControl,
        ParticipantControlError, ParticipantControlLease, ParticipantScope,
    },
    participant_transitions::{ParticipantChange, ParticipantMutation},
};
use sha2::{Digest, Sha256};
#[derive(Clone)]
enum Source {
    Native(Arc<Connection>),
    Telephone(Arc<crate::telephone_replacement::media::Policy>),
}
#[derive(PartialEq, Eq)]
struct Facts {
    conversation: String,
    session: String,
    participant: String,
    epoch: u64,
    topology: u64,
    role: String,
}
impl Source {
    fn id(&self) -> ParticipantResult<ConnectionId> {
        match self {
            Self::Native(n) => Ok(ConnectionId::from_string(
                n.origin.runtime_connection_id().to_owned(),
            )),
            Self::Telephone(p) => p
                .connection()
                .map_err(|_| ParticipantControlError::Authority),
        }
    }
    fn principal(&self) -> ParticipantResult<AuthenticatedPrincipal> {
        match self {
            Self::Native(n) => Ok(n.principal.clone()),
            Self::Telephone(p) => p
                .principal()
                .map_err(|_| ParticipantControlError::Authority),
        }
    }
    fn facts(&self, read: &SessionRoleMediaRead) -> ParticipantResult<Facts> {
        let id = self.id()?;
        match self {
            Self::Native(_) => read.native(id.as_str()).map(|r| native_facts(r.target())),
            Self::Telephone(_) => read.telephone(id.as_str()).map(phone_facts),
        }
        .ok_or(ParticipantControlError::Authority)
    }
    fn owner(&self, read: &SessionRoleMediaRead) -> ParticipantResult<MediaOwner> {
        let id = self.id()?;
        let deny = || ParticipantControlError::Authority;
        match self {
            Self::Native(entry) => {
                let read = read.native(id.as_str()).ok_or_else(deny)?;
                let owner = entry
                    .owner(read.target(), &entry.principal, false)
                    .map_err(|_| deny())?;
                entry
                    .activation()
                    .map_err(|_| deny())?
                    .ok_or_else(deny)?
                    .current(owner)
                    .map_err(|_| deny())
            }
            Self::Telephone(entry) => entry
                .established_owner(read.telephone(id.as_str()).ok_or_else(deny)?)
                .map_err(|_| deny()),
        }
    }
}
fn native_facts(v: &PeerConnectionProjection) -> Facts {
    Facts {
        conversation: v.connection.conversation_id.clone(),
        session: v.connection.session_id.clone(),
        participant: v.connection.participant_id.clone(),
        epoch: v.connection.membership_epoch,
        topology: v.session.session.topology_revision,
        role: v.presence_role.clone(),
    }
}
fn phone_facts(v: &TelephoneMediaRead) -> Facts {
    let s = v.snapshot();
    Facts {
        conversation: s.conversation_id.clone(),
        session: s.session_id.clone(),
        participant: s.participant_id.clone(),
        epoch: s.membership_epoch,
        topology: v.session().topology_revision,
        role: v.role().into(),
    }
}
#[derive(Clone)]
pub(super) struct Projection {
    policy: Arc<Policy>,
    sources: Vec<Source>,
    read: Arc<SessionRoleMediaRead>,
    mutation: ParticipantMutation,
    deadline: tokio::time::Instant,
    cancellation: tokio_util::sync::CancellationToken,
}
impl Projection {
    pub(super) fn control(
        &self,
        policy: &Policy,
        scope: &ParticipantScope<'_>,
    ) -> ParticipantResult<ParticipantControl> {
        if !std::ptr::eq(policy, Arc::as_ptr(&self.policy)) {
            return Err(ParticipantControlError::Authority);
        }
        let _ = self.current(scope)?;
        ParticipantControl::new(
            Box::new(self.clone()),
            self.cancellation.clone(),
            self.deadline,
        )
    }
}
impl ParticipantControlLease for Projection {
    fn current(&self, scope: &ParticipantScope<'_>) -> ParticipantResult<ParticipantAuthority> {
        let deny = || ParticipantControlError::Authority;
        if !self.read.current()
            || self.cancellation.is_cancelled()
            || tokio::time::Instant::now() >= self.deadline
            || scope.mutation.operation_id != self.mutation.operation_id
            || scope.mutation.correlation_id != self.mutation.correlation_id
            || scope.mutation.expected_revision != self.mutation.expected_revision
            || scope.mutation.participant != self.mutation.participant
        {
            return Err(deny());
        }
        let ParticipantChange::SetSessionRole { role } = &scope.mutation.change else {
            return Err(ParticipantControlError::Unsupported);
        };
        let first = self.sources.first().ok_or_else(deny)?;
        let view = first.facts(&self.read)?;
        if !rvoip_core::staged_streams::reliable_data::same_credential(
            &first.principal()?,
            scope.principal,
        ) || scope.connection_generation.is_some()
            || scope.session.as_str() != view.session
            || scope.conversation.as_str() != view.conversation
            || scope.mutation.participant.as_str() != view.participant
            || *role != crate::canonical_runtime::participant_role(&view.role)
        {
            return Err(deny());
        }
        let mut authority: Option<ParticipantAuthority> = None;
        for source in &self.sources {
            if source.facts(&self.read)? != view {
                return Err(deny());
            }
            let owner = source.owner(&self.read)?;
            owner
                .member
                .revalidate_principal(&source.principal()?, chrono::Utc::now())
                .map_err(|_| deny())?;
            let send = owner.receive_media.contains(&Medium::Audio);
            let receive = owner.send_media.contains(&Medium::Audio);
            if let Some(a) = &mut authority {
                a.may_send_audio |= send;
                a.may_receive_audio |= receive;
            } else {
                authority = Some(ParticipantAuthority {
                    actor: owner.member.clone(),
                    target: owner.member,
                    endpoint: None,
                    may_send_audio: send,
                    may_receive_audio: receive,
                    confirmation_required: false,
                    confirmed_generation: None,
                });
            }
        }
        authority.ok_or_else(deny)
    }
}
impl Policy {
    fn unchanged_native_role_hint(
        &self,
        entry: &Connection,
        core: &rvoip_core::Orchestrator,
    ) -> ParticipantResult<bool> {
        // The Core role alone cannot prove that the Session owner's
        // attachment generation has observed a new revision and stopped
        // publishing. Read the signed origin directly on this path.
        if entry.origin.session_offer_live().is_some() {
            return Ok(false);
        }
        let Ok(Some(role)) = self.store.try_native_session_role_hint(&entry.origin) else {
            return Ok(false);
        };
        let (_, observed) = core.try_participant_role_snapshot(
            &SessionId::from_string(entry.origin.session_id()),
            &ParticipantId::from_string(entry.origin.participant_id()),
        )?;
        Ok(observed == Some(crate::canonical_runtime::participant_role(&role)))
    }
    fn role_sources(
        &self,
        facts: &Facts,
    ) -> connect_protocol::Result<(
        Vec<Source>,
        Vec<Arc<NativeMediaOrigin>>,
        Vec<Arc<connect_store::TelephoneMediaOrigin>>,
    )> {
        let mut sources = Vec::new();
        let mut native = Vec::new();
        let mut phone = Vec::new();
        {
            let entries = self
                .entries
                .lock()
                .map_err(|_| connect_protocol::Error::storage())?;
            for n in entries.session(&facts.session).filter(|n| {
                n.origin.conversation_id() == facts.conversation
                    && n.origin.session_id() == facts.session
                    && n.origin.participant_id() == facts.participant
                    && n.origin.membership_epoch() == facts.epoch
            }) {
                native.push(n.origin.clone());
                sources.push(Source::Native(n.clone()));
            }
        }
        {
            let entries = self
                .telephone_targets
                .lock()
                .map_err(|_| connect_protocol::Error::storage())?
                .session(&facts.session);
            for p in entries.owners() {
                if let Some(origin) = p.established_origin().filter(|o| {
                    let s = o.snapshot();
                    s.conversation_id == facts.conversation
                        && s.session_id == facts.session
                        && s.participant_id == facts.participant
                        && s.membership_epoch == facts.epoch
                }) {
                    phone.push(origin);
                    sources.push(Source::Telephone(p));
                }
            }
        }
        Ok((sources, native, phone))
    }
}
/// A failed/busy attempt stays pending; completion records only the originally
/// observed generation. A racing publication wakes its armed observer.
async fn reconcile_observed_generation<T: Copy + Eq>(
    completed: &mut Option<T>,
    observed: T,
    reconcile: impl std::future::Future<Output = bool>,
) {
    if *completed != Some(observed) && reconcile.await {
        *completed = Some(observed);
    }
}
impl Runtime {
    pub(crate) async fn reconcile_connection_role_generation(
        &self,
        id: &ConnectionId,
        completed: &mut Option<connect_store::NativeConnectionLifetimeStamp>,
        blocked: &mut Option<RoleWake>,
    ) -> bool {
        let Ok(entry) = self.media.entry(id) else {
            return false;
        };
        let session = SessionId::from_string(entry.origin.session_id());
        let Ok(observed) = self
            .media
            .connection_lifetime_generation(&entry.origin, None)
        else {
            return false;
        };
        if *completed == Some(observed) {
            return self
                .try_enroll_selected_media_routes(&session, id, &entry.enrollment)
                .is_ok();
        }
        reconcile_observed_generation(completed, observed, async {
            if !self.try_reconcile_connection_role(id, blocked).await {
                return false;
            }
            entry.enrollment.invalidate();
            self.try_enroll_selected_media_routes(&session, id, &entry.enrollment)
                .is_ok()
        })
        .await;
        *completed == Some(observed)
    }
    pub(crate) async fn reconcile_connection_role(&self, id: &ConnectionId) {
        let _ = self.try_reconcile_connection_role(id, &mut None).await;
    }
    async fn try_reconcile_connection_role(
        &self,
        id: &ConnectionId,
        blocked: &mut Option<RoleWake>,
    ) -> bool {
        let mut lock_session = |session: &str| self.role_scopes.try_projection(session, blocked);
        // Pin the exact source's Session before observing the role or mutating its scene.
        let (_serial, probe, projection) = if let Ok(entry) = self.media.entry(id) {
            let Some(serial) = lock_session(entry.origin.session_id()) else {
                return false;
            };
            match self.media.unchanged_native_role_hint(&entry, &self.core) {
                Ok(true) => return true,
                Ok(false) => {}
                Err(_) => return false,
            }
            // A connection left with signals only still has a role to change.
            let facts = if entry.origin.signals_only() {
                let Ok(view) = self.media.store.try_session_role_view(&entry.origin) else {
                    return false;
                };
                native_facts(&view)
            } else {
                let Ok(read) = self.media.store.try_native_media_read(&entry.origin, None) else {
                    return false;
                };
                if !read.current() {
                    return false;
                }
                native_facts(read.target())
            };
            (serial, facts, entry.session_attachment().map(Some))
        } else {
            let Ok(Some(entry)) = self.media.telephone_target(id) else {
                return false;
            };
            let Some(origin) = entry.established_origin() else {
                return false;
            };
            let Some(serial) = lock_session(&origin.snapshot().session_id) else {
                return false;
            };
            let Ok(read) = self.media.store.try_telephone_media_read(origin) else {
                return false;
            };
            if !read.current() {
                return false;
            }
            // Telephone enrollment has no native physical generation.
            (serial, phone_facts(&read), Some(None))
        };
        // Native and telephone observations carry the same authoritative
        // Session revision. Never substitute the Core route generation.
        if let (Some(replacer), Ok(connection), Some(expected)) = (
            self.replacer.get(),
            connect_session_runtime::ConnectionId::new(id.as_str()),
            projection,
        ) {
            replacer.role_changed_at(
                &connection,
                &probe.conversation,
                probe.topology,
                &probe.role,
                expected,
            );
        }
        let sid = SessionId::from_string(probe.session.clone());
        let pid = ParticipantId::from_string(probe.participant.clone());
        let Ok((_, observed)) = self.core.try_participant_role_snapshot(&sid, &pid) else {
            return false;
        };
        if observed == Some(crate::canonical_runtime::participant_role(&probe.role)) {
            return true;
        }
        let Ok((sources, native, phone)) = self.media.role_sources(&probe) else {
            return false;
        };
        let Ok(read) = self.media.store.try_session_role_media_read(
            &native,
            &phone,
            &probe.conversation,
            &probe.session,
            &probe.participant,
            probe.epoch,
        ) else {
            return false;
        };
        let read = Arc::new(read);
        let Some(first) = sources.first() else {
            return false;
        };
        let Ok(view) = first.facts(&read) else {
            return false;
        };
        let desired = crate::canonical_runtime::participant_role(&view.role);
        let Ok((revision, observed)) = self.core.try_participant_role_snapshot(&sid, &pid) else {
            return false;
        };
        if observed == Some(desired.clone()) {
            return true;
        }
        let operation = format!(
            "connection-role-{}",
            hex::encode(Sha256::digest(
                serde_json::to_vec(&serde_json::json!([
                    view.conversation,
                    view.session,
                    view.participant,
                    view.epoch,
                    view.topology,
                    view.role
                ]))
                .unwrap_or_default()
            ))
        );
        let Ok(principal) = first.principal() else {
            return false;
        };
        let mutation = ParticipantMutation {
            operation_id: operation.clone(),
            correlation_id: operation,
            expected_revision: revision,
            participant: pid.clone(),
            change: ParticipantChange::SetSessionRole {
                role: desired.clone(),
            },
        };
        let projection = Projection {
            policy: self.media.clone(),
            sources,
            read,
            mutation: mutation.clone(),
            deadline: tokio::time::Instant::now() + Duration::from_millis(250),
            cancellation: self.stop.child_token(),
        };
        let outcome = self
            .core
            .try_project_session_role_with_held(
                &sid,
                principal,
                mutation,
                projection.deadline,
                projection.cancellation.clone(),
                &projection,
            )
            .await;
        if let Err(error) = &outcome {
            tracing::debug!(target:"connect_service::canonical_roles",?error,"Durable physical role projection deferred");
        }
        if outcome.is_ok()
            && self
                .core
                .try_participant_role_snapshot(&sid, &pid)
                .ok()
                .is_some_and(|(_, role)| role == Some(desired))
        {
            self.role_projections
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
mod generation_tests {
    use super::reconcile_observed_generation;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    #[tokio::test]
    async fn role_generation_retries_busy_and_skips_only_successfully_reconciled_state() {
        let calls = AtomicUsize::new(0);
        let mut completed = None;
        reconcile_observed_generation(&mut completed, 1, async {
            calls.fetch_add(1, Ordering::Relaxed);
            false // Existing authority/projection busy: same generation stays pending.
        })
        .await;
        assert_eq!(completed, None);
        reconcile_observed_generation(&mut completed, 1, async {
            calls.fetch_add(1, Ordering::Relaxed);
            true // Actual current-role equality or successful fresh-authority projection.
        })
        .await;
        assert_eq!(completed, Some(1));
        reconcile_observed_generation(&mut completed, 1, async {
            calls.fetch_add(1, Ordering::Relaxed);
            panic!("unchanged completed generation must not poll SQL again");
        })
        .await;
        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }
    #[tokio::test]
    async fn role_generation_racing_completion_remains_pending_without_renewed_authority() {
        let published = AtomicU64::new(1);
        let mut completed = None;
        let observed = published.load(Ordering::Acquire);
        reconcile_observed_generation(&mut completed, observed, async {
            // A writer invalidates/rebuilds while the original bounded Core
            // projection is outstanding. Only its captured generation completes.
            published.store(2, Ordering::Release);
            tokio::task::yield_now().await;
            true
        })
        .await;
        assert_eq!(completed, Some(1));
        let calls = AtomicUsize::new(0);
        reconcile_observed_generation(&mut completed, published.load(Ordering::Acquire), async {
            calls.fetch_add(1, Ordering::Relaxed);
            false
        })
        .await;
        assert_eq!(completed, Some(1));
        reconcile_observed_generation(&mut completed, published.load(Ordering::Acquire), async {
            calls.fetch_add(1, Ordering::Relaxed);
            true
        })
        .await;
        assert_eq!(completed, Some(2));
        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }
}
