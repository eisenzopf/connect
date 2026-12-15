//! The lifetime of a hosted assistant belongs to one accepted invitation.
//! Retain it through unrelated commits, but never synthesize a new join by
//! loading a historical accepted Session after a restart.
use super::*;
use connect_protocol::session_control::{Action, Request};
use std::sync::atomic::{AtomicBool, Ordering};

/// Scheduling and cleanup only. The signed native offer and exact provider
/// context still have their own authorization and media admission.
pub struct AssistantJoin {
    epoch: u64,
    job_id: String,
    accepted_at_revision: u64,
    claimed: AtomicBool,
    left: AtomicBool,
    lifetime: Generation,
}

impl AssistantJoin {
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// A single invitation may have many targets. Preserve their independent
    /// offer and provider identities even if several share an acceptance ID.
    pub fn job_id(&self) -> &str {
        &self.job_id
    }

    pub(crate) fn original_job(source: &str, participant: &str, epoch: u64) -> String {
        use sha2::{Digest, Sha256};
        let mut digest = Sha256::new();
        for value in [source, participant] {
            digest.update((value.len() as u64).to_be_bytes());
            digest.update(value.as_bytes());
        }
        digest.update(epoch.to_be_bytes());
        format!("public_ai_{}", hex::encode(digest.finalize()))
    }

    /// Only one host job can own this appearance, even after that job drains.
    pub fn claim(&self) -> bool {
        self.current() && !self.claimed.swap(true, Ordering::AcqRel) && self.current()
    }

    pub fn current(&self) -> bool {
        self.lifetime.current()
    }

    /// A normal Session leave retains the exact conversation membership.
    /// Removal, lease loss, and an unprovable outcome fail closed.
    pub async fn departed(&self) -> Result<()> {
        self.lifetime.invalidated().await;
        if self.left.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(Error::forbidden())
        }
    }
}

impl Session {
    pub(super) fn transfer_assistant(
        &self,
        pid: &str,
        prior: &Member,
        next: Option<&Session>,
        withdrawals: &mut Withdrawals,
    ) {
        let next = next.filter(|s| {
            s.tenant == self.tenant
                && s.id == self.id
                && s.source == self.source
                && s.view.conversation_k == self.view.conversation_k
                && s.view.is_open()
                && matches!(
                    s.view.session.state.as_str(),
                    "accepted" | "ready" | "active"
                )
                && s.view.session.conversation_id == self.view.session.conversation_id
        });
        let current = next.and_then(|s| s.original.get(pid)).filter(|m| {
            m.active
                && m.identity == prior.identity
                && m.epoch == prior.epoch
                && m.kind == prior.kind
        });
        if let Some(previous) = prior.assistant.get() {
            // A late projection from before a committed removal cannot
            // republish this join or relabel it as a voluntary departure.
            if !previous.current() {
                return;
            }
            if let Some(member) = current {
                if member.present_role.is_some() && member.assistant.set(previous.clone()).is_ok() {
                    return;
                }
                previous.left.store(member.left, Ordering::Release);
            }
            withdrawals.invalidate(&previous.lifetime);
        } else if let Some(source) = prior.pending_id().filter(|_| prior.active) {
            // Only the committed invited -> present edge creates an appearance.
            // A rolled-back reply leaves the original invitation pending.
            if let Some(member) = current.filter(|m| m.present_role.is_some()) {
                let _ = member.assistant.set(Arc::new(AssistantJoin {
                    epoch: member.epoch,
                    job_id: AssistantJoin::original_job(source, pid, member.epoch),
                    accepted_at_revision: self.view.session.topology_revision,
                    claimed: AtomicBool::new(false),
                    left: AtomicBool::new(false),
                    lifetime: Generation::default(),
                }));
            }
        }
    }
}

impl Index {
    /// A committed Conversation removal can precede publication of the
    /// Session withdrawal. Retire only this exact original appearance.
    pub(crate) fn withdraw_assistant(&self, member: &connect_protocol::membership::MemberView) {
        let Some(index) = self.0.get() else { return };
        let mut retired = Withdrawals::default();
        let directory = index.directory.read().unwrap_or_else(|e| e.into_inner());
        let key = Key::new("participant", &member.participant_id, None);
        for sid in directory.dependents.get(&key).into_iter().flatten() {
            let Some(session) = directory.sessions.get(sid.as_ref()) else {
                continue;
            };
            let Some(old) = session.original.get(&member.participant_id) else {
                continue;
            };
            if session.view.session.conversation_id == member.conversation_id
                && old.epoch == member.membership_epoch
                && old.identity == member.identity_id
            {
                if let Some(join) = old.assistant.get() {
                    retired.invalidate(&join.lifetime);
                }
            }
        }
        // Drop the roster before dispatching notifications.
        drop(directory);
    }
}

impl Store {
    /// Match a committed Accept notification to the current original member.
    /// A late replay from an earlier join in the same epoch cannot start work.
    pub fn assistant_join(
        &self,
        actor: &Actor,
        request: &Request,
    ) -> Result<Option<Arc<AssistantJoin>>> {
        if !matches!(request.action, Action::Accept { .. }) {
            return Err(Error::forbidden());
        }
        actor.require("session.accept")?;
        let owner = self.require_runtime_owner()?;
        let index = owner.memberships.0.get().ok_or_else(Error::forbidden)?;
        // A job signal can safely observe the last settled roster while a
        // writer is pending. It confers no permission to send or export.
        let directory = index.directory.read().map_err(|_| Error::storage())?;
        let Some(session) = directory.sessions.get(request.session_id.as_str()) else {
            return Ok(None);
        };
        if directory
            .suspended
            .contains_key(request.session_id.as_str())
            || !session.generation.current()
            || !session.view.is_open()
            || !matches!(
                session.view.session.state.as_str(),
                "accepted" | "ready" | "active"
            )
        {
            return Ok(None);
        }
        if session.view.session.conversation_id != request.conversation_id
            || !session
                .source
                .as_deref()
                .is_some_and(|id| actor.permits_recipient(id))
        {
            return Err(Error::forbidden());
        }
        Ok(session.original.iter().find_map(|(pid, member)| {
            let join = member.assistant.get()?;
            (join.current()
                && member.active
                && member.present_role.is_some()
                && member.epoch == join.epoch
                && member.identity == actor.identity_id
                && request.by_participant.as_ref().is_none_or(|by| by == pid)
                && request.expected_revision == Some(join.accepted_at_revision))
            .then(|| join.clone())
        }))
    }
}
