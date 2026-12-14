//! A wait belongs to one original invitation and recipient. Role or
//! enrollment changes and rolled-back decisions leave that wait intact.
use super::*;
use crate::session_invitations::publication::Publication;
mod issue;
mod metadata;
mod reply;

pub(crate) struct Signal {
    session: Arc<str>,
    pub(crate) generation: Generation,
    pub(crate) terminal: OnceLock<Arc<crate::SessionInvitationResolution>>,
}

impl Signal {
    fn new(session: &Arc<str>) -> Arc<Self> {
        Arc::new(Self {
            session: session.clone(),
            generation: Generation::default(),
            terminal: OnceLock::new(),
        })
    }
}

pub(super) struct Pending {
    source: String,
    target_key: i64,
    issuer: String,
    issuer_participant: String,
    issuer_epoch: u64,
    origin: OnceLock<Arc<issue::Origin>>,
    // Only a live delivery needs a notification. Never an IO grant.
    resolved: OnceLock<Arc<Signal>>,
}

impl Pending {
    pub(super) fn new(
        source: String,
        target_key: i64,
        issuer: String,
        issuer_participant: String,
        issuer_epoch: u64,
    ) -> Box<Self> {
        Box::new(Self {
            source,
            target_key,
            issuer,
            issuer_participant,
            issuer_epoch,
            origin: OnceLock::new(),
            resolved: OnceLock::new(),
        })
    }
}

impl Member {
    pub(super) fn pending_id(&self) -> Option<&str> {
        self.pending.as_ref().map(|p| p.source.as_str())
    }
}

impl Index {
    /// Only observe the last committed original, including while a writer
    /// is suspended. Authority reads still refuse a suspended Session.
    /// A waiting receiver must not assume a decision until settlement.
    pub(crate) fn invitation_generation(
        &self,
        sid: &str,
        source: &crate::SessionInvitationSource,
    ) -> Option<Arc<Signal>> {
        let entries = self.0.get()?.directory.read().ok()?;
        let session = entries.sessions.get(sid)?;
        let member = session.original.get(source.target_participant_id())?;
        let pending = member.pending.as_ref()?;
        if !member.active
            || member.epoch != source.target_membership_epoch()
            || member.identity != source.target_identity_id()
            || pending.source != source.invitation_id()
        {
            return None;
        }
        Some(
            pending
                .resolved
                .get_or_init(|| Signal::new(&session.id))
                .clone(),
        )
    }
}

impl Session {
    pub(super) fn transfer_invitations(
        &self,
        next: Option<&Session>,
        retired: &mut Withdrawals,
        committed: Option<&Publication>,
    ) {
        let next = next.filter(|s| {
            s.tenant == self.tenant
                && s.view.session.conversation_id == self.view.session.conversation_id
        });
        for (pid, member) in &self.original {
            let Some(previous) = member.pending.as_ref() else {
                continue;
            };
            let same = next
                .and_then(|s| s.original.get(pid))
                .filter(|m| {
                    m.active
                        && m.identity == member.identity
                        && m.epoch == member.epoch
                        && m.pending_id() == member.pending_id()
                })
                .and_then(|m| m.pending.as_ref())
                .filter(|pending| pending.target_key == previous.target_key);
            if let Some(pending) = same {
                // The replacement is still under the directory write lock.
                // No listener can see it before this transfer.
                if let Some(origin) = previous.origin.get() {
                    let _ = pending.origin.set(origin.clone());
                }
            }
            let Some(watched) = previous.resolved.get() else {
                continue;
            };
            if same.is_some_and(|pending| pending.resolved.set(watched.clone()).is_ok()) {
                continue;
            }
            if let Some(result) =
                committed.and_then(|p| p.result(member.pending_id()?, pid, member.epoch))
            {
                let _ = watched.terminal.set(result);
            }
            retired.invalidate(&watched.generation);
        }
    }
}

impl Ticket {
    pub(crate) fn bind_invitation(&self, receipt: Box<Publication>) {
        if self.refresh == Refresh::Membership {
            let _ = self.invitation.set(receipt);
        }
    }
}
