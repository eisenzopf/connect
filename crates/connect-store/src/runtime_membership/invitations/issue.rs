//! Active ordinary deliveries belong to the exact pending recipient slots.
//! The final recipient releases the immutable issue. Historical decisions
//! are read explicitly through the original receipt on a cold replay.
use super::*;
use crate::session_invitations::publication::Issue;
use crate::SessionInvitationOffer;

pub(super) struct Origin {
    record: Arc<str>,
    count: usize,
    pub(super) offer: Arc<SessionInvitationOffer>,
    pub(super) actor: String,
    pub(super) epoch: u64,
    pub(super) created_at: i64,
}

pub(crate) struct ActiveBatch {
    pub(crate) offer: Arc<SessionInvitationOffer>,
    pub(crate) targets: Vec<Destination>,
}

pub(crate) struct Destination {
    pub(crate) source: String,
    pub(crate) participant: String,
    pub(crate) identity: String,
    pub(crate) epoch: u64,
    pub(crate) signal: Arc<Signal>,
}

impl Session {
    pub(in crate::runtime_membership) fn install_invitation(&self, ticket: &Ticket) {
        let Some(Publication::Issue(issue)) = ticket.invitation.get().map(Box::as_ref) else {
            return;
        };
        let Some(record) = &issue.record else { return };
        if self.view.session.conversation_id != issue.offer.conversation_id
            || self.view.session.id != issue.offer.session_id
            || issue.targets.is_empty()
            || !self.issued_to_current_targets(issue)
        {
            return;
        }
        let origin = Arc::new(Origin {
            record: record.clone(),
            count: issue.targets.len(),
            offer: issue.offer.clone(),
            actor: issue.actor.clone(),
            epoch: issue.epoch,
            created_at: issue.created_at,
        });
        for target in &issue.targets {
            if let Some(pending) = self.original[&target.participant_id].pending.as_ref() {
                let _ = pending.origin.set(origin.clone());
            }
        }
    }

    fn issued_to_current_targets(&self, issue: &Issue) -> bool {
        issue.targets.iter().all(|target| {
            self.original
                .get(&target.participant_id)
                .is_some_and(|member| {
                    member.active
                        && target.conversation_id == issue.offer.conversation_id
                        && member.identity == target.identity_id
                        && member.epoch == target.membership_epoch
                        && member.pending.as_ref().is_some_and(|p| {
                            p.source == issue.source
                                && p.issuer == issue.actor
                                && p.issuer_participant == issue.offer.from_participant_id
                                && p.issuer_epoch == issue.epoch
                        })
                })
        })
    }
}

impl Index {
    /// One pass over the bounded roster of this Session. Any absent
    /// recipient, unstable authority or partial original takes cold replay.
    pub(crate) fn live_invitation(&self, sid: &str, record: &str) -> Option<ActiveBatch> {
        let directory = self.0.get()?.directory.read().ok()?;
        if directory.suspended.contains_key(sid) {
            return None;
        }
        let session = directory.sessions.get(sid)?;
        let mut origin: Option<&Arc<Origin>> = None;
        let mut targets = Vec::new();
        for (pid, member) in &session.original {
            let Some(pending) = member.pending.as_ref() else {
                continue;
            };
            let Some(issued) = pending.origin.get().filter(|o| o.record.as_ref() == record) else {
                continue;
            };
            if !member.active || origin.is_some_and(|other| !Arc::ptr_eq(other, issued)) {
                return None;
            }
            origin = Some(issued);
            targets.push(Destination {
                source: pending.source.clone(),
                participant: pid.clone(),
                identity: member.identity.clone(),
                epoch: member.epoch,
                signal: pending
                    .resolved
                    .get_or_init(|| Signal::new(&session.id))
                    .clone(),
            });
        }
        let issue = origin?;
        let issuer = session.original.get(&issue.offer.from_participant_id)?;
        if targets.len() != issue.count
            || !issuer.active
            || issuer.identity != issue.actor
            || issuer.epoch != issue.epoch
        {
            return None;
        }
        // Match the durable target order, independent of hash iteration.
        targets.sort_unstable_by(|a, b| a.participant.cmp(&b.participant));
        Some(ActiveBatch {
            offer: issue.offer.clone(),
            targets,
        })
    }
}
