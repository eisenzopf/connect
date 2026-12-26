//! A configured join is one contiguous group. Observe both directions before
//! publishing either the native binding or the recovered Session generation.
//! The global and per-Session scans use the installation witness, while the
//! native scan additionally verifies the private owner's seal and parent.
use super::*;
use connect_protocol::session_control::{Action, Request};

#[derive(Deserialize)]
struct Child {
    consultation_parent: String,
    request: Request,
    issuer: Issuer,
}
#[derive(Deserialize)]
struct Issuer {
    participant: String,
    epoch: u64,
}

impl Step {
    pub(super) fn pair_input(&self, children: &[Fact]) -> Result<Vec<u8>> {
        let (
            Link::Joined {
                invite,
                accept,
                participant,
                epoch,
                base,
                effective,
                ..
            },
            [first, second],
        ) = (&self.link, children)
        else {
            return Err(Error::storage());
        };
        let opening: Child = serde_json::from_slice(&first.body).map_err(err)?;
        let consent: Child = serde_json::from_slice(&second.body).map_err(err)?;
        if !matches!(&first.phase, Phase::Immediate{mutation_id,..} if mutation_id == invite)
            || !matches!(&second.phase, Phase::Immediate{mutation_id,..} if mutation_id == accept)
            || first.actor_k != self.origin.actor
            || second.actor_k == first.actor_k
            || first.session_k != second.session_k
            || first.session_k.is_none()
            || [first, second].iter().any(|row| {
                row.subject_kind != 7
                    || row.conversation_k != Some(self.origin.room)
                    || row.tenant_k != self.origin.tenant
                    || row.session_k != Some(row.subject_k)
                    || row.deliveries.is_empty()
            })
            || second.revision != Some((*effective).try_into().map_err(err)?)
            || first.revision.and_then(|v| v.checked_add(1)) != second.revision
            || base.checked_add(2) != Some(*effective)
            || opening.consultation_parent != self.origin.id
            || consent.consultation_parent != self.origin.id
            || opening.request.operation_id != *invite
            || consent.request.operation_id != *accept
            || opening.request.session_id != self.origin.session
            || consent.request.session_id != self.origin.session
            || opening.request.conversation_id != consent.request.conversation_id
            || opening.request.expected_revision != Some(*base)
            || consent.request.expected_revision != base.checked_add(1)
            || !matches!(&opening.request.action, Action::Invite{participants,..}
                if participants.as_slice() == [participant.as_str()])
            || !matches!(consent.request.action, Action::Accept { .. })
            || consent.issuer.participant != *participant
            || consent.issuer.epoch != *epoch
        {
            return Err(Error::storage());
        }
        let hashes = connect_durable::session_journal::consultation_children_digest(children)
            .map_err(err)?;
        serde_json::to_vec(&("private-join/v1", self, hashes)).map_err(err)
    }
}

impl Store {
    /// Called by cold Session readers in sequence order, across page boundaries.
    /// A nonempty buffer at EOF is always an incomplete decision.
    pub fn observe_consultation(
        pending: &mut Vec<Entry>,
        entry: &Entry,
        ids: &connect_durable::IdCodec,
        installation: &[u8; 16],
    ) -> Result<()> {
        Self::observe_consultation_step(pending, entry, Some((ids, installation)))
    }

    pub(crate) fn observe_consultation_step(
        pending: &mut Vec<Entry>,
        entry: &Entry,
        witness: Option<(&connect_durable::IdCodec, &[u8; 16])>,
    ) -> Result<()> {
        if pending
            .last()
            .is_some_and(|prior| prior.seq.checked_add(1) != Some(entry.seq))
        {
            return Err(Error::storage());
        }
        if connect_durable::session_journal::consultation_child(&entry.fact).map_err(err)? {
            if pending.len() >= 2 {
                return Err(Error::storage());
            }
            pending.push(entry.clone());
            return Ok(());
        }
        if entry.fact.subject_kind != SUBJECT_PRIVATE_CONSULTATION
            || !matches(entry)
            || entry.fact.revision != Some(1)
        {
            return if pending.is_empty() {
                Ok(())
            } else {
                Err(Error::storage())
            };
        }
        if pending.len() != 2 {
            return Err(Error::storage());
        }
        if let Some((ids, installation)) = witness {
            let signed = decode(entry)?;
            let children: Vec<_> = pending.drain(..).map(|r| r.fact).collect();
            let input = signed.step.pair_input(&children)?;
            if !ids.verify_close_witness(
                installation,
                &input,
                &signed.pair.ok_or_else(Error::storage)?,
            ) {
                return Err(Error::storage());
            }
        } else {
            // The native owner authenticates the exact preceding two rows in
            // Directory::restore under its private signing key.
            pending.clear();
        }
        Ok(())
    }
}
