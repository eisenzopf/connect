//! An interrupted provider cannot resume. A fresh, authorized reservation
//! may target the same member only after its exact public appearance left.
//! Never infer a departure from a missing host job or from a restart alone.
use super::*;
use connect_orchestration::{
    typed::participant_appearance::{step, Event, GuardValues, ParticipantAppearance, State},
    Effect,
};

pub(super) struct Appearance {
    source: String,
    participant: String,
    epoch: u64,
}

pub(super) fn original(
    c: &Connection,
    store: &Store,
    request: &Request,
    participant: &str,
    epoch: u64,
) -> Result<Appearance> {
    // Match the current invitation to the actual Connection in the last
    // immutable Joined fact, followed by an immutable Left. Neither an old
    // receipt nor a different native or pending replacement can lend proof.
    // As in snapshot recovery, a Ready observed before this writer took
    // ownership cannot retain physical custody in the new process.
    let owner = store.require_runtime_owner()?;
    let previous = owner.session_writer.get().ok_or_else(conflict)?.previous;
    let (source, connection): (String, String) = c
        .query_row(
            "SELECT t.source_id,p.connection_id
         FROM session_connected_presence a
         JOIN session_participants sp ON sp.session_id=a.session_id
           AND sp.participant_id=a.participant_id AND sp.membership_epoch=a.membership_epoch
         JOIN participants m ON m.participant_id=sp.participant_id
           AND m.membership_epoch=sp.membership_epoch
         JOIN session_invitation_targets t ON t.invitation_k=(
            SELECT invitation_k FROM session_invitation_targets
            WHERE session_id=?1 AND participant_id=?2 AND membership_epoch=?3
            ORDER BY invitation_k DESC LIMIT 1)
         JOIN session_participant_facts j ON j.fact_k=(
            SELECT fact_k FROM session_participant_facts
            WHERE session_id=?1 AND participant_id=?2 AND membership_epoch=?3
              AND kind='session_participant_joined' ORDER BY fact_k DESC LIMIT 1)
         JOIN native_assistant_providers p ON p.connection_id=json_extract(j.fact_json,'$.data.via_connection')
           AND p.ready_sequence<=?5 AND p.generation=1
           AND p.owner_id=m.identity_id AND p.runtime_epoch!=?4
           AND p.created_at IS NOT NULL AND p.closed_at IS NULL AND p.end_uncertain=1
         JOIN context_deliveries d ON d.id=p.delivery_id
           AND d.session_id=?1 AND d.conversation_id=m.conversation_id
         WHERE a.session_id=?1 AND a.participant_id=?2 AND a.membership_epoch=?3
           AND a.state='left' AND sp.state='present' AND m.kind='ai' AND m.active=1
           AND NOT EXISTS (SELECT 1 FROM connections
               WHERE session_id=?1 AND participant_id=?2 AND membership_epoch=?3
               AND state NOT IN ('retired','failed','interrupted'))",
            params![
                request.session_id,
                participant,
                epoch,
                store.runtime_epoch(),
                previous
            ],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(|_| Error::storage())?
        .ok_or_else(conflict)?;
    let original = crate::AssistantJoin::original_job(&source, participant, epoch);
    let sid = &request.session_id;
    if connection != format!("{original}_conn")
        || owner
            .session_offers
            .attached(sid, Some((participant, epoch)))?
        || crate::transitions::native_replacement_preserves_joined_presence(
            c,
            store,
            sid,
            participant,
            epoch,
        )?
    {
        return Err(conflict());
    }
    Ok(Appearance {
        source,
        participant: participant.into(),
        epoch,
    })
}

impl Appearance {
    /// The same savepoint has just frozen the new source and all targets.
    /// Refusal aborts that reservation before publication.
    pub(super) fn reserved(self, source: &str, targets: &[MemberView]) -> Result<()> {
        let guards = GuardValues {
            event_custody_matches_fact_custody: targets
                .iter()
                .any(|m| m.participant_id == self.participant && m.membership_epoch == self.epoch),
            event_applied_witness: !source.is_empty() && source != self.source,
            ..Default::default()
        };
        let (next, row) = step(
            State {
                participant_appearance: ParticipantAppearance::Left,
            },
            Event::InvitationReserved,
            &guards,
        )
        .map_err(|_| conflict())?;
        match (next.participant_appearance, row.effects) {
            (ParticipantAppearance::Invited, [Effect::AdapterDeliverInvitation]) => Ok(()),
            _ => Err(conflict()),
        }
    }
}
