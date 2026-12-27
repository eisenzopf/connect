//! ALIGN-022/023. The Store owns the scoped facts. YAML v3 chooses the
//! journal effects and the only delivery transitions that can be published.
use super::*;
use crate::session_control::ending::budget::occupancy::DeliveryDebit;
use connect_orchestration::{
    typed::{
        message_acceptance::{self as send, MessageAcceptance},
        message_delivery::{self as delivery, MessageDelivery},
        participant_receipt_preferences as prefs, Refusal,
    },
    Effect,
};

fn refused(reason: Refusal) -> Error {
    match reason {
        Refusal::GuardRejected("finiteCapacity") => {
            Error::new("capacity-exceeded", "Message reservation unavailable")
        }
        Refusal::GuardRejected(
            "currentAuthority" | "ownPreferences" | "frozenAudience" | "receiptVisible"
            | "correlated",
        ) => Error::forbidden(),
        _ => Error::storage(),
    }
}

pub(super) fn preferences(actor: &Actor, member: &MemberView, cid: &str) -> Result<()> {
    // The scope was admitted by commit_message. Only the currently admitted
    // membership appearance can be the preference key.
    preference_rule(
        member.active && actor.expires_at > crate::now(),
        member.identity_id == actor.identity_id
            && member.conversation_id == cid
            && member.membership_epoch > 0,
    )
}

fn preference_rule(current: bool, own: bool) -> Result<()> {
    let facts = prefs::GuardValues {
        fact_current_authority: current,
        fact_own_preferences: own,
    };
    let (_, row) = prefs::step(
        prefs::State::default(),
        prefs::Event::ReceiptPreferencesSet,
        &facts,
    )
    .map_err(refused)?;
    if row.id != "ORCH-RECEIPT/preferences"
        || row.effects != [Effect::JournalSetOwnReceiptPreference]
    {
        return Err(Error::storage());
    }
    Ok(())
}

/// The policy chooses what the actor may disclose. Only the chart can
/// advance a lane. A suppressed or redundant request still has a private
/// answer for an exact retry, without a delivery or a receipt rank change.
pub(super) struct Report {
    recorded: Option<DeliveryState>,
    advance: Option<Advance>,
}
impl Report {
    pub(super) fn result(&self) -> (Option<DeliveryState>, bool) {
        (self.recorded, self.advance.is_some())
    }
}

impl State {
    pub(super) fn report(
        &self,
        change: &Change,
        id: &str,
        requested: ClientReceiptState,
    ) -> Result<Report> {
        // Check the frozen reporter, epoch, sender and conversation even on a
        // suppressed request or a retry that would be out of state.
        self.check_report(change, id)?;
        let key = (change.actor.participant.clone(), change.actor.epoch);
        let (delivered, read) = self.flags(&key);
        let prior = self.ranks.get(&(id.to_owned(), key));
        let correlated = prior.is_none_or(|r| {
            r.channel == "native"
                && r.message_id == id
                && r.participant_id == change.actor.participant
                && r.delivery_id == change.actor.participant
                && r.membership_epoch == change.actor.epoch
                && Some(r.conversation_id.as_str()) == change.operation.conversation_id()
        });
        let recorded = match requested {
            ClientReceiptState::Read if read => Some(DeliveryState::Read),
            _ if delivered => Some(DeliveryState::Delivered),
            _ => None,
        };
        let advance = match recorded {
            Some(rank) => Advance::select(
                prior.map_or(DeliveryState::Queued, |r| r.state),
                rank,
                false,
                correlated,
                if rank == DeliveryState::Read {
                    read
                } else {
                    delivered
                },
            )?,
            None => None,
        };
        Ok(Report { recorded, advance })
    }
}

pub(super) struct Advance {
    from: delivery::State,
    to: MessageDelivery,
}

impl Advance {
    pub(super) fn select(
        prior: DeliveryState,
        rank: DeliveryState,
        provider: bool,
        correlated: bool,
        visible: bool,
    ) -> Result<Option<Self>> {
        use delivery::Event::*;
        let from = delivery::State {
            message_delivery: match prior {
                DeliveryState::Queued => MessageDelivery::Queued,
                DeliveryState::Accepted => MessageDelivery::Submitted,
                DeliveryState::Unknown => MessageDelivery::Unknown,
                DeliveryState::Delivered => MessageDelivery::Delivered,
                DeliveryState::Read => MessageDelivery::Read,
                DeliveryState::Failed => MessageDelivery::Failed,
            },
        };
        let (event, to, id) = match (provider, rank) {
            (false, DeliveryState::Read) => (
                MessageRead,
                MessageDelivery::Read,
                "ORCH-RECEIPT/message.read",
            ),
            (false, DeliveryState::Delivered) => (
                MessageDelivered,
                MessageDelivery::Delivered,
                "ORCH-RECEIPT/message.delivered",
            ),
            (true, DeliveryState::Delivered) => (
                ProviderDeliveryObservation,
                MessageDelivery::Delivered,
                "ORCH-RECEIPT/provider-delivery-observation",
            ),
            _ => return Err(Error::storage()),
        };
        let guards = delivery::GuardValues {
            event_custody_matches_fact_custody: correlated,
            fact_recipient_receipt_allowed: visible,
            ..Default::default()
        };
        let (next, row) = match delivery::step(from, event, &guards) {
            Ok(step) => step,
            Err(Refusal::OutOfState)
                if correlated
                    && visible
                    && matches!(
                        from.message_delivery,
                        MessageDelivery::Delivered | MessageDelivery::Read
                    ) =>
            {
                return Ok(None)
            }
            Err(e) => return Err(refused(e)),
        };
        if row.id != id || next != from || row.effects != [Effect::JournalRecordReceipt] {
            return Err(Error::storage());
        }
        Ok(Some(Self { from, to }))
    }

    pub(super) fn commit(self, correlated: bool, seq: i64) -> Result<()> {
        let guards = delivery::GuardValues {
            event_custody_matches_fact_custody: correlated,
            event_applied_witness: seq > 0,
            ..Default::default()
        };
        let (event, id) = match self.to {
            MessageDelivery::Delivered => (
                delivery::Event::ReceiptCommittedDelivered,
                "ORCH-RECEIPT/committed-delivered",
            ),
            MessageDelivery::Read => (
                delivery::Event::ReceiptCommittedRead,
                "ORCH-RECEIPT/committed-read",
            ),
            _ => return Err(Error::storage()),
        };
        let (next, row) = delivery::step(self.from, event, &guards).map_err(storage)?;
        if row.id != id || next.message_delivery != self.to || !row.effects.is_empty() {
            return Err(Error::storage());
        }
        Ok(())
    }
}

enum Transition {
    Submit(send::State),
    Receipt(Advance),
    Private,
}

/// Hold the exact immutable fact through the writer's commit. A comparison
/// on the normal path is pointer-sized. A replacement must match all fields,
/// including the sealed body, original operation and addressed epochs.
pub(crate) struct Pending<'a> {
    fact: &'a Fact,
    transition: Transition,
}

impl Pending<'_> {
    pub(crate) fn commit(self, group: &[Fact], seq: i64) -> Result<()> {
        let applied = group.first().ok_or_else(Error::storage)?;
        let correlated = std::ptr::eq(self.fact, applied) || self.fact == applied;
        match self.transition {
            Transition::Submit(state) => {
                let facts = send::GuardValues {
                    event_custody_matches_fact_custody: correlated,
                    event_applied_witness: seq > 0,
                    ..Default::default()
                };
                let (next, row) =
                    send::step(state, send::Event::MessageAccepted, &facts).map_err(storage)?;
                if row.id != "ORCH-MESSAGE/accepted"
                    || next.message_acceptance != MessageAcceptance::Accepted
                    || row.effects != [Effect::WorkerDispatchReservedRecipients]
                {
                    return Err(Error::storage());
                }
                Ok(())
            }
            Transition::Receipt(advance) => advance.commit(correlated, seq),
            Transition::Private if correlated && seq > 0 => Ok(()),
            _ => Err(Error::storage()),
        }
    }
}

/// All callers have already checked the row owner, draft encoding, size,
/// attachment access, reply visibility and frozen addresses inside this writer.
pub(super) fn submit<'a>(
    fact: &'a Fact,
    change: &Change,
    current: bool,
    reserved: bool,
) -> Result<Pending<'a>> {
    let Operation::Send { message, .. } = &change.operation else {
        return Err(Error::storage());
    };
    if fact.subject_kind != SUBJECT_MESSAGE
        || fact.tenant_k != change.tenant
        || fact.conversation_k != Some(change.conversation)
        || fact.actor_k != change.actor.principal
        || !matches!(&fact.phase, Phase::Immediate { mutation_id, .. } if Some(mutation_id.as_str()) == change.operation.request_id())
    {
        return Err(Error::storage());
    }
    let facts = send::GuardValues {
        fact_current_authority: current,
        fact_audience_and_reply_valid: change.publish
            && change.recipients.contains(&change.actor)
            && fact.deliveries.len() == change.recipients.len()
            && change.recipients.iter().all(|r| {
                fact.deliveries
                    .binary_search_by_key(&r.principal, |d| d.recipient_k)
                    .is_ok_and(|n| {
                        let d = &fact.deliveries[n];
                        r.epoch > 0
                            && r.principal > 0
                            && d.projection == 1
                            && d.membership_epoch == i64::try_from(r.epoch).ok()
                    })
            }),
        fact_valid_typed_draft: change.message.as_ref().is_some_and(|id| !id.is_empty())
            && (!message.body.is_empty() || !message.attachments.is_empty()),
        fact_reserved_capacity: reserved,
        ..Default::default()
    };
    let (state, row) =
        send::step(send::State::default(), send::Event::MessageSend, &facts).map_err(refused)?;
    if row.id != "ORCH-MESSAGE/submit"
        || state.message_acceptance != MessageAcceptance::Submitting
        || row.effects != [Effect::JournalAcceptMessageWithEffects]
    {
        return Err(Error::storage());
    }
    Ok(Pending {
        fact,
        transition: Transition::Submit(state),
    })
}

fn receipt(report: Option<Report>) -> Transition {
    report
        .and_then(|r| r.advance)
        .map_or(Transition::Private, Transition::Receipt)
}

pub(super) fn admit<'a>(
    fact: &'a Fact,
    change: &Change,
    report: Option<Report>,
    current: bool,
    capacity: Option<(&DeliveryDebit, &DeliveryDebit, &DeliveryDebit)>,
) -> Result<Pending<'a>> {
    if matches!(change.operation, Operation::Send { .. }) {
        return submit(fact, change, current, capacity.is_some());
    }
    if !current {
        return Err(Error::forbidden());
    }
    if fact.subject_kind != SUBJECT_RECEIPT_STATE
        || capacity.is_none()
        || report.is_some() != matches!(change.operation, Operation::MessageReceipt { .. })
        || report
            .as_ref()
            .is_some_and(|r| r.result() != (change.receipt, change.publish))
    {
        return Err(Error::storage());
    }
    Ok(Pending {
        fact,
        transition: receipt(report),
    })
}

/// Staged sends can have additional task facts in the same commit. Only the
/// original message owns this reservation and the first returned sequence.
pub(crate) fn admit_staged(
    group: &[Fact],
    current: bool,
    reserved: bool,
) -> Result<Option<Pending<'_>>> {
    let Some(fact) = group.first().filter(|f| f.subject_kind == SUBJECT_MESSAGE) else {
        return Ok(None);
    };
    let env: Envelope = serde_json::from_slice(&fact.body).map_err(storage)?;
    let Phase::Immediate { digest, .. } = &fact.phase else {
        return Err(Error::storage());
    };
    if *digest != canonical(&env.change.operation)? {
        return Err(Error::storage());
    }
    submit(fact, &env.change, current, reserved).map(Some)
}

/// Replay selects the original rows using the verified admission seal and
/// the committed delivery set as historical evidence. It never charges
/// today's capacity, consults today's actor, or issues another provider job.
pub(super) fn restore(entry: &Entry, change: &Change, report: Option<Report>) -> Result<()> {
    let admitted = entry.fact.actor_k == change.actor.principal
        && change.actor.principal > 0
        && change.tenant > 0
        && change.conversation > 0
        && change.actor.epoch > 0;
    let transition = match &change.operation {
        Operation::Send { .. } if change.observation.is_some() || change.transcript.is_some() => {
            // A provider's immutable Session observation never issued Send.
            return Ok(());
        }
        Operation::Send { .. } => {
            let reserved = entry.seq > 0
                && entry.fact.revision == Some(1)
                && !entry.fact.deliveries.is_empty();
            return submit(&entry.fact, change, admitted, reserved)?
                .commit(std::slice::from_ref(&entry.fact), entry.seq);
        }
        Operation::ReceiptPreferencesSet { .. } => {
            preference_rule(
                admitted,
                !change.actor.identity.is_empty()
                    && !change.actor.participant.is_empty()
                    && entry.fact.deliveries.is_empty(),
            )?;
            Transition::Private
        }
        _ => receipt(report),
    };
    Pending {
        fact: &entry.fact,
        transition,
    }
    .commit(std::slice::from_ref(&entry.fact), entry.seq)
}
