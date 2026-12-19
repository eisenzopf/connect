//! TX-012, YAML-001/002. Only a reserved opening may emit journal.create.
//! Publication consumes the sequence returned by the same committed group.
use super::{opening, Fact, Phase, SUBJECT_MEMBERSHIP};
use connect_orchestration::{
    typed::{
        conversation_lifecycle::{
            self as chart, ConversationLifecycle as Lifecycle, Event, GuardValues, State,
        },
        Refusal,
    },
    Effect,
};
use connect_protocol::{Error, Result};

#[derive(Clone, Copy, Eq, PartialEq)]
struct Custody<'a> {
    tenant: i64,
    actor: i64,
    room: i64,
    operation: &'a str,
    digest: &'a [u8; 32],
}

impl<'a> Custody<'a> {
    fn read(fact: &'a Fact) -> Result<Self> {
        let Phase::Immediate {
            mutation_id,
            digest,
        } = &fact.phase
        else {
            return Err(Error::storage());
        };
        let room = fact
            .conversation_k
            .filter(|v| *v > 0)
            .ok_or_else(Error::storage)?;
        if fact.tenant_k <= 0
            || fact.actor_k <= 0
            || fact.subject_kind != SUBJECT_MEMBERSHIP
            || mutation_id.is_empty()
            || !opening::is_opening(&fact.body)
        {
            return Err(Error::storage());
        }
        Ok(Self {
            tenant: fact.tenant_k,
            actor: fact.actor_k,
            room,
            operation: mutation_id,
            digest,
        })
    }
}

pub(crate) struct Creating<'a> {
    custody: Custody<'a>,
    state: State,
}

fn request(custody: Custody<'_>, current: bool, reserved: bool) -> Result<Creating<'_>> {
    let facts = GuardValues {
        fact_current_authority: current,
        fact_reserved_capacity: reserved,
        ..Default::default()
    };
    let (state, row) = chart::step(
        State {
            conversation_lifecycle: Lifecycle::Absent,
        },
        Event::ConversationCreate,
        &facts,
    )
    .map_err(|why| match why {
        Refusal::GuardRejected("currentAuthority") => Error::forbidden(),
        Refusal::GuardRejected("finiteCapacity") => {
            Error::new("capacity-exceeded", "No reserved Conversation capacity")
        }
        _ => Error::storage(),
    })?;
    if row.id != "ORCH-CREATE/request"
        || row.effects != [Effect::JournalCreate]
        || state.conversation_lifecycle != Lifecycle::Creating
    {
        return Err(Error::storage());
    }
    Ok(Creating { custody, state })
}

/// This runs under the serialized writer after the receipt and delivery
/// reservations. Task effects, when present, follow the opening in the group.
pub(crate) fn admit(group: &[Fact], current: bool, reserved: bool) -> Result<Option<Creating<'_>>> {
    group
        .first()
        .filter(|fact| fact.subject_kind == SUBJECT_MEMBERSHIP && opening::is_opening(&fact.body))
        .map(|fact| request(Custody::read(fact)?, current, reserved))
        .transpose()
}

impl Creating<'_> {
    fn settle(self, applied: Custody<'_>, seq: i64) -> Result<()> {
        let facts = GuardValues {
            event_custody_matches_fact_custody: self.custody == applied,
            event_applied_witness: seq > 0,
            ..Default::default()
        };
        let (state, row) = chart::step(self.state, Event::ConversationCreated, &facts)
            .map_err(|_| Error::storage())?;
        if row.id != "ORCH-CREATE/commit"
            || !row.effects.is_empty()
            || state.conversation_lifecycle != Lifecycle::Open
        {
            return Err(Error::storage());
        }
        Ok(())
    }

    pub(crate) fn commit(self, group: &[Fact], seq: i64) -> Result<()> {
        self.settle(
            Custody::read(group.first().ok_or_else(Error::storage)?)?,
            seq,
        )
    }
}

/// The signed opening and its checked issuer and recipient bindings prove
/// the original admission. Replay cannot run journal.create a second time.
pub(super) fn restore(entry: &super::Entry) -> Result<()> {
    let custody = Custody::read(&entry.fact)?;
    Creating {
        state: State {
            conversation_lifecycle: Lifecycle::Creating,
        },
        custody,
    }
    .settle(custody, entry.seq)
}

#[cfg(test)]
mod tests {
    use super::*;

    const ORIGINAL: Custody<'static> = Custody {
        tenant: 4,
        actor: 5,
        room: 6,
        operation: "create-7",
        digest: &[11; 32],
    };

    #[test]
    fn opening_requires_the_admitted_actor_and_reserved_delivery_capacity() {
        assert!(request(ORIGINAL, false, true).is_err());
        assert!(request(ORIGINAL, true, false).is_err());
        request(ORIGINAL, true, true)
            .unwrap()
            .settle(ORIGINAL, 1)
            .unwrap();
    }

    #[test]
    fn opening_rejects_a_missing_or_crossed_commit_witness() {
        for crossed in [
            Custody {
                tenant: 8,
                ..ORIGINAL
            },
            Custody {
                actor: 8,
                ..ORIGINAL
            },
            Custody {
                room: 8,
                ..ORIGINAL
            },
            Custody {
                operation: "other",
                ..ORIGINAL
            },
            Custody {
                digest: &[12; 32],
                ..ORIGINAL
            },
        ] {
            assert!(request(ORIGINAL, true, true)
                .unwrap()
                .settle(crossed, 1)
                .is_err());
        }
        assert!(request(ORIGINAL, true, true)
            .unwrap()
            .settle(ORIGINAL, 0)
            .is_err());
    }
}
