//! Slots from the sealed pre-journal prefix. Import only actual connections,
//! after the epoch fence. A reserved replacement name is not a physical slot.
//! No credentials, readiness or authorization are inferred from this count.
use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Slot {
    Absent,
    Closed,
    Interrupted,
    Open,
    Unknown,
}

fn classify(state: &str) -> Slot {
    match state {
        "retired" | "failed" => Slot::Closed,
        "interrupted" => Slot::Interrupted,
        "unknown" => Slot::Unknown,
        _ => Slot::Open,
    }
}

#[derive(Default)]
pub(super) struct Slots {
    by_id: HashMap<String, Slot>,
    unknown: HashMap<String, usize>,
    occupied: usize,
    interrupted: usize,
    invalid: bool,
}

impl Slots {
    fn set(&mut self, id: &str, session: &str, next: Slot) {
        let Some(current) = self.by_id.get_mut(id) else {
            self.invalid = true;
            return;
        };
        let before = std::mem::replace(current, next);
        if before == next {
            return;
        }
        if before == Slot::Interrupted {
            self.interrupted -= 1;
        }
        if next == Slot::Interrupted {
            self.interrupted += 1;
        }
        if before == Slot::Unknown {
            let Some(count) = self.unknown.get_mut(session) else {
                self.invalid = true;
                return;
            };
            *count -= 1;
            if *count == 0 {
                self.unknown.remove(session);
            }
        }
        if next == Slot::Unknown {
            *self.unknown.entry(session.into()).or_default() += 1;
        }
        if matches!(before, Slot::Open | Slot::Unknown) {
            self.occupied -= 1;
        }
        if matches!(next, Slot::Open | Slot::Unknown) {
            self.occupied += 1;
        }
    }

    pub(super) fn overlay(&mut self, id: &str, session: &str, state: &str) -> bool {
        let Some(slot) = self.by_id.get(id) else {
            return false;
        };
        if *slot != Slot::Absent {
            self.set(id, session, classify(state));
        }
        true
    }

    pub(super) fn occupied(&self) -> Result<usize> {
        (!self.invalid)
            .then_some(self.occupied)
            .ok_or_else(Error::storage)
    }

    pub(super) fn initial_slots(&self) -> Result<usize> {
        self.occupied()?
            .checked_add(self.interrupted)
            .ok_or_else(Error::storage)
    }

    pub(super) fn unknown(&self, session: &str) -> Result<bool> {
        self.occupied()?;
        Ok(self.unknown.contains_key(session))
    }
}

/// Called once, under the Store writer, with the physical parents already
/// read for recovery. Replayed signed media always wins over older state.
pub(crate) fn restore<'a>(
    owner: &InstallationOwnership,
    rows: impl Iterator<Item = &'a connect_protocol::events::ConnectionState>,
) -> Result<()> {
    let mut state = commands(owner)
        .ok_or_else(Error::storage)?
        .entries
        .write()
        .map_err(err)?;
    if !state.prior.by_id.is_empty() {
        // Activation may retry after a later component failed. Preserve any
        // subsequent withdrawals already published by the physical owner.
        return state.prior.occupied().map(|_| ());
    }
    let mut slots = Slots::default();
    let mut inactive = state.inactive;
    for row in rows {
        let id = &row.connection_id;
        let latest = if let Some(media) = state.media.get(id) {
            if matches!(classify(&media.state), Slot::Closed | Slot::Interrupted) {
                // From here on this id is accounted exclusively by slots.
                inactive = inactive.checked_sub(1).ok_or_else(Error::storage)?;
            }
            media.state.as_str()
        } else {
            row.state.as_str()
        };
        slots.by_id.insert(id.clone(), Slot::Absent);
        slots.set(id, &row.session_id, classify(latest));
    }
    state.inactive = inactive;
    state.prior = slots;
    Ok(())
}

/// Only the serialized Store connection can change a pre-journal lifetime.
/// Its transaction and savepoint rollback hooks undo these changes in reverse.
pub(crate) struct Change {
    pub id: String,
    pub session: String,
    pub before: String,
    pub after: Option<String>,
}

impl Change {
    pub(crate) fn apply(&self, owner: &InstallationOwnership, undo: bool) -> Result<()> {
        let mut state = commands(owner)
            .ok_or_else(Error::storage)?
            .entries
            .write()
            .map_err(err)?;
        let raw = if undo {
            Some(self.before.as_str())
        } else {
            self.after.as_deref()
        };
        let next = raw.map_or(Slot::Absent, |value| {
            classify(
                state
                    .media
                    .get(&self.id)
                    .map_or(value, |m| m.state.as_str()),
            )
        });
        state.prior.set(&self.id, &self.session, next);
        state.prior.occupied().map(|_| ())
    }
}

pub(crate) fn invalidate(owner: &InstallationOwnership) {
    if let Some(index) = commands(owner) {
        if let Ok(mut state) = index.entries.write() {
            state.prior.invalid = true;
        }
    }
}

#[cfg(test)]
#[test]
#[allow(clippy::unwrap_used)]
fn imported_slots_charge_only_latest_media_and_keep_sibling_unknowns() {
    let mut slots = Slots::default();
    for id in ["a", "b"] {
        slots.by_id.insert(id.into(), Slot::Absent);
        slots.set(id, "s", Slot::Unknown);
    }
    assert!(slots.overlay("a", "s", "retired"));
    assert!(slots.unknown("s").unwrap());
    assert!(!slots.unknown("other").unwrap());
    assert_eq!(slots.occupied().unwrap(), 1);
    assert!(slots.overlay("b", "s", "ready"));
    assert!(!slots.unknown("s").unwrap());
    assert!(!slots.overlay("fresh", "s", "active"));
    assert_eq!(slots.occupied().unwrap(), 1);
    assert!(slots.overlay("b", "s", "retired"));
    assert!(slots.overlay("b", "s", "retired"));
    assert_eq!(slots.occupied().unwrap(), 0);
    assert!(slots.overlay("b", "s", "interrupted"));
    assert_eq!(slots.occupied().unwrap(), 0);
    assert_eq!(slots.initial_slots().unwrap(), 1);
    assert!(slots.overlay("b", "s", "retired"));
    assert_eq!(slots.initial_slots().unwrap(), 0);
    slots.invalid = true;
    assert!(slots.occupied().is_err());
    assert!(slots.unknown("s").is_err());
}
