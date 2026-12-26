//! Status reads share the journal reducer's immutable versions. The writer
//! stages replacements privately. Only a successful outer commit changes
//! the version visible by scoped name, including on expiry and retry.
use super::*;
use crate::originals::Originals;

/// A name owned by another ledger must be resolved by that owner. An absent
/// name is a complete answer for this ledger, including on a mixed install.
pub enum SessionLookup {
    Absent,
    OtherOwner,
    Found {
        row: OperationRecord,
        pending_setup: bool,
        withdrawn_cut: bool,
    },
}

#[derive(Default)]
pub(crate) struct Committed(HashMap<Name, Option<Arc<Original>>>);

impl Committed {
    pub(crate) fn restored(ledger: &Ledger, names: &Originals) -> Self {
        let mut out = Self::default();
        for name in names.operation_names() {
            out.refresh(ledger, name);
        }
        out
    }

    fn refresh(&mut self, ledger: &Ledger, name: Name) {
        let row = ledger
            .names
            .get(&name)
            .and_then(|key| ledger.by_key.get(key));
        self.0.insert(name, row.cloned());
    }

    // The undo list includes only jobs retained by the outer transaction.
    // Use their final versions, never a provisional or rolled back phase.
    pub(crate) fn apply(&mut self, ledger: &Ledger, changes: &[Undo]) {
        for change in changes {
            match change {
                Undo::Original(id, true) => self.refresh(ledger, *id),
                Undo::Move(prior) if prior.before.is_some() => {
                    if let Some(last) = ledger.by_key.get(&prior.op) {
                        self.0.insert(name(&last.row), Some(last.clone()));
                    }
                }
                Undo::Expired(id, _) => {
                    self.0.remove(id);
                }
                _ => {}
            }
        }
    }

    pub(crate) fn select(&self, id: Name) -> impl FnOnce() -> SessionLookup + use<> {
        // Clone only the shared pointer under the commit boundary. Copy
        // response bytes after releasing it. This never grants disclosure.
        let selected = self.0.get(&id).cloned();
        move || match selected {
            None => SessionLookup::Absent,
            Some(None) => SessionLookup::OtherOwner,
            Some(Some(o)) => SessionLookup::Found {
                row: o.row.clone(),
                pending_setup: o.row.state == OperationState::Unknown && o.pending().is_some(),
                withdrawn_cut: o.row.state == OperationState::Unknown
                    && matches!(o.setup, Some(SetupState::WithdrawnCut)),
            },
        }
    }
}
