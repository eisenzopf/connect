//! Resolve each principal and conversation once per ordered recovery batch.
//! All names and rows are discarded before the next batch or a rollback.
use super::{durable, JournalWriter};
use crate::session_runtime::durable_binding::closeout_entry;
use connect_store::RuntimeJournalEntry;
use std::collections::{hash_map::Entry, HashMap};

fn resolve<'a, K: Eq + std::hash::Hash>(
    names: &'a mut HashMap<K, String>,
    key: K,
    lookup: impl FnOnce() -> durable::Result<Option<String>>,
    missing: &'static str,
) -> durable::Result<&'a str> {
    Ok(match names.entry(key) {
        Entry::Occupied(found) => found.into_mut(),
        Entry::Vacant(slot) => slot.insert(lookup()?.ok_or(durable::Error::Invalid(missing))?),
    })
}

pub(super) fn append(
    tx: &mut durable::Tx<'_>,
    journal: &dyn JournalWriter,
    ids: &durable::IdCodec,
    closed: &[durable::OperationRecord],
) -> durable::Result<()> {
    let mut conversations = HashMap::new();
    let mut recipients = HashMap::new();
    let mut entries = Vec::with_capacity(closed.len().min(RuntimeJournalEntry::WRITE_BATCH));
    for batch in closed.chunks(RuntimeJournalEntry::WRITE_BATCH) {
        conversations.clear();
        recipients.clear();
        entries.clear();
        for done in batch {
            let address = done
                .journal
                .ok_or(durable::Error::Invalid("missing journal conversation key"))?;
            let conversation = resolve(
                &mut conversations,
                address,
                || journal.conversation_in(tx, address),
                "unresolved journal conversation",
            )?;
            if done
                .source
                .as_ref()
                .is_some_and(|source| source.conversation_id != conversation)
            {
                return Err(durable::Error::Invalid(
                    "journal conversation differs from accepted source",
                ));
            }
            let recipient = resolve(
                &mut recipients,
                done.owner,
                || tx.reads().principal_id(done.owner),
                "unresolved journal principal",
            )?;
            entries.push(closeout_entry(
                done,
                &ids.encode(done.op),
                recipient,
                conversation,
            )?);
        }
        journal.append_in(tx, &entries)?;
    }
    Ok(())
}
