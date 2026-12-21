//! Two connections of one Session still may not hear each other while a
//! private consultation holds either of them. The Session owner keeps both
//! the connections and the consultation, so it answers without SQL.
use super::*;
use crate::media_authorization::established::Key;
use std::collections::BTreeSet;

fn slot(origin: &NativeMediaOrigin) -> std::borrow::Cow<'_, [String]> {
    match origin.session_active() {
        Some(active) => active.slot.as_ref().into(),
        None => vec![origin.connection_id().to_owned()].into(),
    }
}

/// Every reader of an ordered pair asks this, whichever way it was admitted.
pub(in crate::peer_authority::connection_media) fn require_private_scope(
    owner: &InstallationOwnership,
    target: &NativeMediaOrigin,
    source: &NativeMediaOrigin,
) -> Result<()> {
    crate::authority_facts::used_process_state();
    let (to, from) = (slot(target), slot(source));
    for (private, other) in [(&to, &from), (&from, &to)] {
        let partner = crate::transitions::private_execution::floor::partner(owner, private)?;
        if partner.is_some_and(|id| !other.contains(&id)) {
            return Err(Error::forbidden());
        }
    }
    Ok(())
}

/// The commit that opens a consultation ends the installed routes it denies.
pub(in crate::peer_authority::connection_media) fn attach_private_keys(
    target: &NativeMediaOrigin,
    source: &NativeMediaOrigin,
    keys: &mut BTreeSet<Key>,
) {
    for origin in [target, source] {
        let names = slot(origin);
        keys.extend(names.iter().map(|id| Key::new("private-context", id, None)));
    }
}
