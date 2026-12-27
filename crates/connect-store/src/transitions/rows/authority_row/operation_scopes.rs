//! Current operation provenance without constructing a public status page.
//! The private row never escapes as a reply or retained authorization grant.
use super::*;
use crate::transitions::{admission, handoff_control, native_control, peer};
use crate::{AuthorityMode, AuthorityScope, PeerOperationClaim};
use std::collections::BTreeSet;

pub(in crate::transitions) fn operation_source_scopes(
    c: &Connection,
    actor: &Actor,
    claim: &PeerOperationClaim,
    require_permission: bool,
    recover: Option<&Store>,
) -> Result<Vec<AuthorityScope>> {
    let (target, scope) = peer::action_scope(&claim.action);
    id(target)?;
    if require_permission {
        actor.require(scope)?;
    }
    let tenant = authority::tenant(c, actor)?;
    let row = rows::find_for_authority(c, &tenant, &actor.identity_id, target)?
        .ok_or_else(Error::forbidden)?;
    let row = &row.0;
    let mut sources = current_scopes(c, claim, row, None, None)?;
    // Validate typed provenance only after the bounded decision walk.
    authority::read(c, actor, row)?;
    if let Some(store) = recover {
        if matches!(&claim.action, OperationAction::Get { .. }) {
            if row.telephone_commit_attempt
                && crate::transitions::native_replacements::recovery_disposition(c, row, store)?
                    .is_some()
            {
                let (_, _, recovery) =
                    store.native_replacement_bookkeeping_scopes(c, &row.record.record_id)?;
                sources.extend(recovery);
                return AuthorityScope::merged(&sources);
            }
            if let Some(recovery) = admission::native_recovery_scopes(c, row, store)? {
                sources.extend(recovery);
                return AuthorityScope::merged(&sources);
            }
        }
    }
    Ok(sources)
}
/// The caller has just authorized this exact full row and supplies the
/// complete roster of the snapshot's Conversation in the same transaction.
pub(in crate::transitions::rows) fn snapshot_scopes(
    c: &Connection,
    cid: &str,
    row: &Saved,
    receipt: Option<&crate::operations::receipts::Saved>,
) -> Result<Vec<AuthorityScope>> {
    id(&row.record.operation_id)?;
    let claim = PeerOperationClaim {
        action: OperationAction::Get {
            operation_id: row.record.operation_id.clone(),
        },
        conversation_id: Some(cid.into()),
        session_id: None,
        connection_id: None,
    };
    current_scopes(c, &claim, row, Some(cid), receipt)
}

fn current_scopes(
    c: &Connection,
    claim: &PeerOperationClaim,
    row: &Saved,
    covered: Option<&str>,
    receipt: Option<&crate::operations::receipts::Saved>,
) -> Result<Vec<AuthorityScope>> {
    for (asserted, actual) in [
        (&claim.conversation_id, &row.record.conversation_id),
        (&claim.session_id, &row.record.session_id),
        (&claim.connection_id, &row.record.connection_id),
    ] {
        if asserted
            .as_ref()
            .is_some_and(|id| Some(id) != actual.as_ref())
        {
            return Err(Error::forbidden());
        }
    }
    let mut sources = vec![];
    let mut seen = BTreeSet::new();
    let mut loaded;
    let mut current = row;
    loop {
        super::visit_source(&mut seen, &current.record.record_id)?;
        if matches!(&claim.action, OperationAction::Get { .. }) {
            // An immutable mounted opening below its late cancellation
            // shares the same readers as a direct status of that opening.
            if current.record.record_id == row.record.record_id {
                sources.extend(admission::status_scopes(c, current)?);
            } else if admission::opening_receipt(c, current)? {
                sources.extend(admission::owner_and_conversation_readers(current)?);
            } else {
                sources.extend(admission::row_scopes(current)?);
            }
        } else {
            let cancel = matches!(&claim.action, OperationAction::Cancel { .. });
            sources.extend(admission::decision_scopes(c, current, cancel)?);
        }
        if let Some(cid) = &current.record.conversation_id {
            if Some(cid.as_str()) != covered {
                sources.extend(crate::authority_admission::conversation_scopes(
                    c,
                    cid,
                    AuthorityMode::Read,
                )?);
            }
        }
        let record = &current.record.record_id;
        // Only a physical original can have physical members or a SQL
        // decision edge. Journal decisions inherit their target's readers
        // on the next iteration, under the same depth and cycle limits.
        let (members, next) = if let Some(target) = native_control::decision(c, record)? {
            (Vec::new(), Some(target))
        } else if let Some(ids) = handoff_control::journal_members(c, record)? {
            (ids, None)
        } else if crate::operations::application::get(c, record)?.is_some() {
            // The typed projection below retains the receipt's own frozen
            // identities and attachment owners, including outside this room.
            crate::authority_facts::used_process_state();
            (Vec::new(), None)
        } else {
            // Standalone and pre-mount records still carry their original
            // membership and decision links in the imported tables.
            let members = handoff_control::historical_identities(c, record)?;
            let decision = crate::authority_facts::row(
                c,
                "SELECT /*rows of operation ?1*/ target_record_id,action FROM operation_decisions WHERE operation_record_id=?1",
                rusqlite::params![record],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            )?;
            (members, decision)
        };
        for identity in members {
            sources.push(AuthorityScope::identity(&identity, AuthorityMode::Read)?);
        }
        if let Some((_, action)) = &next {
            if current.ledger || current.record.command_type != format!("operation.{action}") {
                return Err(Error::forbidden());
            }
        }
        if next.is_none() && !current.ledger {
            if let Some(saved) = receipt.filter(|_| std::ptr::eq(current, row)) {
                sources.extend(crate::operations::receipts::saved_projection_scopes(
                    c, saved, covered,
                )?);
            } else {
                peer::projection_scopes(c, current, &mut sources)?;
            }
        }
        // Match the fence manager's bounded distinct resource footprint without
        // counting duplicate source/member entries as additional authority.
        sources = AuthorityScope::merged(&sources)?;
        let Some((next, _)) = next else {
            break;
        };
        loaded = rows::for_authority(c, &next)?;
        current = &loaded.0;
    }
    Ok(sources)
}
