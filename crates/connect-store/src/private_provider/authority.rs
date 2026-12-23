use super::*;
use crate::transitions::private_execution::links::media::provider_binding;
use connect_protocol::provisioning::IdentityKind;
pub(super) struct Facts {
    pub actor: Actor,
    pub delegate: Actor,
    pub candidate: String,
    pub primary: String,
    pub conversation: String,
    pub audience: Vec<(String, String, u64)>,
    pub audience_json: String,
    pub endpoint: Value,
    pub expires_at: i64,
    /// The physical members as they are now, after any device replacement.
    pub(super) physical: Value,
    scopes: Vec<AuthorityScope>,
    selected_json: Option<String>,
}
/// How long the resolved facts may be used.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Horizon {
    /// One bounded read under held authority.
    Read,
    /// Until a real deadline, because every change is announced.
    Installed,
}
pub(super) fn resolve(
    store: &Store,
    c: &Connection,
    context: &PrivateProviderContext,
) -> Result<Facts> {
    resolve_for(store, c, context, Horizon::Read)
}
pub(super) fn resolve_for(
    store: &Store,
    c: &Connection,
    context: &PrivateProviderContext,
    horizon: Horizon,
) -> Result<Facts> {
    #[cfg(test)]
    resolve_probe::entered(context);
    let origin = &context.selection.origin;
    let closed:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM issued_private_provider_contexts WHERE delivery_id=?1 AND closed_at IS NOT NULL)",[&context.delivery],|r|r.get(0)).map_err(|_|Error::storage())?;
    if closed {
        return Err(Error::forbidden());
    }

    let owner = store.require_runtime_owner()?;
    if origin.runtime != store.runtime_epoch()
        || !owner.current()
        || !origin
            .owner
            .upgrade()
            .is_some_and(|p| Arc::ptr_eq(&owner, &p))
    {
        return Err(Error::forbidden());
    }
    let (candidate,primary,audience_json):(String,String,String)=c.query_row("SELECT connection_id,primary_connection_id,audience_json FROM issued_native_consultation_legs WHERE operation_record_id=?1 AND original_digest=?2 AND runtime_epoch=?3",params![origin.record,origin.digest,origin.runtime],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).map_err(|_|Error::forbidden())?;
    let audience: Vec<(String, String, u64)> =
        serde_json::from_str(&audience_json).map_err(|_| Error::storage())?;
    if audience.len() != 2 {
        return Err(Error::forbidden());
    }
    let snapshot = context.selection.snapshot();
    let candidate_source = snapshot["private"]
        .as_array()
        .ok_or_else(Error::storage)?
        .iter()
        .find(|p| p["connection_id"] == candidate)
        .ok_or_else(Error::forbidden)?;
    let delegate_id = candidate_source["credential_id"]
        .as_str()
        .ok_or_else(Error::storage)?;
    let actor = crate::identity::actor_from_connection(c, &context.context_credential)?;
    actor.require("context_view")?;
    let delegate = crate::identity::actor_from_connection(c, delegate_id)?;
    delegate.require("context_view")?;
    let own =
        crate::audience::member(c, &actor.identity_id, &origin.request.conversation_id, true)?;
    let peer = crate::audience::member(
        c,
        &delegate.identity_id,
        &origin.request.conversation_id,
        true,
    )?;
    if !audience.contains(&(
        actor.identity_id.clone(),
        own.participant_id.clone(),
        own.membership_epoch,
    )) || !audience.contains(&(
        delegate.identity_id.clone(),
        peer.participant_id.clone(),
        peer.membership_epoch,
    )) || candidate_source["participant_id"] != peer.participant_id
        || candidate_source["membership_epoch"] != peer.membership_epoch
        || audience
            .iter()
            .any(|(id, _, _)| !actor.permits_recipient(id) || !delegate.permits_recipient(id))
    {
        return Err(Error::forbidden());
    }
    let ai:bool=c.query_row("SELECT p.kind='ai' AND i.kind='ai' FROM connect_current_participants_v161 p JOIN identities i ON i.id=p.identity_id WHERE p.participant_id=?1 AND p.membership_epoch=?2",params![peer.participant_id,peer.membership_epoch],|r|r.get(0)).map_err(|_|Error::storage())?;
    if !ai {
        return Err(Error::new(
            "unsupported-media-profile",
            "Private provider context requires a configured AI Participant",
        ));
    }
    let (revision, address, secret, device, device_kind, device_platform): (
        u64,
        String,
        String,
        String,
        String,
        String,
    ) = if let Some(e) = crate::operations::application::installed(c)
        .map(|o| o.resources.endpoint(&context.endpoint))
        .transpose()?
        .flatten()
    {
        if !e.verified()
            || e.transport.as_str() != "vapi-voice"
            || e.device.identity != delegate.identity_id
            || !["audio", "private-consultation"]
                .iter()
                .all(|cap| e.capabilities.iter().any(|v| v == *cap))
        {
            return Err(Error::forbidden());
        }
        (
            e.revision,
            e.address,
            e.secret_ref.ok_or_else(Error::forbidden)?,
            e.device.spec.id,
            e.device.spec.kind,
            e.device.spec.platform,
        )
    } else {
        c.query_row("SELECT e.revision,e.address,e.secret_ref,e.device_id,d.kind,d.platform FROM endpoints e JOIN devices d ON d.id=e.device_id AND d.identity_id=e.identity_id AND d.revoked=0 JOIN identities i ON i.id=e.identity_id AND i.revoked=0 WHERE e.id=?1 AND e.identity_id=?2 AND e.transport='vapi-voice' AND e.verification_state='verified' AND e.secret_ref IS NOT NULL AND EXISTS(SELECT 1 FROM json_each(e.capabilities_json) WHERE value='audio') AND EXISTS(SELECT 1 FROM json_each(e.capabilities_json) WHERE value='private-consultation')",params![context.endpoint,delegate.identity_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).optional().map_err(|_|Error::storage())?.ok_or_else(Error::forbidden)?
    };
    let endpoint = json!({"id":context.endpoint,"revision":revision,"address":address,"secret_ref":secret,"device_id":device,"device_kind":device_kind,"device_platform":device_platform});
    let state: String = c
        .query_row(
            "SELECT COALESCE(connect_topology_state_v1(record_id),state) FROM private_execution_operations WHERE record_id=?1",
            [origin.record_id()],
            |r| r.get(0),
        )
        .map_err(|_| Error::storage())?;
    let (source_expiry, selected_scopes, selected_json) = if state == "completed" {
        let current:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM confirmed_private_lifetimes l JOIN issued_native_consultations n ON n.operation_record_id=l.operation_record_id JOIN issued_consultation_effects e ON e.id=n.effect_id AND e.state='confirmed' WHERE l.operation_record_id=?1 AND l.restored_at IS NULL AND n.applied_json IS NOT NULL)",[origin.record_id()],|r|r.get(0)).map_err(|_|Error::storage())?;
        if !current {
            return Err(Error::forbidden());
        }
        let selected:String=c.query_row("SELECT selection_json FROM issued_native_consultations WHERE operation_record_id=?1",[origin.record_id()],|r|r.get(0)).map_err(|_|Error::storage())?;
        let selected_value: Value =
            serde_json::from_str(&selected).map_err(|_| Error::storage())?;
        if selected_value["private"] != snapshot["private"]
            || selected_value["remote"] != snapshot["remote"]
        {
            return Err(Error::forbidden());
        }
        use crate::connection_control::private_consultation::active;
        let validate = match horizon {
            Horizon::Read => active::validate,
            Horizon::Installed => active::validate_installed,
        };
        let active = validate(store, c, origin.record_id(), &selected, &audience_json)?;
        (active.expires_at, active.scopes, Some(selected))
    } else {
        let scopes = context.selection.scopes(store, c, false)?;
        let (source, _) = origin.require(store, c)?;
        (
            source.expires_at.min(origin.request.expires_at),
            scopes,
            None,
        )
    };
    let physical = match (&selected_json, horizon) {
        (Some(selected), Horizon::Installed) => {
            crate::connection_control::private_consultation::replacement_lineage::resolve(
                c,
                origin.record_id(),
                selected,
                &primary,
                store.runtime_epoch(),
            )?
            .selection
        }
        _ => snapshot,
    };
    let cutoff = match horizon {
        Horizon::Read => crate::now() + 5,
        Horizon::Installed => i64::MAX,
    };
    let expires_at = source_expiry
        .min(cutoff)
        .min(actor.expires_at)
        .min(delegate.expires_at);
    Ok(Facts {
        actor,
        delegate,
        candidate,
        primary,
        conversation: origin.request.conversation_id.clone(),
        audience,
        audience_json,
        endpoint,
        expires_at,
        physical,
        scopes: selected_scopes,
        selected_json,
    })
}
pub(super) fn scopes(
    store: &Store,
    c: &Connection,
    context: &PrivateProviderContext,
    write: bool,
) -> Result<Vec<AuthorityScope>> {
    let facts = resolve(store, c, context)?;
    scopes_for_facts(store, c, context, &facts, write)
}
// These facts are local to this exact held SQL interval. Never reuse them across
// SQL release, file admission, a transaction boundary, or external provider IO.
pub(super) fn scopes_for_facts(
    store: &Store,
    c: &Connection,
    context: &PrivateProviderContext,
    facts: &Facts,
    write: bool,
) -> Result<Vec<AuthorityScope>> {
    // resolve historically validates the stored committed selection, whereas
    // scopes validates the original selection. Reuse only exact equal bytes;
    // retain the second original validation for every differing representation.
    let mut scopes = if let Some(selected) = &facts.selected_json {
        let original = crate::provisioning::canonical_json(&context.selection.snapshot())?;
        if *selected == original {
            facts.scopes.clone()
        } else {
            crate::connection_control::private_consultation::active::validate(
                store,
                c,
                context.consultation_record_id(),
                &original,
                &facts.audience_json,
            )?
            .scopes
        }
    } else {
        facts.scopes.clone()
    };
    if write {
        scopes.extend(mutation_scopes(c, context.consultation_record_id())?);
    }
    scopes.push(AuthorityScope::identity(
        &facts.actor.identity_id,
        AuthorityMode::Read,
    )?);
    scopes.push(AuthorityScope::identity(
        &facts.delegate.identity_id,
        AuthorityMode::Read,
    )?);
    AuthorityScope::merged(&scopes)
}
pub(super) fn bound(store: &Store, c: &Connection, context: &PrivateProviderContext) -> Result<()> {
    let facts = resolve(store, c, context)?;
    bound_facts(store, c, context, &facts)
}
pub(super) fn bound_facts(
    store: &Store,
    c: &Connection,
    context: &PrivateProviderContext,
    facts: &Facts,
) -> Result<()> {
    let matched:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM issued_private_provider_contexts WHERE delivery_id=?1 AND operation_record_id=?2 AND attempt_id=?3 AND context_credential_id=?4 AND endpoint_id=?5 AND runtime_epoch=?6 AND endpoint_json=?7 AND selection_json=?8 AND source_digest=?9 AND delegate_credential_id=?10 AND audience_json=?11)",params![context.delivery,context.consultation_record_id(),context.attempt,context.context_credential,context.endpoint,store.runtime_epoch(),crate::provisioning::canonical_json(&facts.endpoint)?,crate::provisioning::canonical_json(&context.selection.snapshot())?,context.selection.origin.digest,facts.delegate.credential_id,facts.audience_json],|r|r.get(0)).map_err(|_|Error::storage())?;
    if !matched {
        return Err(Error::forbidden());
    }
    Ok(())
}
pub(super) fn bound_scopes(
    store: &Store,
    c: &Connection,
    context: &PrivateProviderContext,
    write: bool,
) -> Result<Vec<AuthorityScope>> {
    let facts = resolve(store, c, context)?;
    bound_facts(store, c, context, &facts)?;
    let mut scopes = scopes_for_facts(store, c, context, &facts, write)?;
    scopes.extend(captured_record_scopes(c, context)?);
    AuthorityScope::merged(&scopes)
}

/// The persisted host selection is the only source of Record names for file
/// admission. The same internal selection is compared against current SQL
/// under the complete guard before its bytes can be used for provider I/O.
pub(super) fn captured_record_scopes(
    c: &Connection,
    context: &PrivateProviderContext,
) -> Result<Vec<AuthorityScope>> {
    let encoded: String = c
        .query_row(
            "SELECT d.selection_json FROM issued_private_provider_contexts p
             JOIN issued_private_context_deliveries d ON d.id=p.delivery_id
             WHERE p.delivery_id=?1 AND p.attempt_id=?2",
            params![context.delivery, context.attempt],
            |row| row.get(0),
        )
        .map_err(|_| Error::forbidden())?;
    let view = serde_json::from_str(&encoded).map_err(|_| Error::storage())?;
    crate::records::context::view_record_scopes(&view)
}
pub(super) fn progress(c: &Connection, root: &str, store: &Store) -> Result<()> {
    if !crate::conversations::capacity(c, 1, 0, store)? {
        return Err(Error::new(
            "capacity-exceeded",
            "Private context journal capacity exceeded",
        ));
    }
    let (owner,cid,sid,operation,pid,epoch,state,revision):(String,String,String,String,String,u64,String,u64)=c.query_row("SELECT o.owner_id,o.conversation_id,o.session_id,o.operation_id,m.participant_id,m.membership_epoch,o.state,o.revision FROM private_execution_operations o JOIN handoff_members m ON m.operation_record_id=o.record_id AND m.identity_id=o.owner_id WHERE o.record_id=?1",[root],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?))).map_err(|_|Error::storage())?;
    if revision >= 9_007_199_254_740_990 {
        return Err(Error::new("conflict", "Operation revision exhausted"));
    }
    c.execute(
        "UPDATE operations SET revision=revision+1,updated_at=?2 WHERE record_id=?1",
        params![root, crate::now()],
    )
    .map_err(|_| Error::storage())?;
    let data =
        json!({"source_kind":"session","source_id":sid,"operation_id":operation,"state":state});
    crate::journal_append::append(
        c,
        crate::journal_append::JournalRow {
            operation_record_id: Some(root),
            resource_revision: Some(revision + 1),
            data_json: Some(data.to_string()),
            recipient_participant_id: Some(&pid),
            recipient_epoch: Some(epoch),
            ..crate::journal_append::JournalRow::new(
                format!("evt_{}", uuid::Uuid::new_v4()),
                &owner,
                &cid,
                "operation_updated",
            )
        },
    )
}

/// Called only under the actual media completion/plan fence. Initialization is
/// independent evidence; kind labels and decoded media cannot manufacture it.
pub(crate) fn ready_until(
    c: &Connection,
    store: &Store,
    root: &str,
    selected: &str,
    audience: &str,
) -> Result<Option<i64>> {
    if crate::runtime_membership::topology::attempts::control::admission(c, root)?.is_some() {
        let Some(delivery) = evidence::delivered(c, root, store.runtime_epoch())? else {
            return Ok(None);
        };
        let before = crate::now();
        let result = resolve_ready_until(c, store, root, selected, audience, Some(&delivery))?;
        if !delivery.current(c)? {
            return Ok(None);
        }
        if before != crate::now() {
            return Err(Error::new(
                "authority-busy",
                "Private provider policy clock advanced; retry current authority",
            ));
        }
        return Ok(result.filter(|until| *until > before));
    }
    // A transaction already owned by the caller supplies its snapshot.
    // Otherwise pin a read transaction for this lookup only. No result
    // survives to satisfy the next call, even for identical arguments.
    for _ in 0..3 {
        let before = crate::now();
        let result = if c.is_autocommit() {
            let tx = c.unchecked_transaction().map_err(|_| Error::storage())?;
            let result = resolve_ready_until(&tx, store, root, selected, audience, None)?;
            tx.commit().map_err(|_| Error::storage())?;
            result
        } else {
            resolve_ready_until(c, store, root, selected, audience, None)?
        };
        if before == crate::now() {
            return Ok(result.filter(|until| *until > before));
        }
    }
    Err(Error::new(
        "authority-busy",
        "Private provider policy clock advanced; retry current authority",
    ))
}

fn resolve_ready_until(
    c: &Connection,
    store: &Store,
    root: &str,
    selected: &str,
    audience: &str,
    delivery: Option<&evidence::Delivered>,
) -> Result<Option<i64>> {
    let saved: Option<(String, String, String, String, String, String, String)> = if let Some(d) =
        delivery
    {
        let (receipt, _) = d.receipt();
        Some((
            receipt.candidate.clone(),
            receipt.selection.clone(),
            receipt.audience.clone(),
            receipt.credential.clone(),
            receipt.delegate.clone(),
            receipt.endpoint.clone(),
            receipt.description.clone(),
        ))
    } else {
        c.query_row("SELECT p.connection_id,p.selection_json,p.audience_json,p.context_credential_id,p.delegate_credential_id,p.endpoint_id,p.endpoint_json FROM issued_private_provider_contexts p JOIN issued_private_context_deliveries d ON d.id=p.delivery_id AND d.state='delivered' AND d.provider='vapi' AND d.provider_ref=p.provider_ref WHERE p.operation_record_id=?1 AND p.runtime_epoch=?2 AND p.started=1 AND p.provider_ref IS NOT NULL AND p.delivered_at IS NOT NULL AND p.closed_at IS NULL",params![root,store.runtime_epoch()],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?))).optional().map_err(|_|Error::storage())?
    };
    let Some((
        candidate,
        original,
        original_audience,
        credential,
        delegate,
        endpoint,
        endpoint_json,
    )) = saved
    else {
        return Ok(None);
    };
    if original_audience != audience {
        return Ok(None);
    }
    let original: Value = serde_json::from_str(&original).map_err(|_| Error::storage())?;
    let selected: Value = serde_json::from_str(selected).map_err(|_| Error::storage())?;
    if original["private"] != selected["private"] || original["remote"] != selected["remote"] {
        return Ok(None);
    }
    let endpoint_json: Value =
        serde_json::from_str(&endpoint_json).map_err(|_| Error::storage())?;
    let (Ok(actor), Ok(delegate)) = (
        crate::identity::actor_from_connection(c, &credential),
        crate::identity::actor_from_connection(c, &delegate),
    ) else {
        return Ok(None);
    };
    if !actor.permits("context_view") || !delegate.permits("context_view") {
        return Ok(None);
    }
    let audience: Vec<(String, String, u64)> =
        serde_json::from_str(audience).map_err(|_| Error::storage())?;
    let mut owner = false;
    let mut peer = false;
    for (identity, pid, epoch) in &audience {
        let current = crate::membership::journal::current_epoch(c, pid, identity, *epoch)?;
        if !current || !actor.permits_recipient(identity) || !delegate.permits_recipient(identity) {
            return Ok(None);
        }
        owner |= identity == &actor.identity_id;
        peer |= identity == &delegate.identity_id;
    }
    if !owner || !peer {
        return Ok(None);
    }
    let exact: bool = if let Some(e) = crate::operations::application::installed(c)
        .map(|o| o.resources.endpoint(&endpoint))
        .transpose()?
        .flatten()
    {
        e.verified()
            && e.transport.as_str() == "vapi-voice"
            && e.device.identity == delegate.identity_id
            && endpoint_json["revision"] == e.revision
            && endpoint_json["device_id"] == e.device.spec.id
            && endpoint_json["address"] == e.address
            && e.secret_ref.is_some()
            && endpoint_json["secret_ref"].as_str() == e.secret_ref.as_deref()
            && endpoint_json["device_kind"] == e.device.spec.kind
            && endpoint_json["device_platform"] == e.device.spec.platform
            && ["audio", "private-consultation"]
                .iter()
                .all(|cap| e.capabilities.iter().any(|v| v == *cap))
            && if delivery.is_some() {
                let link = provider_binding(c, root, store.runtime_epoch())?;
                if link.connection != candidate || !link.native {
                    return Ok(None);
                }
                let (identity, kind, person_kind) = provider_participant(c, root, &link)?;
                identity == delegate.identity_id && kind == IdentityKind::Ai && person_kind == "ai"
            } else {
                c.query_row("SELECT EXISTS(SELECT 1 FROM current_native_connections v JOIN identities i ON i.id=v.identity_id
                 JOIN connect_current_participants_v161 p ON p.participant_id=v.participant_id AND p.identity_id=v.identity_id AND p.active=1 AND p.kind='ai'
                 WHERE v.id=?1 AND i.id=?2 AND i.kind='ai' AND i.revoked=0)",params![candidate,delegate.identity_id],|r|r.get(0)).map_err(|_|Error::storage())?
            }
    } else if delivery.is_some() {
        false
    } else {
        c.query_row("SELECT EXISTS(SELECT 1 FROM endpoints e JOIN devices d ON d.id=e.device_id AND d.identity_id=e.identity_id AND d.revoked=0 JOIN identities i ON i.id=e.identity_id AND i.revoked=0 JOIN current_native_connections v ON v.identity_id=e.identity_id JOIN connect_current_participants_v161 p ON p.participant_id=v.participant_id AND p.identity_id=v.identity_id AND p.active=1 AND p.kind='ai' WHERE e.id=?1 AND e.identity_id=?2 AND e.verification_state='verified' AND e.transport='vapi-voice' AND e.revision=?3 AND e.device_id=?4 AND e.address=?5 AND e.secret_ref=?6 AND v.id=?7 AND d.kind=?8 AND d.platform=?9 AND i.kind='ai' AND EXISTS(SELECT 1 FROM json_each(e.capabilities_json) WHERE value='audio') AND EXISTS(SELECT 1 FROM json_each(e.capabilities_json) WHERE value='private-consultation'))",params![endpoint,delegate.identity_id,endpoint_json["revision"].as_u64().ok_or_else(Error::storage)?,endpoint_json["device_id"].as_str().ok_or_else(Error::storage)?,endpoint_json["address"].as_str().ok_or_else(Error::storage)?,endpoint_json["secret_ref"].as_str().ok_or_else(Error::storage)?,candidate,endpoint_json["device_kind"].as_str().ok_or_else(Error::storage)?,endpoint_json["device_platform"].as_str().ok_or_else(Error::storage)?],|r|r.get(0)).map_err(|_|Error::storage())?
    };
    if !exact {
        return Ok(None);
    }
    let (encoded, cid): (String, String) = if let Some(d) = delivery {
        let (receipt, cid) = d.receipt();
        (receipt.view.clone(), cid.to_owned())
    } else {
        c.query_row("SELECT d.selection_json,d.conversation_id FROM issued_private_context_deliveries d JOIN issued_private_provider_contexts p ON p.delivery_id=d.id WHERE p.operation_record_id=?1",[root],|r|Ok((r.get(0)?,r.get(1)?))).map_err(|_|Error::storage())?
    };
    let view: ContextView = serde_json::from_str(&encoded).map_err(|_| Error::storage())?;
    match crate::context::authorize_private_export_events(
        c,
        &actor,
        &delegate.identity_id,
        Some(&delegate),
        &cid,
        &view.items.iter().map(|i| i.sequence).collect::<Vec<_>>(),
        Some(root),
    ) {
        Ok(()) => {}
        Err(e) if matches!(e.code.as_str(), "unauthorized" | "forbidden" | "gone") => {
            return Ok(None)
        }
        Err(e) => return Err(e),
    }
    let current = crate::context::view_for_private_scope_at(
        store,
        c,
        &actor,
        &cid,
        1000,
        Some(&delegate.identity_id),
        Some(&delegate),
        Some(view.watermark),
        Some(root),
    )?;
    if serde_json::to_value(&current).map_err(|_| Error::storage())?
        != serde_json::to_value(&view).map_err(|_| Error::storage())?
    {
        return Ok(None);
    }
    Ok(Some(crate::records::context::deadline(&view).map_or(
        actor.expires_at.min(delegate.expires_at),
        |until| actor.expires_at.min(delegate.expires_at).min(until),
    )))
}
pub(crate) fn ready(
    c: &Connection,
    store: &Store,
    root: &str,
    selected: &str,
    audience: &str,
) -> Result<bool> {
    Ok(ready_until(c, store, root, selected, audience)?.is_some())
}

/// Check the issued appearance and current identity independently. Either
/// AI label requires a provider, but a delivery needs both labels to agree.
fn provider_participant(
    c: &Connection,
    record: &str,
    link: &crate::transitions::private_execution::links::media::ProviderBinding,
) -> Result<(String, IdentityKind, String)> {
    let (identity, kind) = crate::runtime_membership::adapters::participant_kind(
        c,
        &link.session,
        &link.participant,
        link.epoch,
    )?;
    let person = crate::identity::directory::lookup(c, &identity)?;
    if person.revoked {
        return Err(Error::forbidden());
    }
    if link.native {
        let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
        // A signed Session offer never installs a Store preparation. Verify
        // the exact private grant here, including its parent, before using
        // the participant kind to decide whether provider context is needed.
        let generation = if let Some(held) =
            crate::peer_authority::held_connection(c, &link.session, &link.connection)?
        {
            let active = held.origin();
            if held.identity()? != identity
                || held.private_parent()? != Some(record)
                || held.endpoint() != link.endpoint
                || active.participant_id() != link.participant
                || active.membership_epoch() != link.epoch
                || active.session_id() != link.session
                || active.connection_id() != link.connection
            {
                return Err(Error::forbidden());
            }
            active.generation()
        } else {
            let bound = crate::connection_control::preparation::get(c, &link.connection)?
                .ok_or_else(Error::forbidden)?;
            if bound.owner != identity
                || bound.value.session_id != link.session
                || bound.value.participant_id != link.participant
                || bound.value.membership_epoch != link.epoch
                || bound.value.endpoint_id != link.endpoint
            {
                return Err(Error::forbidden());
            }
            bound.value.generation
        };
        if crate::runtime_membership::topology::withdrawn(&owner, &link.connection, generation)?
            || !owner.current()
        {
            return Err(Error::forbidden());
        }
    }
    Ok((identity, kind, person.kind.clone()))
}

/// The person who uses one of this call's two private connections, as the call
/// has it now.
pub(super) struct PrivateMember {
    pub identity: String,
    pub participant: String,
    pub epoch: u64,
    pub generation: u64,
}

/// The Session owner answers for a connection it holds, and refuses one that
/// has ended or changed its credential. The Store has a row only for a
/// connection it issued itself. The AI's connection must belong to this
/// consultation.
pub(super) fn private_member(
    c: &Connection,
    context: &PrivateProviderContext,
    facts: &Facts,
    connection: &str,
) -> Result<PrivateMember> {
    let session = &context.selection.origin.request.session_id;
    if let Some(live) = crate::peer_authority::held_connection(c, session, connection)? {
        if connection == facts.candidate
            && live.private_parent()? != Some(context.consultation_record_id())
        {
            return Err(Error::forbidden());
        }
        let origin = live.origin();
        return Ok(PrivateMember {
            identity: live.identity()?.into(),
            participant: origin.participant_id().into(),
            epoch: origin.membership_epoch(),
            generation: origin.generation(),
        });
    }
    c.query_row(
        "SELECT identity_id,participant_id,membership_epoch,generation FROM current_native_connections WHERE id=?1 AND session_id=?2",
        params![connection, session],
        |r| {
            Ok(PrivateMember {
                identity: r.get(0)?,
                participant: r.get(1)?,
                epoch: r.get(2)?,
                generation: r.get(3)?,
            })
        },
    )
    .optional()
    .map_err(|_| Error::storage())?
    .ok_or_else(Error::forbidden)
}

/// Asks whether `connection` may speak as the AI of this consultation.
#[cfg(test)]
impl Store {
    pub(crate) fn private_ai_for_test(
        &self,
        context: &PrivateProviderContext,
        connection: &str,
    ) -> Result<(String, u64)> {
        let c = self.connection()?;
        let mut facts = resolve(self, &c, context)?;
        facts.candidate = connection.into();
        private_member(&c, context, &facts, connection).map(|ai| (ai.participant, ai.generation))
    }
}

pub(crate) fn require_for_native(
    c: &Connection,
    store: &Store,
    root: &str,
    selected: &str,
) -> Result<()> {
    let (ai, audience) = if crate::runtime_membership::topology::attempts::control::admission(
        c, root,
    )?
    .is_some()
    {
        let link = provider_binding(c, root, store.runtime_epoch())?;
        let (_, kind, person_kind) = provider_participant(c, root, &link)?;
        (
            kind == IdentityKind::Ai || person_kind == "ai",
            link.audience,
        )
    } else {
        let (candidate,audience):(String,String)=c.query_row("SELECT connection_id,audience_json FROM consultation_candidate_bindings WHERE operation_record_id=?1",[root],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(|_|Error::storage())?.ok_or_else(||Error::new("not-ready","A fresh private candidate must be registered"))?;
        let ai:bool=c.query_row("SELECT p.kind='ai' OR i.kind='ai' FROM current_native_connections v JOIN connect_current_participants_v161 p ON p.participant_id=v.participant_id JOIN identities i ON i.id=v.identity_id WHERE v.id=?1",[candidate],|r|r.get(0)).map_err(|_|Error::storage())?;
        (ai, audience)
    };
    if ai && !ready(c, store, root, selected, &audience)? {
        return Err(Error::new(
            "not-ready",
            "Private provider context initialization is not confirmed",
        ));
    }
    Ok(())
}

// Same exact historical operation footprint used by transition mutation
// admission. Do not resolve a revoked credential to record captured facts.
pub(super) fn mutation_scopes(c: &Connection, root: &str) -> Result<Vec<AuthorityScope>> {
    let (owner, cid): (String, Option<String>) = c
        .query_row(
            "SELECT owner_id,conversation_id FROM private_execution_operations WHERE record_id=?1",
            [root],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(|_| Error::storage())?
        .ok_or_else(Error::forbidden)?;
    let cid = cid.as_deref().ok_or_else(Error::forbidden)?;
    // Provider lifecycle metadata changes the Conversation, not the actor's
    // identity policy. Retain current identity reads; only exact enrolled
    // subjects referenced by the operations trigger additionally require Write.
    let mut scopes = vec![
        AuthorityScope::identity(&owner, AuthorityMode::Read)?,
        AuthorityScope::conversation(cid, AuthorityMode::Write)?,
    ];
    for subject in crate::authority_facts::all(c, "SELECT /*rows of operation ?1*/ e.identity_id FROM client_enrollments e JOIN private_execution_operations o ON o.tenant_id=e.tenant_id AND o.owner_id=e.issuer_identity_id AND o.operation_id=e.complete_operation_id WHERE o.record_id=?1", rusqlite::params![root], |row| row.get::<_, String>(0))?
    {
        scopes.push(AuthorityScope::identity(
            &subject,
            AuthorityMode::Write,
        )?);
    }
    AuthorityScope::merged(&scopes)
}

// Invocation-local test observation only. No field, branch or synchronization
// remains in production; match only this requested immutable delivery identity.
#[cfg(test)]
mod resolve_probe {
    use super::*;
    use std::{
        cell::{Cell, RefCell},
        rc::Rc,
    };
    struct Probe {
        delivery: String,
        calls: Rc<Cell<usize>>,
    }
    thread_local! { static CURRENT: RefCell<Option<Probe>> = const { RefCell::new(None) }; }
    struct Restore(Option<Probe>);
    impl Drop for Restore {
        fn drop(&mut self) {
            CURRENT.with(|current| {
                current.replace(self.0.take());
            });
        }
    }
    pub(super) fn counted<T>(
        context: &PrivateProviderContext,
        work: impl FnOnce() -> T,
    ) -> (T, usize) {
        let calls = Rc::new(Cell::new(0));
        let previous = CURRENT.with(|current| {
            current.replace(Some(Probe {
                delivery: context.delivery.clone(),
                calls: calls.clone(),
            }))
        });
        let _restore = Restore(previous);
        let value = work();
        (value, calls.get())
    }
    pub(super) fn entered(context: &PrivateProviderContext) {
        CURRENT.with(|current| {
            if let Some(probe) = current
                .borrow()
                .as_ref()
                .filter(|probe| probe.delivery == context.delivery)
            {
                probe.calls.set(probe.calls.get() + 1);
            }
        });
    }
}
#[cfg(test)]
pub(super) fn counted_resolves<T>(
    context: &PrivateProviderContext,
    work: impl FnOnce() -> T,
) -> (T, usize) {
    resolve_probe::counted(context, work)
}
