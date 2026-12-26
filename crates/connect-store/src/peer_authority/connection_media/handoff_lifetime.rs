//! Current audio authority after an attributed native handoff, never an old
//! execution grant. Private provenance remains retained for every other use.
mod lineage;
mod private_floor;
use super::*;
use crate::runtime_membership::topology::attempts::occupancy::{self, Cut, Lookup};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Use {
    Programme,
    InstalledProgramme,
    Presence,
}
pub(super) struct Current {
    pub record: String,
    pub pairs: BTreeSet<(String, String)>,
    pub scopes: Vec<AuthorityScope>,
    pub expires_at: i64,
    pub role: Option<String>,
}
/// Recorded membership only, used to require closure of an audience being
/// consumed. This neither issues a Core handle nor supplies media permission.
/// An audience that a later private consultation replaced is not consumed
/// again: that consultation's own members are, and they are named separately.
pub(super) fn previous_members(
    store: &Store,
    c: &Connection,
    session: &str,
    source_runtime: &str,
    retained: &str,
    parent: Option<&str>,
) -> Result<BTreeSet<String>> {
    if let Lookup::Mounted(last) =
        occupancy::last_audience(c, store.runtime_epoch(), session, source_runtime)?
    {
        let Some((handoff, members)) = last else {
            return Ok(BTreeSet::new());
        };
        return Ok(if replaced(store, c, &handoff, retained, parent)? {
            BTreeSet::new()
        } else {
            members
        });
    }
    // A pre-mount physical handoff can still finish in its original store.
    let plan: Option<String> = c.query_row(
        "SELECT n.plan_json FROM issued_native_handoffs n JOIN handoff_operations o ON o.record_id=n.operation_record_id JOIN handoff_effects e ON e.id=n.effect_id AND e.operation_record_id=n.operation_record_id AND e.state='confirmed' WHERE n.runtime_epoch=?1 AND o.session_id=?2 AND n.applied_json IS NOT NULL AND EXISTS(SELECT 1 FROM json_each(n.plan_json,'$.private_connections') g WHERE g.value=?3) ORDER BY json_extract(n.applied_json,'$.audience_revision') DESC,o.record_id DESC LIMIT 1",
        params![store.runtime_epoch(),session,source_runtime],|r|r.get(0)
    ).optional().map_err(|_|Error::storage())?;
    let Some(plan) = plan else {
        return Ok(BTreeSet::new());
    };
    let plan: serde_json::Value = serde_json::from_str(&plan).map_err(|_| Error::storage())?;
    plan["private_connections"]
        .as_array()
        .ok_or_else(Error::storage)?
        .iter()
        .map(|v| v.as_str().map(str::to_owned).ok_or_else(Error::storage))
        .collect()
}
/// Only a consultation whose sealed selection names this handoff took over its
/// audience: the one that the next handoff ends, or one that has returned.
fn replaced(
    store: &Store,
    c: &Connection,
    handoff: &str,
    retained: &str,
    parent: Option<&str>,
) -> Result<bool> {
    use crate::transitions::private_execution::floor;
    if let Some(parent) = parent {
        let named = floor::selection(c, parent, store.runtime_epoch(), true)?
            .is_some_and(|selection| selection["predecessor_handoff_record"] == handoff);
        if named {
            return Ok(true);
        }
    }
    floor::returned_after(c, retained, handoff)
}
pub(super) fn current(
    store: &Store,
    c: &Connection,
    origin: &NativeMediaOrigin,
) -> Result<Option<Current>> {
    current_except(store, c, origin, None, Use::Programme)
}
/// The live Session owner supplies the ports' current grants. This checks only
/// that the latest other handoff over the same device has a recorded outcome.
pub(super) fn require_no_other(
    store: &Store,
    c: &Connection,
    origin: &NativeMediaOrigin,
    own: Option<&str>,
) -> Result<()> {
    let ancestors = lineage::predecessors(store, c, origin)?;
    let observed = match occupancy::current(
        c,
        store.runtime_epoch(),
        origin.session_id(),
        &ancestors,
        own,
    )? {
        Lookup::Mounted(cut) => cut.map(|cut| cut.observed),
        Lookup::Historical => {
            historical_cut(c, store.runtime_epoch(), &ancestors, own)?.map(|(cut, _)| cut.observed)
        }
    };
    if matches!(observed, Some(None)) {
        return Err(Error::new(
            "handoff-pending",
            "Another native handoff on this connection is unfinished",
        ));
    }
    Ok(())
}

/// The last handoff that kept this phone. A connection identifies one
/// generation of a phone, so a newer one never inherits its answer.
fn kept_phone(store: &Store, c: &Connection, session: &str, phone: &str) -> Result<Option<String>> {
    let Lookup::Mounted(Some(cut)) =
        occupancy::current(c, store.runtime_epoch(), session, &[phone.to_owned()], None)?
    else {
        return Ok(None);
    };
    if cut.observed.is_none() {
        return Err(Error::new(
            "handoff-pending",
            "Native handoff outcome is not yet attributed",
        ));
    }
    Ok(Some(cut.record))
}

/// What a handoff gave a device and a phone it put together. Never nothing.
#[derive(Clone, Copy)]
pub(crate) struct HandedPhonePair {
    pub device_hears: bool,
    pub phone_hears: bool,
}

/// Whether a handoff put this device and this phone together. It stands in for
/// one thing only: having been in the original invitation of the phone. Every
/// caller still checks both credentials, their recipients, members and roles.
/// Refused when a handoff kept this phone for other people.
pub(crate) fn handed_phone_pair(
    store: &Store,
    c: &Connection,
    native: &NativeMediaOrigin,
    phone: &str,
) -> Result<Option<HandedPhonePair>> {
    let Some(record) = kept_phone(store, c, native.session_id(), phone)? else {
        return Ok(None);
    };
    // A phone inside a private talk belongs to that talk alone.
    if crate::connection_control::private_consultation::replacement_lineage::open_floor(c, phone)?
        .is_some()
    {
        return Err(Error::forbidden());
    }
    let life = current(store, c, native)?.ok_or_else(Error::forbidden)?;
    let pair = |target: &str, source: &str| life.pairs.contains(&(target.into(), source.into()));
    let handed = HandedPhonePair {
        device_hears: pair(native.connection_id(), phone),
        phone_hears: pair(phone, native.connection_id()),
    };
    if life.record != record || !(handed.device_hears || handed.phone_hears) {
        return Err(Error::forbidden());
    }
    Ok(Some(handed))
}

pub(super) fn current_except(
    store: &Store,
    c: &Connection,
    origin: &NativeMediaOrigin,
    own_unpublished: Option<&str>,
    purpose: Use,
) -> Result<Option<Current>> {
    if crate::runtime_membership::topology::attempts::excludes_handoff(
        c,
        store.runtime_epoch(),
        origin.session_id(),
    )? {
        return Ok(None);
    }
    let ancestors = lineage::predecessors(store, c, origin)?;
    let (saved, settled) = match occupancy::current(
        c,
        store.runtime_epoch(),
        origin.session_id(),
        &ancestors,
        own_unpublished,
    )? {
        Lookup::Mounted(None) => return Ok(None),
        Lookup::Mounted(Some(cut)) => {
            let settled = crate::runtime_membership::topology::settled(c, &cut.record)?
                .is_some_and(|decision| decision.has_result());
            (cut, settled)
        }
        Lookup::Historical => {
            let Some(saved) =
                historical_cut(c, store.runtime_epoch(), &ancestors, own_unpublished)?
            else {
                return Ok(None);
            };
            saved
        }
    };
    let Cut {
        record,
        request,
        plan,
        selected,
        observed,
        operation,
    } = saved;
    let Some(observed) = observed else {
        return Err(Error::new(
            "handoff-pending",
            "Native handoff outcome is not yet attributed",
        ));
    };
    let mut request: serde_json::Value =
        serde_json::from_str(&request).map_err(|_| Error::storage())?;
    request["operation_id"] = serde_json::json!(operation);
    let request = serde_json::from_value(request).map_err(|_| Error::storage())?;
    let plan = serde_json::from_str(&plan).map_err(|_| Error::storage())?;
    let selected = serde_json::from_str(&selected).map_err(|_| Error::storage())?;
    let observed: serde_json::Value =
        serde_json::from_str(&observed).map_err(|_| Error::storage())?;
    let current = validate_physical(
        store,
        c,
        origin,
        &record,
        &request,
        &plan,
        &selected,
        &observed["participant_handoff"]["incoming_role"],
        settled,
        purpose,
    )?;
    Ok(Some(current))
}

#[cfg(test)]
impl Store {
    /// Whether an old private floor keeps this port out of a handoff's audience.
    pub(crate) fn private_floor_blocks_for_test(
        &self,
        origin: &NativeMediaOrigin,
        handoff: &crate::NativeHandoffOrigin,
        plan: &serde_json::Value,
    ) -> Result<bool> {
        let request = handoff.request();
        let parent = request
            .payload_extensions
            .get("consultation_record_id")
            .and_then(|record| record.as_str());
        let c = self.connection()?;
        private_floor::blocks(
            &c,
            self.runtime_epoch(),
            origin,
            request,
            parent,
            handoff.record_id(),
            plan,
            false,
        )
    }
}

fn historical_cut(
    c: &Connection,
    runtime: &str,
    ancestors: &[String],
    own_unpublished: Option<&str>,
) -> Result<Option<(Cut, bool)>> {
    let ancestors = serde_json::to_string(ancestors).map_err(|_| Error::storage())?;
    crate::authority_facts::row(
        c,
        "SELECT /*completed replacements only*/ n.operation_record_id,o.intent_json,n.plan_json,
                n.selection_json,n.applied_json,o.operation_id,connect_topology_result_v1(o.record_id)
           FROM issued_native_handoffs n
           JOIN handoff_operations o ON o.record_id=n.operation_record_id
           JOIN handoff_effects e ON e.id=n.effect_id AND e.operation_record_id=n.operation_record_id
            AND e.state IN ('submitting','unknown','confirmed')
          WHERE n.runtime_epoch=?1 AND n.operation_record_id IS NOT ?3 AND n.started=1
            AND n.operation_state IN ('preparing','unknown','completed')
            AND EXISTS(SELECT 1 FROM json_each(n.selection_json) s
                WHERE json_extract(s.value,'$.connection_id') IN (SELECT value FROM json_each(?2))
                  AND (json_extract(s.value,'$.participant_id')=json_extract(o.intent_json,'$.intent.source_participant')
                    OR json_extract(s.value,'$.runtime_connection_id') IN (json_extract(n.plan_json,'$.handoff.incoming'),json_extract(n.plan_json,'$.handoff.retained'))))
          ORDER BY o.expected_revision DESC,o.created_at DESC,o.record_id DESC LIMIT 1",
        params![runtime, ancestors, own_unpublished],
        |r| Ok((Cut {
            record: r.get(0)?,
            request: r.get(1)?,
            plan: r.get(2)?,
            selected: r.get(3)?,
            observed: r.get(4)?,
            operation: r.get(5)?,
        }, r.get::<_, Option<String>>(6)?.is_some())),
    )
}

/// Shared physical validation. Only the original Started cut's sealed installer
/// may use the negotiated physical lifetime before its receipt is settled.
/// Ordinary command Readers retain their five-second custody bound.
pub(super) fn validate_physical(
    store: &Store,
    c: &Connection,
    origin: &NativeMediaOrigin,
    record: &str,
    request: &connect_protocol::transitions::TransitionRequest,
    plan: &serde_json::Value,
    selected: &serde_json::Value,
    incoming_role: &serde_json::Value,
    settled: bool,
    purpose: Use,
) -> Result<Current> {
    let connect_protocol::transitions::TransitionIntent::Handoff {
        source_participant,
        target_participant,
        outgoing,
        ..
    } = &request.intent
    else {
        return Err(Error::storage());
    };
    let group = plan["private_connections"]
        .as_array()
        .ok_or_else(Error::storage)?
        .iter()
        .map(|v| v.as_str().ok_or_else(Error::storage))
        .collect::<Result<BTreeSet<_>>>()?;
    let session_view = crate::runtime_membership::adapters::ready(
        c,
        &request.conversation_id,
        &request.session_id,
    )?;
    if !settled && session_view.session.topology_revision != request.expected_revision {
        return Err(Error::forbidden());
    }
    let mut scopes = crate::authority_admission::conversation_scopes(
        c,
        &request.conversation_id,
        AuthorityMode::Read,
    )?;
    let mut expires_at = if purpose == Use::InstalledProgramme {
        i64::MAX
    } else {
        crate::now() + 5
    };
    let mut bindings = BTreeMap::new();
    let mut slots = Vec::new();
    for slot in selected.as_array().ok_or_else(Error::storage)? {
        let runtime = slot["runtime_connection_id"]
            .as_str()
            .ok_or_else(Error::storage)?;
        if group.contains(runtime) {
            let current = if settled {
                lineage::latest_slot(store, c, &request.session_id, slot.clone())?
            } else {
                slot.clone()
            };
            bindings.insert(
                runtime.to_owned(),
                current["connection_id"]
                    .as_str()
                    .ok_or_else(Error::storage)?
                    .to_owned(),
            );
            slots.push((slot, current));
        }
    }
    let mut role_override = None;
    let mut found = false;
    let parent = request
        .payload_extensions
        .get("consultation_record_id")
        .and_then(|v| v.as_str());
    for (original, mut slot) in slots {
        if slot["connection_id"] != origin.connection_id()
            || slot["runtime_connection_id"] != origin.runtime_connection_id()
        {
            continue;
        }
        let runtime = slot["runtime_connection_id"]
            .as_str()
            .ok_or_else(Error::storage)?;
        found = true;
        let id = slot["connection_id"]
            .as_str()
            .ok_or_else(Error::storage)?
            .to_owned();
        let pid = slot["participant_id"]
            .as_str()
            .ok_or_else(Error::storage)?
            .to_owned();
        let key = slot["credential_id"].as_str().ok_or_else(Error::storage)?;
        let held = held_connection(c, &request.session_id, &id)?;
        let physical: Option<(String, String, String, i64)> = if let Some(live) = held {
            if !live.is_incarnation(
                &request.conversation_id,
                runtime,
                (
                    &pid,
                    slot["membership_epoch"]
                        .as_u64()
                        .ok_or_else(Error::storage)?,
                ),
                slot["generation"].as_u64().ok_or_else(Error::storage)?,
                (
                    text(&slot, "endpoint_id")?,
                    text(&slot, "device_id")?,
                    text(&slot, "key_id")?,
                ),
                key,
            ) {
                return Err(Error::forbidden());
            }
            // A route staged for a new login is checked with that login, which
            // its owner publishes only once every route is ready.
            let live = live.renewed_by(origin);
            Some((
                live.identity()?.to_owned(),
                live.origin().offer_record_id().to_owned(),
                live.credential()?.to_owned(),
                live.origin().expires_at,
            ))
        } else if lineage::journal_connection(c, &id)? {
            let leg = crate::transitions::native_command::consultation_leg(
                c,
                store.runtime_epoch(),
                &request.session_id,
                &request.conversation_id,
                &id,
                runtime,
                (
                    &pid,
                    slot["membership_epoch"]
                        .as_u64()
                        .ok_or_else(Error::storage)?,
                ),
                slot["generation"].as_u64().ok_or_else(Error::storage)?,
                text(&slot, "endpoint_id")?,
                text(&slot, "device_id")?,
                text(&slot, "key_id")?,
                key,
            )?;
            Some((leg.identity, leg.offer, leg.credential, leg.expires))
        } else {
            c.query_row(
            "SELECT v.identity_id,n.operation_record_id,n.credential_id,n.source_expires_at FROM current_native_connections v JOIN current_native_lifetimes l ON l.connection_id=v.id AND l.generation=v.generation AND l.runtime_epoch=v.observed_runtime_id AND l.retired=0 JOIN current_native_sources n ON n.operation_record_id=l.operation_record_id JOIN private_execution_operations o ON o.record_id=n.operation_record_id AND o.state='completed' JOIN issued_consultation_effects e ON e.id=n.effect_id AND e.state='confirmed' JOIN current_native_offers m ON m.connection_id=v.id JOIN participants p ON p.participant_id=v.participant_id AND p.membership_epoch=v.membership_epoch AND p.active=1 JOIN identities i ON i.id=v.identity_id AND i.revoked=0 JOIN conversations room ON room.id=p.conversation_id AND room.closed=0 WHERE v.id=?1 AND v.session_id=?2 AND v.participant_id=?3 AND v.membership_epoch=?4 AND v.generation=?5 AND v.observed_runtime_id=?6 AND m.runtime_connection_id=?7 AND (n.credential_id=?8 OR EXISTS(
                SELECT 1 FROM current_native_rotations applied
                WHERE applied.parent_record_id=l.operation_record_id AND applied.runtime_epoch=l.runtime_epoch
                 AND applied.state='applied' AND applied.started=1 AND applied.core_credential_revision=applied.epoch+1
                 AND applied.credential_id=n.credential_id AND applied.key_id=n.key_id
                 AND applied.source_expires_at=n.source_expires_at
            )) AND v.state IN ('ready','active') AND v.endpoint_id=?9 AND n.device_id=?10 AND n.key_id=?11",
            params![&id,request.session_id,&pid,slot["membership_epoch"].as_u64().ok_or_else(Error::storage)?,slot["generation"].as_u64().ok_or_else(Error::storage)?,store.runtime_epoch(),runtime,key,text(&slot,"endpoint_id")?,text(&slot,"device_id")?,text(&slot,"key_id")?],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)),
        ).optional().map_err(|_|Error::storage())?
        };
        let (identity, offer, credential, physical_expires_at) =
            physical.ok_or_else(Error::forbidden)?;
        // The mounted owner keeps devices, endpoints, credentials and keys.
        // Their SQL tables have no row for anything it issued.
        let (_, device) = crate::transitions::authority::verified_endpoint(
            c,
            text(&slot, "endpoint_id")?,
            &identity,
        )?;
        if device != text(&slot, "device_id")? {
            return Err(Error::forbidden());
        }
        let (signing_key, key_expiry) = {
            let claim = crate::PeerDeviceClaim {
                id: device,
                kind: text(&slot, "device_kind")?.into(),
                platform: text(&slot, "device_platform")?.into(),
            };
            let bound = crate::peer_credentials::signing::device_signing_key(
                c,
                &credential,
                text(&slot, "key_id")?,
                text(&slot, "key_algorithm")?,
                &claim,
            )?;
            if bound.identity_id != identity {
                return Err(Error::forbidden());
            }
            (bound.public_key, bound.expires_at)
        };
        let member = crate::runtime_membership::adapters::require(
            c,
            &request.session_id,
            &pid,
            slot["membership_epoch"]
                .as_u64()
                .ok_or_else(Error::storage)?,
        )?;
        if member.identity != identity {
            return Err(Error::forbidden());
        }
        let presence = member.role;
        // Only an observed rotation can replace the original selection's
        // credential and cutoff. A previously private origin can have a bound
        // narrower than the underlying unrotated admission row.
        if origin.credential_epoch > 0 {
            credential_refresh::require_epoch(store, c, origin)?;
            slot["credential_id"] = serde_json::json!(credential);
            slot["physical_expires_at"] = serde_json::json!(physical_expires_at);
        } else if credential != key {
            return Err(Error::forbidden());
        }
        if slot["public_key_sha256"] != hex::encode(Sha256::digest(&signing_key)) {
            return Err(Error::forbidden());
        }
        // Historical candidate provenance stays private. A newly registered
        // consultation can consume precisely the predecessor named in its
        // sealed selection, and only for its old public speaker as new primary.
        // A prepared successor's primary floor is a content boundary. Only the
        // exact current physical lifetime may cross it; every programme still
        // needs its own route grant and an unrelated floor still refuses.
        let other_floor: bool = if crate::transitions::private_execution::floor::mounted(c, &id)? {
            private_floor::blocks(
                c,
                store.runtime_epoch(),
                origin,
                request,
                parent,
                record,
                plan,
                purpose == Use::Presence && settled,
            )?
        } else {
            c.query_row(
            "SELECT EXISTS(SELECT 1 FROM native_private_content_floors f
             WHERE f.connection_id=?1 AND f.operation_record_id IS NOT ?2 AND NOT EXISTS(
                 SELECT 1 FROM issued_native_consultations n
                 JOIN handoff_operations previous ON previous.record_id=n.selection_json->>'predecessor_handoff_record'
                 WHERE n.operation_record_id=?2 AND n.runtime_epoch=?3 AND n.applied_json IS NOT NULL
                   AND connect_topology_at_v1(previous.record_id) IS NOT NULL AND previous.session_id=?4
                   AND previous.intent_json->>'$.payload_extensions.consultation_record_id'=f.operation_record_id
                   AND connect_topology_result_v1(previous.record_id)->>'$.admitted_connection_ids[0]'=?1
                   AND ?1=?5 AND f.is_candidate=1)
               AND NOT (?6 AND f.is_candidate=0 AND EXISTS(
                 SELECT 1 FROM issued_native_consultations next
                 JOIN private_execution_operations consult ON consult.record_id=next.operation_record_id
                 WHERE next.operation_record_id=f.operation_record_id AND next.runtime_epoch=?3
                   AND consult.command_type='session.consult' AND consult.session_id=?4 AND consult.connection_id=?1
                   AND next.selection_json->>'$.predecessor_handoff_record'=?7
                   AND next.selection_json->>'$.remote.runtime_connection_id'=?8
                   AND EXISTS(SELECT 1 FROM json_each(next.selection_json,'$.private') s
                       WHERE s.value->>'connection_id'=?1 AND s.value->>'runtime_connection_id'=?9
                         AND s.value->>'generation'=?10 AND s.value->>'participant_id'=?11
                         AND s.value->>'membership_epoch'=?12))))",
            params![&id, parent, store.runtime_epoch(), request.session_id, request.connection_id,
                purpose == Use::Presence && settled && plan["handoff"]["incoming"].as_str() == Some(origin.runtime_connection_id()),
                record, plan["handoff"]["retained"].as_str(), origin.runtime_connection_id(), origin.generation(),
                origin.participant_id(), origin.membership_epoch()], |r| r.get(0),
        ).map_err(|_| Error::storage())?
        };
        if other_floor {
            return Err(Error::forbidden());
        }
        let actor = crate::identity::actor_from_connection(c, &credential)?;
        actor.require("connection.offer")?;
        if pid == *target_participant {
            actor.require("session.handoff")?;
            if slot["connection_id"] == original["connection_id"]
                && request
                    .payload_extensions
                    .get("policy_ref")
                    .and_then(|v| v.as_str())
                    != Some(offer.as_str())
            {
                return Err(Error::forbidden());
            }
        }
        let desired = if pid == *source_participant {
            if *outgoing != connect_protocol::transitions::OutgoingDisposition::Observe {
                return Err(Error::forbidden());
            }
            actor.require("session.observation")?;
            Some("observer".to_owned())
        } else if pid == *target_participant {
            Some(
                incoming_role
                    .as_str()
                    .ok_or_else(Error::storage)?
                    .to_owned(),
            )
        } else {
            None
        };
        expires_at = expires_at.min(actor.expires_at).min(key_expiry).min(
            slot["physical_expires_at"]
                .as_i64()
                .ok_or_else(Error::storage)?,
        );
        scopes.push(AuthorityScope::identity(&identity, AuthorityMode::Read)?);
        if returns::describe(origin) != slot {
            return Err(Error::forbidden());
        }
        let _ = presence;
        if !settled {
            role_override = desired;
        }
    }
    if !found || bindings.len() != group.len() || crate::now() >= expires_at {
        return Err(Error::forbidden());
    }
    let mut pairs = BTreeSet::new();
    for (receiver, sources) in plan["receivers"].as_object().ok_or_else(Error::storage)? {
        let Some(target) = bindings.get(receiver) else {
            continue;
        };
        for source in sources.as_array().ok_or_else(Error::storage)? {
            let publisher = bindings
                .get(source.as_str().ok_or_else(Error::storage)?)
                .ok_or_else(Error::forbidden)?;
            pairs.insert((target.clone(), publisher.clone()));
        }
    }
    Ok(Current {
        record: record.to_owned(),
        pairs,
        scopes: AuthorityScope::merged(&scopes)?,
        expires_at,
        role: role_override,
    })
}

fn text<'a>(slot: &'a serde_json::Value, field: &str) -> Result<&'a str> {
    slot[field].as_str().ok_or_else(Error::storage)
}
