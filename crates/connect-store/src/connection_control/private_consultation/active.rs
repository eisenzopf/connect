//! Current physical authority for an established private context. No execution
//! credential, expired lease, provider memory or retained reader is reused.
use super::*;
use serde::Deserialize;
use sha2::{Digest, Sha256};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Incarnation {
    connection_id: String,
    runtime_connection_id: String,
    participant_id: String,
    membership_epoch: u64,
    generation: u64,
    credential_id: String,
    key_id: String,
    key_algorithm: String,
    public_key_sha256: String,
    device_id: String,
    device_kind: String,
    device_platform: String,
    endpoint_id: String,
    physical_expires_at: i64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    remote: PhysicalIncarnation,
    private: Vec<PhysicalIncarnation>,
    outside: Vec<Incarnation>,
    outside_sip: Option<Vec<crate::peer_authority::SipSnapshot>>,
}
#[derive(Deserialize)]
#[serde(untagged)]
enum PhysicalIncarnation {
    Native(Incarnation),
    Sip(crate::peer_authority::SipSnapshot),
}
impl PhysicalIncarnation {
    fn native(&self) -> Option<&Incarnation> {
        match self {
            Self::Native(v) => Some(v),
            Self::Sip(_) => None,
        }
    }
    fn sip(&self) -> Option<&crate::peer_authority::SipSnapshot> {
        match self {
            Self::Native(_) => None,
            Self::Sip(v) => Some(v),
        }
    }
    fn connection_id(&self) -> &str {
        match self {
            Self::Native(v) => &v.connection_id,
            Self::Sip(v) => v.connection_id(),
        }
    }
}
pub(crate) struct Established {
    pub primary: String,
    pub remote: String,
    pub candidate: String,
    pub session: String,
    pub scopes: Vec<AuthorityScope>,
    pub expires_at: i64,
}

/// Resolve the exact captured physical scene under current native credential,
/// Device, Endpoint, membership and presence authority. Outside peers may leave
/// independently; they cannot inherit either private slot.
pub(crate) fn validate(
    store: &Store,
    c: &Connection,
    record: &str,
    selected: &str,
    audience: &str,
) -> Result<Established> {
    validate_for(store, c, record, selected, audience, Purpose::Media)
}
pub(crate) fn validate_for(
    store: &Store,
    c: &Connection,
    record: &str,
    selected: &str,
    audience: &str,
    purpose: Purpose,
) -> Result<Established> {
    validate_with_expiry(
        store,
        c,
        record,
        selected,
        audience,
        purpose,
        SipExpiry::Control,
        None,
    )
}

pub(crate) fn validate_installed(
    store: &Store,
    c: &Connection,
    record: &str,
    selected: &str,
    audience: &str,
) -> Result<Established> {
    validate_with_expiry(
        store,
        c,
        record,
        selected,
        audience,
        Purpose::Media,
        SipExpiry::Physical,
        None,
    )
}

/// A prospective presence exists only in the original Started replacement
/// ledger and signed activation. Store separately reconstructs those live
/// facts before using this exact candidate in place of the old primary.
pub(crate) struct ProspectivePrimary<'a> {
    pub lineage: &'a replacement_lineage::Successor,
    pub view: &'a crate::PeerConnectionProjection,
    pub scopes: &'a [AuthorityScope],
    pub expires_at: i64,
}

pub(crate) fn validate_installed_replacement(
    store: &Store,
    c: &Connection,
    record: &str,
    selected: &str,
    audience: &str,
    pending: ProspectivePrimary<'_>,
) -> Result<Established> {
    validate_with_expiry(
        store,
        c,
        record,
        selected,
        audience,
        Purpose::Media,
        SipExpiry::Physical,
        Some(pending),
    )
}

#[derive(Clone, Copy)]
enum SipExpiry {
    Control,
    Physical,
}

fn validate_with_expiry(
    store: &Store,
    c: &Connection,
    record: &str,
    selected: &str,
    audience: &str,
    purpose: Purpose,
    sip_expiry: SipExpiry,
    pending: Option<ProspectivePrimary<'_>>,
) -> Result<Established> {
    let audience: Vec<(String, String, u64)> =
        serde_json::from_str(audience).map_err(|_| Error::storage())?;
    let (candidate, primary, session, conversation, kind): (String,String,String,String,String) = c.query_row(
        "SELECT l.connection_id,l.primary_connection_id,v.session_id,s.conversation_id,l.candidate_kind FROM consultation_candidate_bindings l JOIN connections v ON v.id=l.primary_connection_id JOIN sessions s ON s.id=v.session_id WHERE l.operation_record_id=?1",
        [record],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)),
    ).map_err(|_|Error::storage())?;
    let mut resolved =
        replacement_lineage::resolve(c, record, selected, &primary, store.runtime_epoch())?;
    if let Some(pending) = &pending {
        let lineage = pending.lineage;
        let slots = resolved.selection["private"]
            .as_array_mut()
            .ok_or_else(Error::storage)?;
        let original = slots
            .iter_mut()
            .find(|slot| **slot == lineage.predecessor)
            .ok_or_else(Error::forbidden)?;
        if lineage.consultation_record_id != record
            || lineage.original_primary_connection_id != primary
            || lineage.original_selection_sha256 != hex::encode(Sha256::digest(selected.as_bytes()))
            || original["connection_id"] != resolved.primary
            || lineage.target["connection_id"] != pending.view.connection.connection_id
            || lineage.target["runtime_connection_id"] != pending.view.runtime_connection_id
            || lineage.target["participant_id"] != pending.view.connection.participant_id
            || lineage.target["membership_epoch"] != pending.view.connection.membership_epoch
            || lineage.target["generation"] != pending.view.connection.generation
            || lineage.target["endpoint_id"] != pending.view.connection.endpoint_id
            || lineage.target["device_id"] != pending.view.device_id
        {
            return Err(Error::forbidden());
        }
        *original = lineage.target.clone();
        resolved
            .primary
            .clone_from(&pending.view.connection.connection_id);
        resolved.private_expires_at = Some(lineage.private_expires_at.min(pending.expires_at));
    }
    let primary = resolved.primary;
    let private_expires_at = resolved.private_expires_at;
    if purpose.media() && private_expires_at.is_some_and(|expiry| crate::now() >= expiry) {
        return Err(Error::forbidden());
    }
    let selection: Selection =
        serde_json::from_value(resolved.selection).map_err(|_| Error::storage())?;
    if selection.private.len() != 2
        || selection
            .private
            .iter()
            .map(PhysicalIncarnation::connection_id)
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            != 2
        || audience.len() != 2
        || !selection
            .private
            .iter()
            .any(|v| v.connection_id() == primary)
        || !selection
            .private
            .iter()
            .any(|v| v.connection_id() == candidate)
        || [primary.as_str(), candidate.as_str()].contains(&selection.remote.connection_id())
    {
        return Err(Error::forbidden());
    }
    // Validate even the unused metadata shape; it never adds authority.
    let _ = (selection.outside, selection.outside_sip);
    let mut scopes = vec![AuthorityScope::conversation(
        &conversation,
        AuthorityMode::Read,
    )?];
    let mut expires_at = private_expires_at.unwrap_or(i64::MAX);
    let mut private_actors = vec![];
    for original in selection
        .private
        .iter()
        .chain(std::iter::once(&selection.remote))
        .filter_map(PhysicalIncarnation::native)
    {
        if crate::now() >= original.physical_expires_at {
            return Err(Error::forbidden());
        }
        if let Some(pending) = pending
            .as_ref()
            .filter(|_| original.connection_id == primary)
        {
            let actor = crate::identity::actor_from_connection(c, &original.credential_id)?;
            actor.require("stream.subscribe")?;
            let identity = &pending.view.session.actor.identity_id;
            if &actor.identity_id != identity
                || !audience.iter().any(|(i, p, e)| {
                    i == identity
                        && p == &original.participant_id
                        && *e == original.membership_epoch
                })
            {
                return Err(Error::forbidden());
            }
            scopes.extend_from_slice(pending.scopes);
            expires_at = expires_at
                .min(pending.expires_at)
                .min(original.physical_expires_at)
                .min(actor.expires_at);
            private_actors.push((identity.clone(), vec![actor]));
            continue;
        }
        let current:Option<(String,i64,i64,Vec<u8>)>=c.prepare_cached("SELECT v.identity_id,k.expires_at,key.expires_at,key.public_key FROM connections v
             JOIN connection_offers mapping ON mapping.connection_id=v.id
             JOIN native_connection_lifetimes life ON life.connection_id=v.id AND life.generation=v.generation AND life.runtime_epoch=v.observed_runtime_id AND life.retired=0
             JOIN native_admission_sources n ON n.operation_record_id=life.operation_record_id
             JOIN operations o ON o.record_id=n.operation_record_id AND o.state='completed'
             JOIN operation_effects e ON e.id=n.effect_id AND e.state='confirmed'
             JOIN credentials k ON k.id=n.credential_id AND k.identity_id=v.identity_id AND k.revoked=0 AND k.expires_at>?8
             JOIN peer_signing_keys key ON key.key_id=n.key_id AND key.identity_id=v.identity_id AND key.device_id=n.device_id AND key.revoked=0 AND key.not_before<=?8 AND key.expires_at>?8
             JOIN credential_signing_keys binding ON binding.credential_id=k.id AND binding.key_id=key.key_id
             JOIN endpoints ep ON ep.id=v.endpoint_id AND ep.device_id=n.device_id AND ep.identity_id=v.identity_id AND ep.verification_state='verified'
             JOIN devices d ON d.id=ep.device_id AND d.identity_id=v.identity_id AND d.revoked=0
             JOIN participants p ON p.participant_id=v.participant_id AND p.identity_id=v.identity_id AND p.membership_epoch=v.membership_epoch AND p.active=1
             JOIN identities i ON i.id=p.identity_id AND i.revoked=0
             JOIN session_participants sp ON sp.session_id=v.session_id AND sp.participant_id=v.participant_id AND sp.membership_epoch=v.membership_epoch AND sp.state='present'
             JOIN sessions s ON s.id=v.session_id AND s.state IN ('accepted','ready','active')
             JOIN conversations room ON room.id=s.conversation_id AND room.closed=0
             WHERE v.id=?1 AND v.generation=?2 AND v.participant_id=?3 AND v.membership_epoch=?4 AND mapping.runtime_connection_id=?5 AND v.observed_runtime_id=?6 AND v.session_id=?7 AND v.state IN ('ready','active')
             AND n.credential_id=?9 AND n.key_id=?10 AND ep.id=?11 AND ep.device_id=?12 AND d.kind=?13 AND d.platform=?14 AND key.algorithm=?15
             AND (?16=0 OR (EXISTS(SELECT 1 FROM json_each(ep.capabilities_json) WHERE value='audio')
             AND EXISTS(SELECT 1 FROM json_each(s.media) WHERE value='audio')))").map_err(|_|Error::storage())?.query_row(
            params![original.connection_id,original.generation,original.participant_id,original.membership_epoch,original.runtime_connection_id,store.runtime_epoch(),session,crate::now(),original.credential_id,original.key_id,original.endpoint_id,original.device_id,original.device_kind,original.device_platform,original.key_algorithm,purpose.media()],
            |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)),
        ).optional().map_err(|_|Error::storage())?;
        let (identity, credential_expiry, key_expiry, public_key) =
            current.ok_or_else(Error::forbidden)?;
        if hex::encode(Sha256::digest(&public_key)) != original.public_key_sha256 {
            return Err(Error::forbidden());
        }
        let actor = crate::identity::actor_from_connection(c, &original.credential_id)?;
        if purpose.media() {
            actor.require("connection.offer")?;
        }
        if original.connection_id != selection.remote.connection_id()
            && !audience.iter().any(|(i, p, e)| {
                i == &identity && p == &original.participant_id && *e == original.membership_epoch
            })
        {
            return Err(Error::forbidden());
        }
        if original.connection_id != selection.remote.connection_id() {
            if purpose.media() {
                actor.require("stream.subscribe")?;
            }
            private_actors.push((identity.clone(), vec![actor]));
        }
        scopes.push(AuthorityScope::identity(&identity, AuthorityMode::Read)?);
        expires_at = expires_at
            .min(credential_expiry)
            .min(key_expiry)
            .min(original.physical_expires_at);
    }
    for original in selection
        .private
        .iter()
        .chain(std::iter::once(&selection.remote))
        .filter_map(PhysicalIncarnation::sip)
    {
        let binding = serde_json::to_value(original).map_err(|_| Error::storage())?;
        let private = original.connection_id() != selection.remote.connection_id();
        let (required, expiry) = if private {
            match (kind.as_str(), original) {
                (
                    "sip",
                    crate::peer_authority::SipSnapshot::PrivateInitialSip {
                        consultation_record_id,
                        ..
                    },
                ) if original.connection_id() == candidate && consultation_record_id == record => {
                    ()
                }
                (
                    "native",
                    crate::peer_authority::SipSnapshot::InitialSip { .. }
                    | crate::peer_authority::SipSnapshot::EstablishedSip { .. },
                ) if original.connection_id() == primary => (),
                _ => return Err(Error::forbidden()),
            }
            let (needed, actors, expiry) = store.sip_private_snapshot_facts_for(
                c,
                &binding,
                &conversation,
                &session,
                purpose,
            )?;
            let identity = binding["identity_id"].as_str().ok_or_else(Error::storage)?;
            let participant = binding["participant_id"]
                .as_str()
                .ok_or_else(Error::storage)?;
            let epoch = binding["membership_epoch"]
                .as_u64()
                .ok_or_else(Error::storage)?;
            if !audience
                .iter()
                .any(|(i, p, e)| i == identity && p == participant && *e == epoch)
            {
                return Err(Error::forbidden());
            }
            private_actors.push((identity.to_owned(), actors));
            (needed, expiry)
        } else {
            if matches!(
                original,
                crate::peer_authority::SipSnapshot::PrivateInitialSip { .. }
            ) {
                return Err(Error::forbidden());
            }
            store.sip_audience_snapshot_facts_for(c, &binding, &conversation, &session, purpose)?
        };
        scopes.extend(required);
        // Current SIP validation above compares the complete original
        // incarnation with the observed physical one, including this expiry.
        // The scoped read cutoff only bounds control-time custody.
        let expiry = match sip_expiry {
            SipExpiry::Control => expiry,
            SipExpiry::Physical => binding["physical_expires_at"]
                .as_i64()
                .ok_or_else(Error::storage)?,
        };
        expires_at = expires_at.min(expiry);
    }
    for (_, actors) in &private_actors {
        if private_actors.iter().any(|(identity, _)| {
            actors
                .iter()
                .any(|actor| !actor.permits_recipient(identity))
        }) {
            return Err(Error::forbidden());
        }
    }
    Ok(Established {
        primary,
        remote: selection.remote.connection_id().to_owned(),
        candidate,
        session,
        scopes: AuthorityScope::merged(&scopes)?,
        expires_at,
    })
}

pub(crate) fn current(store: &Store, c: &Connection, record: &str) -> Result<Option<Established>> {
    current_for(store, c, record, Purpose::Media)
}
pub(crate) fn current_for(
    store: &Store,
    c: &Connection,
    record: &str,
    purpose: Purpose,
) -> Result<Option<Established>> {
    current_with_expiry(store, c, record, purpose, SipExpiry::Control)
}

pub(crate) fn current_installed(
    store: &Store,
    c: &Connection,
    record: &str,
) -> Result<Option<Established>> {
    current_with_expiry(store, c, record, Purpose::Media, SipExpiry::Physical)
}

fn current_with_expiry(
    store: &Store,
    c: &Connection,
    record: &str,
    purpose: Purpose,
    sip_expiry: SipExpiry,
) -> Result<Option<Established>> {
    let row:Option<(String,String,String,Option<i64>)>=c.query_row(
        "SELECT runtime_epoch,selection_json,audience_json,restored_at FROM native_private_lifetimes WHERE operation_record_id=?1",
        [record],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)),
    ).optional().map_err(|_|Error::storage())?;
    let Some((runtime, selection, audience, restored)) = row else {
        return Ok(None);
    };
    if runtime != store.runtime_epoch() || restored.is_some() {
        return Err(Error::forbidden());
    }
    let mut current = validate_with_expiry(
        store, c, record, &selection, &audience, purpose, sip_expiry, None,
    )?;
    require_provider(store, c, record, &selection, &audience, &mut current)?;
    Ok(Some(current))
}

/// Captured pending IO needs the same live provider as a sealed lifetime.
/// Preparation still validates physical facts without requiring provider IO.
pub(crate) fn require_provider(
    store: &Store,
    c: &Connection,
    record: &str,
    selection: &str,
    audience: &str,
    current: &mut Established,
) -> Result<()> {
    let ai:bool=c.query_row("SELECT p.kind='ai' OR i.kind='ai' FROM connections v JOIN participants p ON p.participant_id=v.participant_id JOIN identities i ON i.id=v.identity_id WHERE v.id=?1",[&current.candidate],|r|r.get(0)).map_err(|_|Error::storage())?;
    if ai {
        let expiry = crate::private_provider::ready_until(c, store, record, selection, audience)?
            .ok_or_else(Error::forbidden)?;
        current.expires_at = current.expires_at.min(expiry);
    }
    Ok(())
}
