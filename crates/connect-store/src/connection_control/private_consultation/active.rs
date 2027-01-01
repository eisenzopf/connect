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
    predecessor_handoff_record: Option<String>,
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
    /// Whether the held customer's access was part of this check.
    pub remote_checked: bool,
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
        true,
    )
}

/// The two private members alone. After the recorded switch the customer's
/// departure or loss of access ends only the customer's own connection.
pub(crate) fn validate_pair(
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
        SipExpiry::Control,
        None,
        false,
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
        true,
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
        true,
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
    with_remote: bool,
) -> Result<Established> {
    let audience: Vec<(String, String, u64)> =
        serde_json::from_str(audience).map_err(|_| Error::storage())?;
    let (session, link) =
        crate::transitions::private_execution::links::binding(c, record, store.runtime_epoch())?;
    crate::transitions::private_execution::links::media::require_unconsumed(
        c,
        &session,
        store.runtime_epoch(),
        record,
    )?;
    let kind = if link.sip_policy.is_some() {
        "sip"
    } else {
        "native"
    };
    let candidate = link.connection;
    let primary = link.primary;
    let live = crate::runtime_membership::adapters::live(c, &session)?;
    let conversation = live.session.conversation_id.clone();
    if !matches!(live.session.state.as_str(), "accepted" | "ready" | "active")
        || purpose.media() && !live.session.media.iter().any(|m| m == "audio")
    {
        return Err(Error::forbidden());
    }
    let resolved =
        replacement_lineage::resolve(c, record, selected, &primary, store.runtime_epoch())?;
    let resolved = if let Some(pending) = &pending {
        pending.lineage.prospective(
            resolved,
            record,
            selected,
            &primary,
            pending.view,
            pending.expires_at,
        )?
    } else {
        resolved
    };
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
    let _ = (
        selection.outside,
        selection.outside_sip,
        selection.predecessor_handoff_record,
    );
    let mut scopes = vec![AuthorityScope::conversation(
        &conversation,
        AuthorityMode::Read,
    )?];
    let mut expires_at = private_expires_at.unwrap_or(i64::MAX);
    let mut private_actors = vec![];
    for original in selection
        .private
        .iter()
        .chain(with_remote.then_some(&selection.remote))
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
        if crate::session_media::fenced(c, &conversation)? {
            return Err(Error::forbidden());
        }
        let ep = crate::operations::application::installed(c)
            .ok_or_else(Error::forbidden)?
            .resources
            .endpoint(&original.endpoint_id)?
            .ok_or_else(Error::forbidden)?;
        let (identity, key_expiry, public_key, credential) = {
            let device = &ep.device;
            if !ep.verified()
                || device.spec.id != original.device_id
                || device.spec.kind != original.device_kind
                || device.spec.platform != original.device_platform
                || (purpose.media() && !ep.capabilities.iter().any(|cap| cap == "audio"))
            {
                return Err(Error::forbidden());
            }
            let held =
                crate::peer_authority::held_connection(c, &session, &original.connection_id)?;
            let (identity, credential): (String, String) = if let Some(live) = held {
                // The owner keeps the endpoint, membership and rotation checks.
                // Compare the captured incarnation with what it holds now.
                if !live.is_incarnation(
                    &conversation,
                    &original.runtime_connection_id,
                    (&original.participant_id, original.membership_epoch),
                    original.generation,
                    (&original.endpoint_id, &original.device_id, &original.key_id),
                    &original.credential_id,
                ) {
                    return Err(Error::forbidden());
                }
                (live.identity()?.to_owned(), live.credential()?.to_owned())
            } else {
                let leg = crate::transitions::native_command::consultation_leg(
                    c,
                    store.runtime_epoch(),
                    &session,
                    &conversation,
                    &original.connection_id,
                    &original.runtime_connection_id,
                    (&original.participant_id, original.membership_epoch),
                    original.generation,
                    &original.endpoint_id,
                    &original.device_id,
                    &original.key_id,
                    &original.credential_id,
                )?;
                (leg.identity, leg.credential)
            };
            let key = crate::peer_credentials::peer_signing_key(
                c,
                &credential,
                &device.tenant,
                &original.key_id,
                &original.key_algorithm,
            )?;
            if identity != device.identity
                || key.identity_id != identity
                || key.device_id != device.spec.id
            {
                return Err(Error::forbidden());
            }
            (identity, key.expires_at, key.public_key, credential)
        };
        let appearance = crate::runtime_membership::adapters::require(
            c,
            &session,
            &original.participant_id,
            original.membership_epoch,
        )?;
        if appearance.identity != identity
            || hex::encode(Sha256::digest(&public_key)) != original.public_key_sha256
        {
            return Err(Error::forbidden());
        }
        let actor = crate::identity::actor_from_connection(c, &credential)?;
        if actor.identity_id != identity {
            return Err(Error::forbidden());
        }
        expires_at = expires_at.min(actor.expires_at);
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
        expires_at = expires_at.min(key_expiry).min(original.physical_expires_at);
    }
    for original in selection
        .private
        .iter()
        .chain(with_remote.then_some(&selection.remote))
        .filter_map(PhysicalIncarnation::sip)
    {
        let binding = serde_json::to_value(original).map_err(|_| Error::storage())?;
        let private = original.connection_id() != selection.remote.connection_id();
        let (required, expiry) = if private {
            match (kind, original) {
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
                    | crate::peer_authority::SipSnapshot::EstablishedSip { .. }
                    | crate::peer_authority::SipSnapshot::InstalledSip { .. },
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
        remote_checked: with_remote,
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
    let Some(lifetime) =
        crate::transitions::private_execution::links::applied_lifetime(c, record, true)?
    else {
        return Ok(None);
    };
    if lifetime.runtime != store.runtime_epoch() || lifetime.restored {
        return Err(Error::forbidden());
    }
    let (selection, audience) = (lifetime.selection, lifetime.audience);
    let mut current = validate_with_expiry(
        store, c, record, &selection, &audience, purpose, sip_expiry, None, true,
    )?;
    require_provider(store, c, record, &selection, &audience, &mut current)?;
    Ok(Some(current))
}

/// The pair's own audio, from the recorded switch until it is undone. It needs
/// neither a first sound nor the customer. Moving a device, returning after
/// such a move and a private telephone's phase still need `current`.
pub(crate) fn current_switched(
    store: &Store,
    c: &Connection,
    record: &str,
) -> Result<Option<Established>> {
    let Some(pair) = crate::transitions::private_execution::links::switched_lifetime(c, record)?
    else {
        return Ok(None);
    };
    if pair.runtime != store.runtime_epoch() || pair.restored {
        return Err(Error::forbidden());
    }
    let mut current = validate_with_expiry(
        store,
        c,
        record,
        &pair.selection,
        &pair.audience,
        Purpose::Media,
        SipExpiry::Physical,
        None,
        false,
    )?;
    require_provider(
        store,
        c,
        record,
        &pair.selection,
        &pair.audience,
        &mut current,
    )?;
    Ok(Some(current))
}

pub(crate) fn candidate_kind(
    c: &Connection,
    store: &Store,
    record: &str,
    connection: &str,
) -> Result<(bool, bool)> {
    use connect_protocol::provisioning::IdentityKind;
    let (session, link) =
        crate::transitions::private_execution::links::binding(c, record, store.runtime_epoch())?;
    if link.connection != connection {
        return Err(Error::forbidden());
    }
    let (identity, kind) = crate::runtime_membership::adapters::participant_kind(
        c,
        &session,
        &link.participant,
        link.epoch,
    )?;
    let person = crate::identity::directory::lookup(c, &identity)?;
    if person.revoked {
        return Err(Error::forbidden());
    }
    Ok((
        kind == IdentityKind::Human && person.kind == "human",
        kind == IdentityKind::Ai || person.kind == "ai",
    ))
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
    let (_, ai) = candidate_kind(c, store, record, &current.candidate)?;
    if ai {
        let expiry = crate::private_provider::ready_until(c, store, record, selection, audience)?
            .ok_or_else(Error::forbidden)?;
        current.expires_at = current.expires_at.min(expiry);
    }
    Ok(())
}
