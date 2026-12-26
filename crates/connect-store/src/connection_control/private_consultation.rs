//! A trusted coordinator reserves the private physical context before allocation.
use super::*;
use crate::transitions::private_execution::links::{media as private_media, Candidate};
use crate::{AuthorityMode, AuthorityScope, NativeConsultationOrigin};
use connect_protocol::transitions::TransitionIntent;
pub(crate) mod active;
pub(crate) mod replacement_lineage;
pub(crate) mod session;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Purpose {
    Media,
    CurrentMedia,
    InstalledMedia,
    Signal,
    Presence,
}
impl Purpose {
    pub(crate) fn media(self) -> bool {
        matches!(
            self,
            Self::Media | Self::CurrentMedia | Self::InstalledMedia
        )
    }
}

pub(crate) struct Context {
    pub record: String,
    pub audience: Vec<(String, String, u64)>, // Identity, Participant, original epoch
    pub scopes: Vec<AuthorityScope>,
    pub expires_at: i64,
}

fn marker(intent: &OfferIntent) -> Result<Option<&str>> {
    let Some(value) = intent.offer.get("private_consultation") else {
        return Ok(None);
    };
    let fields = value.as_object().ok_or_else(Error::forbidden)?;
    if fields.len() != 2 || value["profile"] != "connect-private-audio-v1" {
        return Err(Error::new(
            "unsupported-media-profile",
            "Unknown private native profile",
        ));
    }
    let record = value["operation_record_id"]
        .as_str()
        .ok_or_else(Error::forbidden)?;
    connect_protocol::transitions::id(record)?;
    Ok(Some(record))
}

fn audio_only(intent: &OfferIntent) -> Result<()> {
    let streams = intent.offer["streams_offered"]
        .as_array()
        .ok_or_else(Error::forbidden)?;
    if streams.len() != 1 || streams[0]["kind"] != "audio" || streams[0]["direction"] != "sendrecv"
    {
        return Err(Error::new(
            "unsupported-media-profile",
            "Private native preparation requires one duplex audio stream",
        ));
    }
    Ok(())
}

impl Store {
    /// Metadata match for the original reserved SIP child. An unrelated root,
    /// public sibling or established call cannot replace the private candidate.
    pub fn sip_consultation_candidate_matches(
        &self,
        parent: &NativeConsultationOrigin,
        candidate: &crate::SipAudienceOrigin,
    ) -> Result<bool> {
        let c = self.try_connection()?;
        parent.require(self, &c)?;
        let crate::SipAudienceOrigin::Initial(phone) = candidate else {
            return Ok(false);
        };
        if !phone.source().is_private_candidate()
            || phone.source().parent.record_id() != parent.record_id()
        {
            return Ok(false);
        }
        let registered = match private_media::candidate_matches(&c, parent, phone.connection_id(), true)? {
            Some(exact) => exact,
            None => c.query_row("SELECT EXISTS(SELECT 1 FROM consultation_candidate_bindings WHERE operation_record_id=?1 AND candidate_kind='sip' AND connection_id=?2 AND primary_connection_id=?3 AND credential_id=?4 AND original_digest=?5 AND runtime_epoch=?6)", params![parent.record_id(),phone.connection_id(),parent.request().connection_id,parent.credential,parent.digest,self.runtime_epoch()], |r|r.get(0)).map_err(|_|Error::storage())?,
        };
        if !registered {
            return Ok(false);
        }
        self.initial_telephone_audience_facts(&c, phone)?;
        Ok(true)
    }
    /// This performs no allocation and grants no work. The full invitation must
    /// later arrive from its own currently authorized signed physical peer.
    pub fn register_native_consultation_leg(
        &self,
        origin: &NativeConsultationOrigin,
        mut intent: OfferIntent,
        endpoint: &str,
    ) -> Result<()> {
        intent.normalize()?;
        audio_only(&intent)?;
        if marker(&intent)? != Some(origin.record_id()) {
            return Err(Error::forbidden());
        }
        let primary = origin.request().connection_id.as_ref().ok_or_else(|| {
            Error::new(
                "unsupported-media-profile",
                "Private preparation requires an explicit primary Connection",
            )
        })?;
        if intent.conversation_id != origin.request().conversation_id
            || intent.session_id != origin.request().session_id
        {
            return Err(Error::forbidden());
        }
        if self.require_runtime_owner()?.session_writer.get().is_some() {
            return session::register(self, origin, &intent, endpoint, primary);
        }
        let _held = self.stable_authority(
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                let (actor, mut scopes) = origin.require(self, &c)?;
                scopes.push(AuthorityScope::conversation(
                    &intent.conversation_id,
                    AuthorityMode::Write,
                )?);
                scopes.push(AuthorityScope::identity(
                    &actor.identity_id,
                    AuthorityMode::Write,
                )?);
                AuthorityScope::merged(&scopes)
            },
        )?;
        // Reuse the original derived CID/actor writer for this SQL unit;
        // registration still grants no allocation or physical IO authority.
        let mut c = self.connection_with_authority(&_held)?;
        let tx = c
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        origin.require(self, &tx)?;
        let TransitionIntent::Consult {
            private_participants,
            ..
        } = &origin.request().intent
        else {
            return Err(Error::forbidden());
        };
        if private_participants.len() != 2 {
            return Err(Error::new(
                "unsupported-media-profile",
                "Native private preparation currently requires two private Participants",
            ));
        }
        let (owner, endpoint_revision, device): (String, u64, String) = if let Some(e) =
            crate::operations::application::installed(&tx)
                .map(|o| o.resources.endpoint(endpoint))
                .transpose()?
                .flatten()
        {
            if !e.verified() || !matches!(e.transport.as_str(), "quic" | "webtransport") {
                return Err(Error::forbidden());
            }
            (e.device.identity, e.revision, e.device.spec.id)
        } else {
            tx.query_row("SELECT e.identity_id,e.revision,e.device_id FROM endpoints e JOIN devices d ON d.id=e.device_id AND d.identity_id=e.identity_id AND d.revoked=0 WHERE e.id=?1 AND e.transport IN ('quic','webtransport') AND e.verification_state='verified'",[endpoint],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(|_|Error::storage())?.ok_or_else(Error::forbidden)?
        };
        let target = crate::audience::member(&tx, &owner, &intent.conversation_id, true)?;
        let primary_pid =
            crate::peer_authority::connection_participant(&tx, &intent.session_id, primary)?;
        if target.participant_id == primary_pid
            || !private_participants.contains(&target.participant_id)
            || intent
                .by_participant
                .as_ref()
                .is_some_and(|p| p != &target.participant_id)
        {
            return Err(Error::forbidden());
        }
        let mut audience = Vec::new();
        for pid in private_participants {
            let row: (String,String,u64) = tx.query_row("SELECT identity_id,participant_id,membership_epoch FROM handoff_members WHERE operation_record_id=?1 AND participant_id=?2",params![origin.record_id(),pid],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).map_err(|_|Error::storage())?;
            audience.push(row);
        }
        audience.sort();
        let offer = crate::provisioning::canonical_json(
            &serde_json::to_value(&intent).map_err(|_| Error::storage())?,
        )?;
        let audience = serde_json::to_string(&audience).map_err(|_| Error::storage())?;
        let old: Option<(String,String,String,String,String,String,String,String)> = crate::authority_facts::row(&tx, "SELECT operation_record_id,credential_id,original_digest,runtime_epoch,endpoint_id,offer_json,audience_json,primary_connection_id FROM issued_native_consultation_legs WHERE connection_id=?1", rusqlite::params![&intent.connection_id], |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?)))?;
        let expected = (
            origin.record.clone(),
            origin.credential.clone(),
            origin.digest.clone(),
            origin.runtime.clone(),
            endpoint.to_owned(),
            offer,
            audience,
            primary.clone(),
        );
        if let Some(old) = old {
            context(&tx, &intent, Some(endpoint))?;
            if old != expected {
                return Err(conflict());
            }
        } else {
            let unclaimed:bool=tx.query_row("SELECT state='accepted' AND lease_owner IS NULL AND NOT EXISTS(SELECT 1 FROM issued_consultation_effects WHERE operation_record_id=?1) FROM private_execution_operations WHERE record_id=?1",[origin.record_id()],|r|r.get(0)).map_err(|_|Error::storage())?;
            if !unclaimed {
                return Err(conflict());
            }
            if let Some(floor) = replacement_lineage::floor(&tx, primary)? {
                let previous = self.consultation_predecessor(
                    &tx,
                    &intent.session_id,
                    Some(primary),
                    origin.request().intent.retained(),
                )?;
                if !previous
                    .is_some_and(|p| p.parent.as_ref() == Some(&floor.record) && floor.candidate)
                {
                    return Err(conflict());
                }
            }
            let exists: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM current_native_connections WHERE id=?1) OR EXISTS(SELECT 1 FROM consultation_candidate_bindings WHERE operation_record_id=?2)",
                    params![intent.connection_id,origin.record_id()],
                    |r| r.get(0),
                )
                .map_err(|_| Error::storage())?;
            if exists
                || crate::peer_authority::held_connection(
                    &tx,
                    &intent.session_id,
                    &intent.connection_id,
                )?
                .is_some()
            {
                return Err(conflict());
            }
            if crate::runtime_membership::topology::attempts::control::admission(
                &tx,
                origin.record_id(),
            )?
            .is_some()
            {
                use crate::transitions::private_execution::links::{self, Candidate, Link};
                let leg = Candidate {
                    connection: intent.connection_id.clone(),
                    tenant: None,
                    credential: expected.1,
                    primary: expected.7,
                    endpoint: expected.4,
                    revision: endpoint_revision,
                    device,
                    participant: target.participant_id,
                    epoch: target.membership_epoch,
                    audience: expected.6,
                    offer: Some(expected.5),
                    sip_policy: None,
                };
                let pending = links::stage(self, &tx, origin.record_id(), Link::Candidate(leg))?;
                return links::commit(tx, Some(pending));
            }
            tx.execute(
                "INSERT INTO native_consultation_legs VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
                params![
                    intent.connection_id,
                    expected.0,
                    expected.1,
                    expected.2,
                    expected.3,
                    expected.4,
                    expected.5,
                    expected.6,
                    expected.7,
                    endpoint_revision,
                    device
                ],
            )
            .map_err(|_| Error::storage())?;
        }
        tx.commit().map_err(|_| Error::storage())
    }
}

fn invitation_context(
    c: &Connection,
    record: &str,
    leg: &Candidate,
    presented: Option<(&OfferIntent, Option<&str>)>,
) -> Result<Context> {
    let saved: OfferIntent =
        serde_json::from_str(leg.offer.as_deref().ok_or_else(Error::forbidden)?)
            .map_err(|_| Error::storage())?;
    let audience: Vec<(String, String, u64)> =
        serde_json::from_str(&leg.audience).map_err(|_| Error::storage())?;
    let (identity, _, _) = audience
        .iter()
        .find(|(_, pid, epoch)| pid == &leg.participant && *epoch == leg.epoch)
        .ok_or_else(Error::forbidden)?;
    if saved.connection_id != leg.connection
        || marker(&saved)? != Some(record)
        || presented.is_some_and(|(intent, endpoint)| {
            &saved != intent || endpoint.is_some_and(|v| v != leg.endpoint)
        })
        || crate::transitions::authority::verified_endpoint(c, &leg.endpoint, identity)?
            != (leg.revision, leg.device.clone())
    {
        return Err(Error::forbidden());
    }
    Ok(Context {
        record: record.into(),
        audience,
        scopes: Vec::new(),
        expires_at: i64::MAX,
    })
}

pub(crate) fn context(
    c: &Connection,
    intent: &OfferIntent,
    endpoint: Option<&str>,
) -> Result<Option<Context>> {
    if crate::transitions::private_execution::floor::mounted(c, &intent.connection_id)? {
        if let Some((record, leg)) = private_media::invitation(c, &intent.connection_id)? {
            return invitation_context(c, &record, &leg, Some((intent, endpoint))).map(Some);
        }
        if marker(intent)?.is_some() {
            return Err(Error::new(
                "not-ready",
                "Private native invitation is not registered",
            ));
        }
        return Ok(None);
    }
    let stored: Option<(String,String,String,String,String,String,String,String)> = crate::authority_facts::row(c, "SELECT operation_record_id,credential_id,original_digest,runtime_epoch,endpoint_id,offer_json,audience_json,primary_connection_id FROM issued_native_consultation_legs WHERE connection_id=?1", rusqlite::params![&intent.connection_id], |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?)))?;
    let Some((record, credential, digest, runtime, saved_endpoint, offer, audience, _primary)) =
        stored
    else {
        if marker(intent)?.is_some() {
            return Err(Error::new(
                "not-ready",
                "Private native invitation is not registered",
            ));
        }
        return Ok(None);
    };
    if marker(intent)? != Some(record.as_str())
        || endpoint.is_some_and(|e| e != saved_endpoint)
        || serde_json::from_str::<OfferIntent>(&offer).map_err(|_| Error::storage())? != *intent
    {
        return Err(Error::forbidden());
    }
    let exact: bool = if let Some(e) = crate::operations::application::installed(c)
        .map(|o| o.resources.endpoint(&saved_endpoint))
        .transpose()?
        .flatten()
    {
        e.verified() && c.query_row("SELECT EXISTS(SELECT 1 FROM issued_native_consultation_legs WHERE connection_id=?1 AND endpoint_revision=?2 AND device_id=?3)",params![intent.connection_id,e.revision,e.device.spec.id],|r|r.get(0)).map_err(|_|Error::storage())?
    } else {
        c.query_row("SELECT EXISTS(SELECT 1 FROM issued_native_consultation_legs n JOIN endpoints e ON e.id=n.endpoint_id AND e.revision=n.endpoint_revision AND e.device_id=n.device_id AND e.verification_state='verified' JOIN devices d ON d.id=n.device_id AND d.identity_id=e.identity_id AND d.revoked=0 WHERE n.connection_id=?1)",[&intent.connection_id],|r|r.get(0)).map_err(|_|Error::storage())?
    };
    if !exact {
        return Err(Error::forbidden());
    }
    // Constructing the current origin needs the caller's Store/runtime below.
    let _ = (credential, digest, runtime);
    Ok(Some(Context {
        record,
        audience: serde_json::from_str(&audience).map_err(|_| Error::storage())?,
        scopes: Vec::new(),
        expires_at: i64::MAX,
    }))
}

pub(crate) fn current(
    store: &Store,
    c: &Connection,
    intent: &OfferIntent,
    endpoint: Option<&str>,
) -> Result<Option<Context>> {
    current_for(store, c, intent, endpoint, Purpose::Media)
}
pub(crate) fn current_for(
    store: &Store,
    c: &Connection,
    intent: &OfferIntent,
    endpoint: Option<&str>,
    purpose: Purpose,
) -> Result<Option<Context>> {
    let Some(original) = context(c, intent, endpoint)? else {
        return Ok(None);
    };
    let current = registered_current(store, c, &original.record, purpose)?;
    if current.audience != original.audience {
        return Err(Error::forbidden());
    }
    Ok(Some(current))
}
/// A public native primary can carry a private floor without claiming its
/// partner's native invitation. Resolve its own registered root and full scopes.
/// A primary in an existing native/native consultation keeps its ordinary
/// physical metadata view; its private candidate supplies the pair context.
pub(crate) fn for_connection(
    store: &Store,
    c: &Connection,
    connection: &str,
    purpose: Purpose,
) -> Result<Option<Context>> {
    // Media keeps refusing a talk that a handoff ended: only that handoff's own
    // audience may carry it. Signals and presence follow the call as it is now.
    let floor = match purpose {
        Purpose::Signal | Purpose::Presence => replacement_lineage::open_floor(c, connection)?,
        Purpose::Media | Purpose::CurrentMedia | Purpose::InstalledMedia => {
            replacement_lineage::floor(c, connection)?
        }
    };
    let record = if let Some(floor) = floor {
        let sip = if crate::transitions::private_execution::floor::mounted(c, connection)? {
            crate::transitions::private_execution::links::binding(
                c,
                &floor.record,
                store.runtime_epoch(),
            )?
            .1
            .sip_policy
            .is_some()
        } else {
            c.query_row("SELECT candidate_kind='sip' FROM consultation_candidate_bindings WHERE operation_record_id=?1", [&floor.record], |r| r.get(0)).map_err(|_|Error::storage())?
        };
        (sip || floor.candidate).then_some(floor.record)
    } else {
        None
    };
    record
        .map(|record| registered_current(store, c, &record, purpose))
        .transpose()
}
pub(crate) fn registered_current(
    store: &Store,
    c: &Connection,
    record: &str,
    purpose: Purpose,
) -> Result<Context> {
    let registration = private_media::registration(c, record, store.runtime_epoch())?;
    let (candidate, kind, credential, digest, runtime, audience) =
        if let Some(binding) = &registration {
            let leg = &binding.candidate;
            let (kind, audience) = if leg.sip_policy.is_some() {
                (
                    "sip",
                    serde_json::from_str(&leg.audience).map_err(|_| Error::storage())?,
                )
            } else {
                ("native", invitation_context(c, record, leg, None)?.audience)
            };
            (
                leg.connection.clone(),
                kind.to_owned(),
                leg.credential.clone(),
                binding.digest.clone(),
                store.runtime_epoch().to_owned(),
                audience,
            )
        } else {
            historical_registration(c, record)?
        };
    let established = match purpose {
        Purpose::InstalledMedia => active::current_installed(store, c, record)?,
        Purpose::Media | Purpose::CurrentMedia => active::current(store, c, record)?,
        Purpose::Signal | Purpose::Presence => active::current_for(store, c, record, purpose)?,
    };
    if let Some(active) = established {
        return Ok(Context {
            record: record.into(),
            audience,
            scopes: active.scopes,
            expires_at: active.expires_at,
        });
    }
    let (origin, actor, mut scopes) = NativeConsultationOrigin::from_private_leg(
        store,
        c,
        record.into(),
        credential,
        digest,
        runtime,
    )?;
    let mut expires_at = actor.expires_at.min(origin.request().expires_at);
    // A private signal needs actual captured application, not preparation or a
    // future route. Before sealing it still needs current original execution.
    let selected = if let Some(binding) = registration {
        binding.selected()
    } else {
        c.query_row("SELECT n.selection_json FROM issued_native_consultations n JOIN issued_consultation_effects e ON e.id=n.effect_id AND e.state='confirmed' WHERE n.operation_record_id=?1 AND n.runtime_epoch=?2 AND n.started=1 AND n.applied_json IS NOT NULL",params![record,store.runtime_epoch()],|r|r.get(0)).optional().map_err(|_|Error::storage())?
    };
    if matches!(purpose, Purpose::Signal | Purpose::CurrentMedia) && selected.is_none() {
        return Err(Error::forbidden());
    }
    // Unsealed native media preparation keeps its per-reader subscription
    // result. Sealing still validates full media rights; signals, presence and
    // SIP candidate contexts validate the captured physical pair here.
    if let Some(selected) =
        selected.filter(|_| kind == "sip" || !purpose.media() || purpose == Purpose::CurrentMedia)
    {
        let audience_json = serde_json::to_string(&audience).map_err(|_| Error::storage())?;
        let mut physical = if purpose == Purpose::InstalledMedia {
            active::validate_installed(store, c, record, &selected, &audience_json)?
        } else {
            active::validate_for(store, c, record, &selected, &audience_json, purpose)?
        };
        if matches!(
            purpose,
            Purpose::Signal | Purpose::CurrentMedia | Purpose::InstalledMedia
        ) {
            active::require_provider(store, c, record, &selected, &audience_json, &mut physical)?;
        }
        scopes.extend(physical.scopes);
        expires_at = expires_at.min(physical.expires_at);
    } else if kind == "sip" {
        crate::authority_facts::used_process_state();
        let original = store
            .private_initial_telephone_origins
            .lock()
            .map_err(|_| Error::storage())?
            .get(&candidate)
            .cloned()
            .ok_or_else(Error::forbidden)?;
        if original.source().parent.record_id() != record {
            return Err(Error::forbidden());
        }
        let (physical, binding, expiry) =
            store.initial_telephone_audience_facts_for(c, &original, purpose)?;
        let expiry = if purpose == Purpose::InstalledMedia {
            binding["physical_expires_at"]
                .as_i64()
                .ok_or_else(Error::forbidden)?
        } else {
            expiry
        };
        scopes.extend(physical);
        expires_at = expires_at.min(expiry);
    }
    Ok(Context {
        record: record.into(),
        audience,
        scopes: AuthorityScope::merged(&scopes)?,
        expires_at,
    })
}

type HistoricalRegistration = (
    String,
    String,
    String,
    String,
    String,
    Vec<(String, String, u64)>,
);
fn historical_registration(c: &Connection, record: &str) -> Result<HistoricalRegistration> {
    let handed_off:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM issued_native_handoffs n JOIN handoff_operations o ON o.record_id=n.operation_record_id JOIN handoff_effects e ON e.id=n.effect_id AND e.operation_record_id=n.operation_record_id AND e.state='confirmed' WHERE n.applied_json IS NOT NULL AND json_extract(o.intent_json,'$.payload_extensions.consultation_record_id')=?1)",[record],|r|r.get(0)).map_err(|_|Error::storage())?;
    let restored:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM issued_native_returns r JOIN issued_consultation_effects e ON e.id=r.effect_id AND e.state='confirmed' WHERE r.consultation_record_id=?1 AND r.applied_json IS NOT NULL)",[record],|r|r.get(0)).map_err(|_|Error::storage())?;
    let unavailable:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM issued_private_provider_contexts p WHERE p.operation_record_id=?1 AND (p.closed_at IS NOT NULL OR ((p.uncertain=1 OR p.export_uncertain=1) AND p.delivered_at IS NULL)))",[record],|r|r.get(0)).map_err(|_|Error::storage())?;
    if handed_off || restored || unavailable {
        return Err(Error::forbidden());
    }
    let (candidate,kind,credential,digest,runtime,audience):(String,String,String,String,String,String)=c.query_row("SELECT connection_id,candidate_kind,credential_id,original_digest,runtime_epoch,audience_json FROM consultation_candidate_bindings WHERE operation_record_id=?1",[record],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).optional().map_err(|_|Error::storage())?.ok_or_else(Error::forbidden)?;
    let audience: Vec<(String, String, u64)> =
        serde_json::from_str(&audience).map_err(|_| Error::storage())?;
    if kind == "native" {
        // Generic context lookup must retain the original native invitation's
        // Endpoint/Device binding, including before a physical floor exists.
        let (offer, endpoint): (String, String) = c.query_row(
            "SELECT offer_json,endpoint_id FROM issued_native_consultation_legs WHERE connection_id=?1 AND operation_record_id=?2",
            params![candidate,record], |r|Ok((r.get(0)?,r.get(1)?)),
        ).optional().map_err(|_|Error::storage())?.ok_or_else(Error::forbidden)?;
        let offer: OfferIntent = serde_json::from_str(&offer).map_err(|_| Error::storage())?;
        let original = context(c, &offer, Some(&endpoint))?.ok_or_else(Error::forbidden)?;
        if original.record != record || original.audience != audience {
            return Err(Error::forbidden());
        }
    }
    Ok((candidate, kind, credential, digest, runtime, audience))
}

/// Historical private metadata never becomes visible through a later epoch or
/// a later handoff. Use this for events and for a connection that ended.
pub(crate) fn visible(c: &Connection, actor: &Actor, connection: &str) -> Result<bool> {
    Ok(super::handoff_preparation::visible(c, actor, connection)?
        && audience_visible(c, actor, connection)?)
}

/// Whether a list of the live connections may show this one now.
pub(crate) fn listed(c: &Connection, actor: &Actor, connection: &str) -> Result<bool> {
    Ok(super::handoff_preparation::visible(c, actor, connection)?
        && audience_listed(c, actor, connection)?)
}

/// Only the private audience. It ends when a confirmed handoff made the person
/// public. A device move keeps it, so a reader of the new connection must also
/// pass this for every connection it replaced.
pub(crate) fn audience_listed(c: &Connection, actor: &Actor, connection: &str) -> Result<bool> {
    use crate::transitions::private_execution::links;
    Ok(audience_visible(c, actor, connection)? || links::handed_over(c, connection)?)
}

pub(crate) fn audience_visible(c: &Connection, actor: &Actor, connection: &str) -> Result<bool> {
    let audience: Option<Vec<(String, String, u64)>> = if let Some(value) =
        crate::transitions::private_execution::links::audience(c, connection)?
    {
        Some(serde_json::from_str(&value).map_err(|_| Error::storage())?)
    } else if let Some(index) = crate::participant_routes::bindings::installed(c) {
        index.routing.physical.audience(connection)?
    } else {
        let raw:Option<String>=crate::authority_facts::row(c,"SELECT audience_json FROM main.native_consultation_legs WHERE connection_id=?1 UNION ALL SELECT audience_json FROM main.sip_consultation_reservations WHERE connection_id=?1",params![connection],|r|r.get(0))?;
        raw.map(|raw| serde_json::from_str(&raw).map_err(|_| Error::storage()))
            .transpose()?
    };
    let Some(audience) = audience else {
        return Ok(true);
    };
    for (identity, pid, epoch) in audience {
        if identity != actor.identity_id {
            continue;
        }
        let current = crate::membership::journal::current_epoch(c, &pid, &identity, epoch)?;
        return Ok(current);
    }
    Ok(false)
}

pub(crate) fn observation_allowed(
    c: &Connection,
    connection: &str,
    selected: &[(String, u64)],
) -> Result<bool> {
    if !super::handoff_preparation::observation_allowed(c, connection, selected)? {
        return Ok(false);
    }
    let audience = replacement_lineage::open_floor(c, connection)?.map(|floor| floor.audience);
    let Some(audience) = audience else {
        return Ok(true);
    };
    let audience: Vec<(String, String, u64)> =
        serde_json::from_str(&audience).map_err(|_| Error::storage())?;
    Ok(selected
        .iter()
        .all(|(pid, epoch)| audience.iter().any(|(_, p, e)| p == pid && e == epoch)))
}

pub(crate) fn observation_source_current(
    store: &Store,
    c: &Connection,
    connection: &str,
) -> Result<bool> {
    match for_connection(store, c, connection, Purpose::Presence) {
        Ok(Some(_)) | Ok(None) => Ok(true),
        Err(e)
            if matches!(
                e.code.as_str(),
                "unauthorized" | "forbidden" | "conflict" | "gone" | "not-ready"
            ) =>
        {
            Ok(false)
        }
        Err(e) => Err(e),
    }
}

pub(crate) fn private_partner(c: &Connection, connection: &str) -> Result<Option<String>> {
    Ok(replacement_lineage::floor(c, connection)?.map(|floor| floor.partner))
}

/// Like `private_partner`, for a talk that is still going on.
pub(crate) fn open_partner(c: &Connection, connection: &str) -> Result<Option<String>> {
    Ok(replacement_lineage::open_floor(c, connection)?.map(|floor| floor.partner))
}

pub(crate) fn require_connection_context(c: &Connection, session: &str) -> Result<()> {
    let private = match private_media::requires_context(c, session)? {
        Some(value) => value,
        None => c.query_row("SELECT EXISTS(SELECT 1 FROM consultation_candidate_bindings l JOIN current_native_connections v ON v.id=l.connection_id WHERE v.session_id=?1)",[session],|r|r.get(0)).map_err(|_|Error::storage())?,
    };
    if private {
        return Err(Error::new(
            "private-context-required",
            "Private native media requires its Connection-bound source and context",
        ));
    }
    Ok(())
}

impl Store {
    /// Match only the requested current operation's registered native candidate.
    /// An unrelated private context never lends or revalidates its execution
    /// credential. This is a planning fact, not a physical media grant.
    pub fn native_consultation_candidate_matches(
        &self,
        parent: &NativeConsultationOrigin,
        candidate: &crate::NativeMediaOrigin,
    ) -> Result<bool> {
        if let Some(matched) = candidate.session_consultation_candidate(self, parent)? {
            return Ok(matched);
        }
        candidate.require_runtime(self)?;
        let c = self.try_connection()?;
        parent.require(self, &c)?;
        if let Some(registered) =
            private_media::candidate_matches(&c, parent, candidate.connection_id(), false)?
        {
            if registered {
                crate::transitions::native_command::require_candidate(
                    &c,
                    candidate,
                    self.runtime_epoch(),
                )?;
            }
            return Ok(registered);
        }
        let registered: bool = c
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM issued_native_consultation_legs
             WHERE connection_id=?1 AND operation_record_id=?2 AND credential_id=?3
               AND original_digest=?4 AND runtime_epoch=?5)",
                params![
                    candidate.connection_id(),
                    parent.record,
                    parent.credential,
                    parent.digest,
                    parent.runtime
                ],
                |r| r.get(0),
            )
            .map_err(|_| Error::storage())?;
        if !registered {
            return Ok(false);
        }
        let valid:bool=crate::authority_facts::one(&c, "SELECT EXISTS(SELECT 1 FROM current_native_connections v JOIN current_native_lifetimes l ON l.connection_id=v.id AND l.generation=v.generation AND l.runtime_epoch=v.observed_runtime_id AND l.retired=0 JOIN current_native_offers m ON m.connection_id=v.id WHERE v.id=?1 AND v.generation=?2 AND m.runtime_connection_id=?3 AND v.observed_runtime_id=?4)", params![candidate.connection_id(),candidate.generation(),candidate.runtime_connection_id(),self.runtime_epoch()], |r|r.get(0))?;
        if !valid {
            return Err(Error::forbidden());
        }
        Ok(true)
    }
}
