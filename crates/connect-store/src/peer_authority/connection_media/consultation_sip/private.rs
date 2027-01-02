//! Typed private SIP/native pairs. Metadata derivation grants no IO; owned
//! directional grants are issued only under the complete scene interval.
use super::*;
use crate::identity::Actor;
use crate::{ConsultationMediaOrigin, NativeConsultationOrigin};
use std::collections::{BTreeMap, BTreeSet};

type Pairs = BTreeSet<(String, String)>;

impl Store {
    /// Current captured SIP private-slot facts, for interval derivation and
    /// established-context validation. No reader or execution right is returned.
    pub(crate) fn sip_private_snapshot_facts(
        &self,
        c: &Connection,
        binding: &serde_json::Value,
        conversation: &str,
        session: &str,
    ) -> Result<(Vec<AuthorityScope>, Vec<Actor>, i64)> {
        self.sip_private_snapshot_facts_for(
            c,
            binding,
            conversation,
            session,
            crate::connection_control::private_consultation::Purpose::Media,
        )
    }
    pub(crate) fn sip_private_snapshot_facts_for(
        &self,
        c: &Connection,
        binding: &serde_json::Value,
        conversation: &str,
        session: &str,
        purpose: crate::connection_control::private_consultation::Purpose,
    ) -> Result<(Vec<AuthorityScope>, Vec<Actor>, i64)> {
        let (scopes, expiry) =
            self.sip_audience_snapshot_facts_for(c, binding, conversation, session, purpose)?;
        let text = |key: &str| binding[key].as_str().ok_or_else(Error::storage);
        let mut actors = vec![crate::identity::actor_from_connection(
            c,
            text("route_credential_id")?,
        )?];
        if matches!(
            binding["source_kind"].as_str(),
            Some("initial-sip" | "private-initial-sip")
        ) {
            actors.push(crate::identity::actor_from_connection(
                c,
                text("endpoint_credential_id")?,
            )?);
        }
        if purpose.media() {
            actors
                .last()
                .ok_or_else(Error::storage)?
                .require("stream.subscribe")?;
        }
        Ok((scopes, actors, expiry))
    }
}

pub(in super::super) fn private_facts(
    store: &Store,
    c: &Connection,
    origin: &NativeConsultationOrigin,
    private: &[ConsultationMediaOrigin],
) -> Result<(Vec<AuthorityScope>, i64)> {
    let phones = private
        .iter()
        .filter_map(ConsultationMediaOrigin::sip)
        .collect::<Vec<_>>();
    if phones.is_empty() {
        return Ok((vec![], i64::MAX));
    }
    if phones.len() != 1
        || private.len() != 2
        || matches!(phones[0], SipAudienceOrigin::Installed(_))
    {
        return Err(Error::new(
            "unsupported-media-profile",
            "Private SIP selection requires one native/SIP pair",
        ));
    }
    let primary = origin
        .request()
        .connection_id
        .as_deref()
        .ok_or_else(Error::forbidden)?;
    use crate::transitions::private_execution::links::media::registration;
    let (candidate, kind): (String, String) = if let Some(saved) =
        registration(c, origin.record_id(), store.runtime_epoch())?
    {
        let leg = saved.candidate;
        if saved.digest != origin.digest
            || leg.credential != origin.credential
            || leg.primary != primary
        {
            return Err(Error::forbidden());
        }
        let kind = match (leg.offer.is_some(), leg.sip_policy.is_some()) {
            (true, false) => "native",
            (false, true) => "sip",
            _ => return Err(Error::forbidden()),
        };
        (leg.connection, kind.to_owned())
    } else {
        c.query_row(
                "SELECT connection_id,candidate_kind FROM consultation_candidate_bindings WHERE operation_record_id=?1 AND primary_connection_id=?2 AND credential_id=?3 AND original_digest=?4 AND runtime_epoch=?5",
                params![origin.record_id(),primary,origin.credential,origin.digest,store.runtime_epoch()],
                |r| Ok((r.get(0)?,r.get(1)?)),
            ).optional().map_err(|_|Error::storage())?.ok_or_else(Error::forbidden)?
    };
    let expected = [primary, candidate.as_str()]
        .into_iter()
        .collect::<BTreeSet<_>>();
    if expected.len() != 2
        || private
            .iter()
            .map(ConsultationMediaOrigin::connection_id)
            .collect::<BTreeSet<_>>()
            != expected
    {
        return Err(Error::forbidden());
    }
    let phone = phones[0];
    let binding = phone.facts(store, c)?.1;
    match kind.as_str() {
        "native"
            if phone.connection_id() == primary
                && binding["source_kind"] != "private-initial-sip" =>
        {
            ()
        }
        "sip"
            if phone.connection_id() == candidate
                && binding["source_kind"] == "private-initial-sip"
                && binding["consultation_record_id"] == origin.record_id() =>
        {
            ()
        }
        _ => return Err(Error::forbidden()),
    }
    use crate::connection_control::private_consultation::private_partner;
    if private_partner(c, &candidate)?.as_deref() != Some(primary)
        || private_partner(c, primary)?.is_some_and(|partner| partner != candidate)
    {
        return Err(Error::forbidden());
    }
    let mut scopes = vec![];
    let mut expiry = i64::MAX;
    let mut principals = Vec::new();
    // selected_views verified both participant epochs against the original
    // consultation. current_native_members describes offer ownership and
    // cannot prove either membership of an installed consultation.
    for source in private {
        match source {
            ConsultationMediaOrigin::Native(native) => {
                if !subscription_permission(c, native)? {
                    return Err(Error::forbidden());
                }
                let actor = store.native_media_route_actor(c, native)?;
                principals.push((actor.identity_id.clone(), vec![actor]));
            }
            ConsultationMediaOrigin::Sip(_) => {
                let binding = source.snapshot(store, c)?;
                let (needed, actors, until) = store.sip_private_snapshot_facts(
                    c,
                    &binding,
                    &origin.request().conversation_id,
                    &origin.request().session_id,
                )?;
                scopes.extend(needed);
                expiry = expiry.min(until);
                principals.push((
                    binding["identity_id"]
                        .as_str()
                        .ok_or_else(Error::storage)?
                        .to_owned(),
                    actors,
                ));
            }
        }
    }
    for (_, actors) in &principals {
        for (identity, _) in &principals {
            if actors.iter().any(|a| !a.permits_recipient(identity)) {
                return Err(Error::forbidden());
            }
        }
    }
    Ok((AuthorityScope::merged(&scopes)?, expiry))
}

pub(in super::super) fn edges(
    store: &Store,
    c: &Connection,
    origin: &NativeConsultationOrigin,
    private: &[ConsultationMediaOrigin],
    outside: &[Arc<NativeMediaOrigin>],
    outside_sip: &[SipAudienceOrigin],
    phones: &BTreeMap<String, Arc<SipAudienceRead>>,
    reads: &BTreeMap<(String, Option<String>), Arc<NativeMediaRead>>,
) -> Result<(Pairs, Pairs)> {
    let selected = private
        .iter()
        .map(|p| p.connection_id())
        .collect::<BTreeSet<_>>();
    let outside_phones = outside_sip
        .iter()
        .map(|p| p.connection_id())
        .collect::<BTreeSet<_>>();
    let outside_natives = outside
        .iter()
        .map(|p| p.connection_id())
        .collect::<BTreeSet<_>>();
    let mut receive = Pairs::new();
    let mut send = Pairs::new();
    for native in private
        .iter()
        .filter_map(ConsultationMediaOrigin::native)
        .chain(outside.iter().map(Arc::as_ref))
    {
        for (id, phone) in phones {
            let new_pair =
                selected.contains(native.connection_id()) && selected.contains(id.as_str());
            if new_pair {
                use crate::transitions::private_execution::links::media::candidate_matches;
                let sip = origin.request().connection_id.as_deref() == Some(native.connection_id());
                let candidate = if sip {
                    id.as_str()
                } else {
                    native.connection_id()
                };
                let registered = match candidate_matches(c, origin, candidate, sip)? {
                    Some(matched) => matched,
                    None => c.query_row("SELECT EXISTS(SELECT 1 FROM consultation_candidate_bindings WHERE operation_record_id=?1 AND runtime_epoch=?4 AND ((connection_id=?2 AND primary_connection_id=?3) OR (connection_id=?3 AND primary_connection_id=?2)))",params![origin.record_id(),native.connection_id(),id,store.runtime_epoch()],|r|r.get(0)).map_err(|_|Error::storage())?,
                };
                if !registered
                    || !sip && origin.request().connection_id.as_deref() != Some(id.as_str())
                {
                    return Err(Error::forbidden());
                }
            } else if outside_natives.contains(native.connection_id())
                && outside_phones.contains(id.as_str())
            {
                use crate::connection_control::private_consultation::replacement_lineage::floor;
                let Some(bound) = floor(c, native.connection_id())?.filter(|f| f.partner == *id)
                else {
                    continue;
                };
                let record = bound.candidate.then_some(bound.record.as_str());
                store.require_sip_native_pair_context(c, id, native, record)?;
            } else {
                continue;
            }
            let native_read = reads
                .get(&(native.connection_id().into(), None))
                .ok_or_else(Error::forbidden)?;
            let view = native_read.target();
            let actor = store.native_media_route_actor(c, native)?;
            if !phone.current()
                || !native_read.current()
                || !native_read.permits_subscriptions()
                || !phone.may_receive()
                || !actor.permits_recipient(&phone.member().identity_id)
                || !phone.permits_recipient(&view.session.actor.identity_id)
            {
                return Err(Error::forbidden());
            }
            receive.insert((native.connection_id().into(), id.clone()));
            send.insert((id.clone(), native.connection_id().into()));
        }
    }
    Ok((receive, send))
}

/// Only the requested returning primary may drop its old private floor. An
/// unrelated private SIP/native pair must keep both floors and registration.
pub(super) fn return_pair(
    store: &Store,
    c: &Connection,
    native: &NativeMediaOrigin,
    record: Option<&str>,
    phone: &str,
    primary: &str,
) -> Result<bool> {
    use crate::connection_control::private_consultation::private_partner;
    let native_partner = private_partner(c, native.connection_id())?;
    let phone_partner = private_partner(c, phone)?;
    if record.is_none()
        && (native.connection_id() == primary || native_partner.is_none())
        && (phone == primary || phone_partner.is_none())
    {
        return Ok(true);
    }
    if native_partner.as_deref() != Some(phone)
        || phone_partner.as_deref() != Some(native.connection_id())
    {
        return Ok(false);
    }
    match store.require_sip_native_pair_context(c, phone, native, record) {
        Ok(()) => Ok(true),
        Err(error) if error.code == "forbidden" => Ok(false),
        Err(error) => Err(error),
    }
}
