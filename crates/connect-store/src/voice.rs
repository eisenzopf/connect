//! Durable voice commands. Only a claimed start may create a provider call.
use crate::{identity::actor_from_connection, Actor, Store};
use connect_protocol::{Call, Error, Result};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct VoiceRoute {
    pub id: String,
    pub conversation_id: String,
    pub identity_id: String,
    pub assistant_id: String,
    pub phone_number_id: String,
    pub destinations: Vec<String>,
    pub enabled: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VoiceAction {
    Start,
    End,
    Poll,
}
/// Contains a private provider control capability; deliberately does not implement Debug.
pub struct VoiceJob {
    pub call: Call,
    pub route: VoiceRoute,
    pub action: VoiceAction,
    pub control_url: Option<String>,
    /// Exact claimed end generation; no bearer capability is exposed here.
    pub end_intent_id: Option<String>,
}
mod custody;
#[cfg(test)]
pub(crate) use custody::pause_after_admission;
pub use custody::{CapturedVoiceResult, VoiceDispatch};
mod dispatch;
pub(crate) mod journal;

fn invalid() -> Error {
    Error::new("invalid-request", "Invalid voice route or destination")
}
pub(crate) fn route(c: &Connection, id: &str) -> Result<VoiceRoute> {
    if let Some(index) = crate::participant_routes::bindings::installed(c) {
        return index.routing.voice(id)?.ok_or_else(Error::forbidden);
    }
    let (conversation_id, identity_id, assistant_id, phone_number_id, destinations, enabled): (String,String,String,String,String,bool) = c.query_row("SELECT conversation_id,identity_id,assistant_id,phone_number_id,destinations,enabled FROM voice_routes WHERE id=?1", [id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).optional().map_err(|_| Error::storage())?.ok_or_else(Error::forbidden)?;
    Ok(VoiceRoute {
        id: id.into(),
        conversation_id,
        identity_id,
        assistant_id,
        phone_number_id,
        destinations: serde_json::from_str(&destinations).map_err(|_| Error::storage())?,
        enabled,
    })
}
pub(crate) fn get(c: &Connection, conversation: &str, id: &str) -> Result<Call> {
    let row = journal::required(c)?.row(id)?;
    if row.call.conversation_id != conversation {
        return Err(Error::forbidden());
    }
    Ok(row.call)
}
/// The call as its readers see it.
pub(crate) fn status(c: &Connection, conversation: &str, id: &str) -> Result<Call> {
    let custody = journal::required(c)?.row(id)?.custody();
    Ok(Call {
        custody,
        ..get(c, conversation, id)?
    })
}
impl Store {
    /// Immutable operator binding. Enable/disable is the only in-place change.
    pub fn configure_voice_route(&self, operator: &str, value: &VoiceRoute) -> Result<()> {
        let authority = self.admin_runtime_authority(
            operator,
            "SELECT ?2 UNION SELECT conversation_id FROM voice_routes WHERE id=?1",
            &[&value.id, &value.conversation_id],
        )?;
        let mut c = self.connection()?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let targets = self.admin_runtime_targets(
            &tx,
            operator,
            "SELECT ?2 UNION SELECT conversation_id FROM voice_routes WHERE id=?1",
            &[&value.id, &value.conversation_id],
        )?;
        self.require_runtime_conversations(&tx, &authority, &targets)?;
        let actor = actor_from_connection(&tx, operator)?;
        actor.require("admin")?;
        if crate::participant_routes::bindings::installed(&tx).is_some() {
            let room = crate::membership::journal::room(&tx, &value.conversation_id)?;
            if room.closed || crate::session_media::fenced(&tx, &value.conversation_id)? {
                return Err(Error::forbidden());
            }
            crate::audience::member(&tx, &value.identity_id, &value.conversation_id, true)?;
            if crate::membership::journal::roster(&tx, &value.conversation_id, 1022)?
                .iter()
                .any(|m| !actor.permits_recipient(&m.identity_id))
            {
                return Err(Error::forbidden());
            }
        } else {
            let allowed:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM conversations c JOIN participants p ON p.conversation_id=c.id WHERE c.id=?1 AND c.closed=0 AND p.identity_id=?2)",params![value.conversation_id,value.identity_id],|r|r.get(0)).map_err(|_|Error::storage())?;
            if !allowed || crate::session_media::fenced(&tx, &value.conversation_id)? {
                return Err(Error::forbidden());
            }
            let members = {
                let mut st = tx
                    .prepare("SELECT identity_id FROM participants WHERE conversation_id=?1")
                    .map_err(|_| Error::storage())?;
                let members = st
                    .query_map([&value.conversation_id], |r| r.get::<_, String>(0))
                    .map_err(|_| Error::storage())?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(|_| Error::storage())?;
                members
            };
            if members.iter().any(|p| !actor.permits_recipient(p)) {
                return Err(Error::forbidden());
            }
        }
        let e164 = |d: &str| {
            d.starts_with('+')
                && (8..=16).contains(&d.len())
                && d[1..].chars().all(|c| c.is_ascii_digit())
        };
        if value.id.is_empty()
            || value.id.len() > 128
            || !value
                .id
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
            || uuid::Uuid::parse_str(&value.assistant_id).is_err()
            || uuid::Uuid::parse_str(&value.phone_number_id).is_err()
            || value.destinations.is_empty()
            || value.destinations.len() > 100
            || !value.destinations.iter().all(|d| e164(d))
        {
            return Err(invalid());
        }
        if crate::participant_routes::bindings::installed(&tx).is_some() {
            return crate::participant_routes::bindings::commit(
                self,
                tx,
                Some(&actor),
                crate::participant_routes::bindings::Change::Voice(value.clone()),
            )
            .map(|_| ());
        }
        let exists: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM voice_routes WHERE id=?1)",
                [&value.id],
                |r| r.get(0),
            )
            .map_err(|_| Error::storage())?;
        if exists {
            let mut old = route(&tx, &value.id)?;
            old.enabled = value.enabled;
            if old != *value {
                return Err(Error::new("conflict", "Voice route bindings are immutable"));
            }
            crate::authority_facts::refuse_retired_write(&tx)?;
            tx.execute(
                "UPDATE voice_routes SET enabled=?2 WHERE id=?1",
                params![value.id, value.enabled],
            )
            .map_err(|_| Error::storage())?;
        } else {
            crate::authority_facts::refuse_retired_write(&tx)?;
            tx.execute(
                "INSERT INTO voice_routes VALUES(?1,?2,?3,?4,?5,?6,?7)",
                params![
                    value.id,
                    value.conversation_id,
                    value.identity_id,
                    value.assistant_id,
                    value.phone_number_id,
                    serde_json::to_string(&value.destinations).map_err(|_| Error::storage())?,
                    value.enabled
                ],
            )
            .map_err(|_| Error::storage())?;
        }
        tx.commit().map_err(|_| Error::storage())
    }
    pub fn finish_voice_job(
        &self,
        job: &VoiceJob,
        state: &str,
        provider_id: Option<&str>,
        control_url: Option<&str>,
        reason: Option<&str>,
    ) -> Result<()> {
        self.finish_voice_result(job, state, provider_id, control_url, reason, None, false)
    }
    /// Trusted physical observation of an already admitted/bound leg. This
    /// cannot initiate an operation under a revoked principal; cleanup status
    /// continues under the host's ownership of the existing remote effect.
    pub fn finish_voice_observation(
        &self,
        job: &VoiceJob,
        state: &str,
        provider_id: Option<&str>,
        control_url: Option<&str>,
        reason: Option<&str>,
        observation: &connect_connector_api::lifecycle::Observation,
    ) -> Result<()> {
        self.finish_voice_result(
            job,
            state,
            provider_id,
            control_url,
            reason,
            Some(observation),
            false,
        )
    }
    fn finish_voice_result(
        &self,
        job: &VoiceJob,
        state: &str,
        provider_id: Option<&str>,
        control_url: Option<&str>,
        reason: Option<&str>,
        observation: Option<&connect_connector_api::lifecycle::Observation>,
        immediate: bool,
    ) -> Result<()> {
        if ![
            "queued",
            "ringing",
            "in-progress",
            "ended",
            "failed",
            "uncertain",
        ]
        .contains(&state)
            || reason.is_some_and(|r| r.len() > 256)
        {
            return Err(invalid());
        }
        let index = self.telephone()?;
        let cid = index.row(&job.call.id)?.call.conversation_id;
        if job.call.conversation_id != cid {
            return Err(Error::forbidden());
        }
        let authority = if immediate {
            let c = self.try_connection()?;
            let scopes = crate::authority_admission::conversation_scopes(
                &c,
                &cid,
                crate::AuthorityMode::Write,
            )?;
            drop(c);
            self.try_acquire_authority(&crate::AuthorityScope::merged(&scopes)?)?
        } else {
            self.runtime_conversation_authority(|_| Ok(vec![cid.clone()]))?
        };
        let mut c = if immediate {
            self.try_connection()?
        } else {
            self.connection_with_authority(&authority)?
        };
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        self.require_runtime_conversations(&tx, &authority, std::slice::from_ref(&cid))?;
        let mut row = index.row(&job.call.id)?;
        if job.action == VoiceAction::End && !row.accepts_end(job) {
            return Err(Error::forbidden());
        }
        let old = row.call.clone();
        if old.route_id != job.route.id
            || old.destination != job.call.destination
            || job.call.route_id != old.route_id
        {
            return Err(Error::forbidden());
        }
        if old.provider_id.is_none() && job.action != VoiceAction::Start && provider_id.is_some() {
            return Err(invalid());
        }
        if old.provider_id.is_some()
            && provider_id.is_some()
            && old.provider_id.as_deref() != provider_id
        {
            return Err(Error::new(
                "conflict",
                "Voice result cannot replace its remote effect binding",
            ));
        }
        if observation.is_none()
            && matches!(
                old.state.as_str(),
                "ended" | "failed" | "cancelled" | "forbidden"
            )
            && state != old.state
        {
            return Err(Error::new(
                "conflict",
                "Terminal voice state requires attributed reconciliation",
            ));
        }
        if let Some(observation) = observation {
            use connect_connector_api::lifecycle::{
                Apply, Projection, State, Verification, VoiceState,
            };
            let normalized = match state {
                "queued" | "ringing" => VoiceState::Starting,
                "in-progress" => VoiceState::Active,
                "ended" => VoiceState::Ended,
                "failed" => VoiceState::Failed,
                _ => VoiceState::Uncertain,
            };
            if observation.mutation_id != old.id
                || observation.external_id.as_deref() != provider_id
                || observation.state != State::Voice(normalized)
                || (old.provider_id.is_some()
                    && provider_id.is_some()
                    && old.provider_id.as_deref() != provider_id)
                || (observation.verification == Verification::LocalAttempt
                    && !matches!(normalized, VoiceState::Failed | VoiceState::Uncertain))
            {
                return Err(invalid());
            }
            let mut projection = match row.projection.take() {
                Some(value) => value,
                None => Projection::new(
                    old.id.clone(),
                    State::Voice(match old.state.as_str() {
                        "ended" => VoiceState::Ended,
                        "failed" => VoiceState::Failed,
                        "in-progress" => VoiceState::Active,
                        "uncertain" => VoiceState::Uncertain,
                        _ => VoiceState::Starting,
                    }),
                )
                .map_err(|_| invalid())?,
            };
            let applied = projection
                .apply(observation.clone(), true)
                .map_err(|_| Error::new("conflict", "Voice observation requires reconciliation"))?;
            if matches!(applied, Apply::Duplicate) {
                return Ok(());
            }
            row.projection = Some(projection);
            if matches!(applied, Apply::Older) {
                return index.save(self, tx, row, false, i64::MAX);
            }
        }
        if job.action == VoiceAction::Poll
            && matches!(old.state.as_str(), "starting" | "ending")
            && !matches!(state, "ended" | "failed")
        {
            return Ok(());
        }
        row.call.state = state.into();
        if let Some(value) = provider_id {
            row.call.provider_id = Some(value.into());
        }
        if let Some(value) = control_url {
            row.control = Some(value.into());
        }
        row.call.ended_reason = reason.map(str::to_owned);
        row.observe_end();
        let announce = row.call != old;
        if !announce && observation.is_none() && control_url.is_none() {
            return Ok(());
        }
        index.save(self, tx, row, announce, i64::MAX)
    }
}

/// Explicit inbound routing is separate from outbound dial authority. Caller ID is
/// a routing hint, never authentication or a grant to execute an agent action.
#[derive(Clone)]
pub struct VoiceIngress {
    pub route: VoiceRoute,
    pub phone_number_id: String,
    pub since: i64,
    /// Last completely committed discovery window, in Unix milliseconds.
    pub scanned_until: i64,
    /// Fixed upper bound chosen before contacting the provider.
    pub scan_until: i64,
}
pub use connect_connector_api::InboundCall;
impl Store {
    pub fn configure_voice_ingress(
        &self,
        operator: &str,
        route_id: &str,
        phone: &str,
    ) -> Result<()> {
        if uuid::Uuid::parse_str(phone).is_err() {
            return Err(invalid());
        }
        let held =
            self.runtime_conversation_authority(|c| Ok(vec![route(c, route_id)?.conversation_id]))?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let r = route(&tx, route_id)?;
        self.require_runtime_conversations(&tx, &held, std::slice::from_ref(&r.conversation_id))?;
        let actor = actor_from_connection(&tx, operator)?;
        ingress_authority(&tx, &actor, &r)?;
        self.telephone()?.configure(self, tx, &actor, &r, phone)
    }
    /// The routes to search for incoming calls. A restored copy has none.
    pub fn voice_ingresses(&self) -> Result<Vec<VoiceIngress>> {
        self.require_provider_account()?;
        let c = self.connection()?;
        let mut result = Vec::new();
        for entry in self.telephone()?.bindings()? {
            let r = route(&c, &entry.route)?;
            if !r.enabled {
                continue;
            }
            let admission = actor_from_connection(&c, &entry.credential)
                .and_then(|a| ingress_authority(&c, &a, &r));
            if crate::media_end::permitted(admission)?.is_none() {
                continue;
            }
            result.push(VoiceIngress {
                route: r,
                phone_number_id: entry.phone,
                since: entry.since,
                scanned_until: entry.scanned,
                // The first search after a takeover starts at that moment.
                scan_until: (chrono::Utc::now().timestamp_millis() - 2000).max(entry.scanned),
            });
        }
        Ok(result)
    }
    /// The provider scan and its evidence must refer to the same route and watermark.
    pub fn complete_voice_scan(&self, binding: &VoiceIngress) -> Result<()> {
        let index = self.telephone()?;
        let held = self.runtime_conversation_authority(|c| {
            Ok(vec![route(c, &binding.route.id)?.conversation_id])
        })?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let r = route(&tx, &binding.route.id)?;
        self.require_runtime_conversations(&tx, &held, std::slice::from_ref(&r.conversation_id))?;
        let mut value = index.ingress(&r.id)?;
        let actor = actor_from_connection(&tx, &value.credential)?;
        ingress_authority(&tx, &actor, &r)?;
        if !r.enabled
            || r != binding.route
            || value.phone != binding.phone_number_id
            || value.since != binding.since
            || binding.scan_until > chrono::Utc::now().timestamp_millis()
            || binding.scan_until < binding.scanned_until
        {
            return Err(invalid());
        }
        if binding.scan_until <= value.scanned {
            return Ok(());
        }
        if value.scanned != binding.scanned_until {
            return Err(invalid());
        }
        value.scanned = binding.scan_until;
        index.complete_ingress(self, tx, value, actor.expires_at)
    }
    pub fn import_voice_call(
        &self,
        route_id: &str,
        receipt: &connect_connector_api::InboundVoiceReceipt,
    ) -> Result<bool> {
        use connect_connector_api::lifecycle::{
            Observation, Projection, State, Verification, VoiceState,
        };
        let incoming = &receipt.call;
        let state = match incoming.state.as_str() {
            "queued" | "ringing" => VoiceState::Starting,
            "in-progress" => VoiceState::Active,
            "ended" => VoiceState::Ended,
            "uncertain" => VoiceState::Uncertain,
            _ => return Err(invalid()),
        };
        if receipt.state != state
            || receipt.verification == Verification::LocalAttempt
            || receipt.event_id.is_empty()
            || receipt.event_id.len() > 256
            || receipt.event_id.chars().any(char::is_control)
        {
            return Err(invalid());
        }
        if uuid::Uuid::parse_str(&incoming.provider_id).is_err()
            || !["queued", "ringing", "in-progress", "ended", "uncertain"]
                .contains(&incoming.state.as_str())
            || incoming
                .ended_reason
                .as_ref()
                .is_some_and(|r| r.len() > 256)
        {
            return Err(invalid());
        }
        let index = self.telephone()?;
        let held =
            self.runtime_conversation_authority(|c| Ok(vec![route(c, route_id)?.conversation_id]))?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let r = route(&tx, route_id)?;
        self.require_runtime_conversations(&tx, &held, std::slice::from_ref(&r.conversation_id))?;
        let binding = index.ingress(route_id)?;
        let (key, phone, since) = (binding.credential, binding.phone, binding.since);
        let actor = actor_from_connection(&tx, &key)?;
        actor.require("admin")?;
        ingress_authority(&tx, &actor, &r)?;
        if !r.enabled
            || phone != incoming.phone_number_id
            || r.assistant_id != incoming.assistant_id
            || incoming.created_at < since
            || !r.destinations.contains(&incoming.caller)
        {
            return Err(Error::forbidden());
        }
        if let Some(id) = index.provider(&incoming.provider_id)? {
            let mut old = index.row(&id)?;
            if old.call.route_id != route_id
                || old.call.destination != incoming.caller
                || old.call.direction != "inbound"
            {
                return Err(Error::new(
                    "conflict",
                    "Provider reference belongs to a different call",
                ));
            }
            // Repeated discovery identifies the same call. Only newly
            // authenticated evidence advances its original audience.
            let applied = old
                .projection
                .as_mut()
                .ok_or_else(Error::storage)?
                .apply(
                    Observation {
                        mutation_id: id,
                        external_id: Some(incoming.provider_id.clone()),
                        event_id: receipt.event_id.clone(),
                        state: State::Voice(receipt.state),
                        verification: receipt.verification,
                    },
                    true,
                )
                .map_err(|_| Error::new("conflict", "Conflicting provider event"))?;
            use connect_connector_api::lifecycle::Apply;
            if matches!(applied, Apply::Duplicate) {
                return Ok(false);
            }
            let previous = old.call.clone();
            if matches!(applied, Apply::Applied)
                && (old.call.state != "ending" || incoming.state == "ended")
            {
                old.call.state = incoming.state.clone();
                old.call.ended_reason = incoming.ended_reason.clone();
                if let Some(control) = &incoming.control_url {
                    old.control = Some(control.clone());
                }
                old.observe_end();
            }
            let changed = old.call != previous;
            index.save(self, tx, old, changed, actor.expires_at)?;
            return Ok(false);
        }
        index.check_capacity(self)?;
        let id = uuid::Uuid::new_v4().to_string();
        let mut projection = Projection::new(id.clone(), State::Voice(VoiceState::Starting))
            .map_err(|_| invalid())?;
        projection
            .apply(
                Observation {
                    mutation_id: id.clone(),
                    external_id: Some(incoming.provider_id.clone()),
                    event_id: receipt.event_id.clone(),
                    state: State::Voice(receipt.state),
                    verification: receipt.verification,
                },
                true,
            )
            .map_err(|_| invalid())?;
        let call = Call {
            id,
            conversation_id: r.conversation_id,
            route_id: route_id.into(),
            direction: "inbound".into(),
            destination: incoming.caller.clone(),
            state: incoming.state.clone(),
            provider_id: Some(incoming.provider_id.clone()),
            ended_reason: incoming.ended_reason.clone(),
            custody: None,
            end_requested: false,
        };
        index.import(
            self,
            tx,
            &actor,
            call,
            incoming.control_url.clone(),
            projection,
        )?;
        Ok(true)
    }
}

fn ingress_authority(c: &Connection, actor: &Actor, r: &VoiceRoute) -> Result<()> {
    actor.require("admin")?;
    let room = crate::membership::journal::room(c, &r.conversation_id)?;
    crate::identity::directory::keys(c, &actor.identity_id, &room.tenant)?;
    let members =
        crate::membership::journal::active(c, &r.conversation_id)?.ok_or_else(Error::storage)?;
    if room.closed
        || !members.iter().any(|(m, _)| m.identity_id == r.identity_id)
        || crate::session_media::fenced(c, &r.conversation_id)?
        || members
            .iter()
            .any(|(m, _)| !actor.permits_recipient(&m.identity_id))
    {
        return Err(Error::forbidden());
    }
    Ok(())
}
