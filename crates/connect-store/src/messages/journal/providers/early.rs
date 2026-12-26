//! A route-qualified SMS final can precede the send response. Keep it private
//! until the external identifier is bound. No Conversation write lock may
//! wait on the same transport that is still returning its response.
use super::*;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Early {
    tenant: i64,
    actor: i64,
    conversation: i64,
    at: i64,
    route: String,
    provider: String,
    event: String,
    digest: String,
    state: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SignedEarly {
    early: Early,
    witness: [u8; 32],
}
impl Early {
    fn digest(&self) -> Result<[u8; 32]> {
        Ok(Sha256::digest(serde_json::to_vec(&("early-sms/v1", self)).map_err(storage)?).into())
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        if self.job_invalid() {
            return Err(Error::storage());
        }
        let address = hex::encode(Sha256::digest(
            serde_json::to_vec(&(&self.route, &self.event)).map_err(storage)?,
        ));
        Ok(Fact {
            tenant_k: self.tenant,
            actor_k: self.actor,
            conversation_k: Some(self.conversation),
            subject_kind: 35,
            subject_k: session_address(self.tenant, self.conversation, &address),
            session_k: None,
            revision: Some(1),
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            phase: Phase::Immediate {
                mutation_id: format!("provider_sms_{address}"),
                digest: self.digest()?,
            },
            body,
            deliveries: vec![],
        })
    }
    fn job_invalid(&self) -> bool {
        self.event.is_empty()
            || self.event.len() > 256
            || self.digest.len() > 128
            || self.route.is_empty()
            || self.provider.is_empty()
            || self.provider.len() > 256
            || !matches!(self.state.as_str(), "delivered" | "failed")
    }
}
#[derive(Default)]
pub(super) struct EarlyFinals {
    events: HashMap<String, ([u8; 32], String)>,
    decisions: HashMap<(String, String), (String, String)>,
    // A pre-installation callback may precede even the original job binding.
    // Retain only its terminal marker, never the provider event payload.
    predecessors: HashMap<String, &'static str>,
}
impl EarlyFinals {
    pub(super) fn restore_history(&mut self, c: &Connection) -> Result<()> {
        let mut stmt = c
            .prepare(
                "SELECT id,digest FROM main.provider_events
                 WHERE (id GLOB 'telnyx-final:*' OR id GLOB 'telnyx-final-route:*')
                   AND digest IN ('delivered','failed')",
            )
            .map_err(storage)?;
        let mut rows = stmt.query([]).map_err(storage)?;
        while let Some(row) = rows.next().map_err(storage)? {
            let mut key: String = row.get(0).map_err(storage)?;
            let state = match row.get::<_, String>(1).map_err(storage)?.as_str() {
                "delivered" => "delivered",
                "failed" => "failed",
                _ => return Err(Error::storage()),
            };
            // A provider-supplied event ID alone is never final evidence.
            let Some((name, suffix)) = key.rsplit_once(':') else {
                continue;
            };
            if suffix != state {
                continue;
            }
            key.truncate(name.len());
            if self.predecessors.insert(key, state).is_some() {
                return Err(Error::storage());
            }
        }
        Ok(())
    }
    fn predecessor(&self, name: &str) -> Option<(String, String)> {
        let state = *self.predecessors.get(name)?;
        Some((format!("{name}:{state}"), state.into()))
    }

    fn check(&self, v: &Early) -> Result<bool> {
        let binding = Sha256::digest(
            serde_json::to_vec(&(&v.route, &v.provider, &v.state)).map_err(storage)?,
        );
        if let Some((key, digest)) = self.events.get(&v.event) {
            return if binding[..] == key[..] && digest == &v.digest {
                Ok(false)
            } else {
                Err(conflict())
            };
        }
        if self
            .decisions
            .get(&(v.route.clone(), v.provider.clone()))
            .is_some_and(|(_, state)| state != &v.state)
        {
            return Err(conflict());
        }
        Ok(true)
    }
    fn apply(&mut self, v: Early) -> Result<()> {
        if !self.check(&v)? {
            return Err(conflict());
        }
        let binding = Sha256::digest(
            serde_json::to_vec(&(&v.route, &v.provider, &v.state)).map_err(storage)?,
        );
        self.events
            .insert(v.event.clone(), (binding.into(), v.digest));
        self.decisions
            .entry((v.route, v.provider))
            .or_insert((v.event, v.state));
        Ok(())
    }
    pub(super) fn fold(&mut self, w: &Durable, e: &Entry) -> Result<()> {
        let env = decode(e)?;
        if env.witness
            != w.ids()
                .close_witness(&w.installation_id(), &env.early.digest()?)
        {
            return Err(Error::storage());
        }
        self.apply(env.early)
    }
}
fn decode(e: &Entry) -> Result<SignedEarly> {
    let env: SignedEarly = serde_json::from_slice(&e.fact.body).map_err(storage)?;
    if env.early.fact(e.fact.body.clone())? != e.fact {
        return Err(Error::storage());
    }
    Ok(env)
}
pub(super) fn is_early(entry: &Entry) -> bool {
    matches!(&entry.fact.phase,Phase::Immediate{mutation_id,..} if mutation_id.starts_with("provider_sms_"))
}
pub(super) fn check_entry(e: &Entry) -> Result<()> {
    decode(e).map(|_| ())
}
pub(super) fn final_state(
    c: &Connection,
    route: &str,
    provider: &str,
) -> Result<Option<(String, String)>> {
    let i = index(c).ok_or_else(Error::storage)?;
    {
        let store = i.0.read().map_err(storage)?;
        let early = &store.routes.early;
        let observed = early.decisions.get(&(route.into(), provider.into()));
        if observed.is_some() || early.predecessors.is_empty() {
            return Ok(observed.cloned());
        }
    }
    // Do not take a routing lock while the message owner is locked.
    let routing = crate::participant_routes::bindings::installed(c).ok_or_else(Error::storage)?;
    let bound = routing.routing.binding(route)?.is_some();
    let name = crate::providers::sms_final_name(route, provider, bound);
    let store = i.0.read().map_err(storage)?;
    Ok(store.routes.early.predecessor(&name))
}
pub(crate) fn admit(
    store: &Store,
    c: &Connection,
    route: &str,
    provider: &str,
    event: &str,
    digest: &str,
    state: &str,
) -> Result<bool> {
    let i = index(c).ok_or_else(Error::storage)?;
    let r = crate::providers::route(c, route)?;
    let principal = crate::identity::directory::lookup(c, &r.identity_id)?;
    let room = crate::membership::journal::room(c, &r.conversation_id)?;
    if r.connector != "telnyx" || principal.revoked || principal.tenant_id != room.tenant {
        return Err(Error::forbidden());
    }
    let (tenant, actor) = principal.keys.ok_or_else(Error::forbidden)?;
    let conversation = room.key;
    let v = Early {
        tenant,
        actor,
        conversation,
        at: crate::now(),
        route: route.into(),
        provider: provider.into(),
        event: event.into(),
        digest: digest.into(),
        state: state.into(),
    };
    if final_state(c, route, provider)?.is_some_and(|(_, previous)| previous != state) {
        return Err(conflict());
    }
    let early = i.0.read().map_err(storage)?;
    if !early.routes.early.check(&v)? {
        return Ok(false);
    }
    if early.routes.early.events.len() as u64 >= store.limits.operation_receipts {
        return Err(Error::new(
            "capacity-exceeded",
            "SMS receipt capacity exceeded",
        ));
    }
    drop(early);
    let writer = crate::transitions::native_streams::witness::writer(store)?;
    let env = SignedEarly {
        witness: writer
            .ids()
            .close_witness(&writer.installation_id(), &v.digest()?),
        early: v,
    };
    let fact = env.early.fact(serde_json::to_vec(&env).map_err(storage)?)?;
    store.stage_application(fact, i64::MAX, move |_| {
        i.0.write().map_err(storage)?.routes.early.apply(env.early)
    })?;
    Ok(true)
}
pub(super) fn prior(
    c: &Connection,
    j: &Job,
    event: &str,
    digest: &str,
    provider: &str,
    state: &str,
) -> Result<bool> {
    let i = index(c).ok_or_else(Error::storage)?;
    let prior = i.0.read().map_err(storage)?;
    let v = Early {
        tenant: j.tenant,
        actor: j.sender.principal,
        conversation: j.conversation,
        at: crate::now(),
        route: j.route.clone(),
        provider: provider.into(),
        event: event.into(),
        digest: digest.into(),
        state: state.into(),
    };
    prior.routes.early.check(&v).map(|v| !v)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::providers::sms_final_name;

    #[test]
    fn predecessor_final_is_exactly_scoped_and_requires_a_matching_marker() {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE provider_events(id TEXT PRIMARY KEY, digest TEXT NOT NULL);")
            .unwrap();
        let scoped = sms_final_name("r", "message:1", true);
        let global = sms_final_name("r", "message:2", false);
        let forged = sms_final_name("r", "message:3", true);
        for (id, digest) in [
            (format!("{scoped}:failed"), "failed"),
            (format!("{global}:delivered"), "delivered"),
            (format!("{forged}:failed"), "delivered"),
            ("unrelated:delivered".to_owned(), "delivered"),
        ] {
            c.execute(
                "INSERT INTO provider_events VALUES(?1,?2)",
                [id.as_str(), digest],
            )
            .unwrap();
        }
        let mut state = EarlyFinals::default();
        state.restore_history(&c).unwrap();
        drop(c);
        assert_eq!(state.predecessors.len(), 2);
        assert_eq!(
            state.predecessor(&scoped),
            Some((format!("{scoped}:failed"), "failed".into()))
        );
        assert_eq!(
            state.predecessor(&global),
            Some((format!("{global}:delivered"), "delivered".into()))
        );
        assert!(state
            .predecessor(&sms_final_name("other", "message:1", true))
            .is_none());
        assert!(state
            .predecessor(&sms_final_name("r", "message:2", true))
            .is_none());
        assert!(state.predecessor(&forged).is_none());
    }
}
