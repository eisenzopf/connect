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
}
impl EarlyFinals {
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
    let final_state =
        i.0.read()
            .map_err(storage)?
            .routes
            .early
            .decisions
            .get(&(route.into(), provider.into()))
            .cloned();
    Ok(final_state)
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
