//! Authenticated SMS evidence is immutable. Current authority leases are
//! process-local and expire on a read of the actual deadline. A STOP remains
//! effective across refresh and restart, including in a timestamp tie.
use super::*;
use crate::{SmsGrant, SmsGrantSnapshot};

#[derive(Default)]
pub(super) struct Policy {
    authorities: HashMap<String, (i64, String, i64)>,
    grants: HashMap<(String, String), SmsGrant>,
    selected: HashMap<String, BTreeSet<String>>,
    by_target: HashMap<(String, String, String), BTreeSet<(String, String)>>,
    pairs: HashMap<(String, String), BTreeSet<String>>,
    scopes: HashMap<String, BTreeSet<String>>,
    phones: HashMap<String, BTreeSet<String>>,
    controls: HashMap<String, (bool, i64)>,
    // Ordered by the committed journal position, not provider wall time.
    // A START can lift suppression, but cannot undo a prior cancellation.
    stops: HashMap<String, BTreeMap<i64, i64>>,
    events: HashMap<String, String>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Control {
    pub(crate) id: String,
    pub(crate) digest: String,
    pub(crate) phone: String,
    pub(crate) sender: String,
    pub(crate) keyword: String,
    pub(crate) at: i64,
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum SmsChange {
    Refresh {
        source: String,
        snapshot: SmsGrantSnapshot,
        until: i64,
    },
    Control(Control),
}

fn digest(snapshot: &SmsGrantSnapshot) -> Result<String> {
    Ok(crate::provider_event_digest(
        &serde_json::to_vec(snapshot).map_err(err)?,
    ))
}

impl Policy {
    fn install(&mut self, source: &str, grant: SmsGrant, active: bool) {
        let owner = source.to_owned();
        self.scopes
            .entry(owner.clone())
            .or_default()
            .insert(grant.conversation_id.clone());
        self.phones
            .entry(grant.phone.clone())
            .or_default()
            .insert(grant.conversation_id.clone());
        self.pairs
            .entry((grant.phone.clone(), grant.sender.clone()))
            .or_default()
            .insert(grant.id.clone());
        if active {
            self.selected
                .entry(owner.clone())
                .or_default()
                .insert(grant.id.clone());
            self.by_target
                .entry((
                    grant.phone.clone(),
                    grant.sender.clone(),
                    grant.conversation_id.clone(),
                ))
                .or_default()
                .insert((grant.id.clone(), owner.clone()));
        }
        self.grants.insert((owner, grant.id.clone()), grant);
    }
    pub(super) fn bootstrap(&mut self, c: &Connection) -> Result<()> {
        for (source, raw, active) in crate::authority_facts::all(
            c,
            "SELECT source,evidence,active FROM main.sms_grants",
            params![],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, bool>(2)?,
                ))
            },
        )? {
            self.install(&source, serde_json::from_str(&raw).map_err(err)?, active);
        }
        for (source, revision, digest) in crate::authority_facts::all(
            c,
            "SELECT source,revision,digest FROM main.sms_authorities",
            params![],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )? {
            self.authorities.insert(source, (revision, digest, 0));
        }
        self.controls.extend(crate::authority_facts::all(
            c,
            "SELECT phone,stopped,occurred_at FROM main.sms_controls",
            params![],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    (r.get::<_, bool>(1)?, r.get::<_, i64>(2)?),
                ))
            },
        )?);
        self.events.extend(crate::authority_facts::all(c,"SELECT c.id,e.digest FROM main.sms_control_events c JOIN main.provider_events e ON e.id=c.id",params![],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?)))?);
        Ok(())
    }
    pub(super) fn validate(&self, change: &SmsChange, limit: u64) -> Result<bool> {
        match change {
            SmsChange::Refresh {
                source, snapshot, ..
            } => {
                let signature = digest(snapshot)?;
                if self.authorities.get(source).is_some_and(|(rev, old, _)| {
                    snapshot.revision < *rev || (snapshot.revision == *rev && old != &signature)
                }) {
                    return Err(Error::new("conflict", "Stale or inconsistent SMS snapshot"));
                }
                let mut additional = 0;
                for g in &snapshot.grants {
                    match self.grants.get(&(source.clone(), g.id.clone())) {
                        Some(original)
                            if serde_json::to_vec(original).map_err(err)?
                                != serde_json::to_vec(g).map_err(err)? =>
                        {
                            return Err(Error::new("conflict", "SMS grant evidence is immutable"))
                        }
                        None => additional += 1,
                        _ => (),
                    }
                }
                if (self.grants.len() as u64).saturating_add(additional) > limit {
                    return Err(Error::new(
                        "capacity-exceeded",
                        "SMS evidence capacity exceeded",
                    ));
                }
            }
            SmsChange::Control(control) => {
                if let Some(prior) = self.events.get(&control.id) {
                    if *prior != control.digest {
                        return Err(Error::new(
                            "conflict",
                            "Provider event ID has different content",
                        ));
                    }
                    return Ok(false);
                }
                if self.events.len() as u64 >= limit {
                    return Err(Error::new(
                        "capacity-exceeded",
                        "SMS event capacity exceeded",
                    ));
                }
                if crate::sms_eligibility::control_kind(&control.keyword).is_none() {
                    return Err(Error::storage());
                }
            }
        }
        Ok(true)
    }
    pub(super) fn stop(&self, phone: &str, seq: i64) -> Option<i64> {
        self.stops.get(phone)?.get(&seq).copied()
    }
    pub(super) fn apply(&mut self, change: SmsChange, seq: i64, observed: i64) -> Result<()> {
        match change {
            SmsChange::Refresh {
                source,
                snapshot,
                until,
            } => {
                let signature = digest(&snapshot)?;
                for id in self.selected.remove(&source).into_iter().flatten() {
                    let old = self
                        .grants
                        .get(&(source.clone(), id.clone()))
                        .ok_or_else(Error::storage)?;
                    let key = (
                        old.phone.clone(),
                        old.sender.clone(),
                        old.conversation_id.clone(),
                    );
                    self.by_target
                        .get_mut(&key)
                        .ok_or_else(Error::storage)?
                        .remove(&(id, source.clone()));
                }
                self.authorities
                    .insert(source.clone(), (snapshot.revision, signature, until));
                for grant in snapshot.grants {
                    self.install(&source, grant, true)
                }
            }
            SmsChange::Control(control) => {
                let stopped = crate::sms_eligibility::control_kind(&control.keyword)
                    .ok_or_else(Error::storage)?;
                self.events.insert(control.id, control.digest);
                if let Some(stop) = stopped {
                    if (stop
                        || self
                            .pairs
                            .contains_key(&(control.phone.clone(), control.sender)))
                        && self
                            .controls
                            .get(&control.phone)
                            .is_none_or(|(was_stopped, at)| {
                                control.at > *at || (control.at == *at && stop && !was_stopped)
                            })
                    {
                        if stop {
                            self.stops
                                .entry(control.phone.clone())
                                .or_default()
                                .insert(seq, observed);
                        }
                        self.controls.insert(control.phone, (stop, control.at));
                    }
                }
            }
        }
        Ok(())
    }
    pub(super) fn expire(&mut self) {
        for (_, _, until) in self.authorities.values_mut() {
            *until = 0;
        }
    }
}

impl Directory {
    /// Rebuild only still-pending jobs. A claim before STOP is historical
    /// evidence, so fold all provider progress before using this cutoff.
    pub(crate) fn first_stop_after(&self, route: &str, seq: i64) -> Result<Option<i64>> {
        use std::ops::Bound::{Excluded, Unbounded};
        let s = self.state.read().map_err(err)?;
        let route = s.routes.get(route).ok_or_else(Error::storage)?;
        Ok(s.sms.stops.get(&route.target).and_then(|stops| {
            stops
                .range((Excluded(seq), Unbounded))
                .next()
                .map(|(_, at)| *at)
        }))
    }
    pub(crate) fn expire(&self) -> Result<()> {
        self.state.write().map_err(err)?.sms.expire();
        Ok(())
    }
    pub(crate) fn grants(&self, source: Option<&str>, phone: Option<&str>) -> Result<Vec<String>> {
        let s = self.state.read().map_err(err)?;
        let mut ids = BTreeSet::new();
        if let Some(phone) = phone {
            if let Some(v) = s.sms.phones.get(phone) {
                ids.extend(v.iter().cloned())
            }
            if let Some(v) = s.targets.get(phone) {
                ids.extend(v.iter().cloned())
            }
        } else if let Some(source) = source {
            if let Some(v) = s.sms.scopes.get(source) {
                ids.extend(v.iter().cloned())
            }
        } else {
            for v in s.sms.scopes.values() {
                ids.extend(v.iter().cloned());
            }
        }
        Ok(ids.into_iter().collect())
    }
    pub(crate) fn sender(&self, source: &str, ids: &[String]) -> Result<bool> {
        let s = self.state.read().map_err(err)?;
        Ok(ids.iter().any(|id| {
            s.bindings.contains_key(id)
                && s.routes
                    .get(id)
                    .is_some_and(|r| r.connector == "telnyx" && r.source.as_deref() == Some(source))
        }))
    }
    pub(crate) fn has_control(&self, id: &str) -> Result<bool> {
        Ok(self.state.read().map_err(err)?.sms.events.contains_key(id))
    }
    pub(crate) fn suppressed(&self, phone: &str) -> Result<bool> {
        Ok(self
            .state
            .read()
            .map_err(err)?
            .sms
            .controls
            .get(phone)
            .is_some_and(|(stop, _)| *stop))
    }
    pub(crate) fn eligible(
        &self,
        phone: &str,
        sender: &str,
        cid: &str,
    ) -> Result<std::result::Result<String, &'static str>> {
        let s = self.state.read().map_err(err)?;
        if s.sms.controls.get(phone).is_some_and(|(stop, _)| *stop) {
            return Ok(Err("opted-out"));
        }
        let now = crate::now();
        for (id, source) in s
            .sms
            .by_target
            .get(&(phone.into(), sender.into(), cid.into()))
            .into_iter()
            .flatten()
        {
            let grant = s
                .sms
                .grants
                .get(&(source.clone(), id.clone()))
                .ok_or_else(Error::storage)?;
            if grant.expires_at > now
                && s.sms
                    .authorities
                    .get(source)
                    .is_some_and(|(_, _, until)| *until > now)
            {
                return Ok(Ok(format!("{source}:{id}")));
            }
        }
        Ok(Err("enrollment-required-or-expired"))
    }
}

impl Directory {
    pub(crate) fn evidence(
        &self,
        source: &str,
        id: &str,
        cid: &str,
        current: Option<(&str, &str)>,
    ) -> Result<Option<SmsGrant>> {
        let s = self.state.read().map_err(err)?;
        let key = (source.to_owned(), id.to_owned());
        let Some(grant) = s.sms.grants.get(&key).filter(|g| g.conversation_id == cid) else {
            return Ok(None);
        };
        if let Some((phone, sender)) = current {
            let now = crate::now();
            if grant.phone != phone
                || grant.sender != sender
                || grant.expires_at <= now
                || !s
                    .sms
                    .selected
                    .get(source)
                    .is_some_and(|ids| ids.contains(id))
                || !s
                    .sms
                    .authorities
                    .get(source)
                    .is_some_and(|(_, _, until)| *until > now)
                || s.sms.controls.get(phone).is_some_and(|(stop, _)| *stop)
            {
                return Ok(None);
            }
        }
        Ok(Some(grant.clone()))
    }

    pub(crate) fn dispatch_deadline(
        &self,
        selected: &str,
        phone: &str,
        sender: &str,
        cid: &str,
    ) -> Result<i64> {
        let s = self.state.read().map_err(err)?;
        if s.sms.controls.get(phone).is_some_and(|(stop, _)| *stop) {
            return Err(Error::forbidden());
        }
        let now = crate::now();
        let mut boundary = None;
        for (id, source) in s
            .sms
            .by_target
            .get(&(phone.into(), sender.into(), cid.into()))
            .into_iter()
            .flatten()
        {
            if format!("{source}:{id}") != selected {
                continue;
            }
            let g = s
                .sms
                .grants
                .get(&(source.clone(), id.clone()))
                .ok_or_else(Error::storage)?;
            let (_, _, until) = s.sms.authorities.get(source).ok_or_else(Error::storage)?;
            let end = (*until).min(g.expires_at);
            if end > now {
                boundary = Some(boundary.map_or(end, |b: i64| b.min(end)))
            }
        }
        boundary.ok_or_else(Error::forbidden)
    }
    pub(crate) fn renew(
        &self,
        source: &str,
        revision: i64,
        digest: &str,
        until: i64,
    ) -> Result<bool> {
        let mut s = self.state.write().map_err(err)?;
        let Some((old, signature, expires)) = s.sms.authorities.get_mut(source) else {
            return Ok(false);
        };
        if revision == *old && digest == signature {
            // An unchanged grant set renews a time-limited in-memory lease.
            // Activation never reuses a prior process's lease.
            *expires = until;
            return Ok(true);
        }
        Ok(false)
    }
}
