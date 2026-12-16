//! Mounted voice and SMS custody. A provider event identifies a receipt. The first
//! content seen on a resource fixes its hold, candidates and list position.
//! The SQLite writer serializes batches; only publish changes after commit.
use super::*;
use std::collections::{HashMap, HashSet};

#[cfg(test)]
mod tests;
mod validation;

const POSITION_BASE: i64 = 1 << 60;
const AUTO: &str = "incoming-contact.voice-auto";
const RESOLVE: &str = "incoming-contact.resolve-voice";
const REJECT: &str = "incoming-contact.reject";

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NewCapture {
    pub(crate) channel: IncomingContactKind,
    pub(crate) namespace: String,
    pub(crate) tenant: String,
    pub(crate) owner: String,
    pub(crate) credential: String,
    pub(crate) provider: String,
    pub(crate) provider_id: String,
    pub(crate) binding: String,
    pub(crate) event_id: String,
    pub(crate) event_digest: String,
    pub(crate) resource: String,
    pub(crate) id: String,
    pub(crate) payload: String,
    pub(crate) content: String,
    pub(crate) reason: String,
    pub(crate) candidates: Vec<Candidate>,
    pub(crate) at: i64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    candidate: String,
    route: String,
    provider_id: String,
    call: String,
    session: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Change {
    Capture {
        original: Box<NewCapture>,
    },
    // Another authenticated observation of the same content carries no
    // replacement candidates or source. A retry cannot narrow a held route.
    Receipt {
        channel: IncomingContactKind,
        namespace: String,
        event_id: String,
        event_digest: String,
    },
    Message {
        operation: String,
        command: String,
        intent: String,
        candidate: String,
    },
    Decide {
        operation: String,
        command: String,
        intent: String,
        delivery: Option<Binding>,
    },
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Event {
    id: String,
    owner: String,
    tenant: String,
    credential: String,
    room: String,
    at: i64,
    change: Change,
}
impl Event {
    pub(crate) fn id(&self) -> &str {
        &self.id
    }
    pub(crate) fn tenant(&self) -> &str {
        &self.tenant
    }
    pub(crate) fn owner(&self) -> &str {
        &self.owner
    }
    pub(crate) fn credential(&self) -> &str {
        &self.credential
    }
    pub(crate) fn room(&self) -> &str {
        &self.room
    }
    pub(crate) fn at(&self) -> i64 {
        self.at
    }
    pub(crate) fn operation(&self) -> Option<&str> {
        match &self.change {
            Change::Decide { operation, .. } | Change::Message { operation, .. } => Some(operation),
            _ => None,
        }
    }
    pub(crate) fn message(&self) -> bool {
        matches!(self.change, Change::Message { .. })
    }
    pub(crate) fn capture_prefix(&self) -> &'static str {
        let channel = match &self.change {
            Change::Capture { original } => original.channel,
            Change::Receipt { channel, .. } => *channel,
            _ => return "",
        };
        match channel {
            IncomingContactKind::Voice => "voice_capture_",
            IncomingContactKind::Sms => "sms_capture_",
        }
    }

    fn delivery(&self) -> Option<&Binding> {
        match &self.change {
            Change::Decide { delivery, .. } => delivery.as_ref(),
            _ => None,
        }
    }
    pub(crate) fn call(&self) -> Option<&str> {
        self.delivery().map(|d| d.call.as_str())
    }
    pub(crate) fn binding(&self) -> Option<(&str, &str, &str)> {
        self.delivery()
            .map(|d| (d.route.as_str(), d.provider_id.as_str(), d.session.as_str()))
    }
}

#[derive(Clone)]
pub(crate) struct Hold {
    pub(crate) channel: IncomingContactKind,
    pub(crate) id: String,
    pub(crate) resource: String,
    pub(crate) tenant: String,
    pub(crate) owner: String,
    pub(crate) payload: String,
    pub(crate) reason: String,
    pub(crate) candidates: Vec<Candidate>,
    pub(crate) rejected: bool,
    pub(crate) delivered: Option<(Candidate, String)>,
    namespace: String,
    provider: String,
    pub(super) provider_id: String,
    at: i64,
    decision: Option<IncomingContactDecision>,
}
impl Hold {
    fn room(&self) -> Result<&str> {
        self.candidates
            .first()
            .map(|v| v.view.conversation_id.as_str())
            .ok_or_else(conflict)
    }

    pub(crate) fn view(&self) -> Result<IncomingContact> {
        Ok(IncomingContact {
            id: self.id.clone(),
            kind: self.channel,
            provider: self.provider.clone(),
            reason: serde_json::from_value(Value::String(self.reason.clone()))
                .map_err(|_| invalid())?,
            created_at: self.at,
            candidates: self.candidates.iter().map(|v| v.view.clone()).collect(),
            revision: u64::from(self.decision.is_some()),
            state: if self.delivered.is_some() {
                IncomingContactState::Resolved
            } else if self.rejected {
                IncomingContactState::Rejected
            } else {
                IncomingContactState::Held
            },
            decision: self.decision.clone(),
        })
    }
}

type OperationKey = (String, String, String);

#[derive(Default)]
struct Changes {
    resources: HashMap<String, String>,
    holds: HashMap<String, Hold>,
    sms_events: HashSet<String>,
    receipts: HashMap<(String, String), (String, String)>,
    decisions: HashMap<OperationKey, (String, String)>,
    delivered: HashSet<String>,
    calls: HashSet<String>,
}
impl Changes {
    fn custody(&self) -> u64 {
        self.resources.len() as u64 + self.holds.len() as u64 + self.receipts.len() as u64
    }
}

#[derive(Default)]
pub(crate) struct State {
    rows: Changes,
    order: HashMap<(String, String), Vec<(i64, String)>>,
}

impl State {
    pub(super) fn has_sms_event(&self, id: &str) -> bool {
        self.rows.sms_events.contains(id)
    }
    pub(crate) fn hold(&self, id: &str) -> Option<Hold> {
        self.rows.holds.get(id).cloned()
    }

    pub(crate) fn list(
        &self,
        actor: &Actor,
        tenant: &str,
        after: i64,
        limit: usize,
    ) -> Result<Vec<(i64, String)>> {
        actor.require("admin")?;
        let Some(positions) = self
            .order
            .get(&(tenant.to_owned(), actor.identity_id.clone()))
        else {
            return Ok(vec![]);
        };
        let mut out = Vec::new();
        let start = positions.partition_point(|(pos, _)| *pos <= after);
        for row in &positions[start..] {
            if out.len() == limit {
                break;
            }
            let hold = self.rows.holds.get(&row.1).ok_or_else(Error::storage)?;
            // Match the list's named-recipient ceiling before applying LIMIT.
            if hold.candidates.iter().all(|c| {
                actor
                    .scope
                    .recipients
                    .iter()
                    .any(|p| p == "*" || p == &c.identity_id)
            }) {
                out.push(row.clone());
            }
        }
        Ok(out)
    }

    pub(crate) fn replay(
        &self,
        tenant: &str,
        owner: &str,
        operation: &str,
        kind: &str,
        intent: &str,
    ) -> Result<bool> {
        let key = (tenant.into(), owner.into(), operation.into());
        match self.rows.decisions.get(&key) {
            None => Ok(false),
            Some((k, hash)) if k == kind && *hash == digest(intent.as_bytes()) => Ok(true),
            Some(_) => Err(conflict()),
        }
    }

    pub(crate) fn apply(&mut self, event: Event) -> Result<()> {
        let mut delta = Delta::default();
        delta.stage(self, &event, u64::MAX)?;
        self.publish(delta);
        Ok(())
    }

    pub(crate) fn publish(&mut self, delta: Delta) {
        for (key, row) in delta.positions {
            self.order.entry(key).or_default().push(row);
        }
        let changes = delta.changes;
        self.rows.resources.extend(changes.resources);
        self.rows.holds.extend(changes.holds);
        self.rows.receipts.extend(changes.receipts);
        self.rows.sms_events.extend(changes.sms_events);
        self.rows.decisions.extend(changes.decisions);
        self.rows.delivered.extend(changes.delivered);
        self.rows.calls.extend(changes.calls);
    }
}

#[derive(Default)]
pub(crate) struct Delta {
    changes: Changes,
    events: Vec<Event>,
    positions: Vec<((String, String), (i64, String))>,
}

impl Delta {
    pub(crate) fn events(&self) -> &[Event] {
        &self.events
    }

    fn current<'a>(&'a self, base: &'a State, id: &str) -> Option<&'a Hold> {
        self.changes
            .holds
            .get(id)
            .or_else(|| base.rows.holds.get(id))
    }

    pub(crate) fn hold(&self, base: &State, id: &str) -> Option<Hold> {
        self.current(base, id).cloned()
    }

    pub(crate) fn receipt(
        &self,
        base: &State,
        namespace: &str,
        event_id: &str,
        event_digest: &str,
    ) -> Result<Option<String>> {
        let key = (namespace.into(), event_id.into());
        match self
            .changes
            .receipts
            .get(&key)
            .or_else(|| base.rows.receipts.get(&key))
        {
            Some((old, id)) if old == event_digest => Ok(Some(id.clone())),
            Some(_) => Err(conflict()),
            None => Ok(None),
        }
    }

    pub(crate) fn content(&self, base: &State, resource: &str) -> Option<String> {
        self.changes
            .resources
            .get(resource)
            .or_else(|| base.rows.resources.get(resource))
            .cloned()
    }

    pub(crate) fn capture(&mut self, base: &State, new: NewCapture, limit: u64) -> Result<String> {
        if let Some(id) = self.receipt(base, &new.namespace, &new.event_id, &new.event_digest)? {
            return if id == new.id {
                Ok(id)
            } else {
                Err(conflict())
            };
        }
        let id = new.id.clone();
        let mut event = Event {
            id: id.clone(),
            tenant: new.tenant.clone(),
            owner: new.owner.clone(),
            credential: new.credential.clone(),
            at: new.at,
            room: String::new(),
            change: if let Some(original) = self.current(base, &id) {
                if new.resource != original.resource
                    || new.payload != original.payload
                    || new.channel != original.channel
                {
                    return Err(conflict());
                }
                Change::Receipt {
                    channel: original.channel,
                    namespace: new.namespace,
                    event_id: new.event_id,
                    event_digest: new.event_digest,
                }
            } else {
                Change::Capture {
                    original: Box::new(new),
                }
            },
        };
        event.room = match &event.change {
            Change::Capture { original } => original
                .candidates
                .first()
                .ok_or_else(invalid)?
                .view
                .conversation_id
                .clone(),
            _ => self
                .current(base, &id)
                .ok_or_else(conflict)?
                .room()?
                .to_owned(),
        };
        self.stage(base, &event, limit)?;
        self.events.push(event);
        Ok(id)
    }

    pub(crate) fn message(
        &mut self,
        base: &State,
        id: &str,
        actor: &Actor,
        operation: &str,
        command: &str,
        candidate: &Candidate,
        limit: u64,
    ) -> Result<Hold> {
        actor.require("admin")?;
        let original = self.current(base, id).ok_or_else(Error::forbidden)?;
        let at = crate::now();
        if original.owner != actor.identity_id
            || actor.expires_at <= at
            || original
                .candidates
                .iter()
                .any(|c| !actor.permits_recipient(&c.identity_id))
            || candidate.clone().seal()?.view.id != candidate.view.id
        {
            return Err(Error::forbidden());
        }
        let event = Event {
            id: id.into(),
            tenant: original.tenant.clone(),
            owner: original.owner.clone(),
            credential: actor.credential_id.clone(),
            room: candidate.view.conversation_id.clone(),
            at,
            change: Change::Message {
                operation: operation.into(),
                command: command.into(),
                intent: encoded(&(id, 0, &candidate.view.id))?,
                candidate: candidate.view.id.clone(),
            },
        };
        self.stage(base, &event, limit)?;
        self.events.push(event);
        self.hold(base, id).ok_or_else(Error::storage)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn decide(
        &mut self,
        base: &State,
        id: &str,
        actor: &Actor,
        operation: &str,
        kind: &str,
        intent: &str,
        delivery: Option<(&Candidate, &str, &str)>,
        at: i64,
        limit: u64,
    ) -> Result<IncomingContact> {
        let original = self.current(base, id).ok_or_else(Error::forbidden)?;
        if actor.identity_id != original.owner
            || actor.expires_at <= at
            || original
                .candidates
                .iter()
                .any(|v| !actor.permits_recipient(&v.identity_id))
        {
            return Err(Error::forbidden());
        }
        if kind != AUTO {
            actor.require("admin")?;
        }
        let binding = if let Some((candidate, call, session)) = delivery {
            let frozen = original
                .candidates
                .iter()
                .find(|c| c.view.id == candidate.view.id)
                .ok_or_else(Error::forbidden)?;
            if frozen.view != candidate.view
                || frozen.identity_id != candidate.identity_id
                || frozen.source != candidate.source
            {
                return Err(conflict());
            }
            Some(Binding {
                candidate: candidate.view.id.clone(),
                route: candidate.view.route_id.clone(),
                provider_id: original.provider_id.clone(),
                call: call.to_owned(),
                session: session.to_owned(),
            })
        } else {
            None
        };
        let event = Event {
            id: id.to_owned(),
            tenant: original.tenant.clone(),
            owner: original.owner.clone(),
            credential: actor.credential_id.clone(),
            room: delivery
                .map_or(original.room()?, |(c, _, _)| {
                    c.view.conversation_id.as_str()
                })
                .to_owned(),
            at,
            change: Change::Decide {
                operation: operation.to_owned(),
                command: kind.to_owned(),
                intent: intent.to_owned(),
                delivery: binding,
            },
        };
        self.stage(base, &event, limit)?;
        self.events.push(event);
        self.changes
            .holds
            .get(id)
            .ok_or_else(Error::storage)?
            .view()
    }
}

#[cfg(test)]
pub(crate) use tests::test_capture;
