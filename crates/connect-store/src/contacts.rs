//! Native identity possession. Neither a membership grant nor SMS consent.
//! The routing journal authenticates each private command. Its original
//! produces both the receipt and the current pairing on live and cold folds.
use crate::{
    identity::{actor_from_connection, directory},
    now,
    operations::receipts::Saved,
    participant_routes::bindings,
    protected_sdp::Vault,
    verifier, Actor,
};
use connect_orchestration::{
    typed::{
        contact_pairing::{self as chart, ContactPairing as Phase, Event, Guards},
        Refusal,
    },
    Effect,
};
use connect_protocol::{
    contacts::{ContactState, OwnershipState, Pairing},
    Error, Operation, Outcome, Result,
};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};

pub(crate) fn authorize_peer(c: &Connection, actor: &Actor, peer: &str) -> Result<()> {
    if !actor.permits_recipient(peer) || peer == actor.identity_id {
        return Err(Error::forbidden());
    }
    let owner = directory::lookup(c, &actor.identity_id)?;
    let other = directory::lookup(c, peer)?;
    if owner.revoked || other.revoked || owner.tenant_id != other.tenant_id {
        return Err(Error::forbidden());
    }
    Ok(())
}

#[derive(Clone)]
pub(crate) struct Record {
    id: String,
    owner_identity_id: String,
    peer_identity_id: String,
    expires_at: i64,
    phase: Phase,
    credential: String,
    hash: String,
    verified_at: Option<i64>,
    peer_credential: Option<String>,
}

// The chart state is the sole live attempt counter. The public view hides
// which pending state the peer has reached.
fn ownership(phase: Phase) -> OwnershipState {
    match phase {
        Phase::Absent => OwnershipState::Unknown,
        Phase::Pending | Phase::Pending1 | Phase::Pending2 | Phase::Pending3 | Phase::Pending4 => {
            OwnershipState::Pending
        }
        Phase::Expired => OwnershipState::Expired,
        Phase::VerifiedNative => OwnershipState::VerifiedNative,
        Phase::AttemptsExceeded => OwnershipState::AttemptsExceeded,
        Phase::Revoked => OwnershipState::Revoked,
    }
}

impl Record {
    fn into_pairing(self) -> Pairing {
        Pairing {
            id: self.id,
            owner_identity_id: self.owner_identity_id,
            peer_identity_id: self.peer_identity_id,
            expires_at: self.expires_at,
            state: ownership(self.phase),
            challenge: None,
        }
    }
}

#[derive(Default)]
pub(crate) struct Directory {
    by_id: HashMap<String, Record>,
    latest: HashMap<(String, String), String>,
    pending: HashMap<String, BTreeSet<(i64, String)>>,
}

impl Directory {
    pub(crate) fn record(&self, id: &str) -> Result<Record> {
        self.by_id.get(id).cloned().ok_or_else(Error::forbidden)
    }
    pub(crate) fn latest(&self, owner: &str, peer: &str) -> Result<Option<Record>> {
        self.latest
            .get(&(owner.into(), peer.into()))
            .map(|id| self.record(id))
            .transpose()
    }
    pub(crate) fn publish(&mut self, record: Record) {
        let p = &record;
        if !self.by_id.contains_key(&p.id) {
            self.latest.insert(
                (p.owner_identity_id.clone(), p.peer_identity_id.clone()),
                p.id.clone(),
            );
        }
        let names = self.pending.entry(p.owner_identity_id.clone()).or_default();
        let key = (p.expires_at, p.id.clone());
        if ownership(p.phase) == OwnershipState::Pending {
            names.insert(key);
        } else {
            names.remove(&key);
        }
        self.by_id.insert(p.id.clone(), record);
    }
}

fn record(c: &Connection, id: &str) -> Result<Record> {
    bindings::installed(c)
        .ok_or_else(Error::storage)?
        .routing
        .pairing(id)
}

fn owner(c: &Connection, r: &Record) -> Result<Actor> {
    let owner = actor_from_connection(c, &r.credential)?;
    owner.require("resolve")?;
    if owner.identity_id != r.owner_identity_id || !owner.permits_recipient(&r.peer_identity_id) {
        return Err(Error::forbidden());
    }
    Ok(owner)
}

/// Single-use input resolved under the two identity scopes, never a replay authority.
pub(crate) struct Completion {
    pairing: String,
    peer_credential: String,
    valid_until: i64,
}

pub(crate) fn authorize_pairing(
    c: &Connection,
    actor: &Actor,
    id: &str,
    completing: bool,
) -> Result<(Vec<String>, Option<Completion>)> {
    let r = record(c, id)?;
    let expected = if completing {
        &r.peer_identity_id
    } else {
        &r.owner_identity_id
    };
    if &actor.identity_id != expected {
        return Err(Error::forbidden());
    }
    let completion = if completing {
        let owner = owner(c, &r)?;
        if !actor.permits_recipient(&owner.identity_id)
            || r.phase == Phase::Revoked
            || r.peer_credential
                .as_ref()
                .is_some_and(|id| actor.credential_id != *id)
        {
            return Err(Error::forbidden());
        }
        Some(Completion {
            pairing: r.id,
            peer_credential: actor.credential_id.clone(),
            valid_until: owner.expires_at.min(actor.expires_at),
        })
    } else {
        None
    };
    Ok((vec![r.owner_identity_id, r.peer_identity_id], completion))
}

/// Revalidate even when a request-status read did not carry the command.
pub(crate) fn check_receipt(c: &Connection, actor: &Actor, saved: &Saved) -> Result<()> {
    match &saved.operation {
        Operation::ContactPairingStart {
            peer_identity_id, ..
        } => {
            authorize_peer(c, actor, peer_identity_id)?;
            if let Ok(Outcome::ContactPairing(p)) = &saved.result {
                let r = record(c, &p.id)?;
                if r.credential != actor.credential_id
                    || p.owner_identity_id != actor.identity_id
                    || r.phase == Phase::Revoked
                {
                    return Err(Error::forbidden());
                }
            }
        }
        Operation::ContactPairingComplete { pairing_id, .. } => {
            authorize_pairing(c, actor, pairing_id, true)?;
        }
        Operation::ContactPairingRevoke { pairing_id, .. } => {
            authorize_pairing(c, actor, pairing_id, false)?;
        }
        _ => {}
    }
    Ok(())
}

// Only the original start command, including an authorized retry, returns
// the challenge. No raw challenge is retained by the journal or status API.
// The pairing ID is random. Installation custody can recover the same value
// for that exact pending ID even if the original response was lost.
fn challenge(
    vault: &Vault,
    credential: &str,
    id: &str,
    owner: &str,
    peer: &str,
    expires_at: i64,
) -> Result<String> {
    let scope = serde_json::to_vec(&(
        "contact-pairing/start/v1",
        id,
        owner,
        peer,
        expires_at,
        credential,
    ))
    .map_err(|_| Error::storage())?;
    Ok(hex::encode(vault.custody_tag(&scope)?))
}

pub(crate) fn retry_start(c: &Connection, actor: &Actor, p: &Pairing) -> Result<Outcome> {
    let current = record(c, &p.id)?;
    if current.credential != actor.credential_id
        || current.into_pairing() != *p
        || p.expires_at <= now()
    {
        return Err(Error::new("pairing-used", "Pairing is no longer pending"));
    }
    let mut answer = p.clone();
    answer.challenge = Some(challenge(
        &*crate::protected_sdp::vault(c)?,
        &actor.credential_id,
        &p.id,
        &p.owner_identity_id,
        &p.peer_identity_id,
        p.expires_at,
    )?);
    Ok(Outcome::ContactPairing(answer))
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum Command {
    Start {
        peer: String,
        expires_at: i64,
        verifier: String,
    },
    Complete {
        presented: Option<String>,
    },
    Revoke,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Proof {
    pub(crate) tenant: String,
    pub(crate) actor: String,
    pub(crate) request: String,
    credential: String,
    pairing: String,
    digest: String,
    command: Command,
}

pub(crate) struct Step {
    pub(crate) next: Option<Record>,
    pub(crate) saved: Saved,
}

fn timing(at: i64, expires_at: i64) -> chart::GuardValues {
    chart::GuardValues {
        event_now: at.try_into().ok(),
        fact_pairing_deadline: expires_at.try_into().ok(),
        ..Default::default()
    }
}

// An expected command refusal has a durable original. An inconsistent
// authenticated proof or an unexpected chart effect must abort the fold.
fn decide(prior: Phase, event: Event, facts: &chart::GuardValues) -> Result<Result<Phase>> {
    let state = chart::State {
        contact_pairing: prior,
    };
    Ok(match chart::step(state, event, facts) {
        Ok((next, row)) if row.effects == [Effect::JournalRecordContactPairing] => {
            Ok(next.contact_pairing)
        }
        Err(Refusal::GuardRejected("pairingLive" | "pairingWindow"))
            if event == Event::ContactStart =>
        {
            Err(Error::new(
                "invalid-request",
                "Pairing expires within ten minutes",
            ))
        }
        Err(Refusal::GuardRejected("pairingSlot")) => {
            Err(Error::new("capacity-exceeded", "Too many pending pairings"))
        }
        Err(Refusal::OutOfState)
            if matches!(
                event,
                Event::ContactPresentMatch
                    | Event::ContactPresentMiss
                    | Event::ContactPresentExpired
            ) =>
        {
            Err(Error::new("pairing-used", "Pairing is no longer pending"))
        }
        _ => return Err(Error::storage()),
    })
}

impl Proof {
    pub(crate) fn prepare(
        completion: Option<Completion>,
        actor: &Actor,
        tenant: String,
        operation: &Operation,
        digest: &str,
        vault: &Vault,
    ) -> Result<(Self, i64)> {
        let mut deadline = actor.expires_at;
        let (pairing, command) = match operation {
            Operation::ContactPairingStart {
                peer_identity_id,
                expires_at,
                ..
            } => {
                let id = uuid::Uuid::new_v4().to_string();
                let hash = verifier(&challenge(
                    vault,
                    &actor.credential_id,
                    &id,
                    &actor.identity_id,
                    peer_identity_id,
                    *expires_at,
                )?);
                (
                    id,
                    Command::Start {
                        peer: peer_identity_id.clone(),
                        expires_at: *expires_at,
                        verifier: hash,
                    },
                )
            }
            Operation::ContactPairingComplete {
                pairing_id,
                challenge,
                ..
            } => {
                let held = completion.ok_or_else(Error::forbidden)?;
                if held.pairing != *pairing_id || held.peer_credential != actor.credential_id {
                    return Err(Error::forbidden());
                }
                deadline = held.valid_until;
                (
                    pairing_id.clone(),
                    Command::Complete {
                        presented: (challenge.len() <= 256).then(|| verifier(challenge)),
                    },
                )
            }
            Operation::ContactPairingRevoke { pairing_id, .. } => {
                (pairing_id.clone(), Command::Revoke)
            }
            _ => return Err(Error::storage()),
        };
        Ok((
            Self {
                tenant,
                actor: actor.identity_id.clone(),
                credential: actor.credential_id.clone(),
                request: operation.request_id().ok_or_else(Error::storage)?.into(),
                pairing,
                digest: digest.into(),
                command,
            },
            deadline,
        ))
    }

    pub(crate) fn reduce(&self, directory: &Directory, at: i64) -> Result<Step> {
        let request_id = self.request.clone();
        let pairing_id = self.pairing.clone();
        let (operation, resources, result) = match &self.command {
            Command::Start {
                peer,
                expires_at,
                verifier,
            } => {
                let facts = chart::GuardValues {
                    fact_pairing_owner: peer != &self.actor
                        && !directory.by_id.contains_key(&pairing_id),
                    fact_pairing_latest_deadline: at.saturating_add(600).try_into().ok(),
                    fact_pairing_slot: !directory.pending.get(&self.actor).is_some_and(|names| {
                        names
                            .range((at.saturating_add(1), String::new())..)
                            .nth(31)
                            .is_some()
                    }),
                    ..timing(at, *expires_at)
                };
                let result =
                    decide(Phase::INITIAL, Event::ContactStart, &facts)?.map(|phase| Record {
                        id: pairing_id,
                        owner_identity_id: self.actor.clone(),
                        peer_identity_id: peer.clone(),
                        expires_at: *expires_at,
                        phase,
                        credential: self.credential.clone(),
                        hash: verifier.clone(),
                        verified_at: None,
                        peer_credential: None,
                    });
                (
                    Operation::ContactPairingStart {
                        request_id,
                        peer_identity_id: peer.clone(),
                        expires_at: *expires_at,
                    },
                    vec![self.actor.clone(), peer.clone()],
                    result,
                )
            }
            Command::Complete { presented } => {
                let mut r = directory.record(&pairing_id)?;
                let peer = r.peer_identity_id == self.actor
                    && r.peer_credential
                        .as_ref()
                        .is_none_or(|id| id == &self.credential);
                // A withdrawn or misbound command could never have passed
                // admission, including when replaying a terminal original.
                if !peer || r.phase == Phase::Revoked {
                    return Err(Error::storage());
                }
                let resources = vec![r.owner_identity_id.clone(), self.actor.clone()];
                let matched = presented.as_ref() == Some(&r.hash);
                let facts = chart::GuardValues {
                    fact_pairing_peer: peer,
                    fact_pairing_match: matched,
                    fact_pairing_miss: !matched,
                    ..timing(at, r.expires_at)
                };
                let event = if facts.pairing_expired(Event::ContactPresentExpired) {
                    Event::ContactPresentExpired
                } else if matched {
                    Event::ContactPresentMatch
                } else {
                    Event::ContactPresentMiss
                };
                let result = decide(r.phase, event, &facts)?.map(|phase| {
                    r.phase = phase;
                    if phase == Phase::VerifiedNative {
                        r.verified_at = Some(at);
                        r.peer_credential = Some(self.credential.clone());
                    }
                    r
                });
                (
                    Operation::ContactPairingComplete {
                        request_id,
                        pairing_id,
                        challenge: String::new(),
                    },
                    resources,
                    result,
                )
            }
            Command::Revoke => {
                let mut r = directory.record(&pairing_id)?;
                let facts = chart::GuardValues {
                    fact_pairing_owner: r.owner_identity_id == self.actor,
                    ..Default::default()
                };
                r.phase = decide(r.phase, Event::ContactRevoke, &facts)??;
                (
                    Operation::ContactPairingRevoke {
                        request_id,
                        pairing_id,
                    },
                    vec![self.actor.clone(), r.peer_identity_id.clone()],
                    Ok(r),
                )
            }
        };
        Ok(Step {
            next: result.as_ref().ok().cloned(),
            saved: Saved {
                digest: self.digest.clone(),
                operation,
                resources,
                result: result.map(|r| Outcome::ContactPairing(r.into_pairing())),
                task_id: None,
                grant_id: None,
                conversation_id: None,
                participant: None,
                authority: "unbound".into(),
            },
        })
    }

    pub(crate) fn response(
        &self,
        step: &Step,
        vault: &Vault,
        deadline: &mut i64,
    ) -> Result<Result<Outcome>> {
        let mut answer = step.saved.result.clone();
        if let Ok(Outcome::ContactPairing(p)) = &mut answer {
            if matches!(self.command, Command::Start { .. }) {
                p.challenge = Some(challenge(
                    vault,
                    &self.credential,
                    &p.id,
                    &p.owner_identity_id,
                    &p.peer_identity_id,
                    p.expires_at,
                )?);
            }
            if p.state != OwnershipState::Expired && p.state != OwnershipState::Revoked {
                *deadline = (*deadline).min(p.expires_at);
            }
        }
        Ok(answer)
    }
}
/// Keep natural expiry with this response until the mounted read's epoch is checked.
/// A private presentation deadline only applies while the challenge is pending.
pub(crate) struct ContactRead {
    value: ContactState,
    valid_until: Option<i64>,
    challenge_until: i64,
}

impl ContactRead {
    pub(crate) fn disclose(mut self, at: i64) -> ContactState {
        if self.value.pairing_id.is_some() && self.valid_until.is_none_or(|until| at >= until) {
            self.value.ownership = OwnershipState::Revoked;
        } else if self.value.ownership == OwnershipState::Pending
            && timing(at, self.challenge_until).pairing_expired(Event::ContactPresentExpired)
        {
            self.value.ownership = OwnershipState::Expired;
        }
        self.value
    }
}

pub(crate) fn state(c: &Connection, actor: &Actor, peer: &str) -> Result<ContactRead> {
    authorize_peer(c, actor, peer)?;
    let Some(r) = bindings::installed(c)
        .ok_or_else(Error::storage)?
        .routing
        .latest_pairing(&actor.identity_id, peer)?
    else {
        return Ok(ContactRead {
            valid_until: None,
            challenge_until: 0,
            value: ContactState {
                peer_identity_id: peer.into(),
                ownership: OwnershipState::Unknown,
                pairing_id: None,
                verified_at: None,
                sms_consent: false,
            },
        });
    };
    let mut valid_until = current_grant(owner(c, &r).map(|a| a.expires_at))?;
    if let (Some(owner_expiry), Some(id)) = (valid_until, &r.peer_credential) {
        valid_until = current_grant(actor_from_connection(c, id).and_then(|a| {
            if a.identity_id != peer
                || !a.permits("resolve")
                || !a.permits_recipient(&actor.identity_id)
            {
                return Err(Error::forbidden());
            }
            Ok(a.expires_at.min(owner_expiry))
        }))?;
    }
    Ok(ContactRead {
        valid_until,
        challenge_until: r.expires_at,
        value: ContactState {
            peer_identity_id: peer.into(),
            ownership: ownership(r.phase),
            pairing_id: Some(r.id),
            verified_at: r.verified_at,
            sms_consent: false,
        },
    })
}

/// A temporarily unavailable directory cannot establish loss of access.
fn current_grant(result: Result<i64>) -> Result<Option<i64>> {
    match result {
        Err(e) if matches!(e.code.as_str(), "unauthorized" | "forbidden") => Ok(None),
        other => other.map(Some),
    }
}

#[test]
fn disclosure_checks_both_the_pairing_and_credential_deadlines() {
    let pending = |ownership| ContactRead {
        valid_until: Some(90),
        challenge_until: 80,
        value: ContactState {
            peer_identity_id: "peer".into(),
            pairing_id: Some("original".into()),
            ownership,
            verified_at: None,
            sms_consent: false,
        },
    };
    use OwnershipState::{Expired, Pending, Revoked, VerifiedNative};
    assert_eq!(pending(Pending).disclose(79).ownership, Pending);
    assert_eq!(pending(Pending).disclose(80).ownership, Expired);
    assert_eq!(
        pending(VerifiedNative).disclose(89).ownership,
        VerifiedNative
    );
    assert_eq!(pending(VerifiedNative).disclose(90).ownership, Revoked);
}

#[test]
fn unavailable_contact_authority_cannot_imply_revocation() {
    for error in [Error::unauthorized(), Error::forbidden()] {
        assert!(current_grant(Err(error)).unwrap().is_none());
    }
    for error in [Error::storage(), Error::new("authority-busy", "held")] {
        let code = error.code.clone();
        assert_eq!(current_grant(Err(error)).unwrap_err().code, code);
    }
}
