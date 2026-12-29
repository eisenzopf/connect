//! The installed writer owns the conversation grant projection. An operation
//! records only its change, the exact appearance ceiling and the original
//! result. A retry reauthorizes the original before disclosing any outcome.
use super::*;
use crate::operations::{receipts::Saved, OperationCommit};
use connect_durable::{
    movement_ledger::session_address,
    session_journal::{
        membership_recovery, Delivery, Entry, Fact, Phase, SUBJECT_MEMBERSHIP, SUBJECT_ROLE_CHANGE,
    },
    Durable,
};
use connect_protocol::{Operation, Outcome};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, RwLock},
};
mod admin;
mod directory;
mod lookup;
#[cfg(test)]
mod resident_tests;
pub(crate) use admin::AdminGrant;
pub(crate) use directory::{
    address_high, address_id, address_key, appearance, current_epoch, idle_page, participant, room,
    room_page, roster, session_history, RoomInfo,
};
mod command;
mod history_rule;
pub(crate) mod idle;
pub(crate) mod idle_rule;
mod invitation_rule;
pub(crate) mod member_rule;
pub(crate) mod opening;
pub(crate) use opening::prior_address;
pub(crate) mod opening_rule;
pub(crate) use opening::open;
mod events;
pub(crate) mod parent_schema;
mod projections;
mod roles;
pub(crate) use command::stage;
pub(crate) use events::{event, prepared};
pub(crate) use projections::{register, register_bindings};
pub(crate) use roles::{prepare_roles, RoleChange};

fn storage<T>(_: T) -> Error {
    Error::storage()
}

#[derive(Default)]
pub(crate) struct Index(RwLock<State>);
#[derive(Default)]
struct State {
    /// Journal handoffs as builds did before notices named invitations.
    #[cfg(test)]
    unnamed_cancellations: bool,
    // Address order is also the high-water mark of a list cursor. Failed
    // reservations may leave a gap, but a published address is never reused.
    address_high: i64,
    by_address: BTreeMap<i64, String>,
    by_member: HashMap<String, std::collections::BTreeSet<i64>>,
    participants: HashMap<String, (String, String)>,
    rooms: HashMap<String, Room>,
    originals: HashMap<(String, String), Arc<Decision>>,
    openings: HashMap<(String, String), Arc<Saved>>,
    // Only the cold-start binding of a pre-journal Create belongs here.
    // Its result and current disclosure authority are checked separately.
    adopted_openings: HashMap<(String, String, String), Option<String>>,
    // Only prior membership control origins. New mutations live in originals.
    adopted_origins: HashMap<(String, String), Option<(String, String, u64)>>,
    invitation_high: i64,
    by_invitee: HashMap<String, BTreeMap<i64, (String, String)>>,
    by_inviter: HashMap<String, BTreeMap<i64, (String, String)>>,
}
#[derive(Default)]
struct Room {
    parent: Option<RoomInfo>,
    // Only journaled increases are additive. A close advances a separate
    // revision and the old provisioning row is not advanced by grant turns.
    advances: u64,
    idle_close: Option<(i64, [u8; 32])>,
    members: BTreeMap<String, Appearance>,
    invites: BTreeMap<String, Invite>,
    pending: BTreeMap<i64, String>,
    adopted: HashMap<String, lookup::Adopted>,
    shares: BTreeMap<String, Share>,
    // Exact authorization lookup. Several distinct shares can name a source.
    grants: HashMap<(String, String, String, u64), usize>,
    inherited: HashMap<(String, String, String, u64), Vec<String>>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Appearance {
    member: MemberView,
    joined: i64,
    removed: Option<i64>,
}
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Invite {
    sequence: i64,
    id: String,
    identity: String,
    inviter: String,
    kind: String,
    role: String,
    expires: i64,
    created: i64,
    state: String,
    joined: Option<u64>,
}
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Share {
    id: String,
    owner: String,
    provenance: String,
    created: i64,
    revoked: Option<String>,
    targets: Vec<Address>,
    sources: Vec<ContentRef>,
    // Captured under the same authority as the grant. Never consult newer
    // resource versions when replaying an old history notice.
    versions: Vec<u64>,
}
fn valid_versions(share: &Share) -> bool {
    share.sources.len() == share.versions.len()
        && share.sources.iter().zip(&share.versions).all(|(s, v)| {
            (*v != 0 || s.kind == ContentKind::Session) && *v <= 9_007_199_254_740_991
        })
}
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Address {
    principal: i64,
    identity: String,
    participant: String,
    epoch: u64,
}
impl Address {
    fn matches(&self, m: &MemberView) -> bool {
        m.active
            && self.identity == m.identity_id
            && self.participant == m.participant_id
            && self.epoch == m.membership_epoch
    }
    fn delivery(&self) -> Delivery {
        Delivery {
            recipient_k: self.principal,
            membership_epoch: Some(self.epoch as i64),
            projection: 1,
        }
    }
}

#[derive(Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Delta {
    member: Option<Appearance>,
    invites: Vec<Invite>,
    share: Option<Share>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Decision {
    tenant: i64,
    tenant_id: String,
    conversation: i64,
    principal: i64,
    issuer: String,
    request: MembershipRequest,
    digest: String,
    at: i64,
    resources: Vec<String>,
    authority: String,
    origin: Option<(String, u64)>,
    task: Option<String>,
    grant: Option<String>,
    result: Result<MembershipOutcome>,
    delta: Delta,
    addresses: Vec<Address>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    decision: Decision,
    seal: [u8; 32],
}

#[cfg(test)]
pub(crate) fn close_for_test(c: &Connection, cid: &str) {
    let installed = index(c).unwrap();
    let mut state = installed.0.write().unwrap();
    let room = state.rooms.get_mut(cid).unwrap().parent.as_mut().unwrap();
    room.closed = true;
    room.closed_at = Some(crate::now());
}

#[cfg(test)]
pub(crate) fn withdraw_for_test(c: &Connection, cid: &str, id: &str) {
    index(c)
        .unwrap()
        .0
        .write()
        .unwrap()
        .rooms
        .get_mut(cid)
        .unwrap()
        .members
        .get_mut(id)
        .unwrap()
        .member
        .active = false;
}
pub(crate) fn index(c: &Connection) -> Option<Arc<Index>> {
    let owner = crate::authority_facts::active_owner(c)?;
    let grants = owner.session_writer.get()?.grants.clone();
    crate::authority_facts::used_process_state();
    Some(grants)
}
/// Live adapters must never authorize from provisioning rows if their
/// installed writer is absent. Resolve the same owner as the authority guard.
pub(crate) fn resident(c: &Connection) -> Result<Arc<Index>> {
    index(c).ok_or_else(Error::storage)
}
pub(crate) fn revision(c: &Connection, cid: &str, base: u64) -> Result<u64> {
    let Some(index) = index(c) else {
        return Ok(base);
    };
    let state = index.0.read().map_err(storage)?;
    base.checked_add(state.rooms.get(cid).map_or(0, |room| room.advances))
        .filter(|rev| *rev <= 9_007_199_254_740_991)
        .ok_or_else(Error::storage)
}
pub(crate) fn saved(c: &Connection, owner: &str, id: &str) -> Result<Option<Saved>> {
    let Some(index) = index(c) else {
        return Ok(None);
    };
    let state = index.0.read().map_err(storage)?;
    let key = (owner.to_owned(), id.to_owned());
    Ok(state
        .originals
        .get(&key)
        .map(|v| v.saved())
        .or_else(|| state.openings.get(&key).map(|r| (**r).clone())))
}

impl Decision {
    fn saved(&self) -> Saved {
        Saved {
            digest: self.digest.clone(),
            operation: Operation::Membership {
                request: self.request.clone(),
            },
            resources: self.resources.clone(),
            result: self.result.clone().map(Outcome::Membership),
            task_id: self.task.clone(),
            grant_id: self.grant.clone(),
            conversation_id: Some(self.request.conversation_id.clone()),
            participant: self.origin.clone(),
            authority: self.authority.clone(),
        }
    }
    fn seal(&self, writer: &Durable) -> Result<[u8; 32]> {
        let bytes = serde_json::to_vec(&("membership/v1", self)).map_err(storage)?;
        Ok(writer
            .ids()
            .close_witness(&writer.installation_id(), &bytes))
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        let id = &self.request.operation_id;
        let digest = hex::decode(&self.digest)
            .map_err(storage)?
            .try_into()
            .map_err(storage)?;
        let deliveries = self.addresses.iter().map(Address::delivery).collect();
        Ok(Fact {
            tenant_k: self.tenant,
            conversation_k: Some(self.conversation),
            session_k: None,
            subject_kind: SUBJECT_MEMBERSHIP,
            subject_k: session_address(self.tenant, self.principal, id),
            revision: Some(
                i64::try_from(self.request.expected_revision)
                    .map_err(storage)?
                    .checked_add(1)
                    .ok_or_else(Error::storage)?,
            ),
            actor_k: self.principal,
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            phase: Phase::Immediate {
                mutation_id: id.clone(),
                digest,
            },
            body,
            deliveries,
        })
    }
}

fn decode(entry: &Entry) -> Result<Envelope> {
    let env: Envelope = serde_json::from_slice(&entry.fact.body).map_err(storage)?;
    if env.decision.fact(entry.fact.body.clone())? != entry.fact {
        return Err(Error::storage());
    }
    Ok(env)
}
impl Store {
    pub fn check_membership_entry(entry: &Entry) -> Result<()> {
        if entry.fact.is_idle_close() {
            return idle::decode(entry).map(|_| ());
        }
        if opening::is_opening(&entry.fact.body) {
            return opening::decode(entry).map(|_| ());
        }
        decode(entry).map(|_| ())
    }
}
impl Room {
    fn share(&mut self, share: Share) -> Result<()> {
        let new = share.revoked.is_none();
        let prior = self.share_record(&share.id).ok();
        match (new, prior) {
            (true, None) => (),
            (false, Some(active)) if history_rule::matches_grant(active, &share) => (),
            _ => return Err(Error::storage()),
        }
        // An adopted grant is tracked by its immutable inherited references.
        // Withdrawing it must not decrement a separate, later explicit grant.
        let was_active = !new && self.shares.contains_key(&share.id);
        for target in &share.targets {
            for source in &share.sources {
                let key = (
                    source.kind.as_str().to_owned(),
                    source.id.clone(),
                    target.participant.clone(),
                    target.epoch,
                );
                if new {
                    *self.grants.entry(key).or_default() += 1;
                } else if was_active {
                    let count = self.grants.get_mut(&key).ok_or_else(Error::storage)?;
                    *count = count.checked_sub(1).ok_or_else(Error::storage)?;
                    if *count == 0 {
                        self.grants.remove(&key);
                    }
                }
            }
        }
        self.shares.insert(share.id.clone(), share);
        Ok(())
    }
}
impl State {
    fn bind_room(&mut self, cid: &str, info: RoomInfo) -> Result<()> {
        if info.key <= 0
            || self.by_address.contains_key(&info.key)
            || self
                .rooms
                .get(cid)
                .is_some_and(|room| room.parent.is_some())
        {
            return Err(Error::storage());
        }
        self.address_high = self.address_high.max(info.key);
        self.by_address.insert(info.key, cid.to_owned());
        self.rooms.entry(cid.to_owned()).or_default().parent = Some(info);
        Ok(())
    }
    fn bind_participant(&mut self, m: &MemberView) -> Result<()> {
        let address = (m.conversation_id.clone(), m.identity_id.clone());
        if m.membership_epoch == 0
            || m.participant_id.is_empty()
            || self
                .rooms
                .get(&m.conversation_id)
                .and_then(|r| r.members.get(&m.identity_id))
                .is_some_and(|old| old.member.participant_id != m.participant_id)
            || self
                .participants
                .get(&m.participant_id)
                .is_some_and(|old| old != &address)
        {
            return Err(Error::storage());
        }
        if let Some(parent) = self
            .rooms
            .get(&m.conversation_id)
            .and_then(|room| room.parent.as_ref())
        {
            self.by_member
                .entry(m.identity_id.clone())
                .or_default()
                .insert(parent.key);
        }
        self.participants.insert(m.participant_id.clone(), address);
        Ok(())
    }
    fn install(
        &mut self,
        v: Decision,
        originals: &crate::operations::application::Originals,
    ) -> Result<()> {
        let key = (v.issuer.clone(), v.request.operation_id.clone());
        if self.originals.contains_key(&key) || self.openings.contains_key(&key) {
            return Err(Error::storage());
        }
        if v.result.is_ok() {
            if let Some(a) = &v.delta.member {
                self.bind_participant(&a.member)?;
            }
            let room = self
                .rooms
                .entry(v.request.conversation_id.clone())
                .or_default();
            if let Some(appearance) = &v.delta.member {
                let m = &appearance.member;
                if m.conversation_id != v.request.conversation_id || m.membership_epoch == 0 {
                    return Err(Error::storage());
                }
                if let Some(old) = room.members.get(&m.identity_id) {
                    let rejoined = !old.member.active && m.active;
                    if m.participant_id != old.member.participant_id
                        || m.membership_epoch != old.member.membership_epoch + u64::from(rejoined)
                    {
                        return Err(Error::storage());
                    }
                }
                room.members
                    .insert(m.identity_id.clone(), appearance.clone());
            }
            if let Some(share) = &v.delta.share {
                room.share(share.clone())?;
            }
            room.advances = room.advances.checked_add(1).ok_or_else(Error::storage)?;
            for inv in &v.delta.invites {
                if inv.state == "pending" {
                    if inv.sequence <= self.invitation_high {
                        return Err(Error::storage());
                    }
                    self.invitation_high = inv.sequence;
                }
                self.install_invite(&v.request.conversation_id, inv.clone())?;
            }
        } else if !v.addresses.is_empty() {
            return Err(Error::storage());
        }
        if v.task.is_none() {
            originals.install(crate::operations::application::Original {
                tenant: v.tenant_id.clone(),
                owner: v.issuer.clone(),
                id: v.request.operation_id.clone(),
                at: v.at,
                command: v.request.required_scope().into(),
                digest: v.digest.clone(),
                conversation: Some(v.request.conversation_id.clone()),
                result: None,
                receipt: Some(Arc::new(v.saved())),
            })?;
        }
        self.originals.insert(key, Arc::new(v));
        Ok(())
    }
}
impl Index {
    /// Check the tenant and close marker together without cloning metadata
    /// or scanning the historical conversation view.
    pub(crate) fn require_open_room(&self, cid: &str, tenant: &str) -> Result<()> {
        let state = self.0.read().map_err(storage)?;
        let room = state.rooms.get(cid).ok_or_else(Error::forbidden)?;
        let parent = room.parent.as_ref().ok_or_else(Error::storage)?;
        if parent.closed || parent.tenant != tenant {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    /// A retired appearance may still have a physical connection to fence.
    /// Rejoining raises the epoch, but cannot transfer its participant ID
    /// to a different room or principal.
    pub(crate) fn connection_fence_room(
        &self,
        participant: &str,
        identity: &str,
        epoch: u64,
    ) -> Result<Option<String>> {
        let state = self.0.read().map_err(storage)?;
        let Some((room, issuer)) = state.participants.get(participant) else {
            return Ok(None);
        };
        let member = &state
            .rooms
            .get(room)
            .and_then(|r| r.members.get(issuer))
            .ok_or_else(Error::storage)?
            .member;
        if issuer != identity
            || member.participant_id != participant
            || member.identity_id != identity
            || member.conversation_id != *room
            || epoch == 0
            || epoch > member.membership_epoch
        {
            return Err(Error::storage());
        }
        Ok(Some(room.clone()))
    }

    pub(crate) fn recover(
        c: &Connection,
        writer: &Durable,
        originals: &crate::operations::application::Originals,
    ) -> Result<Arc<Self>> {
        let mut state = State::default();
        directory::bootstrap(c, &mut state)?;
        lookup::bootstrap(c, &mut state)?;
        let mut cursor = 0;
        let mut roles = roles::Replay::default();
        let mut closed = HashMap::new();
        let mut notices = std::collections::VecDeque::new();
        loop {
            let page = membership_recovery(c, cursor).map_err(storage)?;
            if page.is_empty() {
                break;
            }
            for entry in page {
                cursor = entry.seq;
                if let Some((expected, fact)) = notices.pop_front() {
                    if expected != entry.seq || fact != entry.fact {
                        return Err(Error::storage());
                    }
                    continue;
                }
                if entry.fact.subject_kind
                    == connect_durable::session_journal::SUBJECT_HISTORY_SOURCE
                {
                    return Err(Error::storage());
                }
                roles.observe(&entry, writer, &mut state)?;
                if entry.fact.subject_kind
                    == connect_durable::session_journal::SUBJECT_CONVERSATION_CLOSE
                {
                    let at = entry
                        .fact
                        .sealed_close_revision(writer)
                        .ok_or_else(Error::storage)?;
                    let key = (entry.fact.tenant_k, entry.fact.subject_k);
                    if closed.insert(key, at).is_some() {
                        return Err(Error::storage());
                    }
                    continue;
                }
                if entry.fact.subject_kind == connect_durable::session_journal::SUBJECT_PROVISIONING
                {
                    if let Some(admin) = crate::provisioning::journal::grants(&entry, writer)? {
                        admin.apply(&mut state)?;
                    }
                }
                if entry.fact.subject_kind != SUBJECT_MEMBERSHIP {
                    continue;
                }
                if entry.fact.is_idle_close() {
                    idle::restore(&entry, writer, &mut state, originals)?;
                    continue;
                }
                if opening::is_opening(&entry.fact.body) {
                    opening::fold(c, &entry, writer, &mut state, originals)?;
                    continue;
                }
                let env = decode(&entry)?;
                let close = closed
                    .get(&(env.decision.tenant, env.decision.conversation))
                    .copied();
                member_rule::restore(&entry, &env, &state, writer, &originals.identities, close)?;
                history_rule::restore(&entry, &env, &state, writer, &originals.identities, close)?;
                let mut group = vec![entry.fact];
                events::extend_history(&mut group, &env.decision)?;
                for (i, row) in group.into_iter().enumerate().skip(1) {
                    notices.push_back((
                        cursor.checked_add(i as i64).ok_or_else(Error::storage)?,
                        row,
                    ));
                }
                state.install(env.decision, originals)?;
            }
        }
        if !notices.is_empty() {
            return Err(Error::storage());
        }
        roles.complete()?;
        Ok(Arc::new(Self(RwLock::new(state))))
    }
}

// A provisioned identity can be revoked independently of its last participant
// turn. The authority writer fences and rechecks the identity while the Rust
// owner supplies the exact appearance and membership epoch.
pub(crate) fn changed_member(
    c: &Connection,
    cid: &str,
    who: &str,
    active: bool,
) -> Result<Option<MemberView>> {
    let Some(index) = index(c) else {
        return Ok(None);
    };
    let (m, tenant) = {
        let state = index.0.read().map_err(storage)?;
        let row = state.rooms.get(cid).ok_or_else(Error::forbidden)?;
        let member = row.members.get(who).ok_or_else(Error::forbidden)?;
        (
            member.member.clone(),
            row.parent
                .as_ref()
                .ok_or_else(Error::storage)?
                .tenant
                .clone(),
        )
    };
    let person = crate::identity::directory::lookup(c, who)?;
    if (active && !m.active) || person.revoked || person.tenant_id != tenant {
        return Err(Error::forbidden());
    }
    Ok(Some(m))
}
/// A terminal Record may refer to a departed appearance. Its original
/// epoch must be attributable to this room even after a later readmission.
pub(crate) fn validate_record_epochs(
    c: &Connection,
    cid: &str,
    tenant: &str,
    epochs: &[crate::records::RecordSourceEpoch],
) -> Result<()> {
    let index = index(c).ok_or_else(Error::storage)?;
    let state = index.0.read().map_err(storage)?;
    let room = state.rooms.get(cid).ok_or_else(Error::forbidden)?;
    if room.parent.as_ref().is_none_or(|r| r.tenant != tenant) {
        return Err(Error::forbidden());
    }
    for epoch in epochs {
        let pid = &epoch.participant_id;
        let (_, who) = state
            .participants
            .get(pid)
            .filter(|(id, _)| id == cid)
            .ok_or_else(Error::forbidden)?;
        let current = &room.members.get(who).ok_or_else(Error::forbidden)?.member;
        if current.participant_id != *pid
            || epoch.membership_epoch == 0
            || epoch.membership_epoch > current.membership_epoch
        {
            return Err(Error::forbidden());
        }
    }
    Ok(())
}
pub(crate) fn shared(c: &Connection, m: &MemberView, kind: ContentKind, id: &str) -> Result<bool> {
    if !m.active {
        return Ok(false);
    }
    let Some(index) = index(c) else {
        return Ok(false);
    };
    let state = index.0.read().map_err(storage)?;
    let key = (
        kind.as_str().into(),
        id.into(),
        m.participant_id.clone(),
        m.membership_epoch,
    );
    Ok(state.rooms.get(&m.conversation_id).is_some_and(|room| {
        room.grants.contains_key(&key)
            || room.inherited.get(&key).is_some_and(|names| {
                names.iter().any(|name| {
                    room.shares
                        .get(name)
                        .is_none_or(|share| share.revoked.is_none())
                })
            })
    }))
}

/// Resolve active appearances in the same principal order as durable delivery.
pub(crate) fn active(c: &Connection, cid: &str) -> Result<Option<Vec<(MemberView, i64)>>> {
    if index(c).is_none() {
        return Ok(None);
    }
    let tenant = match room(c, cid) {
        Ok(row) => row.tenant,
        Err(e) if e.code == "forbidden" => return Ok(Some(Vec::new())),
        Err(e) => return Err(e),
    };
    let mut result = Vec::new();
    for m in roster(c, cid, usize::MAX)? {
        let person = crate::identity::directory::lookup(c, &m.identity_id)?;
        if person.revoked || person.tenant_id != tenant {
            continue;
        }
        let (_, principal) = person.keys.ok_or_else(Error::storage)?;
        if m.membership_epoch == 0 || principal <= 0 {
            return Err(Error::storage());
        }
        result.push((m, principal));
    }
    result.sort_by_key(|(_, k)| *k);
    if result.windows(2).any(|pair| pair[0].1 == pair[1].1) {
        return Err(Error::storage());
    }
    Ok(Some(result))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn share(id: &str, epoch: u64) -> Share {
        Share {
            id: id.into(),
            owner: "issuer".into(),
            created: 30,
            revoked: None,
            provenance: "consent".into(),
            targets: vec![Address {
                principal: 9007199254741021,
                identity: "recipient".into(),
                participant: "appearance".into(),
                epoch,
            }],
            sources: vec![ContentRef {
                kind: ContentKind::Message,
                id: "private".into(),
            }],
            versions: vec![1],
        }
    }
    #[test]
    fn independent_consent_and_epochs_survive_one_revocation() {
        let mut room = Room::default();
        let key = |epoch| {
            (
                "message".to_owned(),
                "private".to_owned(),
                "appearance".to_owned(),
                epoch,
            )
        };
        room.share(share("a", 1)).unwrap();
        room.share(share("b", 1)).unwrap();
        assert_eq!(room.grants.get(&key(1)), Some(&2));
        assert!(!room.grants.contains_key(&key(2)));
        room.share(share("c", 2)).unwrap();
        let mut wrong = share("missing", 1);
        wrong.revoked = Some("issuer".into());
        assert!(room.share(wrong).is_err());
        let mut crossed = share("a", 2);
        crossed.revoked = Some("issuer".into());
        assert!(room.share(crossed).is_err());
        assert_eq!(room.grants.get(&key(1)), Some(&2));
        for name in ["a", "b"] {
            let mut grant = share(name, 1);
            grant.revoked = Some("issuer".into());
            room.share(grant.clone()).unwrap();
            assert!(room.share(grant).is_err());
        }
        assert!(!room.grants.contains_key(&key(1)));
        assert_eq!(room.grants.get(&key(2)), Some(&1));
        assert!(room.share(share("a", 1)).is_err());
    }

    #[test]
    fn old_delivery_cannot_describe_a_new_or_inactive_appearance() {
        let target = share("a", 1).targets.remove(0);
        let mut current = MemberView {
            participant_id: "appearance".into(),
            identity_id: "recipient".into(),
            conversation_id: "room".into(),
            membership_epoch: 1,
            active: true,
            removal_reason: None,
            kind: connect_protocol::provisioning::IdentityKind::Human,
            role: "observer".into(),
        };
        assert!(target.matches(&current));
        current.active = false;
        assert!(!target.matches(&current));
        current.active = true;
        current.membership_epoch = 2;
        assert!(!target.matches(&current));
        assert_eq!(target.delivery().membership_epoch, Some(1));
        assert_eq!(target.delivery().recipient_k, 9007199254741021);
    }
}
