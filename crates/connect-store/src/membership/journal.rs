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
pub(crate) use admin::AdminGrant;
mod command;
mod opening;
pub(crate) use opening::open;
mod events;
pub(crate) mod parent_schema;
mod projections;
mod roles;
pub(crate) use command::stage;
pub(crate) use events::{event, facts};
pub(crate) use projections::{register, register_bindings};
pub(crate) use roles::{prepare_roles, RoleChange};

fn storage<T>(_: T) -> Error {
    Error::storage()
}

#[derive(Default)]
pub(crate) struct Index(RwLock<State>);
#[derive(Default)]
struct State {
    participants: HashMap<String, (String, String)>,
    rooms: HashMap<String, Room>,
    originals: HashMap<(String, String), Arc<Decision>>,
    openings: HashMap<(String, String), Arc<Saved>>,
    invitation_high: i64,
}
#[derive(Default)]
struct Room {
    // Only journaled increases are additive. A close advances a separate
    // revision and the old provisioning row is not advanced by grant turns.
    advances: u64,
    members: BTreeMap<String, Appearance>,
    invites: BTreeMap<String, Invite>,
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
#[derive(Clone, Serialize, Deserialize)]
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
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Share {
    id: String,
    owner: String,
    provenance: String,
    created: i64,
    revoked: Option<String>,
    targets: Vec<Address>,
    sources: Vec<ContentRef>,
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

pub(crate) fn index(c: &Connection) -> Option<Arc<Index>> {
    let owner = crate::authority_facts::active_owner(c)?;
    let grants = owner.session_writer.get()?.grants.clone();
    crate::authority_facts::used_process_state();
    Some(grants)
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
        if opening::is_opening(&entry.fact.body) {
            return opening::decode(entry).map(|_| ());
        }
        decode(entry).map(|_| ())
    }
}
impl Room {
    fn share(&mut self, share: Share) -> Result<()> {
        let new = share.revoked.is_none();
        if new && self.shares.contains_key(&share.id) {
            return Err(Error::storage());
        }
        let was_active = self
            .shares
            .get(&share.id)
            .is_some_and(|s| s.revoked.is_none());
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
            for inv in &v.delta.invites {
                if inv.state == "pending" {
                    if inv.sequence <= self.invitation_high {
                        return Err(Error::storage());
                    }
                    self.invitation_high = inv.sequence;
                }
                room.invites.insert(inv.id.clone(), inv.clone());
            }
            if let Some(share) = &v.delta.share {
                room.share(share.clone())?;
            }
            room.advances = room.advances.checked_add(1).ok_or_else(Error::storage)?;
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
        state.invitation_high = c
            .query_row(
                "SELECT COALESCE(MAX(sequence),0) FROM main.membership_invitations",
                [],
                |row| row.get(0),
            )
            .map_err(storage)?;
        // Import each exact historical tuple, never the Cartesian product
        // of an older sharing record's source and participant sets.
        let mut statement=c.prepare("SELECT x.conversation_id,x.kind,x.source_id,x.participant_id,x.membership_epoch,x.sharing_id
            FROM main.history_share_items x JOIN main.history_shares s
            ON s.id=x.sharing_id AND s.conversation_id=x.conversation_id AND s.active=1").map_err(storage)?;
        let mut rows = statement.query([]).map_err(storage)?;
        while let Some(row) = rows.next().map_err(storage)? {
            let room = state.rooms.entry(row.get(0).map_err(storage)?).or_default();
            let key = (
                row.get(1).map_err(storage)?,
                row.get(2).map_err(storage)?,
                row.get(3).map_err(storage)?,
                row.get(4).map_err(storage)?,
            );
            room.inherited
                .entry(key)
                .or_default()
                .push(row.get(5).map_err(storage)?);
        }
        drop(rows);
        drop(statement);
        let mut cursor = 0;
        let mut roles = roles::Replay::default();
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
                if entry.fact.subject_kind == connect_durable::session_journal::SUBJECT_PROVISIONING
                {
                    if let Some(admin) = crate::provisioning::journal::grants(&entry, writer)? {
                        admin.apply(&mut state)?;
                    }
                }
                if entry.fact.subject_kind != SUBJECT_MEMBERSHIP {
                    continue;
                }
                if opening::is_opening(&entry.fact.body) {
                    opening::fold(c, &entry, writer, &mut state, originals)?;
                    continue;
                }
                let env = decode(&entry)?;
                if env.seal != env.decision.seal(writer)? {
                    return Err(Error::storage());
                }
                for (i, row) in facts(entry.fact)?.into_iter().enumerate().skip(1) {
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
    let member = index
        .0
        .read()
        .map_err(storage)?
        .rooms
        .get(cid)
        .and_then(|room| room.members.get(who))
        .map(|a| a.member.clone());
    let Some(m) = member else { return Ok(None) };
    if (active && !m.active)
        || !c
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM identities i
        JOIN conversations v ON v.tenant_id=i.tenant_id WHERE i.id=?1 AND v.id=?2 AND i.revoked=0)",
                params![who, cid],
                |r| r.get::<_, bool>(0),
            )
            .map_err(storage)?
    {
        return Err(Error::forbidden());
    }
    Ok(Some(m))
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

/// One bounded identity lookup for the provisioned baseline and all admitted
/// appearances. A later grant always shadows its own older baseline row.
/// Only changed identity IDs are bound, no bodies or query results are cached.
pub(crate) fn active(c: &Connection, cid: &str) -> Result<Option<Vec<(MemberView, i64)>>> {
    let Some(index) = index(c) else {
        return Ok(None);
    };
    let changes = index
        .0
        .read()
        .map_err(storage)?
        .rooms
        .get(cid)
        .map(|r| {
            r.members
                .iter()
                .map(|(id, row)| (id.clone(), row.member.clone()))
                .collect::<BTreeMap<_, _>>()
        })
        .unwrap_or_default();
    let added = changes
        .iter()
        .filter(|(_, m)| m.active)
        .map(|(id, _)| id.as_str())
        .collect::<Vec<_>>();
    let names = serde_json::to_string(&added).map_err(storage)?;
    let rows=crate::authority_facts::all(c,"SELECT p.identity_id,p.participant_id,p.kind,p.role,p.membership_epoch,i.durable_principal_k
        FROM main.participants p JOIN identities i ON i.id=p.identity_id AND i.tenant_id=p.tenant_id AND i.revoked=0
        WHERE p.conversation_id=?1 AND p.active=1
        UNION ALL SELECT i.id,NULL,NULL,NULL,NULL,i.durable_principal_k FROM json_each(?2) a
        JOIN identities i ON i.id=a.value AND i.revoked=0 JOIN conversations v ON v.id=?1 AND v.tenant_id=i.tenant_id",
        params![cid,names],|r|Ok((r.get::<_,String>(0)?,r.get::<_,Option<String>>(1)?,r.get::<_,Option<String>>(2)?,
            r.get::<_,Option<String>>(3)?,r.get::<_,Option<u64>>(4)?,r.get::<_,i64>(5)?)))?;
    let mut result = Vec::with_capacity(rows.len());
    for (identity, pid, kind, role, epoch, principal) in rows {
        let m = if let Some(participant_id) = pid {
            if changes.contains_key(&identity) {
                continue;
            }
            MemberView {
                participant_id,
                conversation_id: cid.into(),
                identity_id: identity,
                active: true,
                removal_reason: None,
                role: role.ok_or_else(Error::storage)?,
                membership_epoch: epoch.ok_or_else(Error::storage)?,
                kind: serde_json::from_value(serde_json::Value::String(
                    kind.ok_or_else(Error::storage)?,
                ))
                .map_err(storage)?,
            }
        } else {
            changes.get(&identity).cloned().ok_or_else(Error::storage)?
        };
        if !m.active || m.membership_epoch == 0 || principal <= 0 {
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
        for name in ["a", "a", "b"] {
            let mut grant = share(name, 1);
            grant.revoked = Some("issuer".into());
            room.share(grant).unwrap();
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
