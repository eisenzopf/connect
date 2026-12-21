//! A room's first grant is a single addressed decision, including every
//! initial appearance. No separate participant, event or receipt INSERT.
use super::*;
use connect_protocol::conversations::{
    Conversation, ConversationPolicy, CreateRequest, Participant,
};
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Opening {
    tenant: i64,
    room: i64,
    principal: i64,
    pub issuer: String,
    pub id: String,
    digest: String,
    request: CreateRequest,
    pub conversation: Conversation,
    pub addresses: Vec<Address>,
    task: Option<String>,
    grant: Option<String>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Signed {
    pub opening: Opening,
    seal: [u8; 32],
}
pub(super) fn is_opening(body: &[u8]) -> bool {
    body.starts_with(b"{\"opening\":")
}
impl Opening {
    fn canonical(&self) -> Result<Vec<u8>> {
        let mut canonical = serde_json::to_value(("room-opening/v1", self)).map_err(storage)?;
        canonical.sort_all_objects();
        serde_json::to_vec(&canonical).map_err(storage)
    }
    fn seal(&self, w: &Durable) -> Result<[u8; 32]> {
        Ok(w.ids()
            .close_witness(&w.installation_id(), &self.canonical()?))
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        let v = &self.conversation;
        if self.room <= 0
            || self.principal <= 0
            || self.tenant <= 0
            || self.request.policy != v.policy
            || self.request.idle_close_secs != v.idle_close_secs
            || self.request.metadata != v.metadata
            || v.closed_at.is_some()
            || v.reason_code.is_some()
            || v.reason.is_some()
            || v.closed
            || v.revision != 0
            || self.request.tenant_id.as_deref() != Some(v.tenant_id.as_str())
            || v.participants.len() != self.addresses.len()
            || self.request.initial_participants.len() != self.addresses.len()
            || self.addresses.is_empty()
            || !self
                .addresses
                .iter()
                .any(|a| a.identity == self.issuer && a.principal == self.principal)
            || self
                .addresses
                .windows(2)
                .any(|p| p[0].principal >= p[1].principal)
        {
            return Err(Error::storage());
        }
        let mut identities = std::collections::HashSet::new();
        let mut ids = std::collections::HashSet::new();
        for a in &self.addresses {
            let participant = v
                .participants
                .iter()
                .find(|p| p.identity_id == a.identity && p.participant_id == a.participant)
                .ok_or_else(Error::storage)?;
            if a.epoch != 1
                || a.principal <= 0
                || !identities.insert(&a.identity)
                || !ids.insert(&a.participant)
                || !self
                    .request
                    .initial_participants
                    .iter()
                    .any(|p| p.identity_id == a.identity && p.role == participant.role)
            {
                return Err(Error::storage());
            }
        }
        Ok(Fact {
            tenant_k: self.tenant,
            actor_k: self.principal,
            conversation_k: Some(self.room),
            session_k: None,
            subject_kind: SUBJECT_MEMBERSHIP,
            subject_k: session_address(self.tenant, self.principal, &self.id),
            revision: Some(1),
            occurred_ms: v.opened_at.checked_mul(1000).ok_or_else(Error::storage)?,
            phase: Phase::Immediate {
                mutation_id: self.id.clone(),
                digest: hex::decode(&self.digest)
                    .map_err(storage)?
                    .try_into()
                    .map_err(storage)?,
            },
            body,
            deliveries: self.addresses.iter().map(Address::delivery).collect(),
        })
    }
    /// The seal proves which installation wrote this, not who issued it. Early
    /// replay publishes no room, so it asks only about the issuer.
    fn issued_by_its_principal(
        &self,
        identities: &crate::identity::directory::Directory,
    ) -> Result<()> {
        let issuer = identities.get(&self.issuer).map_err(storage)?;
        if issuer.keys != Some((self.tenant, self.principal))
            || issuer.tenant_id != self.conversation.tenant_id
        {
            return Err(Error::storage());
        }
        Ok(())
    }
    fn saved(&self) -> Saved {
        Saved {
            digest: self.digest.clone(),
            operation: Operation::Create {
                request_id: self.id.clone(),
                request: self.request.clone(),
            },
            resources: self.addresses.iter().map(|a| a.identity.clone()).collect(),
            result: Ok(Outcome::Conversation(self.conversation.clone())),
            task_id: self.task.clone(),
            grant_id: self.grant.clone(),
            conversation_id: Some(self.conversation.id.clone()),
            participant: self
                .addresses
                .iter()
                .find(|a| a.identity == self.issuer)
                .map(|a| (a.participant.clone(), a.epoch)),
            authority: "member".into(),
        }
    }
    pub(super) fn public_id(&self, actor: &Actor) -> Option<String> {
        (self.issuer == actor.identity_id && self.task.is_none()).then(|| self.id.clone())
    }
    fn install(
        self,
        s: &mut State,
        originals: &crate::operations::application::Originals,
    ) -> Result<()> {
        let cid = &self.conversation.id;
        let key = (self.issuer.clone(), self.id.clone());
        if s.adopted_openings.contains_key(&(
            self.conversation.tenant_id.clone(),
            key.0.clone(),
            key.1.clone(),
        )) || s.openings.contains_key(&key)
            || s.originals.contains_key(&key)
            || s.rooms.get(cid).is_some_and(|r| !r.members.is_empty())
        {
            return Err(Error::storage());
        }
        s.bind_room(
            cid,
            RoomInfo {
                tenant: self.conversation.tenant_id.clone(),
                key: self.room,
                policy: self.conversation.policy.as_str().into(),
                revision: self.conversation.revision,
                closed: false,
                created: self.conversation.opened_at,
                creator: Some(self.issuer.clone()),
                idle: self.conversation.idle_close_secs,
                metadata: self
                    .conversation
                    .metadata
                    .as_ref()
                    .map(crate::provisioning::canonical_json)
                    .transpose()?,
                closed_at: None,
                reason_code: None,
                reason: None,
                journal: true,
            },
        )?;
        let saved = Arc::new(self.saved());
        if self.task.is_none() {
            originals.install(crate::operations::application::Original {
                tenant: self.conversation.tenant_id.clone(),
                owner: self.issuer.clone(),
                id: self.id.clone(),
                at: self.conversation.opened_at,
                command: "create".into(),
                digest: self.digest,
                conversation: Some(cid.clone()),
                receipt: Some(saved.clone()),
                result: None,
            })?;
        }
        for p in self.conversation.participants {
            let m = MemberView {
                identity_id: p.identity_id.clone(),
                conversation_id: cid.clone(),
                participant_id: p.participant_id,
                membership_epoch: 1,
                active: true,
                kind: p.kind,
                role: p.role,
                removal_reason: None,
            };
            s.bind_participant(&m)?;
            s.rooms.entry(cid.clone()).or_default().members.insert(
                p.identity_id,
                Appearance {
                    member: m,
                    joined: self.conversation.opened_at,
                    removed: None,
                },
            );
        }
        s.openings.insert(key, saved);
        Ok(())
    }
}
pub(super) fn decode(e: &Entry) -> Result<Signed> {
    let env: Signed = serde_json::from_slice(&e.fact.body).map_err(storage)?;
    if env.opening.fact(e.fact.body.clone())? != e.fact {
        return Err(Error::storage());
    }
    Ok(env)
}
fn verified(
    e: &Entry,
    verifier: &connect_durable::InstallationVerifier,
) -> Result<Option<Opening>> {
    if !is_opening(&e.fact.body) {
        return Ok(None);
    }
    let env = decode(e)?;
    if !verifier.verify(&env.opening.canonical()?, &env.seal) {
        return Err(Error::storage());
    }
    Ok(Some(env.opening))
}
/// Start-up close-outs run before the room directory is installed. Name the
/// room from its signed opening when it has no parent row.
pub(crate) fn id_at(c: &Connection, address: i64) -> Result<Option<String>> {
    let journal: bool = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE name='durable_journal_facts')",
            [],
            |r| r.get(0),
        )
        .map_err(storage)?;
    if !journal {
        return Ok(None);
    }
    let Some(entry) =
        connect_durable::session_journal::room_opening_at(c, address).map_err(storage)?
    else {
        return Ok(None);
    };
    let verifier = connect_durable::installation_verifier(c).map_err(storage)?;
    Ok(verified(&entry, &verifier)?.map(|opening| opening.conversation.id))
}
/// Read-only replay runs before the room directory is installed. Verify the
/// signed opening and its issuer without publishing a room.
pub(crate) fn inspect(
    e: &Entry,
    verifier: &connect_durable::InstallationVerifier,
    identities: &crate::identity::directory::Directory,
    id: &str,
    tenant: &str,
) -> Result<bool> {
    let Some(v) = verified(e, verifier)? else {
        return Ok(false);
    };
    v.issued_by_its_principal(identities)?;
    Ok(v.conversation.id == id && v.conversation.tenant_id == tenant)
}
pub(super) fn fold(
    _c: &Connection,
    e: &Entry,
    w: &Durable,
    s: &mut State,
    originals: &crate::operations::application::Originals,
) -> Result<()> {
    let env = decode(e)?;
    let v = &env.opening;
    if v.seal(w)? != env.seal {
        return Err(Error::storage());
    }
    // `decode` proved that the issuer is one of these addresses, so checking
    // each of them also checks the issuer's keys and tenant.
    for a in &v.addresses {
        let person = originals.identities.get(&a.identity).map_err(storage)?;
        if person.keys != Some((v.tenant, a.principal))
            || person.tenant_id != v.conversation.tenant_id
        {
            return Err(Error::storage());
        }
    }
    opening_rule::restore(e)?;
    env.opening.install(s, originals)
}
/// Resolve the frozen creation target only. A different command reusing this
/// name still has to pass the operation namespace and receipt checks.
pub(crate) fn prior_address(
    index: &Index,
    tenant: &str,
    who: &str,
    id: &str,
) -> Result<Option<Option<String>>> {
    let state = index.0.read().map_err(storage)?;
    let key = (who.to_owned(), id.to_owned());
    if let Some(saved) = state.openings.get(&key) {
        return Ok(Some(saved.conversation_id.clone()));
    }
    Ok(state
        .adopted_openings
        .get(&(tenant.into(), key.0, key.1))
        .cloned())
}

pub(crate) fn open(
    _c: &Connection,
    store: &Store,
    index: Arc<Index>,
    actor: &Actor,
    operation: &Operation,
    cid: &str,
    digest: &str,
    context: Option<&crate::artifact_links::TaskLinkContext>,
) -> Result<OperationCommit> {
    let Operation::Create {
        request_id,
        request,
    } = operation
    else {
        return Err(Error::storage());
    };
    let owner = store.require_runtime_owner()?;
    let bound = owner.session_writer.get().ok_or_else(Error::storage)?;
    let writer = bound.durable.upgrade().ok_or_else(Error::storage)?;
    let originals = bound.originals.clone();
    let tenant_id = request.tenant_id.clone().ok_or_else(Error::storage)?;
    let at = now();
    let mut participants = Vec::new();
    let mut addresses = Vec::new();
    let mut tenant = None;
    let mut principal = None;
    for member in &request.initial_participants {
        let person = originals.identities.get(&member.identity_id)?;
        if person.revoked || person.tenant_id != tenant_id {
            return Err(Error::forbidden());
        }
        let identity = person.id;
        let (key, address) = person.keys.ok_or_else(Error::storage)?;
        if !actor.permits_recipient(&identity)
            || tenant.replace(key).is_some_and(|prior| prior != key)
        {
            return Err(Error::forbidden());
        }
        if identity == actor.identity_id {
            principal = Some(address);
        }
        let participant = format!("part_{}", uuid::Uuid::new_v4().simple());
        addresses.push(Address {
            principal: address,
            identity: identity.clone(),
            participant: participant.clone(),
            epoch: 1,
        });
        participants.push(Participant {
            identity_id: identity,
            participant_id: participant,
            kind: serde_json::from_value(serde_json::Value::String(person.kind))
                .map_err(storage)?,
            display_name: person.display_name,
            role: member.role.clone(),
        });
    }
    addresses.sort_unstable_by_key(|a| a.principal);
    if participants.len() != request.initial_participants.len() {
        return Err(Error::forbidden());
    }
    participants.sort_by(|a, b| a.participant_id.cmp(&b.participant_id));
    let tenant = tenant.ok_or_else(Error::storage)?;
    let principal = principal.ok_or_else(Error::forbidden)?;
    // The serialized application writer publishes the address and all
    // appearances only after committing the signed opening. Reserving a
    // number never exposes a room to snapshots or a retry.
    let room = {
        let mut state = index.0.write().map_err(storage)?;
        if state.rooms.contains_key(cid) {
            return Err(Error::forbidden());
        }
        state.address_high = state
            .address_high
            .checked_add(1)
            .ok_or_else(Error::storage)?;
        state.address_high
    };
    if request.policy == ConversationPolicy::Ephemeral {
        let idle = request
            .idle_close_secs
            .and_then(|v| i64::try_from(v).ok())
            .ok_or_else(Error::storage)?;
        store
            .authority_writer_boundary
            .schedule_idle(cid, at.saturating_add(idle))?;
    }
    let conversation = Conversation {
        id: cid.into(),
        tenant_id,
        policy: request.policy.clone(),
        idle_close_secs: request.idle_close_secs,
        metadata: request.metadata.clone(),
        participants,
        opened_at: at,
        revision: 0,
        closed: false,
        closed_at: None,
        reason_code: None,
        reason: None,
        receipt: context.is_none().then(|| {
            connect_protocol::transitions::MutationReceipt::committed(
                request_id.clone(),
                cid.into(),
            )
        }),
    };
    let opening = Opening {
        tenant,
        room,
        principal,
        issuer: actor.identity_id.clone(),
        id: request_id.clone(),
        request: request.clone(),
        digest: digest.into(),
        conversation: conversation.clone(),
        addresses,
        task: context.map(|t| t.task_id.clone()),
        grant: context.and_then(|t| t.grant_id.clone()),
    };
    let env = Signed {
        seal: opening.seal(&writer)?,
        opening,
    };
    let fact = env
        .opening
        .fact(serde_json::to_vec(&env).map_err(storage)?)?;
    let affected = env
        .opening
        .addresses
        .iter()
        .map(|a| a.participant.as_str())
        .collect::<Vec<_>>();
    store
        .authority_writer_boundary
        .stage_membership(cid, &affected)?;
    store.stage_application(fact, actor.expires_at, move |_| {
        let mut state = index.0.write().map_err(storage)?;
        env.opening.install(&mut state, &originals)
    })?;
    Ok(OperationCommit {
        outcome: Ok(Outcome::Conversation(conversation)),
        new_receipt: true,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn mounted_create_plan_adopts_old_addresses_and_uses_no_sql_for_new_names() {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&dir.path().join("adopt.sqlite3"), Default::default())
                .unwrap();
        let alice = store.create_identity("alice").unwrap().id;
        let bob = store.create_identity("bob").unwrap().id;
        let key = store
            .issue(&alice, crate::Scope::operator(), crate::now() + 600)
            .unwrap()
            .id;
        let request = CreateRequest::persistent(vec![bob.clone()]);
        let create = Operation::Create {
            request_id: "first".into(),
            request: request.clone(),
        };
        let Outcome::Conversation(original) = store.execute(&key, &create).unwrap() else {
            panic!()
        };
        let _writer = crate::artifacts::bind_test_writer(&store, &[&alice, &bob]);
        let mut c = store.connection().unwrap();
        let actor = crate::identity::actor_from_connection(&c, &key).unwrap();
        let index = index(&c).unwrap();
        assert_eq!(
            prior_address(&index, &original.tenant_id, &alice, "first").unwrap(),
            Some(Some(original.id.clone()))
        );
        thread_local! { static SQL: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }
        SQL.set(0);
        c.trace(Some(|_| SQL.set(SQL.get() + 1)));
        let (name, _) = crate::conversation_control::create_plan(
            &c,
            &actor,
            "second",
            &request,
            "candidate",
            &store,
        )
        .unwrap();
        c.trace(None);
        assert_eq!(name, "candidate");
        assert_eq!(SQL.get(), 0);
        drop(c);
        let Outcome::Conversation(replay) = store.execute(&key, &create).unwrap() else {
            panic!()
        };
        assert_eq!(original.id, replay.id);
    }

    #[test]
    fn installed_room_uses_one_membership_entry_and_replays_the_original_appearances() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::initialize_owned_for_test(
            &dir.path().join("state.sqlite3"),
            connect_protocol::Limits::default(),
        )
        .unwrap();
        let alice = store.create_identity("alice").unwrap().id;
        let bob = store.create_identity("bob").unwrap().id;
        let key = store
            .issue(&alice, crate::Scope::operator(), crate::now() + 600)
            .unwrap()
            .id;
        let _writer = crate::artifacts::bind_test_writer(&store, &[&alice, &bob]);
        let create = Operation::Create {
            request_id: "new-room".into(),
            request: CreateRequest::persistent(vec![bob.clone()]),
        };
        let Outcome::Conversation(v) =
            crate::append_budget::measure(&store, "room-open", (1, 1), || {
                store.execute(&key, &create)
            })
            .unwrap()
        else {
            panic!()
        };
        let Outcome::Conversation(replay) =
            crate::append_budget::measure(&store, "room-retry", (0, 0), || {
                store.execute(&key, &create)
            })
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(v, replay);
        assert_eq!(v.participants.len(), 2);
        let c = store.connection().unwrap();
        let counts:(i64,i64,i64)=c.query_row("SELECT
            (SELECT count(*) FROM main.participants WHERE conversation_id=?1),
            (SELECT count(*) FROM durable_journal_facts WHERE subject_kind=26 AND mutation_id='new-room'),
            (SELECT count(*) FROM durable_journal_deliveries d JOIN durable_journal_facts f ON d.seq=f.seq
                WHERE f.subject_kind=26 AND f.mutation_id='new-room')",[&v.id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
        assert_eq!(counts, (0, 1, 2));
        assert_eq!(
            c.query_row(
                "SELECT count(*) FROM main.conversations WHERE id=?1",
                [&v.id],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            0
        );
        let address = room(&c, &v.id).unwrap().key;
        assert_eq!(
            crate::runtime_journal::conversation_id_in(&c, address)
                .unwrap()
                .as_deref(),
            Some(v.id.as_str())
        );
        assert_eq!(
            crate::conversation_control::view(
                &c,
                &crate::identity::actor_from_connection(&c, &key).unwrap(),
                &v.id
            )
            .unwrap()
            .participants,
            v.participants
        );
        drop(c);
        let altered = Operation::Create {
            request_id: "new-room".into(),
            request: CreateRequest::persistent(vec![]),
        };
        assert!(store.execute(&key, &altered).is_err());
    }
}
