//! Private selections for voice legs. A receipt authorizes no provider work.
//! Use the encrypted provider journal and the same insertion order as native
//! deliveries without inventing a native connection or a provider lease.
use super::*;
use connect_protocol::ContextDelivery;

pub(crate) fn valid_reference(v: &str) -> bool {
    (1..=512).contains(&v.len())
        && v.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Action {
    Select {
        conversation: String,
        session: String,
        owner: String,
        participant: String,
        epoch: u64,
        watermark: u64,
        selection: String,
        // Keep proof of the admitting credential or task only in live memory.
        #[serde(skip)]
        subject: [u8; 32],
        anchor: i64,
    },
    Observe {
        delivered: bool,
        reference: Option<String>,
    },
}

#[derive(Clone)]
pub(super) struct Receipt {
    pub(super) keys: (i64, i64, i64),
    pub(super) version: i64,
    pub(super) digest: [u8; 32],
    pub(super) view: ContextDelivery,
    scope: Scope,
    owner: String,
    runtime: String,
    anchor: i64,
    // Only a pending selection from this incarnation is eligible for export.
    selection: Option<([u8; 32], Arc<str>)>,
}

pub(super) enum Staged {
    Assistant(Row, bool),
    Session(Receipt),
}
impl Staged {
    pub(super) fn deliveries(&self) -> Result<Vec<Delivery>> {
        match self {
            Self::Assistant(row, true) => row.deliveries(),
            // The public API reads these private receipts by cursor. Creating
            // a receipt does not emit a conversation notification.
            _ => Ok(Vec::new()),
        }
    }

    pub(super) fn publish(self, rows: &mut Rows, d: &Decision, digest: [u8; 32]) {
        match self {
            Self::Assistant(mut row, event) => {
                row.digest = digest;
                rows.publish(row, d.seq, d.at, event);
            }
            Self::Session(mut receipt) => {
                receipt.digest = digest;
                if receipt.version == 1 {
                    rows.anchors.push(receipt.anchor);
                    let rank = receipt.anchor + rows.anchors.len() as i64;
                    rows.contexts
                        .entry(receipt.scope.clone())
                        .or_default()
                        .entry(receipt.owner.clone())
                        .or_default()
                        .insert(rank, d.id.clone());
                }
                if let Some(reference) = &receipt.view.provider_ref {
                    rows.references
                        .entry(reference.clone())
                        .or_insert_with(|| d.id.clone());
                }
                rows.sessions.insert(d.id.clone(), receipt);
            }
        }
    }
}

impl Rows {
    pub(super) fn stage(&self, d: &Decision, recovery: bool) -> Result<Option<Staged>> {
        let Change::SessionContext { action } = &d.change else {
            if self.sessions.contains_key(&d.id) {
                return Err(conflict());
            }
            return Ok(self
                .apply(d)?
                .map(|(row, event)| Staged::Assistant(row, event)));
        };
        if d.id.is_empty()
            || d.runtime.is_empty()
            || d.tenant <= 0
            || d.actor <= 0
            || d.room <= 0
            || d.at <= 0
            || self.by_id.contains_key(&d.id)
        {
            return Err(Error::storage());
        }
        let keys = (d.tenant, d.actor, d.room);
        let row = match action.as_ref() {
            Action::Select {
                conversation,
                session,
                owner,
                participant,
                epoch,
                watermark,
                selection,
                subject,
                anchor,
            } => {
                if d.version != 1
                    || d.previous.is_some()
                    || self.sessions.contains_key(&d.id)
                    || conversation.is_empty()
                    || session.is_empty()
                    || owner.is_empty()
                    || participant.is_empty()
                    || *epoch == 0
                    || selection.len() > 128 * 1024
                    || !serde_json::from_str::<serde_json::Value>(selection)
                        .is_ok_and(|v| v.is_object())
                    || *anchor < self.anchors.last().copied().unwrap_or(0)
                    || anchor.checked_add(self.anchors.len() as i64 + 1).is_none()
                {
                    return Err(Error::storage());
                }
                Receipt {
                    keys,
                    version: 1,
                    digest: [0; 32],
                    scope: (conversation.clone(), participant.clone(), *epoch),
                    owner: owner.clone(),
                    runtime: d.runtime.clone(),
                    anchor: *anchor,
                    selection: (!recovery).then(|| (*subject, Arc::from(selection.as_str()))),
                    view: ContextDelivery {
                        id: d.id.clone(),
                        session_id: Some(session.clone()),
                        provider: "vapi".into(),
                        watermark: *watermark,
                        state: if recovery { "uncertain" } else { "pending" }.into(),
                        provider_ref: None,
                        created_at: d.at,
                        updated_at: d.at,
                        destination: None,
                        problem: None,
                        lifecycle: None,
                    },
                }
            }
            Action::Observe {
                delivered,
                reference,
            } => {
                let prior = self.sessions.get(&d.id).ok_or_else(conflict)?;
                if d.version != 2
                    || prior.version != 1
                    || d.previous != Some(prior.digest)
                    || prior.keys != keys
                    || prior.runtime != d.runtime
                    || (!recovery && prior.selection.is_none())
                    || reference
                        .as_ref()
                        .is_some_and(|v| !valid_reference(v) || self.references.contains_key(v))
                {
                    return Err(conflict());
                }
                let mut row = prior.clone();
                row.version = 2;
                row.selection = None;
                row.view.updated_at = d.at;
                row.view.state = if *delivered { "delivered" } else { "failed" }.into();
                row.view.provider_ref = reference.clone();
                row
            }
        };
        Ok(Some(Staged::Session(row)))
    }
}

fn change(action: Action) -> Change {
    Change::SessionContext {
        action: Box::new(action),
    }
}

pub(crate) fn select(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    id: &str,
    cid: &str,
    sid: &str,
    identity: &str,
    subject: &str,
    watermark: u64,
    selection: &str,
    expires_at: i64,
) -> Result<()> {
    let owner = crate::authority_facts::active_owner(&tx).ok_or_else(Error::storage)?;
    let (keys, participant, epoch) = if let Some(room) = owner.session_directories.live(cid)? {
        let member = room.resolve(identity)?;
        if room.closed
            || !member.member.active
            || member.member.identity_id != identity
            || !room.current()
        {
            return Err(Error::forbidden());
        }
        (
            (room.tenant_k, member.principal_k, room.conversation_k),
            member.member.participant_id.clone(),
            member.member.membership_epoch,
        )
    } else {
        let member = crate::audience::member(&tx, identity, cid, true)?;
        let parent = crate::membership::journal::room(&tx, cid)?;
        if parent.closed {
            return Err(Error::forbidden());
        }
        let (tenant, principal) = crate::identity::directory::keys(&tx, identity, &parent.tenant)?;
        let keys = (tenant, principal, parent.key);
        (keys, member.participant_id, member.membership_epoch)
    };
    let anchor = super::context_anchor(&tx)?;
    append(
        store,
        tx,
        id,
        change(Action::Select {
            conversation: cid.into(),
            session: sid.into(),
            owner: identity.into(),
            participant,
            epoch,
            watermark,
            selection: selection.into(),
            subject: Sha256::digest(subject.as_bytes()).into(),
            anchor,
        }),
        Some(keys),
        || crate::now() < expires_at,
    )
    .map(drop)
}

pub(crate) fn selection(
    c: &Connection,
    id: &str,
    cid: &str,
    sid: &str,
    owner: &str,
    subject: &str,
) -> Result<Option<String>> {
    let Some(index) = installed(c) else {
        return Ok(None);
    };
    let member = crate::audience::member(c, owner, cid, true)?;
    let rows = index.0.read().map_err(err)?;
    let r = rows.sessions.get(id).ok_or_else(Error::forbidden)?;
    if r.owner != owner
        || r.scope != (cid.into(), member.participant_id, member.membership_epoch)
        || r.view.session_id.as_deref() != Some(sid)
    {
        return Err(Error::forbidden());
    }
    let (digest, selection) = r.selection.as_ref().ok_or_else(Error::forbidden)?;
    if *digest != <[u8; 32]>::from(Sha256::digest(subject.as_bytes())) {
        return Err(Error::forbidden());
    }
    Ok(Some(selection.to_string()))
}

pub(crate) fn finish(
    store: &Store,
    id: &str,
    state: &str,
    reference: Option<&str>,
) -> Result<bool> {
    let Some(owner) = store.runtime_ownership.permit(&store.path)? else {
        return Ok(false);
    };
    let Some(writer) = owner.session_writer.get() else {
        return Ok(false);
    };
    let cid = {
        let rows = writer.assistants.0.read().map_err(err)?;
        let row = rows.sessions.get(id).ok_or_else(conflict)?;
        row.scope.0.clone()
    };
    let held = store.runtime_conversation_authority(|_| Ok(vec![cid.clone()]))?;
    let mut connection = store.connection_with_authority(&held)?;
    let tx = connection
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(err)?;
    store.require_runtime_conversations(&tx, &held, std::slice::from_ref(&cid))?;
    if let Some(reference) = reference {
        crate::context::require_fresh_provider_reference(&tx, reference, id)?;
    }
    append(
        store,
        tx,
        id,
        change(Action::Observe {
            delivered: state == "delivered",
            reference: reference.map(str::to_string),
        }),
        None,
        || true,
    )
}

pub(crate) fn source_revision(c: &Connection, cid: &str, id: &str) -> Result<i64> {
    let index = installed(c).ok_or_else(Error::storage)?;
    let rows = index.0.read().map_err(err)?;
    if let Some(r) = rows.sessions.get(id).filter(|r| r.scope.0 == cid) {
        return Ok(r.version);
    }
    Ok(rows
        .by_id
        .get(id)
        .filter(|r| r.seed.target.conversation == cid)
        .ok_or_else(Error::forbidden)?
        .version)
}

/// Metadata only. The selection and provider capabilities remain private to
/// the original admitted credential, including after a history grant.
pub(crate) fn source(
    c: &Connection,
    cid: &str,
    id: &str,
    member: Option<&connect_protocol::membership::MemberView>,
) -> Result<Option<(String, bool)>> {
    let index = installed(c).ok_or_else(Error::storage)?;
    let rows = index.0.read().map_err(err)?;
    if let Some(r) = rows.sessions.get(id).filter(|r| r.scope.0 == cid) {
        return Ok(Some((
            r.owner.clone(),
            member.is_some_and(|m| {
                r.owner == m.identity_id
                    && r.scope.1 == m.participant_id
                    && r.scope.2 == m.membership_epoch
            }),
        )));
    }
    Ok(rows
        .by_id
        .get(id)
        .map(|r| &r.seed.target)
        .filter(|t| t.conversation == cid)
        .map(|t| {
            (
                t.owner.clone(),
                member.is_some_and(|m| {
                    t.audience.iter().any(|(identity, pid, epoch)| {
                        identity == &m.identity_id
                            && pid == &m.participant_id
                            && *epoch == m.membership_epoch
                    })
                }),
            )
        }))
}

pub(crate) fn is_session(c: &Connection, id: &str) -> Result<bool> {
    let Some(index) = installed(c) else {
        return Ok(false);
    };
    let rows = index.0.read().map_err(err)?;
    Ok(rows.sessions.contains_key(id))
}

#[cfg(test)]
pub(crate) fn pending_for_test(c: &Connection, id: &str) -> (String, String, u64) {
    let index = super::installed(c).unwrap();
    let rows = index.0.read().unwrap();
    let r = &rows.sessions[id];
    (
        r.selection.as_ref().unwrap().1.to_string(),
        r.view.state.clone(),
        r.view.watermark,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use connect_protocol::{conversations::CreateRequest, Operation, Outcome};
    use rusqlite::TransactionBehavior;

    #[test]
    fn private_context_preserves_order_and_grants_without_reissuing_a_lost_delivery() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("context.sqlite3");
        let store = Store::initialize_owned_for_test(&path, Default::default()).unwrap();
        let host = store.create_identity("host").unwrap().id;
        let guest = store.create_identity("guest").unwrap().id;
        let issue = |who: &str| {
            store
                .issue(who, crate::Scope::operator(), crate::now() + 600)
                .unwrap()
                .id
        };
        let key = issue(&host);
        let other = issue(&guest);
        let writer = crate::artifacts::bind_test_writer(&store, &[&host, &guest]);
        store.load_runtime_memberships().unwrap();
        let Outcome::Conversation(room) = store
            .execute(
                &key,
                &Operation::Create {
                    request_id: "open".into(),
                    request: CreateRequest::persistent(vec![guest.clone()]),
                },
            )
            .unwrap()
        else {
            panic!("conversation")
        };
        let cid = room.id;
        let original = store.runtime_session_directory(&cid).unwrap();
        let json = r#"{"items":["private-projection"]}"#;
        let prepare = |id: &str| {
            let held = store
                .runtime_conversation_authority(|_| Ok(vec![cid.clone()]))
                .unwrap();
            let mut c = store.connection_with_authority(&held).unwrap();
            thread_local! { static READS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }
            READS.set(0);
            c.trace(Some(|sql| {
                let sql = sql.to_lowercase();
                if sql.trim_start().starts_with("select")
                    && (sql.contains("context_deliveries")
                        || sql.contains("from installation ")
                        || sql.contains("max(seq)"))
                {
                    READS.set(READS.get() + 1);
                }
            }));
            let before = c.total_changes();
            let tx = c
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap();
            select(
                &store,
                tx,
                id,
                &cid,
                "session",
                &host,
                &key,
                7,
                json,
                crate::now() + 60,
            )
            .unwrap();
            c.trace(None);
            assert_eq!(READS.get(), 0, "selection must not reseed from SQL");
            assert_eq!(
                c.total_changes() - before,
                1,
                "one encrypted fact, no recipient or side table writes"
            );
            assert_eq!(
                selection(&c, id, &cid, "session", &host, &key)
                    .unwrap()
                    .as_deref(),
                Some(json)
            );
            assert!(selection(&c, id, &cid, "session", &guest, &key).is_err());
            assert!(selection(&c, id, &cid, "session", &host, &other).is_err());
            assert!(selection(&c, id, &cid, "other", &host, &key).is_err());
        };
        prepare("first");
        prepare("interrupted");
        let changes = || store.connection().unwrap().total_changes();
        let before = changes();
        assert!(store
            .finish_context_delivery("first", "delivered", Some("https://private.invalid/path"))
            .is_err());
        assert_eq!(changes(), before);
        store
            .finish_context_delivery("first", "delivered", Some("opaque"))
            .unwrap();
        assert_eq!(changes() - before, 1);
        assert!(store
            .finish_context_delivery("first", "failed", None)
            .is_err());
        assert_eq!(changes() - before, 1);
        let read = |store: &Store, key: &str, before: Option<&str>| {
            let actor = store.revalidate(key).unwrap();
            crate::context::deliveries(&store.connection().unwrap(), &actor, &cid, before, 1)
                .unwrap()
        };
        assert!(store
            .finish_context_delivery("interrupted", "delivered", Some("opaque"))
            .is_err());
        assert_eq!(changes() - before, 1);
        let page = read(&store, &key, None);
        assert_eq!(page.deliveries[0].id, "interrupted");
        assert_eq!(page.deliveries[0].state, "pending");
        let cursor = page.next.unwrap();
        let last = read(&store, &key, Some(&cursor));
        assert_eq!(last.deliveries[0].state, "delivered");
        assert!(last.next.is_none());
        assert!(read(&store, &other, None).deliveries.is_empty());
        drop(original);
        drop(writer);
        drop(store);
        for _ in 0..2 {
            let store = Store::open_owned_for_test(&path, Default::default()).unwrap();
            let _writer = crate::artifacts::bind_test_writer(&store, &[]);
            store.load_runtime_memberships().unwrap();
            assert!(store
                .finish_context_delivery("interrupted", "delivered", None)
                .is_err());
            assert_eq!(read(&store, &key, None).deliveries[0].state, "uncertain");
            assert_eq!(
                read(&store, &key, Some(&cursor)).deliveries,
                last.deliveries
            );
            assert!(read(&store, &other, None).deliveries.is_empty());
            let c = store.connection().unwrap();
            assert!(selection(&c, "interrupted", &cid, "session", &host, &key).is_err());
            assert!(selection(&c, "first", &cid, "session", &host, &key).is_err());
            let counts: (i64, i64, i64) = c
                .query_row(
                    "SELECT count(*),sum(instr(body, 'private-projection') > 0),
                 (SELECT count(*) FROM main.context_deliveries)
                 FROM durable_journal_facts WHERE subject_kind=?1",
                    [SUBJECT_ASSISTANT_LIFECYCLE],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .unwrap();
            assert_eq!(counts, (3, 0, 0));
        }
    }
}
