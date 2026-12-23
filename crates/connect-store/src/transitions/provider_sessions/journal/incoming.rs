//! Inbound import observes an existing physical resource. It never obtains a
//! Start capability. A scan commits all its observations with the corresponding
//! contact decisions, or none. The compatibility predicate sees only the exact
//! observation being staged on this writer, never an uncommitted public call.
use super::*;
use connect_connector_api::InboundVoiceReceipt;
use std::cell::RefCell;

type Visible = (Weak<Index>, BTreeMap<String, String>);
thread_local! {static WRITING:RefCell<Option<Visible>>=const{RefCell::new(None)};}
fn description(call: &Call) -> Option<String> {
    let request = &call.admission.source.request;
    Some(
        serde_json::json!({"route":call.ingress.as_ref()?,"provider":call.provider.as_ref()?,
        "room":request.conversation_id,"session":request.session_id})
        .to_string(),
    )
}
pub(crate) fn register(c: &Connection, owner: &Weak<InstallationOwnership>) -> Result<()> {
    let weak = owner.clone();
    c.create_scalar_function(
        "connect_inbound_v161",
        1,
        rusqlite::functions::FunctionFlags::SQLITE_UTF8,
        move |ctx| {
            let Some(id) = ctx.get::<Option<String>>(0)? else {
                return Ok(None::<String>);
            };
            let Some(owner) = weak.upgrade() else {
                return Ok(None);
            };
            let Some(bound) = owner.session_writer.get() else {
                return Ok(None);
            };
            if !owner.current() {
                return Err(rusqlite::Error::InvalidQuery);
            }
            crate::authority_facts::used_process_state();
            let visible = WRITING.with(|s| {
                let guard = s.try_borrow().ok()?;
                let (owner, rows) = guard.as_ref()?;
                if !Arc::ptr_eq(&owner.upgrade()?, &bound.voice) {
                    return None;
                }
                rows.get(&id).cloned()
            });
            if visible.is_some() {
                return Ok(visible);
            }
            let state = bound
                .voice
                .0
                .read()
                .map_err(|_| rusqlite::Error::InvalidQuery)?;
            Ok(state.by_id.get(&id).and_then(|v| description(v)))
        },
    )
    .map_err(err)
}

pub(crate) fn with_contacts<T>(
    c: &Connection,
    read: impl FnOnce(&voice::State) -> Result<T>,
) -> Result<Option<T>> {
    let Some(index) = installed(c) else {
        return Ok(None);
    };
    let rows = index.0.read().map_err(err)?;
    read(&rows.contacts).map(Some)
}

pub(crate) struct Batch {
    pub(crate) contacts: voice::Delta,
    index: Option<Arc<Index>>,
    sms: Option<crate::messages::journal::contact::Prepared>,
    planned: BTreeMap<String, Call>,
    facts: Vec<Fact>,
    order: Vec<String>,
    resources: BTreeMap<Resource, String>,
    head: Option<(String, i64, i64)>,
    cursor: Option<routes::Cursor>,
    open: u64,
    _local: std::marker::PhantomData<std::rc::Rc<()>>,
}
impl Drop for Batch {
    fn drop(&mut self) {
        if self.index.is_some() {
            WRITING.with(|s| *s.borrow_mut() = None);
        }
    }
}
type Existing = (String, Option<String>, String);
impl Batch {
    pub(in crate::transitions::provider_sessions) fn new(
        c: &Connection,
        cursor: Option<routes::Cursor>,
    ) -> Result<Self> {
        let index = installed(c);
        if let Some(ref idx) = index {
            WRITING.with(|s| {
                let mut slot = s.try_borrow_mut().map_err(err)?;
                if slot.is_some() {
                    return Err(Error::storage());
                }
                *slot = Some((Arc::downgrade(idx), BTreeMap::new()));
                Ok(())
            })?;
        }
        Ok(Self {
            index,
            contacts: Default::default(),
            cursor,
            planned: Default::default(),
            sms: None,
            facts: Vec::new(),
            order: Vec::new(),
            resources: Default::default(),
            head: None,
            open: 0,
            _local: std::marker::PhantomData,
        })
    }
    pub(crate) fn decisions(c: &Connection) -> Result<Self> {
        Self::new(c, None)
    }
    pub(crate) fn address_sms(
        &mut self,
        c: &Connection,
        store: &Store,
        sender: &crate::Actor,
        hold: &voice::Hold,
        members: &[connect_protocol::membership::MemberView],
        until: i64,
    ) -> Result<()> {
        if !self.enabled()
            || !self.facts.is_empty()
            || self.cursor.is_some()
            || self
                .contacts
                .events()
                .last()
                .is_none_or(|e| !e.message() || e.id() != hold.id)
        {
            return Err(Error::storage());
        }
        let (fact, mut prepared) = store.sms_message(c, sender, hold, members)?;
        prepared.until = prepared.until.min(until);
        self.facts.push(fact);
        self.sms = Some(prepared);
        Ok(())
    }
    pub(crate) fn enabled(&self) -> bool {
        self.index.is_some()
    }
    pub(in crate::transitions::provider_sessions) fn counts(&self) -> Result<(u64, u64)> {
        let state = self
            .index
            .as_ref()
            .ok_or_else(Error::forbidden)?
            .0
            .read()
            .map_err(err)?;
        Ok((
            state.retained + state.by_id.len() as u64 + self.planned.len() as u64,
            state.active + state.pending.len() as u64 + self.open,
        ))
    }
    pub(in crate::transitions::provider_sessions) fn origin(
        &self,
        c: &Connection,
        id: &str,
        owner: &Arc<InstallationOwnership>,
        store: &Store,
    ) -> Result<Option<ProviderSessionVoiceOrigin>> {
        if let Some(call) = self.planned.get(id) {
            return Ok(Some(call.origin(owner, store)));
        }
        Ok(get(c, id)?.map(|call| call.origin(owner, store)))
    }
    pub(in crate::transitions::provider_sessions) fn existing(
        &self,
        policy: &ProviderSessionVoicePolicy,
        owner: &str,
        id: &str,
    ) -> Result<Option<Existing>> {
        let Some(index) = &self.index else {
            return Ok(None);
        };
        let resource = (
            policy.provider.clone(),
            policy.route_reference.clone(),
            owner.into(),
            id.into(),
        );
        let state = index.0.read().map_err(err)?;
        if state.historical.contains_key(&resource) {
            return Err(Error::new(
                "provider-binding-conflict",
                "Incoming resource already has a provider binding",
            ));
        }
        let Some(id) = self
            .resources
            .get(&resource)
            .or_else(|| state.resources.get(&resource))
        else {
            return Ok(None);
        };
        let call = self
            .planned
            .get(id)
            .or_else(|| state.by_id.get(id).map(AsRef::as_ref))
            .ok_or_else(Error::storage)?;
        Ok(Some((
            id.clone(),
            call.ingress.clone(),
            if call.ingress.is_some() {
                "inbound".into()
            } else {
                "outbound".into()
            },
        )))
    }
    pub(in crate::transitions::provider_sessions) fn insert(
        &mut self,
        c: &Connection,
        store: &Store,
        id: &str,
        origin: &ProviderSessionVoiceOrigin,
        ingress: &str,
        receipt: &InboundVoiceReceipt,
    ) -> Result<()> {
        store.require_provider_account()?;
        let index = self.index.as_ref().ok_or_else(Error::storage)?;
        if crate::transitions::private_execution::sip::reserved(
            c,
            &origin.source.invitation_record_id,
            &origin.source.target.participant_id,
        )? {
            return Err(conflict());
        }
        let vault = crate::protected_sdp::vault(c)?;
        if self.head.is_none() {
            let (installation, seq) = crate::ephemeral_journal::application_address(c)?;
            self.head = Some((installation, seq, crate::now()));
        }
        let (installation, first, at) = self.head.as_ref().ok_or_else(Error::storage)?;
        let (tenant, actor, room, principals) = scope(c, &origin.source)?;
        let admission = Box::new(Admission {
            source: origin.source.clone(),
            credential: origin.credential.clone(),
            policy: origin.policy.clone(),
            expires: origin.expires,
            principals,
            installation_copy: Some(store.authority.state_identity().into()),
        });
        let call = &receipt.call;
        let answer = Box::new(Answer {
            action: ProviderSessionVoiceAction::Status,
            provider: Some(call.provider_id.clone()),
            reason: call.ended_reason.clone(),
            control: call.control_url.clone(),
            collision: false,
            ticket: None,
            observation: Observation {
                mutation_id: id.into(),
                external_id: Some(call.provider_id.clone()),
                event_id: receipt.event_id.clone(),
                state: State::Voice(receipt.state),
                verification: receipt.verification,
            },
        });
        let d = Decision {
            installation: installation.clone(),
            seq: first
                .checked_add(i64::try_from(self.facts.len()).map_err(err)?)
                .ok_or_else(Error::storage)?,
            id: id.into(),
            version: 1,
            at: *at,
            runtime: store.runtime_epoch().into(),
            tenant,
            actor,
            room,
            previous: None,
            change: Change::Import {
                admission,
                ingress: ingress.into(),
                answer,
                cursor: self.cursor.clone().filter(|_| self.facts.is_empty()),
            },
        };
        let Some((mut next, true)) = index.0.read().map_err(err)?.apply(&d)? else {
            return Err(conflict());
        };
        if self.planned.contains_key(id)
            || self
                .resources
                .insert(next.resource(&call.provider_id), id.into())
                .is_some()
        {
            return Err(conflict());
        }
        let body = vault.seal_provider(serde_json::to_vec(&d).map_err(err)?)?;
        next.digest = Sha256::digest(&body).into();
        self.facts.push(fact(&d, body, next.deliveries()?)?);
        if !next.closed() {
            self.open += 1;
        }
        let link = description(&next).ok_or_else(Error::storage)?;
        WRITING.with(|s| {
            s.try_borrow_mut()
                .map_err(err)?
                .as_mut()
                .ok_or_else(Error::storage)?
                .1
                .insert(id.into(), link);
            Ok::<_, Error>(())
        })?;
        self.order.push(id.into());
        self.planned.insert(id.into(), next);
        Ok(())
    }
    pub(in crate::transitions::provider_sessions) fn commit_before_invitations(
        mut self,
        store: &Store,
        tx: rusqlite::Transaction<'_>,
        current: impl Fn() -> bool,
    ) -> Result<()> {
        // Save only private captures. The scan cannot advance before all
        // requested invitations are published and their calls are observed.
        if !self.facts.is_empty() {
            return Err(Error::storage());
        }
        self.cursor = None;
        self.commit(store, tx, current)
    }

    pub(crate) fn commit(
        mut self,
        store: &Store,
        tx: rusqlite::Transaction<'_>,
        current: impl Fn() -> bool,
    ) -> Result<()> {
        if !current() {
            return Err(Error::forbidden());
        }
        if self.facts.is_empty() && self.contacts.events().is_empty() {
            if let Some(cursor) = self.cursor.take() {
                return routes::scanned(store, tx, cursor, current);
            }
            return tx.commit().map_err(err);
        }
        if self
            .contacts
            .events()
            .iter()
            .filter(|e| e.message())
            .count()
            != usize::from(self.sms.is_some())
        {
            return Err(Error::storage());
        }
        let owner = store.require_runtime_owner()?;
        let writer = owner.session_writer.get().ok_or_else(Error::storage)?;
        if !Arc::ptr_eq(
            self.index.as_ref().ok_or_else(Error::storage)?,
            &writer.voice,
        ) {
            return Err(Error::storage());
        }
        let durable = writer.durable.upgrade().ok_or_else(Error::storage)?;
        let mut receipts = Vec::new();
        let until = if self.contacts.events().is_empty() {
            i64::MAX
        } else {
            if self.head.is_none() {
                let (installation, seq) = crate::ephemeral_journal::application_address(&tx)?;
                self.head = Some((installation, seq, crate::now()));
            }
            if self.facts.is_empty() {
                if let Some(cursor) = &self.cursor {
                    let d = writer.voice.0.read().map_err(err)?.routes.checkpoint(
                        cursor,
                        self.head.as_ref().ok_or_else(Error::storage)?,
                        store.runtime_epoch(),
                        self.contacts.events().len(),
                    )?;
                    let body = writer
                        .sdp
                        .seal_provider(serde_json::to_vec(&d).map_err(err)?)?;
                    self.facts.push(fact(&d, body, vec![])?);
                }
            }
            contacts::stage(
                &tx,
                &writer.sdp,
                &self.planned,
                &mut self.facts,
                self.head.as_ref().ok_or_else(Error::storage)?,
                self.contacts.events(),
            )?
        };
        if !self.planned.is_empty() && self.contacts.events().is_empty() {
            return Err(Error::storage());
        }
        let mut rows = writer.voice.0.write().map_err(err)?;
        if let Some(cursor) = &self.cursor {
            let f = self.facts.first().ok_or_else(Error::storage)?;
            rows.routes.require(
                cursor,
                (
                    f.tenant_k,
                    f.actor_k,
                    f.conversation_k.ok_or_else(Error::storage)?,
                ),
            )?;
        }
        let tx = MovementTransaction::new(tx);
        let count = self.facts.iter().map(|f| f.deliveries.len()).sum();
        let debit = store.reserve_journal_deliveries(&tx, count)?;
        let send = if let Some(sms) = &self.sms {
            receipts.push(store.reserve_application_receipt(&tx)?);
            let stored = store.reserve_message_bytes(&tx, sms.body_bytes())?;
            let admitted = sms.admit(
                &self.facts,
                owner.current() && crate::now() < until,
                !receipts.is_empty(),
            )?;
            Some((stored, admitted))
        } else {
            None
        };
        for _ in self
            .contacts
            .events()
            .iter()
            .filter(|e| e.operation().is_some())
        {
            receipts.push(store.reserve_application_receipt(&tx)?);
        }
        durable
            .append_application_group(&tx, &self.facts)
            .map_err(err)?;
        let mut holds = Holds(store, Vec::new());
        for next in self.planned.values() {
            if next.closed() {
                continue;
            }
            let r = &next.admission.source.request;
            let key = format!("voice:{}", next.id);
            store.hold_voice_provider(&r.conversation_id, &r.session_id, key.clone())?;
            holds
                .1
                .push((r.conversation_id.clone(), r.session_id.clone(), key));
        }
        let valid = || current() && owner.current() && crate::now() < until;
        let mut seq = if let Some(sms) = self.sms.take() {
            let (stored, admitted) = send.ok_or_else(Error::storage)?;
            let seq = sms.commit(tx, writer, valid, &self.facts, admitted)?;
            stored.committed();
            seq
        } else {
            if !valid() {
                return Err(Error::forbidden());
            }
            tx.commit().map_err(err)?
        };
        holds.1.clear();
        for receipt in receipts {
            receipt.committed();
        }
        rows.contacts.publish(std::mem::take(&mut self.contacts));
        debit.committed();
        if let Some(cursor) = &self.cursor {
            let f = self.facts.first().ok_or_else(Error::storage)?;
            rows.routes
                .publish(cursor, Sha256::digest(&f.body).into())?;
        }
        for (id, f) in self.order.iter().zip(&self.facts) {
            let next = self.planned.remove(id).ok_or_else(Error::storage)?;
            rows.publish(next, seq, f.occurred_ms / 1000, true);
            seq += 1;
        }
        Ok(())
    }
}
struct Holds<'a>(&'a Store, Vec<(String, String, String)>);
impl Drop for Holds<'_> {
    fn drop(&mut self) {
        for (cid, sid, key) in self.1.drain(..) {
            let _ = self.0.retire_provider_release(&cid, &sid, key);
        }
    }
}

/// An invitation crosses an authority boundary. Keep competing decisions for
/// the same private hold out until the original command returns and the
/// account binding is committed. No SQLite or authority lock spans that call.
pub(crate) struct Selection {
    index: Arc<Index>,
    id: String,
}
impl Drop for Selection {
    fn drop(&mut self) {
        self.index
            .0
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .selecting
            .remove(&self.id);
    }
}
pub(crate) fn reserve_selection(c: &Connection, id: &str) -> Result<Selection> {
    let index = installed(c).ok_or_else(Error::forbidden)?;
    if !index.0.write().map_err(err)?.selecting.insert(id.into()) {
        return Err(Error::new(
            "conflict",
            "Incoming decision already in progress",
        ));
    }
    Ok(Selection {
        index,
        id: id.into(),
    })
}
