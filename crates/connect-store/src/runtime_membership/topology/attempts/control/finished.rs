//! A late cancel or reconcile of a command the owner already finished. The
//! target keeps its own fact, wherever that lives. This one sealed fact owns
//! the caller's new logical ID and the answer, and changes nothing else.
use super::*;

/// The issuer's seat in the target's conversation. A command without one,
/// such as provisioning, has no inbox to notify.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Room {
    key: i64,
    conversation: String,
    participant: String,
    epoch: u64,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Finished {
    tenant: String,
    tenant_key: i64,
    actor: i64,
    issuer: String,
    room: Option<Room>,
    session: Option<String>,
    target: String,
    at: i64,
    decision: Decision,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Signed {
    finished: Finished,
    seal: [u8; 32],
}

pub(super) fn matches(body: &[u8]) -> bool {
    body.starts_with(b"{\"finished\":")
}

impl Finished {
    fn sign(&self, key: &Seal) -> Result<[u8; 32]> {
        let mut mac = key.clone();
        mac.update(&serde_json::to_vec(&("connect-finished-decision/v1", self)).map_err(err)?);
        Ok(mac.finalize().into_bytes().into())
    }
    fn event(&self) -> String {
        format!(
            "native_control_{}_1",
            hex::encode(Sha256::digest(self.decision.record.as_bytes()))
        )
    }
    fn validate(&self) -> Result<()> {
        let d = &self.decision;
        let wire: serde_json::Value = serde_json::from_str(&d.intent).map_err(err)?;
        let state: OperationState =
            serde_json::from_value(d.result["state_at_decision"].clone()).map_err(err)?;
        if self.tenant.is_empty()
            || self.issuer.is_empty()
            || self.target.is_empty()
            || self.at <= 0
            || d.record.is_empty()
            || d.record == self.target
            || !matches!(
                d.command.as_str(),
                "operation.cancel" | "operation.reconcile"
            )
            || wire["action"].as_str() != d.command.strip_prefix("operation.")
            || wire["target_operation_id"] != d.result["target_operation_id"]
            || wire["target_operation_id"] == d.operation.as_str()
            || crate::transitions::digest(&wire)? != (d.digest.clone(), d.intent.clone())
            || d.result["disposition"] != "already_terminal"
            || !state.terminal()
            || self.room.as_ref().is_some_and(|r| {
                r.key <= 0 || r.epoch == 0 || r.conversation.is_empty() || r.participant.is_empty()
            })
            || (self.session.is_some() && self.room.is_none())
        {
            return Err(Error::storage());
        }
        Ok(())
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        self.validate()?;
        Ok(Fact {
            tenant_k: self.tenant_key,
            actor_k: self.actor,
            conversation_k: self.room.as_ref().map(|r| r.key),
            session_k: None,
            subject_kind: SUBJECT_NATIVE_CONTROL,
            subject_k: connect_durable::movement_ledger::session_address(
                self.tenant_key,
                self.actor,
                &self.decision.record,
            ),
            phase: Phase::Immediate {
                mutation_id: self.decision.operation.clone(),
                digest: Sha256::digest(&body).into(),
            },
            revision: Some(1),
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            deliveries: self
                .room
                .iter()
                .map(|r| {
                    Ok(Delivery {
                        recipient_k: self.actor,
                        membership_epoch: Some(r.epoch.try_into().map_err(err)?),
                        projection: 1,
                    })
                })
                .collect::<Result<_>>()?,
            body,
        })
    }
    pub(super) fn row(&self) -> Saved {
        let d = &self.decision;
        Saved {
            record: OperationRecord {
                operation_id: d.operation.clone(),
                record_id: d.record.clone(),
                command_type: d.command.clone(),
                conversation_id: self.room.as_ref().map(|r| r.conversation.clone()),
                session_id: self.session.clone(),
                connection_id: None,
                expected_revision: None,
                subscription_record_id: None,
                state: OperationState::Completed,
                revision: 1,
                expires_at: None,
                created_at: self.at,
                updated_at: self.at,
                cancel_requested: false,
                result: Some(d.result.clone()),
                problem: None,
                effects: vec![],
                causal_event_ids: self.room.iter().map(|_| self.event()).collect(),
                custody: None,
                events_omitted: 0,
            },
            tenant: self.tenant.clone(),
            owner: self.issuer.clone(),
            digest: d.digest.clone(),
            intent: Some(d.intent.clone()),
            ledger: false,
            control: false,
            initial_telephone: false,
            native: false,
            native_stream: false,
            received_dtmf: false,
            native_consultation: false,
            native_provider: false,
            native_return: false,
            native_handoff: false,
            unsupported_handoff_model: false,
            native_replacement: false,
            telephone_commit_attempt: false,
            native_decision: false,
            tombstoned: false,
            generation: 0,
            worker: None,
            lease_until: None,
            runtime: None,
            cleanup: false,
        }
    }
    /// The target and the action it answers.
    pub(super) fn target(&self) -> (String, String) {
        (
            self.target.clone(),
            self.decision
                .command
                .trim_start_matches("operation.")
                .into(),
        )
    }
}

fn decode(entry: &Entry) -> Result<Signed> {
    let signed: Signed = serde_json::from_slice(&entry.fact.body).map_err(err)?;
    if signed.finished.fact(entry.fact.body.clone())? != entry.fact {
        return Err(Error::storage());
    }
    Ok(signed)
}
pub(super) fn check(entry: &Entry) -> Result<()> {
    decode(entry).map(|_| ())
}
/// The addressed notice. Only a conversation has an inbox to carry it.
pub(super) fn projection(body: &[u8]) -> Result<(Progress, String, &'static str)> {
    let signed: Signed = serde_json::from_slice(body).map_err(err)?;
    let f = signed.finished;
    let id = f.event();
    let room = f.room.ok_or_else(Error::storage)?;
    let d = f.decision;
    Ok((
        Progress {
            record: d.record,
            operation: d.operation,
            command: d.command,
            conversation: room.conversation,
            session: f.session.unwrap_or_default(),
            issuer: f.issuer,
            participant: room.participant,
            epoch: room.epoch,
            original_digest: d.digest,
            state: OperationState::Completed,
            previous: 0,
            revision: 1,
            cancelled_by: None,
            retirements: vec![],
            preparing: false,
            result: None,
        },
        id,
        "operation_decision",
    ))
}

impl State {
    /// Live admission and the cold fold share these checks and one insert.
    fn admits(&self, f: &Finished) -> Result<()> {
        let d = &f.decision;
        if self.finished.contains_key(&d.record)
            || self.decisions.contains_key(&d.record)
            || self.originals.contains_key(&d.record)
            // A native exchange settles its own late decision.
            || self.originals.contains_key(&f.target)
            || self.finished.contains_key(&f.target)
            || self.decisions.contains_key(&f.target)
            || self.names.contains_key(&(
                f.tenant.clone(),
                f.issuer.clone(),
                d.operation.clone(),
            ))
        {
            return Err(Error::storage());
        }
        Ok(())
    }
    fn finish(&mut self, f: Finished) {
        let d = &f.decision;
        if let Some(room) = &f.room {
            self.snapshots
                .entry((
                    f.tenant.clone(),
                    f.issuer.clone(),
                    room.conversation.clone(),
                ))
                .or_default()
                .push((f.at, d.record.clone()));
        }
        self.names.insert(
            (f.tenant.clone(), f.issuer.clone(), d.operation.clone()),
            d.record.clone(),
        );
        self.finished.insert(d.record.clone(), Arc::new(f));
    }
    pub(super) fn replay_finished(
        &mut self,
        c: &Connection,
        key: &Seal,
        entry: &Entry,
        private: &mut private::Replay,
    ) -> Result<()> {
        let signed = decode(entry)?;
        let f = signed.finished;
        if f.sign(key)? != signed.seal {
            return Err(Error::storage());
        }
        let issuer = private.original_issuer(c, entry.seq, &f.issuer)?;
        if issuer.tenant_id != f.tenant || issuer.keys != Some((f.tenant_key, f.actor)) {
            return Err(Error::storage());
        }
        if let Some(room) = &f.room {
            let at = (f.tenant_key, room.key);
            if !private.original_room(c, entry.seq, &room.conversation, &f.tenant, at)? {
                return crate::ephemeral_journal::recovering(
                    "finished-command-room",
                    Err(Error::storage()),
                );
            }
        }
        self.admits(&f)?;
        self.finish(f);
        Ok(())
    }
}

fn conversation_key(c: &Connection, id: &str, tenant: &str) -> Result<i64> {
    let room = crate::membership::journal::room(c, id)?;
    if room.tenant != tenant {
        return Err(Error::storage());
    }
    Ok(room.key)
}

/// The caller has authorized the target in this transaction and found no
/// earlier original under this logical ID.
pub(crate) fn finish(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    target: &Saved,
    decision: Decision,
    approve: impl FnOnce() -> Result<()>,
) -> Result<OperationRecord> {
    let owner = store.require_runtime_owner()?;
    let ledger = ledger(&owner)?;
    let writer = owner
        .session_writer
        .get()
        .and_then(|binding| binding.durable.upgrade())
        .ok_or_else(Error::storage)?;
    let (tenant_key, actor) = crate::identity::directory::keys(&tx, &target.owner, &target.tenant)?;
    let room = target
        .record
        .conversation_id
        .as_deref()
        .map(|cid| -> Result<Room> {
            // A removed member may still read their own receipt, and so
            // may still receive its answer.
            let m = crate::audience::member(&tx, &target.owner, cid, false)?;
            Ok(Room {
                key: conversation_key(&tx, cid, &target.tenant)?,
                conversation: cid.into(),
                participant: m.participant_id,
                epoch: m.membership_epoch,
            })
        })
        .transpose()?;
    let finished = Finished {
        tenant: target.tenant.clone(),
        tenant_key,
        actor,
        issuer: target.owner.clone(),
        session: room
            .is_some()
            .then(|| target.record.session_id.clone())
            .flatten(),
        room,
        target: target.record.record_id.clone(),
        at: crate::now(),
        decision,
    };
    let signed = Signed {
        seal: finished.sign(&ledger.signer)?,
        finished,
    };
    let fact = signed
        .finished
        .fact(serde_json::to_vec(&signed).map_err(err)?)?;
    let result = signed.finished.row().record;
    if result.conversation_id.is_some() {
        store
            .authority_writer_boundary
            .movement_notice(OperationStateChange {
                owner_id: target.owner.clone(),
                operation_id: result.operation_id.clone(),
                record_id: result.record_id.clone(),
                state: result.state.as_str().into(),
                revision: result.revision,
                conversation_id: result.conversation_id.clone(),
                session_id: result.session_id.clone(),
                progress: true,
            })?;
    }
    let tx = MovementTransaction::new(tx);
    let receipt = store.reserve_application_receipt(&tx)?;
    let debit = store.reserve_journal_deliveries(&tx, fact.deliveries.len())?;
    writer.append_application(&tx, &fact).map_err(|e| match e {
        connect_durable::Error::Conflict(_) => {
            Error::new("conflict", "Logical operation ID already in use")
        }
        _ => Error::storage(),
    })?;
    let mut controls = ledger.controls.write().map_err(err)?;
    controls.admits(&signed.finished)?;
    approve()?;
    if !owner.current() {
        return Err(Error::forbidden());
    }
    tx.commit().map_err(err)?;
    receipt.committed();
    debit.committed();
    controls.finish(signed.finished);
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Scope;
    use connect_protocol::{
        conversations::CreateRequest, transitions::OperationAction, Operation, Outcome,
    };

    /// A journal-opened room has no row to read during replay. Its signed
    /// opening, earlier in the journal, is the only evidence that it exists.
    #[test]
    fn a_late_cancel_replays_only_in_the_room_its_signed_opening_names() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("finished.sqlite3");
        // No command opens a second tenant, so it was there before the owner.
        let older = Store::initialize(&path, Default::default()).unwrap();
        older
            .connection()
            .unwrap()
            .execute_batch(
                "INSERT INTO tenants(id) VALUES('tnt_other');
                 INSERT INTO identities(id,alias,capabilities,tenant_id)
                 VALUES('id_other','elsewhere','[]','tnt_other');",
            )
            .unwrap();
        drop(older);
        let store = Store::open_owned_for_test(&path, Default::default()).unwrap();
        let issue = |who: &str| {
            store
                .issue(who, Scope::operator(), crate::now() + 600)
                .unwrap()
                .id
        };
        let key = issue(&store.create_identity("owner").unwrap().id);
        let foreign = issue("id_other");
        let open = |key: &str, id: &str| {
            let operation = Operation::Create {
                request_id: id.into(),
                request: CreateRequest::persistent(vec![]),
            };
            let Outcome::Conversation(room) = store.execute(key, &operation).unwrap() else {
                panic!("expected a conversation")
            };
            let address = conversation_key(&store.connection().unwrap(), &room.id, &room.tenant_id);
            (room.id, address.unwrap())
        };
        let own = open(&key, "own-room");
        let second = open(&key, "second-room");
        let elsewhere = open(&foreign, "foreign-room");
        store
            .execute_operation_action(
                &key,
                OperationAction::Cancel {
                    operation_id: "late-cancel".into(),
                    target_operation_id: "own-room".into(),
                    reason: None,
                },
            )
            .unwrap();
        let later = open(&key, "later-room");
        drop(store);

        // The state replay reads: the file alone, with no room directory.
        let c = Connection::open(&path).unwrap();
        let rooms: u64 = c
            .query_row("SELECT COUNT(*) FROM main.conversations", [], |r| r.get(0))
            .unwrap();
        assert_eq!(rooms, 0);
        let signer: String = c
            .query_row("SELECT cursor_key FROM installation", [], |r| r.get(0))
            .unwrap();
        let signer = Seal::new_from_slice(signer.as_bytes()).unwrap();
        let entry = connect_durable::session_journal::native_attempts(&c, 0)
            .unwrap()
            .into_iter()
            .find(|e| matches(&e.fact.body))
            .unwrap();
        // Seal each claim again, so that only its room can be refused.
        let replay = |name: &str, address: i64| {
            let mut finished = decode(&entry).unwrap().finished;
            let room = finished.room.as_mut().unwrap();
            room.conversation = name.into();
            room.key = address;
            let signed = Signed {
                seal: finished.sign(&signer).unwrap(),
                finished,
            };
            let body = serde_json::to_vec(&signed).unwrap();
            let claim = Entry {
                seq: entry.seq,
                fact: signed.finished.fact(body).unwrap(),
            };
            State::default().replay_finished(&c, &signer, &claim, &mut private::Replay::default())
        };
        replay(&own.0, own.1).unwrap();
        replay(&second.0, second.1).unwrap();
        for (claim, name, address) in [
            ("another tenant's room", &elsewhere.0, elsewhere.1),
            ("another tenant's name", &elsewhere.0, own.1),
            ("another room's key", &own.0, second.1),
            ("a key no room has", &own.0, later.1 + 100),
            (
                "a room never opened",
                &"conv_never".to_owned(),
                later.1 + 100,
            ),
            ("a room opened afterwards", &later.0, later.1),
        ] {
            assert!(replay(name, address).is_err(), "{claim}");
        }
    }
}
