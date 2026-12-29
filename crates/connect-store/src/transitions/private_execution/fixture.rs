//! Journal one real consultation for Store tests of connections that the
//! public command cannot select on its own. Every step uses the same signed
//! facts, writer and commit as the command; only its admission is skipped.
use super::*;
use crate::runtime_membership::topology::attempts::control as native_control;
use connect_protocol::transitions::{HoldTreatment, TransitionCommand, TransitionIntent};
use std::collections::BTreeMap;

fn writer(c: &mut Connection) -> rusqlite::Transaction<'_> {
    c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap()
}

pub(crate) struct Consulted<'a> {
    pub store: &'a Store,
    pub key: &'a str,
    pub conversation: &'a str,
    pub session: &'a str,
    /// Participant, identity and epoch of the caller who opens it, then of
    /// the person consulted.
    pub private: [(String, String, u64); 2],
    pub primary: &'a str,
    pub retained: &'a str,
    pub candidate: &'a str,
}
impl Consulted<'_> {
    /// Admit the original and reserve its candidate. No audience has changed.
    pub(crate) fn reserve(&self, operation: &str) -> String {
        let store = self.store;
        let pids = || self.private.iter().map(|m| m.0.clone()).collect();
        let mut command = TransitionCommand {
            operation_id: operation.into(),
            conversation_id: self.conversation.into(),
            session_id: self.session.into(),
            connection_id: Some(self.primary.into()),
            expected_revision: 1,
            intent: TransitionIntent::Consult {
                retained_connid: self.retained.into(),
                private_participants: pids(),
                hold_treatment: HoldTreatment::Silence,
            },
            payload_extensions: Default::default(),
        };
        command.normalize().unwrap();
        let mut request = command.with_expiry(crate::now() + 60);
        request.normalize().unwrap();
        let mut value = serde_json::to_value(&request).unwrap();
        value.as_object_mut().unwrap().remove("operation_id");
        let (original_digest, intent) = crate::transitions::digest(&value).unwrap();
        let record = format!("opr_{}", uuid::Uuid::new_v4());
        let members: BTreeMap<_, _> = self
            .private
            .iter()
            .map(|(pid, identity, epoch)| (pid.clone(), (identity.clone(), *epoch)))
            .collect();
        let mut c = store.connection().unwrap();
        let tx = writer(&mut c);
        let (participant, issuer, epoch) = self.private[0].clone();
        let tenant = crate::authority_facts::tenant(&tx, &issuer)
            .unwrap()
            .unwrap();
        let resources = crate::transitions::handoff_control::footprint(
            self.session,
            Some(self.primary),
            self.conversation,
            &request.intent,
        )
        .map(|(kind, id)| (kind.to_owned(), id.to_owned(), 1))
        .collect();
        native_control::admit(
            store,
            &tx,
            crate::runtime_membership::topology::Progress {
                record: record.clone(),
                operation: operation.into(),
                command: "session.consult".into(),
                session: self.session.into(),
                conversation: self.conversation.into(),
                issuer,
                participant,
                epoch,
                state: OperationState::Accepted,
                cancelled_by: None,
                retirements: Vec::new(),
                original_digest,
                previous: 0,
                preparing: false,
                result: None,
                revision: 1,
            },
            native_control::Admission {
                returning: None,
                tenant,
                runtime: store.runtime_epoch().into(),
                connection: Some(self.primary.into()),
                expected: 1,
                expires: request.expires_at,
                intent,
                members,
                connections: BTreeMap::from([(self.primary.into(), 1), (self.retained.into(), 1)]),
                endpoints: Default::default(),
                model: None,
                resources,
            },
        )
        .unwrap()
        .commit(store, tx, || Ok(()))
        .unwrap();
        let tx = writer(&mut c);
        let (participant, _, epoch) = self.private[1].clone();
        let pending = links::stage(
            store,
            &tx,
            &record,
            links::Link::Candidate(links::Candidate {
                connection: self.candidate.into(),
                tenant: None,
                credential: self.key.into(),
                primary: self.primary.into(),
                endpoint: "consulted-endpoint".into(),
                revision: 1,
                device: "consulted-device".into(),
                participant,
                epoch,
                audience: serde_json::to_string(
                    &self
                        .private
                        .iter()
                        .map(|(pid, identity, epoch)| (identity, pid, epoch))
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
                offer: Some(
                    serde_json::json!({"connection_id":self.candidate,
                        "session_id":self.session,"conversation_id":self.conversation})
                    .to_string(),
                ),
                sip_policy: None,
            }),
        )
        .unwrap();
        links::commit(tx, Some(pending)).unwrap();
        record
    }

    /// The commit that opens the private audience, under the room's own writer.
    pub(crate) fn open(
        &self,
        record: &str,
        held: &Arc<crate::AuthorityGuardSet>,
        approve: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let selection = serde_json::json!({"remote":{"connection_id":self.retained}});
        claim(self.store, self.key, &selection, record, held, approve)
    }

    /// The same commit for a consultation whose selection names everybody,
    /// as the command's does: the person who waits and those beside the call.
    pub(crate) fn open_among(
        &self,
        record: &str,
        held: &Arc<crate::AuthorityGuardSet>,
        outside: &[&str],
    ) -> Result<()> {
        let outside = outside
            .iter()
            .map(|id| serde_json::json!({"connection_id":id}))
            .collect::<Vec<_>>();
        let selection = serde_json::json!({"remote":{"connection_id":self.retained},
            "private":[],"outside":outside});
        claim(self.store, self.key, &selection, record, held, || Ok(()))
    }

    /// The step before the engine is given the switch of a begun
    /// consultation, and its undoing when the engine published nothing.
    pub(crate) fn engine_closes(&self, record: &str, published: bool) {
        let c = self.store.connection().unwrap();
        let attempt = control::physical(&c, record).unwrap();
        assert!(attempt.is_some_and(|p| p.spent));
        let id = find_attempt(&c, record);
        let cut = control::audience_cut(&c, record, &id).unwrap();
        cut.close();
        if !published {
            cut.nothing_published();
        }
    }

    /// Record the engine's switch of a begun consultation as doubted.
    pub(crate) fn doubt(&self, record: &str, held: &Arc<crate::AuthorityGuardSet>) {
        let mut c = self.store.connection_with_authority(held).unwrap();
        let tx = writer(&mut c);
        let pending = stage(self.store, &tx, record, Change::Uncertain).unwrap();
        commit(self.store, tx, pending).unwrap();
    }

    /// Record that the private audience was handed to the engine.
    pub(crate) fn begin(&self, record: &str, held: &Arc<crate::AuthorityGuardSet>) {
        let mut c = self.store.connection_with_authority(held).unwrap();
        let tx = writer(&mut c);
        let pending = stage(self.store, &tx, record, Change::Begin).unwrap();
        let handed_out = control::hand_out(&tx, record).unwrap();
        commit(self.store, tx, pending).unwrap();
        // The command's begin gives its caller the attempt here.
        handed_out.done().unwrap();
    }

    /// Settle a consultation that stops here, whatever it has reached.
    pub(crate) fn abandon(&self, record: &str, held: &Arc<crate::AuthorityGuardSet>) {
        let mut c = self.store.connection_with_authority(held).unwrap();
        let tx = writer(&mut c);
        let row = native_control::row(&tx, record, true).unwrap().unwrap();
        // Once the engine may have acted, only an uncertain end is allowed.
        let started = control::physical(&tx, record)
            .unwrap()
            .is_some_and(|p| p.spent);
        native_control::settle(
            self.store,
            &tx,
            &row,
            (!started).then(|| serde_json::json!({"code":"consultation-abandoned"})),
            None,
        )
        .unwrap()
        .commit(self.store, tx, || Ok(()))
        .unwrap();
    }
}

/// Model a corrupted observation with the same selection at admission and
/// completion. The independently issued SIP call remains untouched.
pub(crate) fn replace_phone_selection(store: &Store, id: &str, selection: &serde_json::Value) {
    let owner = store.require_runtime_owner().unwrap();
    let mut state = owner.private_executions.get().unwrap().0.write().unwrap();
    let attempt = Arc::make_mut(state.records.get_mut(id).unwrap());
    assert!(attempt.started && attempt.applied.is_some());
    let plan = Arc::make_mut(attempt.plan.as_mut().unwrap());
    plan.selection = selection.to_string();
}

/// The step before the engine is given the switch, for a test that drives a
/// consultation through the Store's own calls and has no service above it.
pub(crate) fn engine_is_given_the_switch(store: &Store, record: &str) {
    let c = store.connection().unwrap();
    let id = find_attempt(&c, record);
    control::audience_cut(&c, record, &id).unwrap().close();
}

fn find_attempt(c: &Connection, record: &str) -> String {
    let owner = crate::authority_facts::active_owner(c).unwrap();
    let state = owner.private_executions.get().unwrap().0.read().unwrap();
    state.records[record].plan.as_ref().unwrap().attempt.clone()
}

pub(crate) fn claim(
    store: &Store,
    key: &str,
    selection: &serde_json::Value,
    record: &str,
    held: &Arc<crate::AuthorityGuardSet>,
    approve: impl FnOnce() -> Result<()>,
) -> Result<()> {
    let mut c = store.connection_with_authority(held)?;
    thread_local! {static STATEMENTS:std::cell::Cell<u32>=const{std::cell::Cell::new(0)};}
    c.trace(Some(|_| STATEMENTS.set(STATEMENTS.get() + 1)));
    let tx = writer(&mut c);
    let plan = serde_json::json!({"operation_id":record}).to_string();
    let until = crate::now() + 30;
    STATEMENTS.set(0);
    let pending = stage(
        store,
        &tx,
        record,
        Change::Prepare {
            plan: Plan {
                attempt: format!("attempt-{}", uuid::Uuid::new_v4()),
                effect: format!("nce_{}", uuid::Uuid::new_v4()),
                digest: hex::encode(Sha256::digest(plan.as_bytes())),
                plan,
                selection: selection.to_string(),
                worker: store.transition_runtime.clone(),
                until,
            },
            credential: key.into(),
            runtime: store.runtime_epoch().into(),
            expires: until,
        },
    )?;
    assert!(pending.is_some());
    assert_eq!(
        STATEMENTS.get(),
        0,
        "signed consultation Prepare read SQLite"
    );
    let result = commit_if(store, tx, pending, approve);
    c.trace(None);
    result
}
