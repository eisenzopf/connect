//! A trusted installation setting belongs to no conversation or principal.
//! Revisions authenticate the preceding choice. Only an acknowledged
//! configuration controls later terminal snapshots.
use super::{effective_policy, Connection, Deserialize, Error, Policy, Result, Serialize, Store};
use crate::InstallationOwnership;
use connect_durable::{
    session_journal::{Entry, Fact, Phase, SUBJECT_RECORD},
    Durable, MovementTransaction,
};
use sha2::{Digest, Sha256};
use std::sync::RwLock;

fn storage<T>(_: T) -> Error {
    Error::storage()
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Choice {
    revision: i64,
    prior: [u8; 32],
    at: i64,
    policy: Policy,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    choice: Choice,
    seal: [u8; 32],
}

impl Choice {
    fn tag(&self, writer: &Durable) -> Result<[u8; 32]> {
        let bytes =
            serde_json::to_vec(&("installation-record-retention/v1", self)).map_err(storage)?;
        Ok(writer
            .ids()
            .close_witness(&writer.installation_id(), &bytes))
    }
}

impl Envelope {
    fn fact(&self) -> Result<Fact> {
        let d = &self.choice;
        d.policy.validate().map_err(storage)?;
        if d.revision < 1 || d.at < 1 {
            return Err(Error::storage());
        }
        let body = serde_json::to_vec(self).map_err(storage)?;
        Ok(Fact {
            tenant_k: i64::MAX,
            actor_k: 0,
            conversation_k: None,
            session_k: None,
            subject_kind: SUBJECT_RECORD,
            subject_k: 1,
            revision: Some(d.revision),
            occurred_ms: d.at,
            phase: Phase::Immediate {
                mutation_id: format!("record_policy_{}", d.revision),
                digest: Sha256::digest(&body).into(),
            },
            body,
            deliveries: Vec::new(),
        })
    }
}

fn decode(entry: &Entry) -> Result<Envelope> {
    let env: Envelope = serde_json::from_slice(&entry.fact.body).map_err(storage)?;
    if !entry.fact.is_record_policy() || env.fact()? != entry.fact {
        return Err(Error::storage());
    }
    Ok(env)
}

pub(crate) fn check(entry: &Entry) -> Result<()> {
    decode(entry).map(|_| ())
}

struct Head {
    revision: i64,
    seal: [u8; 32],
    policy: Policy,
}

impl From<Envelope> for Head {
    fn from(v: Envelope) -> Self {
        Self {
            revision: v.choice.revision,
            seal: v.seal,
            policy: v.choice.policy,
        }
    }
}

pub(crate) struct Journal {
    ephemeral: bool,
    head: RwLock<Option<Head>>,
}

impl Journal {
    pub(crate) fn new(ephemeral: bool) -> Self {
        Self {
            ephemeral,
            head: RwLock::default(),
        }
    }

    pub(crate) fn current(&self) -> Result<Policy> {
        let head = self.head.read().map_err(storage)?;
        match head.as_ref() {
            Some(h) => Ok(h.policy.clone()),
            None => effective_policy(&Policy::default(), self.ephemeral),
        }
    }

    pub(crate) fn fold(&self, entry: &Entry, writer: &Durable) -> Result<()> {
        let env = decode(entry)?;
        let choice = &env.choice;
        let mut guard = self.head.write().map_err(storage)?;
        let head = guard.as_ref();
        if choice.tag(writer)? != env.seal
            || choice.revision
                != head
                    .map_or(0, |h| h.revision)
                    .checked_add(1)
                    .ok_or_else(Error::storage)?
            || choice.prior != head.map_or([0; 32], |h| h.seal)
            || head.is_some_and(|h| h.policy == choice.policy)
            || effective_policy(&choice.policy, self.ephemeral)? != choice.policy
        {
            return Err(Error::storage());
        }
        *guard = Some(env.into());
        Ok(())
    }

    pub(super) fn configure(
        &self,
        c: &mut Connection,
        owner: &InstallationOwnership,
        writer: &Durable,
        policy: &Policy,
    ) -> Result<()> {
        let policy = effective_policy(policy, self.ephemeral)?;
        if self.current()? == policy {
            return owner.current().then_some(()).ok_or_else(Error::forbidden);
        }
        // A joined handle may already own SQLite and be reading policy.
        // Keep that lock order and recheck the choice under the writer.
        let sql = c
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(storage)?;
        let mut guard = self.head.write().map_err(storage)?;
        let head = guard.as_ref();
        if !owner.current() {
            return Err(Error::forbidden());
        }
        if head.is_some_and(|h| h.policy == policy) {
            return Ok(());
        }
        let choice = Choice {
            revision: head
                .map_or(0, |h| h.revision)
                .checked_add(1)
                .ok_or_else(Error::storage)?,
            prior: head.map_or([0; 32], |h| h.seal),
            at: crate::now().checked_mul(1000).ok_or_else(Error::storage)?,
            policy,
        };
        let env = Envelope {
            seal: choice.tag(writer)?,
            choice,
        };
        let fact = env.fact()?;
        let tx = MovementTransaction::new(sql);
        writer.append_application(&tx, &fact).map_err(storage)?;
        if !owner.current() {
            return Err(Error::forbidden());
        }
        tx.commit().map_err(storage)?;
        *guard = Some(env.into());
        Ok(())
    }
}

impl Store {
    /// Stage validated server configuration before activation. Binding must
    /// recover any previous revision before deciding whether to append.
    pub fn stage_record_retention_for_activation(&self, policy: &Policy) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let _activation = owner.session_activation.lock().map_err(storage)?;
        if !owner.current() || owner.session_writer.get().is_some() {
            return Err(Error::forbidden());
        }
        let policy = effective_policy(policy, self.is_ephemeral())?;
        *owner.startup_record_policy.lock().map_err(storage)? = Some(policy);
        Ok(())
    }

    pub(crate) fn apply_startup_record_retention(
        &self,
        owner: &InstallationOwnership,
    ) -> Result<()> {
        let policy = owner.startup_record_policy.lock().map_err(storage)?.clone();
        if let Some(policy) = policy {
            // Activation is serialized. A failed append leaves this choice
            // staged for the same writer's recovery retry.
            self.configure_record_retention(&policy)?;
            *owner.startup_record_policy.lock().map_err(storage)? = None;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use connect_protocol::record_retention::Lifetime;

    fn named(seconds: u32) -> Policy {
        Policy {
            name: format!("short-{seconds}"),
            metadata: Lifetime::After { seconds },
            ..Policy::default()
        }
    }

    #[test]
    fn installed_policy_is_private_idempotent_and_restored_before_new_terminal_snapshots() {
        let dir = tempfile::tempdir().unwrap();
        // Exercise startup staging before binding the installation writer.
        let store = Store::initialize(&dir.path().join("db.sqlite3"), Default::default()).unwrap();
        store
            .stage_record_retention_for_activation(&named(60))
            .unwrap();
        store.load_runtime_memberships().unwrap();
        // Standalone settings can never be updated by activation or a runtime change.
        store
            .connection()
            .unwrap()
            .execute_batch(
                "CREATE TEMP TRIGGER block_policy BEFORE UPDATE ON main.record_retention_settings
             BEGIN SELECT RAISE(ABORT,'legacy policy write'); END;",
            )
            .unwrap();
        let writer = crate::artifacts::bind_test_writer(&store, &[]);
        assert_eq!(store.runtime_record_retention().unwrap(), named(60));
        assert!(store
            .stage_record_retention_for_activation(&named(90))
            .is_err());
        store.configure_record_retention(&named(60)).unwrap();
        store.configure_record_retention(&named(90)).unwrap();
        assert!(store.configure_record_retention(&named(0)).is_err());
        assert_eq!(store.runtime_record_retention().unwrap(), named(90));
        let entries =
            connect_durable::session_journal::application_recovery(&store.connection().unwrap(), 0)
                .unwrap();
        assert_eq!(entries.len(), 2);
        assert!(entries.iter().all(|e| e.fact.is_record_policy()
            && Store::check_record_entry(e).is_ok()
            && crate::records::mutations::journal::inventory(e)
                .unwrap()
                .is_none()));
        let probe = Journal::new(false);
        assert!(probe.fold(&entries[1], &writer).is_err());
        probe.fold(&entries[0], &writer).unwrap();
        assert!(probe.fold(&entries[0], &writer).is_err());
        let mut forged = decode(&entries[1]).unwrap();
        forged.choice.policy = named(120);
        let mut changed = entries[1].clone();
        changed.fact = forged.fact().unwrap();
        assert!(probe.fold(&changed, &writer).is_err());
        changed.fact.actor_k = 1;
        assert!(Store::check_record_entry(&changed).is_err());
        assert_eq!(probe.current().unwrap(), named(60));
        let copy = dir.path().join("backup.sqlite3");
        store.backup(&copy).unwrap();
        let reopened = Store::open_owned_for_test(&copy, Default::default()).unwrap();
        let _recovered = crate::artifacts::bind_test_writer(&reopened, &[]);
        reopened.load_runtime_memberships().unwrap();
        assert_eq!(reopened.runtime_record_retention().unwrap(), named(90));
        reopened.configure_record_retention(&named(90)).unwrap();
        assert_eq!(
            connect_durable::session_journal::application_recovery(
                &reopened.connection().unwrap(),
                0
            )
            .unwrap(),
            entries
        );
    }

    #[test]
    fn failed_policy_append_preserves_previous_choice_and_retry_revision() {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&dir.path().join("db.sqlite3"), Default::default())
                .unwrap();
        let _writer = crate::artifacts::bind_test_writer(&store, &[]);
        store.load_runtime_memberships().unwrap();
        store
            .connection()
            .unwrap()
            .execute_batch(
                "CREATE TEMP TRIGGER block_policy BEFORE INSERT ON main.durable_journal_facts
             WHEN NEW.subject_kind=29 BEGIN SELECT RAISE(ABORT,'blocked policy'); END;",
            )
            .unwrap();
        assert!(store.configure_record_retention(&named(90)).is_err());
        assert_eq!(store.runtime_record_retention().unwrap(), Policy::default());
        store
            .connection()
            .unwrap()
            .execute_batch("DROP TRIGGER block_policy")
            .unwrap();
        store.configure_record_retention(&named(90)).unwrap();
        assert_eq!(store.runtime_record_retention().unwrap(), named(90));
        let rows =
            connect_durable::session_journal::application_recovery(&store.connection().unwrap(), 0)
                .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].fact.revision, Some(1));
    }

    #[test]
    fn ephemeral_policy_clamps_before_sealing_and_never_writes_the_file_marker() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ephemeral");
        let owner = Store::acquire_ephemeral_ownership(&path).unwrap();
        let marker = std::fs::read(&path).unwrap();
        let store = Store::initialize_ephemeral(&path, Default::default(), &owner).unwrap();
        let _writer = crate::artifacts::bind_test_writer(&store, &[]);
        store.load_runtime_memberships().unwrap();
        store.configure_record_retention(&named(60)).unwrap();
        let p = store.runtime_record_retention().unwrap();
        assert_eq!(p.metadata, Lifetime::After { seconds: 60 });
        assert_eq!(p.transcript, Lifetime::After { seconds: 3600 });
        store.configure_record_retention(&named(60)).unwrap();
        let entries =
            connect_durable::session_journal::application_recovery(&store.connection().unwrap(), 0)
                .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(decode(&entries[0]).unwrap().choice.policy, p);
        assert_eq!(std::fs::read(&path).unwrap(), marker);
    }

    /// ALIGN-026 P2, P3, P5: replay rejects a correctly sealed choice that
    /// repeats the policy, breaks the prior-seal chain, or was never clamped.
    /// Each negative vector differs from a folding positive in one field.
    #[test]
    fn replay_rejects_repeated_unchained_and_unclamped_sealed_choices() {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&dir.path().join("db.sqlite3"), Default::default())
                .unwrap();
        let writer = crate::artifacts::bind_test_writer(&store, &[]);
        store.load_runtime_memberships().unwrap();
        store.configure_record_retention(&named(60)).unwrap();
        let entries =
            connect_durable::session_journal::application_recovery(&store.connection().unwrap(), 0)
                .unwrap();
        let [first] = entries.as_slice() else {
            panic!("one policy choice")
        };
        let sealed = |entry: &Entry, choice: Choice| {
            let env = Envelope {
                seal: choice.tag(&writer).unwrap(),
                choice,
            };
            let mut next = entry.clone();
            next.fact = env.fact().unwrap();
            assert!(check(&next).is_ok(), "the vector itself is well formed");
            next
        };
        let head = decode(first).unwrap();
        let second = |policy: Policy, prior: [u8; 32]| Choice {
            revision: 2,
            prior,
            at: head.choice.at + 1,
            policy,
        };
        let fresh = || {
            let probe = Journal::new(false);
            probe.fold(first, &writer).unwrap();
            probe
        };
        // P2: the same policy again, correctly chained and sealed.
        let repeated = sealed(first, second(named(60), head.seal));
        assert!(fresh().fold(&repeated, &writer).is_err());
        // P3: a new policy whose prior is not the head's seal.
        let unchained = sealed(first, second(named(90), [7; 32]));
        assert!(fresh().fold(&unchained, &writer).is_err());
        // Positive control: the same change chained to the head folds.
        let probe = fresh();
        probe
            .fold(&sealed(first, second(named(90), head.seal)), &writer)
            .unwrap();
        assert_eq!(probe.current().unwrap(), named(90));
        // P5: an ephemeral installation folds only an effective (clamped)
        // policy. The raw request seals and decodes but is not effective.
        let raw = named(60);
        let clamped = effective_policy(&raw, true).unwrap();
        assert_ne!(raw, clamped);
        let first_choice = |policy: Policy| Choice {
            revision: 1,
            prior: [0; 32],
            at: head.choice.at,
            policy,
        };
        let unclamped = sealed(first, first_choice(raw));
        assert!(Journal::new(true).fold(&unclamped, &writer).is_err());
        let ephemeral = Journal::new(true);
        ephemeral
            .fold(&sealed(first, first_choice(clamped.clone())), &writer)
            .unwrap();
        assert_eq!(ephemeral.current().unwrap(), clamped);
    }
}
