//! The durable port of assistant sessions (C1) and context updates (C2).
//!
//! A narrow trait over connect-durable v3: accept, effect begin and settle,
//! finish, and the deadline close-out. The runtime's `assistant` module
//! decides; this port only writes its intents, one short transaction each,
//! and reads a stored record for replay and for the receipt overlay. It
//! writes no connect-store table. The receipt is stored as the operation's
//! outcome bytes ([`Receipt::encode`]).
use connect_durable as durable;
use connect_session_runtime::assistant::{
    Destination, EffectRef, Key, Receipt, SESSION_COMMAND, UPDATE_COMMAND,
};
use sha2::{Digest, Sha256};

/// Assistant operations are keyed within this tenant: Connect credentials and
/// conversations are installation-wide in the Store today.
pub(crate) const TENANT: &str = "installation";

/// SQL cost of every port call, summed for the measurement test only.
#[cfg(test)]
pub(crate) static TALLY: std::sync::Mutex<durable::Cost> = std::sync::Mutex::new(durable::Cost {
    statements: 0,
    control_statements: 0,
    vm_steps: 0,
});
fn tally(_cost: durable::Cost) {
    #[cfg(test)]
    if let Ok(mut sum) = TALLY.lock() {
        *sum = *sum + _cost;
    }
}

/// Proof that this process accepted the operation and has not finished it,
/// with the keys of the effects it began (live state of the owner, never
/// read back from SQL).
#[derive(Debug)]
pub(crate) struct Operation {
    accepted: durable::Accepted,
    effects: Vec<(String, durable::EffectKey)>,
}

impl Operation {
    /// The key of an effect this operation began.
    pub(crate) fn effect(&self, effect: &EffectRef) -> Option<durable::EffectKey> {
        self.effects
            .iter()
            .find(|(id, _)| *id == effect.id)
            .map(|(_, key)| *key)
    }
}

/// A stored operation, as replay and the receipt overlay read it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Stored {
    pub(crate) state: durable::OperationState,
    pub(crate) code: Option<durable::FailureCode>,
    pub(crate) receipt: Option<Receipt>,
}

#[derive(Debug)]
pub(crate) enum Accepted {
    New(Operation),
    Replay(Stored),
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum PortError {
    #[error("assistant operation conflicts with its stored binding")]
    Conflict,
    #[error("durable store busy")]
    Busy,
    #[error("durable write refused or failed")]
    Failed,
}

impl From<durable::Error> for PortError {
    fn from(error: durable::Error) -> Self {
        match error {
            durable::Error::Conflict(_) => Self::Conflict,
            durable::Error::Busy => Self::Busy,
            _ => Self::Failed,
        }
    }
}

impl PortError {
    /// The protocol error a caller reports (no `From`, which would make
    /// other `?` conversions ambiguous).
    pub(crate) fn protocol(self) -> connect_protocol::Error {
        match self {
            PortError::Conflict => connect_protocol::Error::new(
                "conflict",
                "Logical assistant request is already bound to another destination",
            ),
            PortError::Busy => connect_protocol::Error::new("authority-busy", "Durable store busy"),
            PortError::Failed => connect_protocol::Error::storage(),
        }
    }
}

pub(crate) type PortResult<T> = std::result::Result<T, PortError>;

/// Everything the assistant owner path writes or reads durably.
#[async_trait::async_trait]
pub(crate) trait AssistantDurable: Send + Sync + 'static {
    async fn accept(
        &self,
        key: &Key,
        command: &'static str,
        canonical: &str,
        destination: &Destination,
        expires_at: Option<u64>,
    ) -> PortResult<Accepted>;
    /// Commit the attempt as Submitting before it is sent. The handle comes
    /// back whatever happened, so the operation can still finish.
    async fn begin_effect(
        &self,
        operation: Operation,
        effect: &EffectRef,
    ) -> (Operation, PortResult<()>);
    /// Record the provider's answer once, for an effect an operation began
    /// ([`Operation::effect`]).
    async fn settle_effect(
        &self,
        effect: durable::EffectKey,
        confirmed: bool,
        provider_ref: Option<&str>,
    ) -> PortResult<()>;
    async fn finish(&self, operation: Operation, receipt: &Receipt) -> PortResult<()>;
    /// The deadline passed before any effect: Failed with code `expired`.
    async fn expire(&self, operation: Operation) -> PortResult<()>;
    async fn stored(&self, key: &Key) -> PortResult<Option<Stored>>;
}

fn command(name: &'static str) -> PortResult<durable::Command> {
    match name {
        SESSION_COMMAND => Ok(durable::Command::AssistantSession),
        UPDATE_COMMAND => Ok(durable::Command::AssistantContextUpdate),
        _ => Err(PortError::Failed),
    }
}

/// The durable code of a receipt's failure. The receipt itself, stored as
/// the outcome, keeps the precise problem.
fn failure(receipt: &Receipt) -> Option<durable::FailureCode> {
    receipt.failure_code().map(|code| match code {
        "not-delivered" => durable::FailureCode::Unavailable,
        _ => durable::FailureCode::ProviderFailed,
    })
}

/// The owner's principal key, provisioned on its first operation. Durable
/// v3 keys every operation by principal; the Store's credential binding
/// does not carry the key yet, so it is found by ID inside the transaction
/// (two indexed reads, an insert only the first time).
fn principal(tx: &mut durable::Tx<'_>, owner: &str) -> durable::Result<durable::PrincipalKey> {
    let tenant = match tx.reads().tenant_by_id(TENANT)? {
        Some(tenant) => tenant,
        None => tx.provision_tenant(TENANT)?,
    };
    match tx.reads().principal_by_id(tenant, owner)? {
        Some(principal) => Ok(principal),
        None => tx.provision_principal(tenant, owner),
    }
}

fn stored(record: durable::OperationRecord) -> Stored {
    Stored {
        state: record.state,
        code: record.code,
        receipt: record.outcome.as_deref().and_then(Receipt::decode),
    }
}

#[async_trait::async_trait]
impl AssistantDurable for durable::Durable {
    async fn accept(
        &self,
        key: &Key,
        command_name: &'static str,
        canonical: &str,
        _destination: &Destination,
        expires_at: Option<u64>,
    ) -> PortResult<Accepted> {
        let command = command(command_name)?;
        let owner = key.owner.clone();
        let operation = key.operation.clone().into_bytes();
        let digest: [u8; 32] = Sha256::digest(canonical.as_bytes()).into();
        let expires_at = expires_at.map(|at| at.min(i64::MAX as u64) as i64);
        let done = self
            .write(move |tx| {
                let owner = principal(tx, &owner)?;
                tx.accept(durable::AcceptIntent {
                    owner,
                    operation_id: &operation,
                    command,
                    digest: &digest,
                    session: None,
                    terminal_reserve: None,
                    expires_at,
                })
            })
            .await?;
        tally(done.cost);
        Ok(match done.value {
            durable::Accept::New(accepted) => Accepted::New(Operation {
                accepted,
                effects: Vec::new(),
            }),
            durable::Accept::Replay(record) => Accepted::Replay(stored(record)),
        })
    }

    async fn begin_effect(
        &self,
        operation: Operation,
        effect: &EffectRef,
    ) -> (Operation, PortResult<()>) {
        if operation.effect(effect).is_some() {
            return (operation, Err(PortError::Conflict));
        }
        // The handle goes into the worker's closure and comes back through
        // this slot, also when the closure never ran.
        let slot = std::sync::Arc::new(std::sync::Mutex::new(Some(operation)));
        let inner = slot.clone();
        let written = self
            .write(move |tx| {
                let mut held = inner.lock().map_err(|_| durable::Error::Storage)?;
                let handle = held.as_mut().ok_or(durable::Error::Storage)?;
                tx.begin_effect(
                    &mut handle.accepted,
                    durable::EffectIntent {
                        provider: durable::Provider::Assistant,
                        provider_ref: None,
                    },
                )
            })
            .await;
        let mut operation = slot
            .lock()
            .ok()
            .and_then(|mut held| held.take())
            .expect("the operation handle returns to its slot");
        let result = match written {
            Ok(done) => {
                tally(done.cost);
                operation.effects.push((effect.id.clone(), done.value));
                Ok(())
            }
            Err(error) => Err(PortError::from(error)),
        };
        (operation, result)
    }

    async fn settle_effect(
        &self,
        key: durable::EffectKey,
        confirmed: bool,
        provider_ref: Option<&str>,
    ) -> PortResult<()> {
        let reference = provider_ref.map(str::to_owned);
        let done = self
            .write(move |tx| {
                tx.settle_effect(
                    key,
                    if confirmed {
                        durable::Settlement::Confirmed
                    } else {
                        durable::Settlement::Failed
                    },
                    reference.as_deref(),
                )
            })
            .await?;
        tally(done.cost);
        Ok(())
    }

    async fn finish(&self, operation: Operation, receipt: &Receipt) -> PortResult<()> {
        let document = receipt.encode();
        let code = failure(receipt);
        let done = self
            .write(move |tx| {
                tx.finish(
                    operation.accepted,
                    match code {
                        None => durable::Outcome::Succeeded(Some(&document)),
                        Some(code) => durable::Outcome::Failed {
                            code,
                            payload: Some(&document),
                        },
                    },
                )
            })
            .await?;
        tally(done.cost);
        Ok(())
    }

    async fn expire(&self, operation: Operation) -> PortResult<()> {
        let op = operation.accepted.op();
        let revision = operation.accepted.revision();
        let done = self
            .write(move |tx| {
                tx.close_operation(
                    op,
                    durable::OperationState::Accepted,
                    revision,
                    durable::Close::Expired,
                )
            })
            .await?;
        tally(done.cost);
        Ok(())
    }

    async fn stored(&self, key: &Key) -> PortResult<Option<Stored>> {
        let owner = key.owner.clone();
        let operation = key.operation.clone().into_bytes();
        let done = self
            .read(move |r| {
                let Some(tenant) = r.tenant_by_id(TENANT)? else {
                    return Ok(None);
                };
                let Some(owner) = r.principal_by_id(tenant, &owner)? else {
                    return Ok(None);
                };
                r.operation(owner, &operation)
            })
            .await?;
        tally(done.cost);
        Ok(done.value.map(stored))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use connect_session_runtime::assistant::{
        Lifecycle, Problem, ReceiptPhase, ReceiptState, PROVIDER,
    };

    fn key(op: &str) -> Key {
        Key {
            tenant: TENANT.into(),
            owner: "idn_owner".into(),
            operation: op.into(),
        }
    }
    fn destination() -> Destination {
        Destination {
            conversation: "cnv".into(),
            session: "ses".into(),
            connection: "con".into(),
            generation: 1,
        }
    }
    fn effect(kind: &str, delivery: &str) -> EffectRef {
        EffectRef {
            id: format!("{kind}_{delivery}"),
            provider: PROVIDER,
            idempotency_key: format!("{kind}_{delivery}"),
        }
    }
    pub(crate) fn config(meter: bool) -> durable::Config {
        durable::Config {
            meter,
            busy_timeout: std::time::Duration::from_secs(5),
            ..crate::session_runtime::durable_open::test_config(1)
        }
    }
    fn open(dir: &tempfile::TempDir) -> durable::Durable {
        durable::Durable::open(&dir.path().join("state.sqlite3"), config(false)).unwrap()
    }
    fn receipt(delivery: &str) -> Receipt {
        Receipt {
            delivery: delivery.into(),
            state: ReceiptState::Delivered,
            problem: None,
            provider_ref: Some("ref-1".into()),
            phase: ReceiptPhase::PostCreation,
            parent: None,
            destination: destination(),
            lifecycle: Lifecycle {
                creation_admitted: true,
                creation_confirmed: true,
                export_admitted: true,
                delivery_confirmed: true,
                cleanup_admitted: true,
                cleanup_uncertain: false,
                closed: true,
            },
        }
    }
    async fn accept(
        d: &durable::Durable,
        op: &str,
        canonical: &str,
        expires: Option<u64>,
    ) -> Accepted {
        d.accept(
            &key(op),
            SESSION_COMMAND,
            canonical,
            &destination(),
            expires,
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn accept_effects_and_finish_then_replay_answers_the_stored_receipt() {
        let dir = tempfile::tempdir().unwrap();
        let d = open(&dir);
        let Accepted::New(op) = accept(&d, "op", "canonical", Some(u64::MAX)).await else {
            panic!("new")
        };
        let (op, begun) = d.begin_effect(op, &effect("create", "actx_1")).await;
        begun.unwrap();
        // Counter: the same attempt cannot begin twice.
        let (op, again) = d.begin_effect(op, &effect("create", "actx_1")).await;
        assert_eq!(again, Err(PortError::Conflict));
        // Counter: an effect the operation never began has no key.
        assert_eq!(op.effect(&effect("export", "actx_1")), None);
        let create = op.effect(&effect("create", "actx_1")).unwrap();
        d.settle_effect(create, true, Some("ref-1")).await.unwrap();
        // Counter: a second settle is refused.
        assert!(d.settle_effect(create, true, Some("ref-1")).await.is_err());
        d.finish(op, &receipt("actx_1")).await.unwrap();
        let Accepted::Replay(stored) = accept(&d, "op", "canonical", Some(u64::MAX)).await else {
            panic!("replay")
        };
        assert_eq!(stored.state, durable::OperationState::Succeeded);
        assert_eq!(stored.receipt, Some(receipt("actx_1")));
        // Counter: another binding under the same operation is a conflict.
        assert_eq!(
            d.accept(&key("op"), SESSION_COMMAND, "other", &destination(), None)
                .await
                .unwrap_err(),
            PortError::Conflict
        );
        // Counter: an unknown command name is refused before any write.
        assert_eq!(
            d.accept(&key("x"), "assistant.other", "c", &destination(), None)
                .await
                .unwrap_err(),
            PortError::Failed
        );
        assert_eq!(d.stored(&key("x")).await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_failure_finishes_with_its_code_and_an_expiry_closes_expired() {
        let dir = tempfile::tempdir().unwrap();
        let d = open(&dir);
        let Accepted::New(op) = accept(&d, "rejected", "c", None).await else {
            panic!()
        };
        let mut r = receipt("actx_2");
        r.state = ReceiptState::Failed;
        r.problem = Some(Problem::Rejected);
        d.finish(op, &r).await.unwrap();
        let stored = d.stored(&key("rejected")).await.unwrap().unwrap();
        assert_eq!(stored.code, Some(durable::FailureCode::ProviderFailed));
        assert_eq!(stored.receipt.unwrap().problem, Some(Problem::Rejected));
        let Accepted::New(op) = accept(&d, "late", "c", Some(1)).await else {
            panic!()
        };
        d.expire(op).await.unwrap();
        let stored = d.stored(&key("late")).await.unwrap().unwrap();
        assert_eq!(
            (stored.state, stored.code),
            (
                durable::OperationState::Failed,
                Some(durable::FailureCode::Expired)
            )
        );
        // Counter: another owner does not see the operation.
        let other = Key {
            owner: "idn_other".into(),
            ..key("late")
        };
        assert_eq!(d.stored(&other).await.unwrap(), None);
    }

    /// One initialization-timed session as the host writes it: accept, the
    /// create effect begun and settled (through delivery), then the end
    /// effect begun and settled and the finish. Returns the cost through
    /// delivery and of the whole lifecycle.
    async fn one_lifecycle(d: &durable::Durable, n: usize) -> (durable::Cost, durable::Cost) {
        let delivery = format!("actx_{n}");
        *TALLY.lock().unwrap() = durable::Cost::default();
        let Accepted::New(op) = accept(d, &format!("op-{n}"), "canonical", Some(u64::MAX)).await
        else {
            panic!("new")
        };
        let (op, begun) = d.begin_effect(op, &effect("create", &delivery)).await;
        begun.unwrap();
        let create = op.effect(&effect("create", &delivery)).unwrap();
        d.settle_effect(create, true, Some("call-1")).await.unwrap();
        let delivered = *TALLY.lock().unwrap();
        let (op, begun) = d.begin_effect(op, &effect("end", &delivery)).await;
        begun.unwrap();
        let end = op.effect(&effect("end", &delivery)).unwrap();
        d.settle_effect(end, true, None).await.unwrap();
        d.finish(op, &receipt(&delivery)).await.unwrap();
        (delivered, *TALLY.lock().unwrap())
    }

    /// Durable statements and VM steps of one session (step 6). Run alone:
    /// `--ignored --exact ...assistant_durable_cost`.
    #[tokio::test]
    #[ignore = "measurement"]
    async fn assistant_durable_cost() {
        let dir = tempfile::tempdir().unwrap();
        let d = durable::Durable::open(&dir.path().join("state.sqlite3"), config(true)).unwrap();
        let _ = one_lifecycle(&d, 0).await;
        let (delivered, whole) = one_lifecycle(&d, 1).await;
        println!(
            "durable through delivery: statements {} (data {}) vm steps {}; whole lifecycle: statements {} (data {}) vm steps {}",
            delivered.statements,
            delivered.data_statements(),
            delivered.vm_steps,
            whole.statements,
            whole.data_statements(),
            whole.vm_steps
        );
    }

    /// Wall time of 200 durable lifecycles (median of three runs; each on a
    /// fresh file, only the lifecycle timed). Release build, run alone:
    /// `--ignored --exact ...assistant_durable_wall_time`.
    #[tokio::test]
    #[ignore = "measurement"]
    async fn assistant_durable_wall_time() {
        let mut runs = Vec::new();
        for _ in 0..3 {
            let mut total = std::time::Duration::ZERO;
            for n in 0..200 {
                let dir = tempfile::tempdir().unwrap();
                let d = open(&dir);
                let began = std::time::Instant::now();
                let _ = one_lifecycle(&d, n).await;
                total += began.elapsed();
            }
            runs.push(total);
        }
        runs.sort();
        println!(
            "200 durable assistant lifecycles wall {runs:?} median {:?}",
            runs[1]
        );
    }
}
