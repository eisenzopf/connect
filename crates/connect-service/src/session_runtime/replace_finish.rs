//! How a replace's [`FinishOutcome`] is written to connect-durable and how a
//! stored record gives its problem back.
//!
//! connect-media mirrors durable's failure codes as [`StoredFailure`] so it
//! stays free of durable and store dependencies; this module is the one
//! place that maps it onto [`durable::FailureCode`] (exhaustively tested).
//!
//! Problem codes live in the existing outcome payload as
//! `{"problem": "<code>"}`, the way the replace binding keeps its client code
//! there: no new table and no new column. The payload is written only when
//! the stored failure does not already name the problem (credential-revoked,
//! uncertain, target-lost, not-published), so every other failed finish
//! stays one UPDATE with no outcome INSERT.
//!
//! `Interrupted` and `Unknown` are not finishes: restart close-out writes
//! them (`Close::Interrupted`, `Close::Unknown`). A live deadline is a
//! finish with durable `Expired`, from Accepted or Committing.

use connect_durable as durable;
use connect_media::replace::{FinishOutcome, FinishProblem, StoredFailure};

/// The durable failure code a [`StoredFailure`] is written as.
pub(crate) fn failure_code(stored: StoredFailure) -> durable::FailureCode {
    match stored {
        StoredFailure::Expired => durable::FailureCode::Expired,
        StoredFailure::Refused => durable::FailureCode::Refused,
        StoredFailure::Forbidden => durable::FailureCode::Forbidden,
        StoredFailure::Conflict => durable::FailureCode::Conflict,
        StoredFailure::Invalid => durable::FailureCode::Invalid,
        StoredFailure::Unavailable => durable::FailureCode::Unavailable,
        StoredFailure::ProviderFailed => durable::FailureCode::ProviderFailed,
        StoredFailure::Timeout => durable::FailureCode::Timeout,
    }
}

/// Only a replace finish has a matching [`StoredFailure`]. Close-out
/// and signed stream selection have their own failure codes.
pub(crate) fn stored_failure(code: durable::FailureCode) -> Option<StoredFailure> {
    Some(match code {
        durable::FailureCode::Interrupted
        | durable::FailureCode::SelectionNotFound
        | durable::FailureCode::SelectionIncompatible => return None,
        durable::FailureCode::Expired => StoredFailure::Expired,
        durable::FailureCode::Refused => StoredFailure::Refused,
        durable::FailureCode::Forbidden => StoredFailure::Forbidden,
        durable::FailureCode::Conflict => StoredFailure::Conflict,
        durable::FailureCode::Invalid => StoredFailure::Invalid,
        durable::FailureCode::Unavailable => StoredFailure::Unavailable,
        durable::FailureCode::ProviderFailed => StoredFailure::ProviderFailed,
        durable::FailureCode::Timeout => StoredFailure::Timeout,
    })
}

/// A finish as connect-durable writes it: an owned payload, borrowed by
/// [`StoredFinish::outcome`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StoredFinish {
    kind: Kind,
    payload: Option<Vec<u8>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Succeeded,
    Failed(durable::FailureCode),
    Cancelled,
}

/// Why a [`FinishOutcome`] is not a finish.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CloseOut {
    /// Restart close-out writes it with `Close::Interrupted`.
    Interrupted,
    /// Restart close-out writes it with `Close::Unknown`.
    Unknown,
}

impl StoredFinish {
    /// What `Tx::finish` writes for `outcome`, or the close-out that owns it.
    pub(crate) fn of(outcome: FinishOutcome) -> Result<StoredFinish, CloseOut> {
        Ok(match outcome {
            FinishOutcome::Committed { result_json } => StoredFinish {
                kind: Kind::Succeeded,
                payload: Some(result_json.into_bytes()),
            },
            FinishOutcome::Failed { problem, .. } => StoredFinish {
                kind: Kind::Failed(failure_code(problem.stored_failure())),
                payload: (!problem.named_by_stored_failure()).then(|| {
                    serde_json::json!({ "problem": problem.code() })
                        .to_string()
                        .into_bytes()
                }),
            },
            FinishOutcome::Cancelled => StoredFinish {
                kind: Kind::Cancelled,
                payload: None,
            },
            FinishOutcome::Interrupted => return Err(CloseOut::Interrupted),
            FinishOutcome::Unknown => return Err(CloseOut::Unknown),
        })
    }

    pub(crate) fn outcome(&self) -> durable::Outcome<'_> {
        let payload = self.payload.as_deref();
        match self.kind {
            Kind::Succeeded => durable::Outcome::Succeeded(payload),
            Kind::Failed(code) => durable::Outcome::Failed { code, payload },
            Kind::Cancelled => durable::Outcome::Cancelled(payload),
        }
    }
}

/// The problem a stored failed record carries: the payload's `problem`,
/// else the problem its stored code names. `None` for any record that is not
/// a failed finish (Interrupted included).
pub(crate) fn problem(record: &durable::OperationRecord) -> Option<FinishProblem> {
    if record.state != durable::OperationState::Failed {
        return None;
    }
    let stored = stored_failure(record.code?)?;
    let Some(payload) = record.outcome.as_deref() else {
        return Some(stored.problem());
    };
    // A present payload refines the stored code. Invalid or contradictory
    // bytes cannot be projected as a different, generic failure.
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Detail {
        problem: String,
    }
    let detail = serde_json::from_slice::<Detail>(payload).ok()?;
    let problem = FinishProblem::from_code(&detail.problem)?;
    (problem.stored_failure() == stored).then_some(problem)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn the_outcome_borrows_the_original_result_buffer() {
        let result_json = serde_json::json!({"detail":"x".repeat(60 * 1024)}).to_string();
        let address = result_json.as_ptr();
        let expected = result_json.len();
        let stored = StoredFinish::of(FinishOutcome::Committed { result_json }).unwrap();
        let durable::Outcome::Succeeded(Some(bytes)) = stored.outcome() else {
            panic!("committed result")
        };
        assert_eq!(bytes.len(), expected);
        assert_eq!(bytes.as_ptr(), address);
    }

    #[test]
    fn every_stored_failure_maps_to_one_durable_code_and_back() {
        let mut hit = BTreeSet::new();
        for stored in StoredFailure::ALL {
            let code = failure_code(stored);
            assert_eq!(stored_failure(code), Some(stored), "{stored:?}");
            assert!(hit.insert(code.code()), "{stored:?} maps to a used code");
        }
        // Every code is either reachable exactly once or is explicitly
        // owned by close-out or stream selection.
        for code in durable::FailureCode::ALL {
            let reachable = hit.contains(&code.code());
            let excluded = matches!(
                code,
                durable::FailureCode::Interrupted
                    | durable::FailureCode::SelectionNotFound
                    | durable::FailureCode::SelectionIncompatible
            );
            assert_eq!(reachable, !excluded, "{code:?}");
            assert_eq!(stored_failure(*code).is_none(), excluded, "{code:?}");
        }
        // Every problem's stored failure is one of them.
        for problem in FinishProblem::ALL {
            let code = failure_code(problem.stored_failure());
            assert_ne!(code, durable::FailureCode::Interrupted, "{problem:?}");
        }
        assert_eq!(
            StoredFinish::of(FinishOutcome::Interrupted),
            Err(CloseOut::Interrupted)
        );
        assert_eq!(
            StoredFinish::of(FinishOutcome::Unknown),
            Err(CloseOut::Unknown)
        );
    }

    fn config(epoch: u64) -> durable::Config {
        durable::Config {
            owner_epoch: epoch,
            installation_id: [0x11; 16],
            id_secret: [0x42; 32],
            ..durable::Config::default()
        }
    }

    fn intent(owner: durable::PrincipalKey, id: &[u8]) -> durable::AcceptIntent<'_> {
        durable::AcceptIntent {
            owner,
            operation_id: id,
            command: durable::Command::ConnectionReplace,
            digest: &[7; 32],
            session: None,
            terminal_reserve: Some(2),
            expires_at: None,
            journal: None,
        }
    }

    /// Through the real connect-durable writer: finish with each problem,
    /// restart (reopen), read through the public read API and replay the
    /// same operation ID. The live reply, the read and the replay give the
    /// same problem code.
    #[tokio::test]
    async fn every_problem_survives_restart_read_and_replay() {
        let dir = tempfile::tempdir().expect("scratch dir");
        let path = dir.path().join("replace-finish.sqlite");
        let first = durable::Durable::open(&path, config(1)).expect("open");
        let owner = first
            .write(|tx| {
                let tenant = tx.provision_tenant("tenant-1")?;
                tx.provision_principal(tenant, "identity-1")
            })
            .await
            .expect("provision")
            .value;
        let mut live = Vec::new();
        for problem in FinishProblem::ALL {
            let id = format!("op-{}", problem.code()).into_bytes();
            let stored = StoredFinish::of(FinishOutcome::Failed {
                stage: "submission".into(),
                problem,
            })
            .expect("a finish");
            let record = first
                .write(move |tx| {
                    let durable::Accept::New(handle) = tx.accept(intent(owner, &id))? else {
                        return Err(durable::Error::Invalid("expected a new operation"));
                    };
                    tx.finish(handle, stored.outcome())
                })
                .await
                .expect("finish")
                .value;
            assert_eq!(problem_code(&record), Some(problem.code()), "live");
            live.push((problem, record.code));
        }
        first.close();

        let second = durable::Durable::open(&path, config(2)).expect("reopen");
        for (problem, code) in live {
            let id = format!("op-{}", problem.code()).into_bytes();
            let read_id = id.clone();
            let read = second
                .read(move |r| r.operation(owner, &read_id))
                .await
                .expect("read")
                .value
                .expect("row");
            assert_eq!(read.code, code);
            assert_eq!(problem_code(&read), Some(problem.code()), "read");
            let replay = second
                .write(move |tx| tx.accept(intent(owner, &id)))
                .await
                .expect("replay")
                .value;
            let durable::Accept::Replay(replayed) = replay else {
                panic!("{problem:?}: expected a replay");
            };
            assert_eq!(problem_code(&replayed), Some(problem.code()), "replay");
            assert_eq!(replayed, read);
            if problem == FinishProblem::CredentialRevoked {
                // A payload problem must agree with the stored code.
                let mut forged = read.clone();
                forged.code = Some(durable::FailureCode::Refused);
                assert_eq!(super::problem(&forged), None);
                let mut interrupted = read;
                interrupted.code = Some(durable::FailureCode::Interrupted);
                assert_eq!(super::problem(&interrupted), None);
            }
        }
        second.close();
    }

    fn problem_code(record: &durable::OperationRecord) -> Option<&'static str> {
        problem(record).map(FinishProblem::code)
    }
}
