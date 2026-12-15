//! Bridge for the final receipt of an already-authorized physical transition.
//! Callers have confirmed an effect under the original operation custody.
//! There is no transition command parser or Session update statement here.
use super::*;
use connect_durable::{session_journal::Fact, Durable};
use connect_protocol::session_control::SessionView;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ConfirmedTopology {
    pub session: String,
    pub conversation: String,
    pub issuer: String,
    pub record: String,
    pub base: u64,
    pub handoff: Option<ConfirmedHandoff>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ConfirmedHandoff {
    pub incoming: String,
    pub epoch: u64,
    pub role: String,
    pub outgoing: String,
    pub prior_epoch: u64,
    pub leave: bool,
}

/// RAII ownership of the staged receipt. Dropping an uncommitted Store
/// transaction releases the owner reservation without publishing its delta.
pub struct MovementPublication {
    pub session: SessionView,
    pub journal: Arc<Durable>,
    pub fact: Fact,
    /// Consume the exact Session approval only after all Store work. A
    /// denial still owns the rollback callback and never publishes a view.
    pub precommit: Option<Box<dyn FnOnce() -> Result<()> + Send>>,
    pub finish: Option<Box<dyn FnOnce(Result<Option<i64>>) -> Result<()> + Send>>,
}
impl Drop for MovementPublication {
    fn drop(&mut self) {
        if let Some(finish) = self.finish.take() {
            let _ = finish(Ok(None));
        }
    }
}
pub(crate) struct PendingMovement {
    pub session: SessionView,
    staged: MovementPublication,
}
impl PendingMovement {
    pub(crate) fn commit(
        mut self,
        tx: connect_durable::MovementTransaction<'_>,
        committed: impl FnOnce(),
    ) -> Result<()> {
        let approve = self.staged.precommit.take().ok_or_else(Error::storage)?;
        if let Err(error) = approve() {
            drop(tx);
            return Err(error);
        }
        let finish = self.staged.finish.take().ok_or_else(Error::storage)?;
        match tx.commit() {
            Ok(seq) => {
                committed();
                finish(Ok(Some(seq)))
            }
            Err(_) => {
                let _ = finish(Err(Error::storage()));
                Err(Error::storage())
            }
        }
    }
}
type Handler = dyn Fn(ConfirmedTopology) -> Result<MovementPublication> + Send + Sync;
#[derive(Default)]
pub(super) struct Publication(OnceLock<Arc<Handler>>);
impl Store {
    pub fn install_topology_publication(
        &self,
        publish: impl Fn(ConfirmedTopology) -> Result<MovementPublication> + Send + Sync + 'static,
    ) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        owner
            .memberships
            .2
             .0
            .set(Arc::new(publish))
            .map_err(|_| Error::storage())
    }
    pub(crate) fn stage_confirmed_topology(
        &self,
        tx: &connect_durable::MovementTransaction<'_>,
        record: &connect_protocol::transitions::OperationRecord,
        issuer: &str,
        base: u64,
        handoff: Option<ConfirmedHandoff>,
    ) -> Result<PendingMovement> {
        let owner = self.require_runtime_owner()?;
        let run = owner.memberships.2 .0.get().ok_or_else(Error::storage)?;
        let change = ConfirmedTopology {
            session: record.session_id.clone().ok_or_else(Error::forbidden)?,
            conversation: record
                .conversation_id
                .clone()
                .ok_or_else(Error::forbidden)?,
            issuer: issuer.to_owned(),
            record: record.record_id.clone(),
            base,
            handoff,
        };
        let staged = run(change)?;
        let next = staged.session.clone();
        if next.topology_revision != base.checked_add(1).ok_or_else(Error::storage)? {
            return Err(Error::new(
                "conflict",
                "Movement has a different topology revision",
            ));
        }
        if !owner
            .session_writer
            .get()
            .is_some_and(|bound| bound.durable.ptr_eq(&Arc::downgrade(&staged.journal)))
        {
            return Err(Error::forbidden());
        }
        staged
            .journal
            .append_confirmed_movement(tx, &staged.fact)
            .map_err(|_| Error::storage())?;
        Ok(PendingMovement {
            session: next,
            staged,
        })
    }
}
