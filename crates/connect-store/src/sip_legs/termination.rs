//! Connection events cannot acknowledge a worker's unfinished cleanup.
use super::{journal::Change, Store};
use connect_protocol::Result;

/// Classification retained from the media adapter's terminal event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SipConnectionEnd {
    /// A normal remote or media connection end.
    Ended,
    /// The adapter observed cancellation; its cleanup may still fail.
    Cancelled,
    /// An authoritative connection failure.
    Failed,
}

impl Store {
    /// Persist a normal connection end or failure. Callers observing an
    /// adapter's cancellation should use [`Self::observe_sip_connection_end`]
    /// so its event cannot precede the worker's cleanup receipt.
    pub fn finish_sip_connection(
        &self,
        connection_id: &str,
        failed: bool,
        reason: &str,
    ) -> Result<()> {
        self.observe_sip_connection_end(
            connection_id,
            if failed {
                SipConnectionEnd::Failed
            } else {
                SipConnectionEnd::Ended
            },
            reason,
        )
    }

    /// Persist an observed connection termination without acknowledging local
    /// cancellation before its cleanup receipt. The outbound worker owns
    /// cleanup while a leg is `starting` or `ending`, and may retain an
    /// `uncertain` result. An adapter's cancellation event cannot replace any
    /// of those states: rvoip can publish it before cleanup succeeds or fails.
    /// Normal ends and failures remain authoritative; settled terminal states
    /// cannot be reopened by a later callback or worker result.
    pub fn observe_sip_connection_end(
        &self,
        connection_id: &str,
        end: SipConnectionEnd,
        reason: &str,
    ) -> Result<()> {
        let index = self.telephone()?.sip.clone();
        let Some(id) = index.read()?.connections.get(connection_id).cloned() else {
            return Ok(());
        };
        self.with_sip_leg(&index, &id, |db, row| {
            if row.terminal()
                || (end == SipConnectionEnd::Cancelled
                    && matches!(row.leg.state.as_str(), "starting" | "ending" | "uncertain"))
                || index.read()?.connections.get(connection_id) != Some(&id)
            {
                return Ok(());
            }
            let state = if end == SipConnectionEnd::Failed {
                "failed"
            } else {
                "ended"
            };
            index.commit(
                self,
                db,
                &row,
                Change::Observe {
                    state: state.into(),
                    connection: Some(connection_id.into()),
                    reason: Some(reason.into()),
                },
                i64::MAX,
            )
        })
    }
}
