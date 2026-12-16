//! The admitted claim already makes a crash uncertain. Reserve transport
//! once in Rust, then verify the current credential under its read interval.
use super::{journal, route, VoiceJob};
use crate::Store;
use connect_protocol::{Error, Result};
impl Store {
    pub(super) fn admit_voice_dispatch(&self, job: &VoiceJob) -> Result<bool> {
        let c = self.connection()?;
        let mut configured = route(&c, &job.call.route_id)?;
        configured.enabled = job.route.enabled;
        if configured != job.route {
            return Err(Error::forbidden());
        }
        self.telephone()?.admit(job)
    }
}
pub(super) fn binding(c: &rusqlite::Connection, job: &VoiceJob) -> Result<()> {
    let current = journal::required(c)?.row(&job.call.id)?;
    let mut policy = route(c, &current.call.route_id)?;
    policy.enabled = job.route.enabled;
    if current.call != job.call || current.control != job.control_url || policy != job.route {
        return Err(Error::forbidden());
    }
    Ok(())
}
