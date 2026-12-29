//! A routed adapter uses the installation's command host outside SQLite.
//! The ordinary adapter re-admits the credential. The Task adapter receives
//! an existing scoped admission and may not re-acquire its reservations.
use super::*;
use connect_protocol::session_control::{Request, SessionView};
use connect_protocol::transitions::OperationRecord;

type Handler =
    dyn Fn(String, Request, Option<String>) -> Result<(OperationRecord, SessionView)> + Send + Sync;
type JoinHandler = dyn Fn(crate::RuntimeConsultationJoin) -> Result<()> + Send + Sync;
type TaskHandler = dyn Fn(crate::RuntimeTaskSession) -> Result<()> + Send + Sync;
type CallHandler = dyn Fn(crate::RuntimeRoutedAdmission) -> Result<()> + Send + Sync;
#[derive(Default)]
pub(super) struct Routed {
    joins: RwLock<Option<Arc<JoinHandler>>>,
    tasks: RwLock<Option<Arc<TaskHandler>>>,
    calls: RwLock<Option<Arc<CallHandler>>>,
    handler: RwLock<Option<Arc<Handler>>>,
    hosts: OnceLock<crate::EndpointRuntime>,
}

impl Store {
    /// The service supplies only the prepared installation's Endpoint hosts.
    /// Selection never searches unrelated credentials belonging to an identity.
    pub fn install_routed_assistant_hosts(&self, endpoints: &crate::EndpointRuntime) -> Result<()> {
        if endpoints.restricts_assistants() {
            let owner = self.require_runtime_owner()?;
            owner
                .memberships
                .1
                .hosts
                .set(endpoints.clone())
                .map_err(|_| Error::new("conflict", "Routed assistant hosts already installed"))?;
        }
        Ok(())
    }

    pub(crate) fn routed_assistant(
        &self,
        c: &rusqlite::Connection,
        conversation: &str,
        identity: &str,
        caller: &str,
    ) -> Result<crate::Actor> {
        let assistant = crate::session_routes::vapi_assistant(c, conversation, identity)?
            .ok_or_else(Error::forbidden)?;
        let owner = self.require_runtime_owner()?;
        // A connector, where selected, remains a ceiling on the issuer even
        // when the installation has a more broadly scoped assistant host.
        let delegate = crate::session_routes::context_actor(c, conversation, identity)?;
        if let Some(hosts) = owner.memberships.1.hosts.get() {
            let selected = hosts.routed_assistant(c, identity, &assistant, caller)?;
            if delegate.is_none() {
                return Ok(selected);
            }
        }
        delegate.ok_or_else(Error::forbidden)
    }

    /// A configured consultation needs both independently admitted Session
    /// receipts in one append. Never dispatch its commands separately.
    pub fn install_runtime_consultation_joins(
        &self,
        command: impl Fn(crate::RuntimeConsultationJoin) -> Result<()> + Send + Sync + 'static,
    ) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        *owner
            .memberships
            .1
            .joins
            .write()
            .map_err(|_| Error::storage())? = Some(Arc::new(command));
        Ok(())
    }

    pub(crate) fn run_consultation_join(&self, join: crate::RuntimeConsultationJoin) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let run = owner
            .memberships
            .1
            .joins
            .read()
            .map_err(|_| Error::storage())?
            .clone()
            .ok_or_else(|| {
                Error::new("authority-busy", "Consultation Session host is unavailable")
            })?;
        run(join)
    }

    /// A routed incoming call needs its invitation and its acceptance in one
    /// append. Never dispatch the two commands separately.
    pub fn install_runtime_routed_admissions(
        &self,
        command: impl Fn(crate::RuntimeRoutedAdmission) -> Result<()> + Send + Sync + 'static,
    ) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        *owner
            .memberships
            .1
            .calls
            .write()
            .map_err(|_| Error::storage())? = Some(Arc::new(command));
        Ok(())
    }

    pub(crate) fn run_routed_admission(&self, call: crate::RuntimeRoutedAdmission) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let run = owner
            .memberships
            .1
            .calls
            .read()
            .map_err(|_| Error::storage())?
            .clone()
            .ok_or_else(|| Error::new("authority-busy", "Session host is unavailable"))?;
        run(call)
    }

    /// A task already has a narrower Session admission. Never fall back to
    /// the ordinary adapter, which has no custody of the task receipt.
    pub fn install_runtime_task_sessions(
        &self,
        command: impl Fn(crate::RuntimeTaskSession) -> Result<()> + Send + Sync + 'static,
    ) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        *owner
            .memberships
            .1
            .tasks
            .write()
            .map_err(|_| Error::storage())? = Some(Arc::new(command));
        Ok(())
    }
    pub(crate) fn run_task_session(&self, task: crate::RuntimeTaskSession) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let run = owner
            .memberships
            .1
            .tasks
            .read()
            .map_err(|_| Error::storage())?
            .clone()
            .ok_or_else(|| Error::new("authority-busy", "Task Session host is unavailable"))?;
        run(task)
    }

    pub fn install_runtime_session_commands(
        &self,
        command: impl Fn(String, Request, Option<String>) -> Result<(OperationRecord, SessionView)>
            + Send
            + Sync
            + 'static,
    ) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        *owner
            .memberships
            .1
            .handler
            .write()
            .map_err(|_| Error::storage())? = Some(Arc::new(command));
        Ok(())
    }

    pub fn run_routed_session_command(
        &self,
        credential: &str,
        request: Request,
    ) -> Result<SessionView> {
        self.run_routed_receipt(credential, request, None)
            .map(|(_, view)| view)
    }
    pub(crate) fn run_routed_receipt(
        &self,
        credential: &str,
        request: Request,
        implicit_issuer: Option<String>,
    ) -> Result<(OperationRecord, SessionView)> {
        let owner = self.require_runtime_owner()?;
        let run = owner
            .memberships
            .1
            .handler
            .read()
            .map_err(|_| Error::storage())?
            .clone()
            .ok_or_else(|| Error::new("authority-busy", "Session host is unavailable"))?;
        run(credential.into(), request, implicit_issuer)
    }
}
