//! Bridge authenticated transport adapters to the canonical Session host.
//! No Store connection or authority fence crosses the asynchronous call.
use crate::canonical_runtime::Runtime;
use connect_protocol::{session_control::Action, Error, Result};
use std::sync::Arc;
use tokio::runtime::{Handle, RuntimeFlavor};

impl Runtime {
    pub(super) fn install_routed_adapter(self: &Arc<Self>) -> Result<()> {
        let weak = Arc::downgrade(self);
        let handle = Handle::current();
        self.media.store.install_runtime_session_commands(
            move |credential, mut request, implicit_issuer| {
                let runtime = weak
                    .upgrade()
                    .filter(|r| !r.stop.is_cancelled())
                    .ok_or_else(Error::forbidden)?;
                // A translated operation has no wire revision. Retain the one
                // attached to the original attempt even after later changes.
                // The command owner still authenticates this actor independently.
                if let Some(identity) = implicit_issuer {
                    if !matches!(request.action, Action::Invite { .. }) {
                        let views = &runtime.membership_writer()?.views;
                        request.expected_revision =
                            match views.operation(&identity, &request.operation_id) {
                                Some(original) => original.expected_revision,
                                None => Some(
                                    views
                                        .session(&request.session_id)
                                        .ok_or_else(Error::forbidden)?
                                        .topology_revision,
                                ),
                            };
                    }
                }
                let run = || {
                    let (record, current) = handle.block_on(runtime.run_member_command(
                        credential,
                        request,
                        None,
                        None,
                        || true,
                    ))?;
                    Ok((record, current.session))
                };
                match Handle::try_current() {
                    Ok(current) if current.runtime_flavor() == RuntimeFlavor::MultiThread => {
                        tokio::task::block_in_place(run)
                    }
                    Ok(_) => Err(Error::new(
                        "authority-busy",
                        "Synchronous Session adapter requires a worker",
                    )),
                    Err(_) => run(),
                }
            },
        )
    }
}
