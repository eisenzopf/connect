pub mod canonical_init;
pub mod canonical_recovery;
mod client_errors;
mod connected_app_init;
pub mod credential_installation;
pub mod credentials;
pub mod demo;
pub mod first_run;
pub mod init;
pub mod recovery;

pub mod media_stdio;
pub mod sdk_stdio;
pub mod stdio;

pub mod agent_access;
#[doc(hidden)]
pub mod media_diagnostics;
pub mod presence;
pub mod provider_chat;
pub mod provisioning;
pub mod request;
pub mod retired;
pub mod task_access;
pub mod task_diagnostics;

pub mod serve;
pub mod vapi_task;

/// Health names the reason. Tell the operator what to do about it.
pub fn explain_restored_copy(outcome: &connect_protocol::Outcome) {
    if let connect_protocol::Outcome::Health {
        readiness: Some(readiness),
        ..
    } = outcome
    {
        let refused =
            |c: &connect_protocol::ComponentReadiness| c.reason == crate::restored_copy::REASON;
        if readiness.components.iter().any(refused) {
            eprintln!("{}", crate::restored_copy::NOTICE);
        }
    }
}
