//! One function for each administration path of the HTTP interface.
//!
//! Every function sends exactly one request through the administrative
//! client's own application connection and hands back the server's answer.
//! Nothing is repeated, kept or waited for here. A changing call sends the
//! operation ID of its `MutationOptions`; a caller who got no answer repeats
//! the same call with the same ID.
use super::*;
use crate::application::{
    credential_issuance::{CredentialIssueOutcome, CredentialIssueRequest},
    incoming_contacts::{IncomingContactCommand, IncomingContactOutcome, IncomingContactSelection},
    record_mutations,
};
use connect_protocol::enrollment::{EnrollmentOffer, EnrollmentRequest, EnrollmentRevocation};
use connect_protocol::user_delegation::{UserDelegationOutcome, UserDelegationRequest};

/// The body of `POST /v2/credentials` without its operation ID.
#[derive(Clone, Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IssueScopedCredential {
    pub identity_id: String,
    pub operations: Vec<String>,
    pub recipients: Vec<String>,
    pub expires_at: i64,
}
/// The body of `POST /v2/enrollments` without its operation ID.
#[derive(Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApproveEnrollment {
    pub completion_operation_id: String,
    pub identity_id: String,
    pub device: connect_protocol::provisioning::DeviceSpec,
    pub key_id: String,
    pub algorithm: connect_protocol::provisioning::SigningAlgorithm,
    pub public_key: String,
    pub transport: connect_protocol::enrollment::EnrollmentTransport,
    pub endpoint_address: String,
    pub capabilities: Vec<String>,
    pub browser_origin: Option<String>,
    pub operations: Vec<String>,
    pub recipients: Vec<String>,
    pub credential_expires_at: i64,
    pub challenge_expires_at: i64,
}
/// The `list` command of `POST /v2/incoming-contacts`. One page for one call.
#[derive(Clone, Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListIncomingContacts {
    pub after: Option<String>,
    pub limit: u32,
}
/// The `get` command of `POST /v2/incoming-contacts`.
#[derive(Clone, Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GetIncomingContact {
    pub contact_id: String,
}
/// The `resolve` command of `POST /v2/incoming-contacts` without its operation ID.
#[derive(Clone, Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolveIncomingContact {
    pub contact_id: String,
    pub candidate_id: String,
    pub expected_revision: u64,
}
/// The `reject` command of `POST /v2/incoming-contacts` without its operation ID.
#[derive(Clone, Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RejectIncomingContact {
    pub contact_id: String,
    pub expected_revision: u64,
    pub reason: String,
}
/// The body of `POST /v2/user-delegations` without its operation ID.
#[derive(Clone, Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IssueUserDelegation {
    pub identity_id: String,
    pub operations: Vec<String>,
    pub recipients: Vec<String>,
    pub expires_at: i64,
}
/// The `redact` body of `POST /v2/records/{id}/mutations` without its
/// operation ID and record.
#[derive(Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RedactRecord {
    pub conversation_id: String,
    pub session_id: String,
    pub expected_revision: u64,
    pub sources: Vec<record_mutations::Source>,
}
/// The `delete` body of `POST /v2/records/{id}/mutations` without its
/// operation ID and record.
#[derive(Clone, Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeleteRecord {
    pub conversation_id: String,
    pub session_id: String,
    pub expected_revision: u64,
}

/// The one request a submission carries to the owner of the connection.
pub(super) enum Call {
    Provision(Box<ProvisioningCommand>),
    Credential(CredentialIssueRequest),
    ApproveEnrollment(Box<EnrollmentRequest>),
    RevokeEnrollment {
        enrollment_id: String,
        operation_id: String,
    },
    IncomingContact(IncomingContactCommand),
    Delegation(UserDelegationRequest),
    Record(record_mutations::Request),
}
pub(super) enum Answer {
    Provisioned(ProvisioningOutcome),
    Credential(CredentialIssueOutcome),
    Offer(Box<EnrollmentOffer>),
    Revocation(EnrollmentRevocation),
    IncomingContact(IncomingContactOutcome),
    Delegation(UserDelegationOutcome),
    Record(record_mutations::Outcome),
}
impl Call {
    /// Exactly one HTTP request, to the path that belongs to this call.
    pub(super) async fn send(
        self,
        application: &mut ApplicationClient,
        stop: CancellationToken,
    ) -> crate::Result<Answer> {
        Ok(match self {
            Self::Provision(command) => {
                Answer::Provisioned(application.provision_with_cancel(*command, stop).await?)
            }
            Self::Credential(request) => Answer::Credential(
                application
                    .issue_scoped_credential_with_cancel(request, stop)
                    .await?,
            ),
            Self::ApproveEnrollment(request) => Answer::Offer(Box::new(
                application
                    .approve_enrollment_with_cancel(*request, stop)
                    .await?,
            )),
            Self::RevokeEnrollment {
                enrollment_id,
                operation_id,
            } => Answer::Revocation(
                application
                    .revoke_enrollment_with_cancel(&enrollment_id, &operation_id, stop)
                    .await?,
            ),
            Self::IncomingContact(command) => Answer::IncomingContact(
                application
                    .incoming_contact_command_with_cancel(command, stop)
                    .await?,
            ),
            Self::Delegation(request) => Answer::Delegation(
                application
                    .issue_user_delegation_as_answered(request, stop)
                    .await?,
            ),
            Self::Record(request) => {
                Answer::Record(application.mutate_record_with_cancel(request, stop).await?)
            }
        })
    }
}

fn key(options: &MutationOptions, command: &str, scope: OperationScope) -> Result<OperationKey> {
    let key = OperationKey {
        operation_id: options.operation_id.clone(),
        command: command.into(),
        scope,
    };
    // These calls are not journalled commands and carry no extensions.
    if options.extensions.is_some() {
        return Err(Error::request(ErrorKind::Validation, Some(&key), false));
    }
    Ok(key)
}
fn record_scope(conversation_id: &str, session_id: &str) -> Result<OperationScope> {
    Ok(OperationScope {
        conversation_id: Some(conversation_id.parse()?),
        session_id: Some(session_id.parse()?),
        connection_id: None,
    })
}
fn unexpected(key: Option<&OperationKey>) -> Error {
    Error::request(ErrorKind::Protocol, key, true)
}

impl AdministrativeClient {
    async fn change(
        &self,
        call: Call,
        key: &OperationKey,
        options: MutationOptions,
    ) -> Result<Answer> {
        self.application
            .submit(call, Some(key), options.request)
            .await
    }

    /// `POST /v2/credentials`. The answer holds a secret: never log it.
    pub async fn issue_scoped_credential(
        &self,
        input: IssueScopedCredential,
        options: MutationOptions,
    ) -> Result<CredentialIssueOutcome> {
        let key = key(&options, "credential.issue", OperationScope::default())?;
        let call = Call::Credential(CredentialIssueRequest {
            operation_id: options.operation_id.as_str().into(),
            identity_id: input.identity_id,
            operations: input.operations,
            recipients: input.recipients,
            expires_at: input.expires_at,
        });
        match self.change(call, &key, options).await? {
            Answer::Credential(issued) => Ok(issued),
            _ => Err(unexpected(Some(&key))),
        }
    }

    /// `POST /v2/enrollments`. The offer holds a challenge: never log it.
    pub async fn approve_enrollment(
        &self,
        input: ApproveEnrollment,
        options: MutationOptions,
    ) -> Result<EnrollmentOffer> {
        let key = key(&options, "enrollment.approve", OperationScope::default())?;
        let call = Call::ApproveEnrollment(Box::new(EnrollmentRequest {
            operation_id: options.operation_id.as_str().into(),
            completion_operation_id: input.completion_operation_id,
            identity_id: input.identity_id,
            device: input.device,
            key_id: input.key_id,
            algorithm: input.algorithm,
            public_key: input.public_key,
            transport: input.transport,
            endpoint_address: input.endpoint_address,
            capabilities: input.capabilities,
            browser_origin: input.browser_origin,
            operations: input.operations,
            recipients: input.recipients,
            credential_expires_at: input.credential_expires_at,
            challenge_expires_at: input.challenge_expires_at,
        }));
        match self.change(call, &key, options).await? {
            Answer::Offer(offer) => Ok(*offer),
            _ => Err(unexpected(Some(&key))),
        }
    }

    /// `POST /v2/enrollments/{id}/revoke`.
    pub async fn revoke_enrollment(
        &self,
        enrollment_id: &str,
        options: MutationOptions,
    ) -> Result<EnrollmentRevocation> {
        let key = key(&options, "enrollment.revoke", OperationScope::default())?;
        let call = Call::RevokeEnrollment {
            enrollment_id: enrollment_id.into(),
            operation_id: options.operation_id.as_str().into(),
        };
        match self.change(call, &key, options).await? {
            Answer::Revocation(revoked) => Ok(revoked),
            _ => Err(unexpected(Some(&key))),
        }
    }

    /// `POST /v2/incoming-contacts`, command `list`. One page; the caller
    /// follows `next` with another call.
    pub async fn list_incoming_contacts(
        &self,
        input: ListIncomingContacts,
        options: RequestOptions,
    ) -> Result<IncomingContactOutcome> {
        self.read_incoming_contact(
            IncomingContactCommand::List {
                after: input.after,
                limit: input.limit,
            },
            options,
        )
        .await
    }

    /// `POST /v2/incoming-contacts`, command `get`.
    pub async fn incoming_contact(
        &self,
        input: GetIncomingContact,
        options: RequestOptions,
    ) -> Result<IncomingContactOutcome> {
        self.read_incoming_contact(
            IncomingContactCommand::Get {
                contact_id: input.contact_id,
            },
            options,
        )
        .await
    }

    async fn read_incoming_contact(
        &self,
        command: IncomingContactCommand,
        options: RequestOptions,
    ) -> Result<IncomingContactOutcome> {
        match self
            .application
            .submit(Call::IncomingContact(command), None, options)
            .await?
        {
            Answer::IncomingContact(outcome) => Ok(outcome),
            _ => Err(unexpected(None)),
        }
    }

    /// `POST /v2/incoming-contacts`, command `resolve`.
    pub async fn resolve_incoming_contact(
        &self,
        input: ResolveIncomingContact,
        options: MutationOptions,
    ) -> Result<IncomingContactOutcome> {
        let key = key(
            &options,
            "incoming-contact.resolve",
            OperationScope::default(),
        )?;
        let call =
            Call::IncomingContact(IncomingContactCommand::Resolve(IncomingContactSelection {
                operation_id: options.operation_id.as_str().into(),
                contact_id: input.contact_id,
                candidate_id: input.candidate_id,
                expected_revision: input.expected_revision,
            }));
        match self.change(call, &key, options).await? {
            Answer::IncomingContact(outcome) => Ok(outcome),
            _ => Err(unexpected(Some(&key))),
        }
    }

    /// `POST /v2/incoming-contacts`, command `reject`.
    pub async fn reject_incoming_contact(
        &self,
        input: RejectIncomingContact,
        options: MutationOptions,
    ) -> Result<IncomingContactOutcome> {
        let key = key(
            &options,
            "incoming-contact.reject",
            OperationScope::default(),
        )?;
        let call = Call::IncomingContact(IncomingContactCommand::Reject {
            operation_id: options.operation_id.as_str().into(),
            contact_id: input.contact_id,
            expected_revision: input.expected_revision,
            reason: input.reason,
        });
        match self.change(call, &key, options).await? {
            Answer::IncomingContact(outcome) => Ok(outcome),
            _ => Err(unexpected(Some(&key))),
        }
    }

    /// `POST /v2/user-delegations`. The server names the person from the
    /// credential. The answer holds a secret: never log it.
    pub async fn issue_user_delegation(
        &self,
        input: IssueUserDelegation,
        options: MutationOptions,
    ) -> Result<UserDelegationOutcome> {
        let key = key(&options, "delegation.issue", OperationScope::default())?;
        let call = Call::Delegation(UserDelegationRequest {
            operation_id: options.operation_id.as_str().into(),
            identity_id: input.identity_id,
            operations: input.operations,
            recipients: input.recipients,
            expires_at: input.expires_at,
        });
        match self.change(call, &key, options).await? {
            Answer::Delegation(issued) => Ok(issued),
            _ => Err(unexpected(Some(&key))),
        }
    }

    /// `POST /v2/records/{id}/mutations`, action `redact`.
    pub async fn redact_record(
        &self,
        record_id: &str,
        input: RedactRecord,
        options: MutationOptions,
    ) -> Result<record_mutations::Outcome> {
        let scope = record_scope(&input.conversation_id, &input.session_id)?;
        let key = key(&options, "record.redact", scope)?;
        let call = Call::Record(record_mutations::Request {
            operation_id: options.operation_id.as_str().into(),
            conversation_id: input.conversation_id,
            session_id: input.session_id,
            uuid: record_id.into(),
            expected_revision: input.expected_revision,
            action: record_mutations::Action::Redact {
                sources: input.sources,
            },
        });
        match self.change(call, &key, options).await? {
            Answer::Record(receipt) => Ok(receipt),
            _ => Err(unexpected(Some(&key))),
        }
    }

    /// `POST /v2/records/{id}/mutations`, action `delete`.
    pub async fn delete_record(
        &self,
        record_id: &str,
        input: DeleteRecord,
        options: MutationOptions,
    ) -> Result<record_mutations::Outcome> {
        let scope = record_scope(&input.conversation_id, &input.session_id)?;
        let key = key(&options, "record.delete", scope)?;
        let call = Call::Record(record_mutations::Request {
            operation_id: options.operation_id.as_str().into(),
            conversation_id: input.conversation_id,
            session_id: input.session_id,
            uuid: record_id.into(),
            expected_revision: input.expected_revision,
            action: record_mutations::Action::Delete,
        });
        match self.change(call, &key, options).await? {
            Answer::Record(receipt) => Ok(receipt),
            _ => Err(unexpected(Some(&key))),
        }
    }
}
