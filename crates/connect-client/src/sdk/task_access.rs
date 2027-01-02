//! Task access for the developer who owns a task, and the transport
//! discovery read: the two calls of `Client` that use the application part
//! of the configuration on a route of their own.
//!
//! One request for one call. The answer of an issue holds a bearer; it is
//! never logged (`ProtectedTaskGrant` prints no secret).
use super::*;
use connect_protocol::canonical_discovery::{self as discovery, TransportDiscovery};
use connect_protocol::canonical_http as canonical;
use connect_protocol::tasks::{
    GrantDefinition, TaskAccessCommand, TaskAccessOutcome, TaskAccessRequest, TaskAccessResponse,
    TASK_ACCESS_PROFILE,
};

/// The `issue` form of `POST /v1/task-access` without its request ID.
#[derive(Clone, Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IssueTaskAccess {
    pub definition: GrantDefinition,
}
/// The `revoke` form of `POST /v1/task-access`.
#[derive(Clone, Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RevokeTaskAccess {
    pub grant_id: String,
}

/// The closed list of refusals this route gives; any other code is not an
/// answer of this route.
fn refusal(error: connect_protocol::Error) -> crate::ClientError {
    match error.code.as_str() {
        "unauthorized"
        | "forbidden"
        | "unsupported-profile"
        | "request-conflict"
        | "conflict"
        | "storage-unavailable"
        | "capacity-exceeded"
        | "transport-uncertain"
        | "invalid-request"
        | "not-found"
        | "task-expired" => crate::ClientError::Application(connect_protocol::Error::new(
            &error.code,
            "Task access was refused",
        )),
        _ => crate::ClientError::Protocol,
    }
}

impl Client {
    async fn task_access(
        &self,
        command: TaskAccessCommand,
        key: OperationKey,
        options: MutationOptions,
    ) -> Result<TaskAccessOutcome> {
        if options.extensions.is_some() {
            return Err(Error::request(ErrorKind::Validation, Some(&key), false));
        }
        let request = TaskAccessRequest::new(command);
        request
            .validate(chrono::Utc::now().timestamp())
            .map_err(|_| Error::request(ErrorKind::Validation, Some(&key), false))?;
        let body = serde_json::to_vec(&request)
            .map_err(|_| Error::request(ErrorKind::Validation, Some(&key), false))?;
        let (status, bytes) = self
            .application_route(
                reqwest::Method::POST,
                "/v1/task-access",
                body,
                Some(key.clone()),
                options.request,
            )
            .await?;
        let unexpected = || Error::request(ErrorKind::Protocol, Some(&key), true);
        let response: TaskAccessResponse =
            serde_json::from_slice(&bytes).map_err(|_| unexpected())?;
        if response.profile != TASK_ACCESS_PROFILE {
            return Err(unexpected());
        }
        // This route answers some refusals with status 200: the body decides.
        match response.result {
            Ok(outcome) if status == 200 => Ok(outcome),
            Ok(_) => Err(unexpected()),
            Err(error) => Err(administration::application_error(
                refusal(error),
                Some(&key),
            )),
        }
    }

    /// `POST /v1/task-access`, action `issue`. The operation ID of the
    /// options is the request ID of the issue.
    pub async fn issue_task_access(
        &self,
        input: IssueTaskAccess,
        options: MutationOptions,
    ) -> Result<TaskAccessOutcome> {
        let key = OperationKey {
            operation_id: options.operation_id.clone(),
            command: "task-access.issue".into(),
            scope: OperationScope::default(),
        };
        let command = TaskAccessCommand::Issue {
            request_id: options.operation_id.as_str().into(),
            definition: input.definition,
        };
        match self.task_access(command, key.clone(), options).await? {
            issued @ TaskAccessOutcome::Issued(_) => Ok(issued),
            TaskAccessOutcome::Revoked { .. } => {
                Err(Error::request(ErrorKind::Protocol, Some(&key), true))
            }
        }
    }

    /// `POST /v1/task-access`, action `revoke`. The route takes no request
    /// ID for a revocation: the grant names it, and the operation ID of the
    /// options only names the call in an error.
    pub async fn revoke_task_access(
        &self,
        input: RevokeTaskAccess,
        options: MutationOptions,
    ) -> Result<TaskAccessOutcome> {
        let key = OperationKey {
            operation_id: options.operation_id.clone(),
            command: "task-access.revoke".into(),
            scope: OperationScope::default(),
        };
        let grant = input.grant_id.clone();
        let command = TaskAccessCommand::Revoke {
            grant_id: input.grant_id,
        };
        match self.task_access(command, key.clone(), options).await? {
            TaskAccessOutcome::Revoked { grant_id } if grant_id == grant => {
                Ok(TaskAccessOutcome::Revoked { grant_id })
            }
            _ => Err(Error::request(ErrorKind::Protocol, Some(&key), true)),
        }
    }

    /// `GET /v2/discovery`: the transports the server is configured to offer.
    /// The answer installs no trust and grants nothing.
    pub async fn discover_transports(&self, options: RequestOptions) -> Result<TransportDiscovery> {
        let (status, bytes) = self
            .application_route(
                reqwest::Method::GET,
                discovery::PATH,
                Vec::new(),
                None,
                options,
            )
            .await?;
        let unexpected = || Error::request(ErrorKind::Protocol, None, false);
        if bytes.len() > discovery::MAX_RESPONSE_BYTES {
            return Err(unexpected());
        }
        if status != 200 {
            let rejection: canonical::Rejection =
                serde_json::from_slice(&bytes).map_err(|_| unexpected())?;
            if rejection.profile != canonical::PROFILE || rejection.problem.code != status {
                return Err(unexpected());
            }
            return Err(problem_error(
                CanonicalProblem {
                    code: rejection.problem.code.into(),
                    category: rejection.problem.category,
                    reason: rejection.problem.reason,
                },
                None,
            ));
        }
        let value: TransportDiscovery = serde_json::from_slice(&bytes).map_err(|_| unexpected())?;
        value.validate().map_err(|_| unexpected())?;
        Ok(value)
    }
}
