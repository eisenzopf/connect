//! connect-task/1 commands over the application HTTP operations.
//! One request for one call, with no discovery before it: a server without
//! the task profile refuses by itself. A command that changes something
//! carries its own request ID.
use super::*;
use connect_protocol::{
    tasks::{TaskCommand, TaskOutcome, TaskRequest},
    Operation as ApplicationCommand, Outcome,
};

impl Client {
    pub async fn task(&self, command: TaskCommand, options: RequestOptions) -> Result<TaskOutcome> {
        let operation = ApplicationCommand::Task {
            request: Box::new(TaskRequest::new(command)),
        };
        match self.application_call(operation.clone(), options).await? {
            Outcome::Task(value) => Ok(*value),
            _ => Err(Error::request(
                ErrorKind::Protocol,
                application_calls::application_key(&operation)?.as_ref(),
                true,
            )),
        }
    }
}
