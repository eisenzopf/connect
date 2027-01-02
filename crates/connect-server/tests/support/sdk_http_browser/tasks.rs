//! Tasks: one connect-task/1 command.
use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn browser_sdk_tasks_functions_match_http() {
    let stage = Stage::start().await;
    stage
        .group(
            "tasks",
            &["Client.tasks.command"],
            &["task_create", "task_get"],
            json!({}),
        )
        .await;
    stage.close().await;
}
