//! Tasks: one connect-task/1 command.
use super::*;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "Explicit installed Chrome via CONNECT_GATE6_CHROME; the browser package must be built"]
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
