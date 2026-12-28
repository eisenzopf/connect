//! The writer saves acceptances that arrive together as one group, and gives
//! the whole group back when it refuses one of them. A hang-up that was in
//! such a group is not answered "unavailable" because of the other one: it
//! is handed in again, a few times at most, under the same operation ID.
use super::*;
use replace_support::{call_with, control, scope, Call};

const DEVICE: &str = "codec-target";
/// One more than the server hands a control in again.
const TOO_MANY: usize = 9;

/// The caller's device asks to end its connection. The answer.
async fn hang_up(call: &mut Call, operation: &str) -> rvoip_uctp::v2::Envelope {
    call.old
        .send_value(
            "connection.end",
            json!({"reason_code":1000,"reason":"finished"}),
            scope(&call.cid, Some(DEVICE), Some(operation)),
        )
        .await
        .unwrap();
    control(&mut call.old).await.unwrap()
}

fn lost_groups(call: &Call, arm: Option<usize>) -> usize {
    call.f
        .server
        .service
        .lose_control_groups_for_test(arm)
        .unwrap()
}

async fn close(call: Call) {
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hang_up_whose_group_was_given_back_is_handed_in_again() {
    let mut call = call_with(&["connection.end"]).await;
    lost_groups(&call, Some(3));
    let answer = hang_up(&mut call, "hangs-up").await;
    assert_ne!(answer.kind(), "error", "{}", answer.original());
    assert_eq!(lost_groups(&call, None), 0, "the groups were not met");
    close(call).await;
}

/// The handing in again has an end. The refusal then leaves nothing behind:
/// the same hang-up, asked again by its device, is carried out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hang_up_refused_after_too_many_groups_can_be_asked_again() {
    let mut call = call_with(&["connection.end"]).await;
    lost_groups(&call, Some(TOO_MANY));
    let refused = hang_up(&mut call, "hangs-up").await;
    assert_eq!(refused.kind(), "error", "{}", refused.original());
    assert!(
        refused
            .original()
            .to_string()
            .contains("authority_unavailable"),
        "{}",
        refused.original()
    );
    assert_eq!(lost_groups(&call, None), 0, "handed in more or less often");
    let answer = hang_up(&mut call, "hangs-up").await;
    assert_ne!(answer.kind(), "error", "{}", answer.original());
    close(call).await;
}
