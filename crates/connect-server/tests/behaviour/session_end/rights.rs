//! Who learns that a Session has already ended, and who is only refused.
use super::*;

pub(super) fn refusal<T>(result: connect_client::Result<T>) -> (String, String) {
    match result {
        Err(ClientError::Application(e)) => (e.code.to_string(), e.message.to_string()),
        Err(error) => panic!("unexpected failure {error:?}"),
        Ok(_) => panic!("unexpected acceptance"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_participants_ending_at_once_commit_one_end_and_only_a_manager_learns_of_it() {
    let mut r = room(guest_scope(), vec![]).await;
    let mut host = http(&r.f, &r.f.client.credential).await;
    let mut guest = http(&r.f, &r.guest_config.credential).await;
    let (first, second) = tokio::join!(
        host.session_command(end(&r.cid, SESSION, "host-end", 1)),
        guest.session_command(end(&r.cid, SESSION, "guest-end", 1))
    );
    match (first, second) {
        // The guest was judged either while still present or after the End.
        (Ok(_), lost) => {
            let lost = refusal(lost);
            assert!(
                matches!(lost.0.as_str(), "conflict" | "forbidden"),
                "guest {lost:?}"
            );
        }
        (lost, Ok(_)) => assert_eq!(refusal(lost).0, "conflict", "host"),
        (first, second) => panic!("neither End committed: {first:?} {second:?}"),
    }
    let ended = guest
        .session_command(end(&r.cid, SESSION, "guest-again", 2))
        .await;
    let unknown = guest
        .session_command(end(&r.cid, "never-opened", "guest-unknown", 2))
        .await;
    let ended = refusal(ended);
    assert_eq!(ended.0, "forbidden");
    assert_eq!(ended, refusal(unknown));
    let manager = host
        .session_command(end(&r.cid, SESSION, "host-again", 2))
        .await;
    assert_eq!(refusal(manager).0, "conflict");
    r.guest.close();
    r.host.close();
    r.f.server.shutdown().await.unwrap();
}
