//! What the server records once a phone that a call was moved to hangs up.
use super::*;

/// What the journal has saved after fact `floor`, as text.
fn saved_since(host: &Host, floor: i64) -> Vec<(i64, String)> {
    let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY;
    let db = rusqlite::Connection::open_with_flags(&host.config.database, flags).unwrap();
    let mut facts = db
        .prepare("SELECT seq, body FROM durable_journal_facts WHERE seq>?1 ORDER BY seq")
        .unwrap();
    let rows = facts
        .query_map([floor], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, Vec<u8>>(1)?))
        })
        .unwrap();
    rows.map(|row| {
        let (seq, body) = row.unwrap();
        (seq, String::from_utf8_lossy(&body).into_owned())
    })
    .collect()
}

pub(super) fn last_saved(host: &Host) -> i64 {
    saved_since(host, 0).last().map_or(0, |fact| fact.0)
}

/// The saved facts of one kind after `floor`, once `enough` of them are there
/// or the time is over.
async fn saved_of(
    host: &Host,
    floor: i64,
    kind: &str,
    enough: usize,
    within: Duration,
) -> Vec<String> {
    let kind = format!("\"kind\":\"{kind}\"");
    let until = Instant::now() + within;
    loop {
        let found: Vec<_> = saved_since(host, floor)
            .into_iter()
            .filter_map(|(_, body)| body.contains(&kind).then_some(body))
            .collect();
        if found.len() >= enough || Instant::now() >= until {
            return found;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Every fact of one kind after `floor`, a little later.
pub(super) async fn settled(host: &Host, floor: i64, kind: &str) -> Vec<String> {
    tokio::time::sleep(Duration::from_secs(2)).await;
    saved_of(host, floor, kind, usize::MAX, Duration::ZERO).await
}

const LEFT: &str = "session_participant_left";
const ENDED: &str = "session_ended";

/// The owner's phone hangs up while the other person stays. That the owner
/// left is saved at once, with its cause, and only once. The other person
/// stays in a call that goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_phone_that_hangs_up_is_recorded_as_left_while_the_call_goes_on() {
    let moved = Moved::new().await;
    let floor = last_saved(&moved.host);
    moved.route.phone.hang_up().await;
    let left = saved_of(&moved.host, floor, LEFT, 1, Duration::from_secs(5)).await;
    assert_eq!(left.len(), 1, "saved that the owner left: {left:?}");
    assert!(left[0].contains("disconnected"), "the cause: {}", left[0]);
    let left = settled(&moved.host, floor, LEFT).await;
    assert_eq!(left.len(), 1, "saved twice: {left:?}");
    let ended = settled(&moved.host, floor, ENDED).await;
    assert!(ended.is_empty(), "the call ended: {ended:?}");
    moved.finish().await;
}

/// The other person leaves first, then the owner's phone hangs up. Nobody is
/// connected any more, so the call ends when the time to come back is over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_ends_after_the_moved_phone_is_the_last_to_hang_up() {
    let mut moved = Moved::new().await;
    let floor = last_saved(&moved.host);
    let _ = moved.call.remote.client.shutdown().await;
    let left = saved_of(&moved.host, floor, LEFT, 1, Duration::from_secs(10)).await;
    assert_eq!(left.len(), 1, "the other person left: {left:?}");
    moved.route.phone.hang_up().await;
    let hung_up = Instant::now();
    // The time to come back is 30 seconds here.
    let ended = saved_of(&moved.host, floor, ENDED, 1, Duration::from_secs(45)).await;
    assert_eq!(ended.len(), 1, "the call never ended");
    assert!(ended[0].contains("reconnect-grace-expired"), "{}", ended[0]);
    let waited = hung_up.elapsed();
    assert!(waited > Duration::from_secs(20), "ended after {waited:?}");
    let left = settled(&moved.host, floor, LEFT).await;
    assert_eq!(left.len(), 2, "both left: {left:?}");
    let _ = moved.person.client.shutdown().await;
    let _ = moved.call.old.client.shutdown().await;
    moved.host.finish().await;
}

/// Somebody taken out while on their phone left once, and because they were
/// taken out. The phone that is hung up for it adds no second cause.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn someone_taken_out_while_on_the_phone_is_recorded_once_as_taken_out() {
    let moved = Moved::new().await;
    let floor = last_saved(&moved.host);
    remove_owner(&moved.host, &moved.call).await;
    let within = Duration::from_secs(5);
    assert!(moved.route.phone.wait_for(Method::Bye, within).await);
    let left = saved_of(&moved.host, floor, LEFT, 1, within).await;
    assert_eq!(left.len(), 1, "saved that the owner left: {left:?}");
    let left = settled(&moved.host, floor, LEFT).await;
    assert_eq!(left.len(), 1, "saved twice: {left:?}");
    assert!(left[0].contains("kicked"), "the cause: {}", left[0]);
    assert!(!left[0].contains("disconnected"), "the cause: {}", left[0]);
    moved.finish().await;
}
