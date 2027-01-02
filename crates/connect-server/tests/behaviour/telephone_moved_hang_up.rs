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

/// The time to come back after the last hang-up.
const TIME_TO_RETURN: Duration = Duration::from_secs(30);

/// Who comes back, on new devices, before that time is over.
#[derive(Clone, Copy, PartialEq)]
enum Return {
    /// The owner alone, on a device that sends and waits to hear others.
    Alone,
    /// The owner alone, on a device that only sends.
    SendingOnly,
    /// Both people, and nobody asks to hear the other.
    Both,
    /// Both people, and each asks to hear the other.
    BothHearing,
}

/// Everybody has hung up after `hung_up`, and `who` comes back and speaks until
/// well after the time to come back. Returns the saved end of the call, if it
/// ended, and how long after `hung_up` that was seen.
async fn end_after_return(
    host: &Host,
    call: &Call,
    (floor, hung_up): (i64, Instant),
    who: Return,
) -> Option<(String, Duration)> {
    tokio::time::sleep(Duration::from_secs(2)).await;
    let cid = &call.cid;
    let mut back = if who == Return::SendingOnly {
        let (config, _) = host.device(&host.owner.identity_id, "came-back", &["stream.subscribe"]);
        let mut client = CanonicalClient::open(config.clone()).await.unwrap();
        let offer = json!({"substrate":"quic","capabilities":pcmu_capabilities(),
            "streams_offered":[{"id":"back-voice","kind":"audio","direction":"sendonly",
            "codec_preferences":["g.711-mu"]}]});
        let scope = (cid.as_str(), SESSION);
        let handle = offer_audio_with(&mut client, scope, "back-offer", "came-back", offer).await;
        wait_completed(host, &config.credential, cid, "back-offer").await;
        Party::new(client, "came-back", handle, 0x6261_636b)
    } else {
        come_back(host, cid).await
    };
    let mut other = None;
    if matches!(who, Return::Both | Return::BothHearing) {
        let config = call.remote_config.clone();
        let mut client = CanonicalClient::open(config.clone()).await.unwrap();
        let handle = join_audio(&mut client, cid, "other-offer", "other-back", "other-voice").await;
        wait_completed(host, &config.credential, cid, "other-offer").await;
        let mut party = Party::new(client, "other-back", handle, 0x6f74_6865);
        if who == Return::BothHearing {
            let (reader, _) = host.device(&host.owner.identity_id, "return-reader", &[]);
            let mine = (&mut back, "back-voice");
            hear_each_other(&reader, cid, mine, (&mut party, "other-voice")).await;
        }
        other = Some(party);
    }
    let back_after = hung_up.elapsed();
    assert!(back_after < TIME_TO_RETURN / 2, "back after {back_after:?}");
    let mut end = None;
    while end.is_none() && hung_up.elapsed() < TIME_TO_RETURN + Duration::from_secs(12) {
        for _ in 0..10 {
            back.speak()
                .expect("the returning device lost its connection");
            if let Some(other) = &mut other {
                other.speak().expect("the other device lost its connection");
            }
            tokio::time::sleep(AUDIO_FRAME_PERIOD).await;
        }
        let ended = saved_of(host, floor, ENDED, 1, Duration::ZERO).await;
        end = ended.into_iter().next().map(|e| (e, hung_up.elapsed()));
    }
    let _ = back.client.shutdown().await;
    if let Some(other) = other {
        let _ = other.client.shutdown().await;
    }
    end
}

/// The last to hang up is the phone that the owner had moved to.
async fn return_after_a_phone(who: Return) -> Option<(String, Duration)> {
    let moved = Moved::new().await;
    let floor = last_saved(&moved.host);
    moved.call.remote.client.close();
    let left = saved_of(&moved.host, floor, LEFT, 1, Duration::from_secs(10)).await;
    assert_eq!(left.len(), 1, "the other person left: {left:?}");
    let hung_up = Instant::now();
    moved.route.phone.hang_up().await;
    let end = end_after_return(&moved.host, &moved.call, (floor, hung_up), who).await;
    moved.finish().await;
    end
}

/// No phone was in the call.
async fn return_without_a_phone(who: Return) -> Option<(String, Duration)> {
    let mut host = Host::start("EdDSA").await;
    let (call, person) = call_with_consultant(&mut host).await;
    let floor = last_saved(&host);
    let hung_up = Instant::now();
    call.old.client.close();
    call.remote.client.close();
    let end = end_after_return(&host, &call, (floor, hung_up), who).await;
    let _ = person.client.shutdown().await;
    close(call).await;
    host.finish().await;
    end
}

/// Today's rule (contracts/native-lifecycle-profile.md): the time to come back
/// stops only once the sound of a returning device has flowed in
/// every direction it negotiated. Whoever hears nobody does not stop it.
fn assert_ended_on_time(end: Option<(String, Duration)>) {
    let (end, after) = end.expect("the call went on");
    assert!(end.contains("reconnect-grace-expired"), "{end}");
    assert!(after >= TIME_TO_RETURN, "ended after {after:?}");
}

fn assert_goes_on(end: Option<(String, Duration)>) {
    assert!(end.is_none(), "the call ended: {end:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn by_todays_rule_an_owner_back_alone_does_not_keep_the_call() {
    assert_ended_on_time(return_without_a_phone(Return::Alone).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn by_todays_rule_an_owner_back_alone_does_not_keep_the_call_after_a_phone() {
    assert_ended_on_time(return_after_a_phone(Return::Alone).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn by_todays_rule_two_people_back_who_do_not_ask_to_hear_lose_the_call() {
    assert_ended_on_time(return_without_a_phone(Return::Both).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn by_todays_rule_two_people_back_who_do_not_ask_to_hear_lose_the_call_after_a_phone() {
    assert_ended_on_time(return_after_a_phone(Return::Both).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owner_back_on_a_device_that_only_sends_keeps_the_call() {
    assert_goes_on(return_without_a_phone(Return::SendingOnly).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owner_back_on_a_device_that_only_sends_keeps_the_call_after_a_phone() {
    assert_goes_on(return_after_a_phone(Return::SendingOnly).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_people_back_who_hear_each_other_keep_the_call() {
    assert_goes_on(return_without_a_phone(Return::BothHearing).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_people_back_who_hear_each_other_keep_the_call_after_a_phone() {
    assert_goes_on(return_after_a_phone(Return::BothHearing).await);
}
