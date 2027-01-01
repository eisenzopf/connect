//! The phone that somebody moved to has a login of its own. What happens to
//! the login of the device they left is no reason to touch their call.
use super::*;

const MAY: &[&str] = &["stream.subscribe", "stream.unsubscribe", "connection.end"];

type Moved = (Host, PhoneRoute, Call, Transfer, String);

/// A call that its owner moved from a device whose login lasts `seconds`, and
/// a moment at which that login existed already.
async fn moved_from(seconds: i64) -> (Moved, Instant) {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    host.owner = host
        .device_for(&host.owner.identity_id, "left", MAY, seconds)
        .0;
    let issued = Instant::now();
    let call = establish_call(&host).await;
    let (transfer, phone) = transfer_to_phone(&host, &call, &route, "left-behind").await;
    ((host, route, call, transfer, phone), issued)
}

/// Both still hear each other on the same call, twice with a pause between, so
/// that an end that comes late is seen as well.
async fn the_phone_call_goes_on((host, route, mut call, transfer, phone): Moved, why: &str) {
    for round in 0..2 {
        tokio::time::sleep(Duration::from_secs(round)).await;
        let heard = phone_hears(&mut call.remote, &route.phone).await;
        assert!(heard > 30, "{why}: the phone hears {heard}");
        let heard = hears_phone(&route.phone, &mut call.remote).await;
        assert!(heard > 30, "{why}: the phone is heard {heard}");
    }
    assert!(!route.phone.received(Method::Bye), "{why}: hung up");
    assert_eq!(route.phone.calls(), 1, "{why}");
    let state = connection_state(&transfer.reader, &call.cid, &phone).await;
    assert_eq!(state.map(|s| s.0), Some("ready".into()), "{why}");
    close(call).await;
    host.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revoking_the_login_of_the_device_left_behind_does_not_touch_the_phone_call() {
    let (moved, _) = moved_from(600).await;
    moved.0.revoke(&moved.0.owner.credential).await;
    the_phone_call_goes_on(moved, "revoked").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_phone_call_outlives_the_login_of_the_device_left_behind() {
    const LASTS: i64 = 45;
    let (moved, issued) = moved_from(LASTS).await;
    let end = issued + Duration::from_secs(LASTS as u64 + 10);
    assert!(Instant::now() < end - Duration::from_secs(12), "too slow");
    tokio::time::sleep_until(end).await;
    let late = CanonicalClient::open(moved.0.owner.clone()).await;
    assert!(late.is_err(), "the login has not run out");
    the_phone_call_goes_on(moved, "expired").await;
}
