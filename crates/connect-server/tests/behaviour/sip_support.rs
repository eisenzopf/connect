//! Helpers shared by the SIP behaviour tests: free ports, a real SIP peer and
//! a bounded wait with growing pauses (no fixed-interval polling).

use rvoip_sip::{Config as SipConfig, StreamPeer};
use std::future::Future;
use std::time::Duration;

pub(crate) fn free_udp_address() -> std::net::SocketAddr {
    std::net::UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

/// A real rvoip SIP user agent on its own loopback port.
pub(crate) async fn peer(name: &str) -> (StreamPeer, std::net::SocketAddr) {
    let address = free_udp_address();
    let peer = StreamPeer::with_config(SipConfig::local(name, address.port()))
        .await
        .unwrap();
    (peer, address)
}

/// Wait for `check` to answer, with growing pauses (no fixed-interval loop).
pub(crate) async fn until<T, F, Fut>(limit: Duration, mut check: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    tokio::time::timeout(limit, async {
        let mut pause = Duration::from_millis(5);
        loop {
            if let Some(value) = check().await {
                return value;
            }
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(Duration::from_millis(200));
        }
    })
    .await
    .expect("condition within its deadline")
}
