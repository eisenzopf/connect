//! Sound in which every 20 ms frame carries its own number, so that a test can
//! name the frames that somebody did not hear while another person is removed.
use super::*;
use rvoip_uctp::substrate::{pack_rtp_datagram, RtpDatagram, RtpMediaPayload};

/// One and a half seconds of talk.
pub const FRAMES: usize = 75;
/// How long the Store keeps the saved removal to itself: three frames.
const SAVING: Duration = Duration::from_millis(60);

/// Loud PCMU that spells its number in seven marks of two milliseconds.
pub fn numbered(number: usize) -> Vec<u8> {
    let loud = |high: bool| if high { 0x80 } else { 0x00 };
    (0..160)
        .map(|at| match at / 16 {
            bit if bit < 7 => loud(number >> bit & 1 == 1),
            _ => loud(at % 16 < 8),
        })
        .collect()
}

pub fn number(payload: &[u8]) -> usize {
    (0..7)
        .filter(|bit| payload[16 * bit + 8] >= 0x80)
        .fold(0, |number, bit| number | 1 << bit)
}

/// Send frame `number` from a device.
pub fn send_numbered(party: &mut Party, number: usize) {
    party.sequence += 1;
    let packet = pack_rtp_datagram(&RtpDatagram {
        flags: 0,
        stream_local_id: party.handle,
        seq: party.sequence,
        rtp: RtpMediaPayload {
            payload: numbered(number).into(),
            payload_type: 0,
            sequence_number: party.sequence as u16,
            timestamp: party.sequence * 160,
            ssrc: party.ssrc,
        },
    });
    party
        .client
        .send_native_media_datagram(&packet.unwrap())
        .unwrap();
}

/// The number in a datagram that a device received, if it is audible.
pub fn heard_number(datagram: &[u8]) -> Option<usize> {
    let (_, payload, _) = pcmu_payload(datagram)?;
    audible(&payload).then(|| number(&payload))
}

/// Half a second into the talk `identity` is removed from the conversation,
/// and the Store takes three frames to settle what it has saved.
pub async fn removed_slowly(host: &Host, cid: &str, identity: &str) {
    use connect_protocol::membership::{MembershipAction, MembershipRequest};
    const REMOVAL: &str = "removed-while-others-talk";
    let store = host.server().store.clone();
    let service = host.server().service.clone();
    let until = chrono::Utc::now().timestamp() + 600;
    let manager = store
        .issue(
            &host.owner.identity_id,
            connect_store::Scope::operator(),
            until,
        )
        .unwrap()
        .id;
    let now = store.membership_snapshot(&manager, cid).unwrap();
    let gone = now
        .participants
        .iter()
        .find(|person| person.identity_id == identity)
        .unwrap();
    let request = MembershipRequest {
        operation_id: REMOVAL.into(),
        conversation_id: cid.into(),
        expected_revision: now.revision,
        change: MembershipAction::Remove {
            participant_id: gone.participant_id.clone(),
            reason: None,
        },
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (committed, release) = store.hold_committed_change_for_test(REMOVAL);
    let change = tokio::spawn(async move { service.execute_membership(manager, request).await });
    committed.await.unwrap();
    tokio::time::sleep(SAVING).await;
    release.send(()).unwrap();
    change.await.unwrap().unwrap();
}

/// Everybody named here heard every frame of the talk.
pub fn assert_all_heard(heard: [(&str, Vec<usize>); 2]) {
    let mut lost = Vec::new();
    for (who, heard) in &heard {
        // The talk's own first and last frames are faded.
        let missed = (2..FRAMES - 2).filter(|number| !heard.contains(number));
        let missed: Vec<_> = missed.collect();
        println!("{who}: {} frames, missed {missed:?}", heard.len());
        lost.extend(missed.into_iter().map(|number| (*who, number)));
    }
    assert!(lost.is_empty(), "the removal cost {lost:?}");
}
