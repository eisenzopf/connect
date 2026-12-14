//! The receiver media profile sends up to six signed releases on the
//! same socket. They are independent of command replies. Only the test
//! which already verified the first notice can subscribe to exact repeats.
use super::*;

pub(super) struct Releases {
    first: Value,
    ids: Vec<String>,
}

impl Releases {
    fn entry(&mut self, frame: &Value) -> bool {
        if frame["type"] != "connection.ready" || frame.get("in_reply_to").is_some() {
            return false;
        }
        for key in ["cid", "sid", "connid", "operation_id", "payload"] {
            if self.first[key] != frame[key] {
                return false;
            }
        }
        let Some(id) = frame["id"].as_str() else {
            return false;
        };
        if self.ids.len() >= 6 || self.ids.iter().any(|previous| previous == id) {
            return false;
        }
        self.ids.push(id.to_owned());
        true
    }
}

impl Peer {
    pub(super) async fn expect_release_repeat(&mut self, first: &Envelope, ready: &Value) {
        assert_eq!(first.kind(), "connection.ready");
        assert!(first.original().get("in_reply_to").is_none());
        for key in ["cid", "sid", "connid", "operation_id"] {
            assert!(ready[key].is_string());
            assert_eq!(first.original()[key], ready[key]);
        }
        assert!(self.releases.is_none());
        let mut releases = Releases {
            first: first.original().clone(),
            ids: vec![first.id().to_string()],
        };
        let next = self.read_verified().await;
        assert!(
            releases.entry(next.original()),
            "Expected identical signed receiver release"
        );
        self.releases = Some(releases);
    }

    pub(super) async fn read(&mut self) -> Envelope {
        if self.releases.is_none() {
            return self.read_verified().await;
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let frame = self.read_verified().await;
                if frame.kind() != "connection.ready" {
                    return frame;
                }
                assert!(
                    self.releases.as_mut().unwrap().entry(frame.original()),
                    "Foreign, changed or excessive receiver release"
                );
            }
        })
        .await
        .expect("Signed reply deadline including release retries")
    }
}

#[test]
fn only_the_same_unaddressed_release_with_a_fresh_id_can_repeat() {
    let frame = json!({"type":"connection.ready", "id":"a","cid":"conversation","sid":"session","connid":"target","operation_id":"original","payload":{"receiver_video_release":{"floor":"first"}}});
    let mut releases = Releases {
        first: frame.clone(),
        ids: vec!["a".into()],
    };
    assert!(!releases.entry(&frame));
    let mut next = frame;
    next["id"] = json!("b");
    for key in [
        "type",
        "in_reply_to",
        "cid",
        "sid",
        "connid",
        "operation_id",
        "payload",
    ] {
        let mut changed = next.clone();
        changed[key] = json!("other");
        assert!(!releases.entry(&changed), "{key}");
    }
    for id in ["b", "c", "d", "e", "f"] {
        next["id"] = json!(id);
        assert!(releases.entry(&next));
    }
    next["id"] = json!("g");
    assert!(!releases.entry(&next));
}
