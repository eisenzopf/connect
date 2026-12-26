//! The signed target's original WSS peer can retire its own adopted route.
//! The driver join, adapter receipt, Session retirement and journal response
//! must agree. Route absence alone cannot turn an unknown outcome into success.
use super::*;

const END: &str = "rtc-adopted-end";
const STALE: &str = "rtc-adopted-end-stale";

#[derive(Clone, Copy)]
pub(super) enum Release {
    Joined,
    #[cfg(feature = "test-support")]
    Lost,
}
impl Release {
    pub(super) fn lost(self) -> bool {
        !matches!(self, Self::Joined)
    }
}

pub(super) struct Control {
    cid: String,
    candidate: String,
    pub(super) revision: u64,
    stale: String,
    release: Release,
}

impl Control {
    fn request(&self, operation: &str, revision: u64) -> Value {
        let mut request = scoped(
            &self.cid,
            0,
            "connection.end",
            operation,
            revision,
            json!({"reason_code":0,"reason":"local adopted RTC complete"}),
        );
        request["connid"] = json!(self.candidate);
        request
    }

    async fn observed(&self, target: &mut Peer, operation: &str, request: Value) -> Value {
        let id = target.send(request, true).await;
        let frame = target.read().await;
        assert_eq!(frame.kind(), "operation.updated", "{:?}", frame.original());
        let payload = &frame.original()["payload"];
        assert_eq!(payload["operation_id"], operation);
        assert_eq!(payload["command_type"], "connection.end");
        assert!(payload["record_id"].as_str().is_some_and(|s| !s.is_empty()));
        let ack = target.read().await;
        assert_eq!(ack.kind(), "ack");
        for reply in [&frame, &ack] {
            assert_eq!(reply.original()["in_reply_to"], id);
            assert_eq!(reply.original()["cid"], self.cid);
            assert_eq!(reply.original()["sid"], "http3-media-session");
            assert_eq!(reply.original()["connid"], self.candidate);
        }
        payload.clone()
    }

    pub(super) async fn admit(
        f: &Fixture,
        config: &CanonicalClientConfig,
        target: &mut Peer,
        cid: &str,
        operation: &str,
        record: &str,
        candidate: &str,
        host: &Arc<SignalingHost>,
        release: Release,
    ) -> Self {
        let moved = signed_original_status(target, cid, operation).await;
        assert_eq!(moved["record_id"], record);
        assert_eq!(moved["state"], "completed");
        assert_eq!(moved["result"]["connection_id"], candidate);
        let revision = moved["result"]["native_activation"]["stream_revision"]
            .as_u64()
            .unwrap();
        assert!(revision > 0);
        let mut control = Self {
            cid: cid.into(),
            candidate: candidate.into(),
            revision,
            stale: String::new(),
            release,
        };
        let mut sibling = Peer::open_config(f, config).await;
        // Same signed device, operation ID, payload and current revision.
        // Refusal must not consume the original socket's logical mutation.
        denied_ready(&mut sibling, control.request(END, revision)).await;
        sibling.socket.close(None).await.unwrap();
        drop(sibling);
        let denied = control
            .observed(target, STALE, control.request(STALE, revision + 1))
            .await;
        assert_eq!(denied["state"], "failed");
        assert_eq!(denied["problem"]["code"], "conflict");
        assert!(denied.get("result").is_none());
        control.stale = denied["record_id"].as_str().unwrap().to_owned();
        assert_ne!(control.stale, record);
        assert_eq!(host.adapter().route_count(), 2);
        assert_eq!(host.available_slots(), 1);
        assert_eq!(host.adapter().total_allocations(), 3);
        control
    }

    pub(super) async fn issue(
        self,
        f: &Fixture,
        host: &Arc<SignalingHost>,
        target: &mut Peer,
        retained: &mut Peer,
        initiator: &str,
    ) {
        let before = session_role_snapshot(retained, &self.cid, initiator).await;
        #[cfg(feature = "test-support")]
        let (session, original, survivor) = {
            let session = f
                .server
                .service
                .canonical_session_metadata_for_test("http3-media-session")
                .unwrap();
            let state = session.read().unwrap();
            assert_eq!(state.connections.len(), 2);
            let id = |ours| {
                state
                    .connections
                    .iter()
                    .find(|(_, c)| (c.participant_id.as_str() == initiator) == ours)
                    .unwrap()
                    .0
                    .clone()
            };
            (session.clone(), id(true), id(false))
        };
        #[cfg(not(feature = "test-support"))]
        let _ = f;
        #[cfg(feature = "test-support")]
        if self.release.lost() {
            host.lose_next_replacement_join_for_test();
        }
        let answer = self
            .observed(target, END, self.request(END, self.revision))
            .await;
        assert_ne!(answer["record_id"], self.stale);
        assert_eq!(answer["expected_revision"], self.revision);
        if self.release.lost() {
            assert_eq!(answer["state"], "unknown");
            assert!(answer.get("result").is_none());
        } else {
            assert_eq!(answer["state"], "completed");
            assert_eq!(
                answer["result"],
                json!({"connection_id":self.candidate,"ended":true})
            );
            assert!(answer.get("problem").is_none());
        }
        #[cfg(feature = "test-support")]
        assert_eq!(host.replacement_join_lost_for_test(), self.release.lost());

        let mut get = envelope("operation.get", json!({"operation_id":END}));
        get["cid"] = json!(self.cid);
        get["sid"] = json!("http3-media-session");
        get["connid"] = json!(self.candidate);
        let status = self.observed(target, END, get).await;
        for key in ["record_id", "state", "revision", "result", "problem"] {
            assert_eq!(answer.get(key), status.get(key), "status mismatch on {key}");
        }
        assert_eq!(
            self.observed(target, END, self.request(END, self.revision))
                .await,
            answer
        );
        timeout(Duration::from_secs(5), async {
            loop {
                let retired = host.adapter().route_count() == 1 && host.available_slots() == 2;
                #[cfg(feature = "test-support")]
                let retired = retired && session.read().unwrap().connections.len() == 1;
                if retired {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Only the retained RTC route should remain");
        assert_eq!(host.adapter().total_allocations(), 3);
        #[cfg(feature = "test-support")]
        {
            assert!(!host.adapter().is_connection_live(&original));
            assert!(host.adapter().is_connection_live(&survivor));
            assert!(session.read().unwrap().connections.contains_key(&survivor));
        }
        let after = session_role_snapshot(retained, &self.cid, initiator).await;
        assert_eq!(after.1, before.1);
        assert!(after.0 >= before.0);
    }
}
