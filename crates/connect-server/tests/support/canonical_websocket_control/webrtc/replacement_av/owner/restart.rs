//! A moved browser repairs its network path. The restart holds the same slot
//! as every other change of this connection, and one attempt answers it.
use super::super::super::super::ice::{answer, request as unscoped};
use super::commands::{heard, playing};
use super::*;

pub(super) async fn run(
    f: &Fixture,
    host: &SignalingHost,
    config: &CanonicalClientConfig,
    target: &mut Peer,
    browser: &Arc<RvoipPeerConnection>,
    cid: &str,
    candidate: &str,
    revision: u64,
    b: &mut Received,
    c: &mut Received,
) {
    let allocations = host.adapter().total_allocations();
    let routes = host.adapter().route_count();
    for generation in 0..2 {
        let operation = format!("rtc-moved-restart-{generation}");
        let offer = playing(b, c, browser.restart_ice_and_gather())
            .await
            .unwrap();
        let mut input = unscoped(cid, revision, generation, &operation, &offer);
        input["connid"] = json!(candidate);
        let first = playing(b, c, answer(target, input.clone())).await;
        let pending = record(f, config, &operation);
        assert_eq!(pending.state, OperationState::Preparing);
        assert_eq!(pending.effects.len(), 1);
        // The answer was lost. The same operation reads the stored one.
        assert_eq!(playing(b, c, answer(target, input.clone())).await, first);

        // Nothing else may change this connection until it is settled.
        let mut mute = scoped(
            cid,
            0,
            "connection.update",
            &format!("rtc-moved-restart-mute-{generation}"),
            revision,
            json!({"action":"mute","streams":["replacement-audio"]}),
        );
        mute["connid"] = json!(candidate);
        playing(b, c, refused(target, mute, "conflict", 409)).await;
        let mut second = input.clone();
        second["id"] = json!(uuid::Uuid::new_v4().to_string());
        second["operation_id"] = json!(format!("rtc-moved-restart-again-{generation}"));
        playing(b, c, refused(target, second, "conflict", 409)).await;
        assert_eq!(record(f, config, &operation), pending);

        browser.set_remote_answer(&first).await.unwrap();
        let done = playing(b, c, completed(f, config, &operation)).await;
        assert_eq!(done.state, OperationState::Completed);
        assert_eq!((done.effects.len(), done.effects[0].attempt), (1, 1));
        let result = done.result.as_ref().unwrap();
        assert_eq!(result["ice_generation"], generation + 1);
        assert_eq!(result["stream_revision"], revision);
        assert_eq!(result["resources_changed"], false);
        assert!(!result.to_string().contains("a=ice-pwd:"));
        // Fresh frames arrive both ways on the repaired path.
        tokio::time::sleep(Duration::from_millis(300)).await;
        heard(b, c, true).await;
        assert_eq!(playing(b, c, answer(target, input)).await, first);
        assert_eq!(record(f, config, &operation), done);
    }
    assert_eq!(host.adapter().total_allocations(), allocations);
    assert_eq!(host.adapter().route_count(), routes);
}
