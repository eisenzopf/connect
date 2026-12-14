//! A receive plan must distinguish a clear, an exact removal and an
//! unchanged program even if all three leave the same physical ports.
use super::*;
use rvoip_core::staged_streams::{
    audio_subscriptions::{AudioSubscription as Audio, AudioSubscriptionChange, MediaStreamRef},
    direct_subscriptions::DirectSubscriptionChange,
};

pub(super) fn same_plan(left: &NativeSubscriptionPlan, right: &NativeSubscriptionPlan) -> bool {
    let a = left.selection();
    let b = right.selection();
    left.changes_resources() == right.changes_resources()
        && left.default_media() == right.default_media()
        && a.expected_revision() == b.expected_revision()
        && a.routing() == b.routing()
        && a.desired() == b.desired()
        && a.required_formats() == b.required_formats()
        && a.same_catalog(b)
}

fn stream(id: &MediaStreamRef) -> Value {
    json!({"connection":id.connection.as_str(), "logical":id.logical.as_str()})
}

fn audio(change: &AudioSubscriptionChange) -> Value {
    match change {
        AudioSubscriptionChange::Subscribe(items) => {
            let targets = items
                .iter()
                .map(|item| match item {
                    Audio::Stream(id) => json!({"stream":stream(id)}),
                    Audio::Connection(id) => json!({"connection":id.as_str()}),
                    Audio::Participant(id) => json!({"participant":id.as_str()}),
                })
                .collect::<Vec<_>>();
            json!({"subscribe":targets})
        }
        AudioSubscriptionChange::Unsubscribe(items) => {
            json!({"unsubscribe":items.iter().map(stream).collect::<Vec<_>>()})
        }
        AudioSubscriptionChange::Clear => json!({"clear":true}),
    }
}

fn direct(change: &DirectSubscriptionChange) -> Value {
    match change {
        DirectSubscriptionChange::Subscribe(items) => {
            let routes = items.iter().map(|route| {
                json!({"source": stream(&route.source), "receiver":route.receiver.as_str()})
            }).collect::<Vec<_>>();
            json!({"subscribe":routes})
        }
        DirectSubscriptionChange::Unsubscribe(items) => {
            json!({"unsubscribe":items.iter().map(|id| id.as_str()).collect::<Vec<_>>()})
        }
        DirectSubscriptionChange::Clear => json!({"clear":true}),
    }
}

pub(super) fn descriptor(plan: &NativeSubscriptionPlan) -> Value {
    let selection = plan.selection();
    let changes = selection.routing();
    json!({
        "revision": selection.expected_revision(),
        "defaults": plan.default_media().iter().copied().map(kind).collect::<Vec<_>>(),
        "selection": changes.selection.as_ref().map(|s| s.requested_media().into_iter().map(kind).collect::<Vec<_>>()),
        "audio": changes.audio.as_ref().map(audio),
        "direct": changes.direct.as_ref().map(direct),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rvoip_core::ids::StreamId;
    fn reference(connection: &str) -> MediaStreamRef {
        MediaStreamRef {
            connection: ConnectionId::from_string(connection),
            logical: StreamId::from_string("mic"),
        }
    }
    #[test]
    fn identical_ports_do_not_collapse_distinct_routing_changes() {
        let first = audio(&AudioSubscriptionChange::Subscribe(vec![Audio::Stream(
            reference("first"),
        )]));
        let second = audio(&AudioSubscriptionChange::Subscribe(vec![Audio::Stream(
            reference("second"),
        )]));
        assert_ne!(first, second);
        assert_ne!(
            first,
            audio(&AudioSubscriptionChange::Unsubscribe(vec![reference(
                "first"
            )]))
        );
        let remove = direct(&DirectSubscriptionChange::Unsubscribe(vec![
            StreamId::from_string("camera"),
        ]));
        assert_eq!(remove, json!({"unsubscribe":["camera"]}));
        assert_ne!(remove, direct(&DirectSubscriptionChange::Clear));
        assert_ne!(Value::Null, direct(&DirectSubscriptionChange::Clear));
        assert_ne!(Value::Null, audio(&AudioSubscriptionChange::Clear));
    }
}
