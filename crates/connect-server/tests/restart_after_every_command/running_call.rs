//! Connections, their streams and the operations of a call with sound.
use super::{connection_offer_support::*, *};

/// A call between the host and a guest who may do everything on their device.
pub(crate) struct Line {
    pub(crate) r: Room,
    pub(crate) watch: Watch,
    pub(crate) host: Person,
    pub(crate) guest: Person,
}

impl Line {
    pub(crate) async fn new(audio: &[&str]) -> Self {
        let mut scope = guest_scope();
        scope.operations.extend(
            [
                "connection.update",
                "capability.advertise",
                "session.update",
                "operation.reconcile",
            ]
            .map(str::to_owned),
        );
        let r = room_with_audio(scope, vec![], audio).await;
        let mut watch = Watch::new(&r.f.config, &r.f.server);
        let host = watch.person(&r.f.server, "the host", &r.f.client.identity_id);
        let guest = watch.reader("the guest", &r.guest_config.credential);
        let stranger = r.f.server.durable_identity("stranger").await.id;
        watch.person(&r.f.server, "the stranger", &stranger);
        watch.room(&r.cid);
        Self {
            r,
            watch,
            host,
            guest,
        }
    }

    pub(crate) async fn restarts(self) {
        let Room { f, host, guest, .. } = self.r;
        drop((host, guest));
        self.watch.restarts(stop(f.server)).await;
    }

    /// Where a command of the guest's device goes now.
    pub(crate) async fn scope(&self, operation: &str) -> CommandScope {
        let revision = self
            .watch
            .stream_revision(&self.guest, &self.r.cid, "guest-conn")
            .await;
        CommandScope {
            expected_revision: Some(revision),
            ..offer_scope(&self.r.cid, "guest-conn", operation)
        }
    }

    async fn ask(
        &mut self,
        kind: &str,
        scope: CommandScope,
        payload: Value,
    ) -> Result<Value, String> {
        answer(self.r.guest.request_value(kind, payload, scope).await)
    }

    async fn did(&mut self, operation: &str, label: &str) {
        let (guest, cid) = (self.guest.clone(), self.r.cid.clone());
        self.watch.did(&guest, &cid, operation, label).await;
    }

    async fn done(&mut self, kind: &str, operation: &str, payload: Value) -> Value {
        let scope = self.scope(operation).await;
        let record = self.ask(kind, scope, payload).await;
        let record = record.unwrap_or_else(|code| panic!("{kind} {operation}: {code}"));
        assert_eq!(record["state"], "completed", "{kind} {operation}: {record}");
        self.did(operation, &format!("{kind}, done")).await;
        record
    }

    async fn refused(&mut self, kind: &str, scope: CommandScope, payload: Value, expected: &str) {
        let operation = scope.operation_id.clone().unwrap();
        let answer = self.ask(kind, scope, payload).await;
        // A device's command is refused at once, or ends as failed.
        let found = match &answer {
            Ok(record) if record["state"] == "failed" => {
                record["problem"]["code"].as_str().unwrap()
            }
            Ok(record) => record["state"].as_str().unwrap(),
            Err(code) => code,
        };
        assert_eq!(found, expected, "{kind} {operation}: {answer:?}");
        self.did(&operation, &format!("{kind}, refused")).await;
    }

    /// The record cannot be saved. The server keeps the result and saves it
    /// with the next record of anybody.
    async fn unsaved_then_done(&mut self, kind: &str, operation: &str, payload: Value) {
        let scope = self.scope(operation).await;
        let fault = self.watch.saves_nothing();
        let answer = self.ask(kind, scope.clone(), payload.clone()).await;
        fault.end();
        assert!(
            !matches!(&answer, Ok(record) if record["state"] == "completed"),
            "{kind} {operation}: completed without a record: {answer:?}"
        );
        self.did(operation, &format!("{kind}, failed")).await;
        let again = format!("{operation}-again");
        self.done(kind, &again, payload).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_every_command_of_a_connection() {
    let mut l = Line::new(&["g.711-mu"]).await;
    let (host, guest, cid) = (l.host.clone(), l.guest.clone(), l.r.cid.clone());

    // An offer to a call that does not exist, and one whose device goes away.
    let mut elsewhere = offer_scope(&cid, "guest-nowhere", "offer-nowhere");
    elsewhere.session_id = Some("no-such-call".into());
    l.refused(
        "connection.offer",
        elsewhere,
        offer_payload("guest-nowhere-voice"),
        "forbidden",
    )
    .await;
    let mut lost = CanonicalClient::open(l.r.guest_config.clone())
        .await
        .unwrap();
    begin_offer(
        &mut lost,
        &cid,
        "guest-lost",
        "offer-lost",
        "guest-lost-voice",
    )
    .await;
    l.did("offer-lost", "connection.offer, offered").await;
    drop(lost);
    let config = l.r.guest_config.clone();
    let ended = cancellation_outcome(&l.r.f, &config, &cid, "offer-lost").await;
    assert!(
        ended.is_some_and(|state| state != OperationState::Completed),
        "{ended:?}"
    );
    l.did("offer-lost", "connection.offer, failed").await;
    // One that is withdrawn before the device confirms it.
    let mut asked = CanonicalClient::open(l.r.guest_config.clone())
        .await
        .unwrap();
    begin_offer(
        &mut asked,
        &cid,
        "guest-asked",
        "offer-asked",
        "guest-asked-voice",
    )
    .await;
    let place = At {
        room: Some(&cid),
        ..Default::default()
    };
    let cancel = json!({"operation_id":"offer-asked","reason":"not needed"});
    l.watch
        .done(&guest, "operation.cancel", "cancel-asked", place, cancel)
        .await;
    cancellation_outcome(&l.r.f, &config, &cid, "offer-asked").await;
    l.did("offer-asked", "connection.offer, cancelled").await;
    drop(asked);

    establish_call(&mut l.r).await;
    l.watch
        .did(&host, &cid, "host-offer", "connection.offer, done")
        .await;
    l.did("guest-offer", "connection.offer, done").await;
    l.watch
        .did(&host, &cid, "host-hears-guest", "stream.subscribe, done")
        .await;
    l.did("guest-hears-host", "stream.subscribe, done").await;

    let update = "connection.update";
    for (name, payload) in [
        ("mute", json!({"action":"mute","streams":["guest-voice"]})),
        (
            "hold",
            json!({"action":"hold","details":{"direction":"inactive"}}),
        ),
        ("resume", json!({"action":"resume"})),
        (
            "unmute",
            json!({"action":"unmute","streams":["guest-voice"]}),
        ),
        (
            "quality",
            json!({"action":"quality","quality_interval_ms":700}),
        ),
    ] {
        let mut late = l.scope(&format!("{name}-too-late")).await;
        late.expected_revision = Some(99);
        l.refused(update, late, payload.clone(), "conflict").await;
        l.unsaved_then_done(update, name, payload).await;
    }
    let other = l.scope("mute-another").await;
    let another = json!({"action":"mute","streams":["host-voice"]});
    l.refused(update, other, another, "refused").await;

    let advertise = "capability.advertise";
    let me = l.r.participants[&l.r.guest_config.identity_id].clone();
    let host_place = l.r.participants[&l.r.f.client.identity_id].clone();
    let can = |who: &str| json!({"by_participant":who,"capabilities":capabilities(),"trigger":"network-adapt"});
    let other = l.scope("advertise-for-another").await;
    l.refused(advertise, other, can(&host_place), "forbidden")
        .await;
    l.unsaved_then_done(advertise, "advertise", can(&me)).await;

    let unsubscribe = "stream.unsubscribe";
    let mut late = l.scope("unsubscribe-too-late").await;
    late.expected_revision = Some(99);
    let hosts = json!({"strm_ids":["host-voice"]});
    l.refused(unsubscribe, late, hosts, "conflict").await;
    let other = l.scope("subscribe-unknown").await;
    let unknown = json!({"subscriptions":[{"strm_id":"no-such-stream"}]});
    l.refused("stream.subscribe", other, unknown, "not-found")
        .await;
    for (kind, operation, payload) in [
        (
            unsubscribe,
            "unsubscribe",
            json!({"strm_ids":["host-voice"]}),
        ),
        (
            "stream.subscribe",
            "subscribe-again",
            json!({"subscriptions":[{"strm_id":"host-voice"}]}),
        ),
    ] {
        let revision = l.scope(operation).await.expected_revision;
        run_control(
            &mut l.r.guest,
            &cid,
            "guest-conn",
            operation,
            revision,
            kind,
            payload,
        )
        .await;
        l.did(operation, &format!("{kind}, done")).await;
    }

    // An ended operation stays as it is, whoever still wants to cancel or settle it.
    let place = At {
        room: Some(&cid),
        ..Default::default()
    };
    let late = json!({"operation_id":"mute-again","reason":"too late"});
    l.watch
        .done(
            &guest,
            "operation.cancel",
            "cancel-too-late",
            place.clone(),
            late,
        )
        .await;
    let unknown = json!({"operation_id":"no-such-operation","reason":"not needed"});
    l.watch
        .refused(
            &guest,
            "operation.cancel",
            "cancel-unknown",
            place.clone(),
            unknown,
            "forbidden",
        )
        .await;
    let word = json!({"operation_id":"mute-again","outcome":"cancelled","evidence_id":"none"});
    l.watch
        .refused(
            &guest,
            "operation.reconcile",
            "settle-without-evidence",
            place,
            word,
            "forbidden",
        )
        .await;

    let why = json!({"reason_code":1000,"reason":"finished"});
    let mut other = offer_scope(&cid, "host-conn", "end-another");
    other.expected_revision = None;
    l.refused("connection.end", other, why, "forbidden").await;
    end_connection(&mut l.r.guest, &cid, "guest-conn", "end").await;
    l.did("end", "connection.end, done").await;
    l.restarts().await;
}
