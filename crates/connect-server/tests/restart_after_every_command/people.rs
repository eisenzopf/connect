//! Conversations, their members and messages, and calls before any sound.
use super::*;

const CAPABILITIES: [&str; 1] = ["g.711-mu"];

/// A manager and two members of one conversation, and somebody outside.
struct Office {
    f: Fixture,
    watch: Watch,
    manager: Person,
    member: Person,
    guest: Person,
    stranger: Person,
    /// Identities of the manager, the member, the guest and the stranger.
    identities: [String; 4],
    cid: String,
    /// The member's and the guest's place in the conversation.
    places: [String; 2],
}

fn new_room(people: &[&String]) -> Value {
    let people: Vec<_> = people
        .iter()
        .map(|identity| json!({"identity_id":identity,"role":"participant"}))
        .collect();
    json!({"tenant_id":"tnt_default","policy":"persistent","initial_participants":people})
}
fn place(record: &Value, identity: &str) -> String {
    fn find(value: &Value, identity: &str) -> Option<String> {
        match value {
            Value::Object(o) if o.get("identity_id").is_some_and(|i| i == identity) => {
                o.get("participant_id")?.as_str().map(str::to_owned)
            }
            Value::Object(o) => o.values().find_map(|v| find(v, identity)),
            Value::Array(a) => a.iter().find_map(|v| find(v, identity)),
            _ => None,
        }
    }
    find(record, identity).unwrap_or_else(|| panic!("no {identity} in {record}"))
}
fn room_of(record: &Value) -> String {
    record["cid"].as_str().unwrap().into()
}

impl Office {
    async fn new() -> Self {
        let f = Fixture::with_native_end_scope("EdDSA", 16).await;
        let mut watch = Watch::new(&f.config, &f.server);
        let guest = f.server.durable_identity("guest").await.id;
        let stranger = f.server.durable_identity("stranger").await.id;
        let identities = [
            f.client.identity_id.clone(),
            f.peer.identity_id.clone(),
            guest,
            stranger,
        ];
        let [manager, member, guest, stranger] = [
            ("the manager", 0),
            ("the member", 1),
            ("the guest", 2),
            ("the stranger", 3),
        ]
        .map(|(name, index)| watch.person(&f.server, name, &identities[index]));
        let made = watch
            .done(
                &manager,
                "conversation.create",
                "create",
                At::default(),
                new_room(&[&identities[1], &identities[2]]),
            )
            .await;
        let cid = room_of(&made);
        watch.room(&cid);
        let places = [1, 2].map(|index| place(&made, &identities[index]));
        Self {
            f,
            watch,
            manager,
            member,
            guest,
            stranger,
            identities,
            cid,
            places,
        }
    }

    /// Ring the member and the guest.
    async fn ring(&mut self, call: &str) {
        let (manager, cid) = (self.manager.clone(), self.cid.clone());
        let invite = self.invitation();
        self.watch
            .done(
                &manager,
                "session.invite",
                &format!("{call}-invite"),
                in_call(&cid, call, None),
                invite,
            )
            .await;
    }
    fn invitation(&self) -> Value {
        let mut to = self.places.to_vec();
        to.sort();
        json!({"to":to,"medium":"voice","intent":"conference","capabilities_offer":{"audio":CAPABILITIES}})
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_every_command_of_a_conversation() {
    let mut o = Office::new().await;
    let newcomer = o.f.server.durable_identity("newcomer").await.id;
    let (manager, outsider) = (o.manager.clone(), o.stranger.clone());
    let cid = o.cid.clone();
    let w = &mut o.watch;

    let create = "conversation.create";
    let unknown = new_room(&[&"idn_nobody".to_owned()]);
    w.refused(
        &manager,
        create,
        "create-unknown",
        At::default(),
        unknown,
        "forbidden",
    )
    .await;
    let made = w
        .fails_then_done(
            &manager,
            create,
            "create-again",
            At::default(),
            new_room(&[&o.identities[1]]),
        )
        .await;
    let second = room_of(&made);
    w.room(&second);

    let add = "conversation.participant.add";
    let person = json!({"identity_id":newcomer,"kind":"human","role":"participant"});
    let now = Some(w.members(&manager, &cid).await);
    w.refused(
        &outsider,
        add,
        "add-by-a-stranger",
        at(&cid, now),
        person.clone(),
        "forbidden",
    )
    .await;
    w.refused(
        &manager,
        add,
        "add-too-late",
        at(&cid, Some(99)),
        person.clone(),
        "conflict",
    )
    .await;
    let added = w
        .fails_then_done(&manager, add, "add", at(&cid, now), person)
        .await;
    let added = place(&added, &newcomer);

    let update = "conversation.participant.update";
    let role = json!({"participant_id":added,"role":"observer"});
    let now = Some(w.members(&manager, &cid).await);
    w.refused(
        &outsider,
        update,
        "role-by-a-stranger",
        at(&cid, now),
        role.clone(),
        "forbidden",
    )
    .await;
    w.fails_then_done(&manager, update, "role", at(&cid, now), role)
        .await;

    let remove = "conversation.participant.remove";
    let person = json!({"participant_id":added,"reason":"finished"});
    let now = Some(w.members(&manager, &cid).await);
    w.refused(
        &outsider,
        remove,
        "remove-by-a-stranger",
        at(&cid, now),
        person.clone(),
        "forbidden",
    )
    .await;
    w.fails_then_done(&manager, remove, "remove", at(&cid, now), person)
        .await;

    let close = "conversation.close";
    let why = json!({"reason_code":1000,"reason":"finished"});
    let now = Some(w.members(&manager, &second).await);
    w.refused(
        &outsider,
        close,
        "close-by-a-stranger",
        at(&second, now),
        why.clone(),
        "forbidden",
    )
    .await;
    // Not with a failed save before it: such a close stays pending until the
    // server starts again, so the same command could not be done here.
    w.done(&manager, close, "close", at(&second, now), why)
        .await;
    o.watch.restarts(stop(o.f.server)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_every_command_of_a_message() {
    let mut o = Office::new().await;
    let (manager, member, outsider) = (o.manager.clone(), o.member.clone(), o.stranger.clone());
    let cid = o.cid.clone();
    let place = o.places[0].clone();
    let w = &mut o.watch;
    let text = |id: &str, to: Value| {
        json!({"msg_id":id,"to":to,"label":"connect-messages","content_type":"text/plain",
            "body":"Żółw, 你好, 9007199254740993","body_encoding":"utf8"})
    };
    let send = "message.send";
    let all = text("msg_all", json!("all"));
    w.refused(
        &outsider,
        send,
        "send-by-a-stranger",
        at(&cid, None),
        all.clone(),
        "forbidden",
    )
    .await;
    w.fails_then_done(&manager, send, "send", at(&cid, None), all)
        .await;
    let one = text("msg_one", json!([place]));
    w.done(&manager, send, "send-to-one", at(&cid, None), one)
        .await;
    let mut answer = text("msg_answer", json!("all"));
    answer["in_reply_to_msg"] = json!("msg_all");
    w.done(&member, send, "answer", at(&cid, None), answer)
        .await;

    let read = "message.read";
    let at_time = chrono::Utc::now();
    let receipt = |id: &str| json!({"msg_id":id,"read_at":at_time});
    w.refused(
        &member,
        read,
        "read-unknown",
        at(&cid, None),
        receipt("msg_none"),
        "forbidden",
    )
    .await;
    w.fails_then_done(&member, read, "read", at(&cid, None), receipt("msg_all"))
        .await;
    o.watch.restarts(stop(o.f.server)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_every_command_of_a_call() {
    let mut o = Office::new().await;
    let (manager, member, guest) = (o.manager.clone(), o.member.clone(), o.guest.clone());
    let outsider = o.stranger.clone();
    let cid = o.cid.clone();
    let invitation = o.invitation();
    let answer = json!({"capabilities_answer":{"audio":CAPABILITIES}});
    let why = json!({"reason_code":1000,"reason":"finished"});
    let call = |name: &'static str, revision| in_call(&cid, name, revision);

    // Withdrawn while it rings.
    let w = &mut o.watch;
    w.refused(
        &outsider,
        "session.invite",
        "invite-by-a-stranger",
        call("none", None),
        invitation.clone(),
        "forbidden",
    )
    .await;
    w.fails_then_done(
        &manager,
        "session.invite",
        "withdrawn-invite",
        call("withdrawn", None),
        invitation,
    )
    .await;
    w.refused(
        &outsider,
        "session.cancel",
        "cancel-by-a-stranger",
        call("withdrawn", Some(0)),
        why.clone(),
        "forbidden",
    )
    .await;
    w.fails_then_done(
        &manager,
        "session.cancel",
        "cancel",
        call("withdrawn", Some(0)),
        why.clone(),
    )
    .await;
    w.refused(
        &member,
        "session.accept",
        "accept-too-late",
        call("withdrawn", Some(0)),
        answer.clone(),
        "conflict",
    )
    .await;

    // Declined by both.
    o.ring("declined").await;
    let w = &mut o.watch;
    let no = json!({"reason_code":603,"reason":"declined"});
    w.refused(
        &outsider,
        "session.reject",
        "reject-by-a-stranger",
        call("declined", Some(0)),
        no.clone(),
        "forbidden",
    )
    .await;
    w.fails_then_done(
        &member,
        "session.reject",
        "reject",
        call("declined", Some(0)),
        no.clone(),
    )
    .await;
    let now = Some(w.call_revision(&manager, &cid, "declined").await);
    w.done(
        &guest,
        "session.reject",
        "reject-too",
        call("declined", now),
        no,
    )
    .await;

    // Answered, changed, left and ended.
    o.ring("answered").await;
    let [member_place, guest_place] = o.places.clone();
    let w = &mut o.watch;
    w.refused(
        &outsider,
        "session.accept",
        "accept-by-a-stranger",
        call("answered", Some(0)),
        answer.clone(),
        "forbidden",
    )
    .await;
    w.fails_then_done(
        &member,
        "session.accept",
        "accept",
        call("answered", Some(0)),
        answer.clone(),
    )
    .await;
    let now = Some(w.call_revision(&manager, &cid, "answered").await);
    w.done(
        &guest,
        "session.accept",
        "accept-too",
        call("answered", now),
        answer,
    )
    .await;
    let update = "session.update";
    for (name, change) in [
        (
            "role",
            json!({"kind":"role-change","details":{"participant_id":member_place,"role":"observer"}}),
        ),
        (
            "role-back",
            json!({"kind":"role-change","details":{"participant_id":member_place,"role":"speaker"}}),
        ),
        (
            "codecs",
            json!({"kind":"codec-renegotiate","details":{"codec_preferences":["g.711-mu"]}}),
        ),
        (
            "leave",
            json!({"kind":"participant-leave","details":{"participant_id":guest_place}}),
        ),
    ] {
        let now = Some(w.call_revision(&manager, &cid, "answered").await);
        w.refused(
            &outsider,
            update,
            &format!("{name}-by-a-stranger"),
            call("answered", now),
            change.clone(),
            "forbidden",
        )
        .await;
        w.refused(
            &manager,
            update,
            &format!("{name}-too-late"),
            call("answered", Some(99)),
            change.clone(),
            "conflict",
        )
        .await;
        w.fails_then_done(&manager, update, name, call("answered", now), change)
            .await;
    }
    let now = Some(w.call_revision(&manager, &cid, "answered").await);
    let video = json!({"kind":"medium-upgrade","details":{"media":["video"]}});
    w.refused(
        &manager,
        update,
        "upgrade",
        call("answered", now),
        video,
        "unsupported-command",
    )
    .await;
    w.refused(
        &outsider,
        "session.end",
        "end-by-a-stranger",
        call("answered", now),
        why.clone(),
        "forbidden",
    )
    .await;
    w.fails_then_done(&manager, "session.end", "end", call("answered", now), why)
        .await;

    // Two calls go on: one still rings, one was answered.
    o.ring("ringing").await;
    o.restarts().await;
}

impl Office {
    async fn restarts(self) {
        self.watch.restarts(stop(self.f.server)).await;
    }
}
