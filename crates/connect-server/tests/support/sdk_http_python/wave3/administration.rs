//! Group `administration`: the trusted administration functions of the
//! package's administrative client.
use super::*;

const CREDENTIAL: &str = "AdministrativeClient.credentials.issue";
const APPROVE: &str = "AdministrativeClient.enrollments.approve";
const REVOKE: &str = "AdministrativeClient.enrollments.revoke";
const DELEGATE: &str = "AdministrativeClient.delegations.issue";
const LIST: &str = "AdministrativeClient.incoming_contacts.list";
const GET: &str = "AdministrativeClient.incoming_contacts.get";
const RESOLVE: &str = "AdministrativeClient.incoming_contacts.resolve";
const REJECT: &str = "AdministrativeClient.incoming_contacts.reject";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires installed Python application consumer and explicit CONNECT_GATE6_PYTHON_APPLICATION=1"]
async fn python_sdk_administration_functions_match_http() {
    let f = Fixture::with_membership_scope("EdDSA", 32, true).await;
    let (f, held) = incoming_contacts::prepare(f).await;
    let root = f.server.store.authenticate(&f.admin).unwrap().identity_id;
    let me = f.client.identity_id.clone();
    let peer = f.peer.identity_id.clone();
    let user = f.server.store.create_identity("py-human-consenter").unwrap().id;
    let consent = Scope {
        operations: ["credential.delegate", "close", "history", "operation.get"]
            .map(String::from)
            .to_vec(),
        recipients: vec![me.clone(), peer.clone()],
    };
    let mut s = Stage::on(
        f,
        vec![
            // The installation's administrator.
            ("admin", root, Scope::operator()),
            // An ordinary person, signed in with the administrative client.
            ("plain", me.clone(), everyone()),
            ("consenter", user.clone(), consent),
        ],
        &["admin", "plain", "consenter"],
    )
    .await;
    credentials(&mut s, &me, &peer).await;
    enrollments(&mut s, &me, &peer).await;
    delegations(&mut s, &me, &peer, &user).await;
    contacts(&mut s, &held).await;
    s.finish(&[CREDENTIAL, APPROVE, REVOKE, DELEGATE, LIST, GET, RESOLVE, REJECT])
        .await;
}

async fn credentials(s: &mut Stage, me: &str, peer: &str) {
    let expires = chrono::Utc::now().timestamp() / 10 * 10 + 240;
    let input = |expires: i64, identity: &str| json!({"identity_id":identity,"operations":["operation.get"],"recipients":[peer],"expires_at":expires});
    let secret = |value: &Value| vec![text(&value["credential"])];
    let issued = s
        .call_secret("admin", CREDENTIAL, json!({"operation_id":"py-credential","input":input(expires, me)}), secret)
        .await
        .unwrap();
    assert_eq!(issued["operation_id"], "py-credential");
    assert_eq!(issued["identity_id"], me);
    assert_eq!(issued["operations"], json!(["operation.get"]));
    assert_eq!(issued["recipients"], json!([peer]));
    assert_eq!(issued["expires_at"], expires);
    // The server holds exactly this credential: the secret signs in as it.
    let actor = s.f.server.store.authenticate(issued["credential"].as_str().unwrap()).unwrap();
    assert_eq!(issued["credential_id"], actor.credential_id);
    // An exact repeat under the same id answers the same credential.
    let again = s
        .call_secret("admin", CREDENTIAL, json!({"operation_id":"py-credential","input":input(expires, me)}), secret)
        .await
        .unwrap();
    assert_eq!(again, issued, "the repeat answers the original");
    // A changed body under the same id.
    refused(
        s.call("admin", CREDENTIAL, json!({"operation_id":"py-credential","input":input(expires + 10, me)})).await,
        409,
        "operation_conflict",
        "conflict",
        Some(("credential.issue", "py-credential")),
    );
    // Without the administrator's right.
    refused(
        s.call("plain", CREDENTIAL, json!({"operation_id":"py-credential-plain","input":input(expires, me)})).await,
        403,
        "forbidden",
        "authentication",
        Some(("credential.issue", "py-credential-plain")),
    );
    // Wrong input the server judges, and wrong input that is never sent.
    // The same refusal on the route itself over plain HTTP.
    let mut direct = input(expires, me);
    direct["operation_id"] = json!("py-credential-plain-http");
    let answer = s.http_route("plain", "/v2/credentials", direct).await;
    as_plain_http(
        s.call("plain", CREDENTIAL, json!({"operation_id":"py-credential-plain-2","input":input(expires, me)})).await,
        answer,
        403,
        "forbidden",
    );
    refused(
        s.call("admin", CREDENTIAL, json!({"operation_id":"py-credential-unknown","input":input(expires, "no-such-identity")})).await,
        403,
        "forbidden",
        "authentication",
        Some(("credential.issue", "py-credential-unknown")),
    );
    refused(
        s.call("admin", CREDENTIAL, json!({"operation_id":"py-credential-past","input":input(5, me)})).await,
        403,
        "forbidden",
        "authentication",
        Some(("credential.issue", "py-credential-past")),
    );
    let mut more = input(expires, me);
    more["unknown"] = json!(1);
    not_sent(s.call("admin", CREDENTIAL, json!({"operation_id":"py-credential-more","input":more})).await);
    assert!(s.f.server.store.authenticate(issued["credential"].as_str().unwrap()).is_ok());
}

pub(super) fn approval(me: &str, peer: &str, id: &str, public_key: &str) -> Value {
    json!({
        "completion_operation_id": format!("complete-{id}"),
        "identity_id": me,
        "device": {"id": format!("device-{id}"), "kind": "desktop", "platform": "python-fixture"},
        "key_id": format!("key-{id}"),
        "algorithm": "EdDSA",
        "public_key": public_key,
        "transport": "quic",
        "endpoint_address": format!("quic://device.fixture.invalid:4443/{id}"),
        "capabilities": ["control", "data"],
        "browser_origin": null,
        "operations": ["operation.get"],
        "recipients": [peer],
        "credential_expires_at": chrono::Utc::now().timestamp() / 10 * 10 + 240,
        "challenge_expires_at": chrono::Utc::now().timestamp() / 10 * 10 + 120,
    })
}

async fn enrollments(s: &mut Stage, me: &str, peer: &str) {
    let key = ed25519_dalek::SigningKey::from_bytes(&[42; 32]);
    let public = URL_SAFE_NO_PAD.encode(key.verifying_key().to_bytes());
    let original = approval(me, peer, "py", &public);
    let secret = |value: &Value| vec![text(&value["challenge"])];
    let offer = s
        .call_secret("admin", APPROVE, json!({"operation_id":"py-approve","input":original}), secret)
        .await
        .unwrap();
    assert_eq!(offer["request"]["operation_id"], "py-approve");
    assert_eq!(offer["request"]["key_id"], "key-py");
    assert_eq!(offer["installation_id"], s.f.server.store.installation_id().unwrap());
    let again = s
        .call_secret("admin", APPROVE, json!({"operation_id":"py-approve","input":original}), secret)
        .await
        .unwrap();
    assert_eq!(again, offer, "the repeat answers the original offer");
    let mut changed = original.clone();
    changed["capabilities"] = json!(["control"]);
    refused(
        s.call("admin", APPROVE, json!({"operation_id":"py-approve","input":changed})).await,
        409,
        "operation_conflict",
        "conflict",
        Some(("enrollment.approve", "py-approve")),
    );
    refused(
        s.call("plain", APPROVE, json!({"operation_id":"py-approve-plain","input":approval(me, peer, "py-plain", &public)})).await,
        403,
        "forbidden",
        "authentication",
        Some(("enrollment.approve", "py-approve-plain")),
    );
    let mut late = approval(me, peer, "py-late", &public);
    late["challenge_expires_at"] = json!(late["challenge_expires_at"].as_i64().unwrap() + 3600);
    late["credential_expires_at"] = json!(late["credential_expires_at"].as_i64().unwrap() + 7200);
    refused(
        s.call("admin", APPROVE, json!({"operation_id":"py-approve-late","input":late})).await,
        403,
        "forbidden",
        "authentication",
        Some(("enrollment.approve", "py-approve-late")),
    );
    let mut short = approval(me, peer, "py-short", &public);
    short.as_object_mut().unwrap().remove("device");
    not_sent(s.call("admin", APPROVE, json!({"operation_id":"py-approve-short","input":short})).await);

    // Revocation.
    let id = text(&offer["enrollment_id"]);
    refused(
        s.call("plain", REVOKE, json!({"operation_id":"py-revoke-plain","enrollment_id":id})).await,
        403,
        "forbidden",
        "authentication",
        Some(("enrollment.revoke", "py-revoke-plain")),
    );
    let revoked = s
        .call("admin", REVOKE, json!({"operation_id":"py-revoke","enrollment_id":id}))
        .await
        .unwrap();
    assert_eq!((revoked["enrollment_id"].as_str(), revoked["revoked"].as_bool()), (Some(id.as_str()), Some(true)));
    let again = s
        .call("admin", REVOKE, json!({"operation_id":"py-revoke","enrollment_id":id}))
        .await
        .unwrap();
    assert_eq!(again, revoked);
    // The same id for another enrollment: the server refuses it.
    refused(
        s.call("admin", REVOKE, json!({"operation_id":"py-revoke","enrollment_id":"no-such-enrollment"})).await,
        403,
        "forbidden",
        "authentication",
        Some(("enrollment.revoke", "py-revoke")),
    );
    refused(
        s.call("admin", REVOKE, json!({"operation_id":"py-revoke-unknown","enrollment_id":"no-such-enrollment"})).await,
        403,
        "forbidden",
        "authentication",
        Some(("enrollment.revoke", "py-revoke-unknown")),
    );
    not_sent(s.call("admin", REVOKE, json!({"operation_id":"py-revoke-slash","enrollment_id":"a/b"})).await);
}

async fn delegations(s: &mut Stage, me: &str, peer: &str, user: &str) {
    let expires = chrono::Utc::now().timestamp() / 10 * 10 + 300;
    let input = |expires: i64, operation: &str| json!({"identity_id":me,"operations":[operation],"recipients":[me, peer],"expires_at":expires});
    let secret = |value: &Value| vec![text(&value["credential"])];
    let issued = s
        .call_secret("consenter", DELEGATE, json!({"operation_id":"py-delegation","input":input(expires, "history")}), secret)
        .await
        .unwrap();
    assert_eq!(issued["operation_id"], "py-delegation");
    assert_eq!(issued["user_id"], user);
    assert_eq!(issued["identity_id"], me);
    let actor = s.f.server.store.authenticate(issued["credential"].as_str().unwrap()).unwrap();
    assert_eq!(issued["credential_id"], actor.credential_id);
    let again = s
        .call_secret("consenter", DELEGATE, json!({"operation_id":"py-delegation","input":input(expires, "history")}), secret)
        .await
        .unwrap();
    assert_eq!(again, issued);
    refused(
        s.call("consenter", DELEGATE, json!({"operation_id":"py-delegation","input":input(expires + 10, "history")})).await,
        409,
        "operation_conflict",
        "conflict",
        Some(("delegation.issue", "py-delegation")),
    );
    refused(
        s.call("plain", DELEGATE, json!({"operation_id":"py-delegation-plain","input":input(expires, "history")})).await,
        403,
        "forbidden",
        "authentication",
        Some(("delegation.issue", "py-delegation-plain")),
    );
    // More than the person consented to.
    refused(
        s.call("consenter", DELEGATE, json!({"operation_id":"py-delegation-wider","input":input(expires, "send")})).await,
        403,
        "forbidden",
        "authentication",
        Some(("delegation.issue", "py-delegation-wider")),
    );
    not_sent(s.call("consenter", DELEGATE, json!({"operation_id":"py-delegation-none","input":{"identity_id":me}})).await);
}

async fn contacts(s: &mut Stage, held: &incoming_contacts::Held) {
    held.arrive("py-held-one").await;
    held.arrive("py-held-two").await;
    // list: one page for one call; the caller follows the cursor.
    let page = s.call("admin", LIST, json!({"input":{"after":null,"limit":1}})).await.unwrap();
    assert_eq!(page["kind"], "page");
    assert_eq!(page["page"]["contacts"].as_array().unwrap().len(), 1);
    let first = page["page"]["contacts"][0].clone();
    assert_eq!(first["state"], "held");
    assert_eq!(first["candidates"].as_array().unwrap().len(), 2);
    let next = text(&page["page"]["next"]);
    let page = s.call("admin", LIST, json!({"input":{"after":next,"limit":1}})).await.unwrap();
    assert_eq!(page["page"]["contacts"].as_array().unwrap().len(), 1);
    let second = page["page"]["contacts"][0].clone();
    assert_ne!(second["id"], first["id"]);
    refused(
        s.call("plain", LIST, json!({"input":{"after":null,"limit":8}})).await,
        403,
        "forbidden",
        "authentication",
        None,
    );
    refused(
        s.call("admin", LIST, json!({"input":{"after":"not-a-cursor","limit":8}})).await,
        400,
        "invalid_request",
        "validation",
        None,
    );
    // A page of nothing is wrong input, whoever says so first: the Rust
    // function behind the helper, or the server with its 400.
    let nothing = s
        .call("admin", LIST, json!({"input":{"after":null,"limit":0}}))
        .await
        .expect_err("a page of nothing");
    assert_eq!(nothing.kind, "validation", "{nothing:?}");
    assert!(
        nothing.problem.is_none() || nothing.problem.as_ref().is_some_and(|p| (p.0, p.2.as_str()) == (400, "invalid_request")),
        "{nothing:?}"
    );
    not_sent(s.call("admin", LIST, json!({"input":{"after":null}})).await);

    // get
    let first_id = text(&first["id"]);
    let got = s.call("admin", GET, json!({"input":{"contact_id":first_id}})).await.unwrap();
    assert_eq!((got["kind"].as_str(), &got["contact"]), (Some("contact"), &first));
    refused(
        s.call("plain", GET, json!({"input":{"contact_id":first_id}})).await,
        403,
        "forbidden",
        "authentication",
        None,
    );
    refused(
        s.call("admin", GET, json!({"input":{"contact_id":"no-such-contact"}})).await,
        403,
        "forbidden",
        "authentication",
        None,
    );
    not_sent(s.call("admin", GET, json!({"input":{}})).await);

    // resolve
    let candidate = |room: &str| {
        text(
            &first["candidates"]
                .as_array()
                .unwrap()
                .iter()
                .find(|c| c["conversation_id"] == room)
                .unwrap()["id"],
        )
    };
    let chosen = candidate(&held.rooms[1]);
    let selection = |candidate: &str, revision: u64| json!({"contact_id":first_id,"candidate_id":candidate,"expected_revision":revision});
    refused(
        s.call("plain", RESOLVE, json!({"operation_id":"py-resolve-plain","input":selection(&chosen, 0)})).await,
        403,
        "forbidden",
        "authentication",
        Some(("incoming-contact.resolve", "py-resolve-plain")),
    );
    refused(
        s.call("admin", RESOLVE, json!({"operation_id":"py-resolve-stale","input":selection(&chosen, 1)})).await,
        409,
        "operation_conflict",
        "conflict",
        Some(("incoming-contact.resolve", "py-resolve-stale")),
    );
    let resolved = s
        .call("admin", RESOLVE, json!({"operation_id":"py-resolve","input":selection(&chosen, 0)}))
        .await
        .unwrap();
    assert_eq!(resolved["contact"]["state"], "resolved");
    assert_eq!(resolved["contact"]["decision"]["operation_id"], "py-resolve");
    assert_eq!(resolved["contact"]["decision"]["candidate_id"], chosen);
    // The held message is now in the chosen conversation and not in the other.
    let mut native = CanonicalClient::open(s.f.client.clone()).await.unwrap();
    for (room, expected) in [(&held.rooms[1], 1), (&held.rooms[0], 0)] {
        let history = native
            .history(room, serde_json::from_value(json!({"limit":100})).unwrap())
            .await
            .unwrap();
        assert_eq!(
            history.messages.iter().filter(|m| m.body == "held for a decision").count(),
            expected
        );
    }
    native.close();
    let again = s
        .call("admin", RESOLVE, json!({"operation_id":"py-resolve","input":selection(&chosen, 0)}))
        .await
        .unwrap();
    assert_eq!(again, resolved);
    refused(
        s.call("admin", RESOLVE, json!({"operation_id":"py-resolve","input":selection(&candidate(&held.rooms[0]), 0)})).await,
        409,
        "operation_conflict",
        "conflict",
        Some(("incoming-contact.resolve", "py-resolve")),
    );
    not_sent(s.call("admin", RESOLVE, json!({"operation_id":"py-resolve-short","input":{"contact_id":first_id}})).await);

    // reject
    let second_id = text(&second["id"]);
    let rejection = |contact: &str, reason: &str| json!({"contact_id":contact,"expected_revision":0,"reason":reason});
    refused(
        s.call("plain", REJECT, json!({"operation_id":"py-reject-plain","input":rejection(&second_id, "not for these rooms")})).await,
        403,
        "forbidden",
        "authentication",
        Some(("incoming-contact.reject", "py-reject-plain")),
    );
    let rejected = s
        .call("admin", REJECT, json!({"operation_id":"py-reject","input":rejection(&second_id, "not for these rooms")}))
        .await
        .unwrap();
    assert_eq!(rejected["contact"]["state"], "rejected");
    assert_eq!(rejected["contact"]["decision"]["operation_id"], "py-reject");
    let again = s
        .call("admin", REJECT, json!({"operation_id":"py-reject","input":rejection(&second_id, "not for these rooms")}))
        .await
        .unwrap();
    assert_eq!(again, rejected);
    refused(
        s.call("admin", REJECT, json!({"operation_id":"py-reject","input":rejection(&second_id, "another reason")})).await,
        409,
        "operation_conflict",
        "conflict",
        Some(("incoming-contact.reject", "py-reject")),
    );
    refused(
        s.call("admin", REJECT, json!({"operation_id":"py-reject-unknown","input":rejection("no-such-contact", "none")})).await,
        403,
        "forbidden",
        "authentication",
        Some(("incoming-contact.reject", "py-reject-unknown")),
    );
    not_sent(s.call("admin", REJECT, json!({"operation_id":"py-reject-short","input":{"contact_id":second_id}})).await);
    // Both are decided: a get reads what the decision left.
    let got = s.call("admin", GET, json!({"input":{"contact_id":second_id}})).await.unwrap();
    assert_eq!(got["contact"], rejected["contact"]);
}
