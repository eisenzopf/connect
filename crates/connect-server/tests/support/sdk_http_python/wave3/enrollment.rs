//! Group `enrollment`: the claim of an approved enrollment. A claim carries
//! no sign-in: the proof signed with the approved key is the right, so
//! "without the right" is a claim whose approval was revoked.
use super::*;
use connect_client::enrollment::{NativeEnrollment, NativeEnrollmentKey};
use connect_protocol::enrollment::EnrollmentOffer;
use std::os::unix::fs::PermissionsExt;

const CLAIM: &str = "Enrollment.claim";
const APPROVE: &str = "AdministrativeClient.enrollments.approve";
const REVOKE: &str = "AdministrativeClient.enrollments.revoke";

/// An enrollment approved through the package, and the claim its device
/// signs: the body is made by the product's own enrollment code.
async fn approved(s: &mut Stage, id: &str, key: Option<NativeEnrollmentKey>) -> (Value, Value) {
    let me = s.f.client.identity_id.clone();
    let peer = s.f.peer.identity_id.clone();
    let approved_key = NativeEnrollmentKey::generate(SigningAlgorithm::EdDSA).unwrap();
    let input = administration::approval(&me, &peer, id, approved_key.public_key());
    let offer = s
        .call("keeper", APPROVE, json!({"operation_id":format!("approve-{id}"),"input":input}))
        .await
        .unwrap();
    let mut typed: EnrollmentOffer = serde_json::from_value(offer.clone()).unwrap();
    // A forged claim is signed with another key than the approved one.
    let forged = key.is_some();
    let key = key.unwrap_or(approved_key);
    if forged {
        typed.request.public_key = key.public_key().into();
    }
    let saved = NativeEnrollment::create(
        &s.f.temp.path().join(format!("py-enrollment-{id}")),
        typed.clone(),
        typed.request.clone(),
        key,
    )
    .unwrap();
    (offer, serde_json::to_value(saved.claim().unwrap()).unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires installed Python application consumer and explicit CONNECT_GATE6_PYTHON_APPLICATION=1"]
async fn python_sdk_enrollment_functions_match_http() {
    let f = Fixture::with_membership_scope("EdDSA", 16, true).await;
    let me = f.client.identity_id.clone();
    let mut s = Stage::on(f, vec![("keeper", me.clone(), Scope::operator())], &["keeper"]).await;
    let endpoint = format!("http://{}", s.f.server.http_address.unwrap());
    let claim = |offer: &Value, body: &Value| json!({"endpoint":endpoint,"enrollment_id":offer["enrollment_id"],"input":body});
    let secret = |value: &Value| vec![text(&value["credential"]["credential"])];

    // The result: the credential the approval named, and it signs in.
    let (offer, body) = approved(&mut s, "py-claim", None).await;
    let issued = s.call_secret("member", CLAIM, claim(&offer, &body), secret).await.unwrap();
    assert_eq!(issued["enrollment_id"], offer["enrollment_id"]);
    assert_eq!(issued["key_id"], "key-py-claim");
    assert_eq!(issued["device_id"], "device-py-claim");
    assert_eq!(issued["credential"]["identity_id"], me);
    let actor = s
        .f
        .server
        .store
        .authenticate(issued["credential"]["credential"].as_str().unwrap())
        .unwrap();
    assert_eq!(issued["credential"]["credential_id"], actor.credential_id);
    // An exact repeat answers the same credential.
    let again = s.call_secret("member", CLAIM, claim(&offer, &body), secret).await.unwrap();
    assert_eq!(again, issued, "the repeat answers the original credential");

    // Without the right: the approval was revoked before the claim.
    let (revoked, revoked_body) = approved(&mut s, "py-revoked", None).await;
    s.call("keeper", REVOKE, json!({"operation_id":"py-revoke-before-claim","enrollment_id":revoked["enrollment_id"]}))
        .await
        .unwrap();
    refused(
        s.call("member", CLAIM, claim(&revoked, &revoked_body)).await,
        403,
        "forbidden",
        "authentication",
        Some(("enrollment.claim", "complete-py-revoked")),
    );
    // A proof made with another key than the approved one.
    let other = NativeEnrollmentKey::generate(SigningAlgorithm::EdDSA).unwrap();
    let (forged, forged_body) = approved(&mut s, "py-forged", Some(other)).await;
    refused(
        s.call("member", CLAIM, claim(&forged, &forged_body)).await,
        403,
        "forbidden",
        "authentication",
        Some(("enrollment.claim", "complete-py-forged")),
    );
    // Wrong input: nothing is sent.
    let mut elsewhere = claim(&offer, &body);
    elsewhere["enrollment_id"] = json!("enr_another");
    not_sent(s.call("member", CLAIM, elsewhere).await);
    let mut short = claim(&offer, &body);
    short["input"].as_object_mut().unwrap().remove("signature");
    not_sent(s.call("member", CLAIM, short).await);

    // The command does not check whose credential it prints; the package
    // does. A command that answers the credential of ANOTHER enrollment,
    // device and key is not believed: the call fails and shows nothing of it.
    let (third, third_body) = approved(&mut s, "py-third", None).await;
    let answer = s.f.temp.path().join("py-claim-answer.json");
    std::fs::write(
        &answer,
        serde_json::to_vec(&json!({"profile":"connect-sdk-enrollment-claim/1","result":issued})).unwrap(),
    )
    .unwrap();
    let script = s.f.temp.path().join("py-claim-of-another");
    std::fs::write(&script, format!("#!/bin/sh\ncat > /dev/null\ncat '{}'\n", answer.display())).unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut through = claim(&third, &third_body);
    through["executable"] = json!(script);
    let thrown = s.call("member", CLAIM, through).await.expect_err("a credential for another key");
    assert_eq!((thrown.kind.as_str(), &thrown.problem), ("protocol", &None), "{thrown:?}");
    assert_eq!(thrown.operation["id"], "complete-py-third");
    let credential = issued["credential"]["credential"].as_str().unwrap();
    assert!(!thrown.text.contains(credential), "the error shows the credential");
    // Each single difference is enough.
    for field in ["enrollment_id", "device_id", "key_id"] {
        let mut wrong = again.clone();
        for name in ["enrollment_id", "endpoint_id", "device_id", "key_id"] {
            wrong[name] = third_body[name].clone();
        }
        wrong["credential"]["operation_id"] = third_body["operation_id"].clone();
        wrong[field] = issued[field].clone();
        std::fs::write(
            &answer,
            serde_json::to_vec(&json!({"profile":"connect-sdk-enrollment-claim/1","result":wrong})).unwrap(),
        )
        .unwrap();
        let mut through = claim(&third, &third_body);
        through["executable"] = json!(script);
        let thrown = s.call("member", CLAIM, through).await.expect_err(field);
        assert_eq!(thrown.kind, "protocol", "{field}: {thrown:?}");
    }
    // A credential of another claim (its operation id) is not kept either,
    // with everything else the third enrollment's own.
    let mut wrong = again.clone();
    for name in ["enrollment_id", "endpoint_id", "device_id", "key_id"] {
        wrong[name] = third_body[name].clone();
    }
    assert_eq!(wrong["credential"]["operation_id"], body["operation_id"]);
    assert_ne!(body["operation_id"], third_body["operation_id"]);
    std::fs::write(
        &answer,
        serde_json::to_vec(&json!({"profile":"connect-sdk-enrollment-claim/1","result":wrong})).unwrap(),
    )
    .unwrap();
    let mut through = claim(&third, &third_body);
    through["executable"] = json!(script);
    let thrown = s.call("member", CLAIM, through).await.expect_err("a credential of another claim");
    assert_eq!(thrown.kind, "protocol", "operation id: {thrown:?}");
    // The real command still gives the third enrollment its own credential.
    let own = s.call_secret("member", CLAIM, claim(&third, &third_body), secret).await.unwrap();
    assert_eq!(own["key_id"], "key-py-third");
    assert_ne!(own["credential"]["credential"], issued["credential"]["credential"]);
    s.finish(&[CLAIM, APPROVE, REVOKE]).await;
}
