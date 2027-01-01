//! The people of one conversation, each with their own signed device.
use super::*;

pub(super) fn options() -> RequestOptions {
    RequestOptions::new(Duration::from_secs(10)).unwrap()
}
pub(super) fn mutation(id: &str) -> MutationOptions {
    MutationOptions {
        operation_id: id.parse().unwrap(),
        request: options(),
        extensions: None,
    }
}
pub(super) fn capabilities() -> serde_json::Value {
    json!({"audio":["g.711-mu"]})
}
pub(super) fn one<T>(first: T) -> NonEmpty<T> {
    NonEmpty {
        first,
        rest: Vec::new(),
    }
}
/// An answer, or the whole reason why there is none.
pub(super) fn ok<T>(result: sdk::Result<T>) -> T {
    result.unwrap_or_else(|e| panic!("{e:?} {:?} {:?}", e.problem, e.observation))
}
/// How a client tells that the server said "forbidden".
pub(super) const FORBIDDEN: &str = "code: 403, category: \"auth\", reason: \"forbidden\"";
/// Refused by the server for exactly this reason.
#[track_caller]
pub(super) fn because_told<T>(answer: sdk::Result<T>, reason: &str) {
    because(answer.map_err(|e| (e.kind, e.certainty, e.problem)), reason);
}
/// A refusal that the server answered, not a lost answer.
pub(super) fn refused<T>(result: sdk::Result<T>) -> sdk::Error {
    let Err(error) = result else {
        panic!("accepted what must be refused");
    };
    assert_eq!(error.certainty, Certainty::Refused, "{:?}", error.problem);
    error
}

pub(super) async fn connect(config: &CanonicalClientConfig) -> Client {
    Client::connect(config.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap()
}

/// One more device of an identity that already exists.
pub(super) fn device(f: &Fixture, identity: &str, index: usize) -> CanonicalClientConfig {
    device_that_may(f, identity, index, &[])
}
pub(super) fn device_that_may(
    f: &Fixture,
    identity: &str,
    index: usize,
    extra: &[&str],
) -> CanonicalClientConfig {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["stream.subscribe".into(), "connection.end".into()]);
    scope.operations.extend(extra.iter().map(|v| (*v).into()));
    identities::party_with_scope(f, identity, index, vec!["audio".into()], scope)
}

pub(super) fn person(f: &Fixture, alias: &str) -> String {
    let admin = f.server.store.authenticate(&f.admin).unwrap();
    let ProvisioningOutcome::Identity { identity_id, .. } = f
        .server
        .store
        .execute_provisioning(
            &admin.credential_id,
            ProvisioningCommand::Identity {
                operation_id: format!("person-{alias}"),
                alias: alias.into(),
                kind: IdentityKind::Human,
                display_name: None,
            },
        )
        .unwrap()
    else {
        panic!("identity")
    };
    identity_id
}

pub(super) async fn participant(room: &Conversation, identity: &str) -> sdk::ParticipantId {
    room.refresh(options())
        .await
        .unwrap()
        .participants
        .into_iter()
        .find(|p| p.identity_id.as_str() == identity && p.active)
        .unwrap()
        .id
}

pub(super) async fn application(f: &Fixture, credential: &str) -> ApplicationClient {
    ApplicationClient::open(ApplicationClientConfig {
        endpoint: f.server.http_address.unwrap(),
        credential: credential.into(),
        expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
        timeout_ms: 10_000,
    })
    .await
    .unwrap()
}

/// The same installation again, from what it saved.
pub(super) async fn restart(mut f: Fixture) -> Fixture {
    f.server.shutdown().await.unwrap();
    let mut config = f.config.clone();
    config.bind = f.client.endpoint;
    f.server = RunningCanonicalServer::start(config).await.unwrap();
    f
}
