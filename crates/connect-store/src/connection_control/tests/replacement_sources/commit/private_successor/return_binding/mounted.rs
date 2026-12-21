//! A sealed pair, real target admission and confirmed signed outcome.
use super::*;
use crate::connection_control::tests::replacement_sources;
use crate::NativePrivateConsultationSeal;

pub(super) struct Mounted {
    pub(super) f: Fixture,
    pub(super) sources: Vec<Arc<NativeMediaOrigin>>,
    pub(super) captures: Vec<Value>,
    pub(super) signing_key: String,
    pub(super) credential: String,
    seal: Arc<NativePrivateConsultationSeal>,
}

pub(super) fn private_scene() -> (Mounted, String) {
    let ((f, mut sources, partner, consultation, _, receipt), seal) =
        consultation_audiences::capture_started_fixture(
            IdentityKind::Human,
            |f, _, _, attempt, read| {
                f.store
                    .seal_native_private_consultation(attempt, read)
                    .unwrap()
            },
        );
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    assert_eq!(
        f.store
            .complete_native_consultation(&receipt)
            .unwrap()
            .unwrap()
            .state,
        OperationState::Completed
    );
    // Consultation completion proves the private audio cut. The Session
    // owner must also observe active engagement before admitting a move.
    f.engage_session();
    assert_eq!(f.runtime_session().session.state, "active");
    sources.insert(1, partner);
    (
        Mounted {
            f,
            sources,
            captures: Vec::new(),
            credential: String::new(),
            signing_key: String::new(),
            seal,
        },
        consultation.record_id().to_owned(),
    )
}

pub(super) async fn complete(mut m: Mounted, parent: &str) -> (Mounted, Arc<NativeMediaOrigin>) {
    let (f, target, request) = replacement_sources::runtime_successor::private(
        m.f,
        m.sources[0].clone(),
        m.sources[1].clone(),
        &m.seal,
        parent,
    )
    .await;
    m.f = f;
    m.credential.clone_from(&request.credentials[0]);
    m.signing_key = request.key_id;
    m.captures.push(target.private_successor_capture().unwrap());
    (m, target)
}
