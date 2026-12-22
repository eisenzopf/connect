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
    offers: Vec<crate::SessionOfferLease>,
}

pub(super) fn private_scene() -> (Mounted, String) {
    let (scene, seal) = consultation_audiences::capture_started_fixture(
        IdentityKind::Human,
        |f, _, _, attempt, read| {
            f.store
                .seal_native_private_consultation(attempt, read)
                .unwrap()
        },
    );
    finish(scene, seal, Vec::new())
}

/// Packet reads after a signed replacement require both physical origins on
/// the Session owner. Exercise the normal signed dispatch for every leg,
/// including the registered consultant. Retain all leases across both moves.
pub(super) async fn signed_scene() -> (Mounted, String) {
    use crate::connection_control::tests::consultation_reads;
    let mut f = Fixture::with_identity_kinds(
        vec!["audio".into(), "video".into()],
        [IdentityKind::Ai, IdentityKind::Human, IdentityKind::System],
    );
    consultation_reads::grant_consultation_scopes(&mut f, false);
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    let mut offers = Vec::new();
    for i in 0..3 {
        let request = f.native_request_for(i, 600, &format!("consult-{i}"));
        offers.push(f.signed_consultation_offer(i, &request).await);
    }
    let sources = offers
        .iter()
        .map(|l| l.origin().clone())
        .collect::<Vec<_>>();
    let (command, _) = consultation_reads::admit_consultation(&f, &sources, None);
    let (consultation, controller) = consultation_audiences::execution_controller(&f, command);
    let request =
        consultation_audiences::candidate_request(&f, &consultation, "closed-candidate", 2);
    let private = f.signed_consultation_offer(2, &request).await;
    let partner = private.origin().clone();
    offers.push(private);
    let (receipt, seal) = consultation_audiences::establish(
        &f,
        &sources,
        &partner,
        &consultation,
        |f, _, _, attempt, read| {
            f.store
                .seal_native_private_consultation(attempt, read)
                .unwrap()
        },
    );
    finish(
        (f, sources, partner, consultation, controller, receipt),
        seal,
        offers,
    )
}

fn finish(
    scene: consultation_audiences::EstablishedFixture,
    seal: Arc<NativePrivateConsultationSeal>,
    offers: Vec<crate::SessionOfferLease>,
) -> (Mounted, String) {
    let (f, mut sources, partner, consultation, _, receipt) = scene;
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
            offers,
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
    // Retire the exact prior incarnation only after activation is confirmed.
    let source = &m.sources[0];
    if source.runtime_successor_current().is_some() {
        source.retire_runtime_successor();
    } else if let Some(lease) = m.offers.iter().find(|l| Arc::ptr_eq(l.origin(), source)) {
        lease.retire();
        assert!(!lease.current());
    } else {
        m.f.retire_offer(source);
    }
    m.credential.clone_from(&request.credentials[0]);
    m.signing_key = request.key_id;
    m.captures.push(target.private_successor_capture().unwrap());
    (m, target)
}
