//! A consultation whose AI joined with a signed Session offer. Only the live
//! owner holds that connection, so the database has no row for it.
use super::*;

struct Held {
    f: Fixture,
    context: PrivateProviderContext,
    applied: PrivateProviderApplied,
    ai: crate::SessionOfferLease,
}

async fn held() -> Held {
    held_beside(false).await.0
}

/// With `other`, a second AI is live in the same Session as an ordinary member.
async fn held_beside(other: bool) -> (Held, Option<crate::SessionOfferLease>) {
    let (f, sources, _, origin) = consultation_reads::fixture_sources(
        Fixture::with_identity_kinds(
            vec!["audio".into(), "video".into()],
            [IdentityKind::Ai, IdentityKind::Ai, IdentityKind::System],
        ),
        false,
        3,
    );
    let request = consultation_audiences::candidate_request(&f, &origin, "closed-candidate", 2);
    let ai = f.signed_consultation_offer(2, &request).await;
    let endpoint = ai_endpoint(&f, ai.origin());
    let other = match other {
        true => {
            let request = f.enrolled_request(1, "other-ai");
            Some(f.signed_consultation_offer(1, &request).await)
        }
        false => None,
    };
    let outside: Vec<_> = std::iter::once(&sources[2])
        .chain(other.as_ref().map(|lease| lease.origin()))
        .cloned()
        .collect();
    let scene = f
        .store
        .try_native_consultation_scene_read(
            &origin,
            &crate::ConsultationMediaOrigin::Native(sources[1].clone()),
            &[sources[0].clone(), ai.origin().clone()].map(crate::ConsultationMediaOrigin::Native),
            &outside,
            &[],
        )
        .unwrap();
    let context = f
        .store
        .prepare_private_provider_context(scene, &f.keys[0], &endpoint)
        .unwrap();
    let applied = delivered(&f, &context);
    let held = Held {
        f,
        context,
        applied,
        ai,
    };
    (held, other)
}

impl Held {
    fn audio(&self) -> crate::Result<()> {
        self.f
            .store
            .try_private_provider_media_read(&self.context, &self.applied)
            .map(drop)
    }
    fn transcript(&self, id: &str) -> crate::Result<Option<connect_protocol::Message>> {
        self.f.store.record_private_provider_transcript(
            &self.context,
            &self.applied,
            id,
            "assistant",
            "final",
            "private answer",
        )
    }
}

#[tokio::test]
async fn an_ai_held_by_the_session_owner_can_speak_and_be_transcribed() {
    let held = held().await;
    let rows: u64 = held
        .f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT count(*) FROM current_native_connections WHERE id=?1",
            [held.ai.origin().connection_id()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(rows, 0, "only the Session owner holds the AI's connection");
    held.audio().unwrap();
    let message = held.transcript("answer").unwrap().unwrap();
    let identity = held.f.store.revalidate(&held.f.keys[2]).unwrap();
    assert_eq!(message.sender, identity.identity_id);
}

#[tokio::test]
async fn a_revoked_ai_held_by_the_session_owner_is_refused() {
    let held = held().await;
    held.audio().unwrap();
    let operator = held.f.store.revalidate(&held.f.admin).unwrap();
    held.f.store.revoke(&operator, &held.f.keys[2]).unwrap();
    assert_eq!(held.audio().unwrap_err().code, "unauthorized");
    assert!(held.transcript("late").is_err());
}

#[tokio::test]
async fn another_ai_in_the_same_call_cannot_speak_for_the_consulted_one() {
    // The other AI is live in this Session and has every ordinary right, but
    // it was not admitted to this consultation.
    let (held, other) = held_beside(true).await;
    let other = other.unwrap();
    held.audio().unwrap();
    let speaks = |connection: &str| held.f.store.private_ai_for_test(&held.context, connection);
    let consulted = held.ai.origin();
    assert_eq!(
        speaks(consulted.connection_id()).unwrap(),
        (
            consulted.participant_id().to_owned(),
            consulted.generation()
        )
    );
    assert_eq!(
        speaks(other.origin().connection_id()).unwrap_err().code,
        "forbidden"
    );
}

/// Once the AI hangs up, its owner no longer holds the connection. The
/// original live calls refuse first, so the database view is never asked.
#[tokio::test]
async fn an_ai_whose_call_ended_can_neither_speak_nor_be_transcribed() {
    let held = held().await;
    held.audio().unwrap();
    held.ai.retire();
    let rows: u64 = held
        .f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT count(*) FROM current_native_connections WHERE id=?1",
            [held.ai.origin().connection_id()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(rows, 0);
    assert_eq!(held.audio().unwrap_err().code, "forbidden");
    assert_eq!(
        held.transcript("after-the-end").unwrap_err().code,
        "forbidden"
    );
}
