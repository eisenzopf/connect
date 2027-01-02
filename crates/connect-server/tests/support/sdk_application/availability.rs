//! The two availability functions of `sdk::Client` against the real server.
use super::*;
use connect_client::{sdk::SetAvailability, AvailabilityState};

fn available(until: i64) -> SetAvailability {
    SetAvailability {
        state: AvailabilityState::Available,
        preferred_route: Some("quic".into()),
        expires_at: until,
    }
}

pub async fn run(f: &Fixture) {
    let reviews = f.client("reviews").await;
    let agent = f.client("agent").await;
    let limited = f.limited().await;
    let _room = f.room(&reviews, "availability-room").await;
    let (me, stranger) = (f.identity("reviews"), f.identity("operator"));
    let until = now() + 300;

    // availability.set
    let set = reviews
        .set_availability(available(until), change("availability-set"))
        .await
        .unwrap();
    assert_eq!(
        (
            set.identity_id.as_str(),
            set.state.as_str(),
            set.preferred_route.as_deref(),
            set.expires_at
        ),
        (me.as_str(), "available", Some("quic"), Some(until))
    );
    assert_eq!(
        reviews
            .set_availability(available(until), change("availability-set"))
            .await
            .unwrap(),
        set
    );
    let mut changed = available(until);
    changed.state = AvailabilityState::Unavailable;
    refused(
        reviews
            .set_availability(changed, change("availability-set"))
            .await,
        CONFLICT,
    );
    refused(
        limited
            .set_availability(available(until), change("availability-limited"))
            .await,
        FORBIDDEN,
    );
    refused(
        reviews
            .set_availability(available(1), change("availability-wrong"))
            .await,
        INVALID,
    );

    // availability.get: somebody who shares a Conversation may ask
    let seen = agent.availability(me.clone(), wait()).await.unwrap();
    assert_eq!(
        (
            seen.identity_id.as_str(),
            seen.state.as_str(),
            seen.preferred_route.as_deref()
        ),
        (me.as_str(), "available", Some("quic"))
    );
    refused(
        limited.availability(me.clone(), wait()).await,
        FORBIDDEN_READ,
    );
    refused(reviews.availability(stranger, wait()).await, FORBIDDEN_READ);
    refused(
        reviews
            .availability("idn_nobody_at_all".parse().unwrap(), wait())
            .await,
        FORBIDDEN_READ,
    );

    let bare = f.client_without_application("reviews").await;
    unsent(
        bare.availability(me, wait()).await,
        ErrorKind::Unsupported,
        false,
    );
    unsent(
        bare.set_availability(available(until), change("bare-availability"))
            .await,
        ErrorKind::Unsupported,
        true,
    );
    for client in [bare, limited, agent, reviews] {
        client.close(wait()).await.unwrap();
    }
}
