//! Release the original Native lifecycle when its physically committed SIP move settles.
use tokio_util::sync::CancellationToken;

pub(crate) async fn await_projection_or_stop(
    projection: &CancellationToken,
    stop: &CancellationToken,
) {
    tokio::select! {
        _ = projection.cancelled() => (),
        _ = stop.cancelled() => (),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn already_projected_original_never_parks_and_other_moves_remain_pending() {
        let original = CancellationToken::new();
        let neighboring = CancellationToken::new();
        let stop = CancellationToken::new();
        drop(original.clone().drop_guard());
        tokio::time::timeout(
            Duration::from_millis(100),
            await_projection_or_stop(&original, &stop),
        )
        .await
        .unwrap();
        assert!(!neighboring.is_cancelled());
        assert!(!stop.is_cancelled());
    }

    #[tokio::test]
    async fn parked_original_releases_on_its_projection_or_runtime_stop() {
        for stop_runtime in [false, true] {
            let original = CancellationToken::new();
            let stop = CancellationToken::new();
            let movement = original.clone().drop_guard();
            let waiting = await_projection_or_stop(&original, &stop);
            tokio::pin!(waiting);
            tokio::select! {
                biased;
                () = &mut waiting => panic!("live original projection completed early"),
                () = tokio::task::yield_now() => (),
            }
            if stop_runtime {
                stop.cancel();
            } else {
                drop(movement);
            }
            tokio::time::timeout(Duration::from_millis(100), waiting)
                .await
                .unwrap();
            assert_eq!(stop.is_cancelled(), stop_runtime);
            assert_eq!(original.is_cancelled(), !stop_runtime);
        }
    }
}
