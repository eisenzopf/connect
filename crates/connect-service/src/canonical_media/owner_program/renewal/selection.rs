//! Only the exact selected pair can be issued. An unrelated scene change
//! requires a fresh read. Sustained churn returns to the bounded retry lane.
use rvoip_core::{
    orchestrator::participant_control::{ControlResult, ParticipantControlError::Authority},
    staged_streams::StreamControlError,
};

pub(super) fn read(
    generation: impl Fn() -> u64,
    exact_pair: impl Fn() -> ControlResult<bool>,
) -> ControlResult<u64> {
    for _ in 0..2 {
        let before = generation();
        if before == u64::MAX || !exact_pair()? {
            return Err(Authority);
        }
        if before == generation() {
            return Ok(before);
        }
    }
    Err(StreamControlError::MetadataBusy.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rvoip_core::orchestrator::participant_control::ParticipantControlError::Media;
    use std::cell::Cell;

    #[test]
    fn a_scene_change_requires_fresh_selection_and_churn_cannot_grant_or_strand() {
        let clock = Cell::new(8);
        let generation = || clock.get();
        let after_change = |still_selected| {
            read(generation, || {
                let before = clock.replace(9);
                Ok(before == 8 || still_selected)
            })
        };
        assert_eq!(after_change(true).unwrap(), 9);
        clock.set(8);
        assert!(matches!(after_change(false), Err(Authority)));
        let churn = read(generation, || {
            clock.set(clock.get() + 1);
            Ok(true)
        });
        assert!(matches!(
            churn,
            Err(Media(StreamControlError::MetadataBusy))
        ));
        assert_eq!(read(generation, || Ok(true)).unwrap(), clock.get());
        assert!(matches!(read(|| u64::MAX, || Ok(true)), Err(Authority)));
    }
}
