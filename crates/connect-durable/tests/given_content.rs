//! Which saved facts make the server recheck live AI audio.
use connect_durable::session_journal::{
    given_content, GivenContent, SUBJECT_MESSAGE, SUBJECT_RECORD, SUBJECT_RECORD_OBJECT,
};

#[test]
fn a_kind_of_fact_that_nobody_classified_is_treated_as_a_possible_loss() {
    for unknown in [-1, 0, 10_000, i64::MAX] {
        assert_eq!(given_content(unknown), GivenContent::MayBeLost);
    }
    assert_eq!(given_content(SUBJECT_RECORD), GivenContent::MayBeLost);
    assert_eq!(
        given_content(SUBJECT_RECORD_OBJECT),
        GivenContent::MayBeLost
    );
    // Nothing edits or removes a message, so a new one never pauses audio.
    assert_eq!(given_content(SUBJECT_MESSAGE), GivenContent::Kept);
}
