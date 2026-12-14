//! Count only immutable fact and audience reads after peer admission.
use super::*;

pub(super) fn once<T>(_f: &Fixture, read: impl FnOnce() -> T) -> T {
    #[cfg(not(feature = "test-support"))]
    return read();
    #[cfg(feature = "test-support")]
    {
        thread_local! {
            static LOADS:std::cell::Cell<(usize,usize)>=const{std::cell::Cell::new((0,0))};
        }
        fn trace(sql: &str) {
            let (facts, audiences) = LOADS.get();
            let fact = sql.starts_with("SELECT fact_json FROM session_terminal_facts")
                || sql.starts_with("SELECT fact_json,audience_json FROM session_started_facts")
                || sql.starts_with("SELECT fact_json,audience_json FROM session_participant_facts");
            let audience = sql.contains("FROM session_terminal_audiences")
                || (fact && sql.contains("audience_json"));
            LOADS.set((facts + usize::from(fact), audiences + usize::from(audience)));
        }
        _f.store.connection().unwrap().trace(Some(trace));
        LOADS.set((0, 0));
        let result = read();
        _f.store.connection().unwrap().trace(None);
        assert_eq!(LOADS.get(), (1, 1));
        result
    }
}
