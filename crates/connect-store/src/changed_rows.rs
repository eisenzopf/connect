//! Fixture row edits that must change something.
//!
//! An installed Session owner keeps identities, rooms, connections and native
//! work in its signed journal. A raw statement against the old rows can then
//! find nothing and still return `Ok(0)`, which leaves a fault step without its
//! fault. `changed` fails the test instead.

pub trait Changed {
    /// Unwrap the statement and require at least one changed row.
    fn changed(self) -> usize;
}

impl Changed for rusqlite::Result<usize> {
    #[track_caller]
    #[allow(clippy::unwrap_used)] // A fixture failure is a test failure.
    fn changed(self) -> usize {
        let rows = self.unwrap();
        assert!(rows > 0, "the fixture statement changed no row");
        rows
    }
}
