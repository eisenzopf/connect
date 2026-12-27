//! Test-only named fault points, compiled only with `fault-injection`.
//! A test arms one hit of a point for one key; the code at that point asks
//! whether it was hit and then behaves as the test needs.
use std::sync::{mpsc::Sender, Mutex};

type Armed = (&'static str, String, Sender<()>);
static ARMED: Mutex<Vec<Armed>> = Mutex::new(Vec::new());

/// Arm one hit of `point` for `key`. The hit is reported once on `reached`.
pub fn arm(point: &'static str, key: &str, reached: Sender<()>) {
    ARMED
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .push((point, key.to_owned(), reached));
}

/// True exactly once for an armed point and key, after reporting the hit.
pub fn hit(point: &str, key: &str) -> bool {
    let mut armed = ARMED.lock().unwrap_or_else(|p| p.into_inner());
    let Some(index) = armed.iter().position(|(p, k, _)| *p == point && k == key) else {
        return false;
    };
    let (_, _, reached) = armed.swap_remove(index);
    let _ = reached.send(());
    true
}
