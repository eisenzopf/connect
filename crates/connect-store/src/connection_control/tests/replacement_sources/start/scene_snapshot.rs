//! Real precommit scene/source facts and original IO custody, no adapter IO.
use super::*;
use crate::{AuthorityMode, AuthorityScope, AuthorityWait};
use std::time::{Duration, Instant};
pub(super) fn source_snapshot(
    store: &Arc<Store>,
    source: &Arc<crate::NativeMediaOrigin>,
) -> crate::NativeMediaSnapshot {
    let weak = Arc::downgrade(store);
    let original = source.clone();
    store
        .register_native_media_snapshot_for(source, None, move || {
            weak.upgrade()
                .ok_or_else(crate::Error::forbidden)?
                .try_native_media_read(&original, None)
        })
        .unwrap()
}
pub(super) fn source_admitted(snapshot: &crate::NativeMediaSnapshot) -> crate::NativeMediaRead {
    let until = Instant::now() + Duration::from_secs(3);
    loop {
        match snapshot.admit() {
            Ok(read) => return read,
            Err(error) if error.code == "authority-busy" && Instant::now() < until => {
                std::thread::sleep(Duration::from_millis(1))
            }
            Err(error) => panic!("original source admission refused: {}", error.code),
        }
    }
}

mod positive_ledger;
