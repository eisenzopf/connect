//! A weak reference from a part back to the owner that holds it.
//!
//! The server's connection, media and replacement types own each other in one
//! large loop. With a plain `Weak<Owner>` the compiler has to walk that whole
//! loop again for every async function that touches any member, because it
//! cannot reuse a thread-safety answer reached inside a loop. `BackRef`
//! proves it once, where the reference is made, and ends the walk there.
use std::{
    any::Any,
    marker::PhantomData,
    sync::{Arc, Weak},
};

pub(crate) struct BackRef<T> {
    owner: Weak<dyn Any + Send + Sync>,
    // `fn() -> T`: names the owner without claiming to contain one.
    kind: PhantomData<fn() -> T>,
}

impl<T: Any + Send + Sync> BackRef<T> {
    /// The owner, or `None` once it has been dropped.
    pub(crate) fn upgrade(&self) -> Option<Arc<T>> {
        self.owner.upgrade()?.downcast().ok()
    }
}

impl<T> BackRef<T> {
    /// How many owners are left; only for retention and diagnostics.
    pub(crate) fn strong_count(&self) -> usize {
        self.owner.strong_count()
    }
}

impl<T: Any + Send + Sync> From<Weak<T>> for BackRef<T> {
    fn from(owner: Weak<T>) -> Self {
        Self {
            owner,
            kind: PhantomData,
        }
    }
}

impl<T> Clone for BackRef<T> {
    fn clone(&self) -> Self {
        Self {
            owner: self.owner.clone(),
            kind: PhantomData,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_finds_the_same_owner_and_does_not_keep_it_alive() {
        let owner = Arc::new(7_u32);
        let back: BackRef<u32> = Arc::downgrade(&owner).into();
        assert!(Arc::ptr_eq(&back.clone().upgrade().unwrap(), &owner));
        assert_eq!(Arc::strong_count(&owner), 1);
        drop(owner);
        assert!(back.upgrade().is_none());
    }
}
