//! A weak reference from a part back to the owner that holds it.
//!
//! The server's connection, media and replacement types own each other in one
//! large loop. With a plain `Weak<Owner>` the compiler has to walk that whole
//! loop again for every async function that touches any member, because it
//! cannot reuse a thread-safety answer reached inside a loop. `BackRef`
//! proves it once, where the reference is made, and ends the walk there.
//!
//! The same walk is repeated inside every `#[async_trait]` method that names a
//! thread-safe bound on one of these types, because the macro adds lifetime
//! bounds that keep the compiler from using its remembered answer. Those
//! methods therefore only call a plain `<name>_body` method that returns
//! `Work`, and their own types hold a `BackRef` instead of a `Weak`.
use std::{
    any::Any,
    future::Future,
    marker::PhantomData,
    pin::Pin,
    sync::{Arc, OnceLock, Weak},
};

/// An async body whose type the caller does not have to look into.
pub(crate) type Work<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub(crate) struct BackRef<T> {
    owner: Weak<dyn Any + Send + Sync>,
    // Kept as a function so that no caller has to prove anything about `T`.
    typed: fn(Arc<dyn Any + Send + Sync>) -> Option<Arc<T>>,
}

impl<T> BackRef<T> {
    /// The owner, or `None` once it has been dropped.
    pub(crate) fn upgrade(&self) -> Option<Arc<T>> {
        (self.typed)(self.owner.upgrade()?)
    }
    /// Whether this refers to exactly `owner`. The reference keeps the
    /// allocation, so a dropped owner's address cannot be taken by another.
    pub(crate) fn is(&self, owner: &Arc<T>) -> bool {
        std::ptr::addr_eq(self.owner.as_ptr(), Arc::as_ptr(owner))
    }
    /// How many owners are left; only for retention and diagnostics.
    pub(crate) fn strong_count(&self) -> usize {
        self.owner.strong_count()
    }
}

impl<T: Any + Send + Sync> From<Weak<T>> for BackRef<T> {
    fn from(owner: Weak<T>) -> Self {
        Self {
            owner,
            typed: |owner| owner.downcast().ok(),
        }
    }
}

impl<T: Any + Send + Sync> Default for BackRef<T> {
    fn default() -> Self {
        Weak::<T>::new().into()
    }
}

impl<T> Clone for BackRef<T> {
    fn clone(&self) -> Self {
        Self {
            owner: self.owner.clone(),
            typed: self.typed,
        }
    }
}

/// A part set once after its owner was built, with the same end to the walk.
pub(crate) struct Late<T>(OnceLock<Box<dyn Any + Send + Sync>>, PhantomData<fn() -> T>);

impl<T> Default for Late<T> {
    fn default() -> Self {
        Self(OnceLock::new(), PhantomData)
    }
}

impl<T: Any> Late<T> {
    pub(crate) fn get(&self) -> Option<&T> {
        self.0.get()?.downcast_ref()
    }
}

impl<T: Any + Send + Sync> Late<T> {
    /// Fails when the part was already set.
    pub(crate) fn set(&self, part: T) -> Result<(), ()> {
        self.0.set(Box::new(part)).map_err(|_| ())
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
        assert!(back.is(&owner));
        assert!(!back.is(&Arc::new(7)));
        assert!(!BackRef::default().is(&owner));
        drop(owner);
        assert!(back.upgrade().is_none());
    }

    #[test]
    fn a_default_reference_has_no_owner() {
        let back = BackRef::<u32>::default();
        assert_eq!(back.strong_count(), 0);
        assert!(back.upgrade().is_none());
    }

    #[test]
    fn a_late_part_is_set_once() {
        let late = Late::<Arc<u32>>::default();
        assert!(late.get().is_none());
        assert!(late.set(Arc::new(1)).is_ok());
        assert!(late.set(Arc::new(2)).is_err());
        assert_eq!(late.get().map(|part| **part), Some(1));
    }
}
