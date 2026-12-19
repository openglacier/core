//! Cancelling a running read (wip/QUERY_CANCEL.md): a token raised from another thread, which the thread running the
//! query and the threads it starts check where the query advances by pieces: a block of a scan, a task of its
//! threads, a wait for its admission. The query then ends with [`StorageError::cancelled`], its memory and spills
//! given back as on any error.
#![cfg_attr(rustfmt, rustfmt_skip)]

use std::{cell::RefCell, sync::{atomic::{AtomicBool, Ordering}, Arc}};
use crate::storage::{StorageError, StorageResult};

/// Raised once by whoever holds a copy; seen by every thread running the query.
#[derive(Clone, Debug, Default)]
pub struct Cancel(Arc<AtomicBool>);

impl Cancel {
    pub fn raise(&self) { self.0.store(true, Ordering::Relaxed); }
    #[must_use] pub fn raised(&self) -> bool { self.0.load(Ordering::Relaxed) }
    #[must_use] pub fn same(&self, other: &Self) -> bool { Arc::ptr_eq(&self.0, &other.0) }
}

thread_local! {
    static CURRENT: RefCell<Option<Cancel>> = const { RefCell::new(None) };
}

/// Runs `body` with `cancel` as the token of the query on this thread; the previous one is restored afterwards.
pub fn with<R>(cancel: Option<Cancel>, body: impl FnOnce() -> R) -> R {
    struct Restore(Option<Cancel>);
    impl Drop for Restore {
        fn drop(&mut self) { CURRENT.set(self.0.take()); }
    }
    let _restore = Restore(CURRENT.replace(cancel));
    body()
}

/// The token of the query on this thread, for the threads it starts ([`with`]).
#[must_use]
pub fn current() -> Option<Cancel> { CURRENT.with_borrow(Clone::clone) }

/// Whether the query on this thread was cancelled.
#[must_use]
pub fn raised() -> bool { CURRENT.with_borrow(|cancel| cancel.as_ref().is_some_and(Cancel::raised)) }

/// An error once the query on this thread was cancelled.
pub fn check() -> StorageResult<()> {
    if raised() { Err(StorageError::cancelled()) } else { Ok(()) }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn the_threads_of_a_query_see_its_token() { let cancel = Cancel::default(); cancel.raise(); assert_eq!(with(Some(cancel), || crate::helpers::on_threads(16, &|_| Ok::<_, ()>(raised()))), Ok(vec![true; 16])); }
    #[test] fn a_token_is_seen_on_its_thread_and_restored_after() { let cancel = Cancel::default(); with(Some(cancel.clone()), || { assert!(check().is_ok()); cancel.raise(); assert!(check().is_err()); with(None, || assert!(!raised())); assert!(raised()); }); assert!(!raised()); }
}
