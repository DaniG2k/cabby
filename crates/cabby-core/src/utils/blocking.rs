//! Synchronous waits on threads that other work shares.
//!
//! Cabby's synchronous interfaces (a hub gate's queue, the remote-commands
//! pool, the brokers' and pub/sub adapters' network calls) are called from
//! plain threads and from the workers of Tokio runtimes. A worker that parks
//! in a synchronous wait runs none of its runtime's other tasks meanwhile; as
//! many of them as the runtime has workers stop every connection on it. A
//! caller that may wait for long therefore goes through [`wait`], which runs
//! the wait through `tokio::task::block_in_place` on a multi-threaded
//! runtime, so the runtime hands its other tasks to another thread for the
//! duration. Anywhere else (a plain thread, a current-thread runtime, where
//! `block_in_place` panics) the wait just runs.
//!
//! Callers try the operation without waiting first and call [`wait`] only
//! when they must wait, so the common path pays nothing for it.

use std::sync::{Mutex, MutexGuard, PoisonError, TryLockError};

use tokio::runtime::{Handle, RuntimeFlavor};

/// How often [`lock`] tries a held mutex again before it waits for it (as
/// often as the standard mutex spins before it parks).
const LOCK_SPINS: u32 = 100;

/// Runs `f`, a synchronous wait, so that it holds no thread a Tokio runtime
/// needs for its other tasks (see the module docs).
///
/// The runtime is the innermost one the calling thread has entered: its
/// worker threads and its `block_on` thread, where `block_in_place` is
/// allowed, or a thread that entered its handle without running it, where
/// `block_in_place` runs `f` as it is. A thread that enters a multi-threaded
/// runtime's handle from inside a current-thread runtime's task would make
/// `block_in_place` panic; nothing in Cabby enters a handle there.
pub fn wait<R>(f: impl FnOnce() -> R) -> R {
    if on_multi_thread_runtime() { tokio::task::block_in_place(f) } else { f() }
}

/// Whether the innermost Tokio runtime the calling thread has entered is a
/// multi-threaded one.
fn on_multi_thread_runtime() -> bool {
    Handle::try_current().is_ok_and(|h| h.runtime_flavor() == RuntimeFlavor::MultiThread)
}

/// Locks `mutex` (poisoning ignored, as elsewhere), waiting through [`wait`]
/// when it stays held: for mutexes held across a hand-off that may wait for
/// long (a hub gate's queue), so that the threads queued behind the holder
/// leave their runtime too. A mutex held only for a moment is taken as with
/// `Mutex::lock`: one atomic operation when it is free, a short spin when it
/// is held.
pub fn lock<T: ?Sized>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    for _ in 0..LOCK_SPINS {
        match mutex.try_lock() {
            Ok(guard) => return guard,
            Err(TryLockError::Poisoned(e)) => return e.into_inner(),
            Err(TryLockError::WouldBlock) => std::hint::spin_loop(),
        }
    }
    wait(|| mutex.lock().unwrap_or_else(PoisonError::into_inner))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;

    #[test]
    fn waits_run_on_every_kind_of_caller() {
        assert_eq!(1, wait(|| 1));
        let current = tokio::runtime::Builder::new_current_thread().build().unwrap();
        assert_eq!(2, current.block_on(async { wait(|| 2) }));
        let multi = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
        assert_eq!(3, multi.block_on(async { wait(|| 3) }));
        assert_eq!(4, multi.block_on(multi.spawn(async { wait(|| 4) })).unwrap());
        assert_eq!(5, multi.block_on(multi.spawn_blocking(|| wait(|| 5))).unwrap());
        let _entered = multi.enter();
        assert_eq!(6, wait(|| 6));
    }

    #[test]
    fn lock_takes_a_free_a_poisoned_and_a_released_mutex() {
        let mutex = Arc::new(Mutex::new(0));
        *lock(&mutex) += 1;

        let held = lock(&mutex);
        let other = std::thread::spawn({
            let mutex = mutex.clone();
            move || *lock(&mutex) += 1
        });
        std::thread::sleep(Duration::from_millis(20));
        assert!(!other.is_finished(), "took a held mutex");
        drop(held);
        other.join().unwrap();

        let poisoner = mutex.clone();
        let _ = std::thread::spawn(move || {
            let _guard = poisoner.lock().unwrap();
            panic!("poisons the mutex");
        })
        .join();
        assert_eq!(2, *lock(&mutex));
    }
}
