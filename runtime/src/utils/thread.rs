//! Stack size for runtime-owned threads.

use std::thread;

/// Match Rust's default instead of libc's smaller pthread defaults.
pub(crate) const DEFAULT_STACK_SIZE: usize = 2 * 1024 * 1024;

/// Spawns a thread with an explicit stack size.
pub(crate) fn spawn<F, T>(stack_size: usize, f: F) -> thread::JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    thread::Builder::new()
        .stack_size(stack_size)
        .spawn(f)
        .expect("failed to spawn thread")
}
