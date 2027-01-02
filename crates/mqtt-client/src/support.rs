//! Small cross-crate support utilities shared by `mqtt-client`,
//! `mqtt-broker` and the language-binding crates.
//!
//! Everything here exists to give one audited implementation of a pattern
//! that would otherwise be copy-pasted at every call site:
//!
//! - [`redacted_debug!`](crate::redacted_debug) / [`Secret`] — (defined in `stem-mqtt-proto`, re-exported here) `Debug` impls
//!   that never print passwords or private keys (so a stray `{:?}` or
//!   `tracing::debug!(?options)` can't leak credentials into logs).
//! - [`guard_callback`] — runs a foreign (Kotlin/Swift/Python/Go/…)
//!   callback without letting a panic unwind into an I/O task.
//! - [`LockExt`] / [`RwLockExt`] — poison-tolerant lock access. A panic in
//!   one connection task must not turn every later `lock().unwrap()` in the
//!   process into another panic.
//! - [`secs_or`] — the "`0` means use the built-in default" convention used
//!   by every `*_secs` configuration field.
//! - [`EventQueue`] — a bounded, pull-based event queue. Some foreign
//!   runtimes (Dart, Haskell) cannot implement a callback interface that Rust
//!   invokes from its own threads, so every "listener" has a polling twin
//!   (`next_message`, `next_event`) built on this.

use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;

use tokio::sync::Notify;

pub use mqtt_proto::support::{Redacted, Secret};

/// Run a foreign callback, converting a panic into a logged error.
///
/// UniFFI turns an exception thrown by foreign code inside a callback
/// interface into a Rust panic. Without this guard, that panic would
/// unwind through the connection's read loop and silently kill it,
/// leaving the connection looking alive while nothing is being read.
pub fn guard_callback<R>(what: &'static str, f: impl FnOnce() -> R) -> Option<R> {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(value) => Some(value),
        Err(_) => {
            tracing::error!(callback = what, "foreign callback panicked; ignoring");
            None
        }
    }
}

/// Poison-tolerant [`Mutex`] access: a poisoned lock hands back its data
/// instead of panicking, so one crashed task can't take the whole process
/// down with it.
pub trait LockExt<T> {
    fn lock_safe(&self) -> MutexGuard<'_, T>;
}

impl<T> LockExt<T> for Mutex<T> {
    fn lock_safe(&self) -> MutexGuard<'_, T> {
        self.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Poison-tolerant [`RwLock`] access; see [`LockExt`].
pub trait RwLockExt<T> {
    fn read_safe(&self) -> RwLockReadGuard<'_, T>;
    fn write_safe(&self) -> RwLockWriteGuard<'_, T>;
}

impl<T> RwLockExt<T> for RwLock<T> {
    fn read_safe(&self) -> RwLockReadGuard<'_, T> {
        self.read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn write_safe(&self) -> RwLockWriteGuard<'_, T> {
        self.write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// `value` seconds as a [`Duration`], or `default_secs` when `value == 0`
/// (the convention every `*_secs` option in this workspace follows).
pub fn secs_or(value: u32, default_secs: u32) -> Duration {
    Duration::from_secs(u64::from(if value == 0 { default_secs } else { value }))
}

/// A bounded multi-producer queue of events that a single consumer *pulls*
/// with a timeout — for languages that can't receive callbacks.
///
/// Disabled until [`enable`](Self::enable)d, so users of the callback API pay
/// nothing. When full, the **oldest** event is dropped (a slow poller loses
/// history, never memory).
pub struct EventQueue<T> {
    state: Mutex<QueueState<T>>,
    notify: Notify,
}

// Manual: showing the items would take the lock inside Debug.
impl<T> std::fmt::Debug for EventQueue<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EventQueue").finish_non_exhaustive()
    }
}

struct QueueState<T> {
    items: VecDeque<T>,
    /// `0` = disabled: `push` is a no-op.
    capacity: usize,
    /// Events this queue discarded without ever delivering them: overflow in
    /// `push`, and events removed when `enable` shrinks or disables the queue.
    /// Messages offered while the queue is disabled are not counted because
    /// the queue never accepted them.
    dropped: u64,
}

impl<T> Default for EventQueue<T> {
    fn default() -> Self {
        EventQueue {
            state: Mutex::new(QueueState {
                items: VecDeque::new(),
                capacity: 0,
                dropped: 0,
            }),
            notify: Notify::new(),
        }
    }
}

impl<T> EventQueue<T> {
    /// Start (or resize) queueing, keeping at most `capacity` events;
    /// `0` disables the queue and discards anything pending. Every discarded
    /// event is added to [`dropped`](Self::dropped).
    pub fn enable(&self, capacity: usize) {
        let mut state = self.state.lock_safe();
        state.capacity = capacity;
        let discarded = state.items.len().saturating_sub(capacity);
        if discarded > 0 {
            for _ in 0..discarded {
                state.items.pop_front();
            }
            state.dropped = state.dropped.saturating_add(discarded as u64);
        }
    }

    /// Whether the queue is accepting events. Producers on a hot path check
    /// this *before* building (cloning/allocating) an event nobody will read.
    pub fn is_enabled(&self) -> bool {
        self.state.lock_safe().capacity > 0
    }

    /// Queue `event` (dropping the oldest if full) and wake a waiting poller.
    /// A displaced event is counted by [`dropped`](Self::dropped).
    pub fn push(&self, event: T) {
        {
            let mut state = self.state.lock_safe();
            if state.capacity == 0 {
                return;
            }
            if state.items.len() >= state.capacity {
                state.items.pop_front();
                state.dropped = state.dropped.saturating_add(1);
            }
            state.items.push_back(event);
        }
        self.notify.notify_one();
    }

    /// Cumulative number of events this queue discarded without delivering
    /// them, since the queue was created or the counter was last
    /// [taken](Self::take_dropped). Saturates instead of wrapping.
    pub fn dropped(&self) -> u64 {
        self.state.lock_safe().dropped
    }

    /// Read [`dropped`](Self::dropped) and reset it to zero. Queued events and
    /// the queue capacity are unaffected.
    pub fn take_dropped(&self) -> u64 {
        let mut state = self.state.lock_safe();
        std::mem::take(&mut state.dropped)
    }

    fn pop(&self) -> Option<T> {
        self.state.lock_safe().items.pop_front()
    }

    /// The next event, waiting up to `timeout` for one; `None` on timeout.
    pub async fn next(&self, timeout: Duration) -> Option<T> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(event) = self.pop() {
                return Some(event);
            }
            // `notify_one` stores a permit when nobody is waiting, so a push
            // that lands between the `pop` above and this await isn't lost.
            if tokio::time::timeout_at(deadline, self.notify.notified())
                .await
                .is_err()
            {
                return self.pop();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secs_or_uses_default_for_zero() {
        assert_eq!(secs_or(0, 15), Duration::from_secs(15));
        assert_eq!(secs_or(3, 15), Duration::from_secs(3));
    }

    #[test]
    fn guard_callback_swallows_panics() {
        assert_eq!(guard_callback("ok", || 7), Some(7));
        assert_eq!(guard_callback("boom", || -> u8 { panic!("boom") }), None);
    }

    #[test]
    fn poisoned_mutex_is_still_usable() {
        let m = std::sync::Arc::new(Mutex::new(1));
        let m2 = m.clone();
        let _ = std::thread::spawn(move || {
            let _g = m2.lock().unwrap();
            panic!("poison it");
        })
        .join();
        assert!(m.is_poisoned());
        assert_eq!(*m.lock_safe(), 1);
    }

    #[tokio::test]
    async fn event_queue_is_disabled_until_enabled() {
        let q = EventQueue::<u32>::default();
        q.push(1);
        assert_eq!(q.next(Duration::from_millis(20)).await, None);
        q.enable(4);
        q.push(2);
        assert_eq!(q.next(Duration::from_millis(20)).await, Some(2));
    }

    #[tokio::test]
    async fn event_queue_drops_oldest_when_full() {
        let q = EventQueue::<u32>::default();
        q.enable(2);
        for i in 0..5 {
            q.push(i);
        }
        assert_eq!(q.next(Duration::ZERO).await, Some(3));
        assert_eq!(q.next(Duration::ZERO).await, Some(4));
        assert_eq!(q.next(Duration::ZERO).await, None);
    }

    #[tokio::test]
    async fn event_queue_wakes_a_waiting_poller() {
        let q = std::sync::Arc::new(EventQueue::<&'static str>::default());
        q.enable(8);
        let q2 = q.clone();
        let poller = tokio::spawn(async move { q2.next(Duration::from_secs(5)).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        q.push("hello");
        assert_eq!(poller.await.unwrap(), Some("hello"));
    }

    #[test]
    fn option_secret_keeps_presence_signal() {
        assert_eq!(Some(vec![1u8]).describe(), "Some(<redacted>)");
        assert_eq!(None::<Vec<u8>>.describe(), "None");
    }

    #[test]
    fn shrinking_an_enabled_queue_drops_the_oldest_events() {
        let q: EventQueue<u32> = EventQueue::default();
        q.enable(4);
        for i in 0..4 {
            q.push(i);
        }
        q.enable(2);
        assert_eq!(q.take_dropped(), 2);
        q.enable(0); // disabling discards everything
        assert!(!q.is_enabled());
        assert_eq!(q.take_dropped(), 2);
    }

    #[test]
    fn disabled_queue_does_not_count_events_it_never_accepted() {
        let q: EventQueue<u32> = EventQueue::default();
        q.push(1);
        assert_eq!(q.dropped(), 0);
        q.enable(1);
        q.push(2);
        q.push(3); // displaces 2
        assert_eq!(q.dropped(), 1);
        assert_eq!(q.take_dropped(), 1);
        assert_eq!(q.dropped(), 0, "take resets the counter");
        q.enable(4); // growing never discards
        q.push(4);
        assert_eq!(q.dropped(), 0);
        assert_eq!(q.take_dropped(), 0);
    }

    #[test]
    fn drop_counter_survives_reenable_and_saturates() {
        let q: EventQueue<u32> = EventQueue::default();
        q.enable(1);
        for i in 0..3 {
            q.push(i);
        }
        assert_eq!(q.dropped(), 2);
        q.enable(0);
        assert_eq!(q.dropped(), 3, "the retained event is discarded too");
        q.enable(1);
        q.push(9);
        assert_eq!(q.dropped(), 3, "re-enabling keeps the cumulative count");
        assert_eq!(q.take_dropped(), 3);
        assert_eq!(q.dropped(), 0);

        // Saturating, not wrapping: seed the private counter at the maximum and
        // exercise both ways a drop is recorded. Ordinary addition would wrap
        // to zero here instead of staying at the maximum.
        let q: EventQueue<u32> = EventQueue::default();
        q.enable(1);
        q.state.lock_safe().dropped = u64::MAX;
        q.push(1);
        q.push(2); // overflow at the maximum
        assert_eq!(q.dropped(), u64::MAX, "overflow must saturate");
        q.enable(2);
        q.state.lock_safe().dropped = u64::MAX;
        q.push(3);
        q.push(4);
        q.enable(1); // shrink path
        assert_eq!(q.dropped(), u64::MAX, "shrink must saturate");
        assert_eq!(q.take_dropped(), u64::MAX);
        assert_eq!(q.dropped(), 0);
    }
}
