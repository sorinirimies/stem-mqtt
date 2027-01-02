//! Internal bounded asynchronous request/response transport for pull decisions.
//!
//! This is not a complete authentication API: callers must fence their own
//! lifecycle and charge every retained byte. See the queue's unit tests and
//! the Blood status document before integrating it into a handshake.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::support::LockExt;
use tokio::sync::{Notify, oneshot};

const MAX_CAPACITY: usize = 1024;
const MAX_BYTES: usize = 64 * 1024 * 1024;
const RESPONSE_RESERVATION: usize = 65_535 + 1024;
const TIMEOUT: Duration = Duration::from_secs(10);

/// Opaque mode-generation token. `Arc` identity avoids wrapping epochs.
#[derive(Clone, Debug)]
pub struct Ticket(Arc<()>);

struct Pending<R, S> {
    request: Option<R>,
    charge: usize,
    deadline: tokio::time::Instant,
    reply: Option<oneshot::Sender<S>>,
}
struct State<R, S> {
    capacity: usize,
    generation: Arc<()>,
    next_id: u64,
    bytes: usize,
    leases: usize,
    pending: HashMap<u64, Pending<R, S>>,
    ready: VecDeque<u64>,
}
impl<R, S> Default for State<R, S> {
    fn default() -> Self {
        Self {
            capacity: 0,
            generation: Arc::new(()),
            next_id: 0,
            bytes: 0,
            leases: 0,
            pending: HashMap::new(),
            ready: VecDeque::new(),
        }
    }
}

/// Async decision primitive. Reservations are logical, not a total-memory bound.
/// Callers must conservatively charge retained input/copies and lifecycle state;
/// consumer-held copies, pre-admission parsing and allocator overhead are excluded.
/// This primitive does not check the semantic type or actual size of responses:
/// its trusted resolver **must** validate those before calling `resolve`.
pub struct DecisionQueue<R, S> {
    state: Mutex<State<R, S>>,
    notify: Notify,
}
impl<R, S> std::fmt::Debug for DecisionQueue<R, S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.state.lock_safe();
        f.debug_struct("DecisionQueue")
            .field("capacity", &state.capacity)
            .field("outstanding", &state.pending.len())
            .field("attempts", &state.leases)
            .field("logical_bytes", &state.bytes)
            .finish()
    }
}
impl<R, S> Default for DecisionQueue<R, S> {
    fn default() -> Self {
        Self {
            state: Mutex::new(State::default()),
            notify: Notify::new(),
        }
    }
}
impl<R, S> DecisionQueue<R, S> {
    /// Replace the mode, invalidate pending decisions and return a fresh ticket.
    /// Zero disables the queue; capacity is capped at 1,024. Reservations from
    /// prior generations remain charged until their futures are reaped.
    pub fn configure(&self, capacity: usize) {
        self.change(Some(capacity));
    }
    /// Cancel pending work while preserving the configured capacity.
    pub fn invalidate(&self) {
        self.change(None);
    }
    fn change(&self, capacity: Option<usize>) {
        let garbage = {
            let mut s = self.state.lock_safe();
            if let Some(capacity) = capacity {
                s.capacity = capacity.min(MAX_CAPACITY);
            }
            s.generation = Arc::new(());
            s.ready.clear();
            s.pending
                .values_mut()
                .map(|p| (p.request.take(), p.reply.take()))
                .collect::<Vec<_>>()
        };
        drop(garbage);
        self.notify.notify_waiters();
    }
    pub fn ticket(&self) -> Option<Ticket> {
        let s = self.state.lock_safe();
        (s.capacity > 0).then(|| Ticket(s.generation.clone()))
    }
    pub fn current(&self, ticket: &Ticket) -> bool {
        let s = self.state.lock_safe();
        s.capacity > 0 && Arc::ptr_eq(&s.generation, &ticket.0)
    }
    /// Hold a caller-calculated reservation across the entire attempt,
    /// including the periods between decisions. Counts and bytes stay charged
    /// through invalidation until this lease is dropped.
    pub fn reserve_attempt(
        self: &Arc<Self>,
        ticket: &Ticket,
        charge: usize,
    ) -> Option<AttemptLease<R, S>> {
        let mut s = self.state.lock_safe();
        if s.capacity == 0 || !Arc::ptr_eq(&s.generation, &ticket.0) || s.leases >= s.capacity {
            return None;
        }
        let total = s.bytes.checked_add(charge)?;
        if total > MAX_BYTES {
            return None;
        }
        s.bytes = total;
        s.leases += 1;
        Some(AttemptLease {
            queue: self.clone(),
            charge,
        })
    }

    /// Admission fails closed on stale mode, overflow, exhausted IDs, integer
    /// overflow or timeout. Includes a 65,535-byte response payload reserve
    /// plus 1,024 bytes of response metadata.
    pub async fn ask(&self, ticket: &Ticket, request: R, retained: usize) -> Option<S> {
        let (id, rx, deadline) = {
            let mut s = self.state.lock_safe();
            if s.capacity == 0 || !Arc::ptr_eq(&s.generation, &ticket.0) {
                return None;
            }
            let charge = retained.checked_add(RESPONSE_RESERVATION)?;
            let total = s.bytes.checked_add(charge)?;
            if s.pending.len() >= s.capacity || total > MAX_BYTES {
                return None;
            }
            let id = s.next_id.checked_add(1)?;
            s.next_id = id;
            s.bytes = total;
            let deadline = tokio::time::Instant::now() + TIMEOUT;
            let (tx, rx) = oneshot::channel();
            s.pending.insert(
                id,
                Pending {
                    request: Some(request),
                    charge,
                    deadline,
                    reply: Some(tx),
                },
            );
            s.ready.push_back(id);
            (id, rx, deadline)
        };
        let _cleanup = Cleanup { queue: self, id };
        self.notify.notify_one();
        tokio::time::timeout_at(deadline, rx).await.ok()?.ok()
    }
    pub async fn next(&self, timeout: Duration) -> Option<(u64, R)> {
        let wait = async {
            let generation = self.state.lock_safe().generation.clone();
            loop {
                let notified = self.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let (answer, garbage) = {
                    let mut s = self.state.lock_safe();
                    if s.capacity == 0 || !Arc::ptr_eq(&s.generation, &generation) {
                        return None;
                    }
                    let mut garbage = Vec::new();
                    let mut answer = None;
                    while let Some(id) = s.ready.pop_front() {
                        if let Some(p) = s.pending.get_mut(&id) {
                            if tokio::time::Instant::now() >= p.deadline {
                                garbage.push((p.request.take(), p.reply.take()));
                            } else if let Some(request) = p.request.take() {
                                answer = Some((id, request));
                                break;
                            }
                        }
                    }
                    (answer, garbage)
                };
                drop(garbage);
                if answer.is_some() {
                    return answer;
                }
                notified.await;
            }
        };
        tokio::time::timeout(timeout, wait).await.ok().flatten()
    }
    /// A response can resolve only a pulled, unexpired request, and only once.
    /// `response_bytes` must be the full conservatively measured logical size.
    pub fn resolve(&self, id: u64, response: S, response_bytes: usize) -> bool {
        let mut s = self.state.lock_safe();
        let Some(p) = s.pending.get_mut(&id) else {
            return false;
        };
        if p.request.is_some() || response_bytes > RESPONSE_RESERVATION {
            return false;
        }
        let Some(reply) = p.reply.take() else {
            return false;
        };
        if tokio::time::Instant::now() >= p.deadline {
            return false;
        }
        let sent = reply.send(response);
        drop(s);
        sent.is_ok()
    }
}
/// Accounting guard, not a mutex guard; holding it never blocks queue access.
pub struct AttemptLease<R, S> {
    queue: Arc<DecisionQueue<R, S>>,
    charge: usize,
}
impl<R, S> std::fmt::Debug for AttemptLease<R, S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AttemptLease")
            .field("charge", &self.charge)
            .finish_non_exhaustive()
    }
}
impl<R, S> Drop for AttemptLease<R, S> {
    fn drop(&mut self) {
        let mut s = self.queue.state.lock_safe();
        s.leases -= 1;
        s.bytes -= self.charge;
    }
}

struct Cleanup<'a, R, S> {
    queue: &'a DecisionQueue<R, S>,
    id: u64,
}
impl<R, S> Drop for Cleanup<'_, R, S> {
    fn drop(&mut self) {
        let pending = {
            let mut s = self.queue.state.lock_safe();
            let pending = s.pending.remove(&self.id);
            if let Some(p) = &pending {
                s.bytes -= p.charge;
            }
            s.ready.retain(|candidate| *candidate != self.id);
            pending
        };
        drop(pending);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn queue(capacity: usize) -> Arc<DecisionQueue<Vec<u8>, Vec<u8>>> {
        let q = Arc::new(DecisionQueue::default());
        q.configure(capacity);
        q
    }
    fn ask(
        q: &Arc<DecisionQueue<Vec<u8>, Vec<u8>>>,
        retained: usize,
    ) -> tokio::task::JoinHandle<Option<Vec<u8>>> {
        let q = q.clone();
        let ticket = q.ticket().unwrap();
        tokio::spawn(async move { q.ask(&ticket, vec![1], retained).await })
    }
    #[tokio::test]
    async fn bounded_pull_requires_one_valid_unexpired_resolution() {
        let q = queue(1);
        let pending = ask(&q, 1);
        let (id, req) = q.next(Duration::from_secs(2)).await.unwrap();
        assert_eq!(req, vec![1]);
        assert_eq!(ask(&q, 1).await.unwrap(), None);
        assert!(!q.resolve(
            id,
            vec![0; RESPONSE_RESERVATION + 1],
            RESPONSE_RESERVATION + 1
        ));
        assert!(q.resolve(id, vec![2], 1));
        assert!(!q.resolve(id, vec![3], 1));
        assert_eq!(pending.await.unwrap(), Some(vec![2]));
        let second = ask(&q, 1);
        let (id2, _) = q.next(Duration::from_secs(2)).await.unwrap();
        assert!(id2 > id);
        assert!(q.resolve(id2, vec![], 0));
        assert_eq!(second.await.unwrap(), Some(vec![]));
    }
    #[tokio::test]
    async fn invalidation_rejects_stale_tickets_and_preserves_reservations_until_reaped() {
        let q = queue(1);
        let stale = q.ticket().unwrap();
        let pending = ask(&q, 1);
        let (id, _) = q.next(Duration::from_secs(2)).await.unwrap();
        q.configure(1);
        assert!(!q.current(&stale));
        assert_eq!(q.ask(&stale, vec![1], 0).await, None);
        assert!(!q.resolve(id, vec![], 0));
        let current = q.ticket().unwrap();
        assert_eq!(
            q.ask(&current, vec![9], 1).await,
            None,
            "old reservation remains charged until reaped"
        );
        assert_eq!(pending.await.unwrap(), None);
        let replacement = ask(&q, 1);
        let (new_id, _) = q.next(Duration::from_secs(2)).await.unwrap();
        assert!(new_id > id);
        assert!(q.resolve(new_id, vec![5], 1));
        assert_eq!(replacement.await.unwrap(), Some(vec![5]));
    }
    #[tokio::test(start_paused = true)]
    async fn timeout_and_cancel_reap_entries_and_reject_late_response() {
        let q = queue(1);
        let pending = ask(&q, 1);
        let (id, _) = q.next(Duration::from_secs(1)).await.unwrap();
        tokio::time::advance(TIMEOUT).await;
        assert!(!q.resolve(id, vec![], 0));
        assert_eq!(pending.await.unwrap(), None);
        let other = ask(&q, 1);
        let (id2, _) = q.next(Duration::from_secs(1)).await.unwrap();
        other.abort();
        assert!(other.await.unwrap_err().is_cancelled());
        assert!(!q.resolve(id2, vec![], 0));
        assert!(q.state.lock_safe().pending.is_empty());
        assert_eq!(q.state.lock_safe().bytes, 0);
    }
    #[tokio::test]
    async fn attempt_reservations_survive_mode_changes_and_cover_gaps_between_rounds() {
        let q = queue(1);
        let ticket = q.ticket().unwrap();
        let lease = q.reserve_attempt(&ticket, 42).unwrap();
        assert_eq!(q.state.lock_safe().bytes, 42);
        q.configure(1);
        let next = q.ticket().unwrap();
        assert!(q.reserve_attempt(&next, 42).is_none());
        assert_eq!(q.state.lock_safe().bytes, 42);
        drop(lease);
        let replacement = q.reserve_attempt(&next, 42).unwrap();
        drop(replacement);
        assert_eq!(q.state.lock_safe().bytes, 0);
    }

    #[tokio::test]
    async fn byte_overflow_and_id_exhaustion_deny_without_queueing() {
        let q = queue(1);
        let ticket = q.ticket().unwrap();
        assert_eq!(q.ask(&ticket, vec![0], MAX_BYTES).await, None);
        assert_eq!(q.ask(&ticket, vec![0], usize::MAX).await, None);
        q.state.lock_safe().next_id = u64::MAX;
        assert_eq!(q.ask(&ticket, vec![0], 0).await, None);
        assert!(q.state.lock_safe().pending.is_empty());
    }
}

#[cfg(test)]
mod concurrency_tests {
    use super::*;
    use std::collections::HashSet;

    /// Real worker threads, but no IO driver: the queue touches no socket, and
    /// a runtime that also drives IO parks the workers through Darling's
    /// kqueue shim, where a timer-only wake can be lost (reproduced: a bare
    /// `timeout_at` on `pending()` never fires with `enable_all()`, while the
    /// same runtime built with `enable_time()` alone is reliable). Dropping
    /// the unused driver keeps four OS threads racing on the queue's mutex.
    #[test]
    fn concurrent_consumers_never_duplicate_or_lose_admitted_decisions() {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_time()
            .build()
            .expect("runtime")
            .block_on(async {
                concurrent_consumers_race().await;
            });
    }

    async fn concurrent_consumers_race() {
        let q = Arc::new(DecisionQueue::<u32, u32>::default());
        q.configure(64);
        let ticket = q.ticket().unwrap();
        let mut producers = Vec::new();
        for n in 0..64 {
            let q = q.clone();
            let ticket = ticket.clone();
            producers.push(tokio::spawn(async move { (n, q.ask(&ticket, n, 4).await) }));
        }
        let mut consumers = Vec::new();
        for _ in 0..64 {
            let q = q.clone();
            consumers.push(tokio::spawn(async move {
                let (id, value) = q.next(Duration::from_secs(3)).await.unwrap();
                assert!(q.resolve(id, value, 4));
                (id, value)
            }));
        }
        let mut ids = HashSet::new();
        let mut values = HashSet::new();
        for consumer in consumers {
            let (id, value) = consumer.await.unwrap();
            assert!(ids.insert(id));
            assert!(values.insert(value));
        }
        for producer in producers {
            let (expected, answer) = producer.await.unwrap();
            assert_eq!(answer, Some(expected));
        }
        assert_eq!(ids.len(), 64);
        assert_eq!(q.state.lock_safe().bytes, 0);
    }
}
