//! Bounded pull-style authentication for runtimes without foreign callbacks.
//!
//! Outstanding requests include pulled, resolved and cancelled requests until
//! the waiting connection future is reaped. All queue failures deny access.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mqtt_client::support::LockExt;
use tokio::sync::{Notify, oneshot};

/// How long a connection waits for the application to answer.
pub const AUTH_QUEUE_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_AUTH_CAPACITY: usize = 4096;
const MAX_AUTH_BYTES: usize = 64 * 1024 * 1024;

/// One CONNECT awaiting an allow/deny decision.
#[derive(Clone, PartialEq, Eq, uniffi::Record)]
pub struct AuthRequest {
    /// Pass this to `resolve_auth_request`.
    pub id: u64,
    pub client_id: String,
    pub username: Option<String>,
    pub password: Option<Vec<u8>>,
}

impl std::fmt::Debug for AuthRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthRequest")
            .field("id", &self.id)
            .field("client_id", &self.client_id)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

struct Pending {
    request: Option<AuthRequest>,
    bytes: usize,
    deadline: tokio::time::Instant,
    reply: Option<oneshot::Sender<bool>>,
}

#[derive(Default)]
struct State {
    running: bool,
    capacity: usize,
    pending_bytes: usize,
    next_id: u64,
    generation: Arc<()>,
    pending: HashMap<u64, Pending>,
    ready: VecDeque<u64>,
}

impl State {
    fn cancel(&mut self) {
        self.ready.clear();
        for pending in self.pending.values_mut() {
            pending.request = None;
            pending.reply.take();
        }
        // Retain count and bytes until the awaiting connection is reaped.
    }
}

#[derive(Default)]
pub struct AuthQueue {
    state: Mutex<State>,
    notify: Notify,
}

impl std::fmt::Debug for AuthQueue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.state.lock_safe();
        f.debug_struct("AuthQueue")
            .field("running", &state.running)
            .field("capacity", &state.capacity)
            .field("outstanding", &state.pending.len())
            .field("pending_bytes", &state.pending_bytes)
            .finish()
    }
}

impl AuthQueue {
    /// Set the maximum outstanding count (clamped to 4096). Zero disables.
    /// A change denies outstanding work but retains its reservations until reaped.
    pub fn enable(&self, capacity: usize) {
        {
            let mut s = self.state.lock_safe();
            s.capacity = capacity.min(MAX_AUTH_CAPACITY);
            s.generation = Arc::new(());
            s.cancel();
        }
        self.notify.notify_waiters();
    }

    /// Invalidate current tickets when a callback provider replaces queue mode.
    pub fn invalidate(&self) {
        {
            let mut s = self.state.lock_safe();
            s.generation = Arc::new(());
            s.cancel();
        }
        self.notify.notify_waiters();
    }

    pub fn start(&self) {
        let mut s = self.state.lock_safe();
        if !s.running {
            s.running = true;
            s.generation = Arc::new(());
        }
    }

    pub fn stop(&self) {
        {
            let mut s = self.state.lock_safe();
            s.running = false;
            s.generation = Arc::new(());
            s.cancel();
        }
        self.notify.notify_waiters();
    }

    /// Called while holding the broker commit gate.
    pub fn ticket(&self) -> Option<Arc<()>> {
        let s = self.state.lock_safe();
        (s.running && s.capacity > 0).then(|| s.generation.clone())
    }

    /// Ask without allocating request copies until count/bytes are admitted.
    pub async fn ask(
        &self,
        ticket: Arc<()>,
        client_id: &str,
        username: Option<&str>,
        password: Option<&[u8]>,
        retained_bytes: usize,
    ) -> bool {
        let (id, rx, deadline) = {
            let mut s = self.state.lock_safe();
            if !s.running || s.capacity == 0 || !Arc::ptr_eq(&ticket, &s.generation) {
                return false;
            }
            let Some(bytes) = retained_bytes
                .checked_add(client_id.len())
                .and_then(|n| n.checked_add(username.map_or(0, str::len)))
                .and_then(|n| n.checked_add(password.map_or(0, <[u8]>::len)))
            else {
                return false;
            };
            let Some(total) = s.pending_bytes.checked_add(bytes) else {
                return false;
            };
            if s.pending.len() >= s.capacity || total > MAX_AUTH_BYTES {
                return false;
            }
            let Some(id) = s.next_id.checked_add(1) else {
                return false;
            };
            s.next_id = id;
            s.pending_bytes = total;
            let deadline = tokio::time::Instant::now() + AUTH_QUEUE_TIMEOUT;
            let (tx, rx) = oneshot::channel();
            s.pending.insert(
                id,
                Pending {
                    request: Some(AuthRequest {
                        id,
                        client_id: client_id.to_owned(),
                        username: username.map(str::to_owned),
                        password: password.map(<[u8]>::to_vec),
                    }),
                    bytes,
                    deadline,
                    reply: Some(tx),
                },
            );
            s.ready.push_back(id);
            (id, rx, deadline)
        };
        let _cleanup = Cleanup { queue: self, id };
        self.notify.notify_one();
        matches!(tokio::time::timeout_at(deadline, rx).await, Ok(Ok(true)))
    }

    pub async fn next(&self, timeout: Duration) -> Option<AuthRequest> {
        let wait = async {
            let generation = self.state.lock_safe().generation.clone();
            loop {
                let notified = self.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                {
                    let mut s = self.state.lock_safe();
                    if !s.running || s.capacity == 0 || !Arc::ptr_eq(&generation, &s.generation) {
                        return None;
                    }
                    while let Some(id) = s.ready.pop_front() {
                        if let Some(p) = s.pending.get_mut(&id) {
                            if tokio::time::Instant::now() >= p.deadline {
                                p.request = None;
                                p.reply.take();
                            } else if let Some(request) = p.request.take() {
                                return Some(request);
                            }
                        }
                    }
                }
                notified.await;
            }
        };
        tokio::time::timeout(timeout, wait).await.ok().flatten()
    }

    pub fn resolve(&self, id: u64, allow: bool) -> bool {
        let mut s = self.state.lock_safe();
        let Some(p) = s.pending.get_mut(&id) else {
            return false;
        };
        if p.request.is_some() {
            return false;
        }
        let Some(reply) = p.reply.take() else {
            return false;
        };
        if tokio::time::Instant::now() >= p.deadline {
            return false;
        }
        reply.send(allow).is_ok()
    }
}

struct Cleanup<'a> {
    queue: &'a AuthQueue,
    id: u64,
}
impl Drop for Cleanup<'_> {
    fn drop(&mut self) {
        let mut s = self.queue.state.lock_safe();
        if let Some(p) = s.pending.remove(&self.id) {
            s.pending_bytes -= p.bytes;
        }
        s.ready.retain(|id| *id != self.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn queue(capacity: usize) -> Arc<AuthQueue> {
        let q = Arc::new(AuthQueue::default());
        q.enable(capacity);
        q.start();
        q
    }

    fn spawn_ask(q: &Arc<AuthQueue>, retained: usize) -> tokio::task::JoinHandle<bool> {
        let q = q.clone();
        let ticket = q.ticket().unwrap();
        tokio::spawn(async move { q.ask(ticket, "c", Some("u"), Some(b"p"), retained).await })
    }

    #[tokio::test]
    async fn answer_allows_or_denies_once_after_pull() {
        for verdict in [true, false] {
            let q = queue(8);
            let asker = spawn_ask(&q, 0);
            let req = q.next(Duration::from_secs(5)).await.unwrap();
            assert_eq!(req.client_id, "c");
            assert_eq!(req.username.as_deref(), Some("u"));
            assert_eq!(req.password.as_deref(), Some(&b"p"[..]));
            assert!(q.resolve(req.id, verdict));
            assert!(!q.resolve(req.id, verdict));
            assert_eq!(asker.await.unwrap(), verdict);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn unanswered_request_times_out_denied_and_is_forgotten() {
        let q = queue(1);
        let ask = spawn_ask(&q, 0);
        let req = q.next(Duration::from_secs(1)).await.unwrap();
        tokio::time::advance(AUTH_QUEUE_TIMEOUT).await;
        assert!(!ask.await.unwrap());
        assert!(!q.resolve(req.id, true));
        assert!(q.next(Duration::from_millis(1)).await.is_none());
    }

    #[tokio::test]
    async fn capacity_covers_pulled_and_resolved_until_reaped() {
        let q = queue(1);
        let first = spawn_ask(&q, 0);
        let req = q.next(Duration::from_secs(1)).await.unwrap();
        assert!(!spawn_ask(&q, 0).await.unwrap());
        assert!(q.resolve(req.id, true));
        // No scheduling point: the waiting task still owns its reservation.
        assert_eq!(q.state.lock_safe().pending.len(), 1);
        let ticket = q.ticket().unwrap();
        assert!(!q.ask(ticket, "c", Some("u"), Some(b"p"), 0).await);
        assert!(first.await.unwrap());
        let next = spawn_ask(&q, 0);
        let req = q.next(Duration::from_secs(1)).await.unwrap();
        assert!(q.resolve(req.id, true));
        assert!(next.await.unwrap());
    }

    #[tokio::test]
    async fn retained_bytes_and_credentials_are_bounded() {
        let q = queue(4);
        let oversized = spawn_ask(&q, MAX_AUTH_BYTES - 2);
        assert!(!oversized.await.unwrap()); // client, user, password need 3 bytes
        let first = spawn_ask(&q, MAX_AUTH_BYTES - 3);
        let req = q.next(Duration::from_secs(1)).await.unwrap();
        assert!(!spawn_ask(&q, 0).await.unwrap());
        assert!(q.resolve(req.id, true));
        assert!(first.await.unwrap());
        let next = spawn_ask(&q, 0);
        let req = q.next(Duration::from_secs(1)).await.unwrap();
        assert!(q.resolve(req.id, true));
        assert!(next.await.unwrap());
    }

    #[tokio::test]
    async fn concurrent_consumers_receive_each_request_once() {
        let q = queue(32);
        let askers = (0..32).map(|_| spawn_ask(&q, 0)).collect::<Vec<_>>();
        let consumers = (0..32)
            .map(|_| {
                let q = q.clone();
                tokio::spawn(async move {
                    let request = q.next(Duration::from_secs(2)).await.unwrap();
                    assert!(q.resolve(request.id, true));
                    request.id
                })
            })
            .collect::<Vec<_>>();
        let mut ids = std::collections::HashSet::new();
        for consumer in consumers {
            assert!(ids.insert(consumer.await.unwrap()));
        }
        for asker in askers {
            assert!(asker.await.unwrap());
        }
        assert_eq!(ids.len(), 32);
    }

    #[tokio::test]
    async fn unread_unknown_duplicate_and_exhausted_ids_fail_closed() {
        let q = queue(1);
        q.state.lock_safe().next_id = u64::MAX - 1;
        let task = spawn_ask(&q, 0);
        tokio::task::yield_now().await;
        assert!(!q.resolve(u64::MAX, true)); // not pulled
        assert!(!q.resolve(42, true));
        let req = q.next(Duration::from_secs(1)).await.unwrap();
        assert_eq!(req.id, u64::MAX);
        assert!(q.resolve(req.id, true));
        assert!(!q.resolve(req.id, true));
        assert!(task.await.unwrap());
        assert!(!spawn_ask(&q, 0).await.unwrap()); // never wrap
    }

    #[tokio::test]
    async fn cancellation_reaps_pulled_and_unpulled_requests() {
        let q = queue(1);
        for pulled in [false, true] {
            let task = spawn_ask(&q, 0);
            tokio::task::yield_now().await;
            let req = if pulled {
                q.next(Duration::from_secs(1)).await
            } else {
                None
            };
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            if let Some(req) = req {
                assert!(!q.resolve(req.id, true));
            }
            assert!(q.state.lock_safe().pending.is_empty());
            assert!(q.state.lock_safe().ready.is_empty());
        }
    }

    #[tokio::test]
    async fn disabling_and_restart_deny_old_requests_and_never_reuse_ids() {
        let q = queue(1);
        let task = spawn_ask(&q, 0);
        let old_ticket = q.ticket().unwrap();
        let req = q.next(Duration::from_secs(1)).await.unwrap();
        q.stop();
        q.start();
        assert!(!q.resolve(req.id, true));
        assert!(!q.ask(old_ticket, "old", None, None, 0).await);
        let current = q.ticket().unwrap();
        assert!(!q.ask(current, "new", None, None, 0).await); // old reservation not yet reaped
        assert!(!task.await.unwrap());
        let next = spawn_ask(&q, 0);
        let new = q.next(Duration::from_secs(1)).await.unwrap();
        assert!(new.id > req.id);
        q.enable(0);
        assert!(!q.resolve(new.id, true));
        assert!(!next.await.unwrap());
    }

    #[tokio::test]
    async fn disabling_wakes_old_consumer_without_crossing_restart() {
        let q = queue(1);
        let consumer = tokio::spawn({
            let q = q.clone();
            async move { q.next(Duration::from_secs(60)).await }
        });
        tokio::task::yield_now().await;
        q.stop();
        q.start();
        assert!(consumer.await.unwrap().is_none());
    }

    #[test]
    fn debug_never_prints_the_password() {
        let req = AuthRequest {
            id: 1,
            client_id: "c".into(),
            username: Some("u".into()),
            password: Some(b"hunter2".to_vec()),
        };
        let text = format!("{req:?}");
        assert!(!text.contains("hunter2") && !text.contains("104"), "{text}");
        assert!(!queue(1).resolve(42, true));
    }
}
