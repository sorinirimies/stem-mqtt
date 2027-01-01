//! Bounded pull decisions for asynchronous topic authorization.
//!
//! Allowed responses must be fenced against takeover, mode changes and
//! shutdown when their effects are committed.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mqtt_client::support::LockExt;
use tokio::sync::{Notify, oneshot};

use crate::TopicAction;

/// Bounds retained queued work even when peer EOF is hidden by backpressure.
const MAX_DECISION_TIMEOUT: Duration = Duration::from_secs(30);

/// One topic decision, containing no payload or credentials.
#[derive(Debug, Clone)]
pub struct TopicRequest {
    /// A broker-local ID never reused during this broker's lifetime.
    pub id: u64,
    /// Exact MQTT client ID associated with the request.
    pub client_id: String,
    /// Publish or subscribe.
    pub action: TopicAction,
    /// Publish topic or subscription filter (inner filter for shared subscriptions).
    pub topic: String,
}

struct Pending {
    // Taken out when delivered to a consumer; a guessed ID cannot be answered.
    request: Option<TopicRequest>,
    bytes: usize,
    deadline: tokio::time::Instant,
    reply: Option<oneshot::Sender<bool>>,
}

#[derive(Default)]
struct State {
    enabled: bool,
    running: bool,
    capacity: usize,
    max_bytes: usize,
    pending_bytes: usize,
    timeout: Duration,
    next_id: u64,
    // Identity rather than a wrapping counter: an old waiter holds its Arc.
    generation: Arc<()>,
    pending: HashMap<u64, Pending>,
    ready: VecDeque<u64>,
}

impl State {
    fn cancel_pending(&mut self) {
        self.ready.clear();
        for pending in self.pending.values_mut() {
            pending.request = None;
            pending.reply.take();
        }
        // Retain every reservation until its request future actually drops.
        // This includes old lifecycles across a rapid stop/restart.
    }
}

#[derive(Default)]
pub(crate) struct TopicQueue {
    state: Mutex<State>,
    notify: Notify,
}

impl TopicQueue {
    /// Replace the policy queue configuration and deny its prior requests.
    /// Invalid parameters leave the previous queue intact.
    pub fn configure(&self, capacity: usize, max_bytes: usize, timeout: Duration) -> bool {
        if capacity == 0
            || capacity > 4096
            || max_bytes == 0
            || max_bytes > 64 * 1024 * 1024
            || timeout.is_zero()
            || timeout > MAX_DECISION_TIMEOUT
        {
            return false;
        }
        {
            let mut s = self.state.lock_safe();
            s.enabled = true;
            s.capacity = capacity;
            s.max_bytes = max_bytes;
            s.timeout = timeout;
            s.generation = Arc::new(());
            s.cancel_pending();
        }
        self.notify.notify_waiters();
        true
    }

    /// Disable the queue, denying requests already in progress.
    pub fn disable(&self) {
        {
            let mut s = self.state.lock_safe();
            s.enabled = false;
            s.generation = Arc::new(());
            s.cancel_pending();
        }
        self.notify.notify_waiters();
    }

    /// Mark the broker running; configuration and ID sequence are preserved.
    pub fn start(&self) {
        let mut s = self.state.lock_safe();
        if !s.running {
            s.running = true;
            s.generation = Arc::new(());
        }
    }

    /// Stop the broker and deny all outstanding decisions.
    pub fn stop(&self) {
        {
            let mut s = self.state.lock_safe();
            s.running = false;
            s.generation = Arc::new(());
            s.cancel_pending();
        }
        self.notify.notify_waiters();
    }

    /// Snapshot a running queue generation while holding the broker commit gate.
    pub fn ticket(&self) -> Option<(Arc<()>, Duration)> {
        let s = self.state.lock_safe();
        (s.enabled && s.running).then(|| (s.generation.clone(), s.timeout))
    }

    /// Every queue failure denies. A ticket from an old lifecycle or queue
    /// configuration cannot enqueue into a later one.
    pub async fn ask(
        self: &Arc<Self>,
        ticket: Arc<()>,
        client_id: String,
        action: TopicAction,
        topic: String,
        retained_bytes: usize,
    ) -> bool {
        let (id, rx, deadline) = {
            let mut s = self.state.lock_safe();
            if !s.enabled || !s.running || !Arc::ptr_eq(&ticket, &s.generation) {
                return false;
            }
            let Some(bytes) = client_id
                .len()
                .checked_add(topic.len())
                .and_then(|n| n.checked_add(retained_bytes))
            else {
                return false;
            };
            let Some(total) = s.pending_bytes.checked_add(bytes) else {
                return false;
            };
            if s.pending.len() >= s.capacity || total > s.max_bytes {
                return false;
            }
            s.pending_bytes = total;
            // Never reuse an ID, including across restart or reconfiguration.
            let Some(id) = s.next_id.checked_add(1) else {
                s.pending_bytes -= bytes;
                return false;
            };
            s.next_id = id;
            let (tx, rx) = oneshot::channel();
            let deadline = tokio::time::Instant::now() + s.timeout;
            s.pending.insert(
                id,
                Pending {
                    request: Some(TopicRequest {
                        id,
                        client_id,
                        action,
                        topic,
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

    /// Wait for one request. A delivered request still occupies capacity until
    /// decided, cancelled or timed out.
    pub async fn next(&self, timeout: Duration) -> Option<TopicRequest> {
        let wait = async {
            let generation = self.state.lock_safe().generation.clone();
            loop {
                // Register before checking state, including for multiple waiters.
                let notified = self.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                {
                    let mut s = self.state.lock_safe();
                    if !s.enabled || !s.running || !Arc::ptr_eq(&generation, &s.generation) {
                        return None;
                    }
                    while let Some(id) = s.ready.pop_front() {
                        let expired = s
                            .pending
                            .get(&id)
                            .is_some_and(|p| tokio::time::Instant::now() >= p.deadline);
                        if expired {
                            if let Some(pending) = s.pending.get_mut(&id) {
                                pending.request = None;
                                pending.reply.take();
                            }
                            continue;
                        }
                        if let Some(req) = s.pending.get_mut(&id).and_then(|p| p.request.take()) {
                            return Some(req);
                        }
                    }
                }
                notified.await;
            }
        };
        tokio::time::timeout(timeout, wait).await.ok().flatten()
    }

    /// Only a pulled, still-live request can be answered, exactly once.
    pub fn resolve(&self, id: u64, allow: bool) -> bool {
        let mut s = self.state.lock_safe();
        let Some(pending) = s.pending.get_mut(&id) else {
            return false;
        };
        if pending.request.is_some() {
            return false;
        }
        let Some(reply) = pending.reply.take() else {
            return false;
        };
        // Keep the reservation until the waiting task is polled or dropped;
        // it still owns the packet even after the decision was sent.
        if tokio::time::Instant::now() >= pending.deadline {
            return false;
        }
        reply.send(allow).is_ok()
    }
}

/// An aborted task, timeout or normal completion cannot leak a queue slot.
struct Cleanup<'a> {
    queue: &'a TopicQueue,
    id: u64,
}

impl Drop for Cleanup<'_> {
    fn drop(&mut self) {
        let mut s = self.queue.state.lock_safe();
        if let Some(pending) = s.pending.remove(&self.id) {
            s.pending_bytes -= pending.bytes;
        }
        s.ready.retain(|id| *id != self.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn queue(capacity: usize) -> Arc<TopicQueue> {
        let q = Arc::new(TopicQueue::default());
        assert!(q.configure(capacity, 1024 * 1024, Duration::from_secs(30)));
        q.start();
        q
    }

    fn spawn_ask(q: &Arc<TopicQueue>) -> tokio::task::JoinHandle<bool> {
        let q = q.clone();
        tokio::spawn(async move {
            let Some((ticket, _)) = q.ticket() else {
                return false;
            };
            q.ask(
                ticket,
                "client".into(),
                TopicAction::Publish,
                "a/b".into(),
                0,
            )
            .await
        })
    }

    #[test]
    fn decision_timeout_is_capped_and_invalid_configuration_preserves_previous() {
        let q = TopicQueue::default();
        assert!(q.configure(1, 1024, Duration::from_secs(30)));
        assert!(!q.configure(2, 2048, Duration::from_millis(30_001)));
        assert!(!q.configure(2, 2048, Duration::ZERO));
        q.start();
        assert_eq!(q.ticket().unwrap().1, Duration::from_secs(30));
    }

    #[tokio::test]
    async fn capacity_includes_pulled_requests_and_answers_are_single_use() {
        let q = queue(1);
        let first = spawn_ask(&q);
        let request = q.next(Duration::from_secs(1)).await.unwrap();
        assert_eq!(request.client_id, "client");
        assert!(matches!(request.action, TopicAction::Publish));
        assert_eq!(request.topic, "a/b");
        assert!(!spawn_ask(&q).await.unwrap());
        assert!(q.resolve(request.id, true));
        assert!(!q.resolve(request.id, true));
        assert!(first.await.unwrap());
    }

    #[tokio::test]
    async fn resolved_request_stays_charged_until_waiter_reaps_it() {
        let q = queue(1);
        let first = spawn_ask(&q);
        let req = q.next(Duration::from_secs(1)).await.unwrap();
        assert!(q.resolve(req.id, true));
        let (ticket, _) = q.ticket().unwrap();
        assert!(
            !q.ask(
                ticket,
                "client".into(),
                TopicAction::Publish,
                "a/b".into(),
                0
            )
            .await
        );
        assert!(first.await.unwrap());
        let next = spawn_ask(&q);
        let req = q.next(Duration::from_secs(1)).await.unwrap();
        assert!(q.resolve(req.id, true));
        assert!(next.await.unwrap());
    }

    #[tokio::test]
    async fn cancelled_request_stays_charged_across_restart_until_reaped() {
        let q = queue(1);
        let first = spawn_ask(&q);
        let req = q.next(Duration::from_secs(1)).await.unwrap();
        q.stop();
        q.start();
        assert!(!q.resolve(req.id, true));
        let (ticket, _) = q.ticket().unwrap();
        assert!(
            !q.ask(
                ticket,
                "client".into(),
                TopicAction::Publish,
                "a/b".into(),
                0
            )
            .await
        );
        assert!(!first.await.unwrap());
        let next = spawn_ask(&q);
        let req = q.next(Duration::from_secs(1)).await.unwrap();
        assert!(q.resolve(req.id, true));
        assert!(next.await.unwrap());
    }

    #[tokio::test]
    async fn byte_budget_includes_pulled_requests_until_resolution() {
        let q = Arc::new(TopicQueue::default());
        assert!(q.configure(4, 9, Duration::from_secs(30)));
        q.start();
        let first = spawn_ask(&q); // "client" + "a/b" == 9 bytes
        let req = q.next(Duration::from_secs(1)).await.unwrap();
        assert!(!spawn_ask(&q).await.unwrap());
        assert!(q.resolve(req.id, true));
        assert!(first.await.unwrap());
        let second = spawn_ask(&q);
        let req = q.next(Duration::from_secs(1)).await.unwrap();
        assert!(q.resolve(req.id, false));
        assert!(!second.await.unwrap());
    }

    #[tokio::test]
    async fn retained_packet_bytes_are_charged_until_waiter_finishes() {
        let q = Arc::new(TopicQueue::default());
        assert!(q.configure(4, 100, Duration::from_secs(30)));
        q.start();
        let ticket = q.ticket().unwrap().0;
        let first = tokio::spawn({
            let q = q.clone();
            async move {
                q.ask(ticket, "c".into(), TopicAction::Publish, "t".into(), 98)
                    .await
            }
        });
        let req = q.next(Duration::from_secs(1)).await.unwrap();
        let ticket = q.ticket().unwrap().0;
        assert!(
            !q.ask(ticket, "c".into(), TopicAction::Publish, "t".into(), 1)
                .await
        );
        assert!(q.resolve(req.id, true));
        let ticket = q.ticket().unwrap().0;
        assert!(
            !q.ask(ticket, "c".into(), TopicAction::Publish, "t".into(), 1)
                .await
        );
        assert!(first.await.unwrap());
    }

    #[tokio::test]
    async fn concurrent_consumers_receive_distinct_requests_once() {
        let q = queue(32);
        let asks: Vec<_> = (0..32).map(|_| spawn_ask(&q)).collect();
        let consumers: Vec<_> = (0..32)
            .map(|_| {
                let q = q.clone();
                tokio::spawn(async move {
                    let req = q.next(Duration::from_secs(2)).await.unwrap();
                    assert!(q.resolve(req.id, true));
                    assert!(!q.resolve(req.id, true));
                    req.id
                })
            })
            .collect();
        let mut ids = std::collections::HashSet::new();
        for consumer in consumers {
            assert!(ids.insert(consumer.await.unwrap()));
        }
        for ask in asks {
            assert!(ask.await.unwrap());
        }
        assert_eq!(ids.len(), 32);
    }

    #[tokio::test]
    async fn cancellation_reclaims_pulled_and_unpulled_slots() {
        let q = queue(1);
        let a = spawn_ask(&q);
        let request = q.next(Duration::from_secs(1)).await.unwrap();
        a.abort();
        let _ = a.await;
        assert!(!q.resolve(request.id, true));
        let b = spawn_ask(&q);
        tokio::task::yield_now().await;
        b.abort();
        let _ = b.await;
        assert!(q.next(Duration::from_millis(1)).await.is_none());
        let c = spawn_ask(&q);
        let req = q.next(Duration::from_secs(1)).await.unwrap();
        assert!(q.resolve(req.id, false));
        assert!(!c.await.unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn timeout_removes_unread_and_pulled_requests_and_rejects_late_answers() {
        let q = queue(1);
        let a = spawn_ask(&q);
        let req = q.next(Duration::from_secs(1)).await.unwrap();
        tokio::time::advance(Duration::from_secs(31)).await;
        // Even if the waiting task has not yet been scheduled, the resolver
        // must reject an answer after the absolute deadline.
        assert!(!q.resolve(req.id, true));
        assert!(!a.await.unwrap());
        let b = spawn_ask(&q);
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(31)).await;
        assert!(!b.await.unwrap());
        assert!(q.next(Duration::from_millis(1)).await.is_none());
    }

    #[tokio::test]
    async fn old_ticket_cannot_enqueue_after_restart() {
        let q = queue(1);
        let (ticket, _) = q.ticket().unwrap();
        q.stop();
        q.start();
        assert!(
            !q.ask(ticket, "old".into(), TopicAction::Publish, "a".into(), 0)
                .await
        );
        assert!(q.next(Duration::from_millis(1)).await.is_none());
    }

    #[tokio::test]
    async fn waiting_consumer_does_not_cross_a_restart_or_reconfiguration() {
        let q = queue(1);
        let waiting = tokio::spawn({
            let q = q.clone();
            async move { q.next(Duration::from_secs(60)).await }
        });
        tokio::task::yield_now().await;
        q.stop();
        q.start();
        let asker = spawn_ask(&q);
        assert!(waiting.await.unwrap().is_none());
        let req = q.next(Duration::from_secs(1)).await.unwrap();
        assert!(q.resolve(req.id, true));
        assert!(asker.await.unwrap());

        let waiting = tokio::spawn({
            let q = q.clone();
            async move { q.next(Duration::from_secs(60)).await }
        });
        tokio::task::yield_now().await;
        assert!(q.configure(1, 1024 * 1024, Duration::from_secs(30)));
        assert!(waiting.await.unwrap().is_none());
    }

    #[tokio::test]
    async fn stop_restart_and_reconfigure_deny_waiters_without_reusing_ids() {
        let q = queue(2);
        let a = spawn_ask(&q);
        let req = q.next(Duration::from_secs(1)).await.unwrap();
        q.stop();
        assert!(!a.await.unwrap());
        assert!(!q.resolve(req.id, true));
        assert!(!spawn_ask(&q).await.unwrap());
        q.start();
        let b = spawn_ask(&q);
        let new = q.next(Duration::from_secs(1)).await.unwrap();
        assert!(new.id > req.id);
        assert!(!q.configure(0, 1024, Duration::from_secs(1)));
        assert!(q.configure(2, 1024, Duration::from_secs(1)));
        assert!(!b.await.unwrap());
        assert!(!q.resolve(new.id, true));
        q.disable();
        assert!(!spawn_ask(&q).await.unwrap());
    }
}
