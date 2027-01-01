//! Session registry: owns the `client_id -> Session` map and every
//! operation that only needs that map — attach/detach on (re)connect,
//! per-client send/queue/QoS-2 bookkeeping, and fanning a published
//! message out to matching subscribers. Retained-message storage
//! ([`crate::retain::RetainStore`]) and event notification
//! ([`crate::events::EventHub`]) are separate concerns the broker
//! composes alongside this registry rather than folding into it.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use mqtt_client::protocol::ack::SimpleAck;
use mqtt_client::protocol::connect::Will;
use mqtt_client::protocol::packet::Packet;
use mqtt_client::protocol::publish::PublishPacket;
use mqtt_client::support::{LockExt, RwLockExt};
use mqtt_client::{MqttVersion, QoS};
use tokio::sync::{mpsc, oneshot};

use crate::index::{IndexEntry, SubscriptionIndex};
use crate::session::{
    LiveConn, MAX_INCOMING_QOS2, MAX_INCOMING_QOS2_BYTES, MAX_SUBSCRIPTIONS_PER_SESSION,
    OutboundBudget, PendingRedelivery, Qos0Frames, QueuedMessage, RedeliveryEntry,
    ReservedOutbound, Session, ShutdownReason, Subscription,
};

/// How often [`SessionRegistry::retry_pending`] sweeps MQTT 3.1.1 unacked
/// outgoing QoS 1/2 packets to resend, unless overridden by
/// [`crate::config::MqttBrokerConfig::redelivery_interval_secs`].
pub const DEFAULT_REDELIVERY_INTERVAL: Duration = Duration::from_secs(5);
/// Resends attempted before giving up on a packet (best-effort beyond
/// this — there's no unbounded retry queue to avoid unbounded memory
/// growth for a permanently-gone peer).
pub const MAX_REDELIVERY_ATTEMPTS: u32 = 5;

/// Everything [`SessionRegistry::attach`] needs to bind a new connection to
/// a session.
#[derive(Debug)]
pub struct AttachRequest {
    pub client_id: String,
    pub version: MqttVersion,
    pub clean_start: bool,
    /// MQTT 5 client's nonzero Receive Maximum (ignored for 3.1.1).
    pub receive_maximum: u16,
    /// Effective post-disconnect session lifetime; None means no expiry.
    pub session_expiry: Option<Duration>,
    pub will: Option<Will>,
    /// Per-session offline queue cap (`0` = unlimited).
    pub max_queued: usize,
    /// Cap on simultaneously connected clients (`0` = unlimited).
    pub max_clients: u32,
    /// Writer-task channel for this connection.
    pub sender: mpsc::Sender<Bytes>,
    /// Byte budget for that channel (shared with the writer task).
    pub budget: OutboundBudget,
    /// Lets the registry (eviction, broker stop) shut this connection down.
    pub shutdown: oneshot::Sender<ShutdownReason>,
}

/// Why [`SessionRegistry::attach`] refused a connection.
#[derive(Debug, PartialEq, Eq)]
pub enum AttachError {
    /// `max_clients` simultaneous connections are already live.
    QuotaExceeded,
    /// The broker is stopping (or stopped); no new connections are taken.
    Stopped,
}

/// Result of [`SessionRegistry::add_subscription`].
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum SubscribeOutcome {
    /// A subscription that didn't exist before.
    New,
    /// An existing subscription had its options replaced.
    Replaced,
    /// Refused: the session is at its per-session subscription cap.
    LimitReached,
    /// The client has no session (already gone).
    NoSession,
}

/// A successfully attached connection.
#[derive(Debug, PartialEq, Eq)]
pub struct Attached {
    /// Whether a previous session for this client id was resumed.
    pub session_present: bool,
    /// Identifies this connection to [`SessionRegistry::detach`].
    pub conn_id: u64,
}

/// A prepared frame is revalidated against the session after capacity arrives.
pub(crate) struct ReplayFrame {
    pub packet: Packet,
    pub id: Option<u16>,
    pub order: u64,
}

pub(crate) enum ReplayStep {
    Send(Box<ReplayFrame>),
    Wait,
}

/// Registry of every client session the broker currently knows about,
/// whether connected right now or retained offline.
#[derive(Debug)]
pub struct SessionRegistry {
    sessions: RwLock<HashMap<String, Arc<Mutex<Session>>>>,
    /// Number of sessions that currently have a live connection.
    client_count: AtomicU32,
    next_conn_id: AtomicU64,
    /// Topic trie of every subscription, so a PUBLISH finds its subscribers
    /// without scanning all sessions. Lock order: `sessions` → a session →
    /// `index`; a lookup copies its matches out and releases `index` before
    /// touching any session.
    index: RwLock<SubscriptionIndex>,
    /// Round-robin cursor for shared-subscription groups.
    shared_cursor: AtomicUsize,
    /// Set by [`Self::shutdown_all`]; makes [`Self::attach`] refuse, so a
    /// connection that finishes its handshake after `stop()` can't slip in.
    closed: AtomicBool,
}

impl SessionRegistry {
    pub fn new() -> Self {
        SessionRegistry {
            sessions: RwLock::new(HashMap::new()),
            client_count: AtomicU32::new(0),
            next_conn_id: AtomicU64::new(1),
            index: RwLock::new(SubscriptionIndex::default()),
            shared_cursor: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
        }
    }

    /// Remove every subscription of a discarded session from the index.
    fn unindex_session(&self, client_id: &str, session: &Session) {
        let mut index = self.index.write_safe();
        for key in session.subscriptions.keys() {
            index.remove(client_id, key);
        }
    }

    /// Accept connections again (the broker was restarted).
    pub fn reopen(&self) {
        self.closed.store(false, Ordering::Release);
    }

    pub fn client_count(&self) -> u32 {
        self.client_count.load(Ordering::Relaxed)
    }

    /// Run `f` on `client_id`'s session, if there is one. The common shape
    /// of almost every registry operation — look up, lock, act — so each
    /// one below is just its action.
    fn with_session<R>(&self, client_id: &str, f: impl FnOnce(&mut Session) -> R) -> Option<R> {
        let sessions = self.sessions.read_safe();
        let session = sessions.get(client_id)?;
        let mut guard = session.lock_safe();
        Some(f(&mut guard))
    }

    /// Attach (creating or resuming) the session for `client_id` and bind
    /// the new connection to it, **atomically**: the quota check, eviction
    /// of any previous connection with the same client id
    /// (MQTT-3.1.4-3), session creation/resumption, and installing the
    /// new connection's channels all happen under one lock, so no other
    /// CONNECT can interleave.
    pub fn attach(&self, req: AttachRequest) -> Result<Attached, AttachError> {
        let mut sessions = self.sessions.write_safe();
        if self.closed.load(Ordering::Acquire) {
            return Err(AttachError::Stopped);
        }
        let existing = sessions.get(&req.client_id).cloned();

        let session_present = !req.clean_start
            && existing
                .as_ref()
                .is_some_and(|session| session.lock_safe().resumable_at(Instant::now()));
        let was_connected = existing
            .as_ref()
            .is_some_and(|s| s.lock_safe().is_connected());
        // A takeover replaces a connection rather than adding one, so it
        // never counts against the quota.
        if !was_connected
            && req.max_clients > 0
            && self.client_count.load(Ordering::Relaxed) >= req.max_clients
        {
            return Err(AttachError::QuotaExceeded);
        }

        // A 3.1.1 session may contain more in-flight state than the MQTT 5
        // limits permit. Refuse a cross-version resume before eviction rather
        // than silently bypassing the MQTT 5 resource bounds.
        if req.version.is_v5()
            && session_present
            && existing
                .as_ref()
                .is_some_and(|s| !s.lock_safe().pending_fits_qos5())
        {
            return Err(AttachError::QuotaExceeded);
        }

        // IDs fence late connection work. Never wrap and reuse one; on
        // exhaustion refuse before evicting an existing connection.
        // `sessions` is write-locked for the whole attach, so no other attach
        // can race this checked load/store.
        let conn_id = self.next_conn_id.load(Ordering::Relaxed);
        let next = conn_id.checked_add(1).ok_or(AttachError::Stopped)?;
        self.next_conn_id.store(next, Ordering::Relaxed);

        // Evict the previous connection, if any.
        if let Some(session) = &existing
            && let Some(mut old) = session.lock_safe().conn.take()
        {
            self.client_count.fetch_sub(1, Ordering::Relaxed);
            if let Some(shutdown) = old.shutdown.take() {
                let _ = shutdown.send(ShutdownReason::TakenOver);
            }
        }

        let session = match existing {
            Some(session) if session_present => session,
            replaced => {
                if let Some(old) = replaced {
                    self.unindex_session(&req.client_id, &old.lock_safe());
                }
                let session = Arc::new(Mutex::new(Session::new(
                    req.client_id.clone(),
                    req.version,
                    req.clean_start,
                    req.max_queued,
                )));
                sessions.insert(req.client_id.clone(), session.clone());
                session
            }
        };

        {
            let mut guard = session.lock_safe();
            guard.version = req.version;
            guard.clean_start = req.clean_start;
            guard.session_expiry = req.session_expiry;
            guard.will = req.will;
            guard.offline_since = None;
            guard.conn = Some(LiveConn {
                id: conn_id,
                ready: false,
                delivery_failed: false,
                receive_maximum: req.receive_maximum,
                send_quota: req.receive_maximum,
                wake: Arc::new(tokio::sync::Notify::new()),
                sender: req.sender,
                budget: req.budget,
                shutdown: Some(req.shutdown),
            });
        }
        self.client_count.fetch_add(1, Ordering::Relaxed);
        Ok(Attached {
            session_present,
            conn_id,
        })
    }

    /// Detach connection `conn_id` from `client_id`'s session. If
    /// The session is discarded for a zero effective expiry; otherwise it is
    /// retained (minus the live connection) until its expiry interval elapses.
    /// Returns the will to publish, if the disconnect was ungraceful and
    /// one was configured.
    ///
    /// A **no-op if `conn_id` is no longer the session's current
    /// connection** — i.e. a newer connection already took the session
    /// over. Without this check, the evicted connection's teardown would
    /// rip the session (and publish a spurious will) out from under its
    /// replacement.
    pub fn detach(&self, client_id: &str, conn_id: u64, graceful: bool) -> Option<Will> {
        // One write lock for the whole operation: releasing it between
        // "mark detached" and "remove clean session" would let a racing
        // CONNECT resume a session that's about to be deleted.
        let mut sessions = self.sessions.write_safe();
        let session = sessions.get(client_id)?.clone();
        let mut guard = session.lock_safe();
        if guard.conn.as_ref().map(|c| c.id) != Some(conn_id) {
            return None;
        }
        guard.conn = None;
        self.client_count.fetch_sub(1, Ordering::Relaxed);
        let will = if graceful { None } else { guard.will.take() };
        let discard = guard.session_expiry == Some(Duration::ZERO);
        if !discard {
            guard.offline_since = Some(Instant::now());
        }
        drop(guard);

        if discard && let Some(removed) = sessions.remove(client_id) {
            self.unindex_session(client_id, &removed.lock_safe());
        }
        will
    }

    /// Ask every live connection to shut down (broker stop). Sessions and
    /// their queued state are left intact.
    pub fn shutdown_all(&self) {
        // Flag first: an `attach` that runs after this sees it and refuses; one
        // that already ran is in the map and gets signalled below.
        self.closed.store(true, Ordering::Release);
        let sessions = self.sessions.read_safe();
        for session in sessions.values() {
            if let Some(conn) = session.lock_safe().conn.as_mut()
                && let Some(shutdown) = conn.shutdown.take()
            {
                let _ = shutdown.send(ShutdownReason::BrokerStopped);
            }
        }
    }

    /// Whether this exact connection still owns the session. Callers that
    /// subsequently mutate session state must also hold the broker commit
    /// gate, so attachment cannot interleave between check and mutation.
    pub(crate) fn is_current(&self, client_id: &str, conn_id: u64) -> bool {
        self.with_session(client_id, |s| {
            s.conn.as_ref().map(|c| c.id) == Some(conn_id)
        })
        .unwrap_or(false)
    }

    #[cfg(any(test, feature = "bench-internals"))]
    pub fn send_to(&self, client_id: &str, packet: &Packet) -> bool {
        self.with_session(client_id, |s| s.send_packet(packet))
            .unwrap_or(false)
    }

    /// Mark a fresh benchmark fixture ready and flush its queued messages.
    /// Real connections use the generation-fenced handshake path below.
    #[cfg(feature = "bench-internals")]
    pub fn flush_offline_queue(&self, client_id: &str) {
        self.with_session(client_id, |s| {
            if let Some(conn) = s.conn.as_mut() {
                conn.ready = true;
            }
            for msg in std::mem::take(&mut s.queued) {
                s.deliver(msg);
            }
        });
    }

    /// The wake handle belongs to one connection generation, not a client id.
    pub(crate) fn replay_wake_for(
        &self,
        client_id: &str,
        conn_id: u64,
    ) -> Option<Arc<tokio::sync::Notify>> {
        self.with_session(client_id, |s| {
            s.conn
                .as_ref()
                .filter(|conn| conn.id == conn_id)
                .map(|conn| conn.wake.clone())
        })
        .flatten()
    }

    /// Select one exchange or admit one queued item. This never waits for I/O.
    /// A QoS 1/2 offline front stays queued when the in-flight window is full.
    pub(crate) fn next_replay_for(&self, client_id: &str, conn_id: u64) -> Option<ReplayStep> {
        self.with_session(client_id, |s| {
            if s.conn
                .as_ref()
                .is_none_or(|conn| conn.id != conn_id || conn.delivery_failed)
            {
                return None;
            }
            loop {
                let quota_available = s.publish_quota_available();
                let mut blocked_publish = false;
                let next = s
                    .pending_redelivery
                    .iter()
                    .filter(|(_, entry)| entry.sent_generation != Some(conn_id))
                    .filter(|(_, entry)| {
                        if matches!(entry.kind, PendingRedelivery::Publish(_)) && !quota_available {
                            blocked_publish = true;
                            false
                        } else {
                            true
                        }
                    })
                    .min_by_key(|(_, entry)| entry.order)
                    .map(|(id, entry)| (*id, entry.order, entry.kind.clone(), entry.enqueued));
                if let Some((id, order, kind, enqueued)) = next {
                    let packet = match kind {
                        PendingRedelivery::Publish(message) => {
                            Packet::Publish(message.to_publish(Some(id), enqueued))
                        }
                        PendingRedelivery::PubRel => Packet::PubRel(SimpleAck::success(id)),
                    };
                    return Some(ReplayStep::Send(Box::new(ReplayFrame {
                        packet,
                        id: Some(id),
                        order,
                    })));
                }
                if blocked_publish {
                    return Some(ReplayStep::Wait);
                }
                let Some(message) = s.queued.front() else {
                    if let Some(conn) = s.conn.as_mut() {
                        conn.ready = true;
                    }
                    return Some(ReplayStep::Wait);
                };
                if message.qos == QoS::AtMostOnce {
                    let message = s.queued.pop_front()?;
                    return Some(ReplayStep::Send(Box::new(ReplayFrame {
                        packet: Packet::Publish(message.to_publish(None, false)),
                        id: None,
                        order: 0,
                    })));
                }
                if !s.publish_quota_available() {
                    return Some(ReplayStep::Wait);
                }
                if s.version.is_v5()
                    && message.topic.len().saturating_add(message.payload.len())
                        > crate::session::MAX_OUTGOING_QOS5_BYTES
                {
                    // No acknowledgement can make this single message fit.
                    // Preserve the offline front and terminate this attempt.
                    s.fail_delivery();
                    return None;
                }
                if (s.version.is_v5() && !s.qos5_pending_has_capacity(message))
                    || s.pending_redelivery.len() >= u16::MAX as usize
                {
                    return Some(ReplayStep::Wait);
                }
                let (Some(id), Some(order)) = (s.alloc_packet_id(), s.next_order()) else {
                    s.fail_delivery();
                    return None;
                };
                let message = s.queued.pop_front()?;
                s.pending_redelivery.insert(
                    id,
                    RedeliveryEntry {
                        quota_generation: None,
                        kind: PendingRedelivery::Publish(message),
                        attempts: 0,
                        last_sent: Instant::now(),
                        order,
                        enqueued: false,
                        sent_generation: None,
                    },
                );
            }
        })
        .flatten()
    }

    /// Commit a previously prepared frame only if the connection and exchange
    /// still match. Dropping an uncommitted reservation refunds its budget.
    pub(crate) fn commit_replay_for(
        &self,
        client_id: &str,
        conn_id: u64,
        frame: &ReplayFrame,
        reserved: ReservedOutbound,
    ) -> bool {
        self.with_session(client_id, |s| {
            if s.conn
                .as_ref()
                .is_none_or(|conn| conn.id != conn_id || conn.delivery_failed)
            {
                return false;
            }
            if let Some(id) = frame.id {
                let is_publish = matches!(frame.packet, Packet::Publish(_));
                if is_publish && !s.publish_quota_available() {
                    return false;
                }
                let is_v5 = s.version.is_v5();
                let Some(entry) = s.pending_redelivery.get_mut(&id) else {
                    return false;
                };
                if entry.order != frame.order || entry.sent_generation == Some(conn_id) {
                    return false;
                }
                reserved.send();
                entry.enqueued = true;
                entry.sent_generation = Some(conn_id);
                if is_publish && is_v5 {
                    entry.quota_generation = Some(conn_id);
                }
                entry.attempts = 0;
                entry.last_sent = Instant::now();
                if is_publish {
                    s.consume_publish_quota();
                }
            } else {
                reserved.send();
            }
            true
        })
        .unwrap_or(false)
    }

    #[cfg(test)]
    fn flush_offline_queue_for(
        &self,
        client_id: &str,
        conn_id: u64,
        _session_present: bool,
    ) -> bool {
        loop {
            match self.next_replay_for(client_id, conn_id) {
                None => return false,
                Some(ReplayStep::Wait) => return true,
                Some(ReplayStep::Send(frame)) => {
                    let sent = self
                        .with_session(client_id, |s| {
                            if !s.send_packet(&frame.packet) {
                                return false;
                            }
                            if let Some(id) = frame.id {
                                let Some(entry) = s.pending_redelivery.get_mut(&id) else {
                                    return false;
                                };
                                if entry.order != frame.order {
                                    return false;
                                }
                                entry.enqueued = true;
                                entry.sent_generation = Some(conn_id);
                            }
                            true
                        })
                        .unwrap_or(false);
                    if !sent {
                        return false;
                    }
                }
            }
        }
    }

    /// Hold an inbound QoS 2 PUBLISH until its PUBREL. Returns `false` when
    /// the session is already holding too many (count or bytes) — a protocol
    /// violation by the client (Receive Maximum exceeded) the caller should
    /// answer by dropping the connection. A retransmission of a held id is
    /// accepted and deduplicated.
    #[must_use]
    pub fn store_incoming_qos2(
        &self,
        client_id: &str,
        packet_id: u16,
        publish: PublishPacket,
    ) -> bool {
        self.with_session(client_id, |s| {
            if s.incoming_qos2.contains_key(&packet_id) {
                return true;
            }
            if s.incoming_qos2.len() >= MAX_INCOMING_QOS2
                || s.incoming_qos2_bytes + publish.payload.len() > MAX_INCOMING_QOS2_BYTES
            {
                return false;
            }
            s.incoming_qos2_bytes += publish.payload.len();
            s.incoming_qos2.insert(packet_id, publish);
            true
        })
        .unwrap_or(true)
    }

    pub fn take_incoming_qos2(&self, client_id: &str, packet_id: u16) -> Option<QueuedMessage> {
        self.with_session(client_id, |s| {
            s.incoming_qos2.remove(&packet_id).map(|p| {
                s.incoming_qos2_bytes = s.incoming_qos2_bytes.saturating_sub(p.payload.len());
                QueuedMessage::from(&p)
            })
        })
        .flatten()
    }

    /// Called on receiving a PUBREC for a QoS 2 PUBLISH we sent. Returns
    /// `true` (and transitions the pending-redelivery entry from awaiting
    /// PUBREC to awaiting PUBCOMP) if `packet_id` was one of ours — the
    /// caller should then reply with PUBREL.
    pub fn complete_outgoing_qos2(&self, client_id: &str, packet_id: u16) -> bool {
        self.with_session(client_id, |s| {
            let is_qos2_publish = matches!(
                s.pending_redelivery.get(&packet_id).map(|entry| &entry.kind),
                Some(PendingRedelivery::Publish(message)) if message.qos == QoS::ExactlyOnce
            );
            if !is_qos2_publish {
                return false;
            }
            let Some(order) = s.next_order() else {
                s.fail_delivery();
                return false;
            };
            let legacy_generation = if s.version.is_v5() {
                None
            } else {
                s.conn.as_ref().map(|conn| conn.id)
            };
            let Some(entry) = s.pending_redelivery.get_mut(&packet_id) else {
                return false;
            };
            entry.kind = PendingRedelivery::PubRel;
            entry.attempts = 0;
            entry.last_sent = Instant::now();
            entry.order = order;
            entry.sent_generation = legacy_generation;
            if s.version.is_v5()
                && let Some(conn) = &s.conn
            {
                conn.wake.notify_one();
            }
            true
        })
        .unwrap_or(false)
    }

    /// A failed PUBREC ends only a matching QoS 2 PUBLISH exchange.
    pub fn reject_outgoing_qos2(&self, client_id: &str, packet_id: u16) {
        self.finish_outgoing(client_id, packet_id, |kind| matches!(kind, PendingRedelivery::Publish(message) if message.qos == QoS::ExactlyOnce));
    }

    /// Fence delivery on the particular connection whose outbound control
    /// packet could not be queued, never on a replacement generation.
    pub(crate) fn fail_delivery_for(&self, client_id: &str, conn_id: u64) {
        self.with_session(client_id, |s| {
            if s.conn.as_ref().map(|conn| conn.id) == Some(conn_id) {
                s.fail_delivery();
            }
        });
    }

    /// Complete a matching QoS 1 PUBLISH on PUBACK.
    pub fn clear_pending_redelivery(&self, client_id: &str, packet_id: u16) {
        self.finish_outgoing(client_id, packet_id, |kind| matches!(kind, PendingRedelivery::Publish(message) if message.qos == QoS::AtLeastOnce));
    }

    /// Complete a matching QoS 2 PUBREL on PUBCOMP.
    pub(crate) fn complete_outgoing_pubrel(&self, client_id: &str, packet_id: u16) {
        self.finish_outgoing(client_id, packet_id, |kind| {
            matches!(kind, PendingRedelivery::PubRel)
        });
    }

    fn finish_outgoing(
        &self,
        client_id: &str,
        packet_id: u16,
        matches_kind: impl FnOnce(&PendingRedelivery) -> bool,
    ) {
        self.with_session(client_id, |s| {
            if !s
                .pending_redelivery
                .get(&packet_id)
                .is_some_and(|entry| matches_kind(&entry.kind))
            {
                return;
            }
            let Some(entry) = s.pending_redelivery.remove(&packet_id) else {
                return;
            };
            if entry.quota_generation.is_some()
                && entry.quota_generation == s.conn.as_ref().map(|conn| conn.id)
            {
                s.replenish_publish_quota();
            }
            if let Some(conn) = &s.conn {
                conn.wake.notify_one();
            }
        });
    }

    /// Resend MQTT 3.1.1 outgoing QoS 1/2 packets awaiting an acknowledgement
    /// for longer than `min_age`. PUBLISH carries DUP=1; PUBREL is unchanged.
    /// MQTT 5 skips this sweep and replays only on session resume. During
    /// backlog replay, only entries sent on the current generation are due;
    /// reaping entries wakes the pump so it can admit a queued front.
    /// Packets that have already been retried [`MAX_REDELIVERY_ATTEMPTS`]
    /// times are dropped instead (best-effort QoS beyond that point, to
    /// bound memory for a peer that's gone for good but whose session
    /// hasn't been reaped yet). Called periodically from a background task
    /// spawned in `MqttBroker::start`, with `min_age` matching that task's
    /// own tick interval (see [`MqttBrokerConfig::redelivery_interval_secs`](crate::config::MqttBrokerConfig::redelivery_interval_secs)).
    pub fn retry_pending(&self, min_age: Duration) {
        let now = Instant::now();
        let sessions = self.sessions.read_safe();
        for session in sessions.values() {
            let mut guard = session.lock_safe();
            if guard.version.is_v5() {
                continue;
            }
            let Some(generation) = guard
                .conn
                .as_ref()
                .filter(|conn| !conn.delivery_failed)
                .map(|conn| conn.id)
            else {
                continue;
            };
            let mut expired = Vec::new();
            let due: Vec<(u16, PendingRedelivery)> = guard
                .pending_redelivery
                .iter_mut()
                .filter(|(_, entry)| entry.sent_generation == Some(generation))
                .filter(|(_, entry)| now.duration_since(entry.last_sent) >= min_age)
                .filter_map(|(id, entry)| {
                    if entry.attempts >= MAX_REDELIVERY_ATTEMPTS {
                        expired.push(*id);
                        return None;
                    }
                    entry.attempts += 1;
                    entry.last_sent = now;
                    Some((*id, entry.kind.clone()))
                })
                .collect();
            for id in &expired {
                guard.pending_redelivery.remove(id);
            }
            if !expired.is_empty()
                && let Some(conn) = &guard.conn
            {
                conn.wake.notify_one();
            }

            for (packet_id, kind) in due {
                let packet = match kind {
                    PendingRedelivery::Publish(msg) => {
                        Packet::Publish(msg.to_publish(Some(packet_id), true))
                    }
                    PendingRedelivery::PubRel => Packet::PubRel(SimpleAck::success(packet_id)),
                };
                if guard.send_packet(&packet)
                    && let Some(entry) = guard.pending_redelivery.get_mut(&packet_id)
                {
                    entry.enqueued = true;
                    entry.sent_generation = Some(generation);
                }
            }
        }
    }

    /// Add (or replace) a subscription, refusing a *new* one once the
    /// session already holds [`MAX_SUBSCRIPTIONS_PER_SESSION`].
    pub fn add_subscription(
        &self,
        client_id: &str,
        filter: &str,
        sub: Subscription,
    ) -> SubscribeOutcome {
        self.with_session(client_id, |s| {
            if !s.subscriptions.contains_key(filter)
                && s.subscriptions.len() >= MAX_SUBSCRIPTIONS_PER_SESSION
            {
                return SubscribeOutcome::LimitReached;
            }
            let is_new = s.subscriptions.insert(filter.to_string(), sub).is_none();
            if is_new {
                if let Some(entry) = IndexEntry::from_key(client_id, filter) {
                    self.index.write_safe().insert(entry);
                }
                SubscribeOutcome::New
            } else {
                SubscribeOutcome::Replaced
            }
        })
        .unwrap_or(SubscribeOutcome::NoSession)
    }

    /// Remove a subscription. Returns whether it existed.
    pub fn remove_subscription(&self, client_id: &str, filter: &str) -> bool {
        self.with_session(client_id, |s| {
            let existed = s.subscriptions.remove(filter).is_some();
            if existed {
                self.index.write_safe().remove(client_id, filter);
            }
            existed
        })
        .unwrap_or(false)
    }

    /// Reap offline sessions whose individual expiry interval has elapsed.
    pub fn sweep_expired(&self) -> usize {
        self.sweep_expired_at(Instant::now())
    }

    fn sweep_expired_at(&self, now: Instant) -> usize {
        let mut sessions = self.sessions.write_safe();
        let expired: Vec<String> = sessions
            .iter()
            .filter(|(_, s)| {
                let s = s.lock_safe();
                !s.is_connected() && !s.resumable_at(now)
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in &expired {
            if let Some(removed) = sessions.remove(id) {
                self.unindex_session(id, &removed.lock_safe());
            }
        }
        expired.len()
    }

    /// Validate and commit a DISCONNECT expiry override against this generation.
    pub fn apply_disconnect(
        &self,
        client_id: &str,
        conn_id: u64,
        expiry: Option<u32>,
        cap: u32,
        discard_will: bool,
    ) -> bool {
        self.with_session(client_id, |s| {
            if s.conn.as_ref().map(|conn| conn.id) != Some(conn_id) {
                return false;
            }
            if let Some(value) = expiry {
                if s.session_expiry == Some(Duration::ZERO) && value != 0 {
                    return false;
                }
                let effective = if cap == 0 { value } else { value.min(cap) };
                s.session_expiry =
                    (effective != u32::MAX).then(|| Duration::from_secs(u64::from(effective)));
            }
            if discard_will {
                s.will = None;
            }
            true
        })
        .unwrap_or(false)
    }

    /// Send a retained message directly to one (just-subscribed) client,
    /// downgrading QoS to the subscription's granted maximum.
    pub fn send_retained(&self, client_id: &str, topic: String, payload: Bytes, qos: QoS) {
        self.with_session(client_id, |s| {
            let message = QueuedMessage {
                topic,
                payload,
                qos,
                retain: true,
            };
            if s.delivery_ready() {
                s.deliver(message);
            } else if s.conn.as_ref().is_some_and(|conn| !conn.delivery_failed) {
                s.enqueue_offline(message);
                if let Some(conn) = &s.conn {
                    conn.wake.notify_one();
                }
            }
        });
    }

    /// Deliver `message` (published by `publisher_id`) to every matching
    /// subscriber, live or queued for later delivery.
    ///
    /// Subscribers come from the [`SubscriptionIndex`], not a scan of every
    /// session. A client with several matching filters still gets the
    /// message once, at the highest QoS among them. Shared subscriptions
    /// (`$share/<group>/<filter>`) deliver to **one** member per group,
    /// rotating round-robin and preferring connected members.
    pub fn fan_out(&self, publisher_id: &str, message: &QueuedMessage) {
        // Copy the matches out so `index` is released before any session lock.
        let matches = self.index.read_safe().matching(&message.topic);
        if matches.is_empty() {
            return;
        }

        // Borrow from `matches` (refcounted entries) — no per-publish string clones.
        let mut targets: HashMap<&str, Vec<&str>> = HashMap::with_capacity(matches.len());
        let mut groups: HashMap<(&str, &str), Vec<&IndexEntry>> = HashMap::new();
        for entry in &matches {
            match entry.group.as_deref() {
                None => targets
                    .entry(&entry.client_id)
                    .or_default()
                    .push(&entry.key),
                Some(group) => groups
                    .entry((group, &entry.filter))
                    .or_default()
                    .push(entry),
            }
        }

        let sessions = self.sessions.read_safe();
        for members in groups.into_values() {
            let start = self.shared_cursor.fetch_add(1, Ordering::Relaxed) % members.len();
            let pick = (0..members.len())
                .map(|i| members[(start + i) % members.len()])
                .find(|m| {
                    sessions
                        .get(&m.client_id)
                        .is_some_and(|s| s.lock_safe().is_connected())
                })
                .unwrap_or(members[start]);
            targets.entry(&pick.client_id).or_default().push(&pick.key);
        }

        let mut frames = Qos0Frames::default();
        for (client_id, keys) in targets {
            let Some(session) = sessions.get(client_id) else {
                continue; // dropped since the index was read
            };
            let mut guard = session.lock_safe();
            let best = keys
                .iter()
                .filter_map(|key| guard.subscriptions.get(*key))
                .filter(|sub| !(client_id == publisher_id && sub.no_local))
                .max_by_key(|sub| sub.qos)
                .cloned();
            let Some(sub) = best else { continue };

            let qos = message.qos.min(sub.qos);
            let retain = message.retain && sub.retain_as_published;
            if guard.delivery_ready() {
                guard.deliver_adjusted(message, qos, retain, &mut frames);
            } else if guard
                .conn
                .as_ref()
                .is_some_and(|conn| !conn.delivery_failed)
                || (!guard.is_connected() && guard.resumable_at(Instant::now()))
            {
                guard.enqueue_offline(QueuedMessage {
                    topic: message.topic.clone(),
                    payload: message.payload.clone(),
                    qos,
                    retain,
                });
                if let Some(conn) = &guard.conn {
                    conn.wake.notify_one();
                }
            }
        }
    }
}

impl Default for SessionRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::RedeliveryEntry;

    /// The test-side ends of a connection's channels. Keeping the writer
    /// receiver alive matters: dropping it closes the channel, which makes
    /// `send_to` report the connection as gone.
    struct Peer {
        shutdown_rx: oneshot::Receiver<ShutdownReason>,
        writer_rx: mpsc::Receiver<Bytes>,
    }

    impl Peer {
        /// Frames delivered to this connection so far.
        fn received(&mut self) -> usize {
            std::iter::from_fn(|| self.writer_rx.try_recv().ok()).count()
        }
    }

    fn request(client_id: &str, clean_start: bool, max_clients: u32) -> (AttachRequest, Peer) {
        let (sender, writer_rx) = mpsc::channel(8);
        let (shutdown, shutdown_rx) = oneshot::channel();
        (
            AttachRequest {
                client_id: client_id.into(),
                version: MqttVersion::V5,
                clean_start,
                receive_maximum: u16::MAX,
                session_expiry: if clean_start {
                    Some(Duration::ZERO)
                } else {
                    None
                },
                will: None,
                max_queued: 10,
                max_clients,
                sender,
                budget: OutboundBudget::new(1 << 20),
                shutdown,
            },
            Peer {
                shutdown_rx,
                writer_rx,
            },
        )
    }

    #[test]
    fn evicted_connection_cannot_detach_its_replacement() {
        let registry = SessionRegistry::new();
        let (req, mut first_peer) = request("c", true, 0);
        let first = registry.attach(req).unwrap();
        let (req, _second_peer) = request("c", true, 0);
        let second = registry.attach(req).unwrap();

        // The first connection was told to go away...
        assert_eq!(
            first_peer.shutdown_rx.try_recv(),
            Ok(ShutdownReason::TakenOver),
            "takeover must signal the old connection"
        );
        // ...and its late teardown must not touch the new connection.
        assert!(registry.detach("c", first.conn_id, false).is_none());
        assert_eq!(registry.client_count(), 1, "replacement still counted");
        assert!(registry.send_to("c", &Packet::PingResp), "still attached");

        registry.detach("c", second.conn_id, true);
        assert_eq!(registry.client_count(), 0);
    }

    #[test]
    fn late_outbound_and_flush_never_target_replacement_connection() {
        let registry = SessionRegistry::new();
        let (req, mut old_peer) = request("c", false, 0);
        let old_outbound = crate::session::ConnectionOutbound::new(
            "c".into(),
            req.sender.clone(),
            req.budget.clone(),
            req.version,
        );
        let old = registry.attach(req).unwrap();
        let (req, mut new_peer) = request("c", false, 0);
        let new = registry.attach(req).unwrap();

        assert!(old_outbound.send_packet(&Packet::PingResp));
        assert_eq!(old_peer.received(), 1);
        assert_eq!(new_peer.received(), 0);
        assert!(!registry.flush_offline_queue_for("c", old.conn_id, old.session_present));
        assert!(registry.flush_offline_queue_for("c", new.conn_id, new.session_present));
        assert_eq!(new_peer.received(), 0);
    }

    #[test]
    fn exhausted_connection_ids_refuse_takeover_without_evicting() {
        let registry = SessionRegistry::new();
        registry.next_conn_id.store(u64::MAX - 1, Ordering::Relaxed);
        let (req, mut peer) = request("c", true, 0);
        let first = registry.attach(req).unwrap();
        assert_eq!(first.conn_id, u64::MAX - 1);
        let (req, _replacement_peer) = request("c", true, 0);
        assert_eq!(registry.attach(req).unwrap_err(), AttachError::Stopped);
        assert_eq!(
            peer.shutdown_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        );
        assert!(registry.send_to("c", &Packet::PingResp));
        assert_eq!(registry.client_count(), 1);
    }

    #[test]
    fn quota_ignores_takeovers_but_blocks_new_clients() {
        let registry = SessionRegistry::new();
        let (req, _a) = request("a", true, 1);
        registry.attach(req).unwrap();
        let (req, _b) = request("b", true, 1);
        assert_eq!(
            registry.attach(req).unwrap_err(),
            AttachError::QuotaExceeded
        );
        let (req, _a2) = request("a", true, 1);
        assert!(registry.attach(req).is_ok(), "takeover is not a new client");
        assert_eq!(registry.client_count(), 1);
    }

    #[test]
    fn persistent_session_is_resumed_and_survives_detach() {
        let registry = SessionRegistry::new();
        let (req, _a) = request("p", false, 0);
        let first = registry.attach(req).unwrap();
        assert!(!first.session_present);
        registry.detach("p", first.conn_id, true);
        let (req, _b) = request("p", false, 0);
        assert!(registry.attach(req).unwrap().session_present);
    }

    #[test]
    fn full_outbound_queue_drops_instead_of_growing() {
        let registry = SessionRegistry::new();
        let (req, _peer) = request("slow", true, 0); // capacity 8, never drained
        registry.attach(req).unwrap();
        let sent = (0..20)
            .filter(|_| registry.send_to("slow", &Packet::PingResp))
            .count();
        assert_eq!(sent, 8, "only the channel capacity is buffered");
    }

    #[test]
    fn shutdown_all_signals_every_live_connection() {
        let registry = SessionRegistry::new();
        let (req, mut a) = request("a", true, 0);
        registry.attach(req).unwrap();
        let (req, mut b) = request("b", true, 0);
        registry.attach(req).unwrap();
        registry.shutdown_all();
        assert_eq!(a.shutdown_rx.try_recv(), Ok(ShutdownReason::BrokerStopped));
        assert_eq!(b.shutdown_rx.try_recv(), Ok(ShutdownReason::BrokerStopped));
    }

    #[test]
    fn expired_sessions_are_removed_with_their_index_entries() {
        let registry = SessionRegistry::new();
        let (mut req, _a) = request("ghost", false, 0);
        req.session_expiry = Some(Duration::from_secs(60));
        let attached = registry.attach(req).unwrap();
        registry.add_subscription(
            "ghost",
            "t/#",
            Subscription {
                qos: QoS::AtLeastOnce,
                no_local: false,
                retain_as_published: false,
            },
        );
        registry.detach("ghost", attached.conn_id, true);

        let now = Instant::now();
        assert_eq!(registry.sweep_expired_at(now), 0, "not old enough yet");
        assert_eq!(registry.sweep_expired_at(now + Duration::from_secs(61)), 1);
        assert!(registry.index.read_safe().matching("t/x").is_empty());
        assert_eq!(registry.sweep_expired_at(now + Duration::from_secs(120)), 0);
    }

    #[test]
    fn connected_sessions_never_expire() {
        let registry = SessionRegistry::new();
        let (req, _a) = request("alive", false, 0);
        registry.attach(req).unwrap();
        let far = Instant::now() + Duration::from_secs(10_000);
        assert_eq!(registry.sweep_expired_at(far), 0);
    }

    #[test]
    fn dropped_clean_session_leaves_nothing_in_the_index() {
        let registry = SessionRegistry::new();
        let (req, _a) = request("clean", true, 0);
        let attached = registry.attach(req).unwrap();
        registry.add_subscription(
            "clean",
            "$share/g/a/+",
            Subscription {
                qos: QoS::AtMostOnce,
                no_local: false,
                retain_as_published: false,
            },
        );
        assert_eq!(registry.index.read_safe().matching("a/b").len(), 1);
        registry.detach("clean", attached.conn_id, true);
        assert!(registry.index.read_safe().matching("a/b").is_empty());
    }

    #[test]
    fn packet_ids_skip_in_flight_entries() {
        let mut s = Session::new("c".into(), MqttVersion::V5, true, 0);
        let first = s.alloc_packet_id().unwrap();
        s.pending_redelivery.insert(
            first.wrapping_add(1),
            RedeliveryEntry {
                quota_generation: None,
                kind: PendingRedelivery::PubRel,
                attempts: 0,
                last_sent: Instant::now(),
                order: 0,
                enqueued: true,
                sent_generation: Some(1),
            },
        );
        let next = s.alloc_packet_id().unwrap();
        assert_ne!(next, first.wrapping_add(1));
        assert_ne!(next, 0);
    }

    fn sub(qos: QoS, no_local: bool) -> Subscription {
        Subscription {
            qos,
            no_local,
            retain_as_published: false,
        }
    }

    fn connect(registry: &SessionRegistry, id: &str) -> Peer {
        let (req, peer) = request(id, true, 0);
        let attached = registry.attach(req).unwrap();
        assert!(registry.flush_offline_queue_for(id, attached.conn_id, attached.session_present));
        peer
    }

    fn message(topic: &str, qos: QoS) -> QueuedMessage {
        QueuedMessage {
            topic: topic.into(),
            payload: Bytes::from_static(b"x"),
            qos,
            retain: false,
        }
    }

    #[test]
    fn mqtt5_sweeps_neither_resend_nor_expire_unacknowledged_entries() {
        let registry = SessionRegistry::new();
        let mut peer = connect(&registry, "c");
        registry.add_subscription("c", "t", sub(QoS::AtLeastOnce, false));
        registry.fan_out("p", &message("t", QoS::AtLeastOnce));
        assert_eq!(peer.received(), 1);
        for _ in 0..10 {
            registry.retry_pending(Duration::ZERO);
        }
        assert_eq!(peer.received(), 0);
        let id = registry
            .with_session("c", |s| *s.pending_redelivery.keys().next().unwrap())
            .unwrap();
        registry.clear_pending_redelivery("c", id);
        assert_eq!(
            registry.with_session("c", |s| s.pending_redelivery.len()),
            Some(0)
        );
    }

    #[test]
    fn mqtt5_unsent_publish_replays_without_dup_after_outbound_queue_failure() {
        let registry = SessionRegistry::new();
        let (mut req, mut old_peer) = request("c", false, 0);
        let (tx, rx) = mpsc::channel(1);
        req.sender = tx;
        old_peer.writer_rx = rx;
        let old = registry.attach(req).unwrap();
        assert!(registry.flush_offline_queue_for("c", old.conn_id, old.session_present));
        registry.add_subscription("c", "t", sub(QoS::AtLeastOnce, false));
        assert!(registry.send_to("c", &Packet::PingResp));
        registry.fan_out("p", &message("t", QoS::AtLeastOnce));
        assert_eq!(
            old_peer.shutdown_rx.try_recv(),
            Ok(ShutdownReason::DeliveryFailure)
        );
        assert_eq!(
            registry.with_session("c", |s| s.pending_redelivery.len()),
            Some(1)
        );
        registry.detach("c", old.conn_id, false);
        let (req, mut peer) = request("c", false, 0);
        let resumed = registry.attach(req).unwrap();
        assert!(resumed.session_present);
        assert!(registry.flush_offline_queue_for("c", resumed.conn_id, true));
        let mut frame = bytes::BytesMut::from(&peer.writer_rx.try_recv().unwrap()[..]);
        let Some(Packet::Publish(publish)) = Packet::decode(&mut frame, MqttVersion::V5).unwrap()
        else {
            panic!("expected PUBLISH")
        };
        assert!(!publish.dup, "never-enqueued PUBLISH is an initial send");
    }

    #[test]
    fn mqtt5_resume_replays_pubrel_in_pubrec_order() {
        let registry = SessionRegistry::new();
        let (req, mut old_peer) = request("c", false, 0);
        let old = registry.attach(req).unwrap();
        assert!(registry.flush_offline_queue_for("c", old.conn_id, false));
        registry.add_subscription("c", "t", sub(QoS::ExactlyOnce, false));
        registry.fan_out("p", &message("t", QoS::ExactlyOnce));
        registry.fan_out("p", &message("t", QoS::ExactlyOnce));
        let mut ids = Vec::new();
        for _ in 0..2 {
            let mut frame = bytes::BytesMut::from(&old_peer.writer_rx.try_recv().unwrap()[..]);
            let Some(Packet::Publish(p)) = Packet::decode(&mut frame, MqttVersion::V5).unwrap()
            else {
                panic!("expected PUBLISH")
            };
            ids.push(p.packet_id.unwrap());
        }
        assert!(registry.complete_outgoing_qos2("c", ids[1]));
        assert!(registry.complete_outgoing_qos2("c", ids[0]));
        registry.detach("c", old.conn_id, false);
        let (req, mut peer) = request("c", false, 0);
        let new = registry.attach(req).unwrap();
        assert!(registry.flush_offline_queue_for("c", new.conn_id, new.session_present));
        for expected in [ids[1], ids[0]] {
            let mut frame = bytes::BytesMut::from(&peer.writer_rx.try_recv().unwrap()[..]);
            assert!(
                matches!(Packet::decode(&mut frame, MqttVersion::V5).unwrap(), Some(Packet::PubRel(a)) if a.packet_id == expected)
            );
        }
    }

    #[test]
    fn delivery_failure_is_fenced_to_the_connection_generation() {
        let registry = SessionRegistry::new();
        let (req, _old_peer) = request("c", false, 0);
        let old = registry.attach(req).unwrap();
        let (req, mut peer) = request("c", false, 0);
        let new = registry.attach(req).unwrap();
        assert!(registry.flush_offline_queue_for("c", new.conn_id, true));
        registry.fail_delivery_for("c", old.conn_id);
        assert!(peer.shutdown_rx.try_recv().is_err());
        assert_eq!(
            registry.with_session("c", |s| s.delivery_ready()),
            Some(true)
        );
        registry.fail_delivery_for("c", new.conn_id);
        assert_eq!(
            peer.shutdown_rx.try_recv(),
            Ok(ShutdownReason::DeliveryFailure)
        );
        assert_eq!(
            registry.with_session("c", |s| s.delivery_ready()),
            Some(false)
        );
    }

    #[tokio::test]
    async fn bounded_replay_waits_for_capacity_and_keeps_all_exchanges() {
        let registry = SessionRegistry::new();
        let (req, mut old_peer) = request("c", false, 0);
        let old = registry.attach(req).unwrap();
        assert!(registry.flush_offline_queue_for("c", old.conn_id, false));
        registry.add_subscription("c", "t", sub(QoS::AtLeastOnce, false));
        registry.fan_out("p", &message("t", QoS::AtLeastOnce));
        registry.fan_out("p", &message("t", QoS::AtLeastOnce));
        assert_eq!(old_peer.received(), 2);
        registry.detach("c", old.conn_id, false);
        let (mut req, mut peer) = request("c", false, 0);
        let (tx, rx) = mpsc::channel(1);
        req.sender = tx;
        peer.writer_rx = rx;
        let outbound = crate::session::ConnectionOutbound::new(
            "c".into(),
            req.sender.clone(),
            req.budget.clone(),
            req.version,
        );
        let budget = req.budget.clone();
        let resumed = registry.attach(req).unwrap();
        let Some(ReplayStep::Send(first)) = registry.next_replay_for("c", resumed.conn_id) else {
            panic!("expected replay")
        };
        let reservation = outbound.reserve_packet(&first.packet).await.unwrap();
        assert!(registry.commit_replay_for("c", resumed.conn_id, &first, reservation));
        let Some(ReplayStep::Send(second)) = registry.next_replay_for("c", resumed.conn_id) else {
            panic!("expected replay")
        };
        assert!(
            tokio::time::timeout(
                Duration::from_millis(20),
                outbound.reserve_packet(&second.packet)
            )
            .await
            .is_err()
        );
        assert_eq!(
            registry.with_session("c", |s| s.pending_redelivery.len()),
            Some(2)
        );
        let first_bytes = peer.writer_rx.try_recv().unwrap();
        budget.release(first_bytes.len());
        let reservation = outbound.reserve_packet(&second.packet).await.unwrap();
        assert!(registry.commit_replay_for("c", resumed.conn_id, &second, reservation));
        let second_bytes = peer.writer_rx.try_recv().unwrap();
        budget.release(second_bytes.len());
        for bytes in [first_bytes, second_bytes] {
            let mut frame = bytes::BytesMut::from(&bytes[..]);
            assert!(
                matches!(Packet::decode(&mut frame, MqttVersion::V5).unwrap(), Some(Packet::Publish(p)) if p.dup)
            );
        }
        assert!(matches!(
            registry.next_replay_for("c", resumed.conn_id),
            Some(ReplayStep::Wait)
        ));
    }

    #[tokio::test]
    async fn full_mqtt5_inflight_retains_offline_qos1_and_qos2_until_acks_free_capacity() {
        let registry = SessionRegistry::new();
        let (req, mut peer) = request("c", false, 0);
        let outbound = crate::session::ConnectionOutbound::new(
            "c".into(),
            req.sender.clone(),
            req.budget.clone(),
            req.version,
        );
        let budget = req.budget.clone();
        let attached = registry.attach(req).unwrap();
        registry.with_session("c", |s| {
            for i in 1..=crate::session::MAX_OUTGOING_QOS5 {
                s.pending_redelivery.insert(
                    i as u16,
                    RedeliveryEntry {
                        // Only the exchanges whose PUBLISH this connection sent
                        // hold one of its send-quota slots, so only their PUBCOMP
                        // frees capacity for the queued front.
                        quota_generation: (i <= 2).then_some(attached.conn_id),
                        kind: PendingRedelivery::PubRel,
                        attempts: 0,
                        last_sent: Instant::now(),
                        order: i as u64,
                        enqueued: true,
                        sent_generation: Some(attached.conn_id),
                    },
                );
            }
            s.enqueue_offline(message("queued/qos1", QoS::AtLeastOnce));
            s.enqueue_offline(message("queued/qos2", QoS::ExactlyOnce));
        });
        assert!(matches!(
            registry.next_replay_for("c", attached.conn_id),
            Some(ReplayStep::Wait)
        ));
        assert_eq!(registry.with_session("c", |s| s.queued.len()), Some(2));
        assert_eq!(
            registry.with_session("c", |s| s.pending_redelivery.len()),
            Some(crate::session::MAX_OUTGOING_QOS5)
        );
        let wake = registry.replay_wake_for("c", attached.conn_id).unwrap();
        for (old_id, topic, qos, remaining) in [
            (1, "queued/qos1", QoS::AtLeastOnce, 1),
            (2, "queued/qos2", QoS::ExactlyOnce, 0),
        ] {
            let notified = wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            registry.complete_outgoing_pubrel("c", old_id);
            tokio::time::timeout(Duration::from_secs(1), notified)
                .await
                .unwrap();
            let Some(ReplayStep::Send(frame)) = registry.next_replay_for("c", attached.conn_id)
            else {
                panic!("queued message did not progress")
            };
            assert!(
                matches!(&frame.packet, Packet::Publish(p) if p.topic == topic && p.qos == qos && !p.dup)
            );
            let reservation = outbound.reserve_packet(&frame.packet).await.unwrap();
            assert!(registry.commit_replay_for("c", attached.conn_id, &frame, reservation));
            let bytes = peer.writer_rx.try_recv().unwrap();
            budget.release(bytes.len());
            assert_eq!(
                registry.with_session("c", |s| s.queued.len()),
                Some(remaining)
            );
            assert_eq!(
                registry.with_session("c", |s| s.pending_redelivery.len()),
                Some(crate::session::MAX_OUTGOING_QOS5)
            );
        }
        assert!(matches!(
            registry.next_replay_for("c", attached.conn_id),
            Some(ReplayStep::Wait)
        ));
        assert_eq!(
            registry.with_session("c", |s| s.delivery_ready()),
            Some(true)
        );
    }

    #[test]
    fn oversized_offline_front_is_retained_and_connection_fails_closed() {
        let registry = SessionRegistry::new();
        let (req, mut peer) = request("c", false, 0);
        let attached = registry.attach(req).unwrap();
        registry.with_session("c", |s| {
            let mut item = message("t", QoS::AtLeastOnce);
            item.payload = Bytes::from(vec![0; crate::session::MAX_OUTGOING_QOS5_BYTES]);
            s.enqueue_offline(item);
        });
        assert!(registry.next_replay_for("c", attached.conn_id).is_none());
        assert_eq!(registry.with_session("c", |s| s.queued.len()), Some(1));
        assert_eq!(
            peer.shutdown_rx.try_recv(),
            Ok(ShutdownReason::DeliveryFailure)
        );
    }

    #[tokio::test]
    async fn mqtt311_full_replay_window_retries_sent_entries_and_wakes_on_expiry() {
        let registry = SessionRegistry::new();
        let (mut req, mut peer) = request("full-v311", false, 0);
        req.version = MqttVersion::V311;
        let outbound = crate::session::ConnectionOutbound::new(
            "full-v311".into(),
            req.sender.clone(),
            req.budget.clone(),
            req.version,
        );
        let attached = registry.attach(req).unwrap();
        let wake = registry
            .replay_wake_for("full-v311", attached.conn_id)
            .unwrap();
        let old = Instant::now() - Duration::from_secs(2);
        registry.with_session("full-v311", |s| {
            for id in 1..=u16::MAX {
                s.pending_redelivery.insert(
                    id,
                    RedeliveryEntry {
                        quota_generation: None,
                        kind: PendingRedelivery::Publish(message("t", QoS::AtLeastOnce)),
                        attempts: if id == 2 { MAX_REDELIVERY_ATTEMPTS } else { 0 },
                        last_sent: if id <= 2 { old } else { Instant::now() },
                        order: u64::from(id),
                        enqueued: true,
                        sent_generation: if id == 2 {
                            None
                        } else {
                            Some(attached.conn_id)
                        },
                    },
                );
            }
            s.enqueue_offline(message("queued", QoS::AtLeastOnce));
        });
        assert_eq!(
            registry.with_session("full-v311", |s| s.delivery_ready()),
            Some(false)
        );
        registry.retry_pending(Duration::from_secs(1));
        let bytes = peer
            .writer_rx
            .try_recv()
            .expect("already replayed entry must retry while replay is blocked");
        let mut frame = bytes::BytesMut::from(&bytes[..]);
        assert!(
            matches!(Packet::decode(&mut frame, MqttVersion::V311).unwrap(), Some(Packet::Publish(p)) if p.packet_id == Some(1) && p.dup)
        );
        assert!(
            peer.writer_rx.try_recv().is_err(),
            "not-yet-replayed entry must not be retried"
        );
        assert_eq!(
            registry.with_session("full-v311", |s| s
                .pending_redelivery
                .get(&2)
                .map(|e| e.attempts)),
            Some(Some(MAX_REDELIVERY_ATTEMPTS)),
            "unsent current-generation entry must not be reaped"
        );
        let Some(ReplayStep::Send(frame)) = registry.next_replay_for("full-v311", attached.conn_id)
        else {
            panic!("expected unreplayed entry")
        };
        assert!(matches!(&frame.packet, Packet::Publish(p) if p.packet_id == Some(2)));
        let reserved = outbound.reserve_packet(&frame.packet).await.unwrap();
        assert!(registry.commit_replay_for("full-v311", attached.conn_id, &frame, reserved));
        assert!(peer.writer_rx.try_recv().is_ok());
        assert!(matches!(
            registry.next_replay_for("full-v311", attached.conn_id),
            Some(ReplayStep::Wait)
        ));
        assert_eq!(
            registry.with_session("full-v311", |s| s.queued.len()),
            Some(1)
        );
        registry.with_session("full-v311", |s| {
            let entry = s.pending_redelivery.get_mut(&1).unwrap();
            entry.attempts = MAX_REDELIVERY_ATTEMPTS;
            entry.last_sent = old;
        });
        let notification = wake.notified();
        tokio::pin!(notification);
        notification.as_mut().enable();
        registry.retry_pending(Duration::from_secs(1));
        assert!(
            peer.writer_rx.try_recv().is_err(),
            "expired entry must not enqueue a stale retry before its packet ID is reused"
        );
        tokio::time::timeout(Duration::from_secs(1), &mut notification)
            .await
            .expect("expiry freeing an ID must wake replay");
        let Some(ReplayStep::Send(frame)) = registry.next_replay_for("full-v311", attached.conn_id)
        else {
            panic!("queued front should progress after timer frees an ID")
        };
        assert!(matches!(&frame.packet, Packet::Publish(p) if p.topic == "queued" && !p.dup));
        assert_eq!(
            registry.with_session("full-v311", |s| s.queued.len()),
            Some(0)
        );
    }

    #[test]
    fn mqtt311_final_retry_stays_tracked_until_the_next_due_sweep() {
        let registry = SessionRegistry::new();
        let (mut req, mut peer) = request("v311-last-retry", false, 0);
        req.version = MqttVersion::V311;
        let attached = registry.attach(req).unwrap();
        registry.with_session("v311-last-retry", |s| {
            s.pending_redelivery.insert(
                7,
                RedeliveryEntry {
                    quota_generation: None,
                    kind: PendingRedelivery::Publish(message("t", QoS::AtLeastOnce)),
                    attempts: MAX_REDELIVERY_ATTEMPTS - 1,
                    last_sent: Instant::now() - Duration::from_secs(2),
                    order: 1,
                    enqueued: true,
                    sent_generation: Some(attached.conn_id),
                },
            );
        });
        registry.retry_pending(Duration::from_secs(1));
        assert!(peer.writer_rx.try_recv().is_ok(), "last retry is sent");
        assert_eq!(
            registry.with_session("v311-last-retry", |s| s
                .pending_redelivery
                .get(&7)
                .map(|e| e.attempts)),
            Some(Some(MAX_REDELIVERY_ATTEMPTS)),
            "final sent retry must remain tracked"
        );
        registry.retry_pending(Duration::from_secs(1));
        assert_eq!(
            registry.with_session("v311-last-retry", |s| s.pending_redelivery.contains_key(&7)),
            Some(true),
            "the peer gets a full retry interval to acknowledge"
        );
        registry.retry_pending(Duration::ZERO);
        assert!(
            peer.writer_rx.try_recv().is_err(),
            "expiry must not enqueue another retry"
        );
        assert_eq!(
            registry.with_session("v311-last-retry", |s| s.pending_redelivery.contains_key(&7)),
            Some(false)
        );
    }

    #[test]
    fn mqtt311_timer_skips_exchange_sent_on_previous_generation() {
        let registry = SessionRegistry::new();
        let (mut req, mut peer) = request("stale-v311", false, 0);
        req.version = MqttVersion::V311;
        let attached = registry.attach(req).unwrap();
        registry.with_session("stale-v311", |s| {
            s.pending_redelivery.insert(
                7,
                RedeliveryEntry {
                    quota_generation: None,
                    kind: PendingRedelivery::Publish(message("t", QoS::AtLeastOnce)),
                    attempts: MAX_REDELIVERY_ATTEMPTS,
                    last_sent: Instant::now() - Duration::from_secs(2),
                    order: 1,
                    enqueued: true,
                    sent_generation: Some(attached.conn_id + 1),
                },
            );
        });
        registry.retry_pending(Duration::from_secs(1));
        assert!(peer.writer_rx.try_recv().is_err());
        assert_eq!(
            registry.with_session("stale-v311", |s| s.pending_redelivery.contains_key(&7)),
            Some(true)
        );
        assert!(matches!(
            registry.next_replay_for("stale-v311", attached.conn_id),
            Some(ReplayStep::Send(_))
        ));
    }

    #[tokio::test]
    async fn prepared_replay_cannot_commit_after_session_takeover() {
        let registry = SessionRegistry::new();
        let (req, mut old_peer) = request("c", false, 0);
        let outbound = crate::session::ConnectionOutbound::new(
            "c".into(),
            req.sender.clone(),
            req.budget.clone(),
            req.version,
        );
        let old = registry.attach(req).unwrap();
        assert!(registry.flush_offline_queue_for("c", old.conn_id, false));
        registry.add_subscription("c", "t", sub(QoS::AtLeastOnce, false));
        registry.fan_out("p", &message("t", QoS::AtLeastOnce));
        assert_eq!(old_peer.received(), 1);
        registry.with_session("c", |s| {
            s.pending_redelivery
                .values_mut()
                .next()
                .unwrap()
                .sent_generation = None
        });
        let Some(ReplayStep::Send(frame)) = registry.next_replay_for("c", old.conn_id) else {
            panic!("expected replay")
        };
        let reservation = outbound.reserve_packet(&frame.packet).await.unwrap();
        let (req, mut new_peer) = request("c", false, 0);
        let new = registry.attach(req).unwrap();
        assert!(!registry.commit_replay_for("c", old.conn_id, &frame, reservation));
        assert_eq!(old_peer.received(), 0);
        assert_eq!(new_peer.received(), 0);
        assert!(matches!(
            registry.next_replay_for("c", new.conn_id),
            Some(ReplayStep::Send(_))
        ));
    }

    #[test]
    fn retained_delivery_during_replay_is_queued_then_drained() {
        let registry = SessionRegistry::new();
        let (req, mut peer) = request("c", false, 0);
        let attached = registry.attach(req).unwrap();
        registry.send_retained(
            "c",
            "retained".into(),
            Bytes::from_static(b"x"),
            QoS::AtLeastOnce,
        );
        assert_eq!(registry.with_session("c", |s| s.queued.len()), Some(1));
        assert_eq!(peer.received(), 0);
        assert!(registry.flush_offline_queue_for("c", attached.conn_id, false));
        assert_eq!(peer.received(), 1);
    }

    #[test]
    fn delivery_waits_until_connack_handshake_is_ready() {
        let registry = SessionRegistry::new();
        let (req, mut peer) = request("c", false, 0);
        let attached = registry.attach(req).unwrap();
        registry.add_subscription("c", "t", sub(QoS::AtLeastOnce, false));
        registry.fan_out("p", &message("t", QoS::AtLeastOnce));
        assert_eq!(peer.received(), 0);
        assert_eq!(registry.with_session("c", |s| s.queued.len()), Some(1));
        assert!(registry.flush_offline_queue_for("c", attached.conn_id, false));
        assert_eq!(peer.received(), 1);
    }

    #[test]
    fn oversized_legacy_session_cannot_resume_as_mqtt5_or_evict_existing_connection() {
        let registry = SessionRegistry::new();
        let (mut req, mut peer) = request("c", false, 0);
        req.version = MqttVersion::V311;
        let old = registry.attach(req).unwrap();
        registry.with_session("c", |s| {
            for i in 1..=crate::session::MAX_OUTGOING_QOS5 + 1 {
                s.pending_redelivery.insert(
                    i as u16,
                    RedeliveryEntry {
                        quota_generation: None,
                        kind: PendingRedelivery::PubRel,
                        attempts: 0,
                        last_sent: Instant::now(),
                        order: i as u64,
                        enqueued: true,
                        sent_generation: Some(1),
                    },
                );
            }
        });
        let (req, _peer) = request("c", false, 0);
        assert_eq!(registry.attach(req), Err(AttachError::QuotaExceeded));
        assert!(registry.is_current("c", old.conn_id));
        assert!(peer.shutdown_rx.try_recv().is_err());
    }

    #[test]
    fn fan_out_delivers_once_per_client_across_overlapping_filters() {
        let registry = SessionRegistry::new();
        let mut peer = connect(&registry, "c");
        registry.add_subscription("c", "a/+", sub(QoS::AtMostOnce, false));
        registry.add_subscription("c", "a/#", sub(QoS::AtLeastOnce, false));
        registry.fan_out("other", &message("a/b", QoS::ExactlyOnce));
        assert_eq!(peer.received(), 1, "one copy despite two matching filters");
        // Highest matching QoS (1) wins, so a pending QoS 1 redelivery exists.
        let pending = registry.with_session("c", |s| s.pending_redelivery.len());
        assert_eq!(pending, Some(1));
    }

    #[test]
    fn fan_out_honours_no_local() {
        let registry = SessionRegistry::new();
        let mut me = connect(&registry, "me");
        let mut you = connect(&registry, "you");
        registry.add_subscription("me", "t", sub(QoS::AtMostOnce, true));
        registry.add_subscription("you", "t", sub(QoS::AtMostOnce, true));
        registry.fan_out("me", &message("t", QoS::AtMostOnce));
        assert_eq!(me.received(), 0, "no_local suppresses the publisher's echo");
        assert_eq!(you.received(), 1);
    }

    #[test]
    fn fan_out_shared_group_picks_one_member_round_robin() {
        let registry = SessionRegistry::new();
        let mut a = connect(&registry, "a");
        let mut b = connect(&registry, "b");
        for id in ["a", "b"] {
            registry.add_subscription(id, "$share/g/jobs", sub(QoS::AtMostOnce, false));
        }
        for _ in 0..4 {
            registry.fan_out("p", &message("jobs", QoS::AtMostOnce));
        }
        let (ra, rb) = (a.received(), b.received());
        assert_eq!(ra + rb, 4, "each message goes to exactly one member");
        assert_eq!((ra, rb), (2, 2), "members take turns");
    }

    #[test]
    fn fan_out_queues_for_offline_persistent_sessions_only() {
        let registry = SessionRegistry::new();
        let (req, _peer) = request("p", false, 0);
        let conn = registry.attach(req).unwrap();
        registry.add_subscription("p", "t", sub(QoS::AtLeastOnce, false));
        registry.detach("p", conn.conn_id, true);
        registry.fan_out("x", &message("t", QoS::AtLeastOnce));
        assert_eq!(registry.with_session("p", |s| s.queued.len()), Some(1));
    }

    #[test]
    fn fan_out_ignores_unmatched_topics() {
        let registry = SessionRegistry::new();
        let mut peer = connect(&registry, "c");
        registry.add_subscription("c", "a/b", sub(QoS::AtMostOnce, false));
        registry.fan_out("x", &message("a/c", QoS::AtMostOnce));
        assert_eq!(peer.received(), 0);
    }

    #[test]
    fn subscription_count_is_capped_per_session() {
        let registry = SessionRegistry::new();
        let _peer = connect(&registry, "greedy");
        for n in 0..MAX_SUBSCRIPTIONS_PER_SESSION {
            let outcome =
                registry.add_subscription("greedy", &format!("t/{n}"), sub(QoS::AtMostOnce, false));
            assert_eq!(outcome, SubscribeOutcome::New);
        }
        assert_eq!(
            registry.add_subscription("greedy", "one/too/many", sub(QoS::AtMostOnce, false)),
            SubscribeOutcome::LimitReached
        );
        // Re-subscribing to an existing filter is still fine.
        assert_eq!(
            registry.add_subscription("greedy", "t/0", sub(QoS::AtLeastOnce, false)),
            SubscribeOutcome::Replaced
        );
        assert!(
            registry
                .index
                .read_safe()
                .matching("one/too/many")
                .is_empty()
        );
    }

    fn qos2_publish(id: u16, payload_len: usize) -> PublishPacket {
        PublishPacket {
            dup: false,
            qos: QoS::ExactlyOnce,
            retain: false,
            topic: "t".into(),
            packet_id: Some(id),
            payload: Bytes::from(vec![0; payload_len]),
            properties: mqtt_client::protocol::properties::Properties::new(),
        }
    }

    #[test]
    fn inbound_qos2_is_bounded_by_count_and_bytes() {
        let registry = SessionRegistry::new();
        let _peer = connect(&registry, "c");
        for id in 1..=MAX_INCOMING_QOS2 as u16 {
            assert!(registry.store_incoming_qos2("c", id, qos2_publish(id, 1)));
        }
        let over = MAX_INCOMING_QOS2 as u16 + 1;
        assert!(!registry.store_incoming_qos2("c", over, qos2_publish(over, 1)));
        // A retransmission of a held id is deduplicated, not refused.
        assert!(registry.store_incoming_qos2("c", 1, qos2_publish(1, 1)));
        // Releasing one frees a slot.
        assert!(registry.take_incoming_qos2("c", 1).is_some());
        assert!(registry.store_incoming_qos2("c", over, qos2_publish(over, 1)));

        let registry = SessionRegistry::new();
        let _peer = connect(&registry, "big");
        assert!(registry.store_incoming_qos2("big", 1, qos2_publish(1, MAX_INCOMING_QOS2_BYTES)));
        assert!(
            !registry.store_incoming_qos2("big", 2, qos2_publish(2, 1)),
            "byte budget spent"
        );
        registry.take_incoming_qos2("big", 1);
        assert!(
            registry.store_incoming_qos2("big", 2, qos2_publish(2, 1)),
            "bytes released"
        );
    }

    #[test]
    fn attach_is_refused_after_shutdown_until_reopened() {
        let registry = SessionRegistry::new();
        registry.shutdown_all();
        let (req, _peer) = request("late", true, 0);
        assert_eq!(registry.attach(req).unwrap_err(), AttachError::Stopped);
        assert_eq!(registry.client_count(), 0);
        registry.reopen();
        let (req, _peer) = request("late", true, 0);
        assert!(registry.attach(req).is_ok());
    }

    #[test]
    fn default_registry_is_empty() {
        let r = SessionRegistry::default();
        assert_eq!(r.client_count(), 0);
    }
}
