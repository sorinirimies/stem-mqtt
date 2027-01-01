//! Per-client session state: subscriptions, the outbound delivery channel,
//! offline message queueing, QoS 2 dedup bookkeeping, and outgoing-message
//! redelivery tracking.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use mqtt_client::MqttVersion;
use mqtt_client::protocol::connect::Will;
use mqtt_client::protocol::packet::Packet;
use mqtt_client::protocol::properties::Properties;
use mqtt_client::protocol::publish::PublishPacket;
use tokio::sync::{Notify, mpsc, oneshot};

/// One subscription held by a session.
#[derive(Debug, Clone)]
pub struct Subscription {
    pub qos: mqtt_client::QoS,
    pub no_local: bool,
    pub retain_as_published: bool,
}

/// Most unresolved inbound QoS 2 PUBLISHes (awaiting PUBREL) one session may
/// hold. Without a bound, a client could send QoS 2 PUBLISHes under all
/// 65 535 packet ids and never release them, pinning gigabytes.
pub const MAX_INCOMING_QOS2: usize = 1024;
/// Cap on the total payload bytes held by those unresolved PUBLISHes.
pub const MAX_INCOMING_QOS2_BYTES: usize = 16 * 1024 * 1024;
/// Most subscriptions one session may hold.
pub const MAX_SUBSCRIPTIONS_PER_SESSION: usize = 10_000;
/// Logical MQTT 5 outbound in-flight bounds per session. This excludes encoded
/// frames, allocator overhead, socket buffers, and other sessions.
pub const MAX_OUTGOING_QOS5: usize = 1024;
pub const MAX_OUTGOING_QOS5_BYTES: usize = 16 * 1024 * 1024;

/// Encoded QoS 0 PUBLISH frames shared by every subscriber of one fan-out.
/// A QoS 0 frame has no packet id, so it depends only on the protocol
/// version and the retain flag; encoding it once per combination instead of
/// once per subscriber makes large fan-out much cheaper.
#[derive(Default)]
pub struct Qos0Frames([Option<Bytes>; 4]);

impl Qos0Frames {
    fn slot(version: MqttVersion, retain: bool) -> usize {
        usize::from(version.is_v5()) * 2 + usize::from(retain)
    }
}

/// A queued message waiting for a persistent offline session
/// to reconnect.
#[derive(Debug, Clone)]
pub struct QueuedMessage {
    pub topic: String,
    pub payload: Bytes,
    pub qos: mqtt_client::QoS,
    pub retain: bool,
}

impl QueuedMessage {
    /// Build the PUBLISH packet that carries this message to a subscriber.
    pub fn to_publish(&self, packet_id: Option<u16>, dup: bool) -> PublishPacket {
        PublishPacket {
            dup,
            qos: self.qos,
            retain: self.retain,
            topic: self.topic.clone(),
            packet_id,
            payload: self.payload.clone(),
            properties: Properties::new(),
        }
    }
}

impl From<&PublishPacket> for QueuedMessage {
    fn from(p: &PublishPacket) -> Self {
        QueuedMessage {
            topic: p.topic.clone(),
            payload: p.payload.clone(),
            qos: p.qos,
            retain: p.retain,
        }
    }
}

/// What acknowledgement is outstanding for an outgoing packet. MQTT 5
/// replays it on session resume, while MQTT 3.1.1 also uses a timed retry.
/// See [`crate::registry::SessionRegistry::retry_pending`].
#[derive(Debug, Clone)]
pub enum PendingRedelivery {
    /// Awaiting PUBACK (QoS 1) or PUBREC (QoS 2, first handshake step) for
    /// this PUBLISH. A previously enqueued PUBLISH is replayed with DUP=1.
    Publish(QueuedMessage),
    /// Awaiting PUBCOMP (QoS 2, second handshake step) for this PUBREL —
    /// the PUBLISH itself already got its PUBREC, so only the packet id
    /// needs resending, not the payload. PUBREL has no DUP flag; it's just
    /// resent as-is.
    PubRel,
}

/// One in-flight outgoing acknowledgement: a packet id we sent to this
/// session and are still waiting on the peer to ack, plus how many times
/// we've already retried it.
#[derive(Debug, Clone)]
pub struct RedeliveryEntry {
    /// Connection whose MQTT 5 send quota was consumed by its PUBLISH.
    /// PUBREL replay does not consume quota and must not overwrite this.
    pub quota_generation: Option<u64>,
    pub kind: PendingRedelivery,
    pub attempts: u32,
    pub last_sent: Instant,
    /// Original PUBLISH attempt order, or PUBREC receipt order for PUBREL.
    pub order: u64,
    /// A PUBLISH was accepted into a connection's outbound queue.
    pub enqueued: bool,
    /// Generation to which the current PUBLISH/PUBREL was enqueued.
    pub sent_generation: Option<u64>,
}

/// Why the broker is asking a live connection to shut down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShutdownReason {
    /// A new CONNECT with the same client id took the session over
    /// (MQTT-3.1.4-3).
    TakenOver,
    /// The broker itself is stopping.
    BrokerStopped,
    /// A bounded QoS delivery could not be accepted for this connection.
    DeliveryFailure,
}

/// Byte budget for the encoded packets waiting in one connection's outbound
/// channel. The channel is bounded by packet *count*; this bounds it by
/// *size* too, so a client that stops reading can't make the broker buffer
/// `capacity x max packet size`. Cloned into the writer task, which releases
/// each packet's bytes once it has been written.
#[derive(Debug, Clone)]
pub struct OutboundBudget {
    used: Arc<AtomicUsize>,
    limit: usize,
    released: Arc<Notify>,
}

impl OutboundBudget {
    pub fn new(limit: usize) -> Self {
        OutboundBudget {
            used: Arc::new(AtomicUsize::new(0)),
            limit,
            released: Arc::new(Notify::new()),
        }
    }

    /// Reserve `n` bytes; `false` (nothing reserved) if that would exceed the limit.
    fn try_reserve(&self, n: usize) -> bool {
        let mut used = self.used.load(Ordering::Acquire);
        loop {
            let Some(total) = used.checked_add(n).filter(|t| *t <= self.limit) else {
                return false;
            };
            match self
                .used
                .compare_exchange_weak(used, total, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return true,
                Err(current) => used = current,
            }
        }
    }

    /// Give back `n` bytes (a packet was written, or never queued).
    pub fn release(&self, n: usize) {
        self.used.fetch_sub(n, Ordering::AcqRel);
        self.released.notify_waiters();
    }
}

/// A writer bound to one particular connection, never looked up by client ID.
/// It can safely outlive that connection's attachment without redirecting a
/// late acknowledgement to a replacement connection.
#[derive(Debug, Clone)]
pub(crate) struct ConnectionOutbound {
    client_id: String,
    sender: mpsc::Sender<Bytes>,
    budget: OutboundBudget,
    version: MqttVersion,
}

impl ConnectionOutbound {
    pub fn new(
        client_id: String,
        sender: mpsc::Sender<Bytes>,
        budget: OutboundBudget,
        version: MqttVersion,
    ) -> Self {
        Self {
            client_id,
            sender,
            budget,
            version,
        }
    }

    pub fn is_v5(&self) -> bool {
        self.version.is_v5()
    }

    pub fn send_packet(&self, packet: &Packet) -> bool {
        match packet.encode(self.version) {
            Ok(bytes) => enqueue(&self.client_id, &self.sender, &self.budget, bytes.freeze()),
            Err(_) => false,
        }
    }

    /// Wait until the writer has finished every currently queued frame.
    pub async fn wait_empty(&self) {
        loop {
            let released = self.budget.released.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            if self.budget.used.load(Ordering::Acquire) == 0 {
                return;
            }
            released.await;
        }
    }

    /// Await both byte and packet capacity without holding a session lock.
    /// A cancelled future returns any byte reservation through `BudgetClaim`.
    pub async fn reserve_packet(&self, packet: &Packet) -> Option<ReservedOutbound> {
        let bytes = packet.encode(self.version).ok()?.freeze();
        if bytes.len() > self.budget.limit {
            return None;
        }
        let claim = loop {
            let released = self.budget.released.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            if self.budget.try_reserve(bytes.len()) {
                break BudgetClaim {
                    budget: self.budget.clone(),
                    len: bytes.len(),
                    active: true,
                };
            }
            released.await;
        };
        let permit = self.sender.clone().reserve_owned().await.ok()?;
        Some(ReservedOutbound {
            permit,
            bytes,
            claim: Some(claim),
        })
    }
}

struct BudgetClaim {
    budget: OutboundBudget,
    len: usize,
    active: bool,
}
impl Drop for BudgetClaim {
    fn drop(&mut self) {
        if self.active {
            self.budget.release(self.len);
        }
    }
}

pub(crate) struct ReservedOutbound {
    permit: mpsc::OwnedPermit<Bytes>,
    bytes: Bytes,
    claim: Option<BudgetClaim>,
}
impl ReservedOutbound {
    pub fn send(mut self) {
        // The writer releases this reservation after the frame is written.
        if let Some(mut claim) = self.claim.take() {
            claim.active = false;
        }
        self.permit.send(self.bytes);
    }
}

fn enqueue(
    client_id: &str,
    sender: &mpsc::Sender<Bytes>,
    budget: &OutboundBudget,
    bytes: Bytes,
) -> bool {
    let len = bytes.len();
    if !budget.try_reserve(len) {
        tracing::debug!(%client_id, "outbound byte budget spent; dropping packet");
        return false;
    }
    match sender.try_send(bytes) {
        Ok(()) => true,
        Err(mpsc::error::TrySendError::Full(_)) => {
            budget.release(len);
            tracing::debug!(%client_id, "outbound queue full; dropping packet");
            false
        }
        Err(mpsc::error::TrySendError::Closed(_)) => {
            budget.release(len);
            false
        }
    }
}

/// The live network connection currently attached to a [`Session`].
#[derive(Debug)]
pub struct LiveConn {
    /// Unique per accepted connection. Lets a connection task tell, at
    /// teardown, whether the session is *still its own* or has since been
    /// taken over by a newer connection with the same client id — without
    /// it, a taken-over connection's cleanup would tear down its
    /// replacement.
    pub id: u64,
    /// CONNACK and resumed in-flight packets have been queued.
    pub ready: bool,
    /// Delivery has failed and the connection is shutting down.
    pub delivery_failed: bool,
    /// Connection-local MQTT 5 send quota from the client's Receive Maximum.
    pub receive_maximum: u16,
    pub send_quota: u16,
    /// Wakes the connection's replay/backlog pump after an ACK or enqueue.
    pub wake: Arc<Notify>,
    /// Bounded channel of encoded packets to the connection's writer task.
    pub sender: mpsc::Sender<Bytes>,
    /// Byte budget shared with the writer task.
    pub budget: OutboundBudget,
    /// Fires to tell the connection task to shut down.
    pub shutdown: Option<oneshot::Sender<ShutdownReason>>,
}

/// All state the broker keeps for one client identifier, whether currently
/// connected or retained after disconnect according to its expiry interval.
#[derive(Debug)]
pub struct Session {
    pub client_id: String,
    pub version: MqttVersion,
    pub clean_start: bool,
    /// Effective lifetime after this connection ends; None means no expiry.
    pub session_expiry: Option<Duration>,
    pub subscriptions: HashMap<String, Subscription>,
    pub will: Option<Will>,
    /// Set while the client is connected.
    pub conn: Option<LiveConn>,
    /// Messages queued while offline, to flush on the next CONNECT.
    pub queued: VecDeque<QueuedMessage>,
    /// Packet ids this session has sent us a PUBLISH for at QoS 2, not yet
    /// resolved with PUBREL (dedup + hold-until-PUBREL semantics).
    pub incoming_qos2: HashMap<u16, PublishPacket>,
    /// Payload bytes currently held in `incoming_qos2`.
    pub incoming_qos2_bytes: usize,
    /// Outgoing QoS 1/2 PUBLISHes and QoS 2 PUBRELs awaiting acknowledgement.
    /// MQTT 5 retains these until acknowledgement or session discard; MQTT
    /// 3.1.1 additionally applies bounded timed retries.
    pub pending_redelivery: HashMap<u16, RedeliveryEntry>,
    /// When this (persistent) session lost its connection; `None` while
    /// connected. Combined with `session_expiry` to determine expiry.
    pub offline_since: Option<Instant>,
    next_packet_id: u16,
    next_delivery_order: u64,
    max_queued: usize,
}

impl Session {
    pub fn new(
        client_id: String,
        version: MqttVersion,
        clean_start: bool,
        max_queued: usize,
    ) -> Self {
        Session {
            client_id,
            version,
            clean_start,
            session_expiry: clean_start.then_some(Duration::ZERO),
            subscriptions: HashMap::new(),
            will: None,
            conn: None,
            queued: VecDeque::new(),
            incoming_qos2: HashMap::new(),
            incoming_qos2_bytes: 0,
            pending_redelivery: HashMap::new(),
            offline_since: None,
            next_packet_id: 1,
            next_delivery_order: 0,
            max_queued,
        }
    }

    pub fn is_connected(&self) -> bool {
        self.conn.is_some()
    }

    pub fn resumable_at(&self, now: Instant) -> bool {
        if self.is_connected() {
            // Takeover ends the current connection before it can resume.
            return self.session_expiry != Some(Duration::ZERO);
        }
        !self.offline_since.is_some_and(|since| {
            self.session_expiry
                .is_some_and(|expiry| now.saturating_duration_since(since) >= expiry)
        })
    }

    /// Next non-zero packet id not already awaiting an ack from this
    /// client (MQTT-2.2.1-3). Overwriting an in-flight id would silently
    /// lose that message's redelivery tracking.
    pub fn alloc_packet_id(&mut self) -> Option<u16> {
        for _ in 0..=u16::MAX {
            let id = self.next_packet_id;
            self.next_packet_id = self.next_packet_id.wrapping_add(1);
            if id != 0 && !self.pending_redelivery.contains_key(&id) {
                return Some(id);
            }
        }
        None
    }

    pub fn delivery_ready(&self) -> bool {
        self.conn.as_ref().is_some_and(|conn| conn.ready)
    }

    pub fn publish_quota_available(&self) -> bool {
        !self.version.is_v5() || self.conn.as_ref().is_some_and(|conn| conn.send_quota > 0)
    }

    pub fn consume_publish_quota(&mut self) {
        if self.version.is_v5()
            && let Some(conn) = self.conn.as_mut()
        {
            conn.send_quota = conn.send_quota.saturating_sub(1);
        }
    }

    pub fn replenish_publish_quota(&mut self) {
        if self.version.is_v5()
            && let Some(conn) = self.conn.as_mut()
        {
            conn.send_quota = conn.send_quota.saturating_add(1).min(conn.receive_maximum);
        }
    }

    /// Ask the exact connection to terminate; retained in-flight entries
    /// remain available to a persistent session on a later reconnect.
    pub fn fail_delivery(&mut self) {
        if let Some(conn) = self.conn.as_mut() {
            conn.ready = false;
            conn.delivery_failed = true;
            if let Some(shutdown) = conn.shutdown.take() {
                let _ = shutdown.send(ShutdownReason::DeliveryFailure);
            }
        }
    }

    pub fn next_order(&mut self) -> Option<u64> {
        let next = self.next_delivery_order.checked_add(1)?;
        self.next_delivery_order = next;
        Some(next)
    }

    fn qos5_pending_bytes(&self) -> usize {
        self.pending_redelivery
            .values()
            .fold(0usize, |total, entry| {
                let bytes = match &entry.kind {
                    PendingRedelivery::Publish(message) => {
                        message.topic.len().saturating_add(message.payload.len())
                    }
                    PendingRedelivery::PubRel => 0,
                };
                total.saturating_add(bytes)
            })
    }

    pub fn pending_fits_qos5(&self) -> bool {
        self.pending_redelivery.len() <= MAX_OUTGOING_QOS5
            && self.qos5_pending_bytes() <= MAX_OUTGOING_QOS5_BYTES
    }

    pub(crate) fn qos5_pending_has_capacity(&self, message: &QueuedMessage) -> bool {
        self.pending_redelivery.len() < MAX_OUTGOING_QOS5
            && self
                .qos5_pending_bytes()
                .checked_add(message.topic.len())
                .and_then(|n| n.checked_add(message.payload.len()))
                .is_some_and(|n| n <= MAX_OUTGOING_QOS5_BYTES)
    }

    pub fn enqueue_offline(&mut self, message: QueuedMessage) {
        if self.max_queued > 0 && self.queued.len() >= self.max_queued {
            // Preserve an already-admitted backlog while its live connection
            // is waiting for replay/ACK capacity; refuse the newer delivery.
            if self.conn.is_some() {
                return;
            }
            self.queued.pop_front();
        }
        self.queued.push_back(message);
    }

    /// Hand already-encoded bytes to this session's writer task. Returns
    /// `false` if the session has no live connection **or its outbound
    /// queue is full** (a slow consumer): the bytes are dropped rather than
    /// buffered without bound.
    pub fn send_raw(&self, bytes: Bytes) -> bool {
        let Some(conn) = &self.conn else {
            return false;
        };
        enqueue(&self.client_id, &conn.sender, &conn.budget, bytes)
    }

    /// Encode `packet` for this session's protocol version and queue it.
    pub fn send_packet(&self, packet: &Packet) -> bool {
        match packet.encode(self.version) {
            Ok(bytes) => self.send_raw(bytes.freeze()),
            Err(_) => false,
        }
    }

    /// Like [`Self::deliver`] for a message that is `base` with `qos`/`retain`
    /// overridden, sharing the encoded frame through `frames` when QoS 0.
    /// Only allocates a new [`QueuedMessage`] when the message must be
    /// tracked for redelivery (QoS 1/2).
    pub fn deliver_adjusted(
        &mut self,
        base: &QueuedMessage,
        qos: mqtt_client::QoS,
        retain: bool,
        frames: &mut Qos0Frames,
    ) {
        if qos != mqtt_client::QoS::AtMostOnce {
            self.deliver(QueuedMessage {
                topic: base.topic.clone(),
                payload: base.payload.clone(),
                qos,
                retain,
            });
            return;
        }
        let slot = &mut frames.0[Qos0Frames::slot(self.version, retain)];
        if slot.is_none() {
            let message = QueuedMessage {
                topic: base.topic.clone(),
                payload: base.payload.clone(),
                qos,
                retain,
            };
            match Packet::Publish(message.to_publish(None, false)).encode(self.version) {
                Ok(bytes) => *slot = Some(bytes.freeze()),
                Err(_) => return,
            }
        }
        if let Some(bytes) = slot.clone() {
            self.send_raw(bytes);
        }
    }

    /// Deliver `message` (whose QoS/retain have already been adjusted for
    /// this subscriber) to the live connection, and — for QoS 1/2 — start
    /// tracking it for version-appropriate replay. The single place a
    /// PUBLISH to a subscriber is built, so live fan-out, retained replay
    /// and offline flush share packet-id and redelivery handling.
    pub fn deliver(&mut self, message: QueuedMessage) {
        if !self.delivery_ready() {
            return;
        }
        if message.qos == mqtt_client::QoS::AtMostOnce {
            self.send_packet(&Packet::Publish(message.to_publish(None, false)));
            return;
        }
        if !self.publish_quota_available() {
            self.enqueue_offline(message);
            if let Some(conn) = self.conn.as_mut() {
                conn.ready = false;
                conn.wake.notify_one();
            }
            return;
        }
        if self.version.is_v5() && !self.qos5_pending_has_capacity(&message) {
            self.fail_delivery();
            return;
        }
        let (Some(id), Some(order)) = (self.alloc_packet_id(), self.next_order()) else {
            self.fail_delivery();
            return;
        };
        let enqueued = self.send_packet(&Packet::Publish(message.to_publish(Some(id), false)));
        if enqueued {
            self.consume_publish_quota();
        }
        self.pending_redelivery.insert(
            id,
            RedeliveryEntry {
                quota_generation: if enqueued && self.version.is_v5() {
                    self.conn.as_ref().map(|conn| conn.id)
                } else {
                    None
                },
                kind: PendingRedelivery::Publish(message),
                attempts: 0,
                last_sent: Instant::now(),
                order,
                enqueued,
                sent_generation: if enqueued {
                    self.conn.as_ref().map(|conn| conn.id)
                } else {
                    None
                },
            },
        );
        if self.version.is_v5() && !enqueued {
            self.fail_delivery();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mqtt_client::QoS;

    fn msg(qos: QoS) -> QueuedMessage {
        QueuedMessage {
            topic: "t".into(),
            payload: Bytes::from_static(b"p"),
            qos,
            retain: false,
        }
    }

    fn connected(capacity: usize) -> (Session, mpsc::Receiver<Bytes>) {
        let mut s = Session::new("c".into(), MqttVersion::V5, true, 2);
        let (tx, rx) = mpsc::channel(capacity);
        s.conn = Some(LiveConn {
            id: 1,
            ready: true,
            delivery_failed: false,
            receive_maximum: u16::MAX,
            send_quota: u16::MAX,
            wake: Arc::new(Notify::new()),
            sender: tx,
            budget: OutboundBudget::new(1 << 20),
            shutdown: None,
        });
        (s, rx)
    }

    #[test]
    fn shared_qos0_frame_is_encoded_once_and_identical() {
        let (mut a, mut rx_a) = connected(4);
        let (mut b, mut rx_b) = connected(4);
        let mut frames = Qos0Frames::default();
        let base = msg(QoS::ExactlyOnce);
        a.deliver_adjusted(&base, QoS::AtMostOnce, false, &mut frames);
        b.deliver_adjusted(&base, QoS::AtMostOnce, false, &mut frames);
        let (fa, fb) = (rx_a.try_recv().unwrap(), rx_b.try_recv().unwrap());
        assert_eq!(fa, fb);
        assert!(a.pending_redelivery.is_empty(), "QoS 0 is never retried");
        // Same bytes as the plain path.
        let (mut c, mut rx_c) = connected(4);
        c.deliver(msg(QoS::AtMostOnce));
        assert_eq!(rx_c.try_recv().unwrap(), fa);
    }

    #[test]
    fn adjusted_qos1_delivery_is_tracked() {
        let (mut s, mut rx) = connected(4);
        s.deliver_adjusted(
            &msg(QoS::AtLeastOnce),
            QoS::AtLeastOnce,
            true,
            &mut Qos0Frames::default(),
        );
        assert!(rx.try_recv().is_ok());
        assert_eq!(s.pending_redelivery.len(), 1);
    }

    #[test]
    fn byte_budget_drops_what_does_not_fit_and_recovers() {
        let mut s = Session::new("c".into(), MqttVersion::V5, true, 2);
        let (tx, mut rx) = mpsc::channel(64);
        let budget = OutboundBudget::new(10);
        s.conn = Some(LiveConn {
            id: 1,
            ready: true,
            delivery_failed: false,
            receive_maximum: u16::MAX,
            send_quota: u16::MAX,
            wake: Arc::new(Notify::new()),
            sender: tx,
            budget: budget.clone(),
            shutdown: None,
        });
        assert!(s.send_raw(Bytes::from_static(&[0; 6])));
        assert!(!s.send_raw(Bytes::from_static(&[0; 6])), "6 + 6 > 10");
        assert!(
            s.send_raw(Bytes::from_static(&[0; 4])),
            "6 + 4 fits exactly"
        );
        // The writer task releases bytes as it drains; room reopens.
        let first = rx.try_recv().unwrap();
        budget.release(first.len());
        assert!(s.send_raw(Bytes::from_static(&[0; 6])));
    }

    #[test]
    fn offline_queue_drops_the_oldest_past_its_cap() {
        let mut s = Session::new("c".into(), MqttVersion::V5, false, 2);
        for i in 0..4u8 {
            s.enqueue_offline(QueuedMessage {
                payload: Bytes::from(vec![i]),
                ..msg(QoS::AtMostOnce)
            });
        }
        let kept: Vec<u8> = s.queued.iter().map(|m| m.payload[0]).collect();
        assert_eq!(kept, [2, 3]);
    }

    #[test]
    fn full_connected_backlog_preserves_the_admitted_front() {
        let (mut s, _rx) = connected(4);
        s.max_queued = 2;
        let mut one = msg(QoS::AtLeastOnce);
        one.topic = "first".into();
        let mut two = msg(QoS::ExactlyOnce);
        two.topic = "second".into();
        let mut three = msg(QoS::AtLeastOnce);
        three.topic = "new".into();
        s.enqueue_offline(one);
        s.enqueue_offline(two);
        s.enqueue_offline(three);
        assert_eq!(
            s.queued
                .iter()
                .map(|message| message.topic.as_str())
                .collect::<Vec<_>>(),
            ["first", "second"]
        );
    }

    #[test]
    fn qos0_delivery_is_fire_and_forget() {
        let (mut s, mut rx) = connected(4);
        s.deliver(msg(QoS::AtMostOnce));
        assert!(
            rx.try_recv().is_ok(),
            "the PUBLISH was queued for the socket"
        );
        assert!(s.pending_redelivery.is_empty(), "QoS 0 is never retried");
    }

    #[test]
    fn qos1_delivery_is_tracked_for_redelivery() {
        let (mut s, mut rx) = connected(4);
        s.deliver(msg(QoS::AtLeastOnce));
        assert!(rx.try_recv().is_ok());
        assert_eq!(s.pending_redelivery.len(), 1);
        let (id, entry) = s.pending_redelivery.iter().next().unwrap();
        assert_ne!(*id, 0);
        assert_eq!(entry.attempts, 0);
    }

    #[test]
    fn mqtt5_full_channel_tracks_qos1_and_closes_for_resume() {
        let (mut s, _rx) = connected(1);
        s.deliver(msg(QoS::AtMostOnce)); // fills the 1-slot channel
        s.deliver(msg(QoS::AtLeastOnce)); // can't be sent now...
        assert_eq!(
            s.pending_redelivery.len(),
            1,
            "the unsent exchange remains tracked for reconnect"
        );
        assert!(!s.delivery_ready());
        assert!(!s.pending_redelivery.values().next().unwrap().enqueued);
    }

    #[test]
    fn mqtt5_inflight_count_limit_closes_without_overwriting_entries() {
        let (mut s, mut rx) = connected(MAX_OUTGOING_QOS5 + 2);
        let (shutdown, mut shutdown_rx) = oneshot::channel();
        s.conn.as_mut().unwrap().shutdown = Some(shutdown);
        for _ in 0..MAX_OUTGOING_QOS5 {
            s.deliver(msg(QoS::AtLeastOnce));
        }
        assert_eq!(s.pending_redelivery.len(), MAX_OUTGOING_QOS5);
        s.deliver(msg(QoS::AtLeastOnce));
        assert_eq!(shutdown_rx.try_recv(), Ok(ShutdownReason::DeliveryFailure));
        assert!(!s.delivery_ready());
        assert_eq!(s.pending_redelivery.len(), MAX_OUTGOING_QOS5);
        assert_eq!(
            std::iter::from_fn(|| rx.try_recv().ok()).count(),
            MAX_OUTGOING_QOS5
        );
    }

    #[test]
    fn mqtt5_inflight_byte_limit_includes_topic_and_payload() {
        let (s, _rx) = connected(4);
        let mut message = msg(QoS::AtLeastOnce);
        message.payload = Bytes::from(vec![0; MAX_OUTGOING_QOS5_BYTES - message.topic.len()]);
        assert!(s.qos5_pending_has_capacity(&message));
        message.topic.push('x');
        assert!(!s.qos5_pending_has_capacity(&message));
    }

    #[test]
    fn exhausted_packet_ids_never_replace_an_unacknowledged_exchange() {
        let mut s = Session::new("c".into(), MqttVersion::V311, false, 1);
        for id in 1..=u16::MAX {
            s.pending_redelivery.insert(
                id,
                RedeliveryEntry {
                    quota_generation: None,
                    kind: PendingRedelivery::PubRel,
                    attempts: 0,
                    last_sent: Instant::now(),
                    order: u64::from(id),
                    enqueued: true,
                    sent_generation: Some(1),
                },
            );
        }
        assert_eq!(s.alloc_packet_id(), None);
        assert_eq!(s.pending_redelivery.len(), u16::MAX as usize);
    }

    #[test]
    fn delivery_order_exhaustion_fails_closed_before_send() {
        let (mut s, mut rx) = connected(4);
        let (shutdown, mut shutdown_rx) = oneshot::channel();
        s.conn.as_mut().unwrap().shutdown = Some(shutdown);
        s.next_delivery_order = u64::MAX;
        s.deliver(msg(QoS::AtLeastOnce));
        assert_eq!(shutdown_rx.try_recv(), Ok(ShutdownReason::DeliveryFailure));
        assert!(s.pending_redelivery.is_empty());
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn cancelled_writer_capacity_wait_refunds_logical_byte_reservation() {
        let (tx, mut rx) = mpsc::channel(1);
        let budget = OutboundBudget::new(1024);
        let outbound = ConnectionOutbound::new("c".into(), tx, budget.clone(), MqttVersion::V5);
        assert!(outbound.send_packet(&Packet::PingResp));
        let before = budget.used.load(Ordering::Acquire);
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(20),
                outbound.reserve_packet(&Packet::PingResp)
            )
            .await
            .is_err()
        );
        assert_eq!(budget.used.load(Ordering::Acquire), before);
        let bytes = rx.try_recv().unwrap();
        budget.release(bytes.len());
        assert_eq!(budget.used.load(Ordering::Acquire), 0);
    }

    #[test]
    fn send_raw_reports_missing_and_closed_connections() {
        let s = Session::new("c".into(), MqttVersion::V5, true, 0);
        assert!(!s.send_raw(Bytes::from_static(b"x")), "no connection");
        let (s, rx) = connected(4);
        drop(rx);
        assert!(!s.send_raw(Bytes::from_static(b"x")), "receiver gone");
    }

    #[test]
    fn queued_message_round_trips_through_a_publish_packet() {
        let m = QueuedMessage {
            retain: true,
            ..msg(QoS::ExactlyOnce)
        };
        let p = m.to_publish(Some(9), true);
        assert!(p.dup && p.retain);
        assert_eq!(p.packet_id, Some(9));
        let back = QueuedMessage::from(&p);
        assert_eq!(
            (back.topic, back.qos, back.retain),
            ("t".into(), QoS::ExactlyOnce, true)
        );
    }
}
