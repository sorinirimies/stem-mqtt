//! Live-connection state ([`Inner`]) and the small helpers that operate on
//! it directly: packet-id allocation, the pending-ack map used to resolve
//! [`crate::client::MqttClient::publish`]/`subscribe`/`unsubscribe` futures,
//! and QoS 2 inbound dedup bookkeeping. Wire I/O (reading/writing packets,
//! the background read/keep-alive loops) lives in
//! [`crate::client::io`], which only ever touches `Inner` through the
//! helpers defined here.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncWriteExt, WriteHalf};
use tokio::sync::{Mutex as AsyncMutex, Notify, oneshot};
use tokio::task::JoinHandle;

use crate::error::{MqttError, MqttResult};
use crate::protocol::MqttVersion;
use crate::protocol::packet::Packet;
use crate::support::{EventQueue, LockExt, guard_callback};

use super::tls::Transport;
use super::types::{MqttMessage, MqttMessageListener};

/// How incoming messages and disconnects reach the application, shared
/// between the [`crate::client::MqttClient`] handle and every live connection
/// it ever creates. A single shared object (instead of a copy handed over at
/// connect time) means `set_message_listener` takes effect immediately
/// whether it races with `connect()`, runs before it, or runs after it — and
/// survives reconnects.
///
/// Two delivery styles coexist: the push-style `listener` callback, and a
/// pull-style `queue` for runtimes that can't receive callbacks from Rust
/// threads (see [`crate::support::EventQueue`]).
#[derive(Default)]
pub(super) struct Delivery {
    pub listener: Mutex<Option<Arc<dyn MqttMessageListener>>>,
    pub queue: EventQueue<MqttMessage>,
    pub last_disconnect: Mutex<Option<String>>,
}

pub(super) type ListenerSlot = Arc<Delivery>;

/// Inbound QoS 2 state belongs to the broker session, not a TCP connection.
/// The generation fences late packets from an old read task after reconnect.
#[derive(Default)]
pub(super) struct IncomingSession {
    pub generation: Arc<()>,
    pub held: HashMap<u16, MqttMessage>,
    pub held_bytes: usize,
    /// A CONNECT may have replaced the broker session without a trustworthy
    /// outcome. Held IDs cannot safely be associated with a resumed session.
    pub uncertain: bool,
}

struct PacketIds {
    next: u16,
    reserved: HashSet<u16>,
}
impl Default for PacketIds {
    fn default() -> Self {
        Self {
            next: 1,
            reserved: HashSet::new(),
        }
    }
}

/// Remains reserved through the full exchange, even when no ACK waiter is
/// registered (notably between PUBREC and PUBCOMP). Uncertain operations keep
/// their ID reserved for the life of this connection, preventing late ACKs
/// from being routed to a different operation.
pub(super) struct PacketId {
    inner: Arc<Inner>,
    id: u16,
    complete: bool,
}
impl PacketId {
    pub fn id(&self) -> u16 {
        self.id
    }
    pub fn complete(&mut self) {
        self.complete = true;
    }
    /// A write can now have reached the peer; do not recycle without an ACK.
    pub fn mark_uncertain(&mut self) {
        self.complete = false;
    }
}
impl Drop for PacketId {
    fn drop(&mut self) {
        self.inner.pending.lock_safe().remove(&self.id);
        if self.complete {
            self.inner.packet_ids.lock_safe().reserved.remove(&self.id);
        }
    }
}

type SharedWriter = Arc<AsyncMutex<Option<WriteHalf<Box<dyn Transport>>>>>;

/// Everything about one live connection: the write half, in-flight
/// operations awaiting a broker ack, the registered listener, and the
/// background tasks (read loop, keep-alive) that keep it all moving.
pub(super) struct Inner {
    pub version: MqttVersion,
    pub writer: SharedWriter,
    retired: Notify,
    writer_close_scheduled: AtomicBool,
    packet_ids: Mutex<PacketIds>,
    pub pending: Mutex<HashMap<u16, oneshot::Sender<Packet>>>,
    /// QoS 2 PUBLISHes received from the broker, held until the matching
    /// PUBREL arrives (MQTT-5.0 §4.3.3): dedups redelivery and defers
    /// handing the message to the listener until the handshake completes.
    pub incoming_qos2: Arc<Mutex<IncomingSession>>,
    pub incoming_generation: Arc<()>,
    /// Clean sessions cannot resume after this connection terminates.
    pub discard_incoming_on_disconnect: bool,
    listener: ListenerSlot,
    pub connected: AtomicBool,
    pub read_task: AsyncMutex<Option<JoinHandle<()>>>,
    pub keepalive_task: AsyncMutex<Option<JoinHandle<()>>>,
    pub operation_timeout: Duration,
    /// When the last packet of *any* kind arrived from the broker; the
    /// keep-alive loop uses it to detect a half-open connection.
    last_rx: Mutex<Instant>,
    /// `true` while the read loop is inside [`super::io::handle_incoming`]
    /// (which runs foreign listener callbacks). A slow callback stalls
    /// reading, which is not the broker going quiet, so the keep-alive loop
    /// must not count that time as silence.
    busy: AtomicBool,
}

impl Inner {
    pub fn new(
        version: MqttVersion,
        writer: WriteHalf<Box<dyn Transport>>,
        listener: ListenerSlot,
        operation_timeout: Duration,
    ) -> Self {
        let incoming_generation = Arc::new(());
        let incoming_qos2 = Arc::new(Mutex::new(IncomingSession {
            generation: incoming_generation.clone(),
            ..IncomingSession::default()
        }));
        Inner {
            version,
            writer: Arc::new(AsyncMutex::new(Some(writer))),
            retired: Notify::new(),
            writer_close_scheduled: AtomicBool::new(false),
            packet_ids: Mutex::new(PacketIds::default()),
            pending: Mutex::new(HashMap::new()),
            incoming_qos2,
            incoming_generation,
            discard_incoming_on_disconnect: false,
            listener,
            connected: AtomicBool::new(true),
            read_task: AsyncMutex::new(None),
            keepalive_task: AsyncMutex::new(None),
            operation_timeout,
            last_rx: Mutex::new(Instant::now()),
            busy: AtomicBool::new(false),
        }
    }

    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Acquire)
    }

    pub(super) fn retire(&self) -> bool {
        let was_connected = self.connected.swap(false, Ordering::AcqRel);
        self.retired.notify_waiters();
        was_connected
    }

    /// Race-free wait for retirement, including notification before polling.
    pub async fn wait_retired(&self) {
        loop {
            let notified = self.retired.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self.is_connected() {
                return;
            }
            notified.await;
        }
    }

    /// Atomically allocate and reserve an ID for the entire exchange.
    pub fn reserve_packet_id(self: &Arc<Self>) -> MqttResult<PacketId> {
        let mut ids = self.packet_ids.lock_safe();
        if !self.is_connected() {
            return Err(MqttError::NotConnected);
        }
        for _ in 0..u16::MAX {
            let id = ids.next;
            ids.next = if id == u16::MAX { 1 } else { id + 1 };
            if ids.reserved.insert(id) {
                return Ok(PacketId {
                    inner: self.clone(),
                    id,
                    complete: false,
                });
            }
        }
        Err(MqttError::Session(
            "all MQTT packet identifiers are in use".into(),
        ))
    }

    pub fn take_listener(&self) -> Option<Arc<dyn MqttMessageListener>> {
        self.listener.listener.lock_safe().clone()
    }

    /// Record that the broker just sent us something.
    pub fn touch(&self) {
        *self.last_rx.lock_safe() = Instant::now();
    }

    pub fn set_busy(&self, busy: bool) {
        self.busy.store(busy, Ordering::Relaxed);
    }

    pub fn is_busy(&self) -> bool {
        self.busy.load(Ordering::Relaxed)
    }

    /// How long since the broker last sent us anything.
    pub fn idle_for(&self) -> Duration {
        self.last_rx.lock_safe().elapsed()
    }

    /// Discard clean-session payloads only when this connection still owns the
    /// session. A late old teardown must not clear a replacement's messages.
    fn discard_clean_incoming(&self) {
        if self.discard_incoming_on_disconnect {
            let mut session = self.incoming_qos2.lock_safe();
            if Arc::ptr_eq(&session.generation, &self.incoming_generation) {
                session.held.clear();
                session.held_bytes = 0;
                session.uncertain = false;
                session.generation = Arc::new(());
            }
        }
    }

    /// Nonblocking teardown for Drop and synchronous contexts. Retirement
    /// interrupts active sends; on a Tokio runtime, a busy writer also gets a
    /// deferred close once its lock becomes available. Task abort remains
    /// best-effort if its slot is concurrently locked.
    pub fn shutdown_now(&self) {
        self.retire();
        self.discard_clean_incoming();
        self.pending.lock_safe().clear();
        if let Ok(mut writer) = self.writer.try_lock() {
            writer.take();
        } else if let Ok(runtime) = tokio::runtime::Handle::try_current()
            && !self.writer_close_scheduled.swap(true, Ordering::AcqRel)
        {
            // A concurrent writer may own the mutex. Close as soon as it
            // releases even if it is not the normal send_packet path. Only
            // one deferred task is needed even if many operations fail.
            let writer = self.writer.clone();
            runtime.spawn(async move {
                writer.lock().await.take();
            });
        }
        for task in [&self.read_task, &self.keepalive_task] {
            if let Ok(mut task) = task.try_lock()
                && let Some(handle) = task.take()
            {
                handle.abort();
            }
        }
    }

    /// Graceful asynchronous teardown: flush-close the socket and abort the
    /// background tasks. Safe to call on an already-dead connection.
    pub async fn shutdown(&self) {
        self.retire();
        self.discard_clean_incoming();
        self.pending.lock_safe().clear();
        // Never hold the writer mutex across a potentially stalled TLS
        // shutdown; cancellation or the timeout drops the write half.
        let writer = { self.writer.lock().await.take() };
        for task in [&self.read_task, &self.keepalive_task] {
            if let Some(handle) = task.lock().await.take() {
                handle.abort();
            }
        }
        if let Some(mut writer) = writer {
            let _ = tokio::time::timeout(self.operation_timeout, writer.shutdown()).await;
        }
    }
}

/// Register a packet id as awaiting a broker ack; the returned receiver
/// resolves once [`crate::client::io::handle_incoming`] sees the matching
/// PUBACK/PUBREC/PUBCOMP/SUBACK/UNSUBACK and calls [`resolve_pending`].
pub(super) fn register_pending(inner: &Arc<Inner>, id: u16) -> oneshot::Receiver<Packet> {
    let (tx, rx) = oneshot::channel();
    inner.pending.lock_safe().insert(id, tx);
    rx
}

/// Forget a [`register_pending`]ed id whose request never made it onto the
/// wire (or whose wait ended). Without this, every timed-out or failed
/// request would leave a dead entry in the map forever.
pub(super) fn forget_pending(inner: &Arc<Inner>, id: u16) {
    inner.pending.lock_safe().remove(&id);
}

/// Resolve a previously-[`register_pending`]ed packet id with the ack
/// packet that just arrived. A no-op if nothing is waiting on `id`
/// (e.g. a duplicate ack after we already timed out).
pub(super) fn resolve_pending(inner: &Arc<Inner>, id: u16, packet: Packet) {
    if let Some(tx) = inner.pending.lock_safe().remove(&id) {
        let _ = tx.send(packet);
    }
}

/// Await a [`register_pending`] receiver, applying the connection's
/// configured operation timeout. On timeout the pending entry is removed.
pub(super) async fn wait_for(
    inner: &Arc<Inner>,
    id: u16,
    rx: oneshot::Receiver<Packet>,
) -> MqttResult<Packet> {
    match tokio::time::timeout(inner.operation_timeout, rx).await {
        Ok(Ok(packet)) => Ok(packet),
        Ok(Err(_)) => Err(MqttError::Session(
            "connection closed while waiting for ack".into(),
        )),
        Err(_) => {
            forget_pending(inner, id);
            Err(MqttError::Timeout)
        }
    }
}

pub(super) fn unexpected(packet: &Packet) -> MqttError {
    MqttError::MalformedPacket(format!("unexpected packet while awaiting ack: {packet:?}"))
}

/// Hand a delivered message to the registered listener, if any. A panic in
/// the foreign callback is contained (see [`guard_callback`]) so it can't
/// kill the read loop.
pub(super) fn deliver(inner: &Arc<Inner>, message: MqttMessage) {
    if inner.listener.queue.is_enabled() {
        inner.listener.queue.push(message.clone());
    }
    if let Some(listener) = inner.take_listener() {
        guard_callback("on_message", || listener.on_message(message));
    }
}

/// Mark the connection dead, fail every in-flight request immediately
/// (rather than letting each wait out its full timeout), and notify the
/// listener — exactly once, however many of the read loop, the keep-alive
/// loop, and a failed write race to report the same loss.
pub(super) fn finish_disconnected(inner: &Arc<Inner>, reason: String) {
    let was_connected = inner.retire();
    report_disconnected(inner, was_connected, reason);
}

/// Finish reporting a retirement that was already performed under a writer lock.
pub(super) fn report_disconnected(inner: &Arc<Inner>, was_connected: bool, reason: String) {
    inner.discard_clean_incoming();
    // Dropping the senders wakes every `wait_for` with "connection closed".
    inner.pending.lock_safe().clear();
    if !was_connected {
        return;
    }
    *inner.listener.last_disconnect.lock_safe() = Some(reason.clone());
    if let Some(listener) = inner.take_listener() {
        guard_callback("on_disconnected", || listener.on_disconnected(reason));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::QoS;
    use std::sync::atomic::AtomicUsize;

    fn inner(timeout: Duration) -> (Arc<Inner>, ListenerSlot) {
        let (a, _b) = tokio::io::duplex(64);
        let transport: Box<dyn Transport> = Box::new(a);
        let (_r, w) = tokio::io::split(transport);
        let slot: ListenerSlot = Arc::default();
        (
            Arc::new(Inner::new(MqttVersion::V5, w, slot.clone(), timeout)),
            slot,
        )
    }

    #[derive(Default)]
    struct Recorder {
        messages: AtomicUsize,
        disconnects: Mutex<Vec<String>>,
    }
    impl MqttMessageListener for Recorder {
        fn on_message(&self, _: MqttMessage) {
            self.messages.fetch_add(1, Ordering::Relaxed);
        }
        fn on_disconnected(&self, reason: String) {
            self.disconnects.lock_safe().push(reason);
        }
    }

    fn message() -> MqttMessage {
        MqttMessage {
            topic: "t".into(),
            payload: vec![1],
            qos: QoS::AtMostOnce,
            retain: false,
        }
    }

    #[tokio::test]
    async fn packet_ids_are_nonzero_and_skip_in_flight() {
        let (inner, _) = inner(Duration::from_secs(1));
        inner.packet_ids.lock_safe().next = 2;
        let held = inner.reserve_packet_id().unwrap();
        assert_eq!(held.id(), 2);
        inner.packet_ids.lock_safe().next = 1;
        let ids: Vec<_> = (0..4).map(|_| inner.reserve_packet_id().unwrap()).collect();
        assert!(ids.iter().all(|id| id.id() != 0 && id.id() != 2));
    }

    #[tokio::test]
    async fn qos2_id_remains_reserved_between_pubrec_and_pubcomp() {
        let (inner, _) = inner(Duration::from_secs(1));
        let mut qos2 = inner.reserve_packet_id().unwrap();
        let id = qos2.id();
        let _rx = register_pending(&inner, id);
        resolve_pending(
            &inner,
            id,
            Packet::PubRec(crate::protocol::ack::SimpleAck::success(id)),
        );
        inner.packet_ids.lock_safe().next = id;
        let mut other = Vec::new();
        for _ in 1..u16::MAX {
            let lease = inner.reserve_packet_id().unwrap();
            assert_ne!(lease.id(), id, "QoS 2 ID must remain owned after PUBREC");
            other.push(lease);
        }
        assert!(
            matches!(inner.reserve_packet_id(), Err(MqttError::Session(message)) if message.contains("identifiers are in use"))
        );
        assert!(
            inner.is_connected(),
            "exhaustion must not retire the connection"
        );
        let pubcomp = register_pending(&inner, id);
        resolve_pending(
            &inner,
            id,
            Packet::PubComp(crate::protocol::ack::SimpleAck::success(id)),
        );
        assert!(matches!(
            wait_for(&inner, id, pubcomp).await,
            Ok(Packet::PubComp(_))
        ));
        qos2.complete();
        drop(qos2);
        assert_eq!(inner.reserve_packet_id().unwrap().id(), id);
    }

    #[tokio::test]
    async fn packet_ids_wrap_past_zero() {
        let (inner, _) = inner(Duration::from_secs(1));
        inner.packet_ids.lock_safe().next = u16::MAX;
        let last = inner.reserve_packet_id().unwrap();
        let first = inner.reserve_packet_id().unwrap();
        assert_eq!(last.id(), u16::MAX);
        assert_eq!(first.id(), 1, "0 is skipped on wrap");
    }

    #[tokio::test]
    async fn concurrent_packet_id_reservations_are_unique_across_wrap() {
        let (inner, _) = inner(Duration::from_secs(1));
        inner.packet_ids.lock_safe().next = u16::MAX - 4;
        let start = Arc::new(std::sync::Barrier::new(8));
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let inner = inner.clone();
                let start = start.clone();
                std::thread::spawn(move || {
                    start.wait();
                    (0..256)
                        .map(|_| inner.reserve_packet_id().unwrap())
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        let leases: Vec<_> = threads
            .into_iter()
            .flat_map(|thread| thread.join().unwrap())
            .collect();
        let unique: HashSet<_> = leases.iter().map(PacketId::id).collect();
        assert_eq!(unique.len(), 8 * 256);
        assert!(!unique.contains(&0));
    }

    #[tokio::test]
    async fn interrupted_operation_does_not_release_packet_id() {
        let (inner, _) = inner(Duration::from_secs(1));
        let lease = inner.reserve_packet_id().unwrap();
        let id = lease.id();
        drop(lease);
        inner.packet_ids.lock_safe().next = id;
        assert_ne!(inner.reserve_packet_id().unwrap().id(), id);
    }

    #[tokio::test]
    async fn resolve_completes_the_waiter() {
        let (inner, _) = inner(Duration::from_secs(1));
        let rx = register_pending(&inner, 7);
        resolve_pending(&inner, 7, Packet::PingResp);
        assert!(matches!(
            wait_for(&inner, 7, rx).await,
            Ok(Packet::PingResp)
        ));
        resolve_pending(&inner, 7, Packet::PingResp); // duplicate ack: no-op
    }

    #[tokio::test(start_paused = true)]
    async fn wait_times_out_and_forgets_the_id() {
        let (inner, _) = inner(Duration::from_millis(50));
        let rx = register_pending(&inner, 9);
        assert!(matches!(
            wait_for(&inner, 9, rx).await,
            Err(MqttError::Timeout)
        ));
        assert!(inner.pending.lock_safe().is_empty());
    }

    #[tokio::test]
    async fn disconnect_fails_waiters_and_notifies_exactly_once() {
        let (inner, slot) = inner(Duration::from_secs(5));
        let recorder = Arc::new(Recorder::default());
        *slot.listener.lock_safe() = Some(recorder.clone());
        let rx = register_pending(&inner, 3);

        finish_disconnected(&inner, "lost".into());
        finish_disconnected(&inner, "again".into());

        assert!(matches!(
            wait_for(&inner, 3, rx).await,
            Err(MqttError::Session(_))
        ));
        assert!(!inner.is_connected());
        assert_eq!(*recorder.disconnects.lock_safe(), ["lost"]);
        assert_eq!(slot.last_disconnect.lock_safe().as_deref(), Some("lost"));
    }

    #[tokio::test]
    async fn deliver_reaches_listener_and_pull_queue() {
        let (inner, slot) = inner(Duration::from_secs(1));
        let recorder = Arc::new(Recorder::default());
        *slot.listener.lock_safe() = Some(recorder.clone());
        slot.queue.enable(4);
        deliver(&inner, message());
        assert_eq!(recorder.messages.load(Ordering::Relaxed), 1);
        assert!(slot.queue.is_enabled());
    }

    #[tokio::test]
    async fn shutdown_now_defers_closure_if_writer_lock_is_held() {
        let (inner, _) = inner(Duration::from_secs(1));
        let held = inner.writer.lock().await;
        inner.shutdown_now();
        assert!(!inner.is_connected());
        drop(held);
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if inner.writer.lock().await.is_none() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("writer must close after lock release");
    }

    #[tokio::test]
    async fn shutdown_marks_disconnected_and_drops_writer() {
        let (inner, _) = inner(Duration::from_secs(1));
        inner.shutdown().await;
        assert!(!inner.is_connected());
        assert!(inner.writer.lock().await.is_none());
    }

    #[tokio::test]
    async fn idle_time_resets_on_touch() {
        let (inner, _) = inner(Duration::from_secs(1));
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(inner.idle_for() >= Duration::from_millis(20));
        inner.touch();
        assert!(inner.idle_for() < Duration::from_millis(20));
    }
}
