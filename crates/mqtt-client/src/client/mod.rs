//! Async, `tokio`-based MQTT client built on top of [`crate::protocol`].
//!
//! Exposed to foreign languages through UniFFI: [`MqttClient`] is a UniFFI
//! *Object* (reference-counted handle), its configuration/result types
//! (see `types`, re-exported below) are UniFFI *Records* (plain data classes), and incoming
//! messages are delivered through the [`MqttMessageListener`] *callback
//! interface* so Kotlin/Swift/Python/etc. code can subscribe without
//! polling.
//!
//! Internally split by responsibility:
//! - `types` (public re-exports below) — public data types, no logic.
//! - `inner` (private) — live-connection state (`Inner`) and the
//!   pending-ack/QoS-2-dedup bookkeeping built directly on it.
//! - `io` (private) — wire I/O: the background read loop, keep-alive
//!   loop, and packet encode/write helpers.
//!
//! This module itself holds only the public [`MqttClient`] API surface —
//! `new`/`connect`/`publish`/`subscribe`/`unsubscribe`/`disconnect` — which
//! reads as the client's actual protocol/session logic without I/O
//! plumbing or type definitions in the way.

mod inner;
mod io;
mod tls;
mod types;

pub use types::{
    ConnectOptions, ConnectResult, MqttAuthData, MqttAuthExchange, MqttAuthExchangeFactory,
    MqttAuthHandler, MqttAuthVerifier, MqttMessage, MqttMessageListener, SubscribeResult,
    TlsOptions, WillOptions,
};

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex as AsyncMutex;

use crate::error::{MqttError, MqttResult};
use crate::protocol::{
    QoS,
    ack::SimpleAck,
    packet::{AuthPacket, DisconnectPacket, Packet},
    properties::{Properties, Property},
    publish::PublishPacket,
    subscribe::{SubAckReasonCode, SubscribeFilter, SubscribePacket, UnsubscribePacket},
    topic::{is_valid_filter, is_valid_topic_name},
};
use crate::support::{LockExt, guard_callback};

use inner::{Delivery, IncomingSession, Inner, ListenerSlot, unexpected};
use io::{
    build_connect_packet, exchange, exchange_with_retry, keepalive_loop, read_loop,
    read_one_packet, send_packet,
};

/// Maximum extra attempts for MQTT 3.1.1 QoS 1/2 publish steps.
/// MQTT 5 forbids same-connection retransmission (MQTT-4.4.0-1).
const MAX_PUBLISH_RETRIES: u32 = 3;

/// How often the reconnect supervisor (see [`spawn_reconnect_supervisor`])
/// polls for a connection loss while otherwise idle.
const RECONNECT_POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Most AUTH challenges the client will answer before giving up on a broker
/// that never converges on CONNACK.
const MAX_AUTH_ROUNDS: u32 = 16;

/// MQTT 5.0 reason codes at or above this value are failures (§2.4).
const REASON_FAILURE_THRESHOLD: u8 = 0x80;

/// State shared between [`MqttClient`] and its background reconnect
/// supervisor task (when [`ConnectOptions::auto_reconnect`] is set). Split
/// out from `MqttClient` itself so the supervisor can hold a [`Weak`]
/// reference to it — a *strong* `Arc` would keep the whole client (and its
/// socket) alive forever even after the last real handle to it is dropped.
#[derive(Default)]
struct AuthHooks {
    handler: Option<Arc<dyn MqttAuthHandler>>,
    verifier: Option<Arc<dyn MqttAuthVerifier>>,
    exchange: Option<Arc<dyn MqttAuthExchange>>,
    factory: Option<Arc<dyn MqttAuthExchangeFactory>>,
}

/// Configuration is frozen atomically with the first admitted CONNECT.
#[derive(Default)]
struct SessionExpiry {
    seconds: Option<u32>,
    frozen: bool,
}

struct ClientShared {
    options: ConnectOptions,
    inner: AsyncMutex<Option<Arc<Inner>>>,
    /// Only admission is serialized; no state lock is held during handshake I/O.
    connecting: AtomicBool,
    /// Invalidates an uncommitted attempt when disconnect or drop wins.
    connection_generation: Mutex<Arc<()>>,
    session_expiry: Mutex<SessionExpiry>,
    connection_cancelled: tokio::sync::Notify,
    queued_auth: Arc<
        crate::decision_queue::DecisionQueue<
            crate::queued_auth::Request,
            crate::queued_auth::Response,
        >,
    >,
    next_auth_attempt: AtomicU64,
    /// The registered message listener. One slot shared with every `Inner`
    /// this client ever creates, so registering it never races with
    /// `connect()` and it survives reconnects.
    delivery: ListenerSlot,
    /// Bounded inbound QoS 2 state preserved only across a resumed session.
    incoming_qos2: Arc<Mutex<IncomingSession>>,
    outbound_qos: Arc<Mutex<OutboundSession>>,
    /// Topic filters this client is currently subscribed to, tracked
    /// client-side (the broker doesn't tell us this) so the reconnect
    /// supervisor can replay them after re-establishing the connection.
    /// QoS is what was originally requested, not necessarily what was
    /// granted.
    subscriptions: Mutex<HashMap<String, QoS>>,
    /// Both hooks are snapshotted together at the start of each handshake.
    auth_hooks: Mutex<AuthHooks>,
    /// A timed-out foreign callback retains its slot until it actually returns.
    auth_callback_slot: Arc<tokio::sync::Semaphore>,
    /// A legacy static initial-data value must never be written twice.
    legacy_initial_used: AtomicBool,
    /// Set by `disconnect()` so the reconnect supervisor (if running)
    /// knows this loss was deliberate and should stop instead of
    /// reconnecting.
    user_disconnected: AtomicBool,
    /// `true` while a reconnect supervisor task is alive, so repeated
    /// `connect()` calls never stack up duplicate supervisors.
    supervisor_running: AtomicBool,
    /// Automatic reconnect stopped on an unsafe inbound-session resume.
    /// Reset only by a successful explicit connect, under the generation gate.
    reconnect_terminal: AtomicBool,
}

impl ClientShared {
    async fn connected_inner(&self) -> MqttResult<Arc<Inner>> {
        let guard = self.inner.lock().await;
        match guard.as_ref() {
            Some(inner) if inner.is_connected() => Ok(inner.clone()),
            _ => Err(MqttError::NotConnected),
        }
    }

    async fn is_live(&self) -> bool {
        self.inner
            .lock()
            .await
            .as_ref()
            .is_some_and(|i| i.is_connected())
    }
}

/// Outbound exchanges cannot be replayed by this client after reconnect.
#[derive(Default)]
struct OutboundSession {
    generation: Arc<()>,
    in_flight: usize,
    uncertain: bool,
}

/// Fence a connection if an MQTT 5 QoS publish does not reach a terminal ACK.
struct OutboundPublish {
    state: Arc<Mutex<OutboundSession>>,
    inner: Arc<Inner>,
    complete: bool,
}
impl OutboundPublish {
    fn begin(shared: &ClientShared, inner: &Arc<Inner>) -> MqttResult<Self> {
        // Serialize admission with reconnect admission. A publish that won
        // this gate is counted before reconnect can inspect old work; one
        // that loses must not write through an old, captured Inner.
        let _generation = shared.connection_generation.lock_safe();
        let mut state = shared.outbound_qos.lock_safe();
        if shared.connecting.load(Ordering::Acquire)
            || !inner.is_connected()
            || !Arc::ptr_eq(&state.generation, &inner.incoming_generation)
        {
            return Err(MqttError::NotConnected);
        }
        state.in_flight += 1;
        Ok(Self {
            state: shared.outbound_qos.clone(),
            inner: inner.clone(),
            // Until the first PUBLISH write can begin, cancellation cannot
            // have left a broker-visible QoS exchange.
            complete: true,
        })
    }
    fn mark_uncertain(&mut self) {
        self.complete = false;
    }
    fn complete(&mut self) {
        self.complete = true;
    }
}
impl Drop for OutboundPublish {
    fn drop(&mut self) {
        {
            let mut state = self.state.lock_safe();
            if Arc::ptr_eq(&state.generation, &self.inner.incoming_generation) {
                state.in_flight -= 1;
                if !self.complete {
                    state.uncertain = true;
                }
            }
        }
        if !self.complete {
            inner::finish_disconnected(
                &self.inner,
                "outbound QoS publish outcome is uncertain".into(),
            );
            self.inner.shutdown_now();
        }
    }
}

/// A connected (or not-yet-connected) MQTT client instance.
///
/// One `MqttClient` corresponds to one broker connection / MQTT session.
/// Create it with [`MqttClient::new`], call [`MqttClient::connect`], then
/// use [`MqttClient::publish`] / [`MqttClient::subscribe`] /
/// [`MqttClient::unsubscribe`]. Call [`MqttClient::disconnect`] (or simply
/// drop it) to close the connection.
#[derive(uniffi::Object)]
pub struct MqttClient {
    shared: Arc<ClientShared>,
}

// Manual: the shared state holds listeners and handlers that are not Debug.
impl std::fmt::Debug for MqttClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MqttClient").finish_non_exhaustive()
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl MqttClient {
    /// Create a new client from `options`. Does not connect yet.
    #[uniffi::constructor]
    pub fn new(options: ConnectOptions) -> Self {
        MqttClient {
            shared: Arc::new(ClientShared {
                options,
                inner: AsyncMutex::new(None),
                connecting: AtomicBool::new(false),
                connection_generation: Mutex::new(Arc::new(())),
                session_expiry: Mutex::new(SessionExpiry::default()),
                connection_cancelled: tokio::sync::Notify::new(),
                queued_auth: Arc::new(crate::decision_queue::DecisionQueue::default()),
                next_auth_attempt: AtomicU64::new(0),
                delivery: Arc::new(Delivery::default()),
                incoming_qos2: Arc::new(Mutex::new(IncomingSession::default())),
                outbound_qos: Arc::new(Mutex::new(OutboundSession::default())),
                subscriptions: Mutex::new(HashMap::new()),
                auth_hooks: Mutex::new(AuthHooks::default()),
                auth_callback_slot: Arc::new(tokio::sync::Semaphore::new(1)),
                legacy_initial_used: AtomicBool::new(false),
                user_disconnected: AtomicBool::new(false),
                supervisor_running: AtomicBool::new(false),
                reconnect_terminal: AtomicBool::new(false),
            }),
        }
    }

    /// Set the MQTT 5 Session Expiry Interval in seconds before the first
    /// connection attempt. `None` omits the property (MQTT defaults to zero);
    /// `Some(0)` explicitly requests expiry on disconnect; `u32::MAX` requests
    /// no expiry. This value is fixed for all reconnects. A nonzero interval is
    /// needed to retain a session after a network loss; Clean Start alone does
    /// not request persistence. The server may choose a different interval.
    ///
    /// MQTT 3.1.1 cannot encode this property: `Some` is rejected. Once a
    /// connection attempt is admitted, the setting cannot be changed.
    pub fn set_session_expiry_interval(&self, seconds: Option<u32>) -> MqttResult<()> {
        if seconds.is_some() && !self.shared.options.version.is_v5() {
            return Err(MqttError::Protocol(
                "session expiry interval requires MQTT 5".into(),
            ));
        }
        let _generation = self.shared.connection_generation.lock_safe();
        let mut expiry = self.shared.session_expiry.lock_safe();
        if expiry.frozen {
            return Err(MqttError::Session(
                "session expiry is fixed after the first connection attempt".into(),
            ));
        }
        expiry.seconds = seconds;
        Ok(())
    }

    /// Register (or replace) the listener that receives incoming messages
    /// and disconnect notifications. Safe to call before or after connect.
    pub fn set_message_listener(&self, listener: Arc<dyn MqttMessageListener>) {
        *self.shared.delivery.listener.lock_safe() = Some(listener);
    }

    /// Register the handler that answers the broker's authentication
    /// challenges when [`ConnectOptions::auth_method`] is set (MQTT 5.0
    /// enhanced authentication). Selects legacy callback mode, clearing any
    /// exchange for future attempts. Must be set before `connect()`.
    pub fn set_auth_handler(&self, handler: Arc<dyn MqttAuthHandler>) {
        let old = {
            let mut hooks = self.shared.auth_hooks.lock_safe();
            (
                hooks.handler.replace(handler),
                hooks.exchange.take(),
                hooks.factory.take(),
            )
        };
        drop(old);
    }

    /// Register the final-data verifier for legacy enhanced authentication,
    /// selecting legacy mode and clearing any exchange for future attempts.
    /// Handler and verifier are snapshotted together at each handshake; changes
    /// during a handshake apply later. To replace both without an intermediate
    /// combination being observed, use [`Self::set_enhanced_auth_callbacks`].
    pub fn set_auth_verifier(&self, verifier: Arc<dyn MqttAuthVerifier>) {
        let old = {
            let mut hooks = self.shared.auth_hooks.lock_safe();
            (
                hooks.verifier.replace(verifier),
                hooks.exchange.take(),
                hooks.factory.take(),
            )
        };
        drop(old);
    }

    /// Atomically select legacy mode and replace both callbacks for later
    /// handshakes. Existing handshakes keep their already-snapshotted pair.
    pub fn set_enhanced_auth_callbacks(
        &self,
        handler: Arc<dyn MqttAuthHandler>,
        verifier: Arc<dyn MqttAuthVerifier>,
    ) {
        let old = {
            let mut hooks = self.shared.auth_hooks.lock_safe();
            (
                hooks.handler.replace(handler),
                hooks.verifier.replace(verifier),
                hooks.exchange.take(),
                hooks.factory.take(),
            )
        };
        drop(old);
    }

    /// Atomically install one presence-aware enhanced-auth exchange, reused
    /// across this client's attempts, replacing other auth callbacks for future
    /// handshakes. Its `initial` must reset state on each attempt. Do not share
    /// a stateful instance across clients; prefer a per-attempt factory.
    /// Requires `ConnectOptions.auth_data` to be absent: initial data comes
    /// from the exchange. A handshake already in progress keeps its snapshot.
    /// Calling a legacy auth setter later selects legacy mode again.
    pub fn set_auth_exchange(&self, exchange: Arc<dyn MqttAuthExchange>) {
        let old = {
            let mut hooks = self.shared.auth_hooks.lock_safe();
            (
                hooks.exchange.replace(exchange),
                hooks.handler.take(),
                hooks.verifier.take(),
                hooks.factory.take(),
            )
        };
        drop(old);
    }

    /// Atomically install an exchange factory for subsequent handshakes,
    /// replacing any direct exchange or legacy callbacks. The factory must
    /// return a fresh, independent exchange for every attempt. Its output is
    /// snapshotted for the entire handshake. Static `auth_data` is incompatible.
    pub fn set_auth_exchange_factory(&self, factory: Arc<dyn MqttAuthExchangeFactory>) {
        let old = {
            let mut hooks = self.shared.auth_hooks.lock_safe();
            (
                hooks.factory.replace(factory),
                hooks.exchange.take(),
                hooks.handler.take(),
                hooks.verifier.take(),
            )
        };
        drop(old);
    }

    /// Pull-style alternative to [`set_message_listener`](Self::set_message_listener)
    /// for runtimes that can't receive callbacks from Rust threads (Dart,
    /// Haskell): keep up to `capacity` incoming messages for
    /// [`next_message`](Self::next_message). `0` turns the queue off. When it
    /// fills up the oldest message is dropped. May be combined with a listener.
    pub fn enable_message_queue(&self, capacity: u32) {
        self.shared.delivery.queue.enable(capacity as usize);
    }

    /// The next queued incoming message, waiting up to `timeout_ms`
    /// milliseconds for one; `None` if none arrived. Requires
    /// [`enable_message_queue`](Self::enable_message_queue).
    pub async fn next_message(&self, timeout_ms: u32) -> Option<MqttMessage> {
        self.shared
            .delivery
            .queue
            .next(Duration::from_millis(u64::from(timeout_ms)))
            .await
    }

    /// Incoming messages the pull queue has discarded without delivering
    /// them, since this client was created or
    /// [`take_dropped_messages`](Self::take_dropped_messages) was last called.
    ///
    /// Counts both kinds of pull-queue loss: the oldest message displaced when
    /// [`enable_message_queue`](Self::enable_message_queue)'s capacity is full,
    /// and messages removed by a later `enable_message_queue` that shrinks the
    /// capacity or sets it to `0`. Messages delivered to a
    /// [`set_message_listener`](Self::set_message_listener) while the queue is
    /// disabled are not counted, because the queue never accepted them. The
    /// count is per client, survives connect, disconnect and reconnect, and
    /// only tells you that a slow consumer lost messages — it does not identify
    /// them.
    pub fn dropped_messages(&self) -> u64 {
        self.shared.delivery.queue.dropped()
    }

    /// Read [`dropped_messages`](Self::dropped_messages) and reset it to zero.
    /// Queued messages, the queue capacity and the connection are unaffected.
    pub fn take_dropped_messages(&self) -> u64 {
        self.shared.delivery.queue.take_dropped()
    }

    /// Why the most recent connection was lost (`None` if it never was) —
    /// the pull-style twin of `MqttMessageListener::on_disconnected`. Also
    /// reports a terminal automatic-reconnect refusal when an inbound QoS 2
    /// session cannot safely be resumed.
    pub fn last_disconnect_reason(&self) -> Option<String> {
        self.shared.delivery.last_disconnect.lock_safe().clone()
    }

    /// Open the TCP connection and complete the CONNECT/CONNACK handshake.
    /// Safe to call again after a connection loss (including one this
    /// client is still in the middle of auto-reconnecting from). Only one
    /// handshake may be in flight: a concurrent call returns an error rather
    /// than waiting. Disconnect invalidates an uncommitted attempt.
    ///
    /// If [`ConnectOptions::auto_reconnect`] is set, a background
    /// supervisor is started (once) that automatically re-runs this same
    /// handshake — with exponential backoff — after any *unexpected*
    /// connection loss (i.e. not caused by [`Self::disconnect`]), then
    /// replays every topic this client is currently subscribed to. Automatic
    /// reconnect stops if a resumed inbound QoS 2 session is uncertain. An
    /// explicit `connect()` may recover if the broker confirms a fresh session;
    /// otherwise create a new clean-start client, explicitly abandoning the
    /// old client's held messages and subscription bookkeeping.
    pub async fn connect(&self) -> MqttResult<ConnectResult> {
        self.shared.options.validate()?;
        let result = connect_once(&self.shared, true).await?;
        if self.shared.options.auto_reconnect {
            spawn_reconnect_supervisor(&self.shared);
        }
        Ok(result)
    }

    /// `true` once [`connect`](Self::connect) has succeeded and the
    /// connection has not since been lost or closed.
    pub fn is_connected(&self) -> bool {
        match self.shared.inner.try_lock() {
            Ok(guard) => guard.as_ref().is_some_and(|i| i.is_connected()),
            Err(_) => false,
        }
    }

    /// Publish `payload` to `topic`. Resolves once the broker has
    /// acknowledged the message (QoS 1: PUBACK; QoS 2: full four-part
    /// handshake). Resolves immediately for QoS 0.
    ///
    /// For MQTT 5, QoS 1/2 steps are not retransmitted on an active
    /// connection. A timeout, cancellation, connection loss, or unexpected
    /// acknowledgement leaves the publish outcome uncertain and retires the
    /// connection. This client cannot replay outbound exchanges after a
    /// reconnect: it refuses a resumed session while an exchange is uncertain.
    /// A verified fresh session permits new operations but does not determine
    /// whether the old publish was delivered. With MQTT 3.1.1 an unacked step
    /// is retried up to three times before [`MqttError::Timeout`].
    ///
    /// Dropping the future before the first PUBLISH write can begin releases
    /// its packet identifier and leaves the connection usable. Once a write
    /// may have started, the identifier stays reserved so a late
    /// acknowledgement cannot reach another operation, and an MQTT 5
    /// connection is retired because the outcome is unknown.
    ///
    /// A topic containing wildcards (`+`, `#`) or that is empty is
    /// rejected locally with [`MqttError::Protocol`] (a broker would drop
    /// the whole connection for it). An MQTT 5.0 broker that answers with a
    /// failure reason code (e.g. "not authorized") surfaces as
    /// [`MqttError::Session`] instead of being reported as success.
    pub async fn publish(
        &self,
        topic: String,
        payload: Vec<u8>,
        qos: QoS,
        retain: bool,
    ) -> MqttResult<()> {
        if !is_valid_topic_name(&topic) {
            return Err(MqttError::Protocol(format!(
                "invalid topic name {topic:?}: must be non-empty and contain no wildcards"
            )));
        }
        let inner = self.shared.connected_inner().await?;
        let payload = Bytes::from(payload);
        let publish = |packet_id: Option<u16>, dup: bool| {
            Packet::Publish(PublishPacket {
                dup,
                qos,
                retain,
                topic: topic.clone(),
                packet_id,
                payload: payload.clone(),
                properties: Properties::new(),
            })
        };

        let mut outbound = if inner.version.is_v5() && qos != QoS::AtMostOnce {
            Some(OutboundPublish::begin(&self.shared, &inner)?)
        } else {
            None
        };
        let retries = if inner.version.is_v5() {
            0
        } else {
            MAX_PUBLISH_RETRIES
        };
        let mut packet_id = if qos != QoS::AtMostOnce {
            match inner.reserve_packet_id() {
                Ok(mut id) => {
                    // No wire attempt yet: cancellation or encode failure
                    // may release this reservation without fencing.
                    id.complete();
                    Some(id)
                }
                Err(error) => {
                    // No packet was attempted; exhaustion must not fence an
                    // otherwise healthy MQTT 5 connection.
                    if let Some(guard) = &mut outbound {
                        guard.complete();
                    }
                    return Err(error);
                }
            }
        } else {
            None
        };
        match qos {
            QoS::AtMostOnce => send_packet(&inner, &publish(None, false)).await,
            QoS::AtLeastOnce => {
                let id = packet_id.as_ref().expect("QoS 1 requires packet id").id();
                let ack = exchange_with_retry(
                    &inner,
                    id,
                    retries,
                    |dup| publish(Some(id), dup),
                    || {
                        packet_id
                            .as_mut()
                            .expect("QoS 1 requires packet id")
                            .mark_uncertain();
                        if let Some(guard) = &mut outbound {
                            guard.mark_uncertain();
                        }
                    },
                )
                .await?;
                match ack {
                    Packet::PubAck(ack) => {
                        if let Some(id) = &mut packet_id {
                            id.complete();
                        }
                        if let Some(guard) = &mut outbound {
                            guard.complete();
                        }
                        check_reason("PUBLISH", ack.reason_code)
                    }
                    other => Err(unexpected(&other)),
                }
            }
            QoS::ExactlyOnce => {
                let id = packet_id.as_ref().expect("QoS 2 requires packet id").id();
                // Step 1: PUBLISH -> PUBREC.
                let rec = exchange_with_retry(
                    &inner,
                    id,
                    retries,
                    |dup| publish(Some(id), dup),
                    || {
                        packet_id
                            .as_mut()
                            .expect("QoS 2 requires packet id")
                            .mark_uncertain();
                        if let Some(guard) = &mut outbound {
                            guard.mark_uncertain();
                        }
                    },
                )
                .await?;
                match rec {
                    Packet::PubRec(ack) => {
                        if ack.reason_code >= REASON_FAILURE_THRESHOLD {
                            if let Some(id) = &mut packet_id {
                                id.complete();
                            }
                            if let Some(guard) = &mut outbound {
                                guard.complete();
                            }
                        }
                        check_reason("PUBLISH", ack.reason_code)?
                    }
                    other => return Err(unexpected(&other)),
                }
                // Step 2: PUBREL -> PUBCOMP. MQTT 5 does not resend
                // PUBREL on the active connection (MQTT-4.4.0-1).
                let comp = exchange_with_retry(
                    &inner,
                    id,
                    retries,
                    |_| Packet::PubRel(SimpleAck::success(id)),
                    || {},
                )
                .await?;
                match comp {
                    Packet::PubComp(ack) => {
                        if let Some(id) = &mut packet_id {
                            id.complete();
                        }
                        if let Some(guard) = &mut outbound {
                            guard.complete();
                        }
                        check_reason("PUBREL", ack.reason_code)
                    }
                    other => Err(unexpected(&other)),
                }
            }
        }
    }

    /// Subscribe to `topic_filter` requesting at most `qos`. Returns the
    /// reason/return code the broker granted.
    ///
    /// Recorded in this client's own subscription bookkeeping so
    /// [`ConnectOptions::auto_reconnect`] can replay it after a reconnect
    /// — the broker has no way to tell a resumed client what it was
    /// subscribed to beyond what the resumed session already covers.
    /// MQTT 5 requires a nonzero session expiry interval for persistence
    /// after disconnect; `clean_start = false` alone only requests resumption.
    pub async fn subscribe(&self, topic_filter: String, qos: QoS) -> MqttResult<SubscribeResult> {
        if !is_valid_filter(&topic_filter) {
            return Err(MqttError::Protocol(format!(
                "invalid topic filter {topic_filter:?}"
            )));
        }
        let inner = self.shared.connected_inner().await?;
        let response = exchange(&inner, |id| subscribe_packet(id, &topic_filter, qos)).await?;
        match response {
            Packet::SubAck(ack) => {
                let code = ack
                    .reason_codes
                    .first()
                    .copied()
                    .unwrap_or(SubAckReasonCode::FAILURE);
                if code.0 < REASON_FAILURE_THRESHOLD {
                    self.shared
                        .subscriptions
                        .lock_safe()
                        .insert(topic_filter, qos);
                }
                Ok(SubscribeResult {
                    reason_code: code.0,
                })
            }
            other => Err(unexpected(&other)),
        }
    }

    /// Unsubscribe from `topic_filter`.
    pub async fn unsubscribe(&self, topic_filter: String) -> MqttResult<()> {
        if !is_valid_filter(&topic_filter) {
            return Err(MqttError::Protocol(format!(
                "invalid topic filter {topic_filter:?}"
            )));
        }
        let inner = self.shared.connected_inner().await?;
        let response = exchange(&inner, |id| {
            Packet::Unsubscribe(UnsubscribePacket {
                packet_id: id,
                topic_filters: vec![topic_filter.clone()],
                properties: Properties::new(),
            })
        })
        .await?;
        match response {
            Packet::UnsubAck(ack) => {
                if inner.version.is_v5() {
                    let [reason] = ack.reason_codes.as_slice() else {
                        return Err(MqttError::MalformedPacket(
                            "UNSUBACK must contain exactly one reason code".into(),
                        ));
                    };
                    if !matches!(*reason, 0x00 | 0x11) {
                        return Err(MqttError::Session(format!(
                            "UNSUBSCRIBE rejected by broker: reason code 0x{reason:02X}"
                        )));
                    }
                }
                self.shared.subscriptions.lock_safe().remove(&topic_filter);
                Ok(())
            }
            other => Err(unexpected(&other)),
        }
    }

    /// Gracefully disconnect: sends a DISCONNECT packet, stops background
    /// tasks, and closes the socket. Safe to call multiple times. Also
    /// stops the [`ConnectOptions::auto_reconnect`] supervisor, if one is
    /// running — this is a deliberate disconnect, not a connection loss to
    /// recover from.
    pub async fn disconnect(&self) -> MqttResult<()> {
        {
            let mut generation = self.shared.connection_generation.lock_safe();
            self.shared.user_disconnected.store(true, Ordering::Relaxed);
            self.shared.queued_auth.invalidate();
            *generation = Arc::new(());
        }
        self.shared.connection_cancelled.notify_waiters();
        // Keep the old inner reachable until shutdown completes. If this
        // future is cancelled, a later disconnect or Drop can finish teardown.
        // Never hold the state mutex over send_packet: an error can invoke a
        // foreign disconnect listener which may re-enter this client.
        let Some(inner) = self.shared.inner.lock().await.as_ref().cloned() else {
            return Ok(());
        };
        if inner.is_connected() {
            let disconnect = Packet::Disconnect(DisconnectPacket::normal());
            let _ = send_packet(&inner, &disconnect).await;
        }
        inner.shutdown().await;
        let mut guard = self.shared.inner.lock().await;
        if guard
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, &inner))
        {
            guard.take();
        }
        Ok(())
    }
}

// Native-only, not yet exposed to UniFFI. Queue mode overrides callback mode;
// changing it fences any in-flight handshake. Consumer-owned request copies
// and pre-admission parsing are excluded from logical reservation accounting.
impl MqttClient {
    #[doc(hidden)]
    pub fn configure_queued_enhanced_auth(&self, enabled: bool) {
        {
            let mut generation = self.shared.connection_generation.lock_safe();
            self.shared.queued_auth.configure(usize::from(enabled));
            *generation = Arc::new(());
        }
        self.shared.connection_cancelled.notify_waiters();
    }

    #[doc(hidden)]
    pub async fn next_queued_enhanced_auth(
        &self,
        timeout_ms: u32,
    ) -> Option<(u64, crate::queued_auth::Request)> {
        self.shared
            .queued_auth
            .next(Duration::from_millis(u64::from(timeout_ms)))
            .await
    }

    #[doc(hidden)]
    pub fn resolve_queued_enhanced_auth(
        &self,
        id: u64,
        response: crate::queued_auth::Response,
    ) -> bool {
        let len = response.data.as_ref().map_or(0, Vec::len);
        let capacity = response.data.as_ref().map_or(0, Vec::capacity);
        if len > u16::MAX as usize || capacity > u16::MAX as usize {
            return false;
        }
        let charge = capacity.saturating_add(std::mem::size_of::<crate::queued_auth::Response>());
        self.shared.queued_auth.resolve(id, response, charge)
    }
}

/// Best-effort, synchronous teardown for when an `MqttClient` is simply
/// dropped rather than explicitly [`disconnect`](MqttClient::disconnect)ed
/// (e.g. to simulate a crashed client, or because a caller forgot to call
/// `disconnect()`). Without this, the background read/keep-alive tasks
/// each hold their own `Arc<Inner>` clone — including the socket halves —
/// so dropping the `MqttClient` alone would leak both the connection and
/// the tasks forever instead of closing the socket. This deliberately does
/// *not* send an MQTT DISCONNECT packet, so the broker sees an ungraceful
/// loss (as it would for a real crash) and publishes this connection's
/// Last Will, if one was configured.
///
/// The reconnect supervisor (if any) only holds a [`Weak`] reference to
/// `ClientShared`, so it doesn't need any explicit handling here — once
/// this is the last strong `Arc<ClientShared>`, dropping it means the
/// supervisor's next `Weak::upgrade()` simply fails and it exits.
impl Drop for MqttClient {
    fn drop(&mut self) {
        {
            let mut generation = self.shared.connection_generation.lock_safe();
            self.shared.user_disconnected.store(true, Ordering::Relaxed);
            self.shared.queued_auth.invalidate();
            *generation = Arc::new(());
        }
        self.shared.connection_cancelled.notify_waiters();
        let Ok(mut guard) = self.shared.inner.try_lock() else {
            return;
        };
        if let Some(inner) = guard.take() {
            inner.shutdown_now();
        }
    }
}

// The last client handle can be dropped while a supervisor holds `inner`
// during a cancellable replacement. Its nonblocking Drop then cannot take the
// old connection. Once all users of the shared state are gone, get_mut does
// not need the async mutex and closes that last teardown gap. In particular,
// aborting the read loop breaks its Arc<Inner> ownership cycle.
impl Drop for ClientShared {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.get_mut().take() {
            inner.shutdown_now();
        }
    }
}

/// `Ok` unless an MQTT 5.0 ack carries a failure reason code.
fn check_reason(what: &str, reason_code: u8) -> MqttResult<()> {
    if reason_code >= REASON_FAILURE_THRESHOLD {
        Err(MqttError::Session(format!(
            "{what} rejected by broker: reason code 0x{reason_code:02X}"
        )))
    } else {
        Ok(())
    }
}

fn subscribe_packet(packet_id: u16, topic_filter: &str, qos: QoS) -> Packet {
    Packet::Subscribe(SubscribePacket {
        packet_id,
        filters: vec![SubscribeFilter::new(topic_filter.to_string(), qos)],
        properties: Properties::new(),
    })
}

/// Fence the previous reader before attempting CONNECT. If the outcome is
/// ambiguous, retain held payloads but mark their broker-session identity
/// uncertain so a later resumed CONNACK cannot silently accept stale IDs.
struct IncomingHandshake {
    session: Arc<Mutex<IncomingSession>>,
    generation: Arc<()>,
    activated: bool,
    rejected: bool,
}

impl IncomingHandshake {
    fn begin(session: &Arc<Mutex<IncomingSession>>) -> Self {
        let generation = Arc::new(());
        session.lock_safe().generation = generation.clone();
        Self {
            session: session.clone(),
            generation,
            activated: false,
            rejected: false,
        }
    }

    fn is_uncertain(&self) -> bool {
        let session = self.session.lock_safe();
        Arc::ptr_eq(&session.generation, &self.generation) && session.uncertain
    }
}

impl Drop for IncomingHandshake {
    fn drop(&mut self) {
        if !self.activated && !self.rejected {
            let mut session = self.session.lock_safe();
            if Arc::ptr_eq(&session.generation, &self.generation) && !session.held.is_empty() {
                session.uncertain = true;
            }
        }
    }
}

/// The actual connect handshake, shared between [`MqttClient::connect`]
/// and the reconnect supervisor (which calls this again after a loss).
/// Allows reconnecting over a dead-but-still-present `Inner` (not just a
/// completely fresh client) — without this, a client could never be
/// reconnected at all once its first connection dropped, auto-reconnect
/// or not.
async fn connect_once(shared: &Arc<ClientShared>, manual: bool) -> MqttResult<ConnectResult> {
    // Admit under the lifecycle gate. The manual lifecycle transition below
    // uses this generation token, so a rejected or superseded attempt never
    // undoes a deliberate disconnect; a supervisor attempt never clears it.
    let (generation, expiry) = {
        let generation = shared.connection_generation.lock_safe();
        if shared.connecting.swap(true, Ordering::AcqRel) {
            return Err(MqttError::ConnectionRefused(
                "connection attempt already in progress".into(),
            ));
        }
        if !manual
            && (shared.user_disconnected.load(Ordering::Relaxed)
                || shared.reconnect_terminal.load(Ordering::Acquire))
        {
            shared.connecting.store(false, Ordering::Release);
            return Err(MqttError::ConnectionRefused(
                "connection attempt cancelled".into(),
            ));
        }
        let mut expiry = shared.session_expiry.lock_safe();
        expiry.frozen = true;
        (generation.clone(), expiry.seconds)
    };
    struct Attempt<'a>(&'a AtomicBool);
    impl Drop for Attempt<'_> {
        fn drop(&mut self) {
            self.0.store(false, Ordering::Release);
        }
    }
    let _attempt = Attempt(&shared.connecting);
    {
        let guard = shared.inner.lock().await;
        if guard.as_ref().is_some_and(|i| i.is_connected()) {
            return Err(MqttError::AlreadyConnected);
        }
        // If a disconnect won after admission, it must not be undone. A
        // manual attempt re-enables reconnect only after proving it can start.
        let current = shared.connection_generation.lock_safe();
        if !Arc::ptr_eq(&generation, &current) {
            return Err(MqttError::ConnectionRefused(
                "connection attempt cancelled".into(),
            ));
        }
        if manual {
            shared.user_disconnected.store(false, Ordering::Relaxed);
        } else if shared.user_disconnected.load(Ordering::Relaxed)
            || shared.reconnect_terminal.load(Ordering::Acquire)
        {
            return Err(MqttError::ConnectionRefused(
                "connection attempt cancelled".into(),
            ));
        }
    }

    // Retire old I/O before a CONNECT can replace its broker session.
    // Keep it reachable if this await is cancelled.
    let retire_before_connect = {
        let outbound = shared.outbound_qos.lock_safe();
        shared.options.version.is_v5() && (outbound.uncertain || outbound.in_flight != 0)
    };
    if retire_before_connect {
        let guard = shared.inner.lock().await;
        if let Some(old) = guard.as_ref() {
            old.shutdown().await;
        }
    }

    let queued_ticket = shared
        .options
        .auth_method
        .as_ref()
        .and_then(|_| shared.queued_auth.ticket());
    let queued_deadline = queued_ticket
        .as_ref()
        .map(|_| tokio::time::Instant::now() + Duration::from_secs(30));
    let handshake = async {
        let options = &shared.options;
        let (auth_handler, auth_verifier, direct_exchange, auth_factory) = {
            let hooks = shared.auth_hooks.lock_safe();
            (
                hooks.handler.clone(),
                hooks.verifier.clone(),
                hooks.exchange.clone(),
                hooks.factory.clone(),
            )
        };
        let has_exchange =
            direct_exchange.is_some() || auth_factory.is_some() || queued_ticket.is_some();
        if options.auth_method.is_some() && options.auto_reconnect && !has_exchange {
            return Err(MqttError::Protocol(
                "enhanced-auth auto-reconnect requires MqttAuthExchange per-attempt initial data"
                    .into(),
            ));
        }
        if has_exchange && options.auth_data.is_some() {
            return Err(MqttError::Protocol(
                "static auth_data cannot be combined with MqttAuthExchange".into(),
            ));
        }
        if !has_exchange
            && options.auth_data.is_some()
            && shared.legacy_initial_used.load(Ordering::Acquire)
        {
            return Err(MqttError::Protocol(
            "static enhanced-auth initial data is single-use; create a new client with fresh options".into(),
        ));
        }
        if options.auth_method.is_some() && auth_verifier.is_none() && !has_exchange {
            return Err(MqttError::ConnectionRefused(
                "enhanced authentication requires an MqttAuthVerifier".into(),
            ));
        }
        let auth_exchange = if queued_ticket.is_some() {
            None
        } else if let (Some(method), Some(factory)) = (&options.auth_method, auth_factory) {
            let method = method.clone();
            Some(
                run_auth_callback(shared, "auth_exchange_factory", move || {
                    factory.create(method)
                })
                .await?
                .ok_or_else(|| {
                    MqttError::ConnectionRefused("authentication exchange factory refused".into())
                })?,
            )
        } else {
            direct_exchange
        };
        let queued_attempt = if let Some(ticket) = queued_ticket {
            let id = next_queued_attempt(&shared.next_auth_attempt).ok_or_else(|| {
                MqttError::ConnectionRefused("queued authentication attempt IDs exhausted".into())
            })?;
            Some((ticket, id))
        } else {
            None
        };
        let queued_base = if queued_attempt.is_some() {
            queued_retained_base(options)
        } else {
            0
        };
        let _queued_lease = if let Some((ticket, _)) = &queued_attempt {
            let charge = queued_base.saturating_add(crate::queued_auth::frame_reservation());
            Some(
                shared
                    .queued_auth
                    .reserve_attempt(ticket, charge)
                    .ok_or_else(|| {
                        MqttError::ConnectionRefused(
                            "queued authentication capacity or bytes exhausted".into(),
                        )
                    })?,
            )
        } else {
            None
        };
        let mut connect_packet = build_connect_packet(options, expiry);
        if let (Some(method), Some((ticket, attempt_id))) = (&options.auth_method, &queued_attempt)
        {
            let answer = ask_queued_auth(
                shared,
                ticket,
                *attempt_id,
                crate::queued_auth::Phase::Initial,
                method,
                None,
                0,
            )
            .await?;
            if let Some(data) = answer.data {
                connect_packet
                    .properties
                    .push(Property::AuthenticationData(Bytes::from(data)));
            }
        } else if let (Some(method), Some(exchange)) = (&options.auth_method, &auth_exchange) {
            let callback_method = method.clone();
            let exchange = exchange.clone();
            let initial = run_auth_callback(shared, "auth_initial", move || {
                exchange.initial(callback_method)
            })
            .await?
            .ok_or_else(|| {
                MqttError::ConnectionRefused("authentication aborted by the client".into())
            })?;
            if let Some(data) = initial.data {
                connect_packet
                    .properties
                    .push(Property::AuthenticationData(Bytes::from(data)));
            }
        }
        let connect_timeout = options.connect_timeout();
        let max_packet_size = options.max_packet_size();
        let stream: Box<dyn tls::Transport> =
            tokio::time::timeout(connect_timeout, tls::connect_transport(options))
                .await
                .map_err(|_| MqttError::Timeout)??;

        let (mut reader, mut writer) = tokio::io::split(stream);

        let encoded = Packet::Connect(connect_packet)
            .encode(options.version)
            .map_err(|e| MqttError::Protocol(e.to_string()))?;
        if auth_exchange.is_none()
            && options.auth_data.is_some()
            && shared.legacy_initial_used.swap(true, Ordering::AcqRel)
        {
            return Err(MqttError::Protocol(
                "static enhanced-auth initial data already used".into(),
            ));
        }
        // Arm before the write: a partial or cancelled CONNECT can already
        // have replaced the broker session, even without a received CONNACK.
        let mut incoming_handshake = IncomingHandshake::begin(&shared.incoming_qos2);
        writer.write_all(&encoded).await?;
        drop(encoded);

        let mut buf = BytesMut::with_capacity(1024);
        // CONNACK normally follows CONNECT directly; with enhanced authentication
        // the broker first sends AUTH challenges, each answered in turn.
        let mut auth_rounds = 0;
        let connack = loop {
            let packet = read_one_packet(
                &mut reader,
                &mut buf,
                options.version,
                connect_timeout,
                if queued_attempt.is_some() {
                    max_packet_size.min(crate::queued_auth::MAX_FRAME_BYTES)
                } else {
                    max_packet_size
                },
            )
            .await?;
            match packet {
                Packet::ConnAck(ack) => break ack,
                Packet::Auth(auth) if auth.reason_code == AuthPacket::CONTINUE => {
                    auth_rounds += 1;
                    if auth_rounds > MAX_AUTH_ROUNDS {
                        return Err(MqttError::ConnectionRefused(
                            "broker kept sending authentication challenges".into(),
                        ));
                    }
                    let expected = options.auth_method.as_deref().ok_or_else(|| {
                        MqttError::MalformedPacket("unsolicited authentication challenge".into())
                    })?;
                    let (method, challenge) = auth.properties.checked_auth()?.ok_or_else(|| {
                        MqttError::MalformedPacket("authentication challenge lacks method".into())
                    })?;
                    if method != expected {
                        return Err(MqttError::MalformedPacket(
                            "authentication method changed".into(),
                        ));
                    }
                    let method = expected.to_owned();
                    let challenge = challenge.map(|d| d.to_vec());
                    let response = if let Some((ticket, attempt_id)) = &queued_attempt {
                        let retained = 0;
                        ask_queued_auth(
                            shared,
                            ticket,
                            *attempt_id,
                            crate::queued_auth::Phase::Challenge,
                            &method,
                            challenge,
                            retained,
                        )
                        .await?
                        .data
                    } else if let Some(exchange) = auth_exchange.clone() {
                        let callback_method = method.clone();
                        run_auth_callback(shared, "auth_exchange_respond", move || {
                            exchange.respond(callback_method, challenge)
                        })
                        .await?
                        .ok_or_else(|| {
                            MqttError::ConnectionRefused(
                                "authentication aborted by the client".into(),
                            )
                        })?
                        .data
                    } else {
                        Some(
                            answer_challenge(
                                shared,
                                auth_handler.clone(),
                                method.clone(),
                                challenge.unwrap_or_default(),
                            )
                            .await?,
                        )
                    };
                    let reply = Packet::Auth(AuthPacket {
                        reason_code: AuthPacket::CONTINUE,
                        properties: Properties::with_auth(&method, response.map(Bytes::from)),
                    })
                    .encode(options.version)
                    .map_err(|e| MqttError::Protocol(e.to_string()))?;
                    writer.write_all(&reply).await?;
                }
                Packet::Auth(_) => {
                    return Err(MqttError::MalformedPacket(
                        "unexpected AUTH reason code".into(),
                    ));
                }
                other => {
                    return Err(MqttError::MalformedPacket(format!(
                        "expected CONNACK, got {other:?}"
                    )));
                }
            }
        };
        if !connack.reason_code.is_success() {
            if connack.session_present {
                return Err(MqttError::MalformedPacket(
                    "rejected CONNACK must not have session_present set".into(),
                ));
            }
            // A rejected CONNACK did not establish or replace a session.
            // Preserve any held state (and any pre-existing uncertainty).
            incoming_handshake.rejected = true;
            return Err(MqttError::ConnectionRefused(format!(
                "reason code 0x{:02X}",
                connack.reason_code.0
            )));
        }

        if connack.session_present && options.clean_start {
            return Err(MqttError::MalformedPacket(
                "CONNACK session present is invalid for a clean start".into(),
            ));
        }
        if connack.session_present && options.client_id.is_empty() {
            return Err(MqttError::MalformedPacket(
                "cannot resume a session without a stable client id".into(),
            ));
        }

        // A claimed resume of uncertain state must fail closed even before
        // authentication: retrying it could reset expiry and trigger Wills.
        // In contrast, a claimed fresh session cannot replace held state
        // until authentication and generation-checked activation succeed.
        let unsafe_outbound = {
            let state = shared.outbound_qos.lock_safe();
            options.version.is_v5() && (state.uncertain || state.in_flight != 0)
        };
        let reason = if connack.session_present && incoming_handshake.is_uncertain() {
            Some(
                "cannot resume: inbound QoS 2 session state is uncertain after an interrupted CONNECT; start a fresh session",
            )
        } else if connack.session_present && unsafe_outbound {
            Some(
                "cannot resume: outbound QoS publish outcome is uncertain and replay is unavailable; start a fresh session",
            )
        } else {
            None
        };
        if let Some(reason) = reason {
            let listener = {
                let current = shared.connection_generation.lock_safe();
                if Arc::ptr_eq(&generation, &current)
                    && !shared.user_disconnected.load(Ordering::Relaxed)
                {
                    // A manual refusal must also stop an already-running
                    // supervisor; the explicit caller receives this error.
                    shared.reconnect_terminal.store(true, Ordering::Release);
                    if !manual {
                        *shared.delivery.last_disconnect.lock_safe() = Some(reason.into());
                        shared.delivery.listener.lock_safe().clone()
                    } else {
                        None
                    }
                } else {
                    None
                }
            };
            if let Some(listener) = listener {
                guard_callback("on_disconnected", || {
                    listener.on_disconnected(reason.into())
                });
            }
            return Err(MqttError::Session(reason.into()));
        }

        match (
            options.auth_method.as_deref(),
            connack.properties.checked_auth()?,
        ) {
            (None, None) => {}
            (Some(expected), Some((method, data))) if method == expected => {
                let method = expected.to_owned();
                let data = data.map(|d| d.to_vec());
                let verified = if let Some((ticket, attempt_id)) = &queued_attempt {
                    let retained = 0;
                    let answer = ask_queued_auth(
                        shared,
                        ticket,
                        *attempt_id,
                        crate::queued_auth::Phase::Verify,
                        &method,
                        data,
                        retained,
                    )
                    .await?;
                    answer.data.is_none()
                } else if let Some(exchange) = auth_exchange {
                    run_auth_callback(shared, "auth_exchange_verify", move || {
                        exchange.verify(method, data)
                    })
                    .await?
                } else {
                    let verifier = auth_verifier.ok_or_else(|| {
                        MqttError::ConnectionRefused(
                            "enhanced authentication requires an MqttAuthVerifier".into(),
                        )
                    })?;
                    run_auth_callback(shared, "auth_verifier", move || {
                        verifier.verify(method, data)
                    })
                    .await?
                };
                if !verified {
                    return Err(MqttError::ConnectionRefused(
                        "server authentication verification failed".into(),
                    ));
                }
            }
            _ => {
                return Err(MqttError::MalformedPacket(
                    "unexpected or changed CONNACK authentication method".into(),
                ));
            }
        }

        // No handshake I/O or foreign decision is performed under this lock.
        // Release whatever the previous (dead) connection still holds.
        let mut guard = shared.inner.lock().await;
        if let Some(old) = guard.as_ref().cloned() {
            // Cancellation while shutdown waits must leave the old inner
            // reachable for a later disconnect or Drop to finish teardown.
            old.shutdown().await;
            guard.take();
        }

        let mut inner = Inner::new(
            options.version,
            writer,
            shared.delivery.clone(),
            options.operation_timeout(),
        );
        inner.incoming_qos2 = shared.incoming_qos2.clone();
        inner.discard_incoming_on_disconnect = options.clean_start;
        let inner = Arc::new(inner);

        // Reserve the new task slots before taking the synchronous generation
        // gate. Disconnect/drop can invalidate until the exact activation point.
        let mut read_slot = inner.read_task.lock().await;
        let mut keepalive_slot = inner.keepalive_task.lock().await;
        {
            let current = shared.connection_generation.lock_safe();
            if !Arc::ptr_eq(&generation, &current)
                || shared.user_disconnected.load(Ordering::Relaxed)
            {
                return Err(MqttError::ConnectionRefused(
                    "connection attempt cancelled".into(),
                ));
            }
            {
                let mut session = shared.incoming_qos2.lock_safe();
                if !connack.session_present {
                    session.held.clear();
                    session.held_bytes = 0;
                    session.uncertain = false;
                }
                session.generation = inner.incoming_generation.clone();
                {
                    let mut outbound = shared.outbound_qos.lock_safe();
                    if !connack.session_present {
                        outbound.in_flight = 0;
                        outbound.uncertain = false;
                    }
                    outbound.generation = inner.incoming_generation.clone();
                }
                incoming_handshake.activated = true;
                if manual {
                    shared.reconnect_terminal.store(false, Ordering::Release);
                }
            }
            *read_slot = Some(tokio::spawn(read_loop(
                inner.clone(),
                reader,
                buf,
                max_packet_size,
            )));
            if options.keep_alive_secs > 0 {
                *keepalive_slot = Some(tokio::spawn(keepalive_loop(
                    inner.clone(),
                    options.keep_alive_secs,
                )));
            }
            *guard = Some(inner.clone());
        }

        Ok(ConnectResult {
            session_present: connack.session_present,
            reason_code: connack.reason_code.0,
        })
    };
    tokio::select! {
        biased;
        () = wait_for_connection_cancel(shared, &generation) => Err(MqttError::ConnectionRefused("connection attempt cancelled".into())),
        () = async { match queued_deadline { Some(deadline) => tokio::time::sleep_until(deadline).await, None => std::future::pending().await } } => Err(MqttError::Timeout),
        result = handshake => result,
    }
}

async fn wait_for_connection_cancel(shared: &ClientShared, generation: &Arc<()>) {
    loop {
        let notified = shared.connection_cancelled.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if !Arc::ptr_eq(generation, &shared.connection_generation.lock_safe()) {
            return;
        }
        notified.await;
    }
}

fn next_queued_attempt(counter: &AtomicU64) -> Option<u64> {
    let mut previous = counter.load(Ordering::Relaxed);
    loop {
        let next = previous.checked_add(1)?;
        match counter.compare_exchange_weak(previous, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return Some(next),
            Err(observed) => previous = observed,
        }
    }
}

fn queued_retained_base(options: &ConnectOptions) -> usize {
    // Count the retained options, the decoded CONNECT copy and an encoded
    // copy without serializing or cloning attacker-sized fields pre-admission.
    let mut fields = options
        .host
        .capacity()
        .saturating_add(options.client_id.capacity())
        .saturating_add(options.username.as_ref().map_or(0, String::capacity))
        .saturating_add(options.password.as_ref().map_or(0, Vec::capacity))
        .saturating_add(options.auth_method.as_ref().map_or(0, String::capacity))
        .saturating_add(options.auth_data.as_ref().map_or(0, Vec::capacity));
    if let Some(will) = &options.will {
        fields = fields
            .saturating_add(will.topic.capacity())
            .saturating_add(will.payload.capacity());
    }
    let mut bytes = fields.saturating_mul(3).saturating_add(4096);
    if let Some(tls) = &options.tls {
        bytes = bytes
            .saturating_add(1024 * 1024)
            .saturating_add(tls.ca_cert_pem.as_ref().map_or(0, Vec::capacity))
            .saturating_add(tls.client_cert_pem.as_ref().map_or(0, Vec::capacity))
            .saturating_add(tls.client_key_pem.as_ref().map_or(0, Vec::capacity));
    }
    bytes
}

async fn ask_queued_auth(
    shared: &ClientShared,
    ticket: &crate::decision_queue::Ticket,
    attempt_id: u64,
    phase: crate::queued_auth::Phase,
    method: &str,
    data: Option<Vec<u8>>,
    retained: usize,
) -> MqttResult<crate::queued_auth::Response> {
    let retained = retained
        .saturating_add(method.len())
        .saturating_add(data.as_ref().map_or(0, Vec::capacity))
        .saturating_add(std::mem::size_of::<crate::queued_auth::Request>());
    let request = crate::queued_auth::Request {
        attempt_id,
        phase,
        method: method.to_owned(),
        data,
    };
    let response = shared
        .queued_auth
        .ask(ticket, request, retained)
        .await
        .ok_or_else(|| {
            MqttError::ConnectionRefused(
                "queued authentication unavailable, cancelled or timed out".into(),
            )
        })?;
    if !response.accept {
        return Err(MqttError::ConnectionRefused(
            "queued authentication rejected".into(),
        ));
    }
    Ok(response)
}

/// Run one callback off async workers. Timeout/cancellation does not stop a
/// blocking callback: its permit stays held until the closure really returns,
/// so retries on this client cannot accumulate blocking tasks indefinitely.
async fn run_auth_callback<T: Send + 'static>(
    shared: &Arc<ClientShared>,
    name: &'static str,
    f: impl FnOnce() -> T + Send + 'static,
) -> MqttResult<T> {
    let permit = shared
        .auth_callback_slot
        .clone()
        .try_acquire_owned()
        .map_err(|_| {
            MqttError::ConnectionRefused("previous authentication callback is still running".into())
        })?;
    let task = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        guard_callback(name, f)
    });
    tokio::time::timeout(shared.options.connect_timeout(), task)
        .await
        .map_err(|_| MqttError::Timeout)?
        .ok()
        .flatten()
        .ok_or_else(|| MqttError::ConnectionRefused("authentication callback failed".into()))
}

/// Ask the snapshotted handler to answer a method-checked broker challenge.
async fn answer_challenge(
    shared: &Arc<ClientShared>,
    handler: Option<Arc<dyn MqttAuthHandler>>,
    method: String,
    challenge: Vec<u8>,
) -> MqttResult<Vec<u8>> {
    let handler = handler.ok_or_else(|| {
        MqttError::ConnectionRefused(
            "broker requested enhanced authentication but no MqttAuthHandler is registered".into(),
        )
    })?;
    run_auth_callback(shared, "auth_handler", move || {
        handler.respond(method, challenge)
    })
    .await?
    .ok_or_else(|| MqttError::ConnectionRefused("authentication aborted by the client".into()))
}

/// Re-sends SUBSCRIBE for every topic filter this client's own
/// bookkeeping says it was subscribed to, best-effort (an individual
/// re-subscribe failing doesn't abort the rest, and isn't itself
/// reported anywhere beyond a `tracing` line — there's no additional
/// foreign-visible event for "reconnected", only the same
/// `on_disconnected` that already fired for the original loss).
async fn replay_subscriptions(shared: &Arc<ClientShared>) {
    let subs: Vec<(String, QoS)> = shared
        .subscriptions
        .lock_safe()
        .iter()
        .map(|(topic, qos)| (topic.clone(), *qos))
        .collect();
    let Ok(inner) = shared.connected_inner().await else {
        return;
    };
    for (topic_filter, qos) in subs {
        match exchange(&inner, |id| subscribe_packet(id, &topic_filter, qos)).await {
            Ok(_) => {}
            // The connection itself is gone again; the supervisor will
            // reconnect and replay once more, so don't keep hammering it.
            Err(MqttError::NotConnected | MqttError::Io(_) | MqttError::Session(_)) => {
                tracing::warn!(topic = %topic_filter, "re-subscribe failed while reconnecting");
                return;
            }
            Err(e) => {
                tracing::warn!(topic = %topic_filter, error = %e, "re-subscribe was not acked while reconnecting");
            }
        }
    }
}

/// Spawned (at most one at a time) from [`MqttClient::connect`] when
/// [`ConnectOptions::auto_reconnect`] is set. Holds only a [`Weak`]
/// reference to [`ClientShared`] so it never keeps a dropped `MqttClient`
/// (and its socket) alive — see the [`Drop`] impl's doc comment.
fn spawn_reconnect_supervisor(shared: &Arc<ClientShared>) {
    if shared.supervisor_running.swap(true, Ordering::AcqRel) {
        return; // one is already watching this client
    }
    let weak = Arc::downgrade(shared);
    tokio::spawn(async move {
        loop {
            reconnect_supervisor(&weak).await;
            let Some(strong) = weak.upgrade() else {
                return;
            };
            let _generation = strong.connection_generation.lock_safe();
            strong.supervisor_running.store(false, Ordering::Release);
            // Close the exit race: if the user called `connect()` again
            // between our last `user_disconnected` check and the flag
            // being cleared above, that call saw `supervisor_running`
            // still set and spawned nothing — so take over here.
            if strong.user_disconnected.load(Ordering::Relaxed)
                || strong.reconnect_terminal.load(Ordering::Acquire)
                || strong.supervisor_running.swap(true, Ordering::AcqRel)
            {
                return;
            }
        }
    });
}

async fn reconnect_supervisor(shared: &Weak<ClientShared>) {
    loop {
        // Wait for the current connection (if any) to die.
        loop {
            let Some(strong) = shared.upgrade() else {
                return;
            };
            if strong.user_disconnected.load(Ordering::Relaxed)
                || strong.reconnect_terminal.load(Ordering::Acquire)
            {
                return;
            }
            let live = strong.is_live().await;
            drop(strong);
            if !live {
                break;
            }
            tokio::time::sleep(RECONNECT_POLL_INTERVAL).await;
        }

        let Some(strong) = shared.upgrade() else {
            return;
        };
        let mut backoff = strong.options.initial_reconnect_backoff();
        let max_backoff = strong.options.max_reconnect_backoff();
        drop(strong);

        loop {
            tokio::time::sleep(backoff).await;
            let Some(strong) = shared.upgrade() else {
                return;
            };
            if strong.user_disconnected.load(Ordering::Relaxed)
                || strong.reconnect_terminal.load(Ordering::Acquire)
            {
                return;
            }
            match connect_once(&strong, false).await {
                Ok(_) => {
                    replay_subscriptions(&strong).await;
                    break;
                }
                // Someone (the user, via `connect()`) beat us to it.
                Err(MqttError::AlreadyConnected) => break,
                Err(e) => {
                    tracing::debug!(error = %e, ?backoff, "reconnect attempt failed");
                    backoff = (backoff * 2).min(max_backoff);
                }
            }
        }
    }
}

#[cfg(test)]
mod lifecycle_regressions {
    use super::*;
    use std::future::Future;

    use crate::protocol::MqttVersion;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, WriteHalf};

    #[tokio::test]
    async fn qos_publish_cancelled_before_writer_does_not_consume_ids_or_fence() {
        for version in [MqttVersion::V5, MqttVersion::V311] {
            for qos in [QoS::AtLeastOnce, QoS::ExactlyOnce] {
                let client =
                    MqttClient::new(ConnectOptions::new("127.0.0.1", 1, "prewrite", version));
                let (socket, _peer) = tokio::io::duplex(64);
                let (_reader, writer) =
                    tokio::io::split(Box::new(socket) as Box<dyn tls::Transport>);
                let inner = Arc::new(Inner::new(
                    version,
                    writer,
                    client.shared.delivery.clone(),
                    Duration::from_secs(30),
                ));
                client.shared.outbound_qos.lock_safe().generation =
                    inner.incoming_generation.clone();
                *client.shared.inner.lock().await = Some(inner.clone());
                let lock = inner.writer.lock().await;
                for _ in 0..=u16::MAX {
                    let mut publish = Box::pin(client.publish("t".into(), vec![1], qos, false));
                    tokio::select! { biased; result = &mut publish => panic!("{version:?} {qos:?} completed while writer locked: {result:?}"), _ = tokio::task::yield_now() => {} }
                    drop(publish);
                    assert!(
                        inner.is_connected(),
                        "{version:?} {qos:?} fenced a known-unsent publish"
                    );
                }
                let state = client.shared.outbound_qos.lock_safe();
                assert_eq!(state.in_flight, 0);
                assert!(!state.uncertain);
                drop(state);
                // 65,536 cancelled publishes must not consume a single
                // identifier, so the full wrap window stays allocatable.
                let leases: Vec<_> = (0..u16::MAX)
                    .map(|_| inner.reserve_packet_id().unwrap())
                    .collect();
                assert_eq!(leases.len(), usize::from(u16::MAX));
                assert!(matches!(
                    inner.reserve_packet_id(),
                    Err(MqttError::Session(_))
                ));
                drop(lock);
            }
        }
    }

    /// Poll a publish future until the peer yields one whole packet.
    ///
    /// Panics if the future finishes first: the tests below only use it while
    /// an acknowledgement is still outstanding.
    async fn next_peer_packet<F>(
        publish: &mut F,
        peer: &mut tokio::io::DuplexStream,
        bytes: &mut BytesMut,
        version: MqttVersion,
    ) -> Packet
    where
        F: Future<Output = MqttResult<()>> + Unpin,
    {
        loop {
            tokio::select! {
                biased;
                result = &mut *publish => panic!("publish finished before the peer packet: {result:?}"),
                read = peer.read_buf(bytes) => assert!(read.unwrap() > 0, "peer closed"),
            }
            if let Some(packet) = Packet::decode(bytes, version).unwrap() {
                return packet;
            }
        }
    }

    /// A connection whose write half is `writer` and whose listener is unused.
    async fn attach(
        client: &MqttClient,
        version: MqttVersion,
        writer: WriteHalf<Box<dyn tls::Transport>>,
    ) -> Arc<Inner> {
        let inner = Arc::new(Inner::new(
            version,
            writer,
            client.shared.delivery.clone(),
            Duration::from_secs(30),
        ));
        client.shared.outbound_qos.lock_safe().generation = inner.incoming_generation.clone();
        *client.shared.inner.lock().await = Some(inner.clone());
        inner
    }

    /// `(in_flight, uncertain)` without holding the outbound lock across an
    /// await point.
    fn outbound_state(client: &MqttClient) -> (usize, bool) {
        let state = client.shared.outbound_qos.lock_safe();
        (state.in_flight, state.uncertain)
    }

    #[tokio::test]
    async fn cancelled_qos_publish_mid_write_fences_and_keeps_uncertainty() {
        for version in [MqttVersion::V5, MqttVersion::V311] {
            for qos in [QoS::AtLeastOnce, QoS::ExactlyOnce] {
                let client =
                    MqttClient::new(ConnectOptions::new("127.0.0.1", 1, "midwrite", version));
                let (socket, mut peer) = tokio::io::duplex(64);
                let (reader, writer) =
                    tokio::io::split(Box::new(socket) as Box<dyn tls::Transport>);
                // The read half must not keep the peer's end open, or the
                // test cannot observe the closed transport below.
                drop(reader);
                let inner = attach(&client, version, writer).await;
                let mut publish = Box::pin(client.publish("t".into(), vec![0; 4096], qos, false));
                let mut fragment = [0; 8];
                tokio::select! {
                    biased;
                    result = &mut publish => {
                        panic!("{version:?} {qos:?} completed without an acknowledgement: {result:?}")
                    }
                    read = peer.read(&mut fragment) => assert!(read.unwrap() > 0),
                }
                assert!(
                    inner.writer.try_lock().is_err(),
                    "{version:?} {qos:?}: the write must still be blocked mid-frame"
                );
                drop(publish);
                assert!(
                    !inner.is_connected(),
                    "{version:?} {qos:?}: a cancelled in-progress write must fence"
                );
                let (in_flight, uncertain) = outbound_state(&client);
                assert_eq!(in_flight, 0, "{version:?} {qos:?}: admission leaked");
                if version.is_v5() {
                    assert!(
                        uncertain,
                        "{qos:?}: a possibly transmitted publish stays uncertain"
                    );
                }
                let mut rest = Vec::new();
                tokio::time::timeout(Duration::from_secs(1), peer.read_to_end(&mut rest))
                    .await
                    .expect("transport must close")
                    .unwrap();
            }
        }
    }

    #[tokio::test]
    async fn cancelled_qos1_publish_after_complete_write_keeps_id_on_live_connection() {
        let version = MqttVersion::V311;
        let client = MqttClient::new(ConnectOptions::new("127.0.0.1", 1, "sent-publish", version));
        let (socket, mut peer) = tokio::io::duplex(1 << 16);
        let (_reader, writer) = tokio::io::split(Box::new(socket) as Box<dyn tls::Transport>);
        let inner = attach(&client, version, writer).await;
        let mut publish = Box::pin(client.publish("t".into(), vec![1], QoS::AtLeastOnce, false));
        let mut bytes = BytesMut::new();
        let Some(Packet::Publish(sent)) =
            Some(next_peer_packet(&mut publish, &mut peer, &mut bytes, version).await)
        else {
            panic!("PUBLISH expected")
        };
        let sent_id = sent.packet_id.expect("QoS 1 carries a packet id");
        // The whole PUBLISH reached the peer; only the PUBACK is outstanding.
        drop(publish);
        assert!(
            inner.is_connected(),
            "a completed write is not a half-written frame"
        );
        // The identifier may still receive a late PUBACK, so it is never
        // recycled on this connection.
        let leases: Vec<_> = (0..u16::MAX - 1)
            .map(|_| inner.reserve_packet_id().unwrap())
            .collect();
        assert!(leases.iter().all(|lease| lease.id() != sent_id));
        assert!(matches!(
            inner.reserve_packet_id(),
            Err(MqttError::Session(_))
        ));
    }

    #[tokio::test]
    async fn cancelling_before_pubrel_keeps_the_qos2_id_and_uncertainty() {
        for version in [MqttVersion::V5, MqttVersion::V311] {
            let client = MqttClient::new(ConnectOptions::new("127.0.0.1", 1, "pubrel", version));
            let (socket, mut peer) = tokio::io::duplex(1 << 16);
            let (_reader, writer) = tokio::io::split(Box::new(socket) as Box<dyn tls::Transport>);
            let inner = attach(&client, version, writer).await;
            let mut publish =
                Box::pin(client.publish("t".into(), vec![1], QoS::ExactlyOnce, false));
            let mut bytes = BytesMut::new();
            let Some(Packet::Publish(sent)) =
                Some(next_peer_packet(&mut publish, &mut peer, &mut bytes, version).await)
            else {
                panic!("PUBLISH expected")
            };
            let id = sent.packet_id.expect("QoS 2 carries a packet id");
            // Hold the writer so PUBREL cannot begin: the cancellation point
            // is the wait for the writer, after PUBLISH was fully sent.
            let lock = inner.writer.lock().await;
            crate::client::inner::resolve_pending(
                &inner,
                id,
                Packet::PubRec(SimpleAck::success(id)),
            );
            tokio::select! {
                biased;
                result = &mut publish => panic!("PUBCOMP cannot arrive yet: {result:?}"),
                _ = tokio::task::yield_now() => {}
            }
            drop(publish);
            let (in_flight, uncertain) = outbound_state(&client);
            assert_eq!(in_flight, 0, "{version:?}: admission leaked");
            if version.is_v5() {
                assert!(uncertain, "an incomplete QoS 2 exchange stays uncertain");
            } else {
                assert!(
                    inner.is_connected(),
                    "no PUBREL byte could be written, so nothing was fenced"
                );
                drop(lock);
                let leases: Vec<_> = (0..u16::MAX - 1)
                    .map(|_| inner.reserve_packet_id().unwrap())
                    .collect();
                assert!(leases.iter().all(|lease| lease.id() != id));
                assert!(matches!(
                    inner.reserve_packet_id(),
                    Err(MqttError::Session(_))
                ));
            }
        }
    }

    #[tokio::test]
    async fn acknowledged_qos_publishes_complete_and_release_their_ids() {
        for version in [MqttVersion::V5, MqttVersion::V311] {
            for qos in [QoS::AtLeastOnce, QoS::ExactlyOnce] {
                let client = MqttClient::new(ConnectOptions::new("127.0.0.1", 1, "acked", version));
                let (socket, mut peer) = tokio::io::duplex(1 << 16);
                let (_reader, writer) =
                    tokio::io::split(Box::new(socket) as Box<dyn tls::Transport>);
                let inner = attach(&client, version, writer).await;
                let mut publish = Box::pin(client.publish("t".into(), vec![1], qos, false));
                let mut bytes = BytesMut::new();
                let Some(Packet::Publish(sent)) =
                    Some(next_peer_packet(&mut publish, &mut peer, &mut bytes, version).await)
                else {
                    panic!("PUBLISH expected")
                };
                let id = sent.packet_id.expect("QoS 1/2 carries a packet id");
                if qos == QoS::ExactlyOnce {
                    crate::client::inner::resolve_pending(
                        &inner,
                        id,
                        Packet::PubRec(SimpleAck::success(id)),
                    );
                    let Some(Packet::PubRel(rel)) =
                        Some(next_peer_packet(&mut publish, &mut peer, &mut bytes, version).await)
                    else {
                        panic!("PUBREL expected")
                    };
                    assert_eq!(rel.packet_id, id);
                    crate::client::inner::resolve_pending(
                        &inner,
                        id,
                        Packet::PubComp(SimpleAck::success(id)),
                    );
                } else {
                    crate::client::inner::resolve_pending(
                        &inner,
                        id,
                        Packet::PubAck(SimpleAck::success(id)),
                    );
                }
                tokio::time::timeout(Duration::from_secs(1), publish)
                    .await
                    .expect("publish must complete")
                    .expect("publish must succeed");
                assert!(inner.is_connected(), "{version:?} {qos:?} completed");
                let (in_flight, uncertain) = outbound_state(&client);
                assert_eq!(in_flight, 0);
                assert!(!uncertain, "{version:?} {qos:?} is fully acknowledged");
                // A completed exchange releases its identifier: all 65,535
                // usable ids are still allocatable, the next one is not.
                let leases: Vec<_> = (0..u16::MAX)
                    .map(|_| inner.reserve_packet_id().unwrap())
                    .collect();
                assert_eq!(leases.len(), usize::from(u16::MAX));
                assert!(matches!(
                    inner.reserve_packet_id(),
                    Err(MqttError::Session(_))
                ));
            }
        }
    }

    #[tokio::test]
    async fn publish_packet_id_exhaustion_is_explicit_and_keeps_connection_live() {
        let client = MqttClient::new(ConnectOptions::new(
            "127.0.0.1",
            1,
            "id-exhaustion",
            MqttVersion::V5,
        ));
        let (socket, _peer) = tokio::io::duplex(64);
        let transport: Box<dyn tls::Transport> = Box::new(socket);
        let (_reader, writer) = tokio::io::split(transport);
        let inner = Arc::new(Inner::new(
            MqttVersion::V5,
            writer,
            client.shared.delivery.clone(),
            Duration::from_secs(1),
        ));
        client.shared.outbound_qos.lock_safe().generation = inner.incoming_generation.clone();
        *client.shared.inner.lock().await = Some(inner.clone());
        let _ids: Vec<_> = (0..u16::MAX)
            .map(|_| inner.reserve_packet_id().unwrap())
            .collect();
        assert!(
            matches!(client.publish("t".into(), vec![1], QoS::ExactlyOnce, false).await,
            Err(MqttError::Session(message)) if message.contains("identifiers are in use"))
        );
        assert!(client.is_connected(), "no publish was attempted");
    }

    #[tokio::test]
    async fn terminal_state_fences_automatic_attempt_admission() {
        let options = ConnectOptions::new("127.0.0.1", 1, "terminal-admission", MqttVersion::V311);
        let client = MqttClient::new(options);
        client
            .shared
            .reconnect_terminal
            .store(true, Ordering::Release);
        assert!(matches!(
            connect_once(&client.shared, false).await,
            Err(MqttError::ConnectionRefused(message)) if message.contains("cancelled")
        ));
        assert!(!client.shared.connecting.load(Ordering::Acquire));
    }

    #[test]
    fn cancelled_connect_guard_marks_only_its_own_session_uncertain() {
        let session = Arc::new(Mutex::new(IncomingSession::default()));
        let make_message = || MqttMessage {
            topic: "t".into(),
            payload: vec![1],
            qos: QoS::ExactlyOnce,
            retain: false,
        };
        {
            let mut state = session.lock_safe();
            state.held.insert(1, make_message());
            state.held_bytes = 2;
        }
        let attempt = IncomingHandshake::begin(&session);
        assert_eq!(session.lock_safe().held.len(), 1);
        drop(attempt);
        assert!(session.lock_safe().held.contains_key(&1));
        assert_eq!(session.lock_safe().held_bytes, 2);
        assert!(session.lock_safe().uncertain);

        {
            let mut state = session.lock_safe();
            state.held.clear();
            state.held_bytes = 0;
            state.uncertain = false;
        }
        assert!(session.lock_safe().held.is_empty());
        assert!(!session.lock_safe().uncertain);
        let old_attempt = IncomingHandshake::begin(&session);
        let replacement = IncomingHandshake::begin(&session);
        {
            let mut state = session.lock_safe();
            state.held.insert(2, make_message());
            state.held_bytes = 2;
        }
        drop(old_attempt);
        assert!(session.lock_safe().held.contains_key(&2));
        assert!(!session.lock_safe().uncertain);
        drop(replacement);
        assert!(session.lock_safe().held.contains_key(&2));
        assert!(session.lock_safe().uncertain);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn rejected_manual_connect_cannot_undo_disconnect_while_attempt_is_admitted() {
        struct Held {
            entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
            release: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
        }
        impl MqttAuthExchangeFactory for Held {
            fn create(&self, _: String) -> Option<Arc<dyn MqttAuthExchange>> {
                if let Some(tx) = self.entered.lock_safe().take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = self.release.lock_safe().take() {
                    let _ = rx.recv_timeout(Duration::from_secs(3));
                }
                None
            }
        }
        let mut options =
            ConnectOptions::new("127.0.0.1", 1, "single-flight-barrier", MqttVersion::V5);
        options.auth_method = Some("X".into());
        options.auto_reconnect = true;
        let client = Arc::new(MqttClient::new(options));
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        client.set_auth_exchange_factory(Arc::new(Held {
            entered: Mutex::new(Some(entered_tx)),
            release: Mutex::new(Some(release_rx)),
        }));
        let c = client.clone();
        let first = tokio::spawn(async move { c.connect().await });
        tokio::time::timeout(Duration::from_secs(2), entered_rx)
            .await
            .unwrap()
            .unwrap();
        client.disconnect().await.unwrap();
        // Current-thread execution is a barrier: the cancelled first task is
        // still admitted until this test yields, while connect() polls inline.
        assert!(client.shared.connecting.load(Ordering::Acquire));
        let second = client.connect().await;
        let stopped = client.shared.user_disconnected.load(Ordering::Relaxed);
        let _ = release_tx.send(());
        assert!(first.await.unwrap().is_err());
        assert!(
            matches!(second, Err(MqttError::ConnectionRefused(ref msg)) if msg.contains("already in progress"))
        );
        assert!(
            stopped,
            "a rejected connect must not clear explicit disconnect"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn disconnect_between_admission_and_state_check_invalidates_manual_attempt() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let client = Arc::new(MqttClient::new(ConnectOptions::new(
            "127.0.0.1",
            port,
            "admission-fence",
            MqttVersion::V5,
        )));
        let blocked_state = client.shared.inner.lock().await;
        let c = client.clone();
        let connecting = tokio::spawn(async move { c.connect().await });
        tokio::time::timeout(Duration::from_secs(2), async {
            while !client.shared.connecting.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let c = client.clone();
        let closing = tokio::spawn(async move { c.disconnect().await });
        tokio::time::timeout(Duration::from_secs(2), async {
            while !client.shared.user_disconnected.load(Ordering::Relaxed) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        drop(blocked_state);
        assert!(connecting.await.unwrap().is_err());
        closing.await.unwrap().unwrap();
        assert!(client.shared.user_disconnected.load(Ordering::Relaxed));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), listener.accept())
                .await
                .is_err()
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn already_connected_refusal_during_disconnect_does_not_restart_supervisor() {
        let client = Arc::new(MqttClient::new(ConnectOptions::new(
            "127.0.0.1",
            1,
            "disconnect-race",
            MqttVersion::V5,
        )));
        let (socket, _peer) = tokio::io::duplex(64);
        let transport: Box<dyn tls::Transport> = Box::new(socket);
        let (_reader, writer) = tokio::io::split(transport);
        let old = Arc::new(Inner::new(
            MqttVersion::V5,
            writer,
            client.shared.delivery.clone(),
            Duration::from_secs(1),
        ));
        let blocked_writer = old.writer.lock().await;
        *client.shared.inner.lock().await = Some(old.clone());
        let c = client.clone();
        let closing = tokio::spawn(async move { c.disconnect().await });
        tokio::time::timeout(Duration::from_secs(2), async {
            while !client.shared.user_disconnected.load(Ordering::Relaxed) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let result = client.connect().await;
        let stopped = client.shared.user_disconnected.load(Ordering::Relaxed);
        drop(blocked_writer);
        closing.await.unwrap().unwrap();
        assert!(matches!(result, Err(MqttError::AlreadyConnected)));
        assert!(
            stopped,
            "an already-connected refusal must not undo disconnect"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn old_disconnect_cannot_remove_a_newly_committed_inner() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        let peer = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut input = [0u8; 1024];
            assert!(socket.read(&mut input).await.unwrap() > 0);
            socket.write_all(&[0x20, 3, 0, 0, 0]).await.unwrap();
            let _ = ack_tx.send(());
            let _ = socket.read(&mut input).await;
        });
        let client = Arc::new(MqttClient::new(ConnectOptions::new(
            "127.0.0.1",
            port,
            "old-disconnect",
            MqttVersion::V5,
        )));
        let (socket, _peer) = tokio::io::duplex(64);
        let transport: Box<dyn tls::Transport> = Box::new(socket);
        let (_reader, writer) = tokio::io::split(transport);
        let old = Arc::new(Inner::new(
            MqttVersion::V5,
            writer,
            client.shared.delivery.clone(),
            Duration::from_secs(1),
        ));
        old.connected.store(false, Ordering::Relaxed);
        let blocked_writer = old.writer.lock().await;
        *client.shared.inner.lock().await = Some(old.clone());
        let c = client.clone();
        let closing = tokio::spawn(async move { c.disconnect().await });
        tokio::time::timeout(Duration::from_secs(2), async {
            while !client.shared.user_disconnected.load(Ordering::Relaxed) {
                tokio::task::yield_now().await;
            }
            tokio::task::yield_now().await;
        })
        .await
        .unwrap();
        let c = client.clone();
        let replacement = tokio::spawn(async move { c.connect().await });
        tokio::time::timeout(Duration::from_secs(2), ack_rx)
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while client.shared.inner.try_lock().is_ok() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        drop(blocked_writer);
        replacement.await.unwrap().unwrap();
        closing.await.unwrap().unwrap();
        assert!(
            client.is_connected(),
            "old disconnect must not remove replacement"
        );
        client.disconnect().await.unwrap();
        peer.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_disconnect_retains_old_inner_for_later_shutdown() {
        let client = Arc::new(MqttClient::new(ConnectOptions::new(
            "127.0.0.1",
            1,
            "disconnect-cancel",
            MqttVersion::V5,
        )));
        let (socket, _peer) = tokio::io::duplex(64);
        let transport: Box<dyn tls::Transport> = Box::new(socket);
        let (_reader, writer) = tokio::io::split(transport);
        let old = Arc::new(Inner::new(
            MqttVersion::V5,
            writer,
            client.shared.delivery.clone(),
            Duration::from_secs(1),
        ));
        old.connected.store(false, Ordering::Relaxed);
        let read_task = tokio::spawn(std::future::pending::<()>());
        let read_abort = read_task.abort_handle();
        *old.read_task.lock().await = Some(read_task);
        let blocked_writer = old.writer.lock().await;
        *client.shared.inner.lock().await = Some(old.clone());
        let c = client.clone();
        let closing = tokio::spawn(async move { c.disconnect().await });
        tokio::time::timeout(Duration::from_secs(2), async {
            while !client.shared.user_disconnected.load(Ordering::Relaxed) {
                tokio::task::yield_now().await;
            }
            tokio::task::yield_now().await;
        })
        .await
        .unwrap();
        closing.abort();
        assert!(closing.await.unwrap_err().is_cancelled());
        let reachable = client
            .shared
            .inner
            .lock()
            .await
            .as_ref()
            .is_some_and(|inner| Arc::ptr_eq(inner, &old));
        drop(blocked_writer);
        if reachable {
            client.disconnect().await.unwrap();
        } else {
            old.shutdown().await;
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            while !read_abort.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(
            reachable,
            "cancelled disconnect must leave inner reachable for teardown"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dropping_last_client_during_blocked_replacement_aborts_old_read_and_closes_socket() {
        let replacement_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = replacement_listener.local_addr().unwrap().port();
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        let replacement_peer = tokio::spawn(async move {
            let (mut socket, _) = replacement_listener.accept().await.unwrap();
            let mut input = [0u8; 1024];
            assert!(socket.read(&mut input).await.unwrap() > 0);
            socket.write_all(&[0x20, 3, 0, 0, 0]).await.unwrap();
            let _ = ack_tx.send(());
            let _ = socket.read(&mut input).await;
        });
        let client = MqttClient::new(ConnectOptions::new(
            "127.0.0.1",
            port,
            "drop-replacement",
            MqttVersion::V5,
        ));
        let old_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let socket = tokio::net::TcpStream::connect(old_listener.local_addr().unwrap())
            .await
            .unwrap();
        let (mut old_peer, _) = old_listener.accept().await.unwrap();
        let transport: Box<dyn tls::Transport> = Box::new(socket);
        let (reader, writer) = tokio::io::split(transport);
        let old = Arc::new(Inner::new(
            MqttVersion::V5,
            writer,
            client.shared.delivery.clone(),
            Duration::from_secs(1),
        ));
        old.connected.store(false, Ordering::Relaxed);
        // Model the read loop's ownership: it retains both the old inner and
        // the read half until aborted, creating the cycle under investigation.
        let task_inner = old.clone();
        let read_task = tokio::spawn(async move {
            let (_inner, _reader) = (task_inner, reader);
            std::future::pending::<()>().await;
        });
        let read_abort = read_task.abort_handle();
        *old.read_task.lock().await = Some(read_task);
        let blocked_writer = old.writer.lock().await;
        *client.shared.inner.lock().await = Some(old.clone());
        let weak_shared = Arc::downgrade(&client.shared);
        // A supervisor owns ClientShared, not an MqttClient handle.
        let shared = client.shared.clone();
        let replacement = tokio::spawn(async move { connect_once(&shared, false).await });
        tokio::time::timeout(Duration::from_secs(2), ack_rx)
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while client.shared.inner.try_lock().is_ok() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        drop(client);
        assert!(replacement.await.unwrap().is_err());
        assert!(
            weak_shared.upgrade().is_none(),
            "supervisor must release shared state"
        );
        let terminated = tokio::time::timeout(Duration::from_millis(250), async {
            while !read_abort.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .is_ok();
        // Clean up even on the pre-fix failure so the TCP assertion is bounded.
        if !terminated {
            read_abort.abort();
        }
        drop(blocked_writer);
        drop(old);
        let mut byte = [0u8; 1];
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), old_peer.read(&mut byte))
                .await
                .unwrap()
                .unwrap(),
            0
        );
        replacement_peer.await.unwrap();
        assert!(
            terminated,
            "last shared-state drop must abort the orphaned read loop"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_replacement_retains_old_inner_until_blocked_shutdown_completes() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (sent_tx, sent_rx) = tokio::sync::oneshot::channel();
        let peer = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut input = [0u8; 1024];
            assert!(socket.read(&mut input).await.unwrap() > 0);
            socket.write_all(&[0x20, 3, 0, 0, 0]).await.unwrap();
            let _ = sent_tx.send(());
            let _ = socket.read(&mut input).await;
        });
        let client = Arc::new(MqttClient::new(ConnectOptions::new(
            "127.0.0.1",
            port,
            "old-inner",
            MqttVersion::V5,
        )));
        let (socket, _peer) = tokio::io::duplex(64);
        let transport: Box<dyn tls::Transport> = Box::new(socket);
        let (_reader, writer) = tokio::io::split(transport);
        let old = Arc::new(Inner::new(
            MqttVersion::V5,
            writer,
            client.shared.delivery.clone(),
            Duration::from_secs(1),
        ));
        old.connected.store(false, Ordering::Relaxed);
        let read_task = tokio::spawn(std::future::pending::<()>());
        let read_abort = read_task.abort_handle();
        *old.read_task.lock().await = Some(read_task);
        let blocked_writer = old.writer.lock().await;
        *client.shared.inner.lock().await = Some(old.clone());
        let c = client.clone();
        let replacement = tokio::spawn(async move { c.connect().await });
        tokio::time::timeout(Duration::from_secs(2), sent_rx)
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if client.shared.inner.try_lock().is_err() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        replacement.abort();
        assert!(replacement.await.unwrap_err().is_cancelled());
        let reachable = client
            .shared
            .inner
            .lock()
            .await
            .as_ref()
            .is_some_and(|inner| Arc::ptr_eq(inner, &old));
        drop(blocked_writer);
        if reachable {
            client.disconnect().await.unwrap();
        } else {
            old.shutdown().await;
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            while !read_abort.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        peer.await.unwrap();
        assert!(
            reachable,
            "cancelled replacement must leave old inner reachable for teardown"
        );
    }
}
