//! Experimental callback-free UniFFI facade for a subset of stem-mqtt.
//!
//! This is not a native Blood implementation or a stable public package. See
//! the crate README for limitations and the blocking foreign-call contract.

mod bridge;
mod codec;
mod config;
mod control_codec;
mod durable_qos2;
mod enhanced_auth;
mod foreign_qos2;
mod observation;
mod operation;
mod policy;
mod properties_codec;
mod session_codec;
mod stream_codec;

use std::sync::{Arc, Mutex};

pub use bridge::{BridgeClient, BridgeOptions, BridgeResult, BridgeWrite, bridge_options};
pub use codec::{
    CodecError, DecodedPacket, WirePublish, codec_decode_packet, codec_encode_publish,
    codec_is_valid_filter, codec_is_valid_topic_name, codec_topic_matches,
};
pub use control_codec::{
    DecodedControl, WireAck, WireControl, WireReason, codec_decode_control, codec_encode_control,
};
pub use durable_qos2::{
    DurableQos2Config, DurableQos2ConnectWrite, DurableQos2Delivery, DurableQos2DeliveryKind,
    DurableQos2Error, DurableQos2Event, DurableQos2Export, DurableQos2HeldMessage,
    DurableQos2Outcome, DurableQos2OutcomeKind, DurableQos2PendingOperation, DurableQos2Session,
    DurableQos2Snapshot, DurableQos2Write,
};
pub use enhanced_auth::{BrokerAuthOutcome, BrokerAuthRequest, ClientAuthPhase, ClientAuthRequest};
pub use foreign_qos2::{
    ExperimentalQos2Session, ForeignQos2Discarded, ForeignQos2Event, ForeignQos2Unprocessed,
    ForeignQos2Unsettled, ForeignQos2Write,
};
pub use observation::{BrokerEvent, Observation};
pub use operation::{ClientOperation, OperationResult};
pub use policy::TopicRule;
pub use properties_codec::{WireProperty, codec_decode_properties, codec_encode_properties};
pub use session_codec::{
    DecodedSession, WireConnAck, WireConnect, WireConnectWill, WireSession, WireSubAck,
    WireSubscribe, WireSubscribeFilter, WireUnsubAck, WireUnsubscribe, codec_decode_session,
    codec_encode_session,
};
pub use stream_codec::CodecStream;

pub use config::{
    BrokerOptions, BrokerTls, CertClientId, ClientOptions, ClientTls, Will, broker_options,
    client_options,
};

uniffi::setup_scaffolding!();

/// Errors from the facade, retaining the underlying error's display text.
#[derive(Debug, thiserror::Error, uniffi::Error)]
#[uniffi(flat_error)]
pub enum FacadeError {
    /// A QoS was not 0, 1 or 2.
    #[error("invalid MQTT QoS {0}")]
    InvalidQos(u8),
    /// The client operation failed.
    #[error("client: {0}")]
    Client(String),
    /// The broker operation failed.
    #[error("broker: {0}")]
    Broker(String),
}

fn qos(value: u8) -> Result<mqtt_client::QoS, FacadeError> {
    mqtt_client::QoS::from_u8(value).ok_or(FacadeError::InvalidQos(value))
}

/// A received MQTT message.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct Message {
    /// Concrete topic name.
    pub topic: String,
    /// Uninterpreted MQTT payload.
    pub payload: Vec<u8>,
    /// QoS level 0, 1 or 2.
    pub qos: u8,
    /// Retained flag.
    pub retain: bool,
}

impl From<mqtt_client::MqttMessage> for Message {
    fn from(value: mqtt_client::MqttMessage) -> Self {
        Self {
            topic: value.topic,
            payload: value.payload,
            qos: value.qos.as_u8(),
            retain: value.retain,
        }
    }
}

/// Result of a successful connection handshake.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct ConnectionResult {
    /// Whether a persistent session was present.
    pub session_present: bool,
    /// CONNACK reason code.
    pub reason_code: u8,
}

/// A callback-free client using the existing bounded message queue.
#[derive(Debug, uniffi::Object)]
pub struct Client {
    inner: mqtt_client::MqttClient,
    operation_slot: Arc<tokio::sync::Semaphore>,
}

#[uniffi::export(async_runtime = "tokio")]
impl Client {
    /// Create a TCP client. `mqtt5` selects MQTT 5.0; false selects 3.1.1.
    /// The queue holds at most `queue_capacity` messages; 0 disables it.
    #[uniffi::constructor]
    pub fn new(
        host: String,
        port: u16,
        client_id: String,
        mqtt5: bool,
        queue_capacity: u32,
    ) -> Self {
        let version = if mqtt5 {
            mqtt_client::MqttVersion::V5
        } else {
            mqtt_client::MqttVersion::V311
        };
        let options = mqtt_client::ConnectOptions::new(host, port, client_id, version);
        let inner = mqtt_client::MqttClient::new(options);
        inner.enable_message_queue(queue_capacity);
        Self {
            inner,
            operation_slot: Arc::new(tokio::sync::Semaphore::new(1)),
        }
    }

    /// Construct a client with explicit settings. A will with an invalid QoS
    /// is rejected; remaining validation happens when connecting.
    #[uniffi::constructor]
    pub fn with_options(options: ClientOptions) -> Result<Self, FacadeError> {
        let (options, queue_capacity) = options.into_rust()?;
        let inner = mqtt_client::MqttClient::new(options);
        inner.enable_message_queue(queue_capacity);
        Ok(Self {
            inner,
            operation_slot: Arc::new(tokio::sync::Semaphore::new(1)),
        })
    }

    /// Experimental MQTT 5 client with pull-style enhanced authentication.
    /// Call `start_connect`, service the decision queues, then poll its handle.
    /// The caller must implement a fresh method-specific transcript per attempt
    /// and verify the server-final data; this is not an authentication method.
    #[uniffi::constructor]
    pub fn with_queued_auth(
        options: ClientOptions,
        auth_method: String,
    ) -> Result<Self, FacadeError> {
        let (mut options, queue_capacity) = options.into_rust()?;
        if !options.version.is_v5() || auth_method.is_empty() {
            return Err(FacadeError::Client(
                "queued enhanced authentication requires MQTT 5 and a nonempty method".into(),
            ));
        }
        options.auth_method = Some(auth_method);
        let inner = mqtt_client::MqttClient::new(options);
        inner.enable_message_queue(queue_capacity);
        inner.configure_queued_enhanced_auth(true);
        Ok(Self {
            inner,
            operation_slot: Arc::new(tokio::sync::Semaphore::new(1)),
        })
    }

    /// Pull one client authentication decision. Only one attempt can be in
    /// flight on this client; timeout returns none without granting anything.
    pub async fn next_enhanced_auth_request(&self, timeout_ms: u32) -> Option<ClientAuthRequest> {
        self.inner
            .next_queued_enhanced_auth(timeout_ms)
            .await
            .map(|(id, request)| ClientAuthRequest {
                id,
                attempt_id: request.attempt_id,
                phase: match request.phase {
                    mqtt_client::queued_auth::Phase::Initial => ClientAuthPhase::Initial,
                    mqtt_client::queued_auth::Phase::Challenge => ClientAuthPhase::Challenge,
                    mqtt_client::queued_auth::Phase::Verify => ClientAuthPhase::Verify,
                },
                method: request.method,
                data: request.data,
            })
    }

    /// Respond once to a pulled request. `allow = false` denies. For Initial
    /// and Challenge, optional data becomes the outgoing property. For Verify,
    /// `allow = true` and `data = None` means the complete transcript was
    /// verified; any returned data denies. Unknown, late or cancelled IDs fail.
    pub fn resolve_enhanced_auth_request(
        &self,
        id: u64,
        allow: bool,
        data: Option<Vec<u8>>,
    ) -> bool {
        self.inner.resolve_queued_enhanced_auth(
            id,
            mqtt_client::queued_auth::Response {
                accept: allow,
                data,
            },
        )
    }

    /// Disable or re-enable this client's queue, cancelling pending handshakes.
    /// With it disabled enhanced authentication fails unless another verifier
    /// is registered in the underlying Rust API (not exposed by this facade).
    pub fn configure_enhanced_auth_queue(&self, enabled: bool) {
        self.inner.configure_queued_enhanced_auth(enabled);
    }

    /// Configure MQTT 5 Session Expiry Interval before the first connect.
    /// None omits it (zero by default); Some(0) requests expiry on disconnect,
    /// and u32::MAX requests no expiry. MQTT 3.1.1 rejects Some. To resume an
    /// earlier session also set ClientOptions.clean_start to false.
    pub fn set_session_expiry_interval(&self, seconds: Option<u32>) -> Result<(), FacadeError> {
        self.inner
            .set_session_expiry_interval(seconds)
            .map_err(|e| FacadeError::Client(e.to_string()))
    }

    /// Connect and complete the MQTT handshake.
    pub async fn connect(&self) -> Result<ConnectionResult, FacadeError> {
        let result = self
            .inner
            .connect()
            .await
            .map_err(|e| FacadeError::Client(e.to_string()))?;
        Ok(ConnectionResult {
            session_present: result.session_present,
            reason_code: result.reason_code,
        })
    }

    /// Start a CONNECT without waiting for its handshake. At most one started
    /// operation per client may be pending. Poll the returned handle.
    pub async fn start_connect(self: Arc<Self>) -> Result<Arc<ClientOperation>, FacadeError> {
        let permit = self
            .operation_slot
            .clone()
            .try_acquire_owned()
            .map_err(|_| FacadeError::Client("another started operation is pending".into()))?;
        Ok(ClientOperation::spawn(permit, async move {
            let result = self.connect().await?;
            Ok(OperationResult::Connected {
                session_present: result.session_present,
                reason_code: result.reason_code,
            })
        }))
    }

    /// Start a SUBSCRIBE without waiting for SUBACK.
    pub async fn start_subscribe(
        self: Arc<Self>,
        topic_filter: String,
        quality: u8,
    ) -> Result<Arc<ClientOperation>, FacadeError> {
        qos(quality)?;
        let permit = self
            .operation_slot
            .clone()
            .try_acquire_owned()
            .map_err(|_| FacadeError::Client("another started operation is pending".into()))?;
        Ok(ClientOperation::spawn(permit, async move {
            let reason_code = self.subscribe(topic_filter, quality).await?;
            Ok(OperationResult::Subscribed { reason_code })
        }))
    }

    /// Start a PUBLISH without waiting for its QoS handshake.
    pub async fn start_publish(
        self: Arc<Self>,
        topic: String,
        payload: Vec<u8>,
        quality: u8,
        retain: bool,
    ) -> Result<Arc<ClientOperation>, FacadeError> {
        qos(quality)?;
        let permit = self
            .operation_slot
            .clone()
            .try_acquire_owned()
            .map_err(|_| FacadeError::Client("another started operation is pending".into()))?;
        Ok(ClientOperation::spawn(permit, async move {
            self.publish(topic, payload, quality, retain).await?;
            Ok(OperationResult::Published)
        }))
    }

    /// Start an UNSUBSCRIBE without waiting for UNSUBACK. It shares the
    /// single-flight slot and cancellation semantics of other started operations.
    pub async fn start_unsubscribe(
        self: Arc<Self>,
        topic_filter: String,
    ) -> Result<Arc<ClientOperation>, FacadeError> {
        let permit = self
            .operation_slot
            .clone()
            .try_acquire_owned()
            .map_err(|_| FacadeError::Client("another started operation is pending".into()))?;
        Ok(ClientOperation::spawn(permit, async move {
            self.unsubscribe(topic_filter).await?;
            Ok(OperationResult::Unsubscribed)
        }))
    }

    /// True if the connection is currently established.
    pub fn is_connected(&self) -> bool {
        self.inner.is_connected()
    }

    /// Replace the incoming-message queue capacity; zero disables it.
    pub fn enable_message_queue(&self, capacity: u32) {
        self.inner.enable_message_queue(capacity);
    }

    /// Messages the pull queue discarded without delivering them, since this
    /// client was created or `take_dropped_messages` was last called.
    ///
    /// Counts the oldest message displaced by a full queue and messages removed
    /// when `enable_message_queue` shrinks the queue or sets it to zero. A slow
    /// puller therefore loses history, never memory, and can observe that it
    /// did. The count is per client, survives reconnect, and does not identify
    /// the lost messages.
    pub fn dropped_messages(&self) -> u64 {
        self.inner.dropped_messages()
    }

    /// Read `dropped_messages` and reset the counter to zero. Queued messages,
    /// the queue capacity and the connection are unaffected.
    pub fn take_dropped_messages(&self) -> u64 {
        self.inner.take_dropped_messages()
    }

    /// The latest connection-loss reason, if one has been recorded.
    pub fn last_disconnect_reason(&self) -> Option<String> {
        self.inner.last_disconnect_reason()
    }

    /// Subscribe, returning the broker's reason code.
    pub async fn subscribe(&self, topic_filter: String, quality: u8) -> Result<u8, FacadeError> {
        self.inner
            .subscribe(topic_filter, qos(quality)?)
            .await
            .map(|r| r.reason_code)
            .map_err(|e| FacadeError::Client(e.to_string()))
    }

    /// Publish an MQTT message at QoS 0, 1 or 2.
    pub async fn publish(
        &self,
        topic: String,
        payload: Vec<u8>,
        quality: u8,
        retain: bool,
    ) -> Result<(), FacadeError> {
        self.inner
            .publish(topic, payload, qos(quality)?, retain)
            .await
            .map_err(|e| FacadeError::Client(e.to_string()))
    }

    /// Unsubscribe from a topic filter.
    pub async fn unsubscribe(&self, topic_filter: String) -> Result<(), FacadeError> {
        self.inner
            .unsubscribe(topic_filter)
            .await
            .map_err(|e| FacadeError::Client(e.to_string()))
    }

    /// Receive the next queued message or time out. Oldest messages are
    /// dropped on overflow, following the underlying client queue contract.
    pub async fn next_message(&self, timeout_ms: u32) -> Option<Message> {
        self.inner.next_message(timeout_ms).await.map(Into::into)
    }

    /// Disconnect and close the connection.
    pub async fn disconnect(&self) -> Result<(), FacadeError> {
        self.inner
            .disconnect()
            .await
            .map_err(|e| FacadeError::Client(e.to_string()))
    }
}

/// A queued authentication decision, including optional credentials.
#[derive(Clone, PartialEq, Eq, uniffi::Record)]
pub struct AuthRequest {
    /// Request identifier, valid only until answered or expired.
    pub id: u64,
    /// Connecting client ID.
    pub client_id: String,
    /// Optional username.
    pub username: Option<String>,
    /// Optional password bytes; handle as secret data.
    pub password: Option<Vec<u8>>,
}

impl std::fmt::Debug for AuthRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthRequest")
            .field("id", &self.id)
            .field("client_id", &self.client_id)
            .field("username", &self.username)
            .field("password", &"[REDACTED]")
            .finish()
    }
}

/// Topic operation requiring a queued policy decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum TopicAction {
    /// A PUBLISH, including Last Will admission at CONNECT.
    Publish,
    /// A subscription filter; shared subscriptions use the inner filter.
    Subscribe,
}

/// One outstanding topic decision. IDs are local to this broker and never reused.
#[derive(Debug, Clone, uniffi::Record)]
pub struct TopicRequest {
    /// ID to pass to `resolve_topic_request` while the request is live.
    pub id: u64,
    /// Exact MQTT client ID.
    pub client_id: String,
    /// Requested operation.
    pub action: TopicAction,
    /// Publish topic or subscription filter.
    pub topic: String,
}

/// An embedded broker with optional pull-style authentication.
#[derive(Debug, uniffi::Object)]
pub struct Broker {
    inner: mqtt_broker::MqttBroker,
    observations: Mutex<Option<Arc<observation::Queue<Observation>>>>,
    events: Mutex<Option<Arc<observation::Queue<BrokerEvent>>>>,
}

#[uniffi::export(async_runtime = "tokio")]
impl Broker {
    /// Create a TCP broker. With `allow_anonymous = false`, connections are
    /// denied unless the auth queue is enabled and a request is approved.
    #[uniffi::constructor]
    pub fn new(bind_address: String, port: u16, allow_anonymous: bool) -> Self {
        let mut config = mqtt_broker::MqttBrokerConfig::new(bind_address, port);
        config.allow_anonymous = allow_anonymous;
        Self {
            inner: mqtt_broker::MqttBroker::new(config),
            observations: Mutex::new(None),
            events: Mutex::new(None),
        }
    }

    /// Construct a broker with explicit settings. Invalid QoS is rejected
    /// before binding any listener.
    #[uniffi::constructor]
    pub fn with_options(options: BrokerOptions) -> Result<Self, FacadeError> {
        Ok(Self {
            inner: mqtt_broker::MqttBroker::new(options.into_rust()?),
            observations: Mutex::new(None),
            events: Mutex::new(None),
        })
    }

    /// Construct a broker with a validated exact-match policy installed before
    /// it can start. An empty rule set denies all topics; invalid configuration
    /// returns an error without creating a broker.
    #[uniffi::constructor]
    pub fn with_acl(options: BrokerOptions, rules: Vec<TopicRule>) -> Result<Self, FacadeError> {
        let acl = policy::TopicAcl::build(rules)?;
        let broker = Self::with_options(options)?;
        broker.inner.set_authorizer(Arc::new(acl));
        Ok(broker)
    }

    /// Replace the topic policy with exact-match allow rules. Up to 4096
    /// rules are accepted; an empty policy denies every publish, will and
    /// subscription. Invalid rules leave the previous policy unchanged.
    /// In-flight checks may still finish using the previous policy. Without
    /// an installed policy, the underlying broker allows topics.
    pub fn set_topic_acl(&self, rules: Vec<TopicRule>) -> Result<(), FacadeError> {
        let acl = policy::TopicAcl::build(rules)?;
        self.inner.set_authorizer(Arc::new(acl));
        Ok(())
    }

    /// Experimental bounded enhanced-auth decision queue. Capacity is
    /// clamped to 1024; zero disables. Mode changes cancel pending work.
    /// The broker also uses a 64 MiB logical budget; it is not a total-memory
    /// bound. Callers must bound and expire method-specific transcript state.
    pub fn configure_enhanced_auth_queue(&self, capacity: u32) {
        self.inner.configure_queued_enhanced_auth(capacity);
    }

    /// Pull a broker-side authentication round. The attempt ID correlates all
    /// rounds, even for simultaneous connections sharing a client ID.
    pub async fn next_enhanced_auth_request(&self, timeout_ms: u32) -> Option<BrokerAuthRequest> {
        self.inner
            .next_queued_enhanced_auth(timeout_ms)
            .await
            .map(|(id, request)| BrokerAuthRequest {
                id,
                attempt_id: request.attempt_id,
                client_id: request.client_id,
                method: request.method,
                round: request.round,
                data: request.data,
            })
    }

    /// Resolve a live pulled broker round. Failure denies; Continue sends AUTH;
    /// Success sends CONNACK after lifecycle and Will-policy checks.
    pub fn resolve_enhanced_auth_request(
        &self,
        id: u64,
        outcome: BrokerAuthOutcome,
        data: Option<Vec<u8>>,
    ) -> bool {
        let outcome = match outcome {
            BrokerAuthOutcome::Continue => mqtt_broker::EnhancedAuthOutcome::Continue,
            BrokerAuthOutcome::Success => mqtt_broker::EnhancedAuthOutcome::Success,
            BrokerAuthOutcome::Failure => mqtt_broker::EnhancedAuthOutcome::Failure,
        };
        self.inner
            .resolve_queued_enhanced_auth(id, mqtt_broker::EnhancedAuthStepV2 { outcome, data })
    }

    /// Configure dynamic topic decisions before start. Capacity 1..=4096
    /// bounds all unresolved requests, including those already pulled. The
    /// byte budget (1..=64 MiB) charges all outstanding requests for twice their
    /// full wire-packet size, existing read-buffer capacity, 4097 bytes reserved
    /// read-ahead, decoded property/filter vector slots, TLS/WebSocket
    /// transport reservations, and the request's client ID and topic/filter.
    /// It does not bound allocator overhead, all decoded metadata, read-buffer
    /// spare-capacity growth, pre-admission parsing or consumer copies.
    /// Timeout must be 1..=30,000 milliseconds.
    /// Overflow, timeout, cancellation and broker shutdown deny. A synchronous
    /// ACL and this queue cannot be installed together; `set_topic_acl` replaces
    /// the queue and denies its outstanding requests. Once a synchronous ACL is
    /// installed, a new broker is required to switch back to queued mode.
    /// Consumers must poll and answer concurrently with clients; generated
    /// Blood async wrappers block the calling thread.
    pub fn configure_topic_queue(
        &self,
        capacity: u32,
        max_bytes: u32,
        timeout_ms: u32,
    ) -> Result<(), FacadeError> {
        if self
            .inner
            .configure_topic_queue(capacity, max_bytes, timeout_ms)
        {
            Ok(())
        } else {
            Err(FacadeError::Broker("topic queue requires a stopped broker without a synchronous ACL, capacity 1..=4096, byte budget 1..=64 MiB and timeout 1..=30000 ms".into()))
        }
    }

    /// Pull one topic request, or return none on timeout or queue shutdown.
    pub async fn next_topic_request(&self, timeout_ms: u32) -> Option<TopicRequest> {
        self.inner
            .next_topic_request(timeout_ms)
            .await
            .map(|request| TopicRequest {
                id: request.id,
                client_id: request.client_id,
                action: match request.action {
                    mqtt_broker::TopicAction::Publish => TopicAction::Publish,
                    mqtt_broker::TopicAction::Subscribe => TopicAction::Subscribe,
                },
                topic: request.topic,
            })
    }

    /// Resolve a pulled request. Returns false for unknown, unread, late,
    /// duplicate, cancelled or shutdown requests.
    pub fn resolve_topic_request(&self, id: u64, allow: bool) -> bool {
        self.inner.resolve_topic_request(id, allow)
    }

    /// Install or replace a bounded event queue. Capacity is 1..=4096;
    /// `max_event_bytes` limits combined text bytes in an event. Full or
    /// oversized events are dropped without waiting. Replacing the queue
    /// discards its pending events and resets its drop counter.
    pub fn enable_event_queue(
        &self,
        capacity: u32,
        max_event_bytes: u32,
    ) -> Result<(), FacadeError> {
        let (queue, listener) = observation::event_queue(capacity, max_event_bytes)?;
        let mut current = self
            .events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.inner.set_event_listener(listener);
        *current = Some(queue);
        Ok(())
    }

    /// Pull the next broker lifecycle or publish event, or time out.
    pub async fn next_event(&self, timeout_ms: u32) -> Option<BrokerEvent> {
        let queue = self
            .events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        match queue {
            Some(queue) => queue.next(timeout_ms).await,
            None => None,
        }
    }

    /// Number of oversized or full-queue events dropped since installation.
    pub fn dropped_events(&self) -> u64 {
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .map_or(0, |queue| queue.dropped())
    }

    /// Install or replace the payload-observation queue. Capacity is 1..=4096;
    /// `max_event_bytes` limits combined client ID, topic and payload bytes.
    /// Full/oversized events are dropped, not waited on. Replacement discards
    /// queued events and resets the dropped counter.
    pub fn enable_observation_queue(
        &self,
        capacity: u32,
        max_event_bytes: u32,
    ) -> Result<(), FacadeError> {
        let (queue, observer) = observation::observation_queue(capacity, max_event_bytes)?;
        let mut current = self
            .observations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.inner.set_message_observer(observer);
        *current = Some(queue);
        Ok(())
    }

    /// Pull an observed publication including its payload, or time out.
    pub async fn next_observation(&self, timeout_ms: u32) -> Option<Observation> {
        let queue = self
            .observations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        match queue {
            Some(queue) => queue.next(timeout_ms).await,
            None => None,
        }
    }

    /// Number of oversized or full-queue observations dropped since the most
    /// recent queue installation. Saturates at `u64::MAX`.
    pub fn dropped_observations(&self) -> u64 {
        self.observations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .map_or(0, |queue| queue.dropped())
    }

    /// Enable a bounded auth queue. Overflow and timed-out requests are denied.
    /// A zero capacity disables the queue; the configured anonymous policy
    /// then applies. Consumers must poll concurrently with connecting clients.
    pub fn enable_auth_queue(&self, capacity: u32) {
        self.inner.enable_auth_queue(capacity);
    }

    /// Receive the next auth request or time out.
    pub async fn next_auth_request(&self, timeout_ms: u32) -> Option<AuthRequest> {
        self.inner
            .next_auth_request(timeout_ms)
            .await
            .map(|request| AuthRequest {
                id: request.id,
                client_id: request.client_id,
                username: request.username,
                password: request.password,
            })
    }

    /// Resolve a live request; false means unknown or expired.
    pub fn resolve_auth_request(&self, id: u64, allow: bool) -> bool {
        self.inner.resolve_auth_request(id, allow)
    }

    /// Start accepting TCP connections.
    pub async fn start(&self) -> Result<(), FacadeError> {
        self.inner
            .start()
            .await
            .map_err(|e| FacadeError::Broker(e.to_string()))
    }

    /// Stop the broker and connected clients.
    pub async fn stop(&self) -> Result<(), FacadeError> {
        self.inner
            .stop()
            .await
            .map_err(|e| FacadeError::Broker(e.to_string()))
    }

    /// The bound TCP port, or none if not listening.
    pub fn bound_port(&self) -> Option<u16> {
        self.inner.bound_port()
    }

    /// Bound cleartext WebSocket port, or none if not listening.
    pub fn bound_ws_port(&self) -> Option<u16> {
        self.inner.bound_ws_port()
    }

    /// Bound TLS port, or none if not listening.
    pub fn bound_tls_port(&self) -> Option<u16> {
        self.inner.bound_tls_port()
    }

    /// Whether the embedded broker is currently running.
    pub fn is_running(&self) -> bool {
        self.inner.is_running()
    }

    /// Number of connected clients.
    pub fn client_count(&self) -> u32 {
        self.inner.client_count()
    }
}
