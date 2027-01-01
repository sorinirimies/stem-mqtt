//! Shared broker state — [`BrokerState`] composes the three subsystems
//! ([`SessionRegistry`], [`RetainStore`], [`EventHub`]) and owns only the
//! logic that genuinely spans more than one of them (will delivery on
//! disconnect, retained-message replay on subscribe). Everything else is a
//! direct call into whichever subsystem owns it — see `connection.rs`.
//! [`MqttBroker`] itself is the thin UniFFI-exported handle: bind sockets,
//! spawn per-connection tasks, expose start/stop/status.

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mqtt_client::support::LockExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;

use crate::auth_queue::AuthQueue;
use crate::config::{
    MqttAuthProvider, MqttBrokerConfig, MqttBrokerEventListener, MqttEnhancedAuthProvider,
    SharedAuthProvider, SharedEnhancedAuth,
};
use crate::connection::handle_connection;
use crate::error::{MqttBrokerError, MqttBrokerResult};
use crate::events::{BrokerEvent, EventHub};
use crate::registry::SessionRegistry;
use crate::retain::RetainStore;
use crate::session::QueuedMessage;
use crate::ws::WsByteStream;

/// State shared by every connection task belonging to one [`MqttBroker`].
///
/// Deliberately *not* a single flat bag of fields: each subsystem
/// ([`Self::sessions`], [`Self::retained`], [`Self::events`]) is a
/// self-contained type that can be understood (and tested) on its own.
/// `BrokerState` itself only holds the config plus the handful of
/// operations that need to coordinate two subsystems at once.
/// Serializes lifecycle epochs and connection attachment/teardown. Future
/// queued-policy commits must take this lock before checking an epoch and a
/// connection ID. Lock order: commit -> session map -> session -> index;
/// retained-store locks, when needed, are acquired after the commit gate. Never
/// hold this guard across an await, foreign callback, or socket I/O.
#[derive(Default)]
pub(crate) struct CommitState {
    pub epoch: u64,
    pub running: bool,
    pub policy_generation: Arc<()>,
    pub auth_generation: Arc<()>,
    pub enhanced_auth_generation: Arc<()>,
}

/// Snapshot of both broker policy mode and queue lifecycle, held across a
/// decision and checked again at commit.
pub(crate) struct TopicPolicyTicket {
    pub policy_generation: Arc<()>,
    pub queue_generation: Arc<()>,
    pub timeout: Duration,
}

pub(crate) struct BrokerState {
    pub commit: Mutex<CommitState>,
    pub config: MqttBrokerConfig,
    pub sessions: SessionRegistry,
    pub retained: RetainStore,
    pub auth_provider: Mutex<Option<SharedAuthProvider>>,
    pub enhanced_auth: Mutex<Option<SharedEnhancedAuth>>,
    pub queued_enhanced_auth: Arc<
        mqtt_client::decision_queue::DecisionQueue<
            crate::queued_auth::Request,
            crate::EnhancedAuthStepV2,
        >,
    >,
    /// Retained through callback completion, even if an exchange times out.
    pub enhanced_auth_callbacks: Arc<Semaphore>,
    pub authorizer: Mutex<Option<crate::config::SharedAuthorizer>>,
    pub observer: Mutex<Option<crate::config::SharedObserver>>,
    pub events: EventHub,
    /// Pull-style authentication (see [`crate::auth_queue`]).
    pub auth_requests: AuthQueue,
    pub topic_requests: Arc<crate::topic_queue::TopicQueue>,
    /// Bounds sockets that haven't completed CONNECT yet (see
    /// [`MAX_UNAUTHENTICATED_CONNECTIONS`]).
    pub handshakes: Arc<Semaphore>,
}

// Manual: the auth providers are foreign trait objects, and the config can
// hold credentials.
impl std::fmt::Debug for BrokerState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BrokerState").finish_non_exhaustive()
    }
}

impl BrokerState {
    pub(crate) fn new(config: MqttBrokerConfig) -> Self {
        let retained = RetainStore::new(config.max_retained_messages);
        BrokerState {
            commit: Mutex::new(CommitState::default()),
            config,
            sessions: SessionRegistry::new(),
            retained,
            auth_provider: Mutex::new(None),
            enhanced_auth: Mutex::new(None),
            queued_enhanced_auth: Arc::new(mqtt_client::decision_queue::DecisionQueue::default()),
            enhanced_auth_callbacks: Arc::new(Semaphore::new(MAX_UNAUTHENTICATED_CONNECTIONS)),
            authorizer: Mutex::new(None),
            observer: Mutex::new(None),
            events: EventHub::new(),
            auth_requests: AuthQueue::default(),
            topic_requests: Arc::new(crate::topic_queue::TopicQueue::default()),
            handshakes: Arc::new(Semaphore::new(MAX_UNAUTHENTICATED_CONNECTIONS)),
        }
    }

    pub fn client_count(&self) -> u32 {
        self.sessions.client_count()
    }

    /// Capture queued-policy mode and its lifecycle under the commit gate.
    pub fn topic_policy_ticket(&self, epoch: u64) -> Option<TopicPolicyTicket> {
        let commit = self.commit.lock_safe();
        if !commit.running || commit.epoch != epoch {
            return None;
        }
        self.topic_requests
            .ticket()
            .map(|(queue_generation, timeout)| TopicPolicyTicket {
                policy_generation: commit.policy_generation.clone(),
                queue_generation,
                timeout,
            })
    }

    /// Detach `client_id`'s connection (delegating the session
    /// bookkeeping to [`SessionRegistry::detach`]) and, if it disconnected
    /// ungracefully with a Last Will configured, publish that will —
    /// retaining it first if requested. Spans [`SessionRegistry`] and
    /// [`RetainStore`], so it lives here rather than on either subsystem
    /// alone.
    ///
    /// `conn_id` identifies the *connection* being torn down: if a newer
    /// connection has since taken the client id over, this is a no-op (see
    /// [`SessionRegistry::detach`]).
    pub fn detach_session(&self, client_id: &str, conn_id: u64, epoch: u64, graceful: bool) {
        let will = {
            let commit = self.commit.lock_safe();
            // A detach first committed after stop/restart cannot admit a
            // will. A will admitted before stop may finish its callback and
            // fan-out after stop or restart; neither runs under this gate.
            let graceful = graceful || !commit.running || commit.epoch != epoch;
            self.sessions.detach(client_id, conn_id, graceful)
        };
        let Some(will) = will else {
            return;
        };

        let message = QueuedMessage {
            topic: will.topic,
            payload: will.payload,
            qos: will.qos,
            retain: will.retain,
        };
        if message.retain {
            self.retained.update(&message.to_publish(None, false));
        }
        self.observe(client_id, &message);
        self.sessions.fan_out(client_id, &message);
    }

    /// Whether `client_id` may do `action` on `topic`: always, when no authorizer is registered; a panicking one
    /// denies.
    pub fn authorized(
        &self,
        client_id: &str,
        action: crate::config::TopicAction,
        topic: &str,
    ) -> bool {
        let Some(authorizer) = self.authorizer.lock_safe().clone() else {
            return true;
        };
        mqtt_client::support::guard_callback("authorize", || {
            authorizer.authorize(client_id.to_owned(), action, topic.to_owned())
        })
        .unwrap_or(false)
    }

    /// Shows an accepted message to the observer, if one is registered.
    pub fn observe(&self, publisher_id: &str, message: &QueuedMessage) {
        let Some(observer) = self.observer.lock_safe().clone() else {
            return;
        };
        let observed = crate::config::ObservedMessage {
            topic: message.topic.clone(),
            payload: message.payload.to_vec(),
            qos: message.qos.into(),
            retain: message.retain,
        };
        let _ = mqtt_client::support::guard_callback("on_message", || {
            observer.on_message(publisher_id.to_owned(), observed);
        });
    }
}

/// Most sockets that may be open at once *before* they have completed CONNECT
/// (TCP, TLS or WebSocket handshake included). `max_clients` only counts
/// attached sessions, so without this a flood of silent connections could
/// exhaust file descriptors and tasks. A connection gives its slot back the
/// moment it attaches; excess sockets are closed immediately.
pub const MAX_UNAUTHENTICATED_CONNECTIONS: usize = 1024;

/// Held by a connection until it has attached a session.
pub(crate) type HandshakePermit = OwnedSemaphorePermit;

/// How long a peer gets to finish a TLS / WebSocket handshake before it's
/// dropped. Without a bound, a client that opens a socket and goes silent
/// would hold a task and a file descriptor forever.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// How long an accept loop backs off after an `accept()` error before
/// trying again.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

#[derive(Debug)]
/// What a started broker owns; present exactly while it's running.
struct Running {
    tasks: Vec<JoinHandle<()>>,
    /// The plain-TCP port; `None` with `tls_only`.
    port: Option<u16>,
    ws_port: Option<u16>,
    tls_port: Option<u16>,
}

impl Running {
    fn abort_tasks(&self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// A running (or not-yet-started) MQTT broker instance, speaking both MQTT
/// 3.1.1 and MQTT 5.0 — the protocol version is negotiated independently
/// per connection from each client's CONNECT packet.
///
/// Dropping a broker stops it (listeners are closed and live connections
/// told to shut down); there is no way to reach a broker that has no
/// remaining handle, so leaving it running would just leak its ports.
#[derive(Debug, uniffi::Object)]
pub struct MqttBroker {
    state: Arc<BrokerState>,
    /// Serialises `start`/`stop` so two concurrent calls can't both pass the
    /// "already running?" check. Held across `.await`, hence tokio's mutex.
    lifecycle: tokio::sync::Mutex<()>,
    running: Mutex<Option<Running>>,
}

#[uniffi::export(async_runtime = "tokio")]
impl MqttBroker {
    #[uniffi::constructor]
    pub fn new(config: MqttBrokerConfig) -> Self {
        MqttBroker {
            state: Arc::new(BrokerState::new(config)),
            lifecycle: tokio::sync::Mutex::new(()),
            running: Mutex::new(None),
        }
    }

    /// Register a pluggable authentication provider. Must be called before
    /// [`start`](Self::start) to affect connections made right away, but
    /// may be replaced at any time.
    pub fn set_auth_provider(&self, provider: Arc<dyn MqttAuthProvider>) {
        let old = {
            let mut commit = self.state.commit.lock_safe();
            let old = self.state.auth_provider.lock_safe().replace(provider);
            self.state.auth_requests.invalidate();
            commit.auth_generation = Arc::new(());
            old
        };
        drop(old);
    }

    /// Register topic authorisation (see [`MqttAuthorizer`](crate::MqttAuthorizer)); may be replaced at any time. With
    /// none registered every authenticated client may use every topic.
    pub fn set_authorizer(&self, authorizer: Arc<dyn crate::MqttAuthorizer>) {
        let old = {
            let mut commit = self.state.commit.lock_safe();
            let old = self.state.authorizer.lock_safe().replace(authorizer);
            self.state.topic_requests.disable();
            commit.policy_generation = Arc::new(());
            old
        };
        // A foreign object's destructor must not run under the commit gate.
        drop(old);
    }

    /// Register an observer that sees every accepted message with its payload (see
    /// [`MqttMessageObserver`](crate::MqttMessageObserver)), so an embedding program needs no client of its own.
    pub fn set_message_observer(&self, observer: Arc<dyn crate::MqttMessageObserver>) {
        *self.state.observer.lock_safe() = Some(observer);
    }

    /// Pull-style authentication for runtimes that can't implement
    /// [`MqttAuthProvider`] (Dart, Haskell). Once enabled — and with no
    /// provider set — every CONNECT is queued as an [`AuthRequest`](crate::AuthRequest)
    /// for [`next_auth_request`](Self::next_auth_request); answer it with
    /// [`resolve_auth_request`](Self::resolve_auth_request). A request left
    /// unanswered for 10 seconds or exceeding the outstanding count or byte
    /// budget is **denied**. Capacity counts pulled and resolved-but-not-reaped
    /// requests, is clamped to 4096, and the shared logical byte budget is
    /// 64 MiB. `0` disables the queue (and denies anything waiting); the broker
    /// then falls back to `allow_anonymous`. Reconfiguration invalidates pending
    /// decisions. The byte budget is not a total-memory bound.
    pub fn enable_auth_queue(&self, capacity: u32) {
        let mut commit = self.state.commit.lock_safe();
        self.state.auth_requests.enable(capacity as usize);
        commit.auth_generation = Arc::new(());
    }

    /// The next CONNECT awaiting a decision, waiting up to `timeout_ms`
    /// milliseconds; `None` if none arrived. Requires
    /// [`enable_auth_queue`](Self::enable_auth_queue).
    pub async fn next_auth_request(&self, timeout_ms: u32) -> Option<crate::AuthRequest> {
        self.state
            .auth_requests
            .next(Duration::from_millis(u64::from(timeout_ms)))
            .await
    }

    /// Admit (`allow = true`) or refuse the CONNECT behind request `id`.
    /// Returns `false` if the request is unknown or already expired.
    pub fn resolve_auth_request(&self, id: u64, allow: bool) -> bool {
        self.state.auth_requests.resolve(id, allow)
    }

    /// Register the MQTT 5.0 enhanced-authentication provider (multi-round
    /// challenge/response during CONNECT). Without one, a CONNECT that names
    /// an `Authentication Method` is refused with "Bad authentication method".
    /// Replacing the provider fences an old result that has not attached yet.
    /// A callback already running may continue after timeout or replacement;
    /// its global enhanced-auth callback slot is held until it returns, and
    /// saturation denies new steps.
    pub fn set_enhanced_auth_provider(&self, provider: Arc<dyn MqttEnhancedAuthProvider>) {
        let old = {
            let mut commit = self.state.commit.lock_safe();
            let old = self
                .state
                .enhanced_auth
                .lock_safe()
                .replace(crate::config::SharedEnhancedAuth::Legacy(provider));
            self.state.queued_enhanced_auth.configure(0);
            commit.enhanced_auth_generation = Arc::new(());
            old
        };
        drop(old);
    }

    /// Register a presence-aware enhanced-authentication provider, replacing
    /// either kind of previous provider. Pending old results are fenced exactly
    /// as with [`Self::set_enhanced_auth_provider`].
    pub fn set_enhanced_auth_provider_v2(
        &self,
        provider: Arc<dyn crate::MqttEnhancedAuthProviderV2>,
    ) {
        let old = {
            let mut commit = self.state.commit.lock_safe();
            let old = self
                .state
                .enhanced_auth
                .lock_safe()
                .replace(crate::config::SharedEnhancedAuth::PresenceAware(provider));
            self.state.queued_enhanced_auth.configure(0);
            commit.enhanced_auth_generation = Arc::new(());
            old
        };
        drop(old);
    }

    /// Register a listener for connect/disconnect/publish events.
    pub fn set_event_listener(&self, listener: Arc<dyn MqttBrokerEventListener>) {
        self.state.events.set_listener(listener);
    }

    /// Pull-style alternative to [`set_event_listener`](Self::set_event_listener)
    /// for runtimes that can't receive callbacks from Rust threads (Dart,
    /// Haskell): keep up to `capacity` events for [`next_event`](Self::next_event).
    /// `0` turns the queue off; when it fills up the oldest event is dropped.
    pub fn enable_event_queue(&self, capacity: u32) {
        self.state.events.queue.enable(capacity as usize);
    }

    /// The next queued [`BrokerEvent`], waiting up to `timeout_ms`
    /// milliseconds; `None` if none arrived. Requires
    /// [`enable_event_queue`](Self::enable_event_queue).
    pub async fn next_event(&self, timeout_ms: u32) -> Option<BrokerEvent> {
        self.state
            .events
            .queue
            .next(Duration::from_millis(u64::from(timeout_ms)))
            .await
    }

    /// Bind the listening socket(s) and start accepting connections. Also
    /// binds a second, MQTT-over-WebSocket listener on `config.ws_port` and
    /// a TLS listener on `config.tls` when those are configured.
    ///
    /// All-or-nothing: every socket is bound (and the TLS configuration
    /// validated) *before* anything starts accepting, so a failure — say
    /// the WebSocket port is taken — leaves the broker cleanly stopped
    /// instead of half-running with some listeners already live.
    pub async fn start(&self) -> MqttBrokerResult<()> {
        let _lifecycle = self.lifecycle.lock().await;
        if self.running.lock_safe().is_some() {
            return Err(MqttBrokerError::AlreadyRunning);
        }
        let config = &self.state.config;
        if config.allow_anonymous
            && self.state.auth_provider.lock_safe().is_none()
            && self.state.enhanced_auth.lock_safe().is_none()
            && config.tls.is_none()
            && !is_loopback(&config.bind_address)
        {
            tracing::warn!(
                bind = %config.bind_address,
                "broker is open to anonymous, unencrypted clients on a non-loopback address; \
                 set allow_anonymous = false with an auth provider, or enable TLS"
            );
        }

        // ── Bind everything first ────────────────────────────────────────
        let tls = match &config.tls {
            Some(tls_config) => {
                let acceptor =
                    crate::tls::build_acceptor(tls_config).map_err(MqttBrokerError::Tls)?;
                Some((acceptor, bind(&config.bind_address, tls_config.port).await?))
            }
            None => None,
        };
        // with `tls_only` nothing listens in the clear
        let tcp = match &config.tls {
            Some(t) if t.tls_only => None,
            _ => Some(bind(&config.bind_address, config.port).await?),
        };
        let ws = match config.ws_port {
            Some(port) => Some(bind(&config.bind_address, port).await?),
            None => None,
        };

        // Bind first, then publish the new epoch and reopen atomically with
        // respect to old handshakes and shutdown. Refuse rather than reuse an
        // epoch if the sequence is ever exhausted.
        let epoch = {
            let mut commit = self.state.commit.lock_safe();
            let epoch = commit
                .epoch
                .checked_add(1)
                .ok_or_else(|| MqttBrokerError::Io("broker lifecycle epoch exhausted".into()))?;
            self.state.sessions.reopen();
            self.state.auth_requests.start();
            self.state.topic_requests.start();
            commit.epoch = epoch;
            commit.running = true;
            epoch
        };

        let mut running = Running {
            tasks: Vec::new(),
            port: tcp.as_ref().map(|l| local_port(l, config.port)),
            ws_port: ws.as_ref().map(|l| local_port(l, 0)),
            tls_port: tls.as_ref().map(|(_, l)| local_port(l, 0)),
        };

        // ── Then start accepting ─────────────────────────────────────────
        let state = self.state.clone();
        let limiter = self.state.handshakes.clone();
        if let Some(tcp) = tcp {
            running.tasks.push(spawn_accept_loop(
                tcp,
                "tcp",
                limiter.clone(),
                move |stream, peer, permit| {
                    handle_connection(
                        state.clone(),
                        stream,
                        peer,
                        permit,
                        crate::tls::Peer::Plain,
                        epoch,
                        0,
                    )
                },
            ));
        }

        if let Some(listener) = ws {
            let state = self.state.clone();
            running.tasks.push(spawn_accept_loop(
                listener,
                "ws",
                limiter.clone(),
                move |stream, peer, permit| {
                    accept_ws_connection(state.clone(), stream, peer, permit, epoch)
                },
            ));
        }

        if let Some((acceptor, listener)) = tls {
            let state = self.state.clone();
            running.tasks.push(spawn_accept_loop(
                listener,
                "tls",
                limiter.clone(),
                move |stream, peer, permit| {
                    accept_tls_connection(
                        state.clone(),
                        acceptor.clone(),
                        stream,
                        peer,
                        permit,
                        epoch,
                    )
                },
            ));
        }

        let state = self.state.clone();
        let interval = config.redelivery_interval();
        let expiry = config.session_expiry();
        running.tasks.push(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            // The first tick fires immediately; skip it so we don't sweep
            // an empty registry the instant the broker starts.
            ticker.tick().await;
            loop {
                ticker.tick().await;
                state.sessions.retry_pending(interval);
                if let Some(ttl) = expiry {
                    let removed = state.sessions.sweep_expired(ttl);
                    if removed > 0 {
                        tracing::info!(removed, "expired offline sessions");
                    }
                }
            }
        }));

        *self.running.lock_safe() = Some(running);
        Ok(())
    }

    /// Stop the broker: close the listening sockets and ask every
    /// connected client's connection to shut down. Sessions that persist
    /// across disconnects (`clean_start = false`) are kept in memory, so a
    /// later [`start`](Self::start) resumes them. Calling `stop()` on a
    /// broker that isn't running is a no-op.
    ///
    /// Stop prevents new packet commits and Will admission for the old
    /// lifecycle, but does not wait for foreign callbacks or fan-out that
    /// were already admitted. Such work, including a Will admitted before
    /// stop, may finish after stop or after a subsequent restart.
    pub async fn stop(&self) -> MqttBrokerResult<()> {
        let _lifecycle = self.lifecycle.lock().await;
        self.shutdown();
        Ok(())
    }

    pub fn is_running(&self) -> bool {
        self.running.lock_safe().is_some()
    }

    /// Number of currently connected clients.
    pub fn client_count(&self) -> u32 {
        self.state.client_count()
    }

    /// The plain-TCP port actually bound (useful when `config.port == 0` was used
    /// to request an ephemeral port, e.g. in tests). `None` when the broker is
    /// not running, or runs with [`BrokerTlsConfig::tls_only`](crate::BrokerTlsConfig::tls_only).
    pub fn bound_port(&self) -> Option<u16> {
        self.running.lock_safe().as_ref().and_then(|r| r.port)
    }

    /// The WebSocket port actually bound, if `config.ws_port` is set.
    pub fn bound_ws_port(&self) -> Option<u16> {
        self.running.lock_safe().as_ref().and_then(|r| r.ws_port)
    }

    /// The TLS port actually bound, if `config.tls` is set.
    pub fn bound_tls_port(&self) -> Option<u16> {
        self.running.lock_safe().as_ref().and_then(|r| r.tls_port)
    }
}

impl MqttBroker {
    /// Native-only experimental queue. Zero disables; enabling replaces any
    /// callback provider and mode changes fence in-flight authentication.
    #[doc(hidden)]
    pub fn configure_queued_enhanced_auth(&self, capacity: u32) {
        let old = {
            let mut commit = self.state.commit.lock_safe();
            self.state.queued_enhanced_auth.configure(capacity as usize);
            let replacement = (capacity > 0).then(|| {
                crate::config::SharedEnhancedAuth::Queued(self.state.queued_enhanced_auth.clone())
            });
            let old = std::mem::replace(&mut *self.state.enhanced_auth.lock_safe(), replacement);
            commit.enhanced_auth_generation = Arc::new(());
            old
        };
        drop(old);
    }

    #[doc(hidden)]
    pub async fn next_queued_enhanced_auth(
        &self,
        timeout_ms: u32,
    ) -> Option<(u64, crate::queued_auth::Request)> {
        self.state
            .queued_enhanced_auth
            .next(Duration::from_millis(u64::from(timeout_ms)))
            .await
    }

    #[doc(hidden)]
    pub fn resolve_queued_enhanced_auth(&self, id: u64, step: crate::EnhancedAuthStepV2) -> bool {
        let len = step.data.as_ref().map_or(0, Vec::len);
        let capacity = step.data.as_ref().map_or(0, Vec::capacity);
        if len > u16::MAX as usize || capacity > u16::MAX as usize {
            return false;
        }
        let charge = capacity.saturating_add(std::mem::size_of::<crate::EnhancedAuthStepV2>());
        self.state.queued_enhanced_auth.resolve(id, step, charge)
    }

    /// Configure bounded pull-style topic authorization before starting.
    ///
    /// Returns false without changing the existing configuration if the broker
    /// is running, a synchronous authorizer is installed, capacity is outside
    /// 1..=4096, byte budget is outside 1..=64 MiB, or timeout is outside
    /// 1..=30,000 milliseconds. The
    /// byte budget charges each outstanding request, including requests
    /// already pulled or resolved but not reaped, for twice the complete
    /// wire-packet size, the current read-buffer capacity, 4097 bytes reserved for pipelined
    /// read-ahead, decoded property/filter vector slots, transport buffering
    /// reservations for TLS/WebSocket, and the request's client ID and topic
    /// strings. This is not a total-memory bound: allocator overhead, other
    /// decoded metadata, read-buffer spare-capacity growth, pre-admission parsing
    /// and consumer copies are excluded.
    /// Requests over capacity or byte budget, unresolved before timeout, cancelled, or
    /// outstanding at stop are denied. A subsequent `set_authorizer` replaces
    /// this mode and denies outstanding queued requests.
    ///
    /// This Rust-only API is deliberately separate from UniFFI callbacks.
    pub fn configure_topic_queue(&self, capacity: u32, max_bytes: u32, timeout_ms: u32) -> bool {
        let mut commit = self.state.commit.lock_safe();
        if commit.running || self.state.authorizer.lock_safe().is_some() {
            return false;
        }
        if !self.state.topic_requests.configure(
            capacity as usize,
            max_bytes as usize,
            Duration::from_millis(u64::from(timeout_ms)),
        ) {
            return false;
        }
        commit.policy_generation = Arc::new(());
        true
    }

    /// Pull one queued topic request, waiting at most `timeout_ms`. `None`
    /// means no request arrived or the queue lifecycle changed.
    pub async fn next_topic_request(&self, timeout_ms: u32) -> Option<crate::TopicRequest> {
        self.state
            .topic_requests
            .next(Duration::from_millis(u64::from(timeout_ms)))
            .await
    }

    /// Resolve a pulled request. Returns false if its ID is unknown, unread,
    /// expired, cancelled or already resolved.
    pub fn resolve_topic_request(&self, id: u64, allow: bool) -> bool {
        self.state.topic_requests.resolve(id, allow)
    }

    /// Synchronous core of `stop()`, shared with `Drop`.
    fn shutdown(&self) {
        if let Some(running) = self.running.lock_safe().take() {
            // Invalidate before signalling: a handshake finishing after this
            // point cannot attach, even if a subsequent start reopens sessions.
            {
                let mut commit = self.state.commit.lock_safe();
                commit.running = false;
                self.state.auth_requests.stop();
                self.state.queued_enhanced_auth.invalidate();
                self.state.topic_requests.stop();
            }
            running.abort_tasks();
            self.state.sessions.shutdown_all();
        }
    }
}

impl Drop for MqttBroker {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Whether `address` is a loopback literal (or `localhost`).
fn is_loopback(address: &str) -> bool {
    address.eq_ignore_ascii_case("localhost")
        || address
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

async fn bind(address: &str, port: u16) -> MqttBrokerResult<TcpListener> {
    Ok(TcpListener::bind((address, port)).await?)
}

/// The port `listener` is actually bound to (differs from the requested one
/// when `0` asked for an ephemeral port).
fn local_port(listener: &TcpListener, fallback: u16) -> u16 {
    listener.local_addr().map(|a| a.port()).unwrap_or(fallback)
}

/// Accept connections on `listener` forever, spawning `on_connection` for
/// each. One implementation for every transport (raw TCP, WebSocket, TLS):
/// they differ only in what they do with the accepted socket.
///
/// An `accept()` error (typically `EMFILE` under file-descriptor pressure,
/// or a connection reset between SYN and accept) is logged and retried
/// after a short pause instead of ending the loop — otherwise one
/// transient error would silently and permanently stop a listener while
/// [`MqttBroker::is_running`] kept reporting `true`.
fn spawn_accept_loop<F, Fut>(
    listener: TcpListener,
    transport: &'static str,
    limiter: Arc<Semaphore>,
    mut on_connection: F,
) -> JoinHandle<()>
where
    F: FnMut(TcpStream, String, HandshakePermit) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((stream, peer)) => {
                    let Ok(permit) = limiter.clone().try_acquire_owned() else {
                        tracing::warn!(%peer, transport, "too many unauthenticated connections; dropping");
                        continue; // `stream` drops, closing the socket
                    };
                    stream.set_nodelay(true).ok();
                    tokio::spawn(on_connection(stream, peer.to_string(), permit));
                }
                Err(e) => {
                    tracing::warn!(error = %e, transport, "accept() failed; retrying");
                    tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                }
            }
        }
    })
}

/// Complete the TLS handshake, then hand off to the same
/// [`handle_connection`] every raw-TCP connection goes through — it's
/// generic over the byte transport, so an already-decrypted
/// `tokio_rustls::server::TlsStream` works exactly like a raw `TcpStream`.
async fn accept_tls_connection(
    state: Arc<BrokerState>,
    acceptor: tokio_rustls::TlsAcceptor,
    stream: TcpStream,
    peer: String,
    permit: HandshakePermit,
    epoch: u64,
) {
    match tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
        Ok(Ok(tls_stream)) => {
            let identity = tls_stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|chain| chain.first())
                .and_then(|leaf| crate::tls::peer_identity(leaf.as_ref()));
            // TLS may buffer plaintext beyond what the MQTT reader has
            // consumed. Reserve one maximum packet plus framing slack.
            let transport_reservation = state
                .config
                .max_packet_size_bytes()
                .saturating_add(1024)
                .max(64 * 1024);
            handle_connection(
                state,
                tls_stream,
                peer,
                permit,
                crate::tls::Peer::Tls(identity),
                epoch,
                transport_reservation,
            )
            .await;
        }
        Ok(Err(e)) => tracing::debug!(%peer, error = %e, "TLS handshake failed"),
        Err(_) => tracing::debug!(%peer, "TLS handshake timed out"),
    }
}

/// Complete the WebSocket upgrade handshake (negotiating the `mqtt`
/// subprotocol per MQTT-5.0 §6.4.1), then hand off to the same
/// [`handle_connection`] every raw-TCP connection goes through.
async fn accept_ws_connection(
    state: Arc<BrokerState>,
    stream: TcpStream,
    peer: String,
    permit: HandshakePermit,
    epoch: u64,
) {
    // Cap a single WebSocket message/frame at the MQTT packet limit (plus
    // slack for framing), so the transport can't be used to buffer more than
    // the packet decoder itself would ever accept.
    let limit = state.config.max_packet_size_bytes().saturating_add(1024);
    let ws_config = tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default()
        .max_message_size(Some(limit))
        .max_frame_size(Some(limit));

    // The `Err` side of `accept_hdr_async`'s callback contract is
    // tungstenite's own `ErrorResponse` type (an HTTP response) — its size
    // isn't ours to shrink, so this lint doesn't apply here.
    #[allow(clippy::result_large_err)]
    let handshake = tokio_tungstenite::accept_hdr_async_with_config(
        stream,
        |req: &tokio_tungstenite::tungstenite::handshake::server::Request,
         mut response: tokio_tungstenite::tungstenite::handshake::server::Response| {
            use tokio_tungstenite::tungstenite::handshake::server::ErrorResponse;
            use tokio_tungstenite::tungstenite::http::HeaderValue;

            let offers_mqtt = req
                .headers()
                .get("sec-websocket-protocol")
                .and_then(|v| v.to_str().ok())
                .map(|v| v.split(',').any(|p| p.trim().eq_ignore_ascii_case("mqtt")))
                .unwrap_or(false);

            if !offers_mqtt {
                let mut resp: ErrorResponse = tokio_tungstenite::tungstenite::http::Response::new(
                    Some("expected Sec-WebSocket-Protocol: mqtt".to_string()),
                );
                *resp.status_mut() = tokio_tungstenite::tungstenite::http::StatusCode::BAD_REQUEST;
                return Err(resp);
            }
            response
                .headers_mut()
                .insert("sec-websocket-protocol", HeaderValue::from_static("mqtt"));
            Ok(response)
        },
        Some(ws_config),
    );
    let ws_stream = match tokio::time::timeout(HANDSHAKE_TIMEOUT, handshake).await {
        Ok(Ok(ws)) => ws,
        Ok(Err(e)) => {
            tracing::debug!(%peer, error = %e, "WebSocket handshake failed");
            return;
        }
        Err(_) => {
            tracing::debug!(%peer, "WebSocket handshake timed out");
            return;
        }
    };

    handle_connection(
        state,
        WsByteStream::new(ws_stream),
        peer,
        permit,
        crate::tls::Peer::Plain,
        epoch,
        limit,
    )
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn sockets_beyond_the_unauthenticated_limit_are_closed() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let limiter = Arc::new(Semaphore::new(2));
        // Handlers hold their permit forever, like silent pre-CONNECT peers.
        let task = spawn_accept_loop(
            listener,
            "test",
            limiter,
            |_stream, _peer, permit| async move {
                let _keep = permit;
                let _stream = _stream;
                std::future::pending::<()>().await;
            },
        );

        let a = TcpStream::connect(addr).await.unwrap();
        let b = TcpStream::connect(addr).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut c = TcpStream::connect(addr).await.unwrap();
        let mut byte = [0u8; 1];
        let n = tokio::time::timeout(Duration::from_secs(2), c.read(&mut byte))
            .await
            .expect("excess socket should be closed promptly")
            .unwrap_or(0);
        assert_eq!(n, 0, "third socket is dropped by the broker");
        drop((a, b));
        task.abort();
    }

    #[test]
    fn stale_detach_after_restart_cannot_publish_its_will() {
        use bytes::Bytes;
        use mqtt_client::protocol::connect::Will;
        use mqtt_client::protocol::properties::Properties;
        use mqtt_client::{MqttVersion, QoS};
        use tokio::sync::{mpsc, oneshot};

        let state = BrokerState::new(MqttBrokerConfig::new("127.0.0.1", 0));
        let attach = |client_id: &str| {
            let (sender, _rx) = mpsc::channel(1);
            let (shutdown, _shutdown_rx) = oneshot::channel();
            state
                .sessions
                .attach(crate::registry::AttachRequest {
                    client_id: client_id.into(),
                    version: MqttVersion::V5,
                    clean_start: true,
                    receive_maximum: u16::MAX,
                    will: Some(Will {
                        topic: "test/will".into(),
                        payload: Bytes::from_static(b"will"),
                        qos: QoS::AtLeastOnce,
                        retain: true,
                        properties: Properties::new(),
                        delay_interval: 0,
                    }),
                    max_queued: 0,
                    max_clients: 0,
                    sender,
                    budget: crate::session::OutboundBudget::new(1024),
                    shutdown,
                })
                .unwrap()
                .conn_id
        };
        let old = attach("old");
        {
            let mut commit = state.commit.lock_safe();
            commit.running = true;
            commit.epoch = 2;
        }
        state.detach_session("old", old, 1, false);
        assert!(state.retained.matching("test/will").is_empty());
        let current = attach("current");
        state.detach_session("current", current, 2, false);
        assert_eq!(state.retained.matching("test/will").len(), 1);
    }

    #[test]
    fn loopback_detection() {
        assert!(is_loopback("127.0.0.1") && is_loopback("::1") && is_loopback("localhost"));
        assert!(!is_loopback("0.0.0.0") && !is_loopback("::") && !is_loopback("192.168.1.2"));
    }
}
