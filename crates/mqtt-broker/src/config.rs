//! Broker configuration, authentication, and event-observation types
//! exposed across the UniFFI boundary.

use std::sync::Arc;
use std::time::Duration;

use mqtt_client::support::secs_or;

/// Default cap on a single inbound packet (fixed header + body): 1 MiB.
/// An unauthenticated peer can announce any size up to the protocol's
/// ~256 MiB maximum; without a cap each connection could force that much
/// buffering.
pub const DEFAULT_MAX_PACKET_SIZE: u32 = 1024 * 1024;

/// Default cap, in bytes, on the encoded packets queued for one client's
/// socket (see [`MqttBrokerConfig::max_outbound_queue`] for the packet-count
/// cap). Bounds a slow subscriber receiving large messages, which the count
/// alone would let grow to `count x max packet size`. Never below four
/// maximum-size packets.
pub const DEFAULT_MAX_OUTBOUND_BYTES: usize = 16 * 1024 * 1024;

/// Default number of encoded packets that may be queued for one client's
/// socket before further deliveries to it are dropped (see
/// [`MqttBrokerConfig::max_outbound_queue`]).
pub const DEFAULT_MAX_OUTBOUND_QUEUE: u32 = 4096;

/// MQTT Quality of Service level, as used in the broker's own API
/// ([`MqttBrokerConfig::max_qos`], [`MqttBrokerEventListener`], [`crate::BrokerEvent`]).
///
/// This is deliberately the **broker's own** enum rather than a re-export of
/// `mqtt_client::QoS`. A type defined in another crate is an *external type*
/// to UniFFI, and several binding generators (Node.js) can't handle those;
/// owning it makes `mqtt_broker`'s bindings fully self-contained in every
/// language — one package, no dependency on the client component's generated
/// code. The cost is a second `QoS` next to the client's (identical, with
/// lossless `From` conversions in Rust).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, uniffi::Enum)]
pub enum QoS {
    /// QoS 0 — fire and forget.
    AtMostOnce,
    /// QoS 1 — acknowledged delivery, may be duplicated.
    AtLeastOnce,
    /// QoS 2 — exactly-once delivery.
    ExactlyOnce,
}

impl From<mqtt_client::QoS> for QoS {
    fn from(qos: mqtt_client::QoS) -> Self {
        match qos {
            mqtt_client::QoS::AtMostOnce => QoS::AtMostOnce,
            mqtt_client::QoS::AtLeastOnce => QoS::AtLeastOnce,
            mqtt_client::QoS::ExactlyOnce => QoS::ExactlyOnce,
        }
    }
}

impl From<QoS> for mqtt_client::QoS {
    fn from(qos: QoS) -> Self {
        match qos {
            QoS::AtMostOnce => mqtt_client::QoS::AtMostOnce,
            QoS::AtLeastOnce => mqtt_client::QoS::AtLeastOnce,
            QoS::ExactlyOnce => mqtt_client::QoS::ExactlyOnce,
        }
    }
}

/// Configuration for an [`crate::broker::MqttBroker`].
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct MqttBrokerConfig {
    /// Address to bind the listening socket to, e.g. `"0.0.0.0"` or `"::"`.
    pub bind_address: String,
    pub port: u16,
    /// Port to accept MQTT-over-WebSocket connections on (MQTT-5.0 §6 /
    /// MQTT-3.1.1 Appendix B), bound alongside the raw-TCP `port` above.
    /// `None` disables the WebSocket listener entirely — the default,
    /// since most deployments only need raw TCP. `Some(0)` binds an
    /// OS-assigned ephemeral WebSocket port (mirroring `port`'s own `0`
    /// convention), which is why this is `Option<u16>` rather than reusing
    /// `0` itself as the "disabled" sentinel.
    pub ws_port: Option<u16>,
    /// With no [`MqttAuthProvider`] registered, whether *everyone* may connect
    /// (`true`) or *no one* may (`false`) — there is nothing to verify a
    /// username against, so supplying one grants nothing. Ignored if an auth
    /// provider is set — the provider always makes the final decision.
    pub allow_anonymous: bool,
    /// Maximum simultaneously connected clients. `0` means unlimited.
    pub max_clients: u32,
    /// Highest QoS the broker will grant on SUBSCRIBE (messages published
    /// at a higher QoS are still accepted, but delivered at this ceiling).
    pub max_qos: QoS,
    /// Maximum number of retained messages kept in memory. `0` means
    /// unlimited.
    pub max_retained_messages: u32,
    /// Maximum number of messages queued per offline session. `0` means unlimited.
    pub max_queued_per_client: u32,
    /// MQTT 3.1.1 timed resend interval for unacknowledged outgoing QoS 1/2
    /// packets, and the offline-session expiry sweep interval. MQTT 5 does
    /// not retry on the active connection; it replays on session resume.
    /// `0` selects the built-in default (5 seconds).
    pub redelivery_interval_secs: u32,
    /// If set, also accept TLS (`mqtts`) connections on
    /// [`BrokerTlsConfig::port`], alongside the plain-TCP `port` (and
    /// optional WebSocket `ws_port`) above. `None` (the default) means no
    /// TLS listener at all, unchanged from before TLS support existed.
    pub tls: Option<BrokerTlsConfig>,
    /// Largest packet (fixed header + body, in bytes) accepted from any
    /// client. A client announcing a bigger one is disconnected as soon as
    /// the packet *header* is read, before the body is buffered. `0`
    /// selects the built-in default
    /// ([`DEFAULT_MAX_PACKET_SIZE`], 1 MiB).
    #[uniffi(default = 0)]
    pub max_packet_size: u32,
    /// Maximum encoded packets queued for one client's socket. A client
    /// that reads slower than messages arrive would otherwise make the
    /// broker buffer without bound; once this many are waiting, further
    /// deliveries to *that* client cannot be queued. MQTT 3.1.1 QoS 1/2
    /// packets are retried on the timer; MQTT 5 closes the connection and
    /// retains an admitted in-flight exchange for persistent-session resume.
    /// `0` selects the built-in default
    /// ([`DEFAULT_MAX_OUTBOUND_QUEUE`], 4096).
    #[uniffi(default = 0)]
    pub max_outbound_queue: u32,
    /// Administrative upper bound in seconds for offline session lifetime.
    /// `0` (the default) imposes no broker cap: MQTT 3.1.1 persistent
    /// sessions then never expire, while MQTT 5 uses the client's negotiated
    /// Session Expiry Interval (absent means zero). A valid MQTT 5 DISCONNECT
    /// override above the cap is accepted but capped without notification;
    /// the session can expire earlier than requested by the client.
    #[uniffi(default = 0)]
    pub session_expiry_secs: u32,
}

/// TLS configuration for [`MqttBrokerConfig::tls`]. All certificate/key
/// material is PEM-encoded bytes (not file paths), matching
/// `mqtt_client::TlsOptions` so this works identically across every
/// language binding without assuming a filesystem layout.
#[derive(Clone, PartialEq, Eq, uniffi::Record)]
pub struct BrokerTlsConfig {
    /// Port to accept TLS connections on.
    pub port: u16,
    /// PEM-encoded server certificate chain (leaf certificate first, then
    /// any intermediates).
    pub cert_pem: Vec<u8>,
    /// PEM-encoded server private key.
    pub key_pem: Vec<u8>,
    /// PEM-encoded CA certificate(s) to verify *client* certificates
    /// against, for mutual TLS (mTLS). If unset (the default), client
    /// certificates aren't required or checked — just a normal one-way
    /// TLS listener.
    pub client_ca_pem: Option<Vec<u8>>,
    /// With mutual TLS, tie the MQTT client id to the verified client certificate, so a client cannot claim
    /// another's id (and with it its topics and its session). [`CertClientId::None`] (the default) leaves the id as the
    /// client sent it.
    pub bind_client_id: CertClientId,
    /// Accept TLS connections only: the plain-TCP listener on [`MqttBrokerConfig::port`] is not opened (that port is
    /// then unused, and [`MqttBroker::bound_port`](crate::MqttBroker::bound_port) is `None`). `false` (the default)
    /// keeps the plain listener beside the TLS one. A WebSocket listener (`ws_port`) is not affected: it is plain
    /// too, so leave it unset for a broker nothing may reach in the clear.
    pub tls_only: bool,
}

/// How a verified client certificate is tied to the MQTT client id (see [`BrokerTlsConfig::bind_client_id`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, uniffi::Enum)]
pub enum CertClientId {
    /// The client id is whatever the client sent.
    #[default]
    None,
    /// The client id must equal the certificate's subject common name; a client that sends an empty id is given it.
    CommonName,
    /// The client id must equal one of the certificate's DNS subject alternative names.
    DnsName,
}

// Never print the server private key when a config is `Debug`-formatted.
mqtt_client::redacted_debug!(BrokerTlsConfig { port, cert_pem, client_ca_pem } secret { key_pem });

impl MqttBrokerConfig {
    pub fn new(bind_address: impl Into<String>, port: u16) -> Self {
        MqttBrokerConfig {
            bind_address: bind_address.into(),
            port,
            ws_port: None,
            allow_anonymous: true,
            max_clients: 0,
            max_qos: QoS::ExactlyOnce,
            max_retained_messages: 10_000,
            max_queued_per_client: 1_000,
            redelivery_interval_secs: 0,
            tls: None,
            max_packet_size: 0,
            max_outbound_queue: 0,
            session_expiry_secs: 0,
        }
    }

    pub(crate) fn redelivery_interval(&self) -> Duration {
        secs_or(
            self.redelivery_interval_secs,
            crate::registry::DEFAULT_REDELIVERY_INTERVAL.as_secs() as u32,
        )
    }

    /// Administrative cap for MQTT 3.1.1; `None` means no broker cap.
    pub(crate) fn session_expiry(&self) -> Option<Duration> {
        (self.session_expiry_secs > 0)
            .then(|| Duration::from_secs(u64::from(self.session_expiry_secs)))
    }

    /// [`Self::max_qos`] as the codec's QoS type.
    pub(crate) fn max_qos_core(&self) -> mqtt_client::QoS {
        self.max_qos.into()
    }

    pub(crate) fn max_packet_size_bytes(&self) -> usize {
        match self.max_packet_size {
            0 => DEFAULT_MAX_PACKET_SIZE as usize,
            n => n as usize,
        }
    }

    pub(crate) fn outbound_queue_bytes(&self) -> usize {
        DEFAULT_MAX_OUTBOUND_BYTES.max(self.max_packet_size_bytes().saturating_mul(4))
    }

    pub(crate) fn outbound_queue_capacity(&self) -> usize {
        match self.max_outbound_queue {
            0 => DEFAULT_MAX_OUTBOUND_QUEUE as usize,
            n => n as usize,
        }
    }
}

/// Pluggable authentication, evaluated once per CONNECT.
#[uniffi::export(with_foreign)]
pub trait MqttAuthProvider: Send + Sync {
    /// Return `true` to accept the connection.
    fn authenticate(
        &self,
        client_id: String,
        username: Option<String>,
        password: Option<Vec<u8>>,
    ) -> bool;
}

/// What a client asks to do with a topic, for [`MqttAuthorizer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum TopicAction {
    /// Publish to a topic name (also a Last Will, checked at CONNECT).
    Publish,
    /// Subscribe to a topic filter (for `$share/<group>/<filter>` the inner filter).
    Subscribe,
}

/// Pluggable topic authorisation, evaluated for every PUBLISH, every filter of a SUBSCRIBE and a Last Will at CONNECT. With
/// none registered every authenticated client may use every topic, as before.
///
/// Denied: a PUBLISH is dropped and, in MQTT 5.0, acknowledged with reason 0x87 (not authorised; MQTT 3.1.1 has no
/// such code, the publisher sees an ordinary acknowledgement); a SUBSCRIBE filter gets 0x87 (0x80 in 3.1.1); a Last Will
/// refuses the CONNECT. The check is a plain call on the connection's task: it must be quick and must not block (an
/// in-memory ACL, not a database). A panic counts as denied.
#[uniffi::export(with_foreign)]
pub trait MqttAuthorizer: Send + Sync {
    /// Return `true` to allow `client_id` to do `action` on `topic`.
    fn authorize(&self, client_id: String, action: TopicAction, topic: String) -> bool;
}

/// One message a client published (or whose Last Will the broker published), for [`MqttMessageObserver`].
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct ObservedMessage {
    /// The topic name.
    pub topic: String,
    /// The payload.
    pub payload: Vec<u8>,
    /// The QoS it was published at.
    pub qos: QoS,
    /// Whether it was published as retained.
    pub retain: bool,
}

/// Sees every message the broker accepts, with its payload, so a program that embeds the broker needs no MQTT client of its
/// own to read telemetry. Called after authorisation, once per message, on the publishing connection's task: keep it
/// quick (push to a channel); a panic is contained.
#[uniffi::export(with_foreign)]
pub trait MqttMessageObserver: Send + Sync {
    /// A message from `client_id` was accepted (a Last Will is published by the broker on the dead client's behalf).
    fn on_message(&self, client_id: String, message: ObservedMessage);
}

/// The verdict of one round of an MQTT 5.0 enhanced authentication exchange.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum EnhancedAuthOutcome {
    /// Send [`EnhancedAuthStep::data`] to the client as a challenge and wait
    /// for its response.
    Continue,
    /// Authentication succeeded; [`EnhancedAuthStep::data`] (if non-empty) is
    /// returned to the client in the CONNACK (e.g. a SCRAM server-final message).
    Success,
    /// Refuse the connection.
    Failure,
}

/// What the broker should do after one authentication round — a record
/// (outcome + payload) rather than an enum-with-data, because several
/// binding generators mishandle callbacks that return data-carrying enums.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct EnhancedAuthStep {
    pub outcome: EnhancedAuthOutcome,
    /// Challenge (for `Continue`) or final data (for `Success`); empty = none.
    pub data: Vec<u8>,
}

impl EnhancedAuthStep {
    pub fn proceed(challenge: Vec<u8>) -> Self {
        Self {
            outcome: EnhancedAuthOutcome::Continue,
            data: challenge,
        }
    }
    pub fn success(final_data: Vec<u8>) -> Self {
        Self {
            outcome: EnhancedAuthOutcome::Success,
            data: final_data,
        }
    }
    pub fn failure() -> Self {
        Self {
            outcome: EnhancedAuthOutcome::Failure,
            data: Vec::new(),
        }
    }
}

/// Presence-aware broker decision. `None` omits Authentication Data;
/// `Some(empty)` sends a present-empty property. Failure ignores `data`.
#[derive(Clone, PartialEq, Eq, uniffi::Record)]
pub struct EnhancedAuthStepV2 {
    pub outcome: EnhancedAuthOutcome,
    pub data: Option<Vec<u8>>,
}
mqtt_client::redacted_debug!(EnhancedAuthStepV2 { outcome } secret { data });

/// Presence-aware enhanced-authentication provider. Each call follows the
/// same round and failure semantics as [`MqttEnhancedAuthProvider`].
/// `attempt_id` is non-reused across brokers sharing this loaded library
/// instance; it is not stable across processes or independently loaded copies
/// and is predictable, not a secret or authentication token. Use it (not
/// `client_id`) to isolate concurrent transcripts. Calls for an
/// attempt can stop at any point due to cancellation, timeout or disconnect;
/// no completion callback is guaranteed. Applications retaining transcript
/// state must impose their own capacity and expiry, deny on missing or expired
/// state or saturation, and validate the method and full transcript.
#[uniffi::export(with_foreign)]
pub trait MqttEnhancedAuthProviderV2: Send + Sync {
    fn step(
        &self,
        attempt_id: u64,
        client_id: String,
        method: String,
        data: Option<Vec<u8>>,
        round: u32,
    ) -> EnhancedAuthStepV2;
}

/// Pluggable MQTT 5.0 *enhanced* authentication (SCRAM, Kerberos, OAuth, …):
/// a multi-round challenge/response evaluated during CONNECT, before the
/// session is attached. A CONNECT naming an `Authentication Method` is refused
/// unless a provider is registered. Legacy `Continue` always sends a data
/// property (including for empty bytes); legacy `Success` omits empty data.
/// Use [`MqttEnhancedAuthProviderV2`] to control property presence explicitly.
#[uniffi::export(with_foreign)]
pub trait MqttEnhancedAuthProvider: Send + Sync {
    /// One round. `round` is `0` for the CONNECT's own `Authentication Data`
    /// (`data`, possibly `None`) and `1, 2, …` for each client response.
    fn step(
        &self,
        client_id: String,
        method: String,
        data: Option<Vec<u8>>,
        round: u32,
    ) -> EnhancedAuthStep;
}

/// Broker-side view of a delivered/observed event, for monitoring and
/// logging from foreign code.
#[uniffi::export(with_foreign)]
pub trait MqttBrokerEventListener: Send + Sync {
    fn on_client_connected(&self, client_id: String);
    fn on_client_disconnected(&self, client_id: String, reason: String);
    fn on_message_published(&self, client_id: String, topic: String, qos: QoS);
}

pub(crate) type SharedAuthProvider = Arc<dyn MqttAuthProvider>;
#[derive(Clone)]
pub(crate) enum SharedEnhancedAuth {
    Legacy(Arc<dyn MqttEnhancedAuthProvider>),
    PresenceAware(Arc<dyn MqttEnhancedAuthProviderV2>),
    Queued(
        Arc<
            mqtt_client::decision_queue::DecisionQueue<
                crate::queued_auth::Request,
                EnhancedAuthStepV2,
            >,
        >,
    ),
}
pub(crate) type SharedEventListener = Arc<dyn MqttBrokerEventListener>;
pub(crate) type SharedAuthorizer = Arc<dyn MqttAuthorizer>;
pub(crate) type SharedObserver = Arc<dyn MqttMessageObserver>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_means_the_documented_defaults() {
        let c = MqttBrokerConfig::new("127.0.0.1", 0);
        assert_eq!(c.max_packet_size_bytes(), DEFAULT_MAX_PACKET_SIZE as usize);
        assert_eq!(
            c.outbound_queue_capacity(),
            DEFAULT_MAX_OUTBOUND_QUEUE as usize
        );
        assert_eq!(c.redelivery_interval(), Duration::from_secs(5));
        assert_eq!(c.session_expiry(), None, "sessions never expire by default");
    }

    #[test]
    fn broker_qos_converts_losslessly_both_ways() {
        for core in [
            mqtt_client::QoS::AtMostOnce,
            mqtt_client::QoS::AtLeastOnce,
            mqtt_client::QoS::ExactlyOnce,
        ] {
            let ours: QoS = core.into();
            assert_eq!(mqtt_client::QoS::from(ours), core);
            assert_eq!(ours as u8, core.as_u8(), "same ordering as the wire QoS");
        }
        assert!(QoS::AtMostOnce < QoS::ExactlyOnce);
    }

    #[test]
    fn explicit_values_win() {
        let mut c = MqttBrokerConfig::new("127.0.0.1", 0);
        c.max_packet_size = 2048;
        c.max_outbound_queue = 7;
        c.redelivery_interval_secs = 2;
        c.session_expiry_secs = 90;
        assert_eq!(c.max_packet_size_bytes(), 2048);
        assert_eq!(c.outbound_queue_capacity(), 7);
        assert_eq!(c.redelivery_interval(), Duration::from_secs(2));
        assert_eq!(c.session_expiry(), Some(Duration::from_secs(90)));
    }

    #[test]
    fn tls_config_debug_never_prints_the_private_key() {
        let tls = BrokerTlsConfig {
            port: 8883,
            cert_pem: b"CERT".to_vec(),
            key_pem: b"-----BEGIN PRIVATE KEY-----TOPSECRET".to_vec(),
            client_ca_pem: None,
            bind_client_id: crate::CertClientId::None,
            tls_only: false,
        };
        let shown = format!("{tls:?}");
        assert!(!shown.contains("TOPSECRET"), "{shown}");
        let mut config = MqttBrokerConfig::new("127.0.0.1", 0);
        config.tls = Some(tls);
        assert!(!format!("{config:?}").contains("TOPSECRET"));
    }

    #[test]
    fn enhanced_auth_step_constructors() {
        assert_eq!(
            EnhancedAuthStep::proceed(vec![1]).outcome,
            EnhancedAuthOutcome::Continue
        );
        assert_eq!(
            EnhancedAuthStep::success(vec![]).outcome,
            EnhancedAuthOutcome::Success
        );
        assert_eq!(EnhancedAuthStep::failure().data, Vec::<u8>::new());
    }
}
