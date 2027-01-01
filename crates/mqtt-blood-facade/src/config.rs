//! Local UniFFI option types for the callback-free facade.

use crate::{FacadeError, qos};

/// Client TLS settings. PEM material is supplied as bytes, not file paths.
#[derive(Clone, uniffi::Record)]
pub struct ClientTls {
    /// Additional trusted CA certificates, PEM encoded.
    pub ca_cert_pem: Option<Vec<u8>>,
    /// Client certificate chain, PEM encoded.
    pub client_cert_pem: Option<Vec<u8>>,
    /// Client private key, PEM encoded.
    pub client_key_pem: Option<Vec<u8>>,
    /// Disables certificate verification; unsafe except for isolated testing.
    pub insecure_skip_certificate_verification: bool,
}

/// Client last-will settings.
#[derive(Debug, Clone, uniffi::Record)]
pub struct Will {
    /// Will topic.
    pub topic: String,
    /// Will payload.
    pub payload: Vec<u8>,
    /// QoS 0, 1 or 2.
    pub qos: u8,
    /// Whether the will is retained.
    pub retain: bool,
}

/// Client settings. Use [`client_options`] to obtain the underlying Rust defaults.
#[derive(Clone, uniffi::Record)]
pub struct ClientOptions {
    /// Server hostname or address.
    pub host: String,
    /// TCP or TLS port.
    pub port: u16,
    /// MQTT client identifier.
    pub client_id: String,
    /// True for MQTT 5.0; false for 3.1.1.
    pub mqtt5: bool,
    /// Request a clean session/start.
    pub clean_start: bool,
    /// MQTT keep-alive in seconds.
    pub keep_alive_secs: u16,
    /// Optional username.
    pub username: Option<String>,
    /// Optional password bytes.
    pub password: Option<Vec<u8>>,
    /// Optional last will.
    pub will: Option<Will>,
    /// Connection timeout in seconds.
    pub connect_timeout_secs: u32,
    /// Per-operation timeout; zero selects the Rust default.
    pub operation_timeout_secs: u32,
    /// Automatically reconnect after unexpected disconnect.
    pub auto_reconnect: bool,
    /// Initial reconnect delay; zero selects the Rust default.
    pub reconnect_backoff_secs: u32,
    /// Maximum reconnect delay; zero selects the Rust default.
    pub reconnect_max_backoff_secs: u32,
    /// Optional TLS configuration.
    pub tls: Option<ClientTls>,
    /// Maximum received packet size; zero selects the Rust default.
    pub max_packet_size: u32,
    /// Capacity of the bounded receive queue; zero disables it.
    pub queue_capacity: u32,
}

/// Identity rule for a verified mutual-TLS client certificate.
#[derive(Debug, Clone, Copy, uniffi::Enum)]
pub enum CertClientId {
    /// Do not bind the client ID to the certificate.
    None,
    /// Bind it to the certificate's common name.
    CommonName,
    /// Bind it to a DNS subject-alternative name.
    DnsName,
}

/// Broker TLS listener settings. WebSockets remain a separate cleartext listener.
#[derive(Clone, uniffi::Record)]
pub struct BrokerTls {
    /// Listener port, or zero for an ephemeral port.
    pub port: u16,
    /// Server certificate chain in PEM format.
    pub cert_pem: Vec<u8>,
    /// Server private key in PEM format.
    pub key_pem: Vec<u8>,
    /// Optional client-verification CA certificates in PEM format.
    pub client_ca_pem: Option<Vec<u8>>,
    /// Optional certificate-to-client-ID binding rule.
    pub bind_client_id: CertClientId,
    /// Disable the plain MQTT/TCP listener; does not disable WebSockets.
    pub tls_only: bool,
}

/// Broker settings. Use [`broker_options`] to obtain the underlying Rust defaults.
#[derive(Clone, uniffi::Record)]
pub struct BrokerOptions {
    /// Listening address.
    pub bind_address: String,
    /// Plain MQTT/TCP port, or zero for an ephemeral port.
    pub port: u16,
    /// Optional cleartext MQTT-over-WebSocket port; `Some(0)` selects an ephemeral port.
    pub ws_port: Option<u16>,
    /// Whether connections without an auth provider or queue are admitted.
    pub allow_anonymous: bool,
    /// Simultaneous client limit; zero means unlimited.
    pub max_clients: u32,
    /// Maximum granted subscription QoS: 0, 1 or 2.
    pub max_qos: u8,
    /// Retained-message limit; zero means unlimited.
    pub max_retained_messages: u32,
    /// Offline-session queue limit; zero means unlimited.
    pub max_queued_per_client: u32,
    /// Redelivery interval; zero selects the Rust default.
    pub redelivery_interval_secs: u32,
    /// Optional TLS listener.
    pub tls: Option<BrokerTls>,
    /// Maximum inbound packet size; zero selects the Rust default.
    pub max_packet_size: u32,
    /// Per-client outbound queue capacity; zero selects the Rust default.
    pub max_outbound_queue: u32,
    /// Offline session lifetime; zero means no expiry.
    pub session_expiry_secs: u32,
}

// Keep credentials and key material out of Debug, including future fields.
macro_rules! redacted_debug {
    ($($name:ident),* $(,)?) => {$ (
        impl std::fmt::Debug for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_struct(stringify!($name)).field("contents", &"[REDACTED]").finish()
            }
        }
    )*};
}
redacted_debug!(ClientTls, ClientOptions, BrokerTls, BrokerOptions);

/// Construct client options using the same defaults as the Rust client.
#[uniffi::export]
pub fn client_options(
    host: String,
    port: u16,
    client_id: String,
    mqtt5: bool,
    queue_capacity: u32,
) -> ClientOptions {
    let version = if mqtt5 {
        mqtt_client::MqttVersion::V5
    } else {
        mqtt_client::MqttVersion::V311
    };
    let options = mqtt_client::ConnectOptions::new(host, port, client_id, version);
    ClientOptions {
        host: options.host,
        port: options.port,
        client_id: options.client_id,
        mqtt5,
        clean_start: options.clean_start,
        keep_alive_secs: options.keep_alive_secs,
        username: options.username,
        password: options.password,
        will: None,
        connect_timeout_secs: options.connect_timeout_secs,
        operation_timeout_secs: options.operation_timeout_secs,
        auto_reconnect: options.auto_reconnect,
        reconnect_backoff_secs: options.reconnect_backoff_secs,
        reconnect_max_backoff_secs: options.reconnect_max_backoff_secs,
        tls: None,
        max_packet_size: options.max_packet_size,
        queue_capacity,
    }
}

impl ClientOptions {
    pub(crate) fn into_rust(self) -> Result<(mqtt_client::ConnectOptions, u32), FacadeError> {
        let version = if self.mqtt5 {
            mqtt_client::MqttVersion::V5
        } else {
            mqtt_client::MqttVersion::V311
        };
        let will = self
            .will
            .map(|w| {
                Ok(mqtt_client::WillOptions {
                    topic: w.topic,
                    payload: w.payload,
                    qos: qos(w.qos)?,
                    retain: w.retain,
                })
            })
            .transpose()?;
        let tls = self.tls.map(|t| mqtt_client::TlsOptions {
            ca_cert_pem: t.ca_cert_pem,
            client_cert_pem: t.client_cert_pem,
            client_key_pem: t.client_key_pem,
            insecure_skip_certificate_verification: t.insecure_skip_certificate_verification,
        });
        let options = mqtt_client::ConnectOptions {
            host: self.host,
            port: self.port,
            client_id: self.client_id,
            version,
            clean_start: self.clean_start,
            keep_alive_secs: self.keep_alive_secs,
            username: self.username,
            password: self.password,
            will,
            connect_timeout_secs: self.connect_timeout_secs,
            operation_timeout_secs: self.operation_timeout_secs,
            auto_reconnect: self.auto_reconnect,
            reconnect_backoff_secs: self.reconnect_backoff_secs,
            reconnect_max_backoff_secs: self.reconnect_max_backoff_secs,
            tls,
            max_packet_size: self.max_packet_size,
            auth_method: None,
            auth_data: None,
        };
        Ok((options, self.queue_capacity))
    }
}

/// Construct broker options using the same defaults as the Rust broker.
#[uniffi::export]
pub fn broker_options(bind_address: String, port: u16) -> BrokerOptions {
    let o = mqtt_broker::MqttBrokerConfig::new(bind_address, port);
    BrokerOptions {
        bind_address: o.bind_address,
        port: o.port,
        ws_port: o.ws_port,
        allow_anonymous: o.allow_anonymous,
        max_clients: o.max_clients,
        max_qos: mqtt_client::QoS::from(o.max_qos).as_u8(),
        max_retained_messages: o.max_retained_messages,
        max_queued_per_client: o.max_queued_per_client,
        redelivery_interval_secs: o.redelivery_interval_secs,
        tls: None,
        max_packet_size: o.max_packet_size,
        max_outbound_queue: o.max_outbound_queue,
        session_expiry_secs: o.session_expiry_secs,
    }
}

impl BrokerOptions {
    pub(crate) fn into_rust(self) -> Result<mqtt_broker::MqttBrokerConfig, FacadeError> {
        let max_qos = qos(self.max_qos)?.into();
        let tls = self.tls.map(|t| mqtt_broker::BrokerTlsConfig {
            port: t.port,
            cert_pem: t.cert_pem,
            key_pem: t.key_pem,
            client_ca_pem: t.client_ca_pem,
            bind_client_id: match t.bind_client_id {
                CertClientId::None => mqtt_broker::CertClientId::None,
                CertClientId::CommonName => mqtt_broker::CertClientId::CommonName,
                CertClientId::DnsName => mqtt_broker::CertClientId::DnsName,
            },
            tls_only: t.tls_only,
        });
        Ok(mqtt_broker::MqttBrokerConfig {
            bind_address: self.bind_address,
            port: self.port,
            ws_port: self.ws_port,
            allow_anonymous: self.allow_anonymous,
            max_clients: self.max_clients,
            max_qos,
            max_retained_messages: self.max_retained_messages,
            max_queued_per_client: self.max_queued_per_client,
            redelivery_interval_secs: self.redelivery_interval_secs,
            tls,
            max_packet_size: self.max_packet_size,
            max_outbound_queue: self.max_outbound_queue,
            session_expiry_secs: self.session_expiry_secs,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_rust_and_client_options_preserve_settings() {
        let mut o = client_options("host".into(), 1883, "client".into(), true, 7);
        assert_eq!(o.keep_alive_secs, 30);
        assert_eq!(o.connect_timeout_secs, 10);
        o.clean_start = false;
        o.username = Some("user".into());
        o.password = Some(b"secret".to_vec());
        o.will = Some(Will {
            topic: "will".into(),
            payload: vec![1],
            qos: 2,
            retain: true,
        });
        o.connect_timeout_secs = 3;
        o.operation_timeout_secs = 4;
        o.auto_reconnect = true;
        o.reconnect_backoff_secs = 5;
        o.reconnect_max_backoff_secs = 6;
        o.max_packet_size = 100;
        o.tls = Some(ClientTls {
            ca_cert_pem: Some(vec![1]),
            client_cert_pem: Some(vec![2]),
            client_key_pem: Some(b"private-key".to_vec()),
            insecure_skip_certificate_verification: false,
        });
        assert!(!format!("{o:?}").contains("secret"));
        let (actual, capacity) = o.into_rust().expect("valid QoS");
        assert_eq!(capacity, 7);
        assert!(!actual.clean_start);
        assert_eq!(actual.username.as_deref(), Some("user"));
        assert_eq!(actual.password.as_deref(), Some(&b"secret"[..]));
        assert_eq!(
            actual.will.as_ref().map(|w| w.qos),
            Some(mqtt_client::QoS::ExactlyOnce)
        );
        assert_eq!(
            (
                actual.connect_timeout_secs,
                actual.operation_timeout_secs,
                actual.reconnect_backoff_secs,
                actual.reconnect_max_backoff_secs
            ),
            (3, 4, 5, 6)
        );
        assert!(actual.auto_reconnect);
        assert_eq!(actual.max_packet_size, 100);
        let tls = actual.tls.expect("TLS preserved");
        assert_eq!(tls.client_key_pem.as_deref(), Some(&b"private-key"[..]));
        assert!(!tls.insecure_skip_certificate_verification);
    }

    #[test]
    fn broker_options_preserve_tls_limits_and_client_identity() {
        let mut o = broker_options("localhost".into(), 1883);
        assert_eq!(o.max_qos, 2);
        assert!(o.allow_anonymous);
        o.ws_port = Some(0);
        o.allow_anonymous = false;
        o.max_clients = 11;
        o.max_qos = 1;
        o.max_retained_messages = 12;
        o.max_queued_per_client = 13;
        o.redelivery_interval_secs = 14;
        o.max_packet_size = 15;
        o.max_outbound_queue = 16;
        o.session_expiry_secs = 17;
        o.tls = Some(BrokerTls {
            port: 8883,
            cert_pem: vec![1],
            key_pem: b"private-key".to_vec(),
            client_ca_pem: Some(vec![3]),
            bind_client_id: CertClientId::DnsName,
            tls_only: true,
        });
        assert!(!format!("{o:?}").contains("private-key"));
        let actual = o.into_rust().expect("valid QoS");
        assert_eq!(actual.ws_port, Some(0));
        assert!(!actual.allow_anonymous);
        assert_eq!(actual.max_clients, 11);
        assert_eq!(actual.max_qos, mqtt_broker::QoS::AtLeastOnce);
        assert_eq!(
            (
                actual.max_retained_messages,
                actual.max_queued_per_client,
                actual.redelivery_interval_secs
            ),
            (12, 13, 14)
        );
        assert_eq!(
            (
                actual.max_packet_size,
                actual.max_outbound_queue,
                actual.session_expiry_secs
            ),
            (15, 16, 17)
        );
        let tls = actual.tls.expect("TLS preserved");
        assert_eq!(tls.bind_client_id, mqtt_broker::CertClientId::DnsName);
        assert_eq!(tls.key_pem, b"private-key");
        assert!(tls.tls_only);
    }
}
