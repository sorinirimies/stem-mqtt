//! TLS end-to-end: a real [`MqttBroker`] with its TLS listener enabled,
//! driven by a real [`MqttClient`] connecting over TLS — nothing mocked,
//! using a self-signed certificate generated on the fly via `rcgen`.

use mqtt_broker::{BrokerTlsConfig, MqttBroker, MqttBrokerConfig};
use mqtt_client::{ConnectOptions, MqttClient, MqttVersion, QoS, TlsOptions};

/// A self-signed certificate + key for `127.0.0.1`, PEM-encoded, plus the
/// same certificate again as the trusted root a client would use to
/// verify it (self-signed certs are their own trust anchor).
struct SelfSignedCert {
    cert_pem: Vec<u8>,
    key_pem: Vec<u8>,
}

fn generate_self_signed(subject_alt_names: Vec<String>) -> SelfSignedCert {
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(subject_alt_names)
            .expect("cert generation should succeed");
    SelfSignedCert {
        cert_pem: cert.pem().into_bytes(),
        key_pem: signing_key.serialize_pem().into_bytes(),
    }
}

#[tokio::test]
async fn client_connects_to_broker_over_tls() {
    let server_cert = generate_self_signed(vec!["127.0.0.1".to_string()]);

    let config = MqttBrokerConfig {
        tls: Some(BrokerTlsConfig {
            port: 0,
            cert_pem: server_cert.cert_pem.clone(),
            key_pem: server_cert.key_pem,
            client_ca_pem: None,
            bind_client_id: mqtt_broker::CertClientId::None,
            tls_only: false,
        }),
        ..MqttBrokerConfig::new("127.0.0.1", 0)
    };
    let broker = MqttBroker::new(config);
    broker.start().await.expect("broker should bind and start");
    let tls_port = broker
        .bound_tls_port()
        .expect("TLS port must be known after start()");

    let mut options = ConnectOptions::new("127.0.0.1", tls_port, "tls-client", MqttVersion::V5);
    options.tls = Some(TlsOptions {
        // Trust the server's own (self-signed) certificate directly,
        // rather than skipping verification entirely — this exercises the
        // real certificate-verification path, not just "TLS handshake
        // happens at all".
        ca_cert_pem: Some(server_cert.cert_pem),
        client_cert_pem: None,
        client_key_pem: None,
        insecure_skip_certificate_verification: false,
    });
    let client = MqttClient::new(options);
    let result = client
        .connect()
        .await
        .expect("TLS handshake + CONNECT should succeed");
    assert_eq!(result.reason_code, 0x00);

    client
        .publish("t/tls".into(), b"over tls".to_vec(), QoS::AtMostOnce, false)
        .await
        .expect("publish over TLS should succeed");

    client.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn client_rejects_untrusted_server_certificate() {
    let server_cert = generate_self_signed(vec!["127.0.0.1".to_string()]);
    // A *different* self-signed cert the client will trust instead of the
    // server's real one — the handshake must fail.
    let unrelated_cert = generate_self_signed(vec!["127.0.0.1".to_string()]);

    let config = MqttBrokerConfig {
        tls: Some(BrokerTlsConfig {
            port: 0,
            cert_pem: server_cert.cert_pem,
            key_pem: server_cert.key_pem,
            client_ca_pem: None,
            bind_client_id: mqtt_broker::CertClientId::None,
            tls_only: false,
        }),
        ..MqttBrokerConfig::new("127.0.0.1", 0)
    };
    let broker = MqttBroker::new(config);
    broker.start().await.expect("broker should bind and start");
    let tls_port = broker.bound_tls_port().unwrap();

    let mut options = ConnectOptions::new("127.0.0.1", tls_port, "tls-client", MqttVersion::V5);
    options.tls = Some(TlsOptions {
        ca_cert_pem: Some(unrelated_cert.cert_pem),
        client_cert_pem: None,
        client_key_pem: None,
        insecure_skip_certificate_verification: false,
    });
    let client = MqttClient::new(options);
    let err = client.connect().await.unwrap_err();
    assert!(
        matches!(err, mqtt_client::MqttError::Io(_)),
        "expected a TLS handshake failure, got {err:?}"
    );

    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mutual_tls_requires_a_trusted_client_certificate() {
    let server_cert = generate_self_signed(vec!["127.0.0.1".to_string()]);
    let client_ca = generate_self_signed(vec!["stem-mqtt-test-client-ca".to_string()]);

    let config = MqttBrokerConfig {
        tls: Some(BrokerTlsConfig {
            port: 0,
            cert_pem: server_cert.cert_pem.clone(),
            key_pem: server_cert.key_pem,
            // Requires every connecting client to present a certificate
            // signed by this CA.
            client_ca_pem: Some(client_ca.cert_pem.clone()),
            bind_client_id: mqtt_broker::CertClientId::None,
            tls_only: false,
        }),
        ..MqttBrokerConfig::new("127.0.0.1", 0)
    };
    let broker = MqttBroker::new(config);
    broker.start().await.expect("broker should bind and start");
    let tls_port = broker.bound_tls_port().unwrap();

    // A client presenting the trusted CA's own cert as its client
    // certificate (self-signed-as-its-own-CA, same trick as the server
    // side) must be accepted.
    let mut authed_options =
        ConnectOptions::new("127.0.0.1", tls_port, "mtls-client-good", MqttVersion::V5);
    authed_options.tls = Some(TlsOptions {
        ca_cert_pem: Some(server_cert.cert_pem.clone()),
        client_cert_pem: Some(client_ca.cert_pem.clone()),
        client_key_pem: Some(client_ca.key_pem.clone()),
        insecure_skip_certificate_verification: false,
    });
    let authed_client = MqttClient::new(authed_options);
    authed_client
        .connect()
        .await
        .expect("a client presenting a cert signed by the trusted CA should be accepted");
    authed_client.disconnect().await.unwrap();

    // A client with no certificate at all must be rejected.
    let mut anon_options =
        ConnectOptions::new("127.0.0.1", tls_port, "mtls-client-bad", MqttVersion::V5);
    anon_options.tls = Some(TlsOptions {
        ca_cert_pem: Some(server_cert.cert_pem),
        client_cert_pem: None,
        client_key_pem: None,
        insecure_skip_certificate_verification: false,
    });
    let anon_client = MqttClient::new(anon_options);
    let err = anon_client.connect().await.unwrap_err();
    assert!(
        matches!(err, mqtt_client::MqttError::Io(_)),
        "expected a TLS handshake failure (no client cert presented), got {err:?}"
    );

    broker.stop().await.unwrap();
}

/// `insecure_skip_certificate_verification` accepts any certificate *and*
/// any handshake signature, so an untrusted self-signed broker still works.
#[tokio::test]
async fn insecure_client_accepts_an_unverifiable_server_certificate() {
    let server_cert = generate_self_signed(vec!["127.0.0.1".to_string()]);
    let config = MqttBrokerConfig {
        tls: Some(BrokerTlsConfig {
            port: 0,
            cert_pem: server_cert.cert_pem,
            key_pem: server_cert.key_pem,
            client_ca_pem: None,
            bind_client_id: mqtt_broker::CertClientId::None,
            tls_only: false,
        }),
        ..MqttBrokerConfig::new("127.0.0.1", 0)
    };
    let broker = MqttBroker::new(config);
    broker.start().await.unwrap();
    let port = broker.bound_tls_port().unwrap();

    let mut options = ConnectOptions::new("127.0.0.1", port, "insecure", MqttVersion::V5);
    options.tls = Some(TlsOptions {
        ca_cert_pem: None,
        client_cert_pem: None,
        client_key_pem: None,
        insecure_skip_certificate_verification: true,
    });
    let client = MqttClient::new(options);
    client.connect().await.expect("insecure mode must connect");
    client.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

/// `tls_only`: nothing listens in the clear. The plain port is not opened (a
/// connection to it is refused and `bound_port()` says so), and TLS works as
/// ever.
#[tokio::test]
async fn a_tls_only_broker_opens_no_plain_listener() {
    let server_cert = generate_self_signed(vec!["127.0.0.1".to_string()]);
    // a port that is free right now, named as the plain port: with `tls_only` it must stay closed
    let plain_port = std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .expect("a free port")
        .port();
    let tls = |tls_only| BrokerTlsConfig {
        port: 0,
        cert_pem: server_cert.cert_pem.clone(),
        key_pem: server_cert.key_pem.clone(),
        client_ca_pem: None,
        bind_client_id: mqtt_broker::CertClientId::None,
        tls_only,
    };
    let broker = MqttBroker::new(MqttBrokerConfig {
        tls: Some(tls(true)),
        ..MqttBrokerConfig::new("127.0.0.1", plain_port)
    });
    broker.start().await.expect("broker should start");
    assert_eq!(broker.bound_port(), None, "no plain port is bound");
    assert!(
        std::net::TcpStream::connect(("127.0.0.1", plain_port)).is_err(),
        "the plain port takes no connection"
    );
    let tls_port = broker.bound_tls_port().expect("the TLS port is bound");
    let mut options = ConnectOptions::new("127.0.0.1", tls_port, "tls-only", MqttVersion::V5);
    options.tls = Some(TlsOptions {
        ca_cert_pem: Some(server_cert.cert_pem.clone()),
        client_cert_pem: None,
        client_key_pem: None,
        insecure_skip_certificate_verification: false,
    });
    let client = MqttClient::new(options);
    client.connect().await.expect("TLS still connects");
    client.disconnect().await.ok();
    broker.stop().await.expect("stops");

    // without it the plain listener is there beside the TLS one, as before
    let both = MqttBroker::new(MqttBrokerConfig {
        tls: Some(tls(false)),
        ..MqttBrokerConfig::new("127.0.0.1", plain_port)
    });
    both.start().await.expect("broker should start");
    assert_eq!(both.bound_port(), Some(plain_port));
    assert!(std::net::TcpStream::connect(("127.0.0.1", plain_port)).is_ok());
    both.stop().await.expect("stops");
}

#[tokio::test]
async fn tls_peer_close_cancels_pending_topic_decision() {
    use bytes::{Bytes, BytesMut};
    use mqtt_client::protocol::connect::ConnectPacket;
    use mqtt_client::protocol::packet::Packet;
    use mqtt_client::protocol::properties::Properties;
    use mqtt_client::protocol::publish::PublishPacket;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::time::timeout;

    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert.der().clone()).unwrap();
    let config = MqttBrokerConfig {
        tls: Some(BrokerTlsConfig {
            port: 0,
            cert_pem: cert.pem().into_bytes(),
            key_pem: signing_key.serialize_pem().into_bytes(),
            client_ca_pem: None,
            bind_client_id: mqtt_broker::CertClientId::None,
            tls_only: true,
        }),
        ..MqttBrokerConfig::new("127.0.0.1", 0)
    };
    let broker = MqttBroker::new(config);
    assert!(broker.configure_topic_queue(1, 2 * 1024 * 1024, 5000));
    broker.enable_event_queue(8);
    broker.start().await.unwrap();
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", broker.bound_tls_port().unwrap()))
        .await
        .unwrap();
    // Match the broker's ring provider; rustls deprecates it for lacking PQ KEX.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let client = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(client));
    let name = rustls::pki_types::ServerName::try_from("127.0.0.1")
        .unwrap()
        .to_owned();
    let mut tls = connector.connect(name, tcp).await.unwrap();
    let connect = Packet::Connect(ConnectPacket {
        version: MqttVersion::V5,
        client_id: "tls-policy".into(),
        clean_start: true,
        keep_alive: 30,
        username: None,
        password: None,
        will: None,
        properties: Properties::new(),
    });
    tls.write_all(&connect.encode(MqttVersion::V5).unwrap())
        .await
        .unwrap();
    let mut buf = BytesMut::new();
    let connack = timeout(Duration::from_secs(3), async {
        loop {
            if let Some(packet) = Packet::decode(&mut buf, MqttVersion::V5).unwrap() {
                break packet;
            }
            assert!(tls.read_buf(&mut buf).await.unwrap() > 0);
        }
    })
    .await
    .unwrap();
    assert!(matches!(connack, Packet::ConnAck(_)));
    let publish = Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "tls/policy".into(),
        packet_id: Some(1),
        payload: Bytes::from_static(b"x"),
        properties: Properties::new(),
    });
    tls.write_all(&publish.encode(MqttVersion::V5).unwrap())
        .await
        .unwrap();
    let first = broker.next_topic_request(2000).await.unwrap();
    let second = Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "tls/large".into(),
        packet_id: Some(2),
        payload: Bytes::from(vec![7; 8192]),
        properties: Properties::new(),
    });
    tls.write_all(&second.encode(MqttVersion::V5).unwrap())
        .await
        .unwrap();
    assert!(broker.next_topic_request(50).await.is_none());
    assert!(broker.resolve_topic_request(first.id, true));
    let ack = timeout(Duration::from_secs(3), async {
        loop {
            if let Some(packet) = Packet::decode(&mut buf, MqttVersion::V5).unwrap() {
                break packet;
            }
            assert!(tls.read_buf(&mut buf).await.unwrap() > 0);
        }
    })
    .await
    .unwrap();
    assert!(matches!(ack, Packet::PubAck(a) if a.packet_id == 1));
    let req = broker.next_topic_request(2000).await.unwrap();
    assert_eq!(req.topic, "tls/large");
    drop(tls);
    timeout(Duration::from_secs(3), async {
        loop {
            if let Some(mqtt_broker::BrokerEvent::ClientDisconnected { client_id, .. }) =
                broker.next_event(500).await
                && client_id == "tls-policy"
            {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert!(!broker.resolve_topic_request(req.id, true));
    broker.stop().await.unwrap();
}
