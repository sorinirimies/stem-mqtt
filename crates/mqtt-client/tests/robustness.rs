//! Client robustness against a misbehaving peer, driven by a minimal fake
//! TCP broker (the real `mqtt-broker` always behaves, so it can't exercise
//! these paths).

#![allow(clippy::unwrap_used)] // Test harness: a failed setup step should panic.
use std::sync::{Arc, Mutex};

use bytes::{Bytes, BytesMut};
use mqtt_client::protocol::connect::{ConnAckPacket, ConnectReasonCode};
use mqtt_client::protocol::packet::Packet;
use mqtt_client::protocol::properties::Properties;
use mqtt_client::{
    ConnectOptions, MqttClient, MqttError, MqttMessage, MqttMessageListener, MqttVersion, QoS,
    TlsOptions,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Duration, Instant, timeout};

async fn read_packet(stream: &mut TcpStream, buf: &mut BytesMut) -> Packet {
    timeout(Duration::from_secs(5), async {
        loop {
            if let Some(p) = Packet::decode(buf, MqttVersion::V5).unwrap() {
                return p;
            }
            assert!(stream.read_buf(buf).await.unwrap() > 0, "peer closed");
        }
    })
    .await
    .expect("timed out waiting for a packet")
}

/// Accepts one connection, completes the CONNECT/CONNACK handshake, then
/// hands the raw stream to `then`.
async fn fake_broker<F, Fut>(then: F) -> u16
where
    F: FnOnce(TcpStream, BytesMut) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = BytesMut::new();
        assert!(matches!(
            read_packet(&mut stream, &mut buf).await,
            Packet::Connect(_)
        ));
        let ack = Packet::ConnAck(ConnAckPacket {
            session_present: false,
            reason_code: ConnectReasonCode::SUCCESS,
            properties: Properties::new(),
        });
        stream
            .write_all(&ack.encode(MqttVersion::V5).unwrap())
            .await
            .unwrap();
        then(stream, buf).await;
    });
    port
}

struct AcceptAuth;
impl mqtt_client::MqttAuthVerifier for AcceptAuth {
    fn verify(&self, _: String, _: Option<Vec<u8>>) -> bool {
        true
    }
}

#[derive(Default)]
struct Recorder {
    disconnects: Mutex<Vec<String>>,
}

impl MqttMessageListener for Recorder {
    fn on_message(&self, _message: MqttMessage) {}
    fn on_disconnected(&self, reason: String) {
        self.disconnects.lock().unwrap().push(reason);
    }
}

/// A broker that accepts the connection and then goes silent (a half-open
/// socket) must be detected via the missing PINGRESP — and reported once.
#[tokio::test]
async fn silent_broker_is_detected_by_keepalive_timeout() {
    let port = fake_broker(|stream, _buf| async move {
        tokio::time::sleep(Duration::from_secs(30)).await;
        drop(stream);
    })
    .await;

    let mut options = ConnectOptions::new("127.0.0.1", port, "ka", MqttVersion::V5);
    options.keep_alive_secs = 1;
    let client = MqttClient::new(options);
    let recorder = Arc::new(Recorder::default());
    client.set_message_listener(recorder.clone());
    client.connect().await.unwrap();

    let started = Instant::now();
    timeout(Duration::from_secs(6), async {
        while client.is_connected() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("keep-alive must declare a silent broker dead");
    assert!(
        started.elapsed() >= Duration::from_millis(1200),
        "must not give up before ~1.5x keep-alive"
    );
    let reasons = recorder.disconnects.lock().unwrap().clone();
    assert_eq!(reasons.len(), 1, "exactly one notification: {reasons:?}");
    assert!(reasons[0].contains("keep-alive"), "{reasons:?}");
}

/// When the connection dies, in-flight requests must fail immediately, not
/// sit out their whole operation timeout.
#[tokio::test]
async fn in_flight_publish_fails_fast_when_connection_drops() {
    let port = fake_broker(|mut stream, mut buf| async move {
        // Read the PUBLISH, never ack it, then slam the socket shut.
        assert!(matches!(
            read_packet(&mut stream, &mut buf).await,
            Packet::Publish(_)
        ));
        drop(stream);
    })
    .await;

    let mut options = ConnectOptions::new("127.0.0.1", port, "ff", MqttVersion::V5);
    options.operation_timeout_secs = 30;
    let client = MqttClient::new(options);
    client.connect().await.unwrap();

    let started = Instant::now();
    let err = client
        .publish("t".into(), b"x".to_vec(), QoS::AtLeastOnce, false)
        .await
        .unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "must fail fast, took {:?} ({err:?})",
        started.elapsed()
    );
    assert!(matches!(err, MqttError::Session(_)), "{err:?}");
}

/// A packet bigger than `max_packet_size` is a protocol violation, not
/// something to buffer.
#[tokio::test]
async fn oversized_incoming_packet_drops_the_connection() {
    let port = fake_broker(|mut stream, _buf| async move {
        // PUBLISH header announcing a 10 MiB body, then nothing.
        stream
            .write_all(&[0x30, 0x80, 0x80, 0xC0, 0x04])
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_secs(10)).await;
    })
    .await;

    let mut options = ConnectOptions::new("127.0.0.1", port, "big", MqttVersion::V5);
    options.max_packet_size = 64 * 1024;
    let client = MqttClient::new(options);
    let recorder = Arc::new(Recorder::default());
    client.set_message_listener(recorder.clone());
    client.connect().await.unwrap();

    timeout(Duration::from_secs(5), async {
        while client.is_connected() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("oversized packet must end the connection");
    assert!(recorder.disconnects.lock().unwrap()[0].contains("too large"));
}

#[tokio::test]
async fn invalid_options_fail_before_touching_the_network() {
    let mut options = ConnectOptions::new("", 1883, "c", MqttVersion::V5);
    assert!(matches!(
        MqttClient::new(options.clone()).connect().await,
        Err(MqttError::Protocol(m)) if m.contains("host")
    ));
    options.host = "127.0.0.1".into();
    options.will = Some(mqtt_client::WillOptions {
        topic: "bad/+/topic".into(),
        payload: vec![],
        qos: QoS::AtMostOnce,
        retain: false,
    });
    assert!(matches!(
        MqttClient::new(options).connect().await,
        Err(MqttError::Protocol(m)) if m.contains("will topic")
    ));
}

#[test]
fn debug_output_never_contains_credentials() {
    let mut options = ConnectOptions::new("h", 1883, "c", MqttVersion::V5);
    options.username = Some("alice".into());
    options.password = Some(b"hunter2-password".to_vec());
    options.tls = Some(TlsOptions {
        client_key_pem: Some(b"-----BEGIN PRIVATE KEY-----SECRETKEY".to_vec()),
        ..TlsOptions::new()
    });
    let shown = format!("{options:?}");
    assert!(shown.contains("alice"), "non-secret fields stay visible");
    assert!(!shown.contains("hunter2"), "{shown}");
    assert!(!shown.contains("SECRETKEY"), "{shown}");
    assert!(
        !shown.contains("104, 117"),
        "no raw byte dump either: {shown}"
    );
}

/// A broker that answers CONNECT with endless AUTH challenges must not trap the
/// client in an unbounded loop.
#[tokio::test]
async fn endless_auth_challenges_are_cut_off() {
    use mqtt_client::protocol::packet::AuthPacket;
    use mqtt_client::{MqttAuthHandler, MqttAuthVerifier};

    struct Verify;
    impl MqttAuthVerifier for Verify {
        fn verify(&self, _: String, _: Option<Vec<u8>>) -> bool {
            true
        }
    }

    struct Echo;
    impl MqttAuthHandler for Echo {
        fn respond(&self, _method: String, challenge: Vec<u8>) -> Option<Vec<u8>> {
            Some(challenge)
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = BytesMut::new();
        assert!(matches!(
            read_packet(&mut stream, &mut buf).await,
            Packet::Connect(_)
        ));
        for _ in 0..40 {
            let challenge = Packet::Auth(AuthPacket::continue_with(
                "X",
                bytes::Bytes::from_static(b"c"),
            ));
            if stream
                .write_all(&challenge.encode(MqttVersion::V5).unwrap())
                .await
                .is_err()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });

    let mut options = ConnectOptions::new("127.0.0.1", port, "loop", MqttVersion::V5);
    options.auth_method = Some("X".into());
    let client = MqttClient::new(options);
    client.set_auth_handler(Arc::new(Echo));
    client.set_auth_verifier(Arc::new(Verify));
    let err = timeout(Duration::from_secs(10), client.connect())
        .await
        .expect("must give up instead of looping")
        .unwrap_err();
    assert!(
        matches!(&err, MqttError::ConnectionRefused(m) if m.contains("challenges")),
        "{err:?}"
    );
}

/// A broker-sent DISCONNECT must surface its reason once and mark the
/// client disconnected.
#[tokio::test]
async fn server_disconnect_is_reported_with_its_reason_code() {
    use mqtt_client::protocol::packet::DisconnectPacket;
    let port = fake_broker(|mut stream, _buf| async move {
        let pkt = Packet::Disconnect(DisconnectPacket {
            reason_code: 0x8B,
            properties: Properties::new(),
        });
        stream
            .write_all(&pkt.encode(MqttVersion::V5).unwrap())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_secs(5)).await;
    })
    .await;

    let client = MqttClient::new(ConnectOptions::new(
        "127.0.0.1",
        port,
        "sd",
        MqttVersion::V5,
    ));
    let recorder = Arc::new(Recorder::default());
    client.set_message_listener(recorder.clone());
    client.connect().await.unwrap();

    timeout(Duration::from_secs(3), async {
        while client.is_connected() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("server DISCONNECT must end the session");
    let reasons = recorder.disconnects.lock().unwrap().clone();
    assert_eq!(reasons.len(), 1, "{reasons:?}");
    assert!(reasons[0].contains("0x8B"), "{reasons:?}");
}

/// Every operation on a never-connected client fails cleanly with
/// `NotConnected` instead of hanging or panicking.
#[tokio::test]
async fn operations_before_connect_report_not_connected() {
    let client = MqttClient::new(ConnectOptions::new("127.0.0.1", 1, "nc", MqttVersion::V5));
    assert!(!client.is_connected());
    assert!(matches!(
        client.subscribe("a/b".into(), QoS::AtLeastOnce).await,
        Err(MqttError::NotConnected)
    ));
    assert!(matches!(
        client.unsubscribe("a/b".into()).await,
        Err(MqttError::NotConnected)
    ));
    assert!(client.next_message(10).await.is_none());
}

// ── Deterministic failure-path coverage ─────────────────────────────────────

use mqtt_client::protocol::ack::SimpleAck;
use mqtt_client::protocol::subscribe::{SubAckPacket, SubAckReasonCode};

async fn connected_client(port: u16, id: &str) -> MqttClient {
    let mut options = ConnectOptions::new("127.0.0.1", port, id, MqttVersion::V5);
    options.operation_timeout_secs = 2;
    let client = MqttClient::new(options);
    client.connect().await.unwrap();
    client
}

async fn send(stream: &mut TcpStream, p: Packet) {
    stream
        .write_all(&p.encode(MqttVersion::V5).unwrap())
        .await
        .unwrap();
}

#[tokio::test]
async fn malformed_filters_are_rejected_client_side() {
    let port = fake_broker(|s, _b| async move {
        let _keep_open = s;
        tokio::time::sleep(Duration::from_secs(3)).await;
    })
    .await;
    let client = connected_client(port, "badfilter").await;
    assert!(matches!(
        client.subscribe("a/#/b".into(), QoS::AtMostOnce).await,
        Err(MqttError::Protocol(_))
    ));
    assert!(matches!(
        client.unsubscribe("a/#/b".into()).await,
        Err(MqttError::Protocol(_))
    ));
}

#[tokio::test]
async fn wrong_ack_type_is_reported_as_unexpected() {
    let port = fake_broker(|mut s, mut b| async move {
        let Packet::Subscribe(sub) = read_packet(&mut s, &mut b).await else {
            panic!("expected SUBSCRIBE");
        };
        send(&mut s, Packet::PubAck(SimpleAck::success(sub.packet_id))).await;
        let Packet::Unsubscribe(u) = read_packet(&mut s, &mut b).await else {
            panic!("expected UNSUBSCRIBE");
        };
        send(&mut s, Packet::PubAck(SimpleAck::success(u.packet_id))).await;
        let Packet::Publish(p) = read_packet(&mut s, &mut b).await else {
            panic!("expected PUBLISH");
        };
        send(
            &mut s,
            Packet::PubRec(SimpleAck::success(p.packet_id.unwrap())),
        )
        .await;
        tokio::time::sleep(Duration::from_secs(3)).await;
    })
    .await;
    let client = connected_client(port, "unexpected").await;
    assert!(matches!(
        client.subscribe("a/b".into(), QoS::AtMostOnce).await,
        Err(MqttError::MalformedPacket(_))
    ));
    assert!(matches!(
        client.unsubscribe("a/b".into()).await,
        Err(MqttError::MalformedPacket(_))
    ));
    // QoS 1 PUBLISH answered with PUBREC instead of PUBACK.
    assert!(matches!(
        client
            .publish("a/b".into(), b"x".to_vec(), QoS::AtLeastOnce, false)
            .await,
        Err(MqttError::MalformedPacket(_))
    ));
}

#[tokio::test]
async fn suback_failure_is_not_remembered_and_puback_failure_is_an_error() {
    let port = fake_broker(|mut s, mut b| async move {
        let Packet::Subscribe(sub) = read_packet(&mut s, &mut b).await else {
            panic!("expected SUBSCRIBE");
        };
        send(
            &mut s,
            Packet::SubAck(SubAckPacket {
                packet_id: sub.packet_id,
                reason_codes: vec![SubAckReasonCode(0x80)],
                properties: Properties::new(),
            }),
        )
        .await;
        let Packet::Publish(p) = read_packet(&mut s, &mut b).await else {
            panic!("expected PUBLISH");
        };
        let mut ack = SimpleAck::success(p.packet_id.unwrap());
        ack.reason_code = 0x87; // Not authorized
        send(&mut s, Packet::PubAck(ack)).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
    })
    .await;
    let client = connected_client(port, "rejected").await;
    let r = client
        .subscribe("a/b".into(), QoS::AtMostOnce)
        .await
        .unwrap();
    assert_eq!(r.reason_code, 0x80);
    let err = client
        .publish("a/b".into(), b"x".to_vec(), QoS::AtLeastOnce, false)
        .await
        .unwrap_err();
    assert!(
        matches!(&err, MqttError::Session(m) if m.contains("0x87")),
        "{err:?}"
    );
}

#[tokio::test]
async fn handshake_answered_with_a_non_connack_is_rejected() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (mut s, _) = listener.accept().await.unwrap();
        let mut b = BytesMut::new();
        let _ = read_packet(&mut s, &mut b).await;
        send(&mut s, Packet::PingResp).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
    });
    let client = MqttClient::new(ConnectOptions::new(
        "127.0.0.1",
        port,
        "nc",
        MqttVersion::V5,
    ));
    assert!(matches!(
        client.connect().await,
        Err(MqttError::MalformedPacket(_))
    ));
}

#[tokio::test]
async fn second_connect_and_repeat_disconnect_are_benign() {
    let port = fake_broker(|s, _b| async move {
        let _keep_open = s;
        tokio::time::sleep(Duration::from_secs(3)).await;
    })
    .await;
    let client = connected_client(port, "twice").await;
    assert!(matches!(
        client.connect().await,
        Err(MqttError::AlreadyConnected)
    ));
    client.disconnect().await.unwrap();
    client.disconnect().await.unwrap();
    assert!(!client.is_connected());
}

/// A peer that stops reading must not wedge `publish`: the write times out
/// and the connection is declared dead.
#[tokio::test]
async fn stalled_write_times_out_and_kills_the_connection() {
    let port = fake_broker(|s, _b| async move {
        let _keep_open = s;
        // Never read again: socket buffers fill up.
        tokio::time::sleep(Duration::from_secs(20)).await;
    })
    .await;
    let mut options = ConnectOptions::new("127.0.0.1", port, "stall", MqttVersion::V5);
    options.operation_timeout_secs = 1;
    let client = MqttClient::new(options);
    let recorder = Arc::new(Recorder::default());
    client.set_message_listener(recorder.clone());
    client.connect().await.unwrap();

    let big = vec![0u8; 64 * 1024 * 1024];
    let err = client
        .publish("big".into(), big, QoS::AtMostOnce, false)
        .await
        .unwrap_err();
    assert!(matches!(err, MqttError::Timeout), "{err:?}");
    assert!(!client.is_connected());
    let reasons = recorder.disconnects.lock().unwrap().clone();
    assert!(
        reasons.iter().any(|r| r.contains("timed out")),
        "{reasons:?}"
    );
}

/// While the broker is unreachable the supervisor must keep retrying with
/// backoff, and a deliberate disconnect must stop it.
#[tokio::test]
async fn reconnect_supervisor_retries_then_stops_on_disconnect() {
    let port = fake_broker(|stream, _b| async move {
        drop(stream); // and the listener goes away with this task
    })
    .await;
    let mut options = ConnectOptions::new("127.0.0.1", port, "retry", MqttVersion::V5);
    options.auto_reconnect = true;
    options.reconnect_backoff_secs = 1;
    options.reconnect_max_backoff_secs = 1;
    let client = MqttClient::new(options);
    client.connect().await.unwrap();

    timeout(Duration::from_secs(3), async {
        while client.is_connected() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("drop must be noticed");
    // Let at least one (failing) reconnect attempt happen.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert!(!client.is_connected());
    client.disconnect().await.unwrap();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(!client.is_connected(), "supervisor must stay stopped");
}

#[tokio::test]
async fn qos2_handshake_with_wrong_ack_types_is_reported() {
    let port = fake_broker(|mut s, mut b| async move {
        // 1st PUBLISH: answer PUBACK instead of PUBREC.
        let Packet::Publish(p) = read_packet(&mut s, &mut b).await else {
            panic!("expected PUBLISH");
        };
        send(
            &mut s,
            Packet::PubAck(SimpleAck::success(p.packet_id.unwrap())),
        )
        .await;
        // 2nd PUBLISH: PUBREC is right, but answer PUBREL with PUBACK.
        let Packet::Publish(p) = read_packet(&mut s, &mut b).await else {
            panic!("expected PUBLISH");
        };
        let id = p.packet_id.unwrap();
        send(&mut s, Packet::PubRec(SimpleAck::success(id))).await;
        assert!(matches!(
            read_packet(&mut s, &mut b).await,
            Packet::PubRel(_)
        ));
        send(&mut s, Packet::PubAck(SimpleAck::success(id))).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
    })
    .await;
    let client = connected_client(port, "q2wrong").await;
    for _ in 0..2 {
        assert!(matches!(
            client
                .publish("a".into(), b"x".to_vec(), QoS::ExactlyOnce, false)
                .await,
            Err(MqttError::MalformedPacket(_))
        ));
    }
}

#[tokio::test]
async fn enhanced_auth_refuses_connack_with_different_method() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = BytesMut::new();
        assert!(matches!(
            read_packet(&mut stream, &mut buf).await,
            Packet::Connect(_)
        ));
        let ack = Packet::ConnAck(ConnAckPacket {
            session_present: false,
            reason_code: ConnectReasonCode::SUCCESS,
            properties: Properties::with_auth("WRONG", Some(bytes::Bytes::from_static(b"final"))),
        });
        stream
            .write_all(&ack.encode(MqttVersion::V5).unwrap())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
    });
    let mut options = ConnectOptions::new("127.0.0.1", port, "wrong-method", MqttVersion::V5);
    options.auth_method = Some("EXPECTED".into());
    let client = MqttClient::new(options);
    client.set_auth_verifier(Arc::new(AcceptAuth));
    assert!(
        client.connect().await.is_err(),
        "mismatched method must not establish a session"
    );
    assert!(!client.is_connected());
}

async fn auth_reply_server(reply: Packet) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = BytesMut::new();
        assert!(matches!(
            read_packet(&mut stream, &mut buf).await,
            Packet::Connect(_)
        ));
        stream
            .write_all(&reply.encode(MqttVersion::V5).unwrap())
            .await
            .unwrap();
        // Keep a successful session alive until the client disconnects.
        let mut byte = [0; 1];
        let _ = timeout(Duration::from_secs(3), stream.read(&mut byte)).await;
    });
    port
}

fn auth_ack(properties: Properties) -> Packet {
    Packet::ConnAck(ConnAckPacket {
        session_present: false,
        reason_code: ConnectReasonCode::SUCCESS,
        properties,
    })
}

fn auth_options(port: u16) -> ConnectOptions {
    let mut options = ConnectOptions::new("127.0.0.1", port, "test-auth", MqttVersion::V5);
    options.auth_method = Some("X".into());
    options
}

#[tokio::test]
async fn enhanced_auth_requires_explicit_verifier_before_connecting() {
    let client = MqttClient::new(auth_options(1));
    assert!(
        matches!(client.connect().await, Err(MqttError::ConnectionRefused(message)) if message.contains("MqttAuthVerifier"))
    );
    assert!(!client.is_connected());
}

#[tokio::test]
async fn verifier_receives_final_data_and_gates_connection() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Check {
        calls: Arc<AtomicUsize>,
        expected: Option<Vec<u8>>,
    }
    impl mqtt_client::MqttAuthVerifier for Check {
        fn verify(&self, method: String, data: Option<Vec<u8>>) -> bool {
            self.calls.fetch_add(1, Ordering::SeqCst);
            method == "X" && data == self.expected
        }
    }
    for (wire, expected, success) in [
        (Some(b"valid".to_vec()), Some(b"valid".to_vec()), true),
        (Some(b"forged".to_vec()), Some(b"valid".to_vec()), false),
        (None, Some(b"valid".to_vec()), false),
        (None, None, true),
    ] {
        let port =
            auth_reply_server(auth_ack(Properties::with_auth("X", wire.map(Bytes::from)))).await;
        let client = MqttClient::new(auth_options(port));
        let calls = Arc::new(AtomicUsize::new(0));
        client.set_auth_verifier(Arc::new(Check {
            calls: calls.clone(),
            expected,
        }));
        let result = client.connect().await;
        assert_eq!(result.is_ok(), success, "{result:?}");
        assert_eq!(client.is_connected(), success);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        if success {
            client.disconnect().await.unwrap();
        }
    }
}

#[tokio::test]
async fn connack_method_must_match_and_be_unique() {
    use mqtt_client::protocol::properties::Property;
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Count(Arc<AtomicUsize>);
    impl mqtt_client::MqttAuthVerifier for Count {
        fn verify(&self, _: String, _: Option<Vec<u8>>) -> bool {
            self.0.fetch_add(1, Ordering::SeqCst);
            true
        }
    }
    let mut duplicate_method = Properties::with_auth("X", None);
    duplicate_method.push(Property::AuthenticationMethod("X".into()));
    let mut duplicate_data = Properties::with_auth("X", Some(Bytes::from_static(b"a")));
    duplicate_data.push(Property::AuthenticationData(Bytes::from_static(b"b")));
    let mut data_only = Properties::new();
    data_only.push(Property::AuthenticationData(Bytes::new()));
    for properties in [
        Properties::new(),
        Properties::with_auth("Y", None),
        duplicate_method,
        duplicate_data,
        data_only,
    ] {
        let port = auth_reply_server(auth_ack(properties)).await;
        let client = MqttClient::new(auth_options(port));
        let calls = Arc::new(AtomicUsize::new(0));
        client.set_auth_verifier(Arc::new(Count(calls.clone())));
        assert!(client.connect().await.is_err());
        assert!(!client.is_connected());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
    let port = auth_reply_server(auth_ack(Properties::with_auth("X", None))).await;
    let client = MqttClient::new(ConnectOptions::new(
        "127.0.0.1",
        port,
        "no-auth",
        MqttVersion::V5,
    ));
    assert!(
        client.connect().await.is_err(),
        "unsolicited CONNACK auth is invalid"
    );
}

#[tokio::test]
async fn challenge_method_must_match_before_handler_is_called() {
    use mqtt_client::protocol::packet::AuthPacket;
    use mqtt_client::protocol::properties::Property;
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Count(Arc<AtomicUsize>);
    impl mqtt_client::MqttAuthHandler for Count {
        fn respond(&self, _: String, _: Vec<u8>) -> Option<Vec<u8>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Some(vec![])
        }
    }
    let mut duplicate = Properties::with_auth("X", None);
    duplicate.push(Property::AuthenticationMethod("X".into()));
    for properties in [
        Properties::new(),
        Properties::with_auth("Y", None),
        duplicate,
    ] {
        let port = auth_reply_server(Packet::Auth(AuthPacket {
            reason_code: AuthPacket::CONTINUE,
            properties,
        }))
        .await;
        let client = MqttClient::new(auth_options(port));
        let calls = Arc::new(AtomicUsize::new(0));
        client.set_auth_handler(Arc::new(Count(calls.clone())));
        client.set_auth_verifier(Arc::new(AcceptAuth));
        assert!(client.connect().await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(!client.is_connected());
    }
}

#[tokio::test]
async fn panicking_verifier_is_refused() {
    struct Panics;
    impl mqtt_client::MqttAuthVerifier for Panics {
        fn verify(&self, _: String, _: Option<Vec<u8>>) -> bool {
            panic!("verifier failed")
        }
    }
    let port = auth_reply_server(auth_ack(Properties::with_auth("X", None))).await;
    let client = MqttClient::new(auth_options(port));
    client.set_auth_verifier(Arc::new(Panics));
    assert!(client.connect().await.is_err());
    assert!(!client.is_connected());
}

#[tokio::test]
async fn timed_out_callback_holds_single_client_slot_until_return() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Slow(Arc<AtomicUsize>);
    impl mqtt_client::MqttAuthVerifier for Slow {
        fn verify(&self, _: String, _: Option<Vec<u8>>) -> bool {
            self.0.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(Duration::from_secs(3));
            true
        }
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::new();
            read_packet(&mut stream, &mut buf).await;
            stream
                .write_all(
                    &auth_ack(Properties::with_auth("X", None))
                        .encode(MqttVersion::V5)
                        .unwrap(),
                )
                .await
                .unwrap();
        }
    });
    let mut options = auth_options(port);
    options.connect_timeout_secs = 1;
    let client = MqttClient::new(options);
    let calls = Arc::new(AtomicUsize::new(0));
    client.set_auth_verifier(Arc::new(Slow(calls.clone())));
    assert!(matches!(client.connect().await, Err(MqttError::Timeout)));
    assert!(
        matches!(client.connect().await, Err(MqttError::ConnectionRefused(message)) if message.contains("still running"))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(!client.is_connected());
}

#[tokio::test]
async fn enhanced_auth_snapshots_callback_pair_for_each_handshake() {
    use mqtt_client::protocol::packet::AuthPacket;
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Held {
        entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }
    impl mqtt_client::MqttAuthHandler for Held {
        fn respond(&self, _: String, _: Vec<u8>) -> Option<Vec<u8>> {
            if let Some(tx) = self.entered.lock().unwrap().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = self.release.lock().unwrap().take() {
                let _ = rx.recv_timeout(Duration::from_secs(3));
            }
            Some(vec![1])
        }
    }
    struct Answer;
    impl mqtt_client::MqttAuthHandler for Answer {
        fn respond(&self, _: String, _: Vec<u8>) -> Option<Vec<u8>> {
            Some(vec![1])
        }
    }
    struct Verify {
        calls: Arc<AtomicUsize>,
        allow: bool,
    }
    impl mqtt_client::MqttAuthVerifier for Verify {
        fn verify(&self, _: String, _: Option<Vec<u8>>) -> bool {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.allow
        }
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let peer = tokio::spawn(async move {
        for i in 0..2 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::new();
            assert!(matches!(
                read_packet(&mut stream, &mut buf).await,
                Packet::Connect(_)
            ));
            let challenge = Packet::Auth(AuthPacket::continue_with("X", Bytes::from_static(b"c")));
            stream
                .write_all(&challenge.encode(MqttVersion::V5).unwrap())
                .await
                .unwrap();
            assert!(matches!(
                read_packet(&mut stream, &mut buf).await,
                Packet::Auth(_)
            ));
            stream
                .write_all(
                    &auth_ack(Properties::with_auth("X", None))
                        .encode(MqttVersion::V5)
                        .unwrap(),
                )
                .await
                .unwrap();
            if i == 0 {
                assert!(matches!(
                    read_packet(&mut stream, &mut buf).await,
                    Packet::Disconnect(_)
                ));
            }
        }
    });
    let client = Arc::new(MqttClient::new(auth_options(port)));
    let old_calls = Arc::new(AtomicUsize::new(0));
    let new_calls = Arc::new(AtomicUsize::new(0));
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    client.set_enhanced_auth_callbacks(
        Arc::new(Held {
            entered: Mutex::new(Some(entered_tx)),
            release: Mutex::new(Some(release_rx)),
        }),
        Arc::new(Verify {
            calls: old_calls.clone(),
            allow: true,
        }),
    );
    let connecting = {
        let c = client.clone();
        tokio::spawn(async move { c.connect().await })
    };
    timeout(Duration::from_secs(2), entered_rx)
        .await
        .unwrap()
        .unwrap();
    client.set_enhanced_auth_callbacks(
        Arc::new(Answer),
        Arc::new(Verify {
            calls: new_calls.clone(),
            allow: false,
        }),
    );
    release_tx.send(()).unwrap();
    connecting.await.unwrap().unwrap();
    assert_eq!(old_calls.load(Ordering::SeqCst), 1);
    assert_eq!(new_calls.load(Ordering::SeqCst), 0);
    client.disconnect().await.unwrap();
    assert!(client.connect().await.is_err());
    assert_eq!(new_calls.load(Ordering::SeqCst), 1);
    assert!(!client.is_connected());
    peer.await.unwrap();
}

#[tokio::test]
async fn enhanced_auth_challenge_presence_must_be_distinguishable() {
    use mqtt_client::protocol::packet::AuthPacket;
    struct Capture {
        challenges: Arc<Mutex<Vec<Option<Vec<u8>>>>>,
        initial: Option<Vec<u8>>,
    }
    impl mqtt_client::MqttAuthExchange for Capture {
        fn initial(&self, _: String) -> Option<mqtt_client::MqttAuthData> {
            Some(mqtt_client::MqttAuthData {
                data: self.initial.clone(),
            })
        }
        fn respond(&self, _: String, data: Option<Vec<u8>>) -> Option<mqtt_client::MqttAuthData> {
            self.challenges.lock().unwrap().push(data.clone());
            Some(mqtt_client::MqttAuthData { data })
        }
        fn verify(&self, _: String, _: Option<Vec<u8>>) -> bool {
            true
        }
    }
    let captures = Arc::new(Mutex::new(Vec::new()));
    for data in [None, Some(Bytes::new())] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let initial = data.as_ref().map(|d| d.to_vec());
        let peer = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buffer = BytesMut::new();
            let Packet::Connect(connect) = read_packet(&mut stream, &mut buffer).await else {
                panic!("expected CONNECT")
            };
            assert_eq!(
                connect.properties.checked_auth().unwrap(),
                Some(("X", data.as_ref()))
            );
            let packet = Packet::Auth(AuthPacket {
                reason_code: AuthPacket::CONTINUE,
                properties: Properties::with_auth("X", data.clone()),
            });
            stream
                .write_all(&packet.encode(MqttVersion::V5).unwrap())
                .await
                .unwrap();
            let Packet::Auth(response) = read_packet(&mut stream, &mut buffer).await else {
                panic!("expected AUTH")
            };
            assert_eq!(
                response.properties.checked_auth().unwrap(),
                Some(("X", data.as_ref()))
            );
            stream
                .write_all(
                    &auth_ack(Properties::with_auth("X", None))
                        .encode(MqttVersion::V5)
                        .unwrap(),
                )
                .await
                .unwrap();
            assert!(matches!(
                read_packet(&mut stream, &mut buffer).await,
                Packet::Disconnect(_)
            ));
        });
        let client = MqttClient::new(auth_options(port));
        client.set_auth_exchange(Arc::new(Capture {
            challenges: captures.clone(),
            initial,
        }));
        client.connect().await.unwrap();
        client.disconnect().await.unwrap();
        peer.await.unwrap();
    }
    let values = captures.lock().unwrap();
    assert_eq!(values.len(), 2);
    assert_eq!(values[0], None);
    assert_eq!(values[1], Some(vec![]));
}

#[tokio::test]
async fn legacy_static_initial_data_is_single_use() {
    let port = auth_reply_server(auth_ack(Properties::with_auth("X", None))).await;
    let mut options = auth_options(port);
    options.auth_data = Some(b"nonce".to_vec());
    let client = MqttClient::new(options);
    client.set_auth_verifier(Arc::new(AcceptAuth));
    client.connect().await.unwrap();
    client.disconnect().await.unwrap();
    assert!(
        matches!(client.connect().await, Err(MqttError::Protocol(message)) if message.contains("single-use"))
    );
    assert!(!client.is_connected());
}

#[tokio::test]
async fn exchange_rejects_static_initial_data_and_aborted_initial() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Abort(Arc<AtomicUsize>);
    impl mqtt_client::MqttAuthExchange for Abort {
        fn initial(&self, _: String) -> Option<mqtt_client::MqttAuthData> {
            self.0.fetch_add(1, Ordering::SeqCst);
            None
        }
        fn respond(&self, _: String, _: Option<Vec<u8>>) -> Option<mqtt_client::MqttAuthData> {
            panic!("must not respond")
        }
        fn verify(&self, _: String, _: Option<Vec<u8>>) -> bool {
            panic!("must not verify")
        }
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let mut options = auth_options(1);
    options.auth_data = Some(b"static".to_vec());
    let client = MqttClient::new(options);
    client.set_auth_exchange(Arc::new(Abort(calls.clone())));
    assert!(
        matches!(client.connect().await, Err(MqttError::Protocol(message)) if message.contains("cannot be combined"))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let client = MqttClient::new(auth_options(1));
    client.set_auth_exchange(Arc::new(Abort(calls.clone())));
    assert!(matches!(
        client.connect().await,
        Err(MqttError::ConnectionRefused(_))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(!client.is_connected());
}

#[tokio::test]
async fn exchange_initial_runs_again_after_failed_transport_attempt() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Initial(Arc<AtomicUsize>);
    impl mqtt_client::MqttAuthExchange for Initial {
        fn initial(&self, _: String) -> Option<mqtt_client::MqttAuthData> {
            let n = self.0.fetch_add(1, Ordering::SeqCst) + 1;
            Some(mqtt_client::MqttAuthData {
                data: Some(vec![n as u8]),
            })
        }
        fn respond(&self, _: String, _: Option<Vec<u8>>) -> Option<mqtt_client::MqttAuthData> {
            None
        }
        fn verify(&self, _: String, _: Option<Vec<u8>>) -> bool {
            false
        }
    }
    // Keep a listener reserved so no external process can win a port race;
    // incomplete mTLS configuration fails deterministically after TCP opens.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut options = auth_options(port);
    options.tls = Some(TlsOptions {
        ca_cert_pem: None,
        client_cert_pem: Some(vec![]),
        client_key_pem: None,
        insecure_skip_certificate_verification: false,
    });
    let calls = Arc::new(AtomicUsize::new(0));
    let client = MqttClient::new(options);
    client.set_auth_exchange(Arc::new(Initial(calls.clone())));
    assert!(matches!(
        client.connect().await,
        Err(MqttError::Protocol(_))
    ));
    assert!(matches!(
        client.connect().await,
        Err(MqttError::Protocol(_))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn shared_factory_creates_isolated_exchanges_for_concurrent_clients() {
    use mqtt_client::protocol::packet::AuthPacket;
    use mqtt_client::{MqttAuthData, MqttAuthExchange, MqttAuthExchangeFactory};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Exchange {
        id: u8,
        drops: Arc<AtomicUsize>,
    }
    impl Drop for Exchange {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    impl MqttAuthExchange for Exchange {
        fn initial(&self, method: String) -> Option<MqttAuthData> {
            assert_eq!(method, "X");
            Some(MqttAuthData {
                data: Some(vec![self.id]),
            })
        }
        fn respond(&self, method: String, data: Option<Vec<u8>>) -> Option<MqttAuthData> {
            if method == "X" && data == Some(vec![self.id]) {
                Some(MqttAuthData { data })
            } else {
                None
            }
        }
        fn verify(&self, method: String, data: Option<Vec<u8>>) -> bool {
            method == "X" && data == Some(vec![self.id])
        }
    }
    struct Factory {
        count: AtomicUsize,
        drops: Arc<AtomicUsize>,
    }
    impl MqttAuthExchangeFactory for Factory {
        fn create(&self, method: String) -> Option<Arc<dyn MqttAuthExchange>> {
            assert_eq!(method, "X");
            let id = (self.count.fetch_add(1, Ordering::SeqCst) + 1) as u8;
            Some(Arc::new(Exchange {
                id,
                drops: self.drops.clone(),
            }))
        }
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let peer = tokio::spawn(async move {
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let mut tasks = Vec::new();
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let barrier = barrier.clone();
            tasks.push(tokio::spawn(async move {
                let mut buf = BytesMut::new();
                let Packet::Connect(connect) = read_packet(&mut stream, &mut buf).await else {
                    panic!("expected CONNECT")
                };
                let data = connect.properties.auth_data().unwrap().clone();
                assert_eq!(data.len(), 1);
                barrier.wait().await;
                let auth = Packet::Auth(AuthPacket::continue_with("X", data.clone()));
                stream
                    .write_all(&auth.encode(MqttVersion::V5).unwrap())
                    .await
                    .unwrap();
                let Packet::Auth(reply) = read_packet(&mut stream, &mut buf).await else {
                    panic!("expected AUTH")
                };
                assert_eq!(reply.properties.auth_data(), Some(&data));
                stream
                    .write_all(
                        &auth_ack(Properties::with_auth("X", Some(data)))
                            .encode(MqttVersion::V5)
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert!(matches!(
                    read_packet(&mut stream, &mut buf).await,
                    Packet::Disconnect(_)
                ));
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
    });
    let drops = Arc::new(AtomicUsize::new(0));
    let factory = Arc::new(Factory {
        count: AtomicUsize::new(0),
        drops: drops.clone(),
    });
    let c1 = MqttClient::new(auth_options(port));
    let c2 = MqttClient::new(auth_options(port));
    c1.set_auth_exchange_factory(factory.clone());
    c2.set_auth_exchange_factory(factory.clone());
    let (a, b) = tokio::join!(c1.connect(), c2.connect());
    a.unwrap();
    b.unwrap();
    assert!(c1.is_connected() && c2.is_connected());
    assert_eq!(factory.count.load(Ordering::SeqCst), 2);
    assert_eq!(drops.load(Ordering::SeqCst), 2);
    let (a, b) = tokio::join!(c1.disconnect(), c2.disconnect());
    a.unwrap();
    b.unwrap();
    peer.await.unwrap();
}

#[tokio::test]
async fn exchange_factory_refusal_panic_and_static_conflict_fail_closed() {
    use mqtt_client::{MqttAuthExchange, MqttAuthExchangeFactory};
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Factory {
        calls: Arc<AtomicUsize>,
        panic: bool,
    }
    impl MqttAuthExchangeFactory for Factory {
        fn create(&self, _: String) -> Option<Arc<dyn MqttAuthExchange>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            assert!(!self.panic, "factory panic");
            None
        }
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let calls = Arc::new(AtomicUsize::new(0));
    for panic in [false, true] {
        let client = MqttClient::new(auth_options(port));
        client.set_auth_exchange_factory(Arc::new(Factory {
            calls: calls.clone(),
            panic,
        }));
        assert!(matches!(
            client.connect().await,
            Err(MqttError::ConnectionRefused(_))
        ));
        assert!(!client.is_connected());
    }
    let mut options = auth_options(port);
    options.auth_data = Some(vec![1]);
    let client = MqttClient::new(options);
    client.set_auth_exchange_factory(Arc::new(Factory {
        calls: calls.clone(),
        panic: false,
    }));
    assert!(matches!(
        client.connect().await,
        Err(MqttError::Protocol(_))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(
        tokio::time::timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err(),
        "no failed factory attempt may write CONNECT"
    );
}

#[tokio::test]
async fn cancelled_exchange_factory_retains_callback_slot_until_return() {
    use mqtt_client::{MqttAuthExchange, MqttAuthExchangeFactory};
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Factory {
        count: AtomicUsize,
        entered: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }
    impl MqttAuthExchangeFactory for Factory {
        fn create(&self, _: String) -> Option<Arc<dyn MqttAuthExchange>> {
            self.count.fetch_add(1, Ordering::SeqCst);
            if let Some(tx) = self.entered.lock().unwrap().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = self.release.lock().unwrap().take() {
                let _ = rx.recv_timeout(Duration::from_secs(3));
            }
            None
        }
    }
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let factory = Arc::new(Factory {
        count: AtomicUsize::new(0),
        entered: std::sync::Mutex::new(Some(entered_tx)),
        release: std::sync::Mutex::new(Some(release_rx)),
    });
    let client = Arc::new(MqttClient::new(auth_options(1)));
    client.set_auth_exchange_factory(factory.clone());
    let c = client.clone();
    let task = tokio::spawn(async move { c.connect().await });
    tokio::time::timeout(Duration::from_secs(2), entered_rx)
        .await
        .unwrap()
        .unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(
        matches!(client.connect().await, Err(MqttError::ConnectionRefused(msg)) if msg.contains("still running"))
    );
    assert_eq!(factory.count.load(Ordering::SeqCst), 1);
    release_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match client.connect().await {
                Err(MqttError::ConnectionRefused(msg)) if msg.contains("still running") => {
                    tokio::task::yield_now().await
                }
                Err(MqttError::ConnectionRefused(msg)) if msg.contains("factory refused") => break,
                other => panic!("unexpected {other:?}"),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(factory.count.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn exchange_factory_replacement_keeps_inflight_snapshot() {
    use mqtt_client::{MqttAuthData, MqttAuthExchange, MqttAuthExchangeFactory};
    struct Exchange(u8);
    impl MqttAuthExchange for Exchange {
        fn initial(&self, _: String) -> Option<MqttAuthData> {
            Some(MqttAuthData {
                data: Some(vec![self.0]),
            })
        }
        fn respond(&self, _: String, _: Option<Vec<u8>>) -> Option<MqttAuthData> {
            None
        }
        fn verify(&self, _: String, data: Option<Vec<u8>>) -> bool {
            data == Some(vec![self.0])
        }
    }
    struct Factory {
        id: u8,
        entered: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }
    impl MqttAuthExchangeFactory for Factory {
        fn create(&self, _: String) -> Option<Arc<dyn MqttAuthExchange>> {
            if let Some(tx) = self.entered.lock().unwrap().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = self.release.lock().unwrap().take() {
                let _ = rx.recv_timeout(Duration::from_secs(3));
            }
            Some(Arc::new(Exchange(self.id)))
        }
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let peer = tokio::spawn(async move {
        for id in [1, 2] {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::new();
            let Packet::Connect(connect) = read_packet(&mut stream, &mut buf).await else {
                panic!("expected CONNECT")
            };
            assert_eq!(
                connect.properties.auth_data().map(|d| d.as_ref()),
                Some(&[id][..])
            );
            stream
                .write_all(
                    &auth_ack(Properties::with_auth("X", Some(Bytes::from(vec![id]))))
                        .encode(MqttVersion::V5)
                        .unwrap(),
                )
                .await
                .unwrap();
            assert!(matches!(
                read_packet(&mut stream, &mut buf).await,
                Packet::Disconnect(_)
            ));
        }
    });
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let client = Arc::new(MqttClient::new(auth_options(port)));
    client.set_auth_exchange_factory(Arc::new(Factory {
        id: 1,
        entered: std::sync::Mutex::new(Some(entered_tx)),
        release: std::sync::Mutex::new(Some(release_rx)),
    }));
    let c = client.clone();
    let first = tokio::spawn(async move { c.connect().await });
    tokio::time::timeout(Duration::from_secs(2), entered_rx)
        .await
        .unwrap()
        .unwrap();
    client.set_auth_exchange_factory(Arc::new(Factory {
        id: 2,
        entered: std::sync::Mutex::new(None),
        release: std::sync::Mutex::new(None),
    }));
    release_tx.send(()).unwrap();
    first.await.unwrap().unwrap();
    client.disconnect().await.unwrap();
    client.connect().await.unwrap();
    client.disconnect().await.unwrap();
    peer.await.unwrap();
}

#[tokio::test]
async fn disconnect_cancels_pending_handshake_without_waiting_for_server() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = BytesMut::new();
        assert!(matches!(
            read_packet(&mut stream, &mut buf).await,
            Packet::Connect(_)
        ));
        let _ = seen_tx.send(());
        let _ = release_rx.await;
        let ack = auth_ack(Properties::new()).encode(MqttVersion::V5).unwrap();
        let _ = stream.write_all(&ack).await;
    });
    let opts = ConnectOptions::new("127.0.0.1", port, "cancel-handshake", MqttVersion::V5);
    let client = Arc::new(MqttClient::new(opts));
    let c = client.clone();
    let connecting = tokio::spawn(async move { c.connect().await });
    tokio::time::timeout(Duration::from_secs(2), seen_rx)
        .await
        .unwrap()
        .unwrap();
    let disconnected = tokio::time::timeout(Duration::from_millis(150), client.disconnect()).await;
    let result = tokio::time::timeout(Duration::from_secs(1), connecting).await;
    let _ = release_tx.send(());
    peer.await.unwrap();
    assert!(
        disconnected.is_ok(),
        "disconnect must not wait for a pending handshake"
    );
    assert!(
        result
            .expect("cancel must stop handshake without server response")
            .unwrap()
            .is_err(),
        "disconnected handshake must not activate"
    );
    assert!(!client.is_connected());
}

#[tokio::test]
async fn concurrent_connect_is_refused_and_disconnect_cancels_handshake() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let client = Arc::new(MqttClient::new(ConnectOptions::new(
        "127.0.0.1",
        port,
        "single-flight",
        MqttVersion::V5,
    )));
    let c = client.clone();
    let first = tokio::spawn(async move { c.connect().await });
    let (mut stream, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut buf = BytesMut::new();
    assert!(matches!(
        read_packet(&mut stream, &mut buf).await,
        Packet::Connect(_)
    ));
    assert!(
        matches!(client.connect().await, Err(MqttError::ConnectionRefused(message)) if message.contains("already in progress"))
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
    client.disconnect().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), first)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert!(!client.is_connected());
}

#[tokio::test]
async fn disconnect_cancels_factory_wait_but_does_not_release_running_callback_slot() {
    use mqtt_client::{MqttAuthExchange, MqttAuthExchangeFactory};
    struct Held {
        entered: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }
    impl MqttAuthExchangeFactory for Held {
        fn create(&self, _: String) -> Option<Arc<dyn MqttAuthExchange>> {
            if let Some(tx) = self.entered.lock().unwrap().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = self.release.lock().unwrap().take() {
                let _ = rx.recv_timeout(Duration::from_secs(3));
            }
            None
        }
    }
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let client = Arc::new(MqttClient::new(auth_options(1)));
    client.set_auth_exchange_factory(Arc::new(Held {
        entered: std::sync::Mutex::new(Some(entered_tx)),
        release: std::sync::Mutex::new(Some(release_rx)),
    }));
    let c = client.clone();
    let pending = tokio::spawn(async move { c.connect().await });
    tokio::time::timeout(Duration::from_secs(2), entered_rx)
        .await
        .unwrap()
        .unwrap();
    client.disconnect().await.unwrap();
    let result = tokio::time::timeout(Duration::from_secs(1), pending)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(result, Err(MqttError::ConnectionRefused(ref msg)) if msg.contains("cancelled"))
    );
    assert!(
        matches!(client.connect().await, Err(MqttError::ConnectionRefused(ref msg)) if msg.contains("still running"))
    );
    release_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match client.connect().await {
                Err(MqttError::ConnectionRefused(msg)) if msg.contains("still running") => {
                    tokio::task::yield_now().await
                }
                Err(MqttError::ConnectionRefused(msg)) if msg.contains("factory refused") => break,
                other => panic!("unexpected {other:?}"),
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_queued_enhanced_auth_preserves_presence_and_verifies_final() {
    use mqtt_client::protocol::packet::AuthPacket;
    use mqtt_client::queued_auth::{Phase, Response};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let peer = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = BytesMut::new();
        let Packet::Connect(connect) = read_packet(&mut stream, &mut buf).await else {
            panic!("expected CONNECT")
        };
        assert_eq!(
            connect.properties.auth_data().map(|d| d.as_ref()),
            Some(&[][..])
        );
        for data in [None, Some(Bytes::new())] {
            let challenge = Packet::Auth(AuthPacket {
                reason_code: AuthPacket::CONTINUE,
                properties: Properties::with_auth("X", data.clone()),
            });
            stream
                .write_all(&challenge.encode(MqttVersion::V5).unwrap())
                .await
                .unwrap();
            let Packet::Auth(reply) = read_packet(&mut stream, &mut buf).await else {
                panic!("expected AUTH")
            };
            assert_eq!(reply.properties.auth_data(), data.as_ref());
        }
        stream
            .write_all(
                &auth_ack(Properties::with_auth("X", Some(Bytes::new())))
                    .encode(MqttVersion::V5)
                    .unwrap(),
            )
            .await
            .unwrap();
        assert!(matches!(
            read_packet(&mut stream, &mut buf).await,
            Packet::Disconnect(_)
        ));
    });
    let client = Arc::new(MqttClient::new(auth_options(port)));
    client.configure_queued_enhanced_auth(true);
    let c = client.clone();
    let connect = tokio::spawn(async move { c.connect().await });
    let (id, initial) = client.next_queued_enhanced_auth(2000).await.unwrap();
    assert_eq!(initial.phase, Phase::Initial);
    assert_eq!(initial.method, "X");
    let attempt = initial.attempt_id;
    assert!(client.resolve_queued_enhanced_auth(
        id,
        Response {
            accept: true,
            data: Some(vec![])
        }
    ));
    for data in [None, Some(vec![])] {
        let (id, challenge) = client.next_queued_enhanced_auth(2000).await.unwrap();
        assert_eq!(challenge.attempt_id, attempt);
        assert_eq!(challenge.phase, Phase::Challenge);
        assert_eq!(challenge.data, data);
        assert!(client.resolve_queued_enhanced_auth(id, Response { accept: true, data }));
    }
    let (id, verify) = client.next_queued_enhanced_auth(2000).await.unwrap();
    assert_eq!(verify.attempt_id, attempt);
    assert_eq!(verify.phase, Phase::Verify);
    assert_eq!(verify.data, Some(vec![]));
    assert!(!client.is_connected());
    assert!(client.resolve_queued_enhanced_auth(
        id,
        Response {
            accept: true,
            data: None
        }
    ));
    connect.await.unwrap().unwrap();
    assert!(client.is_connected());
    client.disconnect().await.unwrap();
    peer.await.unwrap();
}

#[tokio::test]
async fn native_queued_auth_disconnect_and_mode_change_invalidate_pulled_request() {
    use mqtt_client::queued_auth::Response;
    let client = Arc::new(MqttClient::new(auth_options(1)));
    client.configure_queued_enhanced_auth(true);
    for disconnect in [true, false] {
        let c = client.clone();
        let pending = tokio::spawn(async move { c.connect().await });
        let (id, _) = client.next_queued_enhanced_auth(2000).await.unwrap();
        if disconnect {
            client.disconnect().await.unwrap();
        } else {
            client.configure_queued_enhanced_auth(false);
        }
        assert!(!client.resolve_queued_enhanced_auth(
            id,
            Response {
                accept: true,
                data: None
            }
        ));
        assert!(pending.await.unwrap().is_err());
        assert!(!client.is_connected());
    }
}

#[tokio::test]
async fn native_queued_auth_denial_and_new_attempt_use_distinct_ids() {
    use mqtt_client::queued_auth::Response;
    let client = Arc::new(MqttClient::new(auth_options(1)));
    client.configure_queued_enhanced_auth(true);
    let mut previous = 0;
    for _ in 0..2 {
        let c = client.clone();
        let pending = tokio::spawn(async move { c.connect().await });
        let (id, req) = client.next_queued_enhanced_auth(2000).await.unwrap();
        assert!(req.attempt_id > previous);
        previous = req.attempt_id;
        assert!(client.resolve_queued_enhanced_auth(
            id,
            Response {
                accept: false,
                data: None
            }
        ));
        assert!(!client.resolve_queued_enhanced_auth(
            id,
            Response {
                accept: true,
                data: None
            }
        ));
        assert!(pending.await.unwrap().is_err());
        assert!(!client.is_connected());
    }
}

#[tokio::test]
async fn native_queued_auth_rejects_oversized_auth_frame_before_decision() {
    use mqtt_client::protocol::packet::AuthPacket;
    use mqtt_client::protocol::properties::Property;
    use mqtt_client::queued_auth::Response;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let peer = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = BytesMut::new();
        assert!(matches!(
            read_packet(&mut stream, &mut buf).await,
            Packet::Connect(_)
        ));
        let mut properties = Properties::with_auth("X", None);
        for _ in 0..3 {
            properties.push(Property::UserProperty(("k".into(), "x".repeat(60_000))));
        }
        let frame = Packet::Auth(AuthPacket {
            reason_code: AuthPacket::CONTINUE,
            properties,
        })
        .encode(MqttVersion::V5)
        .unwrap();
        assert!(frame.len() > mqtt_client::queued_auth::MAX_FRAME_BYTES);
        let _ = stream.write_all(&frame).await;
    });
    let client = Arc::new(MqttClient::new(auth_options(port)));
    client.configure_queued_enhanced_auth(true);
    let c = client.clone();
    let pending = tokio::spawn(async move { c.connect().await });
    let (id, _) = client.next_queued_enhanced_auth(2000).await.unwrap();
    assert!(client.resolve_queued_enhanced_auth(
        id,
        Response {
            accept: true,
            data: None
        }
    ));
    assert!(
        tokio::time::timeout(Duration::from_secs(3), pending)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert!(client.next_queued_enhanced_auth(30).await.is_none());
    assert!(!client.is_connected());
    peer.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn native_queued_auth_timeout_denies_and_rejects_late_answer() {
    use mqtt_client::queued_auth::Response;
    let client = Arc::new(MqttClient::new(auth_options(1)));
    client.configure_queued_enhanced_auth(true);
    let c = client.clone();
    let pending = tokio::spawn(async move { c.connect().await });
    let (id, _) = client.next_queued_enhanced_auth(1000).await.unwrap();
    tokio::time::advance(Duration::from_secs(10)).await;
    assert!(!client.resolve_queued_enhanced_auth(
        id,
        Response {
            accept: true,
            data: None
        }
    ));
    assert!(pending.await.unwrap().is_err());
    assert!(!client.is_connected());
}
