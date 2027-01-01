//! End-to-end integration tests: a real [`MqttBroker`] listening on an
//! ephemeral loopback port, driven by real [`MqttClient`] connections over
//! actual TCP sockets (nothing mocked). Each test gets its own broker
//! instance bound to port `0` so tests can run in parallel without port
//! collisions.

#![allow(clippy::unwrap_used)] // Test harness: a failed setup step should panic.
use std::sync::Arc;
use std::time::Duration;

use mqtt_broker::{MqttAuthProvider, MqttBroker, MqttBrokerConfig};
use mqtt_client::{ConnectOptions, MqttClient, MqttMessage, MqttMessageListener, MqttVersion, QoS};
use tokio::sync::mpsc;
use tokio::time::timeout;

/// Forwards every delivered message (and the one disconnect reason, if any)
/// to an unbounded channel so async test code can `.await` them instead of
/// polling shared state from inside the synchronous listener callback.
struct ChannelListener {
    tx: mpsc::UnboundedSender<MqttMessage>,
}

impl MqttMessageListener for ChannelListener {
    fn on_message(&self, message: MqttMessage) {
        let _ = self.tx.send(message);
    }

    fn on_disconnected(&self, _reason: String) {}
}

/// Starts a broker on an OS-assigned loopback port and returns it together
/// with that port. The broker is stopped when the returned guard is
/// dropped... actually `MqttBroker` has no `Drop` impl, so callers should
/// call `.stop().await` explicitly at the end of the test.
async fn start_broker(config_fn: impl FnOnce(&mut MqttBrokerConfig)) -> (MqttBroker, u16) {
    let mut config = MqttBrokerConfig::new("127.0.0.1", 0);
    config_fn(&mut config);
    let broker = MqttBroker::new(config);
    broker.start().await.expect("broker should bind and start");
    let port = broker
        .bound_port()
        .expect("port must be known after start()");
    (broker, port)
}

fn client(port: u16, client_id: &str) -> MqttClient {
    MqttClient::new(ConnectOptions::new(
        "127.0.0.1",
        port,
        client_id,
        MqttVersion::V5,
    ))
}

async fn recv_message(rx: &mut mpsc::UnboundedReceiver<MqttMessage>) -> MqttMessage {
    timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("timed out waiting for a message")
        .expect("channel closed unexpectedly")
}

async fn assert_no_message(rx: &mut mpsc::UnboundedReceiver<MqttMessage>) {
    let result = timeout(Duration::from_millis(300), rx.recv()).await;
    assert!(result.is_err(), "expected no message, but got one");
}

// ── MQTT-over-WebSocket ────────────────────────────────────────────────
// These drive a raw `tokio-tungstenite` WebSocket client speaking MQTT
// bytes directly (mirroring what a browser's `mqtt.js` does), rather than
// `mqtt_client::MqttClient` (which only speaks raw TCP) — proving the
// broker's WebSocket bridge (`crate`-internal `WsByteStream`) actually
// round-trips real MQTT packets, not just that it accepts a handshake.

use futures_util::{SinkExt, StreamExt};
use mqtt_client::protocol::connect::ConnectPacket;
use mqtt_client::protocol::packet::Packet;
use mqtt_client::protocol::properties::Properties;
use mqtt_client::protocol::publish::PublishPacket;
use mqtt_client::protocol::subscribe::{SubscribeFilter, SubscribePacket};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::client::Request;
async fn start_broker_with_ws() -> (MqttBroker, u16, u16) {
    let mut config = MqttBrokerConfig::new("127.0.0.1", 0);
    config.ws_port = Some(0);
    let broker = MqttBroker::new(config);
    broker.start().await.expect("broker should bind and start");
    let tcp_port = broker.bound_port().expect("tcp port must be known");
    let ws_port = broker.bound_ws_port().expect("ws port must be known");
    (broker, tcp_port, ws_port)
}

/// Connects a raw WebSocket client to the broker's `ws_port`, completing
/// the `mqtt` subprotocol handshake (MQTT-5.0 §6.4.1).
async fn connect_ws(
    ws_port: u16,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let request = Request::builder()
        .uri(format!("ws://127.0.0.1:{ws_port}/"))
        .header("Sec-WebSocket-Protocol", "mqtt")
        .header("Host", format!("127.0.0.1:{ws_port}"))
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header(
            "Sec-WebSocket-Key",
            tokio_tungstenite::tungstenite::handshake::client::generate_key(),
        )
        .body(())
        .unwrap();
    let (ws_stream, response) = tokio_tungstenite::connect_async(request)
        .await
        .expect("websocket handshake should succeed");
    assert_eq!(
        response
            .headers()
            .get("sec-websocket-protocol")
            .and_then(|v| v.to_str().ok()),
        Some("mqtt"),
        "broker must echo back the negotiated `mqtt` subprotocol"
    );
    ws_stream
}

#[tokio::test]
async fn websocket_client_connects_and_subscribes() {
    let (broker, _tcp_port, ws_port) = start_broker_with_ws().await;
    let mut ws = connect_ws(ws_port).await;

    let connect = Packet::Connect(ConnectPacket {
        version: MqttVersion::V5,
        client_id: "ws-raw-client".into(),
        clean_start: true,
        keep_alive: 30,
        username: None,
        password: None,
        will: None,
        properties: Properties::new(),
    });
    ws.send(Message::Binary(
        connect.encode(MqttVersion::V5).unwrap().to_vec().into(),
    ))
    .await
    .unwrap();

    let msg = ws.next().await.unwrap().unwrap();
    let Message::Binary(bytes) = msg else {
        panic!("expected a binary CONNACK message, got {msg:?}")
    };
    let mut buf = bytes::BytesMut::from(&bytes[..]);
    let packet = Packet::decode(&mut buf, MqttVersion::V5).unwrap().unwrap();
    let Packet::ConnAck(ack) = packet else {
        panic!("expected CONNACK, got {packet:?}")
    };
    assert!(ack.reason_code.is_success());

    broker.stop().await.unwrap();
}

#[tokio::test]
async fn websocket_subscriber_receives_publish_from_tcp_client() {
    let (broker, tcp_port, ws_port) = start_broker_with_ws().await;

    // Subscriber: raw WebSocket client (stands in for a browser).
    let mut ws = connect_ws(ws_port).await;
    let connect = Packet::Connect(ConnectPacket {
        version: MqttVersion::V5,
        client_id: "ws-subscriber".into(),
        clean_start: true,
        keep_alive: 30,
        username: None,
        password: None,
        will: None,
        properties: Properties::new(),
    });
    ws.send(Message::Binary(
        connect.encode(MqttVersion::V5).unwrap().to_vec().into(),
    ))
    .await
    .unwrap();
    ws.next().await.unwrap().unwrap(); // CONNACK

    let subscribe = Packet::Subscribe(SubscribePacket {
        packet_id: 1,
        filters: vec![SubscribeFilter::new("ws/bridge", QoS::AtLeastOnce)],
        properties: Properties::new(),
    });
    ws.send(Message::Binary(
        subscribe.encode(MqttVersion::V5).unwrap().to_vec().into(),
    ))
    .await
    .unwrap();
    ws.next().await.unwrap().unwrap(); // SUBACK

    // Publisher: a normal `MqttClient` over raw TCP.
    let publisher = client(tcp_port, "tcp-publisher");
    publisher.connect().await.unwrap();
    publisher
        .publish(
            "ws/bridge".into(),
            b"bridged across transports".to_vec(),
            QoS::AtLeastOnce,
            false,
        )
        .await
        .unwrap();

    let msg = timeout(Duration::from_secs(5), ws.next())
        .await
        .expect("timed out waiting for the bridged PUBLISH")
        .unwrap()
        .unwrap();
    let Message::Binary(bytes) = msg else {
        panic!("expected a binary PUBLISH message, got {msg:?}")
    };
    let mut buf = bytes::BytesMut::from(&bytes[..]);
    let packet = Packet::decode(&mut buf, MqttVersion::V5).unwrap().unwrap();
    let Packet::Publish(PublishPacket { topic, payload, .. }) = packet else {
        panic!("expected PUBLISH, got {packet:?}")
    };
    assert_eq!(topic, "ws/bridge");
    assert_eq!(payload, b"bridged across transports".as_slice());

    publisher.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn qos0_pub_sub_roundtrip() {
    let (broker, port) = start_broker(|_| {}).await;

    let (tx, mut rx) = mpsc::unbounded_channel();
    let subscriber = client(port, "sub");
    subscriber.set_message_listener(Arc::new(ChannelListener { tx }));
    subscriber.connect().await.unwrap();
    subscriber
        .subscribe("t/qos0".into(), QoS::AtMostOnce)
        .await
        .unwrap();

    let publisher = client(port, "pub");
    publisher.connect().await.unwrap();
    publisher
        .publish("t/qos0".into(), b"hello".to_vec(), QoS::AtMostOnce, false)
        .await
        .unwrap();

    let msg = recv_message(&mut rx).await;
    assert_eq!(msg.topic, "t/qos0");
    assert_eq!(msg.payload, b"hello");
    assert_eq!(msg.qos, QoS::AtMostOnce);

    publisher.disconnect().await.unwrap();
    subscriber.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn qos1_pub_sub_roundtrip() {
    let (broker, port) = start_broker(|_| {}).await;

    let (tx, mut rx) = mpsc::unbounded_channel();
    let subscriber = client(port, "sub");
    subscriber.set_message_listener(Arc::new(ChannelListener { tx }));
    subscriber.connect().await.unwrap();
    let sub_result = subscriber
        .subscribe("t/qos1".into(), QoS::AtLeastOnce)
        .await
        .unwrap();
    assert!(sub_result.reason_code < 0x80);

    let publisher = client(port, "pub");
    publisher.connect().await.unwrap();
    // `publish()` only resolves once the broker PUBACKs — a real
    // end-to-end acknowledgement, not a fire-and-forget send.
    publisher
        .publish(
            "t/qos1".into(),
            b"at least once".to_vec(),
            QoS::AtLeastOnce,
            false,
        )
        .await
        .unwrap();

    let msg = recv_message(&mut rx).await;
    assert_eq!(msg.payload, b"at least once");

    publisher.disconnect().await.unwrap();
    subscriber.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn qos2_pub_sub_roundtrip() {
    let (broker, port) = start_broker(|_| {}).await;

    let (tx, mut rx) = mpsc::unbounded_channel();
    let subscriber = client(port, "sub");
    subscriber.set_message_listener(Arc::new(ChannelListener { tx }));
    subscriber.connect().await.unwrap();
    subscriber
        .subscribe("t/qos2".into(), QoS::ExactlyOnce)
        .await
        .unwrap();

    let publisher = client(port, "pub");
    publisher.connect().await.unwrap();
    // Exercises the full four-part QoS 2 handshake: PUBLISH -> PUBREC ->
    // PUBREL -> PUBCOMP, on both the publisher and (internally, for
    // delivery to the subscriber) the broker side.
    publisher
        .publish(
            "t/qos2".into(),
            b"exactly once".to_vec(),
            QoS::ExactlyOnce,
            false,
        )
        .await
        .unwrap();

    let msg = recv_message(&mut rx).await;
    assert_eq!(msg.payload, b"exactly once");
    assert_eq!(msg.qos, QoS::ExactlyOnce);

    // No duplicate delivery.
    assert_no_message(&mut rx).await;

    publisher.disconnect().await.unwrap();
    subscriber.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn retained_message_delivered_to_new_subscriber() {
    let (broker, port) = start_broker(|_| {}).await;

    let publisher = client(port, "pub");
    publisher.connect().await.unwrap();
    publisher
        .publish(
            "t/retained".into(),
            b"sticky".to_vec(),
            QoS::AtLeastOnce,
            true,
        )
        .await
        .unwrap();
    publisher.disconnect().await.unwrap();

    // Subscriber connects *after* the retained message was published.
    let (tx, mut rx) = mpsc::unbounded_channel();
    let subscriber = client(port, "sub");
    subscriber.set_message_listener(Arc::new(ChannelListener { tx }));
    subscriber.connect().await.unwrap();
    subscriber
        .subscribe("t/retained".into(), QoS::AtLeastOnce)
        .await
        .unwrap();

    let msg = recv_message(&mut rx).await;
    assert_eq!(msg.topic, "t/retained");
    assert_eq!(msg.payload, b"sticky");
    assert!(msg.retain);

    subscriber.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn wildcard_subscription_matches_multiple_topics() {
    let (broker, port) = start_broker(|_| {}).await;

    let (tx, mut rx) = mpsc::unbounded_channel();
    let subscriber = client(port, "sub");
    subscriber.set_message_listener(Arc::new(ChannelListener { tx }));
    subscriber.connect().await.unwrap();
    subscriber
        .subscribe("sensors/+/temperature".into(), QoS::AtMostOnce)
        .await
        .unwrap();

    let publisher = client(port, "pub");
    publisher.connect().await.unwrap();
    publisher
        .publish(
            "sensors/kitchen/temperature".into(),
            b"21.5".to_vec(),
            QoS::AtMostOnce,
            false,
        )
        .await
        .unwrap();
    publisher
        .publish(
            "sensors/kitchen/humidity".into(),
            b"40".to_vec(),
            QoS::AtMostOnce,
            false,
        )
        .await
        .unwrap();
    publisher
        .publish(
            "sensors/bedroom/temperature".into(),
            b"19.0".to_vec(),
            QoS::AtMostOnce,
            false,
        )
        .await
        .unwrap();

    let first = recv_message(&mut rx).await;
    assert_eq!(first.topic, "sensors/kitchen/temperature");
    let second = recv_message(&mut rx).await;
    assert_eq!(second.topic, "sensors/bedroom/temperature");
    // The humidity topic (doesn't match `+/temperature`) must not arrive.
    assert_no_message(&mut rx).await;

    publisher.disconnect().await.unwrap();
    subscriber.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn unsubscribe_stops_further_delivery() {
    let (broker, port) = start_broker(|_| {}).await;

    let (tx, mut rx) = mpsc::unbounded_channel();
    let subscriber = client(port, "sub");
    subscriber.set_message_listener(Arc::new(ChannelListener { tx }));
    subscriber.connect().await.unwrap();
    subscriber
        .subscribe("t/unsub".into(), QoS::AtMostOnce)
        .await
        .unwrap();

    let publisher = client(port, "pub");
    publisher.connect().await.unwrap();
    publisher
        .publish("t/unsub".into(), b"before".to_vec(), QoS::AtMostOnce, false)
        .await
        .unwrap();
    recv_message(&mut rx).await;

    subscriber.unsubscribe("t/unsub".into()).await.unwrap();
    publisher
        .publish("t/unsub".into(), b"after".to_vec(), QoS::AtMostOnce, false)
        .await
        .unwrap();
    assert_no_message(&mut rx).await;

    publisher.disconnect().await.unwrap();
    subscriber.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

struct FixedCredentials;

impl MqttAuthProvider for FixedCredentials {
    fn authenticate(
        &self,
        _client_id: String,
        username: Option<String>,
        password: Option<Vec<u8>>,
    ) -> bool {
        username.as_deref() == Some("demo") && password.as_deref() == Some(b"demo")
    }
}

/// Holds a CONNECT inside the broker's existing blocking authentication pool.
struct HeldAuthentication {
    entered: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
}

impl MqttAuthProvider for HeldAuthentication {
    fn authenticate(&self, _: String, _: Option<String>, _: Option<Vec<u8>>) -> bool {
        if let Some(entered) = self.entered.lock().unwrap().take() {
            let _ = entered.send(());
        }
        self.release
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(5))
            .is_ok()
    }
}

#[tokio::test]
async fn old_authentication_cannot_attach_after_broker_restart() {
    let (broker, port) = start_broker(|_| {}).await;
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    broker.set_auth_provider(Arc::new(HeldAuthentication {
        entered: std::sync::Mutex::new(Some(entered_tx)),
        release: std::sync::Mutex::new(release_rx),
    }));
    let old = tokio::spawn(async move { client(port, "old-handshake").connect().await });
    timeout(Duration::from_secs(5), entered_rx)
        .await
        .unwrap()
        .unwrap();
    broker.stop().await.unwrap();
    broker.start().await.unwrap();
    release_tx.send(()).unwrap();
    let result = timeout(Duration::from_secs(5), old).await.unwrap().unwrap();
    assert!(result.is_err(), "old handshake attached after restart");
    assert_eq!(broker.client_count(), 0);
    broker.stop().await.unwrap();
}

struct StopFromObserver {
    broker: std::sync::Weak<MqttBroker>,
    result: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<bool>>>,
}

impl mqtt_broker::MqttMessageObserver for StopFromObserver {
    fn on_message(&self, _: String, _: mqtt_broker::ObservedMessage) {
        let Some(broker) = self.broker.upgrade() else {
            return;
        };
        let (tx, rx) = std::sync::mpsc::channel();
        let runtime = tokio::runtime::Handle::current();
        std::thread::spawn(move || {
            let stopped = runtime.block_on(broker.stop()).is_ok();
            let _ = tx.send(stopped);
        });
        let stopped = rx.recv_timeout(Duration::from_secs(2)).unwrap_or(false);
        if let Some(result) = self.result.lock().unwrap().take() {
            let _ = result.send(stopped);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn observer_can_wait_for_reentrant_stop_without_commit_gate_deadlock() {
    let (broker, port) = start_broker(|_| {}).await;
    let broker = Arc::new(broker);
    let (tx, rx) = tokio::sync::oneshot::channel();
    broker.set_message_observer(Arc::new(StopFromObserver {
        broker: Arc::downgrade(&broker),
        result: std::sync::Mutex::new(Some(tx)),
    }));
    let publisher = client(port, "reentrant-publisher");
    publisher.connect().await.unwrap();
    let _ = publisher
        .publish("reentrant".into(), b"x".to_vec(), QoS::AtMostOnce, false)
        .await;
    assert!(
        timeout(Duration::from_secs(5), rx).await.unwrap().unwrap(),
        "reentrant stop waited for observer's commit gate"
    );
    assert!(!broker.is_running());
}

struct HeldTopicAuthorization {
    action: mqtt_broker::TopicAction,
    entered: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
}

impl mqtt_broker::MqttAuthorizer for HeldTopicAuthorization {
    fn authorize(
        &self,
        client_id: String,
        action: mqtt_broker::TopicAction,
        topic: String,
    ) -> bool {
        if client_id == "racing-client" && action == self.action && topic == "race/topic" {
            if let Some(entered) = self.entered.lock().unwrap().take() {
                let _ = entered.send(());
            }
            return self
                .release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .is_ok();
        }
        true
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn takeover_during_publish_authorization_drops_old_publish_and_retained_message() {
    let (broker, port) = start_broker(|_| {}).await;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let subscriber = client(port, "race-subscriber");
    subscriber.set_message_listener(Arc::new(ChannelListener { tx }));
    subscriber.connect().await.unwrap();
    subscriber
        .subscribe("race/topic".into(), QoS::AtLeastOnce)
        .await
        .unwrap();
    let old = Arc::new(client(port, "racing-client"));
    old.connect().await.unwrap();

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    broker.set_authorizer(Arc::new(HeldTopicAuthorization {
        action: mqtt_broker::TopicAction::Publish,
        entered: std::sync::Mutex::new(Some(entered_tx)),
        release: std::sync::Mutex::new(release_rx),
    }));
    let publish = tokio::spawn({
        let old = old.clone();
        async move {
            old.publish(
                "race/topic".into(),
                b"stale".to_vec(),
                QoS::AtLeastOnce,
                true,
            )
            .await
        }
    });
    timeout(Duration::from_secs(5), entered_rx)
        .await
        .unwrap()
        .unwrap();
    let replacement = client(port, "racing-client");
    replacement.connect().await.unwrap();
    release_tx.send(()).unwrap();
    let _ = timeout(Duration::from_secs(5), publish)
        .await
        .unwrap()
        .unwrap();
    assert_no_message(&mut rx).await;
    // A fresh subscription would replay a retained stale PUBLISH if one was committed.
    let (retained_tx, mut retained_rx) = mpsc::unbounded_channel();
    let retained = client(port, "retained-check");
    retained.set_message_listener(Arc::new(ChannelListener { tx: retained_tx }));
    retained.connect().await.unwrap();
    retained
        .subscribe("race/topic".into(), QoS::AtLeastOnce)
        .await
        .unwrap();
    assert_no_message(&mut retained_rx).await;
    retained.disconnect().await.unwrap();
    replacement.disconnect().await.unwrap();
    subscriber.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn takeover_during_subscribe_authorization_does_not_subscribe_replacement() {
    let (broker, port) = start_broker(|_| {}).await;
    let old = Arc::new(client(port, "racing-client"));
    old.connect().await.unwrap();
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    broker.set_authorizer(Arc::new(HeldTopicAuthorization {
        action: mqtt_broker::TopicAction::Subscribe,
        entered: std::sync::Mutex::new(Some(entered_tx)),
        release: std::sync::Mutex::new(release_rx),
    }));
    let subscribe = tokio::spawn({
        let old = old.clone();
        async move { old.subscribe("race/topic".into(), QoS::AtLeastOnce).await }
    });
    timeout(Duration::from_secs(5), entered_rx)
        .await
        .unwrap()
        .unwrap();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let replacement = client(port, "racing-client");
    replacement.set_message_listener(Arc::new(ChannelListener { tx }));
    replacement.connect().await.unwrap();
    release_tx.send(()).unwrap();
    let _ = timeout(Duration::from_secs(5), subscribe)
        .await
        .unwrap()
        .unwrap();
    let publisher = client(port, "race-publisher");
    publisher.connect().await.unwrap();
    publisher
        .publish(
            "race/topic".into(),
            b"message".to_vec(),
            QoS::AtLeastOnce,
            false,
        )
        .await
        .unwrap();
    assert_no_message(&mut rx).await;
    publisher.disconnect().await.unwrap();
    replacement.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn auth_provider_accepts_correct_credentials() {
    let (broker, port) = start_broker(|_| {}).await;
    broker.set_auth_provider(Arc::new(FixedCredentials));

    let mut opts = ConnectOptions::new("127.0.0.1", port, "authed", MqttVersion::V5);
    opts.username = Some("demo".into());
    opts.password = Some(b"demo".to_vec());
    let good_client = MqttClient::new(opts);
    let result = good_client.connect().await.unwrap();
    assert_eq!(result.reason_code, 0x00);

    good_client.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn auth_provider_rejects_bad_credentials() {
    let (broker, port) = start_broker(|_| {}).await;
    broker.set_auth_provider(Arc::new(FixedCredentials));

    let mut opts = ConnectOptions::new("127.0.0.1", port, "not-authed", MqttVersion::V5);
    opts.username = Some("demo".into());
    opts.password = Some(b"WRONG".to_vec());
    let bad_client = MqttClient::new(opts);
    let err = bad_client.connect().await.unwrap_err();
    assert!(matches!(err, mqtt_client::MqttError::ConnectionRefused(_)));

    broker.stop().await.unwrap();
}

#[tokio::test]
async fn last_will_is_published_on_ungraceful_disconnect() {
    let (broker, port) = start_broker(|_| {}).await;

    let (tx, mut rx) = mpsc::unbounded_channel();
    let observer = client(port, "observer");
    observer.set_message_listener(Arc::new(ChannelListener { tx }));
    observer.connect().await.unwrap();
    observer
        .subscribe("t/will".into(), QoS::AtLeastOnce)
        .await
        .unwrap();

    let mut opts = ConnectOptions::new("127.0.0.1", port, "will-client", MqttVersion::V5);
    opts.will = Some(mqtt_client::WillOptions {
        topic: "t/will".into(),
        payload: b"gone".to_vec(),
        qos: QoS::AtLeastOnce,
        retain: false,
    });
    let will_client = MqttClient::new(opts);
    will_client.connect().await.unwrap();

    // Drop (not `disconnect()`) so the socket closes without a DISCONNECT
    // packet — the broker must treat this as an ungraceful loss and
    // publish the will on the client's behalf.
    drop(will_client);

    let msg = recv_message(&mut rx).await;
    assert_eq!(msg.topic, "t/will");
    assert_eq!(msg.payload, b"gone");

    observer.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn offline_session_resumes_and_flushes_queued_messages() {
    let (broker, port) = start_broker(|_| {}).await;

    // MQTT 3.1.1 clean_start=false retains the session and offline queue.
    // MQTT 5 persistence is exercised separately with explicit expiry.
    let mut opts = ConnectOptions::new("127.0.0.1", port, "persist-me", MqttVersion::V311);
    opts.clean_start = false;
    let first = MqttClient::new(opts.clone());
    let result = first.connect().await.unwrap();
    assert!(
        !result.session_present,
        "first-ever CONNECT for a client id must not report a resumed session"
    );
    first
        .subscribe("t/persist".into(), QoS::AtLeastOnce)
        .await
        .unwrap();
    // Graceful disconnect (not drop): clean_start=false means the session
    // — including this subscription — must still survive.
    first.disconnect().await.unwrap();

    // Published while "persist-me" is offline — the broker must queue this
    // for later delivery instead of silently dropping it.
    let publisher = client(port, "pub");
    publisher.connect().await.unwrap();
    publisher
        .publish(
            "t/persist".into(),
            b"queued while offline".to_vec(),
            QoS::AtLeastOnce,
            false,
        )
        .await
        .unwrap();
    publisher.disconnect().await.unwrap();

    // Reconnect with the same client id and clean_start=false: the broker
    // must report session_present=true and immediately flush the queued
    // message, without needing to re-subscribe.
    let (tx2, mut rx2) = mpsc::unbounded_channel();
    let second = MqttClient::new(opts);
    second.set_message_listener(Arc::new(ChannelListener { tx: tx2 }));
    let result = second.connect().await.unwrap();
    assert!(
        result.session_present,
        "reconnecting with clean_start=false must resume the prior session"
    );

    let msg = recv_message(&mut rx2).await;
    assert_eq!(msg.topic, "t/persist");
    assert_eq!(msg.payload, b"queued while offline");

    second.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn empty_payload_retained_publish_clears_it() {
    let (broker, port) = start_broker(|_| {}).await;

    let publisher = client(port, "pub");
    publisher.connect().await.unwrap();
    publisher
        .publish(
            "t/clear-me".into(),
            b"sticky".to_vec(),
            QoS::AtLeastOnce,
            true,
        )
        .await
        .unwrap();
    // An empty-payload retained PUBLISH must clear the topic's retained
    // message (MQTT-3.3.1-10), not store an empty one.
    publisher
        .publish("t/clear-me".into(), Vec::new(), QoS::AtLeastOnce, true)
        .await
        .unwrap();
    publisher.disconnect().await.unwrap();

    // A subscriber connecting *after* the clear must get nothing retained.
    let (tx, mut rx) = mpsc::unbounded_channel();
    let subscriber = client(port, "sub");
    subscriber.set_message_listener(Arc::new(ChannelListener { tx }));
    subscriber.connect().await.unwrap();
    subscriber
        .subscribe("t/clear-me".into(), QoS::AtLeastOnce)
        .await
        .unwrap();
    assert_no_message(&mut rx).await;

    subscriber.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn max_clients_rejects_connections_past_the_limit() {
    let (broker, port) = start_broker(|c| c.max_clients = 1).await;

    let first = client(port, "first");
    let result = first.connect().await.unwrap();
    assert_eq!(result.reason_code, 0x00);

    // A second, concurrent connection must be refused with "quota exceeded"
    // (0x97) while the first is still connected.
    let second = client(port, "second");
    let err = second.connect().await.unwrap_err();
    assert!(matches!(err, mqtt_client::MqttError::ConnectionRefused(_)));

    first.disconnect().await.unwrap();

    // Once the first client disconnects, a new connection must be allowed
    // again — the limit is on *concurrent* clients, not a lifetime count.
    let third = client(port, "third");
    let result = third.connect().await.unwrap();
    assert_eq!(result.reason_code, 0x00);

    third.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

// ── Broker-initiated QoS 1/2 redelivery ───────────────────────────────────
// `MqttClient` always acks a delivered PUBLISH immediately, so proving the
// broker actually *retries* an unacked one needs a client that can
// deliberately withhold its ack — hence a minimal raw-TCP MQTT client here
// instead of `mqtt_client::MqttClient`.

use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// A bare-bones MQTT client speaking raw TCP directly via the wire-protocol
/// codec, so tests can withhold acks deliberately (`mqtt_client::MqttClient`
/// always acks a delivered PUBLISH immediately, which would make it
/// impossible to observe the broker's redelivery behavior).
struct RawClient {
    stream: tokio::net::TcpStream,
    buf: bytes::BytesMut,
    version: MqttVersion,
}

impl RawClient {
    async fn connect(port: u16, client_id: &str) -> Self {
        Self::connect_version(port, client_id, MqttVersion::V5, true)
            .await
            .0
    }

    async fn connect_version(
        port: u16,
        client_id: &str,
        version: MqttVersion,
        clean_start: bool,
    ) -> (Self, bool) {
        Self::connect_version_with_receive_max(port, client_id, version, clean_start, None).await
    }

    async fn connect_version_with_receive_max(
        port: u16,
        client_id: &str,
        version: MqttVersion,
        clean_start: bool,
        receive_maximum: Option<u16>,
    ) -> (Self, bool) {
        let stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("TCP connect should succeed");
        let mut me = RawClient {
            stream,
            buf: bytes::BytesMut::with_capacity(1024),
            version,
        };
        let mut properties = Properties::new();
        if version.is_v5() && !clean_start {
            properties.push(mqtt_client::protocol::properties::Property::SessionExpiryInterval(60));
        }
        if let Some(maximum) = receive_maximum {
            properties.push(mqtt_client::protocol::properties::Property::ReceiveMaximum(
                maximum,
            ));
        }
        me.send(Packet::Connect(ConnectPacket {
            version,
            client_id: client_id.to_string(),
            clean_start,
            keep_alive: 30,
            username: None,
            password: None,
            will: None,
            properties,
        }))
        .await;
        let present = match me.read_packet().await {
            Packet::ConnAck(ack) => {
                assert!(ack.reason_code.is_success());
                ack.session_present
            }
            other => panic!("expected CONNACK, got {other:?}"),
        };
        (me, present)
    }

    async fn connect_properties(
        port: u16,
        client_id: &str,
        clean_start: bool,
        properties: Properties,
    ) -> (Self, mqtt_client::protocol::connect::ConnAckPacket) {
        let stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        let mut me = RawClient {
            stream,
            buf: bytes::BytesMut::new(),
            version: MqttVersion::V5,
        };
        me.send(Packet::Connect(ConnectPacket {
            version: MqttVersion::V5,
            client_id: client_id.to_string(),
            clean_start,
            keep_alive: 30,
            username: None,
            password: None,
            will: None,
            properties,
        }))
        .await;
        let Packet::ConnAck(ack) = me.read_packet().await else {
            panic!("expected CONNACK")
        };
        assert!(ack.reason_code.is_success());
        (me, ack)
    }

    async fn send(&mut self, packet: Packet) {
        let bytes = packet.encode(self.version).expect("packet should encode");
        self.stream
            .write_all(&bytes)
            .await
            .expect("write should succeed");
    }

    async fn read_packet(&mut self) -> Packet {
        timeout(Duration::from_secs(5), async {
            loop {
                if let Some(packet) =
                    Packet::decode(&mut self.buf, self.version).expect("packet should decode")
                {
                    return packet;
                }
                let n = self
                    .stream
                    .read_buf(&mut self.buf)
                    .await
                    .expect("read should succeed");
                assert!(n > 0, "connection closed unexpectedly");
            }
        })
        .await
        .expect("timed out waiting for a packet")
    }
}

#[tokio::test]
async fn broker_retries_unacked_qos1_publish_with_dup_flag() {
    // A short redelivery interval keeps this test fast without touching
    // the 5s production default.
    let (broker, port) = start_broker(|c| c.redelivery_interval_secs = 1).await;

    let (mut subscriber, _) =
        RawClient::connect_version(port, "withholds-ack", MqttVersion::V311, true).await;
    subscriber
        .send(Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("t/redelivery", QoS::AtLeastOnce)],
            properties: Properties::new(),
        }))
        .await;
    match subscriber.read_packet().await {
        Packet::SubAck(_) => {}
        other => panic!("expected SUBACK, got {other:?}"),
    }

    let publisher = client(port, "pub");
    publisher.connect().await.unwrap();
    publisher
        .publish(
            "t/redelivery".into(),
            b"resend me".to_vec(),
            QoS::AtLeastOnce,
            false,
        )
        .await
        .unwrap();

    // First delivery: DUP must be unset.
    let first = match subscriber.read_packet().await {
        Packet::Publish(p) => p,
        other => panic!("expected PUBLISH, got {other:?}"),
    };
    assert_eq!(first.topic, "t/redelivery");
    assert!(!first.dup, "the initial delivery must not have DUP set");

    // Deliberately never PUBACK it. Past the 1s redelivery interval, the
    // broker must resend the same PUBLISH with DUP=1.
    let second = match subscriber.read_packet().await {
        Packet::Publish(p) => p,
        other => panic!("expected a redelivered PUBLISH, got {other:?}"),
    };
    assert_eq!(second.topic, "t/redelivery");
    assert_eq!(second.packet_id, first.packet_id);
    assert_eq!(second.payload, first.payload);
    assert!(second.dup, "a redelivered PUBLISH must have DUP set");

    // Now ack it — a third resend must never arrive.
    subscriber
        .send(Packet::PubAck(
            mqtt_client::protocol::ack::SimpleAck::success(second.packet_id.unwrap()),
        ))
        .await;
    let result = timeout(Duration::from_secs(2), subscriber.read_packet()).await;
    assert!(
        result.is_err(),
        "no further redelivery should happen once PUBACK is sent"
    );

    publisher.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn broker_retries_unacked_pubrel_for_qos2() {
    let (broker, port) = start_broker(|c| c.redelivery_interval_secs = 1).await;

    let (mut subscriber, _) =
        RawClient::connect_version(port, "withholds-pubcomp", MqttVersion::V311, true).await;
    subscriber
        .send(Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("t/qos2-redelivery", QoS::ExactlyOnce)],
            properties: Properties::new(),
        }))
        .await;
    match subscriber.read_packet().await {
        Packet::SubAck(_) => {}
        other => panic!("expected SUBACK, got {other:?}"),
    }

    let publisher = client(port, "pub");
    publisher.connect().await.unwrap();
    let publish_task = tokio::spawn(async move {
        publisher
            .publish(
                "t/qos2-redelivery".into(),
                b"exactly once".to_vec(),
                QoS::ExactlyOnce,
                false,
            )
            .await
            .unwrap();
        publisher
    });

    // Receive the PUBLISH and promptly PUBREC it — this moves the broker's
    // redelivery entry from "awaiting PUBREC" to "awaiting PUBCOMP".
    let publish = match subscriber.read_packet().await {
        Packet::Publish(p) => p,
        other => panic!("expected PUBLISH, got {other:?}"),
    };
    let packet_id = publish.packet_id.unwrap();
    subscriber
        .send(Packet::PubRec(
            mqtt_client::protocol::ack::SimpleAck::success(packet_id),
        ))
        .await;

    // First PUBREL: must arrive promptly, before the redelivery interval.
    let first_pubrel = match subscriber.read_packet().await {
        Packet::PubRel(ack) => ack,
        other => panic!("expected PUBREL, got {other:?}"),
    };
    assert_eq!(first_pubrel.packet_id, packet_id);

    // Deliberately never PUBCOMP it. Past the 1s redelivery interval, the
    // broker must resend the same PUBREL (PUBREL has no DUP flag; it's
    // just the same packet again).
    let second_pubrel = match subscriber.read_packet().await {
        Packet::PubRel(ack) => ack,
        other => panic!("expected a redelivered PUBREL, got {other:?}"),
    };
    assert_eq!(second_pubrel.packet_id, packet_id);

    // Now complete the handshake — no further PUBREL should arrive, and
    // the client's `publish()` call must finally resolve.
    subscriber
        .send(Packet::PubComp(
            mqtt_client::protocol::ack::SimpleAck::success(packet_id),
        ))
        .await;
    let result = timeout(Duration::from_secs(2), subscriber.read_packet()).await;
    assert!(
        result.is_err(),
        "no further PUBREL redelivery should happen once PUBCOMP is sent"
    );

    let publisher = publish_task.await.unwrap();
    publisher.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt5_unacked_qos1_waits_until_session_resume_to_retransmit() {
    let (broker, port) = start_broker(|c| c.redelivery_interval_secs = 1).await;
    let (mut subscriber, present) =
        RawClient::connect_version(port, "mqtt5-qos1", MqttVersion::V5, false).await;
    assert!(!present);
    subscriber
        .send(Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("t/v5-qos1", QoS::AtLeastOnce)],
            properties: Properties::new(),
        }))
        .await;
    assert!(matches!(subscriber.read_packet().await, Packet::SubAck(_)));
    let publisher = client(port, "v5-pub-qos1");
    publisher.connect().await.unwrap();
    publisher
        .publish(
            "t/v5-qos1".into(),
            b"payload".to_vec(),
            QoS::AtLeastOnce,
            false,
        )
        .await
        .unwrap();
    let Packet::Publish(first) = subscriber.read_packet().await else {
        panic!("expected PUBLISH")
    };
    assert!(!first.dup);
    assert!(
        timeout(Duration::from_millis(2300), subscriber.read_packet())
            .await
            .is_err(),
        "MQTT 5 must not retransmit on the active connection"
    );
    drop(subscriber);
    let (mut resumed, present) =
        RawClient::connect_version(port, "mqtt5-qos1", MqttVersion::V5, false).await;
    assert!(present);
    let Packet::Publish(replayed) = resumed.read_packet().await else {
        panic!("expected resumed PUBLISH")
    };
    assert!(replayed.dup);
    assert_eq!(replayed.packet_id, first.packet_id);
    assert_eq!(replayed.payload, first.payload);
    resumed
        .send(Packet::PubAck(
            mqtt_client::protocol::ack::SimpleAck::success(first.packet_id.unwrap()),
        ))
        .await;
    assert!(
        timeout(Duration::from_millis(1200), resumed.read_packet())
            .await
            .is_err()
    );
    publisher.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt5_unacked_pubrel_waits_until_session_resume_to_retransmit() {
    let (broker, port) = start_broker(|c| c.redelivery_interval_secs = 1).await;
    let (mut subscriber, present) =
        RawClient::connect_version(port, "mqtt5-qos2", MqttVersion::V5, false).await;
    assert!(!present);
    subscriber
        .send(Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("t/v5-qos2", QoS::ExactlyOnce)],
            properties: Properties::new(),
        }))
        .await;
    assert!(matches!(subscriber.read_packet().await, Packet::SubAck(_)));
    let publisher = client(port, "v5-pub-qos2");
    publisher.connect().await.unwrap();
    publisher
        .publish(
            "t/v5-qos2".into(),
            b"payload".to_vec(),
            QoS::ExactlyOnce,
            false,
        )
        .await
        .unwrap();
    let Packet::Publish(first) = subscriber.read_packet().await else {
        panic!("expected PUBLISH")
    };
    let id = first.packet_id.unwrap();
    subscriber
        .send(Packet::PubRec(
            mqtt_client::protocol::ack::SimpleAck::success(id),
        ))
        .await;
    assert!(matches!(subscriber.read_packet().await, Packet::PubRel(a) if a.packet_id == id));
    assert!(
        timeout(Duration::from_millis(2300), subscriber.read_packet())
            .await
            .is_err(),
        "MQTT 5 must not retransmit PUBREL on the active connection"
    );
    drop(subscriber);
    let (mut resumed, present) =
        RawClient::connect_version(port, "mqtt5-qos2", MqttVersion::V5, false).await;
    assert!(present);
    assert!(matches!(resumed.read_packet().await, Packet::PubRel(a) if a.packet_id == id));
    resumed
        .send(Packet::PubComp(
            mqtt_client::protocol::ack::SimpleAck::success(id),
        ))
        .await;
    assert!(
        timeout(Duration::from_millis(1200), resumed.read_packet())
            .await
            .is_err()
    );
    publisher.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt5_late_puback_after_old_retry_lifetime_completes_without_replay() {
    let (broker, port) = start_broker(|c| c.redelivery_interval_secs = 1).await;
    let (mut subscriber, _) =
        RawClient::connect_version(port, "mqtt5-late-ack", MqttVersion::V5, false).await;
    subscriber
        .send(Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("t/v5-late", QoS::AtLeastOnce)],
            properties: Properties::new(),
        }))
        .await;
    assert!(matches!(subscriber.read_packet().await, Packet::SubAck(_)));
    let publisher = client(port, "v5-pub-late");
    publisher.connect().await.unwrap();
    publisher
        .publish(
            "t/v5-late".into(),
            b"payload".to_vec(),
            QoS::AtLeastOnce,
            false,
        )
        .await
        .unwrap();
    let Packet::Publish(first) = subscriber.read_packet().await else {
        panic!("expected PUBLISH")
    };
    for _ in 0..2 {
        assert!(
            timeout(Duration::from_millis(3200), subscriber.read_packet())
                .await
                .is_err(),
            "no timed retransmission or disconnect before a late ack"
        );
    }
    subscriber
        .send(Packet::PubAck(
            mqtt_client::protocol::ack::SimpleAck::success(first.packet_id.unwrap()),
        ))
        .await;
    subscriber.send(Packet::PingReq).await;
    assert!(matches!(subscriber.read_packet().await, Packet::PingResp));
    drop(subscriber);
    let (mut resumed, present) =
        RawClient::connect_version(port, "mqtt5-late-ack", MqttVersion::V5, false).await;
    assert!(present);
    assert!(
        timeout(Duration::from_millis(1300), resumed.read_packet())
            .await
            .is_err(),
        "late acknowledged entry must not reappear after reconnect"
    );
    publisher.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt5_qos2_publish_waits_for_resume_before_dup_replay() {
    let (broker, port) = start_broker(|c| c.redelivery_interval_secs = 1).await;
    let (mut subscriber, _) =
        RawClient::connect_version(port, "mqtt5-pubrec-wait", MqttVersion::V5, false).await;
    subscriber
        .send(Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("t/v5-pubrec", QoS::ExactlyOnce)],
            properties: Properties::new(),
        }))
        .await;
    assert!(matches!(subscriber.read_packet().await, Packet::SubAck(_)));
    let publisher = client(port, "v5-pub-pubrec");
    publisher.connect().await.unwrap();
    publisher
        .publish(
            "t/v5-pubrec".into(),
            b"payload".to_vec(),
            QoS::ExactlyOnce,
            false,
        )
        .await
        .unwrap();
    let Packet::Publish(first) = subscriber.read_packet().await else {
        panic!("expected PUBLISH")
    };
    assert!(!first.dup);
    assert!(
        timeout(Duration::from_millis(2300), subscriber.read_packet())
            .await
            .is_err()
    );
    drop(subscriber);
    let (mut resumed, present) =
        RawClient::connect_version(port, "mqtt5-pubrec-wait", MqttVersion::V5, false).await;
    assert!(present);
    let Packet::Publish(replayed) = resumed.read_packet().await else {
        panic!("expected resumed PUBLISH")
    };
    assert!(replayed.dup);
    assert_eq!(replayed.packet_id, first.packet_id);
    assert_eq!(replayed.payload, first.payload);
    let id = first.packet_id.unwrap();
    resumed
        .send(Packet::PubRec(
            mqtt_client::protocol::ack::SimpleAck::success(id),
        ))
        .await;
    assert!(matches!(resumed.read_packet().await, Packet::PubRel(a) if a.packet_id == id));
    resumed
        .send(Packet::PubComp(
            mqtt_client::protocol::ack::SimpleAck::success(id),
        ))
        .await;
    publisher.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

fn expiry_property(seconds: u32) -> Properties {
    let mut properties = Properties::new();
    properties.push(mqtt_client::protocol::properties::Property::SessionExpiryInterval(seconds));
    properties
}

#[tokio::test]
async fn mqtt5_absent_expiry_discards_session_even_when_clean_start_is_false() {
    let (broker, port) = start_broker(|_| {}).await;
    let (mut client, ack) =
        RawClient::connect_properties(port, "expiry-absent", false, Properties::new()).await;
    assert!(!ack.session_present);
    client
        .send(Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("expiry/absent", QoS::AtLeastOnce)],
            properties: Properties::new(),
        }))
        .await;
    assert!(matches!(client.read_packet().await, Packet::SubAck(_)));
    // Take over immediately even if old connection teardown has not yet run.
    let (_next, ack) =
        RawClient::connect_properties(port, "expiry-absent", false, expiry_property(60)).await;
    assert!(
        !ack.session_present,
        "absent expiry means zero even on takeover"
    );
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt5_clean_start_with_nonzero_expiry_creates_a_resumable_session() {
    let (broker, port) = start_broker(|_| {}).await;
    let (mut first, ack) =
        RawClient::connect_properties(port, "expiry-fresh", true, expiry_property(60)).await;
    assert!(!ack.session_present);
    first
        .send(Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("expiry/fresh", QoS::AtLeastOnce)],
            properties: Properties::new(),
        }))
        .await;
    assert!(matches!(first.read_packet().await, Packet::SubAck(_)));
    drop(first);
    let (_next, ack) =
        RawClient::connect_properties(port, "expiry-fresh", false, expiry_property(60)).await;
    assert!(
        ack.session_present,
        "clean start creates a fresh session that persists when expiry is nonzero"
    );
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt5_broker_announces_expiry_cap_and_refuses_expired_replay_before_sweep() {
    use mqtt_client::protocol::properties::Property;
    let (broker, port) = start_broker(|c| {
        c.session_expiry_secs = 1;
        c.redelivery_interval_secs = 10;
    })
    .await;
    let (mut first, ack) =
        RawClient::connect_properties(port, "expiry-capped", false, expiry_property(60)).await;
    assert!(
        ack.properties
            .0
            .iter()
            .any(|property| matches!(property, Property::SessionExpiryInterval(1)))
    );
    first
        .send(Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("expiry/capped", QoS::AtLeastOnce)],
            properties: Properties::new(),
        }))
        .await;
    assert!(matches!(first.read_packet().await, Packet::SubAck(_)));
    let publisher = client(port, "expiry-capped-pub");
    publisher.connect().await.unwrap();
    publisher
        .publish(
            "expiry/capped".into(),
            b"pending".to_vec(),
            QoS::AtLeastOnce,
            false,
        )
        .await
        .unwrap();
    assert!(matches!(first.read_packet().await, Packet::Publish(_)));
    first.send(Packet::Disconnect(Default::default())).await;
    let mut eof = [0; 1];
    assert_eq!(
        timeout(Duration::from_secs(2), first.stream.read(&mut eof))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    publisher
        .publish(
            "expiry/capped".into(),
            b"offline".to_vec(),
            QoS::AtLeastOnce,
            false,
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1300)).await;
    let (mut next, ack) =
        RawClient::connect_properties(port, "expiry-capped", false, expiry_property(60)).await;
    assert!(
        !ack.session_present,
        "expired session must not resume before the periodic sweep"
    );
    next.send(Packet::PingReq).await;
    assert!(
        matches!(next.read_packet().await, Packet::PingResp),
        "expired pending and queued PUBLISH must not replay"
    );
    publisher.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt5_explicit_expiry_retains_offline_queued_publication() {
    let (broker, port) = start_broker(|_| {}).await;
    let (mut subscriber, _) =
        RawClient::connect_properties(port, "expiry-queue", true, expiry_property(60)).await;
    subscriber
        .send(Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("expiry/queue", QoS::AtLeastOnce)],
            properties: Properties::new(),
        }))
        .await;
    assert!(matches!(subscriber.read_packet().await, Packet::SubAck(_)));
    subscriber
        .send(Packet::Disconnect(Default::default()))
        .await;
    let mut eof = [0; 1];
    assert_eq!(
        timeout(Duration::from_secs(2), subscriber.stream.read(&mut eof))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    let publisher = client(port, "expiry-queue-pub");
    publisher.connect().await.unwrap();
    publisher
        .publish(
            "expiry/queue".into(),
            b"queued".to_vec(),
            QoS::AtLeastOnce,
            false,
        )
        .await
        .unwrap();
    let (mut resumed, ack) =
        RawClient::connect_properties(port, "expiry-queue", false, expiry_property(0)).await;
    assert!(
        ack.session_present,
        "new zero expiry still resumes a previously persistent session"
    );
    assert!(
        matches!(resumed.read_packet().await, Packet::Publish(p) if p.payload.as_ref() == b"queued")
    );
    resumed.send(Packet::Disconnect(Default::default())).await;
    assert_eq!(
        timeout(Duration::from_secs(2), resumed.stream.read(&mut eof))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    let (_fresh, ack) =
        RawClient::connect_properties(port, "expiry-queue", false, expiry_property(60)).await;
    assert!(
        !ack.session_present,
        "new zero expiry applies after this connection ends"
    );
    publisher.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt5_disconnect_can_set_expiry_zero_and_discard_session() {
    let (broker, port) = start_broker(|_| {}).await;
    let (mut client, _) =
        RawClient::connect_properties(port, "expiry-disconnect-zero", false, expiry_property(60))
            .await;
    client
        .send(Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("expiry/override", QoS::AtLeastOnce)],
            properties: Properties::new(),
        }))
        .await;
    assert!(matches!(client.read_packet().await, Packet::SubAck(_)));
    client
        .send(Packet::Disconnect(
            mqtt_client::protocol::packet::DisconnectPacket {
                reason_code: 0,
                properties: expiry_property(0),
            },
        ))
        .await;
    let mut eof = [0; 1];
    assert_eq!(
        timeout(Duration::from_secs(2), client.stream.read(&mut eof))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    let (_next, ack) =
        RawClient::connect_properties(port, "expiry-disconnect-zero", false, expiry_property(60))
            .await;
    assert!(!ack.session_present);
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt5_disconnect_expiry_override_is_checked_before_resume() {
    let (broker, port) = start_broker(|c| c.redelivery_interval_secs = 10).await;
    let (mut client, _) =
        RawClient::connect_properties(port, "expiry-disconnect-short", false, expiry_property(60))
            .await;
    client
        .send(Packet::Disconnect(
            mqtt_client::protocol::packet::DisconnectPacket {
                reason_code: 0,
                properties: expiry_property(1),
            },
        ))
        .await;
    let mut eof = [0; 1];
    assert_eq!(
        timeout(Duration::from_secs(2), client.stream.read(&mut eof))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    tokio::time::sleep(Duration::from_millis(1300)).await;
    let (_next, ack) =
        RawClient::connect_properties(port, "expiry-disconnect-short", false, expiry_property(60))
            .await;
    assert!(!ack.session_present);
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt5_disconnect_expiry_increase_within_broker_cap_is_honored() {
    let (broker, port) = start_broker(|c| {
        c.session_expiry_secs = 4;
        c.redelivery_interval_secs = 10;
    })
    .await;
    let (mut client, _) =
        RawClient::connect_properties(port, "expiry-increase", false, expiry_property(1)).await;
    client
        .send(Packet::Disconnect(
            mqtt_client::protocol::packet::DisconnectPacket {
                reason_code: 0,
                properties: expiry_property(4),
            },
        ))
        .await;
    let mut eof = [0; 1];
    assert_eq!(
        timeout(Duration::from_secs(2), client.stream.read(&mut eof))
            .await
            .unwrap()
            .unwrap(),
        0,
        "valid DISCONNECT gets no server DISCONNECT"
    );
    tokio::time::sleep(Duration::from_millis(1300)).await;
    let (_resumed, ack) =
        RawClient::connect_properties(port, "expiry-increase", false, expiry_property(4)).await;
    assert!(
        ack.session_present,
        "a valid increase below the cap extends retention"
    );
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt5_disconnect_expiry_above_cap_is_valid_but_expires_at_cap() {
    let (broker, port) = start_broker(|c| {
        c.session_expiry_secs = 1;
        c.redelivery_interval_secs = 10;
    })
    .await;
    let (mut client, _) =
        RawClient::connect_properties(port, "expiry-override-capped", false, expiry_property(1))
            .await;
    client
        .send(Packet::Disconnect(
            mqtt_client::protocol::packet::DisconnectPacket {
                reason_code: 0,
                properties: expiry_property(60),
            },
        ))
        .await;
    let mut eof = [0; 1];
    assert_eq!(
        timeout(Duration::from_secs(2), client.stream.read(&mut eof))
            .await
            .unwrap()
            .unwrap(),
        0,
        "larger override is valid and must not trigger a server DISCONNECT"
    );
    tokio::time::sleep(Duration::from_millis(1300)).await;
    let (_resumed, ack) =
        RawClient::connect_properties(port, "expiry-override-capped", false, expiry_property(60))
            .await;
    assert!(
        !ack.session_present,
        "broker resource cap applies to DISCONNECT override"
    );
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt5_rejects_duplicate_or_invalid_disconnect_expiry() {
    use mqtt_client::protocol::properties::Property;
    let (broker, port) = start_broker(|_| {}).await;
    for (name, connect_expiry, values) in [
        ("expiry-invalid-zero", 0, vec![1]),
        ("expiry-invalid-duplicate", 60, vec![1, 2]),
    ] {
        let (mut client, _) =
            RawClient::connect_properties(port, name, false, expiry_property(connect_expiry)).await;
        let mut properties = Properties::new();
        for value in values {
            properties.push(Property::SessionExpiryInterval(value));
        }
        client
            .send(Packet::Disconnect(
                mqtt_client::protocol::packet::DisconnectPacket {
                    reason_code: 0,
                    properties,
                },
            ))
            .await;
        assert!(
            matches!(client.read_packet().await, Packet::Disconnect(d) if d.reason_code == 0x82),
            "invalid DISCONNECT should report Protocol Error"
        );
    }
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt5_rejects_duplicate_connect_expiry() {
    use mqtt_client::protocol::properties::Property;
    let (broker, port) = start_broker(|_| {}).await;
    let stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let mut client = RawClient {
        stream,
        buf: bytes::BytesMut::new(),
        version: MqttVersion::V5,
    };
    let mut properties = expiry_property(60);
    properties.push(Property::SessionExpiryInterval(10));
    client
        .send(Packet::Connect(ConnectPacket {
            version: MqttVersion::V5,
            client_id: "expiry-duplicate".into(),
            clean_start: false,
            keep_alive: 30,
            username: None,
            password: None,
            will: None,
            properties,
        }))
        .await;
    assert!(
        matches!(client.read_packet().await, Packet::ConnAck(ack) if ack.reason_code.0 == 0x82)
    );
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt5_resume_obeys_receive_maximum_one_for_qos1() {
    let (broker, port) = start_broker(|c| c.redelivery_interval_secs = 1).await;
    let (mut subscriber, _) =
        RawClient::connect_version(port, "quota-one", MqttVersion::V5, false).await;
    subscriber
        .send(Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("t/quota-one", QoS::AtLeastOnce)],
            properties: Properties::new(),
        }))
        .await;
    assert!(matches!(subscriber.read_packet().await, Packet::SubAck(_)));
    let publisher = client(port, "quota-pub");
    publisher.connect().await.unwrap();
    for payload in [b"first".as_slice(), b"second".as_slice()] {
        publisher
            .publish(
                "t/quota-one".into(),
                payload.to_vec(),
                QoS::AtLeastOnce,
                false,
            )
            .await
            .unwrap();
    }
    let Packet::Publish(first) = subscriber.read_packet().await else {
        panic!("expected PUBLISH")
    };
    let Packet::Publish(second) = subscriber.read_packet().await else {
        panic!("expected PUBLISH")
    };
    drop(subscriber);
    let (mut resumed, present) = RawClient::connect_version_with_receive_max(
        port,
        "quota-one",
        MqttVersion::V5,
        false,
        Some(1),
    )
    .await;
    assert!(present);
    assert!(
        matches!(resumed.read_packet().await, Packet::Publish(p) if p.packet_id == first.packet_id && p.dup)
    );
    assert!(
        timeout(Duration::from_millis(1200), resumed.read_packet())
            .await
            .is_err(),
        "receive maximum prohibits a second unacknowledged PUBLISH"
    );
    resumed
        .send(Packet::PubAck(
            mqtt_client::protocol::ack::SimpleAck::success(first.packet_id.unwrap()),
        ))
        .await;
    assert!(
        matches!(resumed.read_packet().await, Packet::Publish(p) if p.packet_id == second.packet_id && p.dup)
    );
    resumed
        .send(Packet::PubAck(
            mqtt_client::protocol::ack::SimpleAck::success(second.packet_id.unwrap()),
        ))
        .await;
    publisher.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt5_rejects_zero_or_duplicate_receive_maximum() {
    use mqtt_client::protocol::properties::Property;
    let (broker, port) = start_broker(|_| {}).await;
    for maxima in [vec![0], vec![1, 2]] {
        let stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        let mut raw = RawClient {
            stream,
            buf: bytes::BytesMut::new(),
            version: MqttVersion::V5,
        };
        let mut properties = Properties::new();
        for maximum in maxima {
            properties.push(Property::ReceiveMaximum(maximum));
        }
        raw.send(Packet::Connect(ConnectPacket {
            version: MqttVersion::V5,
            client_id: "invalid-receive-max".into(),
            clean_start: true,
            keep_alive: 30,
            username: None,
            password: None,
            will: None,
            properties,
        }))
        .await;
        assert!(
            matches!(raw.read_packet().await, Packet::ConnAck(ack) if ack.reason_code.0 == 0x82)
        );
    }
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt5_old_pubcomp_and_unmatched_negative_pubrec_do_not_free_new_quota() {
    use mqtt_client::protocol::ack::SimpleAck;
    let (broker, port) = start_broker(|_| {}).await;
    let (mut sub, _) =
        RawClient::connect_version(port, "quota-old-pubrel", MqttVersion::V5, false).await;
    sub.send(Packet::Subscribe(SubscribePacket {
        packet_id: 1,
        filters: vec![SubscribeFilter::new("quota/old-pubrel", QoS::ExactlyOnce)],
        properties: Properties::new(),
    }))
    .await;
    assert!(matches!(sub.read_packet().await, Packet::SubAck(_)));
    let publisher = client(port, "quota-old-pubrel-publisher");
    publisher.connect().await.unwrap();
    for payload in [b"a".as_slice(), b"b".as_slice()] {
        publisher
            .publish(
                "quota/old-pubrel".into(),
                payload.to_vec(),
                QoS::ExactlyOnce,
                false,
            )
            .await
            .unwrap();
    }
    let Packet::Publish(a) = sub.read_packet().await else {
        panic!("expected A")
    };
    let Packet::Publish(b) = sub.read_packet().await else {
        panic!("expected B")
    };
    let a_id = a.packet_id.unwrap();
    let b_id = b.packet_id.unwrap();
    sub.send(Packet::PubRec(SimpleAck::success(a_id))).await;
    assert!(matches!(sub.read_packet().await, Packet::PubRel(a) if a.packet_id == a_id));
    sub.send(Packet::Disconnect(Default::default())).await;
    let mut eof = [0; 1];
    assert_eq!(
        timeout(Duration::from_secs(2), sub.stream.read(&mut eof))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    publisher
        .publish(
            "quota/old-pubrel".into(),
            b"c".to_vec(),
            QoS::ExactlyOnce,
            false,
        )
        .await
        .unwrap();
    let (mut resumed, present) = RawClient::connect_version_with_receive_max(
        port,
        "quota-old-pubrel",
        MqttVersion::V5,
        false,
        Some(1),
    )
    .await;
    assert!(present);
    let mut saw_b = false;
    let mut saw_rel_a = false;
    for _ in 0..2 {
        match resumed.read_packet().await {
            Packet::Publish(p) if p.packet_id == Some(b_id) && p.dup => saw_b = true,
            Packet::PubRel(a) if a.packet_id == a_id => saw_rel_a = true,
            other => panic!("unexpected replay: {other:?}"),
        }
    }
    assert!(saw_b && saw_rel_a);
    resumed
        .send(Packet::PubComp(SimpleAck::success(a_id)))
        .await;
    assert!(
        timeout(Duration::from_millis(300), resumed.read_packet())
            .await
            .is_err(),
        "old PUBCOMP must not replenish the current connection's quota"
    );
    resumed
        .send(Packet::PubRec(SimpleAck {
            packet_id: 60000,
            reason_code: 0x80,
            properties: Properties::new(),
        }))
        .await;
    assert!(
        timeout(Duration::from_millis(300), resumed.read_packet())
            .await
            .is_err(),
        "unmatched negative PUBREC must not replenish quota"
    );
    resumed.send(Packet::PubRec(SimpleAck::success(b_id))).await;
    assert!(matches!(resumed.read_packet().await, Packet::PubRel(a) if a.packet_id == b_id));
    resumed
        .send(Packet::PubComp(SimpleAck::success(b_id)))
        .await;
    assert!(
        matches!(resumed.read_packet().await, Packet::Publish(p) if p.payload.as_ref() == b"c")
    );
    publisher.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt5_invalid_disconnect_property_preserves_expiry_and_publishes_will() {
    use mqtt_client::protocol::connect::Will;
    use mqtt_client::protocol::properties::Property;
    let (broker, port) = start_broker(|_| {}).await;
    let mut observer = RawClient::connect(port, "invalid-disc-observer").await;
    observer
        .send(Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("will/invalid-disc", QoS::AtLeastOnce)],
            properties: Properties::new(),
        }))
        .await;
    assert!(matches!(observer.read_packet().await, Packet::SubAck(_)));
    let stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let mut client = RawClient {
        stream,
        buf: bytes::BytesMut::new(),
        version: MqttVersion::V5,
    };
    client
        .send(Packet::Connect(ConnectPacket {
            version: MqttVersion::V5,
            client_id: "invalid-disc-will".into(),
            clean_start: false,
            keep_alive: 30,
            username: None,
            password: None,
            will: Some(Will {
                topic: "will/invalid-disc".into(),
                payload: bytes::Bytes::from_static(b"will"),
                qos: QoS::AtLeastOnce,
                retain: false,
                properties: Properties::new(),
                delay_interval: 0,
            }),
            properties: expiry_property(60),
        }))
        .await;
    assert!(matches!(client.read_packet().await, Packet::ConnAck(a) if a.reason_code.is_success()));
    client
        .send(Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("invalid/disc", QoS::AtLeastOnce)],
            properties: Properties::new(),
        }))
        .await;
    assert!(matches!(client.read_packet().await, Packet::SubAck(_)));
    let mut properties = expiry_property(0);
    properties.push(Property::ReceiveMaximum(1));
    client
        .send(Packet::Disconnect(
            mqtt_client::protocol::packet::DisconnectPacket {
                reason_code: 0,
                properties,
            },
        ))
        .await;
    assert!(matches!(client.read_packet().await, Packet::Disconnect(d) if d.reason_code == 0x82));
    assert!(
        matches!(observer.read_packet().await, Packet::Publish(p) if p.payload.as_ref() == b"will")
    );
    let (_resumed, ack) =
        RawClient::connect_properties(port, "invalid-disc-will", false, expiry_property(60)).await;
    assert!(
        ack.session_present,
        "invalid DISCONNECT must not apply expiry zero"
    );
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt5_live_receive_maximum_one_defers_second_publish_until_puback() {
    let (broker, port) = start_broker(|_| {}).await;
    let (mut subscriber, _) = RawClient::connect_version_with_receive_max(
        port,
        "quota-live",
        MqttVersion::V5,
        true,
        Some(1),
    )
    .await;
    subscriber
        .send(Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("t/quota-live", QoS::AtLeastOnce)],
            properties: Properties::new(),
        }))
        .await;
    assert!(matches!(subscriber.read_packet().await, Packet::SubAck(_)));
    let publisher = client(port, "quota-live-pub");
    publisher.connect().await.unwrap();
    publisher
        .publish(
            "t/quota-live".into(),
            b"first".to_vec(),
            QoS::AtLeastOnce,
            false,
        )
        .await
        .unwrap();
    let Packet::Publish(first) = subscriber.read_packet().await else {
        panic!("expected PUBLISH")
    };
    publisher
        .publish(
            "t/quota-live".into(),
            b"second".to_vec(),
            QoS::AtLeastOnce,
            false,
        )
        .await
        .unwrap();
    assert!(
        timeout(Duration::from_millis(1200), subscriber.read_packet())
            .await
            .is_err()
    );
    subscriber.send(Packet::PingReq).await;
    assert!(matches!(subscriber.read_packet().await, Packet::PingResp));
    subscriber
        .send(Packet::PubAck(
            mqtt_client::protocol::ack::SimpleAck::success(first.packet_id.unwrap()),
        ))
        .await;
    assert!(
        matches!(subscriber.read_packet().await, Packet::Publish(p) if p.payload.as_ref() == b"second" && !p.dup)
    );
    publisher.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt5_qos2_receive_quota_is_held_until_pubcomp() {
    let (broker, port) = start_broker(|_| {}).await;
    let (mut subscriber, _) =
        RawClient::connect_version(port, "quota-qos2", MqttVersion::V5, false).await;
    subscriber
        .send(Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("t/quota-qos2", QoS::ExactlyOnce)],
            properties: Properties::new(),
        }))
        .await;
    assert!(matches!(subscriber.read_packet().await, Packet::SubAck(_)));
    let publisher = client(port, "quota-qos2-pub");
    publisher.connect().await.unwrap();
    for payload in [b"first".as_slice(), b"second".as_slice()] {
        publisher
            .publish(
                "t/quota-qos2".into(),
                payload.to_vec(),
                QoS::ExactlyOnce,
                false,
            )
            .await
            .unwrap();
    }
    let Packet::Publish(first) = subscriber.read_packet().await else {
        panic!("expected PUBLISH")
    };
    let Packet::Publish(second) = subscriber.read_packet().await else {
        panic!("expected PUBLISH")
    };
    drop(subscriber);
    let (mut resumed, present) = RawClient::connect_version_with_receive_max(
        port,
        "quota-qos2",
        MqttVersion::V5,
        false,
        Some(1),
    )
    .await;
    assert!(present);
    assert!(
        matches!(resumed.read_packet().await, Packet::Publish(p) if p.packet_id == first.packet_id && p.dup)
    );
    let first_id = first.packet_id.unwrap();
    resumed
        .send(Packet::PubRec(
            mqtt_client::protocol::ack::SimpleAck::success(first_id),
        ))
        .await;
    assert!(matches!(resumed.read_packet().await, Packet::PubRel(a) if a.packet_id == first_id));
    assert!(
        timeout(Duration::from_millis(1200), resumed.read_packet())
            .await
            .is_err(),
        "successful PUBREC does not replenish quota"
    );
    resumed
        .send(Packet::PubComp(
            mqtt_client::protocol::ack::SimpleAck::success(first_id),
        ))
        .await;
    assert!(
        matches!(resumed.read_packet().await, Packet::Publish(p) if p.packet_id == second.packet_id && p.dup)
    );
    publisher.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt5_failed_pubrec_frees_quota_without_pubrel() {
    let (broker, port) = start_broker(|_| {}).await;
    let (mut subscriber, _) = RawClient::connect_version_with_receive_max(
        port,
        "quota-failed-pubrec",
        MqttVersion::V5,
        true,
        Some(1),
    )
    .await;
    subscriber
        .send(Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("t/quota-failed", QoS::ExactlyOnce)],
            properties: Properties::new(),
        }))
        .await;
    assert!(matches!(subscriber.read_packet().await, Packet::SubAck(_)));
    let publisher = client(port, "quota-failed-pub");
    publisher.connect().await.unwrap();
    publisher
        .publish(
            "t/quota-failed".into(),
            b"first".to_vec(),
            QoS::ExactlyOnce,
            false,
        )
        .await
        .unwrap();
    let Packet::Publish(first) = subscriber.read_packet().await else {
        panic!("expected PUBLISH")
    };
    publisher
        .publish(
            "t/quota-failed".into(),
            b"second".to_vec(),
            QoS::ExactlyOnce,
            false,
        )
        .await
        .unwrap();
    let ack = mqtt_client::protocol::ack::SimpleAck {
        packet_id: first.packet_id.unwrap(),
        reason_code: 0x80,
        properties: Properties::new(),
    };
    subscriber.send(Packet::PubRec(ack)).await;
    assert!(
        matches!(subscriber.read_packet().await, Packet::Publish(p) if p.payload.as_ref() == b"second" && !p.dup),
        "failed PUBREC must end the first exchange without PUBREL and release quota"
    );
    publisher.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn mqtt5_resume_drains_backlog_with_single_writer_slot() {
    let (broker, port) = start_broker(|c| {
        c.redelivery_interval_secs = 1;
        c.max_outbound_queue = 1;
    })
    .await;
    let (mut subscriber, _) =
        RawClient::connect_version(port, "mqtt5-one-slot", MqttVersion::V5, false).await;
    subscriber
        .send(Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("t/v5-one-slot", QoS::AtLeastOnce)],
            properties: Properties::new(),
        }))
        .await;
    assert!(matches!(subscriber.read_packet().await, Packet::SubAck(_)));
    let publisher = client(port, "v5-pub-one-slot");
    publisher.connect().await.unwrap();
    let mut ids = Vec::new();
    for payload in [
        b"first".as_slice(),
        b"second".as_slice(),
        b"third".as_slice(),
    ] {
        publisher
            .publish(
                "t/v5-one-slot".into(),
                payload.to_vec(),
                QoS::AtLeastOnce,
                false,
            )
            .await
            .unwrap();
        let Packet::Publish(first) = subscriber.read_packet().await else {
            panic!("expected PUBLISH")
        };
        ids.push(first.packet_id.unwrap());
    }
    drop(subscriber);
    let (mut resumed, present) =
        RawClient::connect_version(port, "mqtt5-one-slot", MqttVersion::V5, false).await;
    assert!(present);
    for id in ids {
        let Packet::Publish(replayed) = resumed.read_packet().await else {
            panic!("expected PUBLISH")
        };
        assert_eq!(replayed.packet_id, Some(id));
        assert!(replayed.dup);
        resumed
            .send(Packet::PubAck(
                mqtt_client::protocol::ack::SimpleAck::success(id),
            ))
            .await;
    }
    publisher.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt5_resume_preserves_publish_order_and_clean_start_discards_pending() {
    let (broker, port) = start_broker(|c| c.redelivery_interval_secs = 1).await;
    let (mut subscriber, _) =
        RawClient::connect_version(port, "mqtt5-publish-order", MqttVersion::V5, false).await;
    subscriber
        .send(Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("t/v5-publish-order", QoS::AtLeastOnce)],
            properties: Properties::new(),
        }))
        .await;
    assert!(matches!(subscriber.read_packet().await, Packet::SubAck(_)));
    let publisher = client(port, "v5-pub-publish-order");
    publisher.connect().await.unwrap();
    for payload in [b"first".as_slice(), b"second".as_slice()] {
        publisher
            .publish(
                "t/v5-publish-order".into(),
                payload.to_vec(),
                QoS::AtLeastOnce,
                false,
            )
            .await
            .unwrap();
    }
    let Packet::Publish(first) = subscriber.read_packet().await else {
        panic!("expected PUBLISH")
    };
    let Packet::Publish(second) = subscriber.read_packet().await else {
        panic!("expected PUBLISH")
    };
    drop(subscriber);
    let (mut resumed, present) =
        RawClient::connect_version(port, "mqtt5-publish-order", MqttVersion::V5, false).await;
    assert!(present);
    for original in [&first, &second] {
        let Packet::Publish(replay) = resumed.read_packet().await else {
            panic!("expected replay")
        };
        assert!(replay.dup);
        assert_eq!(replay.packet_id, original.packet_id);
        assert_eq!(replay.payload, original.payload);
    }
    drop(resumed);
    let (mut clean, present) =
        RawClient::connect_version(port, "mqtt5-publish-order", MqttVersion::V5, true).await;
    assert!(!present);
    clean.send(Packet::PingReq).await;
    assert!(
        matches!(clean.read_packet().await, Packet::PingResp),
        "clean start must not replay old exchanges"
    );
    publisher.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt5_resume_replays_pubrel_in_pubrec_order_over_tcp() {
    let (broker, port) = start_broker(|c| c.redelivery_interval_secs = 1).await;
    let (mut subscriber, _) =
        RawClient::connect_version(port, "mqtt5-pubrel-order", MqttVersion::V5, false).await;
    subscriber
        .send(Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("t/v5-pubrel-order", QoS::ExactlyOnce)],
            properties: Properties::new(),
        }))
        .await;
    assert!(matches!(subscriber.read_packet().await, Packet::SubAck(_)));
    let publisher = client(port, "v5-pub-order");
    publisher.connect().await.unwrap();
    for payload in [b"first".as_slice(), b"second".as_slice()] {
        publisher
            .publish(
                "t/v5-pubrel-order".into(),
                payload.to_vec(),
                QoS::ExactlyOnce,
                false,
            )
            .await
            .unwrap();
    }
    let Packet::Publish(first) = subscriber.read_packet().await else {
        panic!("expected PUBLISH")
    };
    let Packet::Publish(second) = subscriber.read_packet().await else {
        panic!("expected PUBLISH")
    };
    let ids = [second.packet_id.unwrap(), first.packet_id.unwrap()];
    for id in ids {
        subscriber
            .send(Packet::PubRec(
                mqtt_client::protocol::ack::SimpleAck::success(id),
            ))
            .await;
        assert!(matches!(subscriber.read_packet().await, Packet::PubRel(a) if a.packet_id == id));
    }
    drop(subscriber);
    let (mut resumed, present) =
        RawClient::connect_version(port, "mqtt5-pubrel-order", MqttVersion::V5, false).await;
    assert!(present);
    for id in ids {
        assert!(matches!(resumed.read_packet().await, Packet::PubRel(a) if a.packet_id == id));
        resumed
            .send(Packet::PubComp(
                mqtt_client::protocol::ack::SimpleAck::success(id),
            ))
            .await;
    }
    publisher.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn mqtt311_persistent_session_replays_unacked_publish_on_resume() {
    let (broker, port) = start_broker(|c| c.redelivery_interval_secs = 10).await;
    let (mut subscriber, present) =
        RawClient::connect_version(port, "v311-resume", MqttVersion::V311, false).await;
    assert!(!present);
    subscriber
        .send(Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            filters: vec![SubscribeFilter::new("t/v311-resume", QoS::AtLeastOnce)],
            properties: Properties::new(),
        }))
        .await;
    assert!(matches!(subscriber.read_packet().await, Packet::SubAck(_)));
    let publisher = client(port, "v311-resume-pub");
    publisher.connect().await.unwrap();
    publisher
        .publish(
            "t/v311-resume".into(),
            b"payload".to_vec(),
            QoS::AtLeastOnce,
            false,
        )
        .await
        .unwrap();
    let Packet::Publish(first) = subscriber.read_packet().await else {
        panic!("expected PUBLISH")
    };
    drop(subscriber);
    let (mut resumed, present) =
        RawClient::connect_version(port, "v311-resume", MqttVersion::V311, false).await;
    assert!(present);
    let Packet::Publish(replayed) = resumed.read_packet().await else {
        panic!("expected resumed PUBLISH")
    };
    assert!(replayed.dup);
    assert_eq!(replayed.packet_id, first.packet_id);
    assert_eq!(replayed.payload, first.payload);
    resumed
        .send(Packet::PubAck(
            mqtt_client::protocol::ack::SimpleAck::success(first.packet_id.unwrap()),
        ))
        .await;
    publisher.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

// ── Robustness regressions ─────────────────────────────────────────────

/// A second CONNECT with the same client id evicts the first connection.
/// The evicted connection's teardown must neither disturb its replacement
/// nor publish the evicted connection's Last Will.
#[tokio::test]
async fn session_takeover_leaves_replacement_connected_and_publishes_no_will() {
    let (broker, port) = start_broker(|_| {}).await;

    let (tx, mut rx) = mpsc::unbounded_channel();
    let observer = client(port, "observer");
    observer.set_message_listener(Arc::new(ChannelListener { tx }));
    observer.connect().await.unwrap();
    observer
        .subscribe("t/#".into(), QoS::AtLeastOnce)
        .await
        .unwrap();

    let mut opts = ConnectOptions::new("127.0.0.1", port, "same-id", MqttVersion::V5);
    opts.will = Some(mqtt_client::WillOptions {
        topic: "t/will".into(),
        payload: b"should-not-fire".to_vec(),
        qos: QoS::AtLeastOnce,
        retain: false,
    });
    let first = MqttClient::new(opts.clone());
    first.connect().await.unwrap();

    let second = MqttClient::new(opts);
    second.connect().await.unwrap();

    // Give the evicted connection time to tear itself down.
    tokio::time::sleep(Duration::from_millis(300)).await;

    assert_eq!(
        broker.client_count(),
        2,
        "observer + replacement must both still be counted"
    );
    second
        .publish(
            "t/alive".into(),
            b"still here".to_vec(),
            QoS::AtLeastOnce,
            false,
        )
        .await
        .expect("replacement connection must remain fully usable");
    let msg = recv_message(&mut rx).await;
    assert_eq!(msg.topic, "t/alive", "only the live publish, never a will");
    assert_no_message(&mut rx).await;

    second.disconnect().await.unwrap();
    observer.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn oversized_packet_disconnects_only_the_offender() {
    let (broker, port) = start_broker(|c| c.max_packet_size = 1024).await;

    let (tx, mut rx) = mpsc::unbounded_channel();
    let bystander = client(port, "bystander");
    bystander.set_message_listener(Arc::new(ChannelListener { tx }));
    bystander.connect().await.unwrap();
    bystander
        .subscribe("t/ok".into(), QoS::AtMostOnce)
        .await
        .unwrap();

    let offender = client(port, "offender");
    offender.connect().await.unwrap();
    // QoS 0 so there's no ack to wait on: the broker just drops us.
    let _ = offender
        .publish("t/big".into(), vec![0u8; 8 * 1024], QoS::AtMostOnce, false)
        .await;
    timeout(Duration::from_secs(5), async {
        while offender.is_connected() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("broker must drop a client that exceeds max_packet_size");

    // Small messages from others still flow.
    let ok = client(port, "ok");
    ok.connect().await.unwrap();
    ok.publish("t/ok".into(), b"small".to_vec(), QoS::AtMostOnce, false)
        .await
        .unwrap();
    assert_eq!(recv_message(&mut rx).await.payload, b"small");

    broker.stop().await.unwrap();
}

#[tokio::test]
async fn stopping_the_broker_disconnects_clients() {
    let (broker, port) = start_broker(|_| {}).await;
    let c = client(port, "will-be-kicked");
    c.connect().await.unwrap();
    assert!(c.is_connected());

    broker.stop().await.unwrap();
    assert!(!broker.is_running());

    timeout(Duration::from_secs(5), async {
        while c.is_connected() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("stop() must close live client connections");
}

#[tokio::test]
async fn start_is_all_or_nothing_when_a_listener_cannot_bind() {
    let blocker = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let taken = blocker.local_addr().unwrap().port();

    let mut config = MqttBrokerConfig::new("127.0.0.1", 0);
    config.ws_port = Some(taken);
    let broker = MqttBroker::new(config);
    assert!(broker.start().await.is_err(), "ws port is already in use");
    assert!(
        !broker.is_running(),
        "a failed start must not leave a half-running broker"
    );
    assert_eq!(broker.bound_port(), None);

    // Once the port is free, the very same broker starts fine.
    drop(blocker);
    broker
        .start()
        .await
        .expect("restart after fixing the conflict");
    assert!(broker.is_running());
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn concurrent_start_calls_do_not_double_start() {
    let broker = Arc::new(MqttBroker::new(MqttBrokerConfig::new("127.0.0.1", 0)));
    let results = futures_util::future::join_all((0..4).map(|_| {
        let broker = broker.clone();
        async move { broker.start().await }
    }))
    .await;
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn empty_client_id_with_persistent_session_is_refused() {
    let (broker, port) = start_broker(|_| {}).await;
    let mut opts = ConnectOptions::new("127.0.0.1", port, "", MqttVersion::V311);
    opts.clean_start = false;
    let err = MqttClient::new(opts).connect().await.unwrap_err();
    assert!(
        matches!(err, mqtt_client::MqttError::ConnectionRefused(_)),
        "{err:?}"
    );

    // ...while an empty id with a clean session gets one assigned.
    let mut opts = ConnectOptions::new("127.0.0.1", port, "", MqttVersion::V311);
    opts.clean_start = true;
    let ok = MqttClient::new(opts);
    ok.connect().await.expect("clean + empty id is allowed");
    ok.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn client_rejects_invalid_topics_locally() {
    let (broker, port) = start_broker(|_| {}).await;
    let c = client(port, "validator");
    c.connect().await.unwrap();

    for bad in ["", "a/+/b", "a/#"] {
        let err = c
            .publish(bad.into(), vec![], QoS::AtMostOnce, false)
            .await
            .unwrap_err();
        assert!(
            matches!(err, mqtt_client::MqttError::Protocol(_)),
            "{bad:?}: {err:?}"
        );
    }
    assert!(c.subscribe("a/#/b".into(), QoS::AtMostOnce).await.is_err());
    assert!(
        c.is_connected(),
        "local validation must not cost us the connection"
    );

    c.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn unsubscribe_reports_unknown_filter_on_v5() {
    let (broker, port) = start_broker(|_| {}).await;
    let c = client(port, "unsub");
    c.connect().await.unwrap();
    // Not an error: UNSUBACK (reason 0x11) still completes the exchange.
    c.unsubscribe("never/subscribed".into()).await.unwrap();
    c.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

/// `$share/<group>/<filter>`: each message goes to exactly ONE member of the
/// group (round-robin), while ordinary subscribers still get every message.
#[tokio::test]
async fn shared_subscription_delivers_each_message_to_one_group_member() {
    let (broker, port) = start_broker(|_| {}).await;

    let mut inboxes = Vec::new();
    let mut members = Vec::new();
    for name in ["worker-a", "worker-b"] {
        let (tx, rx) = mpsc::unbounded_channel();
        let c = client(port, name);
        c.set_message_listener(Arc::new(ChannelListener { tx }));
        c.connect().await.unwrap();
        let granted = c
            .subscribe("$share/workers/jobs/#".into(), QoS::AtLeastOnce)
            .await
            .unwrap();
        assert!(
            granted.reason_code < 0x80,
            "shared subscribe must be granted"
        );
        inboxes.push(rx);
        members.push(c);
    }
    let (tx, mut observer_rx) = mpsc::unbounded_channel();
    let observer = client(port, "observer");
    observer.set_message_listener(Arc::new(ChannelListener { tx }));
    observer.connect().await.unwrap();
    observer
        .subscribe("jobs/#".into(), QoS::AtLeastOnce)
        .await
        .unwrap();

    let publisher = client(port, "dispatcher");
    publisher.connect().await.unwrap();
    for i in 0..6 {
        publisher
            .publish(format!("jobs/{i}"), vec![i as u8], QoS::AtLeastOnce, false)
            .await
            .unwrap();
    }

    for _ in 0..6 {
        recv_message(&mut observer_rx).await; // the plain subscriber sees all 6
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let counts: Vec<usize> = inboxes
        .iter_mut()
        .map(|rx| std::iter::from_fn(|| rx.try_recv().ok()).count())
        .collect();
    assert_eq!(
        counts.iter().sum::<usize>(),
        6,
        "no duplicates, no losses: {counts:?}"
    );
    assert!(
        counts.iter().all(|&c| c > 0),
        "load is spread across members: {counts:?}"
    );

    broker.stop().await.unwrap();
}

#[tokio::test]
async fn malformed_shared_subscription_is_rejected() {
    let (broker, port) = start_broker(|_| {}).await;
    let c = client(port, "shared-bad");
    c.connect().await.unwrap();
    for bad in ["$share/onlygroup", "$share//a", "$share/g/"] {
        let result = c.subscribe(bad.into(), QoS::AtMostOnce).await.unwrap();
        assert!(result.reason_code >= 0x80, "{bad:?} must be refused");
    }
    c.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

/// Persistent sessions that stay offline past `session_expiry_secs` are
/// discarded, so clients that never return can't leak memory forever.
#[tokio::test]
async fn offline_sessions_expire() {
    let (broker, port) = start_broker(|c| {
        c.session_expiry_secs = 1;
        c.redelivery_interval_secs = 1; // the sweep runs on this tick
    })
    .await;

    let mut opts = ConnectOptions::new("127.0.0.1", port, "forgetful", MqttVersion::V311);
    opts.clean_start = false;
    let first = MqttClient::new(opts.clone());
    first.connect().await.unwrap();
    first
        .subscribe("t/expire".into(), QoS::AtLeastOnce)
        .await
        .unwrap();
    first.disconnect().await.unwrap();

    // Still resumable right after disconnecting...
    let again = MqttClient::new(opts.clone());
    assert!(again.connect().await.unwrap().session_present);
    again.disconnect().await.unwrap();

    // ...but gone once the expiry has passed.
    tokio::time::sleep(Duration::from_millis(3500)).await;
    let later = MqttClient::new(opts);
    assert!(
        !later.connect().await.unwrap().session_present,
        "the expired session must not be resumed"
    );
    later.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}

/// A panicking listener (an exception thrown by Kotlin/Swift/Python code
/// surfaces as a Rust panic) must not kill the connection's read loop.
#[tokio::test]
async fn panicking_listener_does_not_kill_the_connection() {
    struct PanicOnce(
        std::sync::atomic::AtomicBool,
        mpsc::UnboundedSender<MqttMessage>,
    );
    impl MqttMessageListener for PanicOnce {
        fn on_message(&self, message: MqttMessage) {
            if !self.0.swap(true, std::sync::atomic::Ordering::SeqCst) {
                panic!("foreign listener blew up");
            }
            let _ = self.1.send(message);
        }
        fn on_disconnected(&self, _reason: String) {}
    }

    let (broker, port) = start_broker(|_| {}).await;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let sub = client(port, "fragile");
    sub.set_message_listener(Arc::new(PanicOnce(false.into(), tx)));
    sub.connect().await.unwrap();
    sub.subscribe("t/p".into(), QoS::AtMostOnce).await.unwrap();

    let publisher = client(port, "pub");
    publisher.connect().await.unwrap();
    for payload in [b"first".as_slice(), b"second".as_slice()] {
        publisher
            .publish("t/p".into(), payload.to_vec(), QoS::AtMostOnce, false)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(recv_message(&mut rx).await.payload, b"second");
    assert!(sub.is_connected());
    broker.stop().await.unwrap();
}

// ── Pull-style delivery (for runtimes without callbacks: Dart, Haskell) ──

#[tokio::test]
async fn polled_messages_and_events_work_without_any_callback() {
    use mqtt_broker::BrokerEvent;

    let (broker, port) = start_broker(|_| {}).await;
    broker.enable_event_queue(16);

    let sub = client(port, "poll-sub");
    sub.enable_message_queue(16); // no listener registered anywhere
    sub.connect().await.unwrap();
    sub.subscribe("poll/#".into(), QoS::AtLeastOnce)
        .await
        .unwrap();

    let publisher = client(port, "poll-pub");
    publisher.connect().await.unwrap();
    publisher
        .publish("poll/x".into(), b"pulled".to_vec(), QoS::AtLeastOnce, false)
        .await
        .unwrap();

    let msg = sub
        .next_message(5_000)
        .await
        .expect("a queued message must arrive");
    assert_eq!(msg.topic, "poll/x");
    assert_eq!(msg.payload, b"pulled");
    assert!(
        sub.next_message(100).await.is_none(),
        "queue is drained; a poll with nothing pending times out"
    );

    // The broker saw both connections and the publish, in order.
    let mut seen = Vec::new();
    while let Some(event) = broker.next_event(300).await {
        seen.push(event);
    }
    assert!(seen.contains(&BrokerEvent::ClientConnected {
        client_id: "poll-sub".into()
    }));
    assert!(seen.contains(&BrokerEvent::ClientConnected {
        client_id: "poll-pub".into()
    }));
    assert!(seen.iter().any(|e| matches!(
        e,
        BrokerEvent::MessagePublished { topic, .. } if topic == "poll/x"
    )));

    // A lost connection is observable by polling too.
    broker.stop().await.unwrap();
    timeout(Duration::from_secs(5), async {
        while sub.is_connected() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(sub.last_disconnect_reason().is_some());
}

// ── MQTT 5.0 enhanced authentication (challenge/response) ────────────────

mod enhanced_auth {
    use super::*;
    use mqtt_broker::{EnhancedAuthStep, MqttEnhancedAuthProvider};
    use mqtt_client::{MqttAuthHandler, MqttAuthVerifier};

    struct Verify;
    impl MqttAuthVerifier for Verify {
        fn verify(&self, method: String, data: Option<Vec<u8>>) -> bool {
            method == "X-ADD-ONE" && data.as_deref() == Some(b"welcome")
        }
    }

    /// Round 0: challenge with [7]. Round 1: the response must be [8].
    struct AddOne;
    impl MqttEnhancedAuthProvider for AddOne {
        fn step(
            &self,
            _client_id: String,
            method: String,
            data: Option<Vec<u8>>,
            round: u32,
        ) -> EnhancedAuthStep {
            assert_eq!(method, "X-ADD-ONE");
            match (round, data.as_deref()) {
                (0, Some(b"hello")) => EnhancedAuthStep::proceed(vec![7]),
                (1, Some([8])) => EnhancedAuthStep::success(b"welcome".to_vec()),
                _ => EnhancedAuthStep::failure(),
            }
        }
    }

    struct Answer(Option<Vec<u8>>);
    impl MqttAuthHandler for Answer {
        fn respond(&self, _method: String, challenge: Vec<u8>) -> Option<Vec<u8>> {
            self.0
                .clone()
                .or_else(|| Some(challenge.iter().map(|b| b + 1).collect()))
        }
    }

    fn options(port: u16, id: &str) -> ConnectOptions {
        let mut o = ConnectOptions::new("127.0.0.1", port, id, MqttVersion::V5);
        o.auth_method = Some("X-ADD-ONE".into());
        o.auth_data = Some(b"hello".to_vec());
        o
    }

    #[tokio::test]
    async fn correct_response_authenticates() {
        let (broker, port) = start_broker(|c| c.allow_anonymous = false).await;
        broker.set_enhanced_auth_provider(Arc::new(AddOne));
        let c = MqttClient::new(options(port, "eauth-ok"));
        c.set_auth_handler(Arc::new(Answer(None)));
        c.set_auth_verifier(Arc::new(Verify));
        c.connect()
            .await
            .expect("challenge/response should succeed");
        assert!(c.is_connected());
        // A full session works afterwards.
        c.subscribe("x".into(), QoS::AtMostOnce).await.unwrap();
        c.disconnect().await.unwrap();
        broker.stop().await.unwrap();
    }

    #[tokio::test]
    async fn wrong_response_is_refused() {
        let (broker, port) = start_broker(|_| {}).await;
        broker.set_enhanced_auth_provider(Arc::new(AddOne));
        let c = MqttClient::new(options(port, "eauth-bad"));
        c.set_auth_handler(Arc::new(Answer(Some(vec![99]))));
        c.set_auth_verifier(Arc::new(Verify));
        let err = c.connect().await.unwrap_err();
        assert!(
            matches!(err, mqtt_client::MqttError::ConnectionRefused(_)),
            "{err:?}"
        );
        assert_eq!(broker.client_count(), 0);
        broker.stop().await.unwrap();
    }

    #[tokio::test]
    async fn method_without_a_provider_is_refused() {
        let (broker, port) = start_broker(|_| {}).await;
        let c = MqttClient::new(options(port, "eauth-none"));
        c.set_auth_handler(Arc::new(Answer(None)));
        c.set_auth_verifier(Arc::new(Verify));
        let err = c.connect().await.unwrap_err();
        assert!(
            matches!(err, mqtt_client::MqttError::ConnectionRefused(_)),
            "{err:?}"
        );
        broker.stop().await.unwrap();
    }

    #[tokio::test]
    async fn challenge_without_a_client_handler_is_refused() {
        let (broker, port) = start_broker(|_| {}).await;
        broker.set_enhanced_auth_provider(Arc::new(AddOne));
        let c = MqttClient::new(options(port, "eauth-nohandler"));
        c.set_auth_verifier(Arc::new(Verify));
        let err = c.connect().await.unwrap_err();
        assert!(
            matches!(&err, mqtt_client::MqttError::ConnectionRefused(m) if m.contains("MqttAuthHandler")),
            "{err:?}"
        );
        broker.stop().await.unwrap();
    }

    #[tokio::test]
    async fn auth_method_requires_mqtt5() {
        let mut o = ConnectOptions::new("127.0.0.1", 1883, "c", MqttVersion::V311);
        o.auth_method = Some("X".into());
        let err = MqttClient::new(o).connect().await.unwrap_err();
        assert!(matches!(err, mqtt_client::MqttError::Protocol(m) if m.contains("MQTT 5.0")));
    }
}

// ── Hardening regressions ───────────────────────────────────────────────

#[tokio::test]
async fn wildcard_will_topic_is_refused() {
    // The client library validates this locally, so speak raw TCP.
    let (broker, port) = start_broker(|_| {}).await;
    let stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let mut raw = RawClient {
        stream,
        buf: bytes::BytesMut::new(),
        version: MqttVersion::V5,
    };
    raw.send(Packet::Connect(ConnectPacket {
        version: MqttVersion::V5,
        client_id: "bad-will".into(),
        clean_start: true,
        keep_alive: 30,
        username: None,
        password: None,
        will: Some(mqtt_client::protocol::connect::Will {
            topic: "a/#".into(),
            payload: bytes::Bytes::from_static(b"x"),
            qos: QoS::AtMostOnce,
            retain: true,
            properties: Properties::new(),
            delay_interval: 0,
        }),
        properties: Properties::new(),
    }))
    .await;
    match raw.read_packet().await {
        Packet::ConnAck(ack) => assert!(!ack.reason_code.is_success(), "{ack:?}"),
        other => panic!("expected CONNACK, got {other:?}"),
    }
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn unreleased_qos2_publishes_are_bounded() {
    let (broker, port) = start_broker(|_| {}).await;
    let mut flooder = RawClient::connect(port, "qos2-flood").await;
    // Never send PUBREL: the broker must cut us off instead of buffering forever.
    let mut closed = false;
    for id in 1..=2000u16 {
        let publish = Packet::Publish(mqtt_client::protocol::publish::PublishPacket {
            dup: false,
            qos: QoS::ExactlyOnce,
            retain: false,
            topic: "t/flood".into(),
            packet_id: Some(id),
            payload: bytes::Bytes::from_static(b"x"),
            properties: Properties::new(),
        });
        let bytes = publish.encode(MqttVersion::V5).unwrap();
        if flooder.stream.write_all(&bytes).await.is_err() {
            closed = true;
            break;
        }
    }
    // Drain PUBRECs until the broker closes the socket.
    let mut sink = vec![0u8; 8192];
    let drained = timeout(Duration::from_secs(5), async {
        loop {
            match flooder.stream.read(&mut sink).await {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
        }
    })
    .await;
    assert!(
        closed || drained.is_ok(),
        "broker kept accepting QoS 2 flood"
    );
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn absurdly_deep_filter_is_rejected_not_fatal() {
    let (broker, port) = start_broker(|_| {}).await;
    let mut raw = RawClient::connect(port, "deep").await;
    let filter = vec!["a"; 30_000].join("/");
    raw.send(Packet::Subscribe(SubscribePacket {
        packet_id: 1,
        filters: vec![SubscribeFilter::new(&filter, QoS::AtMostOnce)],
        properties: Properties::new(),
    }))
    .await;
    match raw.read_packet().await {
        Packet::SubAck(ack) => assert!(!ack.reason_codes[0].is_success()),
        other => panic!("expected SUBACK, got {other:?}"),
    }
    drop(raw);
    // Still alive afterwards.
    let c = client(port, "after");
    c.connect().await.unwrap();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn without_a_provider_a_username_grants_nothing() {
    let (broker, port) = start_broker(|c| c.allow_anonymous = false).await;
    let mut opts = ConnectOptions::new("127.0.0.1", port, "guesser", MqttVersion::V5);
    opts.username = Some("anyone".into());
    opts.password = Some(b"anything".to_vec());
    let with_name = MqttClient::new(opts).connect().await;
    assert!(
        matches!(with_name, Err(mqtt_client::MqttError::ConnectionRefused(_))),
        "{with_name:?}"
    );
    let anon = client(port, "anon").connect().await;
    assert!(anon.is_err(), "anonymous is off too");
    assert_eq!(broker.client_count(), 0);
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn clients_cannot_publish_to_reserved_dollar_topics() {
    let (broker, port) = start_broker(|_| {}).await;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let observer = client(port, "observer");
    observer.set_message_listener(Arc::new(ChannelListener { tx }));
    observer.connect().await.unwrap();
    observer
        .subscribe("$SYS/#".into(), QoS::AtLeastOnce)
        .await
        .unwrap();

    let publisher = client(port, "spoofer");
    publisher.connect().await.unwrap();
    // Still acknowledged (so the sender isn't left retrying)...
    publisher
        .publish(
            "$SYS/broker/uptime".into(),
            b"0".to_vec(),
            QoS::AtLeastOnce,
            true,
        )
        .await
        .unwrap();
    // ...but neither delivered nor retained.
    assert_no_message(&mut rx).await;
    let late = client(port, "late");
    let (tx2, mut rx2) = mpsc::unbounded_channel();
    late.set_message_listener(Arc::new(ChannelListener { tx: tx2 }));
    late.connect().await.unwrap();
    late.subscribe("$SYS/#".into(), QoS::AtLeastOnce)
        .await
        .unwrap();
    assert_no_message(&mut rx2).await;
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn pull_style_auth_admits_and_refuses_per_the_applications_answer() {
    let (broker, port) = start_broker(|c| c.allow_anonymous = false).await;
    broker.enable_auth_queue(8);
    let broker = Arc::new(broker);

    // The "application": answer each request from its own loop, like Dart would.
    let app = tokio::spawn({
        let broker = broker.clone();
        async move {
            while let Some(req) = broker.next_auth_request(3000).await {
                let allow = req.username.as_deref() == Some("good")
                    && req.password.as_deref() == Some(&b"pw"[..]);
                broker.resolve_auth_request(req.id, allow);
            }
        }
    });

    let creds = |id: &str, user: &str, pw: &[u8]| {
        let mut o = ConnectOptions::new("127.0.0.1", port, id, MqttVersion::V5);
        o.username = Some(user.into());
        o.password = Some(pw.to_vec());
        MqttClient::new(o)
    };
    let ok = creds("ok", "good", b"pw");
    ok.connect().await.expect("right credentials");
    for (user, pw) in [("good", &b"wrong"[..]), ("bad", b"pw")] {
        let r = creds("no", user, pw).connect().await;
        assert!(
            matches!(r, Err(mqtt_client::MqttError::ConnectionRefused(_))),
            "{user}: {r:?}"
        );
    }
    assert!(
        client(port, "anon").connect().await.is_err(),
        "anonymous goes to the app too"
    );
    assert_eq!(broker.client_count(), 1);

    app.abort();
    broker.stop().await.unwrap();
}

#[tokio::test]
async fn websocket_peer_close_cancels_pending_topic_decision() {
    let mut config = MqttBrokerConfig::new("127.0.0.1", 0);
    config.ws_port = Some(0);
    let broker = MqttBroker::new(config);
    assert!(broker.configure_topic_queue(1, 2 * 1024 * 1024, 5000));
    broker.enable_event_queue(8);
    broker.start().await.unwrap();
    let mut ws = connect_ws(broker.bound_ws_port().unwrap()).await;
    let connect = Packet::Connect(ConnectPacket {
        version: MqttVersion::V5,
        client_id: "ws-policy".into(),
        clean_start: true,
        keep_alive: 30,
        username: None,
        password: None,
        will: None,
        properties: Properties::new(),
    });
    ws.send(Message::Binary(
        connect.encode(MqttVersion::V5).unwrap().to_vec().into(),
    ))
    .await
    .unwrap();
    assert!(matches!(ws.next().await, Some(Ok(Message::Binary(_)))));
    let publish = Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "ws/policy".into(),
        packet_id: Some(1),
        payload: bytes::Bytes::from_static(b"x"),
        properties: Properties::new(),
    });
    ws.send(Message::Binary(
        publish.encode(MqttVersion::V5).unwrap().to_vec().into(),
    ))
    .await
    .unwrap();
    let first = broker.next_topic_request(2000).await.unwrap();
    let second = Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "ws/large".into(),
        packet_id: Some(2),
        payload: bytes::Bytes::from(vec![7; 8192]),
        properties: Properties::new(),
    });
    ws.send(Message::Binary(
        second.encode(MqttVersion::V5).unwrap().to_vec().into(),
    ))
    .await
    .unwrap();
    assert!(broker.next_topic_request(50).await.is_none());
    assert!(broker.resolve_topic_request(first.id, true));
    let Some(Ok(Message::Binary(bytes))) =
        timeout(Duration::from_secs(3), ws.next()).await.unwrap()
    else {
        panic!("expected PUBACK")
    };
    let mut buffer = bytes::BytesMut::from(&bytes[..]);
    assert!(
        matches!(Packet::decode(&mut buffer, MqttVersion::V5).unwrap(), Some(Packet::PubAck(a)) if a.packet_id == 1)
    );
    let req = broker.next_topic_request(2000).await.unwrap();
    assert_eq!(req.topic, "ws/large");
    ws.close(None).await.unwrap();
    timeout(Duration::from_secs(3), async {
        loop {
            if let Some(mqtt_broker::BrokerEvent::ClientDisconnected { client_id, .. }) =
                broker.next_event(500).await
                && client_id == "ws-policy"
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
