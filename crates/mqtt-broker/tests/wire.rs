//! Wire-level broker tests: a raw TCP/WebSocket peer speaks (sometimes
//! deliberately wrong) MQTT at a real broker, covering protocol-violation,
//! reserved-topic, retain-handling, will and event paths that a well-behaved
//! `MqttClient` never triggers.

#![allow(clippy::unwrap_used)] // Test harness: a failed setup step should panic.
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use mqtt_broker::{
    EnhancedAuthOutcome, EnhancedAuthStep, MqttBroker, MqttBrokerConfig, MqttBrokerEventListener,
    MqttEnhancedAuthProvider,
};
use mqtt_client::protocol::ack::SimpleAck;
use mqtt_client::protocol::connect::{ConnectPacket, Will};
use mqtt_client::protocol::packet::{AuthPacket, Packet};
use mqtt_client::protocol::properties::Properties;
use mqtt_client::protocol::publish::PublishPacket;
use mqtt_client::protocol::subscribe::{
    RetainHandling, SubscribeFilter, SubscribePacket, UnsubscribePacket,
};
use mqtt_client::{MqttVersion, QoS};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

const V: MqttVersion = MqttVersion::V5;

async fn start(config_fn: impl FnOnce(&mut MqttBrokerConfig)) -> (MqttBroker, u16) {
    let mut c = MqttBrokerConfig::new("127.0.0.1", 0);
    config_fn(&mut c);
    let b = MqttBroker::new(c);
    b.start().await.unwrap();
    let port = b.bound_port().unwrap();
    (b, port)
}

struct Raw {
    s: TcpStream,
    buf: BytesMut,
}

impl Raw {
    async fn open(port: u16) -> Raw {
        Raw {
            s: TcpStream::connect(("127.0.0.1", port)).await.unwrap(),
            buf: BytesMut::new(),
        }
    }

    async fn send(&mut self, p: Packet) {
        self.s.write_all(&p.encode(V).unwrap()).await.unwrap();
    }

    /// Next packet, or `None` when the broker closed the connection.
    async fn recv(&mut self) -> Option<Packet> {
        timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(Some(p)) = Packet::decode(&mut self.buf, V) {
                    return Some(p);
                }
                match self.s.read_buf(&mut self.buf).await {
                    Ok(0) | Err(_) => return None,
                    Ok(_) => {}
                }
            }
        })
        .await
        .expect("timed out waiting for broker")
    }

    async fn connect(port: u16, id: &str) -> Raw {
        Self::connect_with(port, id, None).await
    }

    async fn connect_with(port: u16, id: &str, will: Option<Will>) -> Raw {
        let mut r = Raw::open(port).await;
        r.send(Packet::Connect(connect_packet(id, will))).await;
        assert!(matches!(r.recv().await, Some(Packet::ConnAck(_))));
        r
    }
}

fn connect_packet(id: &str, will: Option<Will>) -> ConnectPacket {
    ConnectPacket {
        version: V,
        client_id: id.into(),
        clean_start: true,
        keep_alive: 30,
        username: None,
        password: None,
        will,
        properties: Properties::new(),
    }
}

fn publish(topic: &str, qos: QoS, id: Option<u16>, retain: bool) -> Packet {
    Packet::Publish(PublishPacket {
        dup: false,
        qos,
        retain,
        topic: topic.into(),
        packet_id: id,
        payload: Bytes::from_static(b"x"),
        properties: Properties::new(),
    })
}

fn subscribe(id: u16, filters: Vec<SubscribeFilter>) -> Packet {
    Packet::Subscribe(SubscribePacket {
        packet_id: id,
        filters,
        properties: Properties::new(),
    })
}

async fn assert_closed(r: &mut Raw) {
    assert!(r.recv().await.is_none(), "broker must close the connection");
}

#[tokio::test]
async fn pingreq_is_answered_with_pingresp() {
    let (b, port) = start(|_| {}).await;
    let mut r = Raw::connect(port, "ping").await;
    r.send(Packet::PingReq).await;
    assert!(matches!(r.recv().await, Some(Packet::PingResp)));
    b.stop().await.unwrap();
}

#[tokio::test]
async fn first_packet_must_be_connect() {
    let (b, port) = start(|_| {}).await;
    let mut r = Raw::open(port).await;
    r.send(Packet::PingReq).await;
    assert_closed(&mut r).await;
    b.stop().await.unwrap();
}

#[tokio::test]
async fn server_only_packet_from_a_client_is_a_protocol_error() {
    let (b, port) = start(|_| {}).await;
    let mut r = Raw::connect(port, "bad").await;
    r.send(Packet::PingResp).await;
    assert_closed(&mut r).await;
    b.stop().await.unwrap();
}

#[tokio::test]
async fn reserved_dollar_topics_are_acked_but_never_delivered() {
    let (b, port) = start(|_| {}).await;
    let mut sub = Raw::connect(port, "sub").await;
    sub.send(subscribe(
        1,
        vec![SubscribeFilter::new("#", QoS::AtLeastOnce)],
    ))
    .await;
    assert!(matches!(sub.recv().await, Some(Packet::SubAck(_))));

    let mut p = Raw::connect(port, "pub").await;
    p.send(publish("$SYS/x", QoS::AtMostOnce, None, false))
        .await;
    p.send(publish("$SYS/x", QoS::AtLeastOnce, Some(7), false))
        .await;
    assert!(matches!(p.recv().await, Some(Packet::PubAck(a)) if a.packet_id == 7));
    p.send(publish("$SYS/x", QoS::ExactlyOnce, Some(8), false))
        .await;
    assert!(matches!(p.recv().await, Some(Packet::PubRec(a)) if a.packet_id == 8));

    // Nothing reached the subscriber.
    assert!(
        timeout(Duration::from_millis(300), sub.recv())
            .await
            .is_err()
    );
    b.stop().await.unwrap();
}

#[tokio::test]
async fn qos2_publish_is_acknowledged_with_pubrec() {
    let (b, port) = start(|_| {}).await;
    let mut p = Raw::connect(port, "q2").await;
    p.send(publish("a/b", QoS::ExactlyOnce, Some(3), false))
        .await;
    assert!(matches!(p.recv().await, Some(Packet::PubRec(a)) if a.packet_id == 3));
    p.send(Packet::PubRel(SimpleAck::success(3))).await;
    assert!(matches!(p.recv().await, Some(Packet::PubComp(_))));
    b.stop().await.unwrap();
}

#[tokio::test]
async fn subscription_limit_is_reported_as_quota_exceeded() {
    let (b, port) = start(|_| {}).await;
    let mut r = Raw::connect(port, "many").await;
    let filters = (0..=10_000)
        .map(|i| SubscribeFilter::new(format!("t/{i}"), QoS::AtMostOnce))
        .collect();
    r.send(subscribe(1, filters)).await;
    let Some(Packet::SubAck(ack)) = r.recv().await else {
        panic!("expected SUBACK");
    };
    assert_eq!(ack.reason_codes.len(), 10_001);
    assert_eq!(ack.reason_codes.last().unwrap().0, 0x97);
    b.stop().await.unwrap();
}

#[tokio::test]
async fn retain_handling_controls_retained_delivery() {
    let (b, port) = start(|_| {}).await;
    let mut p = Raw::connect(port, "retainer").await;
    p.send(publish("r/1", QoS::AtLeastOnce, Some(1), true))
        .await;
    assert!(matches!(p.recv().await, Some(Packet::PubAck(_))));

    let mut s = Raw::connect(port, "rh").await;
    let mut f = SubscribeFilter::new("r/1", QoS::AtMostOnce);

    // DoNotSend: SUBACK only.
    f.retain_handling = RetainHandling::DoNotSend;
    s.send(subscribe(1, vec![f.clone()])).await;
    assert!(matches!(s.recv().await, Some(Packet::SubAck(_))));
    assert!(timeout(Duration::from_millis(300), s.recv()).await.is_err());

    // SendIfNewSubscription on an existing subscription: still nothing.
    f.retain_handling = RetainHandling::SendIfNewSubscription;
    s.send(subscribe(2, vec![f.clone()])).await;
    assert!(matches!(s.recv().await, Some(Packet::SubAck(_))));
    assert!(timeout(Duration::from_millis(300), s.recv()).await.is_err());

    // SendAtSubscribe: retained message delivered.
    f.retain_handling = RetainHandling::SendAtSubscribe;
    s.send(subscribe(3, vec![f])).await;
    assert!(matches!(s.recv().await, Some(Packet::SubAck(_))));
    assert!(matches!(s.recv().await, Some(Packet::Publish(_))));
    b.stop().await.unwrap();
}

struct HeldWillObserver {
    entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
    released: Mutex<Option<tokio::sync::oneshot::Sender<bool>>>,
}

impl mqtt_broker::MqttMessageObserver for HeldWillObserver {
    fn on_message(&self, _: String, msg: mqtt_broker::ObservedMessage) {
        if msg.topic == "lwt/committed" {
            if let Some(entered) = self.entered.lock().unwrap().take() {
                let _ = entered.send(());
            }
            // Bound the synchronous callback even if the async test fails.
            // Report whether release was explicit, so a timeout cannot make
            // the test pass after the callback already resumed.
            let released = self
                .release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(30))
                .is_ok();
            if let Some(done) = self.released.lock().unwrap().take() {
                let _ = done.send(released);
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn admitted_will_callback_may_complete_after_broker_restart() {
    let (b, port) = timeout(Duration::from_secs(5), start(|_| {}))
        .await
        .expect("initial broker start timed out");
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let (released_tx, released_rx) = tokio::sync::oneshot::channel();
    b.set_message_observer(Arc::new(HeldWillObserver {
        entered: Mutex::new(Some(entered_tx)),
        release: Mutex::new(release_rx),
        released: Mutex::new(Some(released_tx)),
    }));
    let dying = timeout(
        Duration::from_secs(5),
        Raw::connect_with(
            port,
            "dying",
            Some(Will {
                topic: "lwt/committed".into(),
                payload: Bytes::from_static(b"gone"),
                qos: QoS::AtMostOnce,
                retain: false,
                properties: Properties::new(),
                delay_interval: 0,
            }),
        ),
    )
    .await
    .expect("will client handshake timed out");
    drop(dying);
    timeout(Duration::from_secs(5), entered_rx)
        .await
        .expect("will observer was not entered after peer close")
        .expect("will observer dropped entry signal");
    timeout(Duration::from_secs(5), b.stop())
        .await
        .expect("broker stop blocked by will callback")
        .unwrap();
    timeout(Duration::from_secs(5), b.start())
        .await
        .expect("broker restart blocked by will callback")
        .unwrap();
    let mut watcher = timeout(
        Duration::from_secs(5),
        Raw::connect(b.bound_port().unwrap(), "new-watcher"),
    )
    .await
    .expect("watcher handshake timed out after restart");
    timeout(
        Duration::from_secs(5),
        watcher.send(subscribe(
            1,
            vec![SubscribeFilter::new("lwt/committed", QoS::AtMostOnce)],
        )),
    )
    .await
    .expect("watcher subscribe write timed out");
    assert!(matches!(watcher.recv().await, Some(Packet::SubAck(_))));
    release_tx
        .send(())
        .expect("will observer already stopped waiting");
    assert!(
        timeout(Duration::from_secs(5), released_rx)
            .await
            .expect("will observer did not report release")
            .expect("will observer dropped release result"),
        "will observer timed out before explicit release"
    );
    let Some(Packet::Publish(message)) = watcher.recv().await else {
        panic!("expected committed will")
    };
    assert_eq!(&message.payload[..], b"gone");
    timeout(Duration::from_secs(5), b.stop())
        .await
        .expect("final broker stop timed out")
        .unwrap();
}

#[tokio::test]
async fn retained_will_is_published_on_ungraceful_disconnect() {
    let (b, port) = start(|_| {}).await;
    let will = Will {
        topic: "lwt/1".into(),
        payload: Bytes::from_static(b"gone"),
        qos: QoS::AtMostOnce,
        retain: true,
        properties: Properties::new(),
        delay_interval: 0,
    };
    let dying = Raw::connect_with(port, "dying", Some(will)).await;
    drop(dying); // no DISCONNECT => will fires

    let mut s = Raw::connect(port, "watcher").await;
    for _ in 0..50 {
        s.send(subscribe(
            1,
            vec![SubscribeFilter::new("lwt/1", QoS::AtMostOnce)],
        ))
        .await;
        assert!(matches!(s.recv().await, Some(Packet::SubAck(_))));
        if let Ok(Some(Packet::Publish(p))) = timeout(Duration::from_millis(100), s.recv()).await {
            assert_eq!(&p.payload[..], b"gone");
            assert!(b.is_running());
            b.stop().await.unwrap();
            return;
        }
        s.send(Packet::Unsubscribe(UnsubscribePacket {
            packet_id: 2,
            topic_filters: vec!["lwt/1".into()],
            properties: Properties::new(),
        }))
        .await;
        assert!(matches!(s.recv().await, Some(Packet::UnsubAck(_))));
    }
    panic!("retained will never became visible");
}

#[derive(Default)]
struct Events(Mutex<Vec<String>>);

impl MqttBrokerEventListener for Events {
    fn on_client_connected(&self, id: String) {
        self.0.lock().unwrap().push(format!("connected:{id}"));
    }
    fn on_client_disconnected(&self, id: String, _reason: String) {
        self.0.lock().unwrap().push(format!("disconnected:{id}"));
    }
    fn on_message_published(&self, id: String, topic: String, _qos: mqtt_broker::QoS) {
        self.0
            .lock()
            .unwrap()
            .push(format!("published:{id}:{topic}"));
    }
}

#[tokio::test]
async fn event_listener_sees_connect_publish_and_disconnect() {
    let (b, port) = start(|_| {}).await;
    let events = Arc::new(Events::default());
    b.set_event_listener(events.clone());
    let mut r = Raw::connect(port, "ev").await;
    r.send(publish("e/1", QoS::AtMostOnce, None, false)).await;
    r.send(Packet::Disconnect(Default::default())).await;
    drop(r);
    timeout(Duration::from_secs(3), async {
        loop {
            if events.0.lock().unwrap().len() >= 3 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("events");
    let got = events.0.lock().unwrap().clone();
    assert!(got.iter().any(|event| event == "connected:ev"), "{got:?}");
    assert!(
        got.iter().any(|event| event == "published:ev:e/1"),
        "{got:?}"
    );
    assert!(
        got.iter().any(|event| event == "disconnected:ev"),
        "{got:?}"
    );
    b.stop().await.unwrap();
}

// ── Enhanced auth edge cases ────────────────────────────────────────────────

struct Forever;
impl MqttEnhancedAuthProvider for Forever {
    fn step(&self, _: String, _: String, _: Option<Vec<u8>>, _: u32) -> EnhancedAuthStep {
        EnhancedAuthStep {
            outcome: EnhancedAuthOutcome::Continue,
            data: b"again".to_vec(),
        }
    }
}

async fn auth_connect(port: u16) -> Raw {
    let mut r = Raw::open(port).await;
    let mut c = connect_packet("auth", None);
    c.properties = Properties::with_auth("X", None);
    r.send(Packet::Connect(c)).await;
    assert!(matches!(r.recv().await, Some(Packet::Auth(_))));
    r
}

#[tokio::test]
async fn non_auth_reply_to_a_challenge_is_malformed() {
    let (b, port) = start(|_| {}).await;
    b.set_enhanced_auth_provider(Arc::new(Forever));
    let mut r = auth_connect(port).await;
    r.send(Packet::PingReq).await;
    match r.recv().await {
        Some(Packet::ConnAck(a)) => assert!(!a.reason_code.is_success()),
        None => {}
        other => panic!("unexpected {other:?}"),
    }
    b.stop().await.unwrap();
}

#[tokio::test]
async fn endless_challenges_never_converge_and_are_refused() {
    let (b, port) = start(|_| {}).await;
    b.set_enhanced_auth_provider(Arc::new(Forever));
    let mut r = auth_connect(port).await;
    let mut refused = false;
    for _ in 0..200 {
        r.send(Packet::Auth(AuthPacket::continue_with(
            "X",
            Bytes::from("r"),
        )))
        .await;
        match r.recv().await {
            Some(Packet::Auth(_)) => {}
            Some(Packet::ConnAck(a)) => {
                assert!(!a.reason_code.is_success());
                refused = true;
                break;
            }
            None => {
                refused = true;
                break;
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    assert!(refused, "broker must cut off a non-converging exchange");
    b.stop().await.unwrap();
}

// ── WebSocket handshake failures ────────────────────────────────────────────

#[tokio::test]
async fn websocket_without_mqtt_subprotocol_is_rejected() {
    let mut c = MqttBrokerConfig::new("127.0.0.1", 0);
    c.ws_port = Some(0);
    let b = MqttBroker::new(c);
    b.start().await.unwrap();
    let ws = b.bound_ws_port().unwrap();
    let r = tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{ws}/")).await;
    assert!(
        r.is_err(),
        "handshake lacking the mqtt subprotocol must fail"
    );
    b.stop().await.unwrap();
}

#[tokio::test]
async fn garbage_instead_of_a_websocket_handshake_is_dropped() {
    let mut c = MqttBrokerConfig::new("127.0.0.1", 0);
    c.ws_port = Some(0);
    let b = MqttBroker::new(c);
    b.start().await.unwrap();
    let ws = b.bound_ws_port().unwrap();
    let mut s = TcpStream::connect(("127.0.0.1", ws)).await.unwrap();
    s.write_all(b"this is not http\r\n\r\n").await.unwrap();
    let mut sink = Vec::new();
    let _ = timeout(Duration::from_secs(3), s.read_to_end(&mut sink))
        .await
        .expect("broker must close a bad handshake");
    // Broker still serves real clients afterwards.
    let (mut w, _) = tokio_tungstenite::connect_async(
        tokio_tungstenite::tungstenite::handshake::client::Request::builder()
            .uri(format!("ws://127.0.0.1:{ws}/"))
            .header("Sec-WebSocket-Protocol", "mqtt")
            .header("Host", format!("127.0.0.1:{ws}"))
            .header("Connection", "Upgrade")
            .header("Upgrade", "websocket")
            .header("Sec-WebSocket-Version", "13")
            .header(
                "Sec-WebSocket-Key",
                tokio_tungstenite::tungstenite::handshake::client::generate_key(),
            )
            .body(())
            .unwrap(),
    )
    .await
    .unwrap();
    w.close(None).await.ok();
    let _ = w.next().await;
    b.stop().await.unwrap();
}

async fn queued_broker(capacity: u32, timeout_ms: u32) -> (MqttBroker, u16) {
    let b = MqttBroker::new(MqttBrokerConfig::new("127.0.0.1", 0));
    assert!(b.configure_topic_queue(capacity, 1024 * 1024, timeout_ms));
    b.start().await.unwrap();
    let port = b.bound_port().unwrap();
    (b, port)
}

#[tokio::test]
async fn queued_topic_authorization_enforces_qos_and_shared_filter() {
    let (b, port) = queued_broker(4, 5000).await;
    assert!(!b.configure_topic_queue(4, 1024, 5000));
    let mut sub = Raw::connect(port, "queued-sub").await;
    sub.send(subscribe(
        1,
        vec![SubscribeFilter::new(
            "$share/group/queue/topic",
            QoS::AtMostOnce,
        )],
    ))
    .await;
    let req = b.next_topic_request(1000).await.unwrap();
    assert_eq!(req.action, mqtt_broker::TopicAction::Subscribe);
    assert_eq!(req.topic, "queue/topic");
    assert!(b.resolve_topic_request(req.id, true));
    assert!(matches!(sub.recv().await, Some(Packet::SubAck(_))));
    let mut pubber = Raw::connect(port, "queued-pub").await;
    for (qos, id) in [
        (QoS::AtMostOnce, None),
        (QoS::AtLeastOnce, Some(11)),
        (QoS::ExactlyOnce, Some(12)),
    ] {
        pubber.send(publish("queue/topic", qos, id, false)).await;
        let req = b.next_topic_request(1000).await.unwrap();
        assert_eq!(req.action, mqtt_broker::TopicAction::Publish);
        assert!(b.resolve_topic_request(req.id, true));
        match (qos, id) {
            (QoS::AtMostOnce, _) => (),
            (QoS::AtLeastOnce, Some(_)) => {
                assert!(matches!(pubber.recv().await, Some(Packet::PubAck(_))))
            }
            (QoS::ExactlyOnce, Some(id)) => {
                assert!(matches!(pubber.recv().await, Some(Packet::PubRec(_))));
                pubber.send(Packet::PubRel(SimpleAck::success(id))).await;
                assert!(matches!(pubber.recv().await, Some(Packet::PubComp(_))));
            }
            _ => unreachable!(),
        }
        assert!(matches!(sub.recv().await, Some(Packet::Publish(_))));
    }
    for (qos, id) in [
        (QoS::AtMostOnce, None),
        (QoS::AtLeastOnce, Some(21)),
        (QoS::ExactlyOnce, Some(22)),
    ] {
        pubber.send(publish("queue/topic", qos, id, true)).await;
        let req = b.next_topic_request(1000).await.unwrap();
        assert!(b.resolve_topic_request(req.id, false));
        match qos {
            QoS::AtMostOnce => {
                pubber.send(Packet::PingReq).await;
                assert!(matches!(pubber.recv().await, Some(Packet::PingResp)));
            }
            QoS::AtLeastOnce => assert!(
                matches!(pubber.recv().await, Some(Packet::PubAck(a)) if a.reason_code == 0x87)
            ),
            QoS::ExactlyOnce => assert!(
                matches!(pubber.recv().await, Some(Packet::PubRec(a)) if a.reason_code == 0x87)
            ),
        }
        assert!(
            timeout(Duration::from_millis(100), sub.recv())
                .await
                .is_err()
        );
    }
    b.stop().await.unwrap();
}

#[tokio::test]
async fn queued_topic_authorization_overflow_timeout_and_restart_fail_closed() {
    let (b, port) = queued_broker(1, 200).await;
    let mut one = Raw::connect(port, "one").await;
    let mut two = Raw::connect(port, "two").await;
    one.send(publish("q/a", QoS::AtLeastOnce, Some(1), false))
        .await;
    let held = b.next_topic_request(1000).await.unwrap();
    two.send(publish("q/b", QoS::AtLeastOnce, Some(2), false))
        .await;
    assert!(matches!(two.recv().await, Some(Packet::PubAck(a)) if a.reason_code == 0x87));
    assert!(matches!(one.recv().await, Some(Packet::PubAck(a)) if a.reason_code == 0x87));
    assert!(!b.resolve_topic_request(held.id, true));
    one.send(publish("q/c", QoS::AtLeastOnce, Some(3), false))
        .await;
    let outstanding = b.next_topic_request(1000).await.unwrap();
    b.stop().await.unwrap();
    assert!(!b.resolve_topic_request(outstanding.id, true));
    b.start().await.unwrap();
    assert!(!b.resolve_topic_request(outstanding.id, true));
    let mut fresh = Raw::connect(b.bound_port().unwrap(), "fresh").await;
    fresh
        .send(publish("q/d", QoS::AtLeastOnce, Some(4), false))
        .await;
    let next = b.next_topic_request(1000).await.unwrap();
    assert!(next.id > outstanding.id);
    assert!(b.resolve_topic_request(next.id, true));
    assert!(matches!(fresh.recv().await, Some(Packet::PubAck(a)) if a.reason_code == 0));
    b.stop().await.unwrap();
}

#[tokio::test]
async fn queued_will_decision_controls_connect_and_late_reply_is_rejected() {
    let (b, port) = queued_broker(4, 1000).await;
    let will = Will {
        topic: "q/will".into(),
        payload: Bytes::from_static(b"x"),
        qos: QoS::AtLeastOnce,
        retain: false,
        properties: Properties::new(),
        delay_interval: 0,
    };
    let mut denied = Raw::open(port).await;
    denied
        .send(Packet::Connect(connect_packet(
            "will-denied",
            Some(will.clone()),
        )))
        .await;
    let req = b.next_topic_request(1000).await.unwrap();
    assert_eq!(req.client_id, "will-denied");
    assert_eq!(req.action, mqtt_broker::TopicAction::Publish);
    assert!(b.resolve_topic_request(req.id, false));
    assert!(matches!(denied.recv().await, Some(Packet::ConnAck(a)) if a.reason_code.0 == 0x87));
    let mut allowed = Raw::open(port).await;
    allowed
        .send(Packet::Connect(connect_packet("will-allowed", Some(will))))
        .await;
    let req = b.next_topic_request(1000).await.unwrap();
    assert!(b.resolve_topic_request(req.id, true));
    assert!(!b.resolve_topic_request(req.id, true));
    assert!(matches!(allowed.recv().await, Some(Packet::ConnAck(a)) if a.reason_code.0 == 0));
    b.stop().await.unwrap();
}

#[tokio::test]
async fn takeover_cancels_pulled_multifilter_decision_without_partial_subscription() {
    let (b, port) = queued_broker(4, 5000).await;
    let mut old = Raw::open(port).await;
    let mut old_connect = connect_packet("same-queued", None);
    old_connect.clean_start = false;
    old.send(Packet::Connect(old_connect)).await;
    assert!(matches!(old.recv().await, Some(Packet::ConnAck(_))));
    old.send(subscribe(
        1,
        vec![
            SubscribeFilter::new("q/first", QoS::AtMostOnce),
            SubscribeFilter::new("q/second", QoS::AtMostOnce),
        ],
    ))
    .await;
    let first = b.next_topic_request(1000).await.unwrap();
    assert_eq!(first.topic, "q/first");
    assert!(b.resolve_topic_request(first.id, true));
    let second = b.next_topic_request(1000).await.unwrap();
    assert_eq!(second.topic, "q/second");
    let mut replacement = Raw::open(port).await;
    let mut new_connect = connect_packet("same-queued", None);
    new_connect.clean_start = false;
    replacement.send(Packet::Connect(new_connect)).await;
    assert!(matches!(replacement.recv().await, Some(Packet::ConnAck(_))));
    assert!(old.recv().await.is_none());
    assert!(!b.resolve_topic_request(second.id, true));
    let mut publisher = Raw::connect(port, "queued-sender").await;
    publisher
        .send(publish("q/first", QoS::AtLeastOnce, Some(9), false))
        .await;
    let req = b.next_topic_request(1000).await.unwrap();
    assert!(b.resolve_topic_request(req.id, true));
    assert!(matches!(publisher.recv().await, Some(Packet::PubAck(_))));
    assert!(
        timeout(Duration::from_millis(150), replacement.recv())
            .await
            .is_err()
    );
    b.stop().await.unwrap();
}

struct AllowAllTopics;
impl mqtt_broker::MqttAuthorizer for AllowAllTopics {
    fn authorize(&self, _: String, _: mqtt_broker::TopicAction, _: String) -> bool {
        true
    }
}

#[tokio::test]
async fn replacing_queue_with_sync_authorizer_cancels_outstanding_decision() {
    let (b, port) = queued_broker(4, 5000).await;
    let mut old = Raw::connect(port, "switch-client").await;
    old.send(publish("q/held", QoS::AtLeastOnce, Some(1), false))
        .await;
    let held = b.next_topic_request(1000).await.unwrap();
    b.set_authorizer(Arc::new(AllowAllTopics));
    assert!(!b.resolve_topic_request(held.id, true));
    assert!(old.recv().await.is_none());
    let mut new = Raw::connect(port, "sync-client").await;
    new.send(publish("q/sync", QoS::AtLeastOnce, Some(2), false))
        .await;
    assert!(matches!(new.recv().await, Some(Packet::PubAck(a)) if a.reason_code == 0));
    assert!(b.next_topic_request(5).await.is_none());
    b.stop().await.unwrap();
    assert!(!b.configure_topic_queue(4, 1024, 1000));
}

#[tokio::test]
async fn queued_subscribe_has_one_packet_wide_deadline() {
    let (b, port) = queued_broker(4, 1000).await;
    let mut sub = Raw::connect(port, "deadline-sub").await;
    sub.send(subscribe(
        1,
        vec![
            SubscribeFilter::new("deadline/a", QoS::AtMostOnce),
            SubscribeFilter::new("deadline/b", QoS::AtMostOnce),
        ],
    ))
    .await;
    let first = b.next_topic_request(1000).await.unwrap();
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert!(b.resolve_topic_request(first.id, true));
    let second = b.next_topic_request(1000).await.unwrap();
    let Some(Packet::SubAck(ack)) = timeout(Duration::from_millis(650), sub.recv())
        .await
        .unwrap()
    else {
        panic!("expected SUBACK")
    };
    assert_eq!(ack.reason_codes.len(), 2);
    assert_eq!(ack.reason_codes[0].0, 0);
    assert_eq!(ack.reason_codes[1].0, 0x87);
    assert!(!b.resolve_topic_request(second.id, true));
    b.stop().await.unwrap();
}

#[tokio::test]
async fn queued_subscribe_batch_limit_denies_before_any_request() {
    let (b, port) = queued_broker(4, 1000).await;
    let mut sub = Raw::connect(port, "large-sub").await;
    let filters = (0..257)
        .map(|i| SubscribeFilter::new(format!("q/{i}"), QoS::AtMostOnce))
        .collect();
    sub.send(subscribe(1, filters)).await;
    let Some(Packet::SubAck(ack)) = sub.recv().await else {
        panic!("expected SUBACK")
    };
    assert_eq!(ack.reason_codes.len(), 257);
    assert!(ack.reason_codes.iter().all(|reason| reason.0 == 0x97));
    assert!(b.next_topic_request(10).await.is_none());
    b.stop().await.unwrap();
}

#[tokio::test]
async fn queued_subscribe_aggregate_text_limit_denies_before_any_request() {
    let (b, port) = queued_broker(4, 1000).await;
    let mut sub = Raw::connect(port, "long-sub").await;
    let long = "a".repeat(65_535);
    sub.send(subscribe(
        1,
        vec![
            SubscribeFilter::new(long, QoS::AtMostOnce),
            SubscribeFilter::new("bb", QoS::AtMostOnce),
        ],
    ))
    .await;
    let Some(Packet::SubAck(ack)) = sub.recv().await else {
        panic!("expected SUBACK")
    };
    assert_eq!(ack.reason_codes.len(), 2);
    assert!(ack.reason_codes.iter().all(|reason| reason.0 == 0x97));
    assert!(b.next_topic_request(10).await.is_none());
    b.stop().await.unwrap();
}

#[tokio::test]
async fn dropping_broker_cancels_pending_will_authorization() {
    let (b, port) = queued_broker(4, 5000).await;
    let mut client = Raw::open(port).await;
    let will = Will {
        topic: "drop/will".into(),
        payload: Bytes::from_static(b"x"),
        qos: QoS::AtMostOnce,
        retain: false,
        properties: Properties::new(),
        delay_interval: 0,
    };
    client
        .send(Packet::Connect(connect_packet("pending-will", Some(will))))
        .await;
    let req = b.next_topic_request(1000).await.unwrap();
    assert_eq!(req.topic, "drop/will");
    drop(b);
    assert!(matches!(client.recv().await, Some(Packet::ConnAck(a)) if a.reason_code.0 == 0x87));
}

#[tokio::test]
async fn queued_budget_accounts_for_retained_large_publish_payloads() {
    let b = MqttBroker::new(MqttBrokerConfig::new("127.0.0.1", 0));
    assert!(b.configure_topic_queue(4, 3_000_000, 5000));
    b.start().await.unwrap();
    let port = b.bound_port().unwrap();
    let mut first = Raw::connect(port, "large-one").await;
    let mut second = Raw::connect(port, "large-two").await;
    let large = |id| {
        Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "large/topic".into(),
            packet_id: Some(id),
            payload: Bytes::from(vec![42; 950_000]),
            properties: Properties::new(),
        })
    };
    first.send(large(1)).await;
    let req = b.next_topic_request(2000).await.unwrap();
    second.send(large(2)).await;
    assert!(matches!(second.recv().await, Some(Packet::PubAck(a)) if a.reason_code == 0x87));
    assert!(b.resolve_topic_request(req.id, true));
    assert!(matches!(first.recv().await, Some(Packet::PubAck(a)) if a.reason_code == 0));
    b.stop().await.unwrap();
}

#[tokio::test]
async fn queued_budget_accounts_for_entire_connect_with_will() {
    let b = MqttBroker::new(MqttBrokerConfig::new("127.0.0.1", 0));
    assert!(b.configure_topic_queue(4, 180_000, 5000));
    b.start().await.unwrap();
    let port = b.bound_port().unwrap();
    let will = Will {
        topic: "will/large".into(),
        payload: Bytes::from(vec![7; 60_000]),
        qos: QoS::AtMostOnce,
        retain: false,
        properties: Properties::new(),
        delay_interval: 0,
    };
    let mut first = Raw::open(port).await;
    first
        .send(Packet::Connect(connect_packet(
            "will-one",
            Some(will.clone()),
        )))
        .await;
    let req = b.next_topic_request(2000).await.unwrap();
    let mut second = Raw::open(port).await;
    second
        .send(Packet::Connect(connect_packet("will-two", Some(will))))
        .await;
    assert!(matches!(second.recv().await, Some(Packet::ConnAck(a)) if a.reason_code.0 == 0x87));
    assert!(b.resolve_topic_request(req.id, true));
    assert!(matches!(first.recv().await, Some(Packet::ConnAck(a)) if a.reason_code.0 == 0));
    b.stop().await.unwrap();
}

#[tokio::test]
async fn queued_budget_accounts_for_entire_subscribe_packet() {
    let b = MqttBroker::new(MqttBrokerConfig::new("127.0.0.1", 0));
    assert!(b.configure_topic_queue(4, 260_000, 5000));
    b.start().await.unwrap();
    let port = b.bound_port().unwrap();
    let mut first = Raw::connect(port, "sub-one").await;
    let mut second = Raw::connect(port, "sub-two").await;
    let filter = "a".repeat(60_000);
    first
        .send(subscribe(
            1,
            vec![SubscribeFilter::new(filter.clone(), QoS::AtMostOnce)],
        ))
        .await;
    let req = b.next_topic_request(2000).await.unwrap();
    second
        .send(subscribe(
            2,
            vec![SubscribeFilter::new(filter, QoS::AtMostOnce)],
        ))
        .await;
    let Some(Packet::SubAck(ack)) = second.recv().await else {
        panic!("expected denied SUBACK")
    };
    assert_eq!(ack.reason_codes[0].0, 0x87);
    assert!(b.resolve_topic_request(req.id, true));
    let Some(Packet::SubAck(ack)) = first.recv().await else {
        panic!("expected allowed SUBACK")
    };
    assert_eq!(ack.reason_codes[0].0, 0);
    b.stop().await.unwrap();
}

async fn wait_for_disconnected(b: &MqttBroker, id: &str) {
    timeout(Duration::from_secs(3), async {
        loop {
            if let Some(mqtt_broker::BrokerEvent::ClientDisconnected { client_id, .. }) =
                b.next_event(500).await
                && client_id == id
            {
                return;
            }
        }
    })
    .await
    .expect("disconnect event");
}

#[tokio::test]
async fn peer_close_cancels_attached_publish_and_subscribe_requests() {
    for subscribe_mode in [false, true] {
        let (b, port) = queued_broker(1, 5000).await;
        b.enable_event_queue(16);
        let mut old = Raw::connect(port, "gone-peer").await;
        if subscribe_mode {
            old.send(subscribe(
                1,
                vec![SubscribeFilter::new("closed/sub", QoS::AtMostOnce)],
            ))
            .await;
        } else {
            old.send(publish("closed/pub", QoS::AtLeastOnce, Some(1), false))
                .await;
        }
        let req = b.next_topic_request(1000).await.unwrap();
        drop(old);
        wait_for_disconnected(&b, "gone-peer").await;
        assert!(!b.resolve_topic_request(req.id, true));
        let mut next = Raw::connect(port, "after-close").await;
        next.send(publish("closed/next", QoS::AtLeastOnce, Some(2), false))
            .await;
        let req = b.next_topic_request(1000).await.unwrap();
        assert!(b.resolve_topic_request(req.id, true));
        assert!(matches!(next.recv().await, Some(Packet::PubAck(a)) if a.reason_code == 0));
        b.stop().await.unwrap();
    }
}

#[tokio::test]
async fn peer_close_cancels_preattach_will_request_and_recovers_slot() {
    let (b, port) = queued_broker(1, 5000).await;
    let will = Will {
        topic: "closed/will".into(),
        payload: Bytes::from_static(b"x"),
        qos: QoS::AtMostOnce,
        retain: false,
        properties: Properties::new(),
        delay_interval: 0,
    };
    let mut old = Raw::open(port).await;
    old.send(Packet::Connect(connect_packet(
        "gone-will",
        Some(will.clone()),
    )))
    .await;
    let old_req = b.next_topic_request(1000).await.unwrap();
    drop(old);
    // Retry an independent handshake rather than using a fixed sleep; a full
    // queue fails closed until the old connection's EOF has been observed.
    let (mut next, req) = timeout(Duration::from_secs(3), async {
        loop {
            let mut candidate = Raw::open(port).await;
            candidate.send(Packet::Connect(connect_packet("next-will", Some(will.clone())))).await;
            if let Some(req) = b.next_topic_request(50).await { break (candidate, req); }
            assert!(matches!(candidate.recv().await, Some(Packet::ConnAck(a)) if a.reason_code.0 == 0x87));
        }
    }).await.expect("slot recovery");
    assert!(!b.resolve_topic_request(old_req.id, true));
    assert_eq!(req.client_id, "next-will");
    assert!(b.resolve_topic_request(req.id, true));
    assert!(matches!(next.recv().await, Some(Packet::ConnAck(a)) if a.reason_code.0 == 0));
    b.stop().await.unwrap();
}

#[tokio::test]
async fn queued_policy_wait_preserves_pipelined_packet_order() {
    let (b, port) = queued_broker(4, 5000).await;
    let mut peer = Raw::connect(port, "pipelined").await;
    peer.send(publish(
        "pipelined/topic",
        QoS::AtLeastOnce,
        Some(10),
        false,
    ))
    .await;
    let req = b.next_topic_request(1000).await.unwrap();
    peer.send(Packet::PingReq).await;
    assert!(b.next_topic_request(50).await.is_none());
    assert!(b.resolve_topic_request(req.id, true));
    assert!(matches!(peer.recv().await, Some(Packet::PubAck(a)) if a.packet_id == 10));
    assert!(matches!(peer.recv().await, Some(Packet::PingResp)));
    b.stop().await.unwrap();
}

#[tokio::test]
async fn queued_policy_backpressures_and_preserves_large_tcp_pipeline() {
    let (b, port) = queued_broker(1, 5000).await;
    let mut peer = Raw::connect(port, "pipeline-large").await;
    peer.send(publish("pipeline/first", QoS::AtLeastOnce, Some(11), false))
        .await;
    let first = b.next_topic_request(1000).await.unwrap();
    peer.send(Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "pipeline/second".into(),
        packet_id: Some(12),
        payload: Bytes::from(vec![7; 8192]),
        properties: Properties::new(),
    }))
    .await;
    assert!(b.next_topic_request(50).await.is_none());
    assert!(b.resolve_topic_request(first.id, true));
    assert!(matches!(peer.recv().await, Some(Packet::PubAck(a)) if a.packet_id == 11));
    let second = b.next_topic_request(1000).await.unwrap();
    assert_eq!(second.topic, "pipeline/second");
    assert!(b.resolve_topic_request(second.id, true));
    assert!(matches!(peer.recv().await, Some(Packet::PubAck(a)) if a.packet_id == 12));
    b.stop().await.unwrap();
}

#[tokio::test]
async fn queued_budget_accounts_for_decoded_property_vector_capacity() {
    use mqtt_client::protocol::properties::Property;
    let b = MqttBroker::new(MqttBrokerConfig::new("127.0.0.1", 0));
    assert!(b.configure_topic_queue(4, 50_000, 5000));
    b.start().await.unwrap();
    let mut peer = Raw::connect(b.bound_port().unwrap(), "many-properties").await;
    let mut properties = Properties::new();
    for _ in 0..1500 {
        properties.push(Property::PayloadFormatIndicator(0));
    }
    peer.send(Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "metadata".into(),
        packet_id: Some(1),
        payload: Bytes::new(),
        properties,
    }))
    .await;
    assert!(matches!(peer.recv().await, Some(Packet::PubAck(a)) if a.reason_code == 0x87));
    assert!(b.next_topic_request(10).await.is_none());
    b.stop().await.unwrap();
}

#[tokio::test]
async fn queued_will_wait_preserves_pipelined_packet_order() {
    let (b, port) = queued_broker(4, 5000).await;
    let mut peer = Raw::open(port).await;
    let will = Will {
        topic: "pipelined/will".into(),
        payload: Bytes::from_static(b"x"),
        qos: QoS::AtMostOnce,
        retain: false,
        properties: Properties::new(),
        delay_interval: 0,
    };
    peer.send(Packet::Connect(connect_packet(
        "pipelined-will",
        Some(will),
    )))
    .await;
    let req = b.next_topic_request(1000).await.unwrap();
    peer.send(Packet::PingReq).await;
    assert!(b.next_topic_request(50).await.is_none());
    assert!(b.resolve_topic_request(req.id, true));
    assert!(matches!(peer.recv().await, Some(Packet::ConnAck(a)) if a.reason_code.0 == 0));
    assert!(matches!(peer.recv().await, Some(Packet::PingResp)));
    b.stop().await.unwrap();
}

#[tokio::test]
async fn queued_pipelined_publishes_preserve_decision_and_ack_order() {
    let (b, port) = queued_broker(4, 5000).await;
    let mut peer = Raw::connect(port, "pipeline-two").await;
    peer.send(publish("pipeline/first", QoS::AtLeastOnce, Some(1), false))
        .await;
    let first = b.next_topic_request(1000).await.unwrap();
    peer.send(publish("pipeline/second", QoS::AtLeastOnce, Some(2), false))
        .await;
    assert!(b.next_topic_request(50).await.is_none());
    assert!(b.resolve_topic_request(first.id, true));
    assert!(matches!(peer.recv().await, Some(Packet::PubAck(a)) if a.packet_id == 1));
    let second = b.next_topic_request(1000).await.unwrap();
    assert_eq!(second.topic, "pipeline/second");
    assert!(b.resolve_topic_request(second.id, true));
    assert!(matches!(peer.recv().await, Some(Packet::PubAck(a)) if a.packet_id == 2));
    b.stop().await.unwrap();
}

#[tokio::test]
async fn queued_will_backpressures_and_preserves_large_pipeline() {
    let (b, port) = queued_broker(1, 5000).await;
    let mut peer = Raw::open(port).await;
    let will = Will {
        topic: "pipelined/will-large".into(),
        payload: Bytes::from_static(b"x"),
        qos: QoS::AtMostOnce,
        retain: false,
        properties: Properties::new(),
        delay_interval: 0,
    };
    peer.send(Packet::Connect(connect_packet(
        "pipelined-will-large",
        Some(will),
    )))
    .await;
    let will_req = b.next_topic_request(1000).await.unwrap();
    peer.send(Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "pipelined/large-after-connect".into(),
        packet_id: Some(33),
        payload: Bytes::from(vec![7; 8192]),
        properties: Properties::new(),
    }))
    .await;
    assert!(b.next_topic_request(50).await.is_none());
    assert!(b.resolve_topic_request(will_req.id, true));
    assert!(matches!(peer.recv().await, Some(Packet::ConnAck(a)) if a.reason_code.0 == 0));
    let publish_req = b.next_topic_request(1000).await.unwrap();
    assert_eq!(publish_req.topic, "pipelined/large-after-connect");
    assert!(b.resolve_topic_request(publish_req.id, true));
    assert!(matches!(peer.recv().await, Some(Packet::PubAck(a)) if a.packet_id == 33));
    b.stop().await.unwrap();
}

#[tokio::test]
async fn saturated_closed_tcp_peer_times_out_and_recovers_slot() {
    let (b, port) = queued_broker(1, 200).await;
    b.enable_event_queue(16);
    let mut peer = Raw::connect(port, "saturated-close").await;
    peer.send(publish("pending", QoS::AtLeastOnce, Some(1), false))
        .await;
    let request = b.next_topic_request(1000).await.unwrap();
    peer.send(Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "pipelined".into(),
        packet_id: Some(2),
        payload: Bytes::from(vec![7; 8192]),
        properties: Properties::new(),
    }))
    .await;
    drop(peer);
    wait_for_disconnected(&b, "saturated-close").await;
    assert!(!b.resolve_topic_request(request.id, true));
    let mut next = Raw::connect(port, "recovered").await;
    next.send(publish("next", QoS::AtLeastOnce, Some(3), false))
        .await;
    let request = b.next_topic_request(1000).await.unwrap();
    assert_eq!(request.client_id, "recovered");
    assert!(b.resolve_topic_request(request.id, true));
    assert!(matches!(next.recv().await, Some(Packet::PubAck(a)) if a.packet_id == 3));
    b.stop().await.unwrap();
}

#[tokio::test]
async fn auth_queue_counts_pulled_requests_and_recovers_on_peer_close() {
    let mut config = MqttBrokerConfig::new("127.0.0.1", 0);
    config.allow_anonymous = false;
    let b = MqttBroker::new(config);
    b.enable_auth_queue(1);
    b.start().await.unwrap();
    let port = b.bound_port().unwrap();
    let mut first = Raw::open(port).await;
    first
        .send(Packet::Connect(connect_packet("auth-first", None)))
        .await;
    let request = b.next_auth_request(1000).await.unwrap();
    let mut full = Raw::open(port).await;
    full.send(Packet::Connect(connect_packet("auth-full", None)))
        .await;
    assert!(matches!(full.recv().await, Some(Packet::ConnAck(a)) if a.reason_code.0 != 0));
    assert!(b.resolve_auth_request(request.id, true));
    assert!(matches!(first.recv().await, Some(Packet::ConnAck(a)) if a.reason_code.0 == 0));

    let mut closing = Raw::open(port).await;
    closing
        .send(Packet::Connect(connect_packet("auth-closing", None)))
        .await;
    let req = b.next_auth_request(1000).await.unwrap();
    drop(closing);
    // Retry short-lived handshakes until EOF cancellation has reaped the slot.
    let (mut recovered, next) = timeout(Duration::from_secs(3), async {
        loop {
            let mut candidate = Raw::open(port).await;
            candidate
                .send(Packet::Connect(connect_packet("auth-recovered", None)))
                .await;
            if let Some(next) = b.next_auth_request(30).await {
                break (candidate, next);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(!b.resolve_auth_request(req.id, true));
    assert_eq!(next.client_id, "auth-recovered");
    assert!(b.resolve_auth_request(next.id, true));
    assert!(matches!(recovered.recv().await, Some(Packet::ConnAck(a)) if a.reason_code.0 == 0));
    b.stop().await.unwrap();
}

#[tokio::test]
async fn auth_queue_mode_change_fences_allowed_connect_before_attach() {
    let mut config = MqttBrokerConfig::new("127.0.0.1", 0);
    config.allow_anonymous = false;
    let b = MqttBroker::new(config);
    b.enable_auth_queue(1);
    assert!(b.configure_topic_queue(1, 1024 * 1024, 5000));
    b.start().await.unwrap();
    let mut peer = Raw::open(b.bound_port().unwrap()).await;
    let will = Will {
        topic: "auth/will".into(),
        payload: Bytes::from_static(b"x"),
        qos: QoS::AtMostOnce,
        retain: false,
        properties: Properties::new(),
        delay_interval: 0,
    };
    peer.send(Packet::Connect(connect_packet("auth-mode", Some(will))))
        .await;
    let auth = b.next_auth_request(1000).await.unwrap();
    assert!(b.resolve_auth_request(auth.id, true));
    let will = b.next_topic_request(1000).await.unwrap();
    b.enable_auth_queue(0);
    assert!(b.resolve_topic_request(will.id, true));
    assert!(matches!(peer.recv().await, Some(Packet::ConnAck(a)) if a.reason_code.0 != 0));
    assert_eq!(b.client_count(), 0);
    b.stop().await.unwrap();
}

#[tokio::test]
async fn auth_queue_backpressures_and_preserves_large_connect_pipeline() {
    let mut config = MqttBrokerConfig::new("127.0.0.1", 0);
    config.allow_anonymous = false;
    let b = MqttBroker::new(config);
    b.enable_auth_queue(1);
    b.start().await.unwrap();
    let mut peer = Raw::open(b.bound_port().unwrap()).await;
    peer.send(Packet::Connect(connect_packet("auth-pipeline", None)))
        .await;
    let auth = b.next_auth_request(1000).await.unwrap();
    peer.send(Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "auth/pipeline".into(),
        packet_id: Some(33),
        payload: Bytes::from(vec![7; 8192]),
        properties: Properties::new(),
    }))
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(b.resolve_auth_request(auth.id, true));
    assert!(matches!(peer.recv().await, Some(Packet::ConnAck(a)) if a.reason_code.0 == 0));
    assert!(matches!(peer.recv().await, Some(Packet::PubAck(a)) if a.packet_id == 33));
    b.stop().await.unwrap();
}

#[tokio::test]
async fn auth_queue_stop_restart_denies_old_requests_and_accepts_new() {
    let mut config = MqttBrokerConfig::new("127.0.0.1", 0);
    config.allow_anonymous = false;
    let b = MqttBroker::new(config);
    b.enable_auth_queue(1);
    b.start().await.unwrap();
    let mut old = Raw::open(b.bound_port().unwrap()).await;
    old.send(Packet::Connect(connect_packet("auth-old", None)))
        .await;
    let request = b.next_auth_request(1000).await.unwrap();
    b.stop().await.unwrap();
    assert!(!b.resolve_auth_request(request.id, true));
    // Await the old connection, so its retained reservation has been reaped.
    assert!(!matches!(old.recv().await, Some(Packet::ConnAck(a)) if a.reason_code.0 == 0));
    b.start().await.unwrap();
    assert!(b.next_auth_request(30).await.is_none());
    let mut new = Raw::open(b.bound_port().unwrap()).await;
    new.send(Packet::Connect(connect_packet("auth-new", None)))
        .await;
    let request = b.next_auth_request(1000).await.unwrap();
    assert_eq!(request.client_id, "auth-new");
    assert!(b.resolve_auth_request(request.id, true));
    assert!(matches!(new.recv().await, Some(Packet::ConnAck(a)) if a.reason_code.0 == 0));
    b.stop().await.unwrap();
}

#[tokio::test]
async fn enhanced_auth_rejects_response_with_different_method_before_provider() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Once(Arc<AtomicUsize>);
    impl MqttEnhancedAuthProvider for Once {
        fn step(&self, _: String, _: String, _: Option<Vec<u8>>, round: u32) -> EnhancedAuthStep {
            self.0.fetch_add(1, Ordering::SeqCst);
            if round == 0 {
                EnhancedAuthStep::proceed(vec![7])
            } else {
                EnhancedAuthStep::success(vec![])
            }
        }
    }
    let (b, port) = start(|_| {}).await;
    let calls = Arc::new(AtomicUsize::new(0));
    b.set_enhanced_auth_provider(Arc::new(Once(calls.clone())));
    let mut r = auth_connect(port).await;
    r.send(Packet::Auth(AuthPacket::continue_with(
        "WRONG",
        Bytes::from_static(b"response"),
    )))
    .await;
    match r.recv().await {
        Some(Packet::ConnAck(a)) => assert!(!a.reason_code.is_success()),
        None => {}
        other => panic!("unexpected {other:?}"),
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "provider must not see a mismatched response"
    );
    assert_eq!(b.client_count(), 0);
    b.stop().await.unwrap();
}

#[tokio::test]
async fn enhanced_auth_rejects_missing_or_duplicate_connect_properties() {
    use mqtt_client::protocol::properties::Property;
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Count(Arc<AtomicUsize>);
    impl MqttEnhancedAuthProvider for Count {
        fn step(&self, _: String, _: String, _: Option<Vec<u8>>, _: u32) -> EnhancedAuthStep {
            self.0.fetch_add(1, Ordering::SeqCst);
            EnhancedAuthStep::success(vec![])
        }
    }
    let (b, port) = start(|_| {}).await;
    let calls = Arc::new(AtomicUsize::new(0));
    b.set_enhanced_auth_provider(Arc::new(Count(calls.clone())));
    let mut data_only = Properties::new();
    data_only.push(Property::AuthenticationData(Bytes::from_static(b"x")));
    let mut duplicate_method = Properties::with_auth("X", None);
    duplicate_method.push(Property::AuthenticationMethod("X".into()));
    let mut duplicate_data = Properties::with_auth("X", Some(Bytes::new()));
    duplicate_data.push(Property::AuthenticationData(Bytes::new()));
    for properties in [
        data_only,
        duplicate_method,
        duplicate_data,
        Properties::with_auth("", None),
    ] {
        let mut r = Raw::open(port).await;
        let mut connect = connect_packet("invalid-auth", None);
        connect.properties = properties;
        r.send(Packet::Connect(connect)).await;
        match r.recv().await {
            Some(Packet::ConnAck(a)) => assert!(!a.reason_code.is_success()),
            None => {}
            other => panic!("unexpected {other:?}"),
        }
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(b.client_count(), 0);
    b.stop().await.unwrap();
}

#[tokio::test]
async fn enhanced_auth_rejects_missing_and_duplicate_response_properties() {
    use mqtt_client::protocol::properties::Property;
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Count(Arc<AtomicUsize>);
    impl MqttEnhancedAuthProvider for Count {
        fn step(&self, _: String, _: String, _: Option<Vec<u8>>, round: u32) -> EnhancedAuthStep {
            self.0.fetch_add(1, Ordering::SeqCst);
            if round == 0 {
                EnhancedAuthStep::proceed(vec![])
            } else {
                EnhancedAuthStep::success(vec![])
            }
        }
    }
    let (b, port) = start(|_| {}).await;
    let calls = Arc::new(AtomicUsize::new(0));
    b.set_enhanced_auth_provider(Arc::new(Count(calls.clone())));
    let mut duplicate_method = Properties::with_auth("X", None);
    duplicate_method.push(Property::AuthenticationMethod("X".into()));
    let mut duplicate_data = Properties::with_auth("X", Some(Bytes::new()));
    duplicate_data.push(Property::AuthenticationData(Bytes::new()));
    for (index, properties) in [Properties::new(), duplicate_method, duplicate_data]
        .into_iter()
        .enumerate()
    {
        let mut r = auth_connect(port).await;
        r.send(Packet::Auth(AuthPacket {
            reason_code: AuthPacket::CONTINUE,
            properties,
        }))
        .await;
        match r.recv().await {
            Some(Packet::ConnAck(a)) => assert!(!a.reason_code.is_success()),
            None => {}
            other => panic!("unexpected {other:?}"),
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            index + 1,
            "only round zero may run"
        );
    }
    assert_eq!(b.client_count(), 0);
    b.stop().await.unwrap();
}

#[tokio::test]
async fn enhanced_auth_provider_replacement_fences_an_inflight_success() {
    struct Held {
        entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }
    impl MqttEnhancedAuthProvider for Held {
        fn step(&self, _: String, _: String, _: Option<Vec<u8>>, _: u32) -> EnhancedAuthStep {
            if let Some(tx) = self.entered.lock().unwrap().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = self.release.lock().unwrap().take() {
                let _ = rx.recv_timeout(Duration::from_secs(3));
            }
            EnhancedAuthStep::success(vec![])
        }
    }
    struct Deny;
    impl MqttEnhancedAuthProvider for Deny {
        fn step(&self, _: String, _: String, _: Option<Vec<u8>>, _: u32) -> EnhancedAuthStep {
            EnhancedAuthStep::failure()
        }
    }
    let (b, port) = start(|_| {}).await;
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    b.set_enhanced_auth_provider(Arc::new(Held {
        entered: Mutex::new(Some(entered_tx)),
        release: Mutex::new(Some(release_rx)),
    }));
    let mut r = Raw::open(port).await;
    let mut c = connect_packet("old-auth", None);
    c.properties = Properties::with_auth("X", None);
    r.send(Packet::Connect(c)).await;
    timeout(Duration::from_secs(2), entered_rx)
        .await
        .unwrap()
        .unwrap();
    b.set_enhanced_auth_provider(Arc::new(Deny));
    release_tx.send(()).unwrap();
    match r.recv().await {
        Some(Packet::ConnAck(a)) => assert!(
            !a.reason_code.is_success(),
            "old provider must not attach after replacement"
        ),
        None => {}
        other => panic!("unexpected {other:?}"),
    }
    assert_eq!(b.client_count(), 0);
    b.stop().await.unwrap();
}

#[tokio::test]
async fn enhanced_auth_distinguishes_absent_challenge_and_empty_final() {
    struct Provider;
    impl mqtt_broker::MqttEnhancedAuthProviderV2 for Provider {
        fn step(
            &self,
            _: u64,
            _: String,
            _: String,
            _: Option<Vec<u8>>,
            round: u32,
        ) -> mqtt_broker::EnhancedAuthStepV2 {
            if round == 0 {
                mqtt_broker::EnhancedAuthStepV2 {
                    outcome: EnhancedAuthOutcome::Continue,
                    data: None,
                }
            } else {
                mqtt_broker::EnhancedAuthStepV2 {
                    outcome: EnhancedAuthOutcome::Success,
                    data: Some(vec![]),
                }
            }
        }
    }
    let (b, port) = start(|_| {}).await;
    b.set_enhanced_auth_provider_v2(Arc::new(Provider));
    let mut r = Raw::open(port).await;
    let mut c = connect_packet("presence", None);
    c.properties = Properties::with_auth("X", None);
    r.send(Packet::Connect(c)).await;
    let Some(Packet::Auth(challenge)) = r.recv().await else {
        panic!("expected AUTH")
    };
    assert_eq!(
        challenge.properties.auth_data(),
        None,
        "challenge property must be absent"
    );
    r.send(Packet::Auth(AuthPacket::continue_with(
        "X",
        Bytes::from_static(b"reply"),
    )))
    .await;
    let Some(Packet::ConnAck(ack)) = r.recv().await else {
        panic!("expected CONNACK")
    };
    assert!(ack.reason_code.is_success());
    assert_eq!(
        ack.properties.auth_data().map(|d| d.as_ref()),
        Some(&[][..]),
        "final property must be present-empty"
    );
    b.stop().await.unwrap();
}

#[tokio::test]
async fn enhanced_auth_v2_preserves_all_empty_and_absent_cases() {
    struct Provider {
        challenge: Option<Vec<u8>>,
        final_data: Option<Vec<u8>>,
        responses: Arc<Mutex<Vec<Option<Vec<u8>>>>>,
    }
    impl mqtt_broker::MqttEnhancedAuthProviderV2 for Provider {
        fn step(
            &self,
            _: u64,
            _: String,
            _: String,
            data: Option<Vec<u8>>,
            round: u32,
        ) -> mqtt_broker::EnhancedAuthStepV2 {
            if round == 0 {
                mqtt_broker::EnhancedAuthStepV2 {
                    outcome: EnhancedAuthOutcome::Continue,
                    data: self.challenge.clone(),
                }
            } else {
                self.responses.lock().unwrap().push(data);
                mqtt_broker::EnhancedAuthStepV2 {
                    outcome: EnhancedAuthOutcome::Success,
                    data: self.final_data.clone(),
                }
            }
        }
    }
    let (b, port) = start(|_| {}).await;
    for challenge in [None, Some(vec![])] {
        for final_data in [None, Some(vec![])] {
            let responses = Arc::new(Mutex::new(Vec::new()));
            b.set_enhanced_auth_provider_v2(Arc::new(Provider {
                challenge: challenge.clone(),
                final_data: final_data.clone(),
                responses: responses.clone(),
            }));
            let mut r = Raw::open(port).await;
            let mut connect = connect_packet("presence-matrix", None);
            connect.properties = Properties::with_auth("X", None);
            r.send(Packet::Connect(connect)).await;
            let Some(Packet::Auth(got)) = r.recv().await else {
                panic!("expected AUTH")
            };
            assert_eq!(got.properties.auth_data().map(|d| d.to_vec()), challenge);
            r.send(Packet::Auth(AuthPacket {
                reason_code: AuthPacket::CONTINUE,
                properties: Properties::with_auth("X", challenge.clone().map(Bytes::from)),
            }))
            .await;
            let Some(Packet::ConnAck(ack)) = r.recv().await else {
                panic!("expected CONNACK")
            };
            assert!(ack.reason_code.is_success());
            assert_eq!(ack.properties.auth_data().map(|d| d.to_vec()), final_data);
            assert_eq!(*responses.lock().unwrap(), vec![challenge.clone()]);
            r.send(Packet::Disconnect(Default::default())).await;
        }
    }
    b.stop().await.unwrap();
}

#[tokio::test]
async fn enhanced_auth_legacy_empty_wire_semantics_are_unchanged() {
    struct Legacy;
    impl MqttEnhancedAuthProvider for Legacy {
        fn step(&self, _: String, _: String, _: Option<Vec<u8>>, round: u32) -> EnhancedAuthStep {
            if round == 0 {
                EnhancedAuthStep::proceed(vec![])
            } else {
                EnhancedAuthStep::success(vec![])
            }
        }
    }
    let (b, port) = start(|_| {}).await;
    b.set_enhanced_auth_provider(Arc::new(Legacy));
    let mut r = Raw::open(port).await;
    let mut connect = connect_packet("legacy-presence", None);
    connect.properties = Properties::with_auth("X", None);
    r.send(Packet::Connect(connect)).await;
    let Some(Packet::Auth(challenge)) = r.recv().await else {
        panic!("expected AUTH")
    };
    assert_eq!(
        challenge.properties.auth_data().map(|d| d.as_ref()),
        Some(&[][..])
    );
    r.send(Packet::Auth(AuthPacket::continue_with("X", Bytes::new())))
        .await;
    let Some(Packet::ConnAck(ack)) = r.recv().await else {
        panic!("expected CONNACK")
    };
    assert!(ack.reason_code.is_success());
    assert_eq!(ack.properties.auth_data(), None);
    b.stop().await.unwrap();
}

#[tokio::test]
async fn enhanced_auth_v2_identifies_simultaneous_same_client_id_attempts() {
    struct Provider {
        calls: Arc<Mutex<Vec<(u64, u32)>>>,
    }
    impl mqtt_broker::MqttEnhancedAuthProviderV2 for Provider {
        fn step(
            &self,
            attempt: u64,
            client_id: String,
            _: String,
            data: Option<Vec<u8>>,
            round: u32,
        ) -> mqtt_broker::EnhancedAuthStepV2 {
            assert_eq!(client_id, "same-id");
            self.calls.lock().unwrap().push((attempt, round));
            if round == 0 {
                mqtt_broker::EnhancedAuthStepV2 {
                    outcome: EnhancedAuthOutcome::Continue,
                    data: Some(attempt.to_be_bytes().to_vec()),
                }
            } else {
                assert_eq!(data.as_deref(), Some(attempt.to_be_bytes().as_slice()));
                mqtt_broker::EnhancedAuthStepV2 {
                    outcome: EnhancedAuthOutcome::Success,
                    data: None,
                }
            }
        }
    }
    let (b, port) = start(|_| {}).await;
    let calls = Arc::new(Mutex::new(Vec::new()));
    b.set_enhanced_auth_provider_v2(Arc::new(Provider {
        calls: calls.clone(),
    }));
    let mut a = Raw::open(port).await;
    let mut c = Raw::open(port).await;
    let mut connect = connect_packet("same-id", None);
    connect.properties = Properties::with_auth("X", None);
    a.send(Packet::Connect(connect.clone())).await;
    c.send(Packet::Connect(connect)).await;
    let Some(Packet::Auth(a_challenge)) = a.recv().await else {
        panic!("expected AUTH")
    };
    let Some(Packet::Auth(c_challenge)) = c.recv().await else {
        panic!("expected AUTH")
    };
    let a_data = a_challenge.properties.auth_data().unwrap().clone();
    let c_data = c_challenge.properties.auth_data().unwrap().clone();
    assert_ne!(a_data, c_data);
    a.send(Packet::Auth(AuthPacket::continue_with("X", a_data)))
        .await;
    c.send(Packet::Auth(AuthPacket::continue_with("X", c_data)))
        .await;
    assert!(matches!(a.recv().await, Some(Packet::ConnAck(ack)) if ack.reason_code.is_success()));
    assert!(matches!(c.recv().await, Some(Packet::ConnAck(ack)) if ack.reason_code.is_success()));
    let events = calls.lock().unwrap().clone();
    let ids: std::collections::HashSet<_> = events.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids.len(), 2);
    for id in ids {
        assert_eq!(
            events
                .iter()
                .filter(|(i, round)| *i == id && *round == 0)
                .count(),
            1
        );
        assert_eq!(
            events
                .iter()
                .filter(|(i, round)| *i == id && *round == 1)
                .count(),
            1
        );
    }
    b.stop().await.unwrap();
}

#[tokio::test]
async fn enhanced_auth_cross_version_provider_replacement_fences_old_result() {
    struct Held {
        entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }
    impl Held {
        fn wait(&self) {
            if let Some(tx) = self.entered.lock().unwrap().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = self.release.lock().unwrap().take() {
                let _ = rx.recv_timeout(Duration::from_secs(3));
            }
        }
    }
    impl MqttEnhancedAuthProvider for Held {
        fn step(&self, _: String, _: String, _: Option<Vec<u8>>, _: u32) -> EnhancedAuthStep {
            self.wait();
            EnhancedAuthStep::success(vec![])
        }
    }
    impl mqtt_broker::MqttEnhancedAuthProviderV2 for Held {
        fn step(
            &self,
            _: u64,
            _: String,
            _: String,
            _: Option<Vec<u8>>,
            _: u32,
        ) -> mqtt_broker::EnhancedAuthStepV2 {
            self.wait();
            mqtt_broker::EnhancedAuthStepV2 {
                outcome: EnhancedAuthOutcome::Success,
                data: None,
            }
        }
    }
    struct Deny;
    impl MqttEnhancedAuthProvider for Deny {
        fn step(&self, _: String, _: String, _: Option<Vec<u8>>, _: u32) -> EnhancedAuthStep {
            EnhancedAuthStep::failure()
        }
    }
    impl mqtt_broker::MqttEnhancedAuthProviderV2 for Deny {
        fn step(
            &self,
            _: u64,
            _: String,
            _: String,
            _: Option<Vec<u8>>,
            _: u32,
        ) -> mqtt_broker::EnhancedAuthStepV2 {
            mqtt_broker::EnhancedAuthStepV2 {
                outcome: EnhancedAuthOutcome::Failure,
                data: None,
            }
        }
    }
    let (b, port) = start(|_| {}).await;
    for old_is_v2 in [false, true] {
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let held = Arc::new(Held {
            entered: Mutex::new(Some(entered_tx)),
            release: Mutex::new(Some(release_rx)),
        });
        if old_is_v2 {
            b.set_enhanced_auth_provider_v2(held);
        } else {
            b.set_enhanced_auth_provider(held);
        }
        let mut r = Raw::open(port).await;
        let mut c = connect_packet("replaced", None);
        c.properties = Properties::with_auth("X", None);
        r.send(Packet::Connect(c)).await;
        timeout(Duration::from_secs(2), entered_rx)
            .await
            .unwrap()
            .unwrap();
        if old_is_v2 {
            b.set_enhanced_auth_provider(Arc::new(Deny));
        } else {
            b.set_enhanced_auth_provider_v2(Arc::new(Deny));
        }
        release_tx.send(()).unwrap();
        match r.recv().await {
            Some(Packet::ConnAck(ack)) => assert!(!ack.reason_code.is_success()),
            None => (),
            other => panic!("unexpected {other:?}"),
        }
        assert_eq!(b.client_count(), 0);
    }
    b.stop().await.unwrap();
}

#[tokio::test]
async fn native_queued_enhanced_auth_covers_multiple_rounds_and_presence() {
    let (b, port) = start(|_| {}).await;
    b.configure_queued_enhanced_auth(1);
    let mut r = Raw::open(port).await;
    let mut connect = connect_packet("queued-enhanced", None);
    connect.properties = Properties::with_auth("X", Some(Bytes::new()));
    r.send(Packet::Connect(connect)).await;
    let (id, first) = b.next_queued_enhanced_auth(2000).await.unwrap();
    assert_eq!(first.client_id, "queued-enhanced");
    assert_eq!(first.method, "X");
    assert_eq!(first.round, 0);
    assert_eq!(first.data, Some(vec![]));
    assert!(b.resolve_queued_enhanced_auth(
        id,
        mqtt_broker::EnhancedAuthStepV2 {
            outcome: EnhancedAuthOutcome::Continue,
            data: None
        }
    ));
    let Some(Packet::Auth(challenge)) = r.recv().await else {
        panic!("expected AUTH")
    };
    assert_eq!(challenge.properties.auth_data(), None);
    r.send(Packet::Auth(AuthPacket::continue_with("X", Bytes::new())))
        .await;
    let (id, second) = b.next_queued_enhanced_auth(2000).await.unwrap();
    assert_eq!(second.attempt_id, first.attempt_id);
    assert_eq!(second.round, 1);
    assert_eq!(second.data, Some(vec![]));
    assert!(b.resolve_queued_enhanced_auth(
        id,
        mqtt_broker::EnhancedAuthStepV2 {
            outcome: EnhancedAuthOutcome::Success,
            data: Some(vec![])
        }
    ));
    let Some(Packet::ConnAck(ack)) = r.recv().await else {
        panic!("expected CONNACK")
    };
    assert!(ack.reason_code.is_success());
    assert_eq!(
        ack.properties.auth_data().map(|d| d.as_ref()),
        Some(&[][..])
    );
    b.stop().await.unwrap();
}

#[tokio::test]
async fn native_queued_enhanced_auth_keeps_attempt_slot_between_rounds() {
    let (b, port) = start(|_| {}).await;
    b.configure_queued_enhanced_auth(1);
    let mut first = Raw::open(port).await;
    let mut connect = connect_packet("first-held", None);
    connect.properties = Properties::with_auth("X", None);
    first.send(Packet::Connect(connect)).await;
    let (id, _) = b.next_queued_enhanced_auth(2000).await.unwrap();
    assert!(b.resolve_queued_enhanced_auth(
        id,
        mqtt_broker::EnhancedAuthStepV2 {
            outcome: EnhancedAuthOutcome::Continue,
            data: None
        }
    ));
    assert!(matches!(first.recv().await, Some(Packet::Auth(_))));
    let mut second = Raw::open(port).await;
    let mut connect = connect_packet("second-denied", None);
    connect.properties = Properties::with_auth("X", None);
    second.send(Packet::Connect(connect)).await;
    match second.recv().await {
        Some(Packet::ConnAck(ack)) => assert!(!ack.reason_code.is_success()),
        None => (),
        other => panic!("unexpected {other:?}"),
    }
    assert!(b.next_queued_enhanced_auth(30).await.is_none());
    first
        .send(Packet::Auth(AuthPacket::continue_with("X", Bytes::new())))
        .await;
    let (id, _) = b.next_queued_enhanced_auth(2000).await.unwrap();
    assert!(b.resolve_queued_enhanced_auth(
        id,
        mqtt_broker::EnhancedAuthStepV2 {
            outcome: EnhancedAuthOutcome::Failure,
            data: None
        }
    ));
    b.stop().await.unwrap();
}

#[tokio::test]
async fn native_queued_auth_provider_replacement_and_stop_reject_pulled_ids() {
    struct Deny;
    impl MqttEnhancedAuthProvider for Deny {
        fn step(&self, _: String, _: String, _: Option<Vec<u8>>, _: u32) -> EnhancedAuthStep {
            EnhancedAuthStep::failure()
        }
    }
    let (b, port) = start(|_| {}).await;
    b.configure_queued_enhanced_auth(1);
    let mut r = Raw::open(port).await;
    let mut connect = connect_packet("change", None);
    connect.properties = Properties::with_auth("X", None);
    r.send(Packet::Connect(connect)).await;
    let (id, _) = b.next_queued_enhanced_auth(2000).await.unwrap();
    b.set_enhanced_auth_provider(Arc::new(Deny));
    assert!(!b.resolve_queued_enhanced_auth(
        id,
        mqtt_broker::EnhancedAuthStepV2 {
            outcome: EnhancedAuthOutcome::Success,
            data: None
        }
    ));
    match r.recv().await {
        Some(Packet::ConnAck(ack)) => assert!(!ack.reason_code.is_success()),
        None => (),
        other => panic!("unexpected {other:?}"),
    }
    b.configure_queued_enhanced_auth(1);
    let mut r = Raw::open(port).await;
    let mut connect = connect_packet("stop", None);
    connect.properties = Properties::with_auth("X", None);
    r.send(Packet::Connect(connect)).await;
    let (id, _) = b.next_queued_enhanced_auth(2000).await.unwrap();
    b.stop().await.unwrap();
    assert!(!b.resolve_queued_enhanced_auth(
        id,
        mqtt_broker::EnhancedAuthStepV2 {
            outcome: EnhancedAuthOutcome::Success,
            data: None
        }
    ));
    assert_eq!(b.client_count(), 0);
}

#[tokio::test]
async fn native_queued_auth_reservation_survives_will_admission_until_attach() {
    let b = MqttBroker::new(MqttBrokerConfig::new("127.0.0.1", 0));
    assert!(b.configure_topic_queue(1, 64 * 1024 * 1024, 5000));
    b.configure_queued_enhanced_auth(1);
    b.start().await.unwrap();
    let port = b.bound_port().unwrap();
    let will = Will {
        topic: "held/will".into(),
        payload: Bytes::from_static(b"x"),
        qos: QoS::AtMostOnce,
        retain: false,
        properties: Properties::new(),
        delay_interval: 0,
    };
    let mut first = Raw::open(port).await;
    let mut connect = connect_packet("will-held", Some(will));
    connect.properties = Properties::with_auth("X", None);
    first.send(Packet::Connect(connect)).await;
    let (id, _) = b.next_queued_enhanced_auth(2000).await.unwrap();
    assert!(b.resolve_queued_enhanced_auth(
        id,
        mqtt_broker::EnhancedAuthStepV2 {
            outcome: EnhancedAuthOutcome::Success,
            data: None
        }
    ));
    let will = b.next_topic_request(2000).await.unwrap();
    let mut second = Raw::open(port).await;
    let mut connect = connect_packet("while-will-held", None);
    connect.properties = Properties::with_auth("X", None);
    second.send(Packet::Connect(connect)).await;
    match second.recv().await {
        Some(Packet::ConnAck(ack)) => assert!(!ack.reason_code.is_success()),
        None => (),
        other => panic!("unexpected {other:?}"),
    }
    assert!(b.next_queued_enhanced_auth(30).await.is_none());
    assert!(b.resolve_topic_request(will.id, true));
    assert!(
        matches!(first.recv().await, Some(Packet::ConnAck(ack)) if ack.reason_code.is_success())
    );
    b.stop().await.unwrap();
}

#[tokio::test]
async fn native_queued_auth_restart_does_not_reuse_pulled_ids() {
    let (b, port) = start(|_| {}).await;
    b.configure_queued_enhanced_auth(1);
    let mut first = Raw::open(port).await;
    let mut connect = connect_packet("before-restart", None);
    connect.properties = Properties::with_auth("X", None);
    first.send(Packet::Connect(connect)).await;
    let (old_id, old) = b.next_queued_enhanced_auth(2000).await.unwrap();
    b.stop().await.unwrap();
    assert!(!b.resolve_queued_enhanced_auth(
        old_id,
        mqtt_broker::EnhancedAuthStepV2 {
            outcome: EnhancedAuthOutcome::Success,
            data: None
        }
    ));
    b.start().await.unwrap();
    let mut next = Raw::open(b.bound_port().unwrap()).await;
    let mut connect = connect_packet("after-restart", None);
    connect.properties = Properties::with_auth("X", None);
    next.send(Packet::Connect(connect)).await;
    // The old lease may remain briefly charged until its task reaps the
    // invalidated request; retrying on a fresh socket must then recover.
    let new = b.next_queued_enhanced_auth(2000).await;
    if let Some((id, request)) = new {
        assert!(id > old_id);
        assert_ne!(request.attempt_id, old.attempt_id);
        assert!(b.resolve_queued_enhanced_auth(
            id,
            mqtt_broker::EnhancedAuthStepV2 {
                outcome: EnhancedAuthOutcome::Success,
                data: None
            }
        ));
        assert!(
            matches!(next.recv().await, Some(Packet::ConnAck(ack)) if ack.reason_code.is_success())
        );
    } else {
        // If the restarted handshake raced the old lease cleanup, it is
        // denied; wait for its response and retry with bounded backoff.
        match next.recv().await {
            Some(Packet::ConnAck(ack)) => assert!(!ack.reason_code.is_success()),
            None => (),
            other => panic!("unexpected {other:?}"),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut retry = Raw::open(b.bound_port().unwrap()).await;
        let mut connect = connect_packet("after-retry", None);
        connect.properties = Properties::with_auth("X", None);
        retry.send(Packet::Connect(connect)).await;
        let (id, request) = b.next_queued_enhanced_auth(2000).await.unwrap();
        assert!(id > old_id);
        assert_ne!(request.attempt_id, old.attempt_id);
        assert!(b.resolve_queued_enhanced_auth(
            id,
            mqtt_broker::EnhancedAuthStepV2 {
                outcome: EnhancedAuthOutcome::Success,
                data: None
            }
        ));
        assert!(
            matches!(retry.recv().await, Some(Packet::ConnAck(ack)) if ack.reason_code.is_success())
        );
    }
    b.stop().await.unwrap();
}

#[tokio::test]
async fn native_queued_enhanced_auth_preserves_large_pipelined_input() {
    let (b, port) = start(|_| {}).await;
    b.configure_queued_enhanced_auth(1);
    let mut r = Raw::open(port).await;
    let mut connect = connect_packet("queued-pipeline", None);
    connect.properties = Properties::with_auth("X", None);
    r.send(Packet::Connect(connect)).await;
    let (id, _) = b.next_queued_enhanced_auth(2000).await.unwrap();
    r.send(Packet::Auth(AuthPacket::continue_with(
        "X",
        Bytes::from_static(b"reply"),
    )))
    .await;
    r.send(Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "queued/pipeline".into(),
        packet_id: Some(31),
        payload: Bytes::from(vec![7; 8192]),
        properties: Properties::new(),
    }))
    .await;
    assert!(b.resolve_queued_enhanced_auth(
        id,
        mqtt_broker::EnhancedAuthStepV2 {
            outcome: EnhancedAuthOutcome::Continue,
            data: None
        }
    ));
    assert!(matches!(r.recv().await, Some(Packet::Auth(_))));
    let (id, next) = b.next_queued_enhanced_auth(2000).await.unwrap();
    assert_eq!(next.data.as_deref(), Some(&b"reply"[..]));
    assert!(b.resolve_queued_enhanced_auth(
        id,
        mqtt_broker::EnhancedAuthStepV2 {
            outcome: EnhancedAuthOutcome::Success,
            data: None
        }
    ));
    assert!(matches!(r.recv().await, Some(Packet::ConnAck(ack)) if ack.reason_code.is_success()));
    assert!(matches!(r.recv().await, Some(Packet::PubAck(ack)) if ack.packet_id == 31));
    b.stop().await.unwrap();
}

#[tokio::test]
async fn native_queued_enhanced_auth_reaps_peer_eof_and_recovers_slot() {
    let (b, port) = start(|_| {}).await;
    b.configure_queued_enhanced_auth(1);
    let mut r = Raw::open(port).await;
    let mut connect = connect_packet("queued-closed", None);
    connect.properties = Properties::with_auth("X", None);
    r.send(Packet::Connect(connect)).await;
    let (id, _) = b.next_queued_enhanced_auth(2000).await.unwrap();
    drop(r);
    // No answer is sent. Give the broker time to observe EOF; the late
    // answer must be rejected rather than being what releases the slot.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!b.resolve_queued_enhanced_auth(
        id,
        mqtt_broker::EnhancedAuthStepV2 {
            outcome: EnhancedAuthOutcome::Failure,
            data: None,
        },
    ));
    let mut next = Raw::open(port).await;
    let mut connect = connect_packet("queued-recovered", None);
    connect.properties = Properties::with_auth("X", None);
    next.send(Packet::Connect(connect)).await;
    let (next_id, _) = b.next_queued_enhanced_auth(2000).await.unwrap();
    assert!(next_id > id);
    assert!(b.resolve_queued_enhanced_auth(
        next_id,
        mqtt_broker::EnhancedAuthStepV2 {
            outcome: EnhancedAuthOutcome::Success,
            data: None
        }
    ));
    assert!(
        matches!(next.recv().await, Some(Packet::ConnAck(ack)) if ack.reason_code.is_success())
    );
    b.stop().await.unwrap();
}
