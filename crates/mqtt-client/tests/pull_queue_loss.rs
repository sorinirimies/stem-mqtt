//! Pull-queue loss counter: exact drop accounting, reset, and reconnect
//! persistence. The counter is additive — delivery behaviour is unchanged.
#![allow(clippy::unwrap_used)] // Test harness fails immediately on unexpected I/O.

use bytes::BytesMut;
use mqtt_client::protocol::{
    connect::{ConnAckPacket, ConnectReasonCode},
    packet::Packet,
    properties::Properties,
    publish::PublishPacket,
};
use mqtt_client::{ConnectOptions, MqttClient, MqttVersion, QoS};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{Duration, timeout},
};

async fn recv(s: &mut TcpStream, b: &mut BytesMut, v: MqttVersion) -> Packet {
    timeout(Duration::from_secs(5), async {
        loop {
            if let Some(p) = Packet::decode(b, v).unwrap() {
                break p;
            }
            assert!(s.read_buf(b).await.unwrap() > 0);
        }
    })
    .await
    .unwrap()
}

async fn send(s: &mut TcpStream, v: MqttVersion, p: Packet) {
    s.write_all(&p.encode(v).unwrap()).await.unwrap();
}

async fn handshake(l: &TcpListener, v: MqttVersion) -> TcpStream {
    let (mut s, _) = l.accept().await.unwrap();
    let mut b = BytesMut::new();
    assert!(matches!(recv(&mut s, &mut b, v).await, Packet::Connect(_)));
    send(
        &mut s,
        v,
        Packet::ConnAck(ConnAckPacket {
            session_present: false,
            reason_code: ConnectReasonCode::SUCCESS,
            properties: Properties::new(),
        }),
    )
    .await;
    s
}

async fn publish(s: &mut TcpStream, v: MqttVersion, n: u8) {
    send(
        s,
        v,
        Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtMostOnce,
            retain: false,
            topic: "loss/topic".into(),
            packet_id: None,
            payload: vec![n].into(),
            properties: Properties::new(),
        }),
    )
    .await;
}

/// Wait until the client's reader has queued `want` deliveries. The peer sends
/// everything up front, so this only waits for the read loop, never for I/O.
async fn wait_dropped(client: &MqttClient, want: u64) {
    timeout(Duration::from_secs(5), async {
        while client.dropped_messages() < want {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn pull_queue_loss_is_counted_reset_and_survives_reconnect() {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    let peer = tokio::spawn(async move {
        let v = MqttVersion::V311;
        // First connection: five messages into a two-slot queue, then wait for
        // the client's DISCONNECT rather than relying on EOF delivery.
        let mut s = handshake(&l, v).await;
        for n in 1..=5 {
            publish(&mut s, v, n).await;
        }
        assert!(matches!(
            recv(&mut s, &mut BytesMut::new(), v).await,
            Packet::Disconnect(_)
        ));
        drop(s);
        // Second connection: two more messages into a one-slot queue.
        let mut s = handshake(&l, v).await;
        for n in 6..=7 {
            publish(&mut s, v, n).await;
        }
        let mut b = BytesMut::new();
        assert!(matches!(
            recv(&mut s, &mut b, v).await,
            Packet::Disconnect(_)
        ));
    });
    let mut options = ConnectOptions::new("127.0.0.1", port, "loss-client", MqttVersion::V311);
    options.auto_reconnect = false;
    let client = MqttClient::new(options);
    client.enable_message_queue(2);
    client.connect().await.unwrap();

    // Five pushes into a two-slot queue displace exactly three events.
    wait_dropped(&client, 3).await;
    assert_eq!(client.dropped_messages(), 3);
    // The counter reports loss without consuming, so it is still three.
    assert_eq!(client.dropped_messages(), 3);
    // Take reports the same value once and resets.
    assert_eq!(client.take_dropped_messages(), 3);
    assert_eq!(client.dropped_messages(), 0);

    // Shrinking the queue to one discards the older of the two queued
    // messages; disabling it discards the remaining one.
    client.enable_message_queue(1);
    assert_eq!(client.dropped_messages(), 1);
    client.enable_message_queue(0);
    // The counter is deliberately left nonzero here so a reset on reconnect is
    // observable: it must survive the reconnect below unchanged.
    assert_eq!(client.dropped_messages(), 2);

    // Reconnect with a one-slot queue. The client initiates the disconnect, so
    // this does not depend on the peer observing EOF.
    client.enable_message_queue(1);
    client.disconnect().await.unwrap();
    client.connect().await.unwrap();
    assert_eq!(
        client.dropped_messages(),
        2,
        "the counter is per client and is not reset by reconnect"
    );
    // Two more messages displace one, on top of the retained count.
    wait_dropped(&client, 3).await;
    assert_eq!(client.dropped_messages(), 3);
    assert_eq!(client.take_dropped_messages(), 3);

    client.disconnect().await.unwrap();
    peer.await.unwrap();
}

#[tokio::test]
async fn disabled_queue_reports_no_loss() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    struct Count(Arc<AtomicUsize>);
    impl mqtt_client::MqttMessageListener for Count {
        fn on_message(&self, _message: mqtt_client::MqttMessage) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
        fn on_disconnected(&self, _reason: String) {}
    }
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    let peer = tokio::spawn(async move {
        let v = MqttVersion::V311;
        let mut s = handshake(&l, v).await;
        for n in 1..=3 {
            publish(&mut s, v, n).await;
        }
        let mut b = BytesMut::new();
        assert!(matches!(
            recv(&mut s, &mut b, v).await,
            Packet::Disconnect(_)
        ));
    });
    let mut options = ConnectOptions::new("127.0.0.1", port, "loss-disabled", MqttVersion::V311);
    options.auto_reconnect = false;
    let client = MqttClient::new(options);
    let seen = Arc::new(AtomicUsize::new(0));
    client.set_message_listener(Arc::new(Count(Arc::clone(&seen))));
    client.connect().await.unwrap();
    // The queue was never enabled, so messages take the listener path and the
    // counter must stay at zero rather than reporting phantom loss.
    timeout(Duration::from_secs(5), async {
        while seen.load(Ordering::SeqCst) < 3 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(client.dropped_messages(), 0);
    assert_eq!(client.take_dropped_messages(), 0);
    assert!(client.next_message(0).await.is_none());
    client.disconnect().await.unwrap();
    peer.await.unwrap();
}
