//! Regression tests for session-scoped inbound QoS 2 and UNSUBACK handling.
#![allow(clippy::unwrap_used)] // Test harness fails immediately on unexpected I/O.

use bytes::{Bytes, BytesMut};
use mqtt_client::protocol::{
    ack::SimpleAck,
    connect::{ConnAckPacket, ConnectReasonCode},
    packet::Packet,
    properties::Properties,
    publish::PublishPacket,
    subscribe::{SubAckPacket, SubAckReasonCode, UnsubAckPacket},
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
async fn handshake(l: &TcpListener, v: MqttVersion, present: bool) -> (TcpStream, BytesMut) {
    let (mut s, _) = l.accept().await.unwrap();
    let mut b = BytesMut::new();
    assert!(matches!(recv(&mut s, &mut b, v).await, Packet::Connect(_)));
    send(
        &mut s,
        v,
        Packet::ConnAck(ConnAckPacket {
            session_present: present,
            reason_code: ConnectReasonCode::SUCCESS,
            properties: Properties::new(),
        }),
    )
    .await;
    (s, b)
}
#[tokio::test]
async fn qos2_resumed_session_retains_unfinished_message() {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let v = MqttVersion::V311;
        let (mut s, mut b) = handshake(&l, v, false).await;
        send(
            &mut s,
            v,
            Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::ExactlyOnce,
                retain: false,
                topic: "resume/topic".into(),
                packet_id: Some(7),
                payload: Bytes::from_static(b"held"),
                properties: Properties::new(),
            }),
        )
        .await;
        assert!(matches!(recv(&mut s,&mut b,v).await,Packet::PubRec(a) if a.packet_id == 7));
        drop(s);
        let _ = closed_tx.send(());
        let (mut s, mut b) = handshake(&l, v, true).await;
        send(&mut s, v, Packet::PubRel(SimpleAck::success(7))).await;
        assert!(matches!(recv(&mut s,&mut b,v).await,Packet::PubComp(a) if a.packet_id == 7));
    });
    let mut options = ConnectOptions::new("127.0.0.1", port, "resume-client", MqttVersion::V311);
    options.clean_start = false;
    let client = MqttClient::new(options);
    client.enable_message_queue(8);
    client.connect().await.unwrap();
    closed_rx.await.unwrap();
    timeout(Duration::from_secs(3), async {
        while client.is_connected() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(client.connect().await.unwrap().session_present);
    let message = client
        .next_message(2000)
        .await
        .expect("held QoS2 message must survive the resumed session");
    assert_eq!(message.payload, b"held");
    peer.await.unwrap();
}
#[tokio::test]
async fn mqtt5_unsuback_failure_keeps_subscription_for_reconnect() {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let v = MqttVersion::V5;
        let (mut s, mut b) = handshake(&l, v, false).await;
        let Packet::Subscribe(sub) = recv(&mut s, &mut b, v).await else {
            panic!("expected subscribe")
        };
        send(
            &mut s,
            v,
            Packet::SubAck(SubAckPacket {
                packet_id: sub.packet_id,
                reason_codes: vec![SubAckReasonCode::granted(QoS::AtLeastOnce)],
                properties: Properties::new(),
            }),
        )
        .await;
        let Packet::Unsubscribe(unsub) = recv(&mut s, &mut b, v).await else {
            panic!("expected unsubscribe")
        };
        send(
            &mut s,
            v,
            Packet::UnsubAck(UnsubAckPacket {
                packet_id: unsub.packet_id,
                reason_codes: vec![0x87],
                properties: Properties::new(),
            }),
        )
        .await;
        drop(s);
        let _ = closed_tx.send(());
        let (mut s, mut b) = handshake(&l, v, false).await;
        let Packet::Subscribe(sub) = recv(&mut s, &mut b, v).await else {
            panic!("subscription should replay")
        };
        assert_eq!(sub.filters[0].topic_filter, "protected/+");
        send(
            &mut s,
            v,
            Packet::SubAck(SubAckPacket {
                packet_id: sub.packet_id,
                reason_codes: vec![SubAckReasonCode::granted(QoS::AtLeastOnce)],
                properties: Properties::new(),
            }),
        )
        .await;
    });
    let mut options = ConnectOptions::new("127.0.0.1", port, "unsub-client", MqttVersion::V5);
    options.auto_reconnect = true;
    options.reconnect_backoff_secs = 1;
    options.reconnect_max_backoff_secs = 1;
    let client = MqttClient::new(options);
    client.connect().await.unwrap();
    client
        .subscribe("protected/+".into(), QoS::AtLeastOnce)
        .await
        .unwrap();
    assert!(
        client.unsubscribe("protected/+".into()).await.is_err(),
        "rejected UNSUBACK must be reported"
    );
    closed_rx.await.unwrap();
    timeout(Duration::from_secs(6), peer)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn non_resumed_session_discards_stale_qos2_message() {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let v = MqttVersion::V311;
        let (mut s, mut b) = handshake(&l, v, false).await;
        send(
            &mut s,
            v,
            Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::ExactlyOnce,
                retain: false,
                topic: "old".into(),
                packet_id: Some(7),
                payload: Bytes::from_static(b"stale"),
                properties: Properties::new(),
            }),
        )
        .await;
        assert!(matches!(recv(&mut s, &mut b, v).await, Packet::PubRec(_)));
        drop(s);
        let _ = closed_tx.send(());
        let (mut s, mut b) = handshake(&l, v, false).await;
        send(&mut s, v, Packet::PubRel(SimpleAck::success(7))).await;
        assert!(matches!(recv(&mut s, &mut b, v).await, Packet::PubComp(_)));
    });
    let mut options = ConnectOptions::new("127.0.0.1", port, "session-reset", MqttVersion::V311);
    options.clean_start = false;
    let client = MqttClient::new(options);
    client.enable_message_queue(8);
    client.connect().await.unwrap();
    closed_rx.await.unwrap();
    timeout(Duration::from_secs(3), async {
        while client.is_connected() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!client.connect().await.unwrap().session_present);
    peer.await.unwrap();
    assert!(client.next_message(100).await.is_none());
}

#[tokio::test]
async fn unsuback_single_reason_is_checked_and_mqtt311_remains_compatible() {
    for (version, codes, succeeds) in [
        (MqttVersion::V5, vec![0x00], true),
        (MqttVersion::V5, vec![0x11], true),
        (MqttVersion::V5, vec![0x87], false),
        (MqttVersion::V5, vec![], false),
        (MqttVersion::V5, vec![0x00, 0x00], false),
        (MqttVersion::V5, vec![0x01], false),
        (MqttVersion::V311, vec![], true),
    ] {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        let peer = tokio::spawn(async move {
            let (mut s, mut b) = handshake(&l, version, false).await;
            let Packet::Unsubscribe(unsub) = recv(&mut s, &mut b, version).await else {
                panic!("expected unsubscribe")
            };
            send(
                &mut s,
                version,
                Packet::UnsubAck(UnsubAckPacket {
                    packet_id: unsub.packet_id,
                    reason_codes: codes,
                    properties: Properties::new(),
                }),
            )
            .await;
        });
        let client = MqttClient::new(ConnectOptions::new(
            "127.0.0.1",
            port,
            "unsub-codes",
            version,
        ));
        client.connect().await.unwrap();
        assert_eq!(client.unsubscribe("x".into()).await.is_ok(), succeeds);
        peer.await.unwrap();
    }
}
