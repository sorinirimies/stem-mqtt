//! MQTT 5.0 §4.4 forbids retransmission on an active connection.
#![allow(clippy::unwrap_used)]
use bytes::BytesMut;
use mqtt_client::protocol::{
    ack::SimpleAck,
    connect::{ConnAckPacket, ConnectReasonCode},
    packet::Packet,
    properties::Properties,
};
use mqtt_client::{ConnectOptions, MqttClient, MqttError, MqttVersion, QoS};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{Duration, timeout},
};
async fn read(s: &mut TcpStream, b: &mut BytesMut) -> Packet {
    timeout(Duration::from_secs(8), async {
        loop {
            if let Some(p) = Packet::decode(b, MqttVersion::V5).unwrap() {
                return p;
            }
            assert!(s.read_buf(b).await.unwrap() > 0)
        }
    })
    .await
    .unwrap()
}
async fn send(s: &mut TcpStream, p: Packet) {
    s.write_all(&p.encode(MqttVersion::V5).unwrap())
        .await
        .unwrap();
}
async fn accept(l: &TcpListener, present: bool) -> (TcpStream, BytesMut) {
    let (mut s, _) = l.accept().await.unwrap();
    let mut b = BytesMut::new();
    assert!(matches!(read(&mut s, &mut b).await, Packet::Connect(_)));
    send(
        &mut s,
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
async fn publish_timeouts_do_not_retransmit_on_live_connection() {
    for stage in 0..3 {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        let peer = tokio::spawn(async move {
            let (mut s, mut b) = accept(&l, false).await;
            let Packet::Publish(p) = read(&mut s, &mut b).await else {
                panic!("expected PUBLISH")
            };
            assert!(!p.dup);
            if stage == 2 {
                send(
                    &mut s,
                    Packet::PubRec(SimpleAck::success(p.packet_id.unwrap())),
                )
                .await;
                assert!(matches!(read(&mut s, &mut b).await, Packet::PubRel(_)));
            }
            // EOF or silence is acceptable; another MQTT packet is not.
            let mut bytes = [0u8; 32];
            match timeout(Duration::from_millis(1800), s.read(&mut bytes)).await {
                Ok(Ok(0)) | Err(_) => {}
                Ok(Ok(n)) => panic!("unexpected retransmission: {:?}", &bytes[..n]),
                Ok(Err(e)) => panic!("read failed: {e}"),
            }
        });
        let mut options =
            ConnectOptions::new("127.0.0.1", port, "no-active-retry", MqttVersion::V5);
        options.keep_alive_secs = 0;
        options.operation_timeout_secs = 1;
        let c = MqttClient::new(options);
        c.connect().await.unwrap();
        let qos = if stage == 0 {
            QoS::AtLeastOnce
        } else {
            QoS::ExactlyOnce
        };
        assert!(matches!(
            c.publish("topic".into(), b"data".to_vec(), qos, false)
                .await,
            Err(MqttError::Timeout)
        ));
        assert!(
            !c.is_connected(),
            "ambiguous timeout must retire the connection"
        );
        peer.await.unwrap();
    }
}

#[tokio::test]
async fn uncertain_timeout_or_cancellation_refuses_resume_and_allows_fresh_session() {
    use std::sync::Arc;
    for (cancel, qos2) in [(false, false), (true, false), (false, true), (true, true)] {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
        let peer = tokio::spawn(async move {
            let (mut s, mut b) = accept(&l, false).await;
            let Packet::Publish(p) = read(&mut s, &mut b).await else {
                panic!("expected PUBLISH")
            };
            if qos2 {
                send(
                    &mut s,
                    Packet::PubRec(SimpleAck::success(p.packet_id.unwrap())),
                )
                .await;
                assert!(matches!(read(&mut s, &mut b).await, Packet::PubRel(_)));
            }
            seen_tx.send(()).unwrap();
            // No retry; client must retire this uncertain transport.
            let mut bytes = [0; 32];
            assert_eq!(
                timeout(Duration::from_secs(5), s.read(&mut bytes))
                    .await
                    .unwrap()
                    .unwrap(),
                0
            );
            let (s, _) = accept(&l, true).await;
            drop(s);
            let (mut s, mut b) = accept(&l, false).await;
            let Packet::Publish(p) = read(&mut s, &mut b).await else {
                panic!("expected fresh publish")
            };
            send(
                &mut s,
                Packet::PubAck(SimpleAck::success(p.packet_id.unwrap())),
            )
            .await;
        });
        let mut options = ConnectOptions::new("127.0.0.1", port, "outbound-fence", MqttVersion::V5);
        options.clean_start = false;
        options.keep_alive_secs = 0;
        options.operation_timeout_secs = 1;
        let c = Arc::new(MqttClient::new(options));
        c.connect().await.unwrap();
        let worker = c.clone();
        let publish = tokio::spawn(async move {
            worker
                .publish(
                    "t".into(),
                    vec![1],
                    if qos2 {
                        QoS::ExactlyOnce
                    } else {
                        QoS::AtLeastOnce
                    },
                    false,
                )
                .await
        });
        seen_rx.await.unwrap();
        if cancel {
            publish.abort();
            assert!(publish.await.unwrap_err().is_cancelled());
        } else {
            assert!(matches!(publish.await.unwrap(), Err(MqttError::Timeout)));
        }
        assert!(!c.is_connected());
        assert!(
            matches!(c.connect().await, Err(MqttError::Session(message)) if message.contains("outbound QoS"))
        );
        assert!(!c.connect().await.unwrap().session_present);
        c.publish("new".into(), vec![2], QoS::AtLeastOnce, false)
            .await
            .unwrap();
        peer.await.unwrap();
    }
}

#[tokio::test]
async fn uncertain_outbound_stops_automatic_resume() {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    let (observed_tx, observed_rx) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let (mut s, mut b) = accept(&l, false).await;
        assert!(matches!(read(&mut s, &mut b).await, Packet::Publish(_)));
        let mut bytes = [0; 32];
        assert_eq!(
            timeout(Duration::from_secs(5), s.read(&mut bytes))
                .await
                .unwrap()
                .unwrap(),
            0
        );
        let (s, _) = timeout(Duration::from_secs(8), accept(&l, true))
            .await
            .unwrap();
        drop(s);
        observed_tx.send(()).unwrap();
        assert!(
            timeout(Duration::from_millis(2500), l.accept())
                .await
                .is_err(),
            "terminal reconnect must not loop"
        );
    });
    let mut options = ConnectOptions::new("127.0.0.1", port, "outbound-auto", MqttVersion::V5);
    options.clean_start = false;
    options.keep_alive_secs = 0;
    options.operation_timeout_secs = 1;
    options.auto_reconnect = true;
    options.reconnect_backoff_secs = 1;
    options.reconnect_max_backoff_secs = 1;
    let c = MqttClient::new(options);
    c.connect().await.unwrap();
    assert!(matches!(
        c.publish("t".into(), vec![1], QoS::AtLeastOnce, false)
            .await,
        Err(MqttError::Timeout)
    ));
    observed_rx.await.unwrap();
    timeout(Duration::from_secs(5), async {
        while !c.last_disconnect_reason().is_some_and(|s| {
            s.starts_with("cannot resume: outbound QoS publish outcome is uncertain")
        }) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("terminal reason must be observable");
    peer.await.unwrap();
    c.disconnect().await.unwrap();
}
