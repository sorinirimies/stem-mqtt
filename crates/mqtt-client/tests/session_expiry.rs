//! Explicit MQTT 5 Session Expiry Interval on CONNECT and reconnect.
#![allow(clippy::unwrap_used)]
use bytes::BytesMut;
use mqtt_client::protocol::{
    connect::{ConnAckPacket, ConnectReasonCode},
    packet::{DisconnectPacket, Packet},
    properties::{Properties, Property},
};
use mqtt_client::{
    ConnectOptions, MqttClient, MqttError, MqttMessage, MqttMessageListener, MqttVersion,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::{Duration, timeout},
};

async fn capture(expiry: Option<u32>, clean: bool) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    let peer = tokio::spawn(async move {
        let (mut s, _) = l.accept().await.unwrap();
        let mut b = BytesMut::new();
        let packet = timeout(Duration::from_secs(5), async {
            loop {
                if let Some(p) = Packet::decode(&mut b, MqttVersion::V5).unwrap() {
                    break p;
                }
                assert!(s.read_buf(&mut b).await.unwrap() > 0)
            }
        })
        .await
        .unwrap();
        let Packet::Connect(c) = packet else {
            panic!("expected CONNECT")
        };
        assert_eq!(c.clean_start, clean);
        let got: Vec<_> = c
            .properties
            .0
            .iter()
            .filter_map(|p| {
                if let Property::SessionExpiryInterval(v) = p {
                    Some(*v)
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(got, expiry.into_iter().collect::<Vec<_>>());
        s.write_all(
            &Packet::ConnAck(ConnAckPacket {
                session_present: false,
                reason_code: ConnectReasonCode::SUCCESS,
                properties: Properties::new(),
            })
            .encode(MqttVersion::V5)
            .unwrap(),
        )
        .await
        .unwrap();
    });
    let mut options = ConnectOptions::new("127.0.0.1", port, "expiry", MqttVersion::V5);
    options.clean_start = clean;
    let c = MqttClient::new(options);
    c.set_session_expiry_interval(expiry).unwrap();
    c.connect().await.unwrap();
    assert!(matches!(
        c.set_session_expiry_interval(Some(7)),
        Err(MqttError::Session(_))
    ));
    peer.await.unwrap();
}
#[tokio::test]
async fn mqtt5_expiry_is_explicit_and_default_is_ephemeral() {
    capture(None, true).await;
    capture(None, false).await;
    capture(Some(0), true).await;
    capture(Some(60), false).await;
    capture(Some(u32::MAX), false).await;
}
#[test]
fn mqtt311_expiry_is_rejected_without_connecting() {
    let c = MqttClient::new(ConnectOptions::new(
        "127.0.0.1",
        1,
        "v311",
        MqttVersion::V311,
    ));
    assert!(matches!(
        c.set_session_expiry_interval(Some(1)),
        Err(MqttError::Protocol(_))
    ));
    c.set_session_expiry_interval(None).unwrap();
}

/// Answer one MQTT 5 CONNECT and report the expiry values it carried.
async fn expiry_peer() -> (u16, tokio::task::JoinHandle<Vec<u32>>) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    let peer = tokio::spawn(async move {
        let (mut s, _) = l.accept().await.unwrap();
        let mut b = BytesMut::new();
        let packet = timeout(Duration::from_secs(5), async {
            loop {
                if let Some(p) = Packet::decode(&mut b, MqttVersion::V5).unwrap() {
                    break p;
                }
                assert!(s.read_buf(&mut b).await.unwrap() > 0)
            }
        })
        .await
        .unwrap();
        let Packet::Connect(c) = packet else {
            panic!("expected CONNECT")
        };
        let wire: Vec<_> = c
            .properties
            .0
            .iter()
            .filter_map(|p| {
                if let Property::SessionExpiryInterval(v) = p {
                    Some(*v)
                } else {
                    None
                }
            })
            .collect();
        s.write_all(
            &Packet::ConnAck(ConnAckPacket {
                session_present: false,
                reason_code: ConnectReasonCode::SUCCESS,
                properties: Properties::new(),
            })
            .encode(MqttVersion::V5)
            .unwrap(),
        )
        .await
        .unwrap();
        wire
    });
    (port, peer)
}

/// The first CONNECT admission and the interval setter share one gate: the
/// value is either applied before the CONNECT bytes exist, or refused. Both
/// orderings are driven on this task rather than on two worker threads waking
/// each other, so the result does not depend on thread scheduling.
#[tokio::test]
async fn setter_racing_first_connect_is_atomic_with_the_wire_snapshot() {
    let race_timeout = Duration::from_secs(20);

    // The setter wins the gate: the frozen value is what reaches the wire.
    let (port, peer) = expiry_peer().await;
    let c = MqttClient::new(ConnectOptions::new(
        "127.0.0.1",
        port,
        "expiry-race",
        MqttVersion::V5,
    ));
    let ((), connected) = timeout(race_timeout, async {
        tokio::join!(
            async { c.set_session_expiry_interval(Some(17)).unwrap() },
            c.connect()
        )
    })
    .await
    .expect("setter-first attempt did not finish");
    connected.unwrap();
    assert_eq!(peer.await.unwrap(), vec![17]);

    // Admission wins the gate: the attempt is already frozen when the setter
    // runs, so it is refused and the wire must not carry its value.
    let (port, peer) = expiry_peer().await;
    let c = MqttClient::new(ConnectOptions::new(
        "127.0.0.1",
        port,
        "expiry-race",
        MqttVersion::V5,
    ));
    let (connected, refused) = timeout(race_timeout, async {
        tokio::join!(c.connect(), async {
            c.set_session_expiry_interval(Some(17))
        })
    })
    .await
    .expect("connect-first attempt did not finish");
    connected.unwrap();
    assert!(matches!(refused, Err(MqttError::Session(_))), "{refused:?}");
    assert!(peer.await.unwrap().is_empty());
}

#[tokio::test]
async fn reconnect_reuses_the_configured_expiry_property() {
    /// Records the disconnect the client actually processed, so the test does
    /// not infer connection loss from a peer EOF it may never observe.
    struct Observer(tokio::sync::mpsc::UnboundedSender<String>);
    impl MqttMessageListener for Observer {
        fn on_message(&self, _: MqttMessage) {}
        fn on_disconnected(&self, reason: String) {
            let _ = self.0.send(reason);
        }
    }

    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    let (close_tx, close_rx) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let mut close_rx = Some(close_rx);
        for present in [false, true] {
            let (mut s, _) = l.accept().await.unwrap();
            let mut b = BytesMut::new();
            let packet = timeout(Duration::from_secs(5), async {
                loop {
                    if let Some(p) = Packet::decode(&mut b, MqttVersion::V5).unwrap() {
                        break p;
                    }
                    assert!(s.read_buf(&mut b).await.unwrap() > 0)
                }
            })
            .await
            .unwrap();
            let Packet::Connect(c) = packet else {
                panic!("expected CONNECT")
            };
            assert!(!c.clean_start);
            assert_eq!(
                c.properties
                    .0
                    .iter()
                    .filter_map(|p| if let Property::SessionExpiryInterval(v) = p {
                        Some(*v)
                    } else {
                        None
                    })
                    .collect::<Vec<_>>(),
                vec![60]
            );
            s.write_all(
                &Packet::ConnAck(ConnAckPacket {
                    session_present: present,
                    reason_code: ConnectReasonCode::SUCCESS,
                    properties: Properties::new(),
                })
                .encode(MqttVersion::V5)
                .unwrap(),
            )
            .await
            .unwrap();
            if !present {
                // End the first connection with an explicit MQTT 5 server
                // DISCONNECT instead of relying on the client to notice a
                // socket EOF, and keep the socket open until the client has
                // processed the packet.
                s.write_all(
                    &Packet::Disconnect(DisconnectPacket {
                        reason_code: 0x8E,
                        properties: Properties::new(),
                    })
                    .encode(MqttVersion::V5)
                    .unwrap(),
                )
                .await
                .unwrap();
                close_rx.take().unwrap().await.unwrap();
                drop(s);
            }
        }
    });
    let mut options = ConnectOptions::new("127.0.0.1", port, "expiry-reconnect", MqttVersion::V5);
    options.clean_start = false;
    let c = MqttClient::new(options);
    let (disconnected_tx, mut disconnected_rx) = tokio::sync::mpsc::unbounded_channel();
    c.set_message_listener(std::sync::Arc::new(Observer(disconnected_tx)));
    c.set_session_expiry_interval(Some(60)).unwrap();
    assert!(!c.connect().await.unwrap().session_present);
    let reason = timeout(Duration::from_secs(5), disconnected_rx.recv())
        .await
        .unwrap()
        .expect("client must report the server DISCONNECT");
    assert!(reason.contains("server disconnected"), "{reason}");
    assert!(!c.is_connected());
    let _ = close_tx.send(());
    assert!(matches!(
        c.set_session_expiry_interval(Some(10)),
        Err(MqttError::Session(_))
    ));
    assert!(c.connect().await.unwrap().session_present);
    peer.await.unwrap();
}
