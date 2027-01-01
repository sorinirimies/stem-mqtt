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
    let (unsub_processed_tx, unsub_processed_rx) = tokio::sync::oneshot::channel();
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
        timeout(Duration::from_secs(15), unsub_processed_rx)
            .await
            .expect("client must process UNSUBACK before peer closes")
            .expect("client must report UNSUBACK outcome");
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
        matches!(client.unsubscribe("protected/+".into()).await, Err(mqtt_client::MqttError::Session(message)) if message.contains("0x87")),
        "rejected UNSUBACK must be reported"
    );
    unsub_processed_tx.send(()).unwrap();
    closed_rx.await.unwrap();
    timeout(Duration::from_secs(15), peer)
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

#[tokio::test]
async fn cancelled_new_session_authentication_cannot_revive_old_qos2() {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    struct Verifier {
        calls: AtomicUsize,
        entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }
    impl mqtt_client::MqttAuthVerifier for Verifier {
        fn verify(&self, _: String, _: Option<Vec<u8>>) -> bool {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 1 {
                if let Some(tx) = self.entered.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = self.release.lock().unwrap().take() {
                    let _ = rx.recv();
                }
            }
            true
        }
    }
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
    let (attempt_tx, mut attempt_rx) = tokio::sync::mpsc::unbounded_channel::<bool>();
    let peer = tokio::spawn(async move {
        let v = MqttVersion::V5;
        let auth_ack = |present| {
            Packet::ConnAck(ConnAckPacket {
                session_present: present,
                reason_code: ConnectReasonCode::SUCCESS,
                properties: Properties::with_auth("X", None),
            })
        };
        let (mut s, _) = l.accept().await.unwrap();
        let mut b = BytesMut::new();
        assert!(matches!(recv(&mut s, &mut b, v).await, Packet::Connect(_)));
        send(&mut s, v, auth_ack(false)).await;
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
        let (mut s, _) = l.accept().await.unwrap();
        let mut b = BytesMut::new();
        assert!(matches!(recv(&mut s, &mut b, v).await, Packet::Connect(_)));
        send(&mut s, v, auth_ack(false)).await;
        let _ = s.read_buf(&mut b).await;
        drop(s);
        // A resumed CONNACK is refused before final verification, even while
        // the cancelled verifier still owns its blocking-callback permit.
        let (mut s, _) = l.accept().await.unwrap();
        let mut b = BytesMut::new();
        assert!(matches!(recv(&mut s, &mut b, v).await, Packet::Connect(_)));
        send(&mut s, v, auth_ack(true)).await;
        assert!(attempt_rx.recv().await.unwrap());
        drop(s);

        // A fresh-session attempt can still encounter the retained permit.
        // Retry only that specific error, and acknowledge each attempt before
        // accepting the next one so broker and client cannot drift apart.
        for _ in 0..100 {
            let (mut s, _) = timeout(Duration::from_secs(5), l.accept())
                .await
                .expect("expected fresh-session attempt")
                .unwrap();
            let mut b = BytesMut::new();
            assert!(matches!(recv(&mut s, &mut b, v).await, Packet::Connect(_)));
            send(&mut s, v, auth_ack(false)).await;
            if !timeout(Duration::from_secs(5), attempt_rx.recv())
                .await
                .expect("client must report the authentication outcome")
                .expect("client outcome channel must remain open")
            {
                continue;
            }
            send(&mut s, v, Packet::PubRel(SimpleAck::success(7))).await;
            assert!(matches!(recv(&mut s, &mut b, v).await, Packet::PubComp(_)));
            return;
        }
        panic!("callback slot did not become available");
    });
    let mut options =
        ConnectOptions::new("127.0.0.1", port, "auth-cancel-session", MqttVersion::V5);
    options.clean_start = false;
    options.auth_method = Some("X".into());
    let client = Arc::new(MqttClient::new(options));
    client.enable_message_queue(8);
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    client.set_auth_verifier(Arc::new(Verifier {
        calls: AtomicUsize::new(0),
        entered: Mutex::new(Some(entered_tx)),
        release: Mutex::new(Some(release_rx)),
    }));
    client.connect().await.unwrap();
    closed_rx.await.unwrap();
    timeout(Duration::from_secs(3), async {
        while client.is_connected() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let c = client.clone();
    let second = tokio::spawn(async move { c.connect().await });
    timeout(Duration::from_secs(3), entered_rx)
        .await
        .unwrap()
        .unwrap();
    client.disconnect().await.unwrap();
    assert!(second.await.unwrap().is_err());
    assert!(matches!(
        client.connect().await,
        Err(mqtt_client::MqttError::Session(message)) if message.contains("uncertain")
    ));
    attempt_tx.send(true).unwrap();
    assert!(matches!(
        client.connect().await,
        Err(mqtt_client::MqttError::ConnectionRefused(message))
            if message.contains("previous authentication callback is still running")
    ));
    attempt_tx.send(false).unwrap();
    release_tx.send(()).unwrap();
    timeout(Duration::from_secs(5), async {
        loop {
            match client.connect().await {
                Ok(result) => {
                    assert!(!result.session_present);
                    attempt_tx.send(true).unwrap();
                    break;
                }
                Err(mqtt_client::MqttError::ConnectionRefused(message))
                    if message.contains("previous authentication callback is still running") =>
                {
                    attempt_tx.send(false).unwrap();
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(error) => panic!("unexpected fresh-session failure: {error}"),
            }
        }
    })
    .await
    .expect("callback slot must eventually become available");
    peer.await.unwrap();
    assert!(
        client.next_message(100).await.is_none(),
        "a newly created broker session must not resurrect an old payload"
    );
}

#[tokio::test]
async fn rejected_connack_preserves_held_qos2_for_resumed_session() {
    rejected_connack_case(MqttVersion::V311).await;
    rejected_connack_case(MqttVersion::V5).await;
}

async fn rejected_connack_case(v: MqttVersion) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let (mut s, mut b) = handshake(&l, v, false).await;
        send(
            &mut s,
            v,
            Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::ExactlyOnce,
                retain: false,
                topic: "persist".into(),
                packet_id: Some(19),
                payload: Bytes::from_static(b"keep"),
                properties: Properties::new(),
            }),
        )
        .await;
        assert!(matches!(recv(&mut s, &mut b, v).await, Packet::PubRec(a) if a.packet_id == 19));
        drop(s);
        let _ = closed_tx.send(());
        let (mut s, _) = l.accept().await.unwrap();
        let mut b = BytesMut::new();
        assert!(matches!(recv(&mut s, &mut b, v).await, Packet::Connect(_)));
        send(
            &mut s,
            v,
            Packet::ConnAck(ConnAckPacket {
                session_present: false,
                reason_code: ConnectReasonCode::NOT_AUTHORIZED,
                properties: Properties::new(),
            }),
        )
        .await;
        drop(s);
        let (mut s, mut b) = handshake(&l, v, true).await;
        for _ in 0..2 {
            send(&mut s, v, Packet::PubRel(SimpleAck::success(19))).await;
            assert!(
                matches!(recv(&mut s, &mut b, v).await, Packet::PubComp(a) if a.packet_id == 19)
            );
        }
    });
    let mut options = ConnectOptions::new("127.0.0.1", port, "rejected-qos2", v);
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
    assert!(matches!(
        client.connect().await,
        Err(mqtt_client::MqttError::ConnectionRefused(_))
    ));
    assert!(client.connect().await.unwrap().session_present);
    let message = client
        .next_message(2000)
        .await
        .expect("rejected CONNACK cannot erase the prior broker session");
    assert_eq!(message.payload, b"keep");
    peer.await.unwrap();
    assert!(client.next_message(50).await.is_none());
}

#[tokio::test]
async fn ambiguous_connect_refuses_resume_until_new_session_is_confirmed() {
    ambiguous_connect_case(MqttVersion::V311).await;
    ambiguous_connect_case(MqttVersion::V5).await;
}

async fn ambiguous_connect_case(v: MqttVersion) {
    use std::sync::Arc;
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
    let (second_tx, second_rx) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let (mut s, mut b) = handshake(&l, v, false).await;
        send(
            &mut s,
            v,
            Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::ExactlyOnce,
                retain: false,
                topic: "old".into(),
                packet_id: Some(23),
                payload: Bytes::from_static(b"old-data"),
                properties: Properties::new(),
            }),
        )
        .await;
        assert!(matches!(recv(&mut s, &mut b, v).await, Packet::PubRec(_)));
        drop(s);
        let _ = closed_tx.send(());
        let (mut s, _) = l.accept().await.unwrap();
        let mut b = BytesMut::new();
        assert!(matches!(recv(&mut s, &mut b, v).await, Packet::Connect(_)));
        let _ = second_tx.send(());
        let n = timeout(Duration::from_secs(5), s.read_buf(&mut b))
            .await
            .expect("cancelled CONNECT must close its socket")
            .expect("read from cancelled CONNECT");
        assert_eq!(n, 0);
        drop(s);
        let (s, _) = handshake(&l, v, true).await;
        drop(s);
        let (mut s, mut b) = handshake(&l, v, false).await;
        send(&mut s, v, Packet::PubRel(SimpleAck::success(23))).await;
        assert!(matches!(recv(&mut s, &mut b, v).await, Packet::PubComp(a) if a.packet_id == 23));
    });
    let mut options = ConnectOptions::new("127.0.0.1", port, "ambiguous-qos2", v);
    options.clean_start = false;
    let client = Arc::new(MqttClient::new(options));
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
    let c = client.clone();
    let second = tokio::spawn(async move { c.connect().await });
    timeout(Duration::from_secs(3), second_rx)
        .await
        .unwrap()
        .unwrap();
    second.abort();
    assert!(second.await.unwrap_err().is_cancelled());
    let error = client
        .connect()
        .await
        .expect_err("uncertain held QoS2 must not silently resume");
    assert!(
        matches!(error, mqtt_client::MqttError::Session(_)),
        "{error}"
    );
    assert!(!client.is_connected());
    assert!(!client.connect().await.unwrap().session_present);
    peer.await.unwrap();
    assert!(client.next_message(50).await.is_none());
}

#[tokio::test]
async fn uncertain_auto_resume_stops_and_manual_fresh_recovery_restarts_supervisor() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    struct Exchange {
        calls: Arc<AtomicUsize>,
    }
    struct Observer(tokio::sync::mpsc::UnboundedSender<String>);
    impl mqtt_client::MqttMessageListener for Observer {
        fn on_message(&self, _: mqtt_client::MqttMessage) {}
        fn on_disconnected(&self, reason: String) {
            let _ = self.0.send(reason);
        }
    }
    impl mqtt_client::MqttAuthExchange for Exchange {
        fn initial(&self, _: String) -> Option<mqtt_client::MqttAuthData> {
            Some(mqtt_client::MqttAuthData { data: None })
        }
        fn respond(&self, _: String, _: Option<Vec<u8>>) -> Option<mqtt_client::MqttAuthData> {
            None
        }
        fn verify(&self, _: String, _: Option<Vec<u8>>) -> bool {
            self.calls.fetch_add(1, Ordering::SeqCst) != 1
        }
    }
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    let (terminal_tx, terminal_rx) = tokio::sync::oneshot::channel();
    let (quiet_tx, quiet_rx) = tokio::sync::oneshot::channel();
    let (recovered_tx, recovered_rx) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let v = MqttVersion::V5;
        let accept = |present| {
            Packet::ConnAck(ConnAckPacket {
                session_present: present,
                reason_code: ConnectReasonCode::SUCCESS,
                properties: Properties::with_auth("X", None),
            })
        };
        let (mut s, _) = l.accept().await.unwrap();
        let mut b = BytesMut::new();
        assert!(matches!(recv(&mut s, &mut b, v).await, Packet::Connect(_)));
        send(&mut s, v, accept(false)).await;
        send(
            &mut s,
            v,
            Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::ExactlyOnce,
                retain: false,
                topic: "held".into(),
                packet_id: Some(31),
                payload: Bytes::from_static(b"held"),
                properties: Properties::new(),
            }),
        )
        .await;
        assert!(matches!(recv(&mut s, &mut b, v).await, Packet::PubRec(_)));
        drop(s);
        // A claimed fresh session fails final verification and must retain the payload as uncertain.
        let (mut s, _) = timeout(Duration::from_secs(15), l.accept())
            .await
            .unwrap()
            .unwrap();
        let mut b = BytesMut::new();
        assert!(matches!(recv(&mut s, &mut b, v).await, Packet::Connect(_)));
        send(&mut s, v, accept(false)).await;
        drop(s);
        let (mut s, _) = timeout(Duration::from_secs(15), l.accept())
            .await
            .unwrap()
            .unwrap();
        let mut b = BytesMut::new();
        assert!(matches!(recv(&mut s, &mut b, v).await, Packet::Connect(_)));
        send(&mut s, v, accept(true)).await;
        drop(s);
        terminal_tx.send(()).unwrap();
        assert!(
            timeout(Duration::from_millis(2500), l.accept())
                .await
                .is_err(),
            "terminal supervisor retried CONNECT"
        );
        quiet_tx.send(()).unwrap();
        let (mut s, _) = timeout(Duration::from_secs(15), l.accept())
            .await
            .unwrap()
            .unwrap();
        let mut b = BytesMut::new();
        assert!(matches!(recv(&mut s, &mut b, v).await, Packet::Connect(_)));
        send(&mut s, v, accept(false)).await;
        recovered_rx.await.unwrap();
        drop(s);
        // A later loss must be supervised after explicit recovery.
        let (mut s, _) = timeout(Duration::from_secs(15), l.accept())
            .await
            .expect("supervisor did not restart")
            .unwrap();
        let mut b = BytesMut::new();
        assert!(matches!(recv(&mut s, &mut b, v).await, Packet::Connect(_)));
        send(&mut s, v, accept(true)).await;
    });
    let mut options = ConnectOptions::new("127.0.0.1", port, "terminal-qos2", MqttVersion::V5);
    options.clean_start = false;
    options.auto_reconnect = true;
    options.reconnect_backoff_secs = 1;
    options.reconnect_max_backoff_secs = 1;
    options.auth_method = Some("X".into());
    let client = MqttClient::new(options);
    let (events_tx, mut events_rx) = tokio::sync::mpsc::unbounded_channel();
    client.set_message_listener(Arc::new(Observer(events_tx)));
    client.set_auth_exchange(Arc::new(Exchange {
        calls: Arc::new(AtomicUsize::new(0)),
    }));
    client.connect().await.unwrap();
    timeout(Duration::from_secs(30), terminal_rx)
        .await
        .unwrap()
        .unwrap();
    timeout(Duration::from_secs(10), async {
        loop {
            if client
                .last_disconnect_reason()
                .is_some_and(|s| s.contains("inbound QoS 2 session state is uncertain"))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("terminal reason must be observable");
    timeout(Duration::from_secs(10), async {
        while let Some(reason) = events_rx.recv().await {
            if reason.contains("inbound QoS 2 session state is uncertain") {
                return;
            }
        }
        panic!("disconnect callback channel closed");
    })
    .await
    .expect("terminal disconnect callback must be delivered");
    quiet_rx.await.unwrap();
    assert!(!client.connect().await.unwrap().session_present);
    recovered_tx.send(()).unwrap();
    peer.await.unwrap();
    client.disconnect().await.unwrap();
}

#[tokio::test]
async fn unverified_fresh_connack_cannot_erase_held_message() {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let v = MqttVersion::V5;
        let (mut s, mut b) = handshake(&l, v, false).await;
        send(
            &mut s,
            v,
            Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::ExactlyOnce,
                retain: false,
                topic: "held".into(),
                packet_id: Some(33),
                payload: Bytes::from_static(b"held"),
                properties: Properties::new(),
            }),
        )
        .await;
        assert!(matches!(recv(&mut s, &mut b, v).await, Packet::PubRec(_)));
        drop(s);
        closed_tx.send(()).unwrap();
        let (mut s, _) = l.accept().await.unwrap();
        let mut b = BytesMut::new();
        assert!(matches!(recv(&mut s, &mut b, v).await, Packet::Connect(_)));
        send(
            &mut s,
            v,
            Packet::ConnAck(ConnAckPacket {
                session_present: false,
                reason_code: ConnectReasonCode::SUCCESS,
                properties: Properties::with_auth("unexpected", None),
            }),
        )
        .await;
        drop(s);
        let (s, _) = handshake(&l, v, true).await;
        drop(s);
        let (mut s, mut b) = handshake(&l, v, false).await;
        send(&mut s, v, Packet::PubRel(SimpleAck::success(33))).await;
        assert!(matches!(recv(&mut s, &mut b, v).await, Packet::PubComp(a) if a.packet_id == 33));
    });
    let mut options = ConnectOptions::new("127.0.0.1", port, "bad-auth-qos2", MqttVersion::V5);
    options.clean_start = false;
    let client = MqttClient::new(options);
    client.enable_message_queue(8);
    client.connect().await.unwrap();
    closed_rx.await.unwrap();
    timeout(Duration::from_secs(5), async {
        while client.is_connected() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        client.connect().await,
        Err(mqtt_client::MqttError::MalformedPacket(_))
    ));
    assert!(
        matches!(client.connect().await, Err(mqtt_client::MqttError::Session(message)) if message.contains("uncertain"))
    );
    assert!(!client.connect().await.unwrap().session_present);
    peer.await.unwrap();
    assert!(client.next_message(50).await.is_none());
}

#[tokio::test(start_paused = true)]
async fn manual_uncertain_resume_stops_sleeping_supervisor() {
    // Keep virtual time frozen while socket and supervisor tasks run; advance
    // it explicitly only after both manual attempts finish.
    let clock_guard = tokio::spawn(async {
        loop {
            tokio::task::yield_now().await;
        }
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
    let (inspect_tx, inspect_rx) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let v = MqttVersion::V311;
        let (mut socket, mut buffer) = handshake(&listener, v, false).await;
        send(
            &mut socket,
            v,
            Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::ExactlyOnce,
                retain: false,
                topic: "held".into(),
                packet_id: Some(51),
                payload: Bytes::from_static(b"held"),
                properties: Properties::new(),
            }),
        )
        .await;
        assert!(matches!(
            recv(&mut socket, &mut buffer, v).await,
            Packet::PubRec(_)
        ));
        drop(socket);
        closed_tx.send(()).unwrap();
        // First manual attempt reaches the broker but gets no CONNACK.
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buffer = BytesMut::new();
        assert!(matches!(
            recv(&mut socket, &mut buffer, v).await,
            Packet::Connect(_)
        ));
        drop(socket);
        // Second manual attempt receives a resumed session and is refused.
        let (socket, _) = handshake(&listener, v, true).await;
        drop(socket);
        inspect_rx.await.unwrap();
        assert!(
            timeout(Duration::from_secs(1), listener.accept())
                .await
                .is_err(),
            "sleeping supervisor issued an unsolicited CONNECT after manual refusal"
        );
    });
    let mut options = ConnectOptions::new("127.0.0.1", port, "manual-terminal", MqttVersion::V311);
    options.clean_start = false;
    options.auto_reconnect = true;
    options.reconnect_backoff_secs = 2;
    options.reconnect_max_backoff_secs = 2;
    let client = MqttClient::new(options);
    client.connect().await.unwrap();
    closed_rx.await.unwrap();
    while client.is_connected() {
        tokio::task::yield_now().await;
    }
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    tokio::time::advance(Duration::from_millis(250)).await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert!(
        client.connect().await.is_err(),
        "ambiguous manual attempt must fail"
    );
    assert!(
        matches!(client.connect().await, Err(mqtt_client::MqttError::Session(message)) if message.contains("uncertain"))
    );
    tokio::time::advance(Duration::from_secs(5)).await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    inspect_tx.send(()).unwrap();
    tokio::time::resume();
    clock_guard.abort();
    peer.await.unwrap();
    client.disconnect().await.unwrap();
}
