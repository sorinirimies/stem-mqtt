//! Auto-reconnect: when `ConnectOptions::auto_reconnect` is set,
//! `MqttClient` must notice a dropped connection and reconnect on its own,
//! replaying whatever it was subscribed to. Exercised against a minimal
//! fake broker (not the real `mqtt-broker`) that deliberately drops the
//! connection once, so the test controls exactly when the "network loss"
//! happens.

#![allow(clippy::unwrap_used)] // Test harness: a failed setup step should panic.
use bytes::BytesMut;
use mqtt_client::protocol::connect::ConnAckPacket;
use mqtt_client::protocol::packet::Packet;
use mqtt_client::protocol::properties::Properties;
use mqtt_client::protocol::subscribe::SubAckPacket;
use mqtt_client::{ConnectOptions, MqttClient, MqttVersion, QoS};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Duration, timeout};

async fn read_packet(stream: &mut TcpStream, buf: &mut BytesMut) -> Packet {
    timeout(Duration::from_secs(5), async {
        loop {
            if let Some(packet) =
                Packet::decode(buf, MqttVersion::V5).expect("packet should decode")
            {
                return packet;
            }
            let n = stream.read_buf(buf).await.expect("read should succeed");
            assert!(n > 0, "connection closed unexpectedly");
        }
    })
    .await
    .expect("timed out waiting for a packet")
}

async fn send_packet(stream: &mut TcpStream, packet: Packet) {
    let bytes = packet
        .encode(MqttVersion::V5)
        .expect("packet should encode");
    stream
        .write_all(&bytes)
        .await
        .expect("write should succeed");
}

async fn accept_and_handshake(listener: &TcpListener) -> TcpStream {
    let (mut stream, _peer) = listener.accept().await.unwrap();
    let mut buf = BytesMut::with_capacity(1024);
    match read_packet(&mut stream, &mut buf).await {
        Packet::Connect(_) => {}
        other => panic!("expected CONNECT, got {other:?}"),
    }
    send_packet(
        &mut stream,
        Packet::ConnAck(ConnAckPacket {
            session_present: false,
            reason_code: mqtt_client::protocol::connect::ConnectReasonCode::SUCCESS,
            properties: Properties::new(),
        }),
    )
    .await;
    stream
}

#[tokio::test]
async fn client_auto_reconnects_and_replays_subscriptions() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let fake_broker = tokio::spawn(async move {
        // ── First connection: handshake, one SUBSCRIBE, then drop ──────
        let mut stream = accept_and_handshake(&listener).await;
        let mut buf = BytesMut::with_capacity(1024);
        let first_subscribe = match read_packet(&mut stream, &mut buf).await {
            Packet::Subscribe(p) => p,
            other => panic!("expected SUBSCRIBE, got {other:?}"),
        };
        send_packet(
            &mut stream,
            Packet::SubAck(SubAckPacket {
                packet_id: first_subscribe.packet_id,
                reason_codes: vec![mqtt_client::protocol::subscribe::SubAckReasonCode::granted(
                    first_subscribe.filters[0].qos,
                )],
                properties: Properties::new(),
            }),
        )
        .await;
        // Simulate a network drop: just close the socket.
        drop(stream);

        // ── Second connection: the client's own auto-reconnect ─────────
        let mut stream = accept_and_handshake(&listener).await;
        let mut buf = BytesMut::with_capacity(1024);
        let replayed_subscribe = match read_packet(&mut stream, &mut buf).await {
            Packet::Subscribe(p) => p,
            other => panic!("expected a replayed SUBSCRIBE, got {other:?}"),
        };
        assert_eq!(
            replayed_subscribe.filters[0].topic_filter, first_subscribe.filters[0].topic_filter,
            "the reconnect must replay the same topic filter the client was subscribed to"
        );
        send_packet(
            &mut stream,
            Packet::SubAck(SubAckPacket {
                packet_id: replayed_subscribe.packet_id,
                reason_codes: vec![mqtt_client::protocol::subscribe::SubAckReasonCode::granted(
                    replayed_subscribe.filters[0].qos,
                )],
                properties: Properties::new(),
            }),
        )
        .await;

        // Keep the second connection open long enough for the test to
        // observe `is_connected() == true` before this task (and the
        // listener/stream it owns) is dropped.
        tokio::time::sleep(Duration::from_millis(500)).await;
    });

    let mut options = ConnectOptions::new(
        "127.0.0.1",
        port,
        "auto-reconnect-test-client",
        MqttVersion::V5,
    );
    options.auto_reconnect = true;
    options.reconnect_backoff_secs = 1;
    options.reconnect_max_backoff_secs = 1;
    let client = MqttClient::new(options);
    client.connect().await.unwrap();
    client
        .subscribe("t/reconnect".into(), QoS::AtLeastOnce)
        .await
        .unwrap();

    // The fake broker drops the connection right after acking the
    // subscribe; give the client's read loop a moment to notice, then
    // wait past the 1s reconnect backoff for it to reconnect and replay.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !client.is_connected(),
        "the client should have noticed the dropped connection by now"
    );

    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(
        client.is_connected(),
        "the client should have auto-reconnected by now"
    );

    fake_broker.await.unwrap();
}

/// How the fake broker treats the replayed SUBSCRIBE after a reconnect.
enum ReplayReply {
    /// Answer with an ack of the wrong type: the client logs it and carries on.
    WrongAck,
    /// Hang up mid-replay: the client abandons the replay.
    Hangup,
}

async fn replay_scenario(reply: ReplayReply) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let broker = tokio::spawn(async move {
        // First connection: ack two subscriptions, then drop.
        let mut stream = accept_and_handshake(&listener).await;
        let mut buf = BytesMut::new();
        for _ in 0..2 {
            let Packet::Subscribe(p) = read_packet(&mut stream, &mut buf).await else {
                panic!("expected SUBSCRIBE");
            };
            send_packet(
                &mut stream,
                Packet::SubAck(SubAckPacket {
                    packet_id: p.packet_id,
                    reason_codes: vec![
                        mqtt_client::protocol::subscribe::SubAckReasonCode::granted(
                            p.filters[0].qos,
                        ),
                    ],
                    properties: Properties::new(),
                }),
            )
            .await;
        }
        drop(stream);

        // Second connection: misbehave while the client replays.
        let mut stream = accept_and_handshake(&listener).await;
        let mut buf = BytesMut::new();
        let Packet::Subscribe(p) = read_packet(&mut stream, &mut buf).await else {
            panic!("expected replayed SUBSCRIBE");
        };
        match reply {
            ReplayReply::WrongAck => {
                send_packet(
                    &mut stream,
                    Packet::PubAck(mqtt_client::protocol::ack::SimpleAck::success(p.packet_id)),
                )
                .await;
                // The client carries on with the second filter.
                assert!(matches!(
                    read_packet(&mut stream, &mut buf).await,
                    Packet::Subscribe(_)
                ));
            }
            ReplayReply::Hangup => drop(stream),
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    });

    let mut options = ConnectOptions::new("127.0.0.1", port, "replay", MqttVersion::V5);
    options.auto_reconnect = true;
    options.reconnect_backoff_secs = 1;
    options.reconnect_max_backoff_secs = 1;
    let client = MqttClient::new(options);
    client.connect().await.unwrap();
    client
        .subscribe("t/a".into(), QoS::AtMostOnce)
        .await
        .unwrap();
    client
        .subscribe("t/b".into(), QoS::AtMostOnce)
        .await
        .unwrap();

    timeout(Duration::from_secs(10), broker)
        .await
        .expect("broker script must finish")
        .expect("broker script must not panic");
    client.disconnect().await.unwrap();
}

#[tokio::test]
async fn replay_continues_past_a_wrongly_acked_subscription() {
    replay_scenario(ReplayReply::WrongAck).await;
}

#[tokio::test]
async fn replay_is_abandoned_when_the_connection_drops_again() {
    replay_scenario(ReplayReply::Hangup).await;
}

#[tokio::test]
async fn enhanced_auth_revalidates_server_final_on_reconnect() {
    use bytes::Bytes;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Exchange {
        initial_calls: Arc<AtomicUsize>,
        verify_calls: Arc<AtomicUsize>,
    }
    impl mqtt_client::MqttAuthExchange for Exchange {
        fn initial(&self, _: String) -> Option<mqtt_client::MqttAuthData> {
            let nonce = self.initial_calls.fetch_add(1, Ordering::SeqCst) + 1;
            Some(mqtt_client::MqttAuthData {
                data: Some(vec![nonce as u8]),
            })
        }
        fn respond(&self, _: String, _: Option<Vec<u8>>) -> Option<mqtt_client::MqttAuthData> {
            None
        }
        fn verify(&self, method: String, data: Option<Vec<u8>>) -> bool {
            self.verify_calls.fetch_add(1, Ordering::SeqCst);
            method == "X" && data.as_deref() == Some(b"good")
        }
    }
    struct Factory {
        initial_calls: Arc<AtomicUsize>,
        verify_calls: Arc<AtomicUsize>,
        creates: Arc<AtomicUsize>,
    }
    impl mqtt_client::MqttAuthExchangeFactory for Factory {
        fn create(&self, _: String) -> Option<Arc<dyn mqtt_client::MqttAuthExchange>> {
            self.creates.fetch_add(1, Ordering::SeqCst);
            Some(Arc::new(Exchange {
                initial_calls: self.initial_calls.clone(),
                verify_calls: self.verify_calls.clone(),
            }))
        }
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (drop_tx, mut drop_rx) = tokio::sync::oneshot::channel();
    let (drop_second_tx, mut drop_second_rx) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        for (i, data) in [b"good".as_slice(), b"good".as_slice(), b"bad".as_slice()]
            .into_iter()
            .enumerate()
        {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::new();
            let Packet::Connect(connect) = read_packet(&mut stream, &mut buf).await else {
                panic!("expected CONNECT")
            };
            assert_eq!(
                connect.properties.auth_data().map(|d| d.as_ref()),
                Some(&[(i + 1) as u8][..])
            );
            send_packet(
                &mut stream,
                Packet::ConnAck(ConnAckPacket {
                    session_present: false,
                    reason_code: mqtt_client::protocol::connect::ConnectReasonCode::SUCCESS,
                    properties: Properties::with_auth("X", Some(Bytes::copy_from_slice(data))),
                }),
            )
            .await;
            match i {
                0 => {
                    let _ = (&mut drop_rx).await;
                }
                1 => {
                    let _ = (&mut drop_second_rx).await;
                }
                _ => {}
            }
        }
    });
    let mut options = ConnectOptions::new("127.0.0.1", port, "reauth", MqttVersion::V5);
    options.auto_reconnect = true;
    options.reconnect_backoff_secs = 1;
    options.reconnect_max_backoff_secs = 1;
    options.auth_method = Some("X".into());
    let calls = Arc::new(AtomicUsize::new(0));
    let initials = Arc::new(AtomicUsize::new(0));
    let creates = Arc::new(AtomicUsize::new(0));
    let client = MqttClient::new(options);
    client.set_auth_exchange_factory(Arc::new(Factory {
        initial_calls: initials.clone(),
        verify_calls: calls.clone(),
        creates: creates.clone(),
    }));
    client.connect().await.unwrap();
    assert!(client.is_connected());
    drop_tx.send(()).unwrap();
    timeout(Duration::from_secs(5), async {
        while calls.load(Ordering::SeqCst) < 2 || !client.is_connected() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("reconnect should verify again and connect");
    drop_second_tx.send(()).unwrap();
    timeout(Duration::from_secs(5), async {
        while calls.load(Ordering::SeqCst) < 3 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("third attempt must be verified");
    // Rejected server-final must never produce an accessible third session.
    assert!(!client.is_connected());
    assert_eq!(initials.load(Ordering::SeqCst), 3);
    assert_eq!(creates.load(Ordering::SeqCst), 3);
    client.disconnect().await.unwrap();
    peer.await.unwrap();
}

#[tokio::test]
async fn enhanced_auth_auto_reconnect_rejects_static_initial_data() {
    use std::sync::Arc;
    struct Verify;
    impl mqtt_client::MqttAuthVerifier for Verify {
        fn verify(&self, _: String, _: Option<Vec<u8>>) -> bool {
            true
        }
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = BytesMut::new();
        let _ = read_packet(&mut stream, &mut buf).await;
        send_packet(
            &mut stream,
            Packet::ConnAck(ConnAckPacket {
                session_present: false,
                reason_code: mqtt_client::protocol::connect::ConnectReasonCode::SUCCESS,
                properties: Properties::with_auth("X", None),
            }),
        )
        .await;
        tokio::time::sleep(Duration::from_secs(2)).await;
    });
    let mut opts = ConnectOptions::new("127.0.0.1", port, "static-auto", MqttVersion::V5);
    opts.auth_method = Some("X".into());
    opts.auth_data = Some(b"static-nonce".to_vec());
    opts.auto_reconnect = true;
    let mut without_initial = opts.clone();
    without_initial.auth_data = None;
    let client = MqttClient::new(opts);
    client.set_auth_verifier(Arc::new(Verify));
    assert!(
        matches!(client.connect().await, Err(mqtt_client::MqttError::Protocol(message)) if message.contains("MqttAuthExchange"))
    );
    assert!(!client.is_connected());
    let no_initial_client = MqttClient::new(without_initial);
    no_initial_client.set_auth_verifier(Arc::new(Verify));
    assert!(
        matches!(no_initial_client.connect().await, Err(mqtt_client::MqttError::Protocol(message)) if message.contains("MqttAuthExchange"))
    );
}

#[tokio::test]
async fn queued_enhanced_auth_reconnect_gets_fresh_attempt_and_reverifies() {
    use bytes::Bytes;
    use mqtt_client::queued_auth::{Phase, Response};
    use std::sync::Arc;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (drop_tx, mut drop_rx) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        for (i, expected) in [b"one".as_slice(), b"two".as_slice()]
            .into_iter()
            .enumerate()
        {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::new();
            let Packet::Connect(connect) = read_packet(&mut stream, &mut buf).await else {
                panic!("expected CONNECT")
            };
            assert_eq!(
                connect.properties.auth_data().map(|d| d.as_ref()),
                Some(expected)
            );
            send_packet(
                &mut stream,
                Packet::ConnAck(ConnAckPacket {
                    session_present: false,
                    reason_code: mqtt_client::protocol::connect::ConnectReasonCode::SUCCESS,
                    properties: Properties::with_auth("X", Some(Bytes::from_static(b"final"))),
                }),
            )
            .await;
            if i == 0 {
                let _ = (&mut drop_rx).await;
            } else {
                let _ = read_packet(&mut stream, &mut buf).await;
            }
        }
    });
    let mut options = ConnectOptions::new("127.0.0.1", port, "queued-reconnect", MqttVersion::V5);
    options.auth_method = Some("X".into());
    options.auto_reconnect = true;
    options.reconnect_backoff_secs = 1;
    options.reconnect_max_backoff_secs = 1;
    let client = Arc::new(MqttClient::new(options));
    client.configure_queued_enhanced_auth(true);
    let c = client.clone();
    let first = tokio::spawn(async move { c.connect().await });
    let (id, req) = client
        .next_queued_enhanced_auth(5000)
        .await
        .expect("initial request");
    assert_eq!(req.phase, Phase::Initial);
    let previous = req.attempt_id;
    assert!(client.resolve_queued_enhanced_auth(
        id,
        Response {
            accept: true,
            data: Some(b"one".to_vec())
        }
    ));
    let (id, req) = client
        .next_queued_enhanced_auth(5000)
        .await
        .expect("verification request");
    assert_eq!(req.phase, Phase::Verify);
    assert_eq!(req.attempt_id, previous);
    assert_eq!(req.data.as_deref(), Some(&b"final"[..]));
    assert!(client.resolve_queued_enhanced_auth(
        id,
        Response {
            accept: true,
            data: None
        }
    ));
    first.await.unwrap().unwrap();
    drop_tx.send(()).unwrap();
    let (id, req) = client
        .next_queued_enhanced_auth(5000)
        .await
        .expect("reconnect initial");
    assert_eq!(req.phase, Phase::Initial);
    assert!(req.attempt_id > previous);
    assert!(client.resolve_queued_enhanced_auth(
        id,
        Response {
            accept: true,
            data: Some(b"two".to_vec())
        }
    ));
    let (id, req) = client
        .next_queued_enhanced_auth(5000)
        .await
        .expect("reconnect verify");
    assert_eq!(req.phase, Phase::Verify);
    assert_eq!(req.data.as_deref(), Some(&b"final"[..]));
    assert!(client.resolve_queued_enhanced_auth(
        id,
        Response {
            accept: true,
            data: None
        }
    ));
    timeout(Duration::from_secs(3), async {
        while !client.is_connected() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    client.disconnect().await.unwrap();
    peer.await.unwrap();
}
