//! Authentication and lifecycle robustness against a scripted MQTT peer.
#![allow(clippy::unwrap_used)] // Test harness: a failed setup step should panic.
use bytes::{Bytes, BytesMut};
use mqtt_client::protocol::packet::Packet;
use mqtt_client::protocol::properties::Properties;
use mqtt_client::{MqttClient, MqttVersion};
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::time::Duration;
pub mod robustness_support;
use robustness_support::{auth_ack, auth_options, read_packet};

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
