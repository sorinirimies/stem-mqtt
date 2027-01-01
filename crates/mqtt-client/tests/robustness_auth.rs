//! Authentication and lifecycle robustness against a scripted MQTT peer.
#![allow(clippy::unwrap_used)] // Test harness: a failed setup step should panic.
use bytes::{Bytes, BytesMut};
use mqtt_client::protocol::connect::{ConnAckPacket, ConnectReasonCode};
use mqtt_client::protocol::packet::Packet;
use mqtt_client::protocol::properties::Properties;
use mqtt_client::{ConnectOptions, MqttClient, MqttError, MqttVersion};
use std::sync::{Arc, Mutex};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::time::{Duration, timeout};
pub mod robustness_support;
use robustness_support::{AcceptAuth, auth_ack, auth_options, auth_reply_server, read_packet};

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
