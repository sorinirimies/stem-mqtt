//! Authentication and lifecycle robustness against a scripted MQTT peer.
#![allow(clippy::unwrap_used)] // Test harness: a failed setup step should panic.
use bytes::{Bytes, BytesMut};
use mqtt_client::protocol::packet::Packet;
use mqtt_client::protocol::properties::Properties;
use mqtt_client::{MqttClient, MqttError, MqttVersion, TlsOptions};
use std::sync::{Arc, Mutex};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::time::Duration;
pub mod robustness_support;
use robustness_support::{AcceptAuth, auth_ack, auth_options, auth_reply_server, read_packet};

#[tokio::test]
async fn enhanced_auth_challenge_presence_must_be_distinguishable() {
    use mqtt_client::protocol::packet::AuthPacket;
    struct Capture {
        challenges: Arc<Mutex<Vec<Option<Vec<u8>>>>>,
        initial: Option<Vec<u8>>,
    }
    impl mqtt_client::MqttAuthExchange for Capture {
        fn initial(&self, _: String) -> Option<mqtt_client::MqttAuthData> {
            Some(mqtt_client::MqttAuthData {
                data: self.initial.clone(),
            })
        }
        fn respond(&self, _: String, data: Option<Vec<u8>>) -> Option<mqtt_client::MqttAuthData> {
            self.challenges.lock().unwrap().push(data.clone());
            Some(mqtt_client::MqttAuthData { data })
        }
        fn verify(&self, _: String, _: Option<Vec<u8>>) -> bool {
            true
        }
    }
    let captures = Arc::new(Mutex::new(Vec::new()));
    for data in [None, Some(Bytes::new())] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let initial = data.as_ref().map(|d| d.to_vec());
        let peer = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buffer = BytesMut::new();
            let Packet::Connect(connect) = read_packet(&mut stream, &mut buffer).await else {
                panic!("expected CONNECT")
            };
            assert_eq!(
                connect.properties.checked_auth().unwrap(),
                Some(("X", data.as_ref()))
            );
            let packet = Packet::Auth(AuthPacket {
                reason_code: AuthPacket::CONTINUE,
                properties: Properties::with_auth("X", data.clone()),
            });
            stream
                .write_all(&packet.encode(MqttVersion::V5).unwrap())
                .await
                .unwrap();
            let Packet::Auth(response) = read_packet(&mut stream, &mut buffer).await else {
                panic!("expected AUTH")
            };
            assert_eq!(
                response.properties.checked_auth().unwrap(),
                Some(("X", data.as_ref()))
            );
            stream
                .write_all(
                    &auth_ack(Properties::with_auth("X", None))
                        .encode(MqttVersion::V5)
                        .unwrap(),
                )
                .await
                .unwrap();
            assert!(matches!(
                read_packet(&mut stream, &mut buffer).await,
                Packet::Disconnect(_)
            ));
        });
        let client = MqttClient::new(auth_options(port));
        client.set_auth_exchange(Arc::new(Capture {
            challenges: captures.clone(),
            initial,
        }));
        client.connect().await.unwrap();
        client.disconnect().await.unwrap();
        peer.await.unwrap();
    }
    let values = captures.lock().unwrap();
    assert_eq!(values.len(), 2);
    assert_eq!(values[0], None);
    assert_eq!(values[1], Some(vec![]));
}

#[tokio::test]
async fn legacy_static_initial_data_is_single_use() {
    let port = auth_reply_server(auth_ack(Properties::with_auth("X", None))).await;
    let mut options = auth_options(port);
    options.auth_data = Some(b"nonce".to_vec());
    let client = MqttClient::new(options);
    client.set_auth_verifier(Arc::new(AcceptAuth));
    client.connect().await.unwrap();
    client.disconnect().await.unwrap();
    assert!(
        matches!(client.connect().await, Err(MqttError::Protocol(message)) if message.contains("single-use"))
    );
    assert!(!client.is_connected());
}

#[tokio::test]
async fn exchange_rejects_static_initial_data_and_aborted_initial() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Abort(Arc<AtomicUsize>);
    impl mqtt_client::MqttAuthExchange for Abort {
        fn initial(&self, _: String) -> Option<mqtt_client::MqttAuthData> {
            self.0.fetch_add(1, Ordering::SeqCst);
            None
        }
        fn respond(&self, _: String, _: Option<Vec<u8>>) -> Option<mqtt_client::MqttAuthData> {
            panic!("must not respond")
        }
        fn verify(&self, _: String, _: Option<Vec<u8>>) -> bool {
            panic!("must not verify")
        }
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let mut options = auth_options(1);
    options.auth_data = Some(b"static".to_vec());
    let client = MqttClient::new(options);
    client.set_auth_exchange(Arc::new(Abort(calls.clone())));
    assert!(
        matches!(client.connect().await, Err(MqttError::Protocol(message)) if message.contains("cannot be combined"))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let client = MqttClient::new(auth_options(1));
    client.set_auth_exchange(Arc::new(Abort(calls.clone())));
    assert!(matches!(
        client.connect().await,
        Err(MqttError::ConnectionRefused(_))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(!client.is_connected());
}

#[tokio::test]
async fn exchange_initial_runs_again_after_failed_transport_attempt() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Initial(Arc<AtomicUsize>);
    impl mqtt_client::MqttAuthExchange for Initial {
        fn initial(&self, _: String) -> Option<mqtt_client::MqttAuthData> {
            let n = self.0.fetch_add(1, Ordering::SeqCst) + 1;
            Some(mqtt_client::MqttAuthData {
                data: Some(vec![n as u8]),
            })
        }
        fn respond(&self, _: String, _: Option<Vec<u8>>) -> Option<mqtt_client::MqttAuthData> {
            None
        }
        fn verify(&self, _: String, _: Option<Vec<u8>>) -> bool {
            false
        }
    }
    // Keep a listener reserved so no external process can win a port race;
    // incomplete mTLS configuration fails deterministically after TCP opens.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut options = auth_options(port);
    options.tls = Some(TlsOptions {
        ca_cert_pem: None,
        client_cert_pem: Some(vec![]),
        client_key_pem: None,
        insecure_skip_certificate_verification: false,
    });
    let calls = Arc::new(AtomicUsize::new(0));
    let client = MqttClient::new(options);
    client.set_auth_exchange(Arc::new(Initial(calls.clone())));
    assert!(matches!(
        client.connect().await,
        Err(MqttError::Protocol(_))
    ));
    assert!(matches!(
        client.connect().await,
        Err(MqttError::Protocol(_))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn shared_factory_creates_isolated_exchanges_for_concurrent_clients() {
    use mqtt_client::protocol::packet::AuthPacket;
    use mqtt_client::{MqttAuthData, MqttAuthExchange, MqttAuthExchangeFactory};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Exchange {
        id: u8,
        drops: Arc<AtomicUsize>,
    }
    impl Drop for Exchange {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    impl MqttAuthExchange for Exchange {
        fn initial(&self, method: String) -> Option<MqttAuthData> {
            assert_eq!(method, "X");
            Some(MqttAuthData {
                data: Some(vec![self.id]),
            })
        }
        fn respond(&self, method: String, data: Option<Vec<u8>>) -> Option<MqttAuthData> {
            if method == "X" && data == Some(vec![self.id]) {
                Some(MqttAuthData { data })
            } else {
                None
            }
        }
        fn verify(&self, method: String, data: Option<Vec<u8>>) -> bool {
            method == "X" && data == Some(vec![self.id])
        }
    }
    struct Factory {
        count: AtomicUsize,
        drops: Arc<AtomicUsize>,
    }
    impl MqttAuthExchangeFactory for Factory {
        fn create(&self, method: String) -> Option<Arc<dyn MqttAuthExchange>> {
            assert_eq!(method, "X");
            let id = (self.count.fetch_add(1, Ordering::SeqCst) + 1) as u8;
            Some(Arc::new(Exchange {
                id,
                drops: self.drops.clone(),
            }))
        }
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let peer = tokio::spawn(async move {
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let mut tasks = Vec::new();
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let barrier = barrier.clone();
            tasks.push(tokio::spawn(async move {
                let mut buf = BytesMut::new();
                let Packet::Connect(connect) = read_packet(&mut stream, &mut buf).await else {
                    panic!("expected CONNECT")
                };
                let data = connect.properties.auth_data().unwrap().clone();
                assert_eq!(data.len(), 1);
                barrier.wait().await;
                let auth = Packet::Auth(AuthPacket::continue_with("X", data.clone()));
                stream
                    .write_all(&auth.encode(MqttVersion::V5).unwrap())
                    .await
                    .unwrap();
                let Packet::Auth(reply) = read_packet(&mut stream, &mut buf).await else {
                    panic!("expected AUTH")
                };
                assert_eq!(reply.properties.auth_data(), Some(&data));
                stream
                    .write_all(
                        &auth_ack(Properties::with_auth("X", Some(data)))
                            .encode(MqttVersion::V5)
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert!(matches!(
                    read_packet(&mut stream, &mut buf).await,
                    Packet::Disconnect(_)
                ));
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
    });
    let drops = Arc::new(AtomicUsize::new(0));
    let factory = Arc::new(Factory {
        count: AtomicUsize::new(0),
        drops: drops.clone(),
    });
    let c1 = MqttClient::new(auth_options(port));
    let c2 = MqttClient::new(auth_options(port));
    c1.set_auth_exchange_factory(factory.clone());
    c2.set_auth_exchange_factory(factory.clone());
    let (a, b) = tokio::join!(c1.connect(), c2.connect());
    a.unwrap();
    b.unwrap();
    assert!(c1.is_connected() && c2.is_connected());
    assert_eq!(factory.count.load(Ordering::SeqCst), 2);
    assert_eq!(drops.load(Ordering::SeqCst), 2);
    let (a, b) = tokio::join!(c1.disconnect(), c2.disconnect());
    a.unwrap();
    b.unwrap();
    peer.await.unwrap();
}

#[tokio::test]
async fn exchange_factory_refusal_panic_and_static_conflict_fail_closed() {
    use mqtt_client::{MqttAuthExchange, MqttAuthExchangeFactory};
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Factory {
        calls: Arc<AtomicUsize>,
        panic: bool,
    }
    impl MqttAuthExchangeFactory for Factory {
        fn create(&self, _: String) -> Option<Arc<dyn MqttAuthExchange>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            assert!(!self.panic, "factory panic");
            None
        }
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let calls = Arc::new(AtomicUsize::new(0));
    for panic in [false, true] {
        let client = MqttClient::new(auth_options(port));
        client.set_auth_exchange_factory(Arc::new(Factory {
            calls: calls.clone(),
            panic,
        }));
        assert!(matches!(
            client.connect().await,
            Err(MqttError::ConnectionRefused(_))
        ));
        assert!(!client.is_connected());
    }
    let mut options = auth_options(port);
    options.auth_data = Some(vec![1]);
    let client = MqttClient::new(options);
    client.set_auth_exchange_factory(Arc::new(Factory {
        calls: calls.clone(),
        panic: false,
    }));
    assert!(matches!(
        client.connect().await,
        Err(MqttError::Protocol(_))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(
        tokio::time::timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err(),
        "no failed factory attempt may write CONNECT"
    );
}

#[tokio::test]
async fn cancelled_exchange_factory_retains_callback_slot_until_return() {
    use mqtt_client::{MqttAuthExchange, MqttAuthExchangeFactory};
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Factory {
        count: AtomicUsize,
        entered: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }
    impl MqttAuthExchangeFactory for Factory {
        fn create(&self, _: String) -> Option<Arc<dyn MqttAuthExchange>> {
            self.count.fetch_add(1, Ordering::SeqCst);
            if let Some(tx) = self.entered.lock().unwrap().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = self.release.lock().unwrap().take() {
                let _ = rx.recv_timeout(Duration::from_secs(3));
            }
            None
        }
    }
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let factory = Arc::new(Factory {
        count: AtomicUsize::new(0),
        entered: std::sync::Mutex::new(Some(entered_tx)),
        release: std::sync::Mutex::new(Some(release_rx)),
    });
    let client = Arc::new(MqttClient::new(auth_options(1)));
    client.set_auth_exchange_factory(factory.clone());
    let c = client.clone();
    let task = tokio::spawn(async move { c.connect().await });
    tokio::time::timeout(Duration::from_secs(2), entered_rx)
        .await
        .unwrap()
        .unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(
        matches!(client.connect().await, Err(MqttError::ConnectionRefused(msg)) if msg.contains("still running"))
    );
    assert_eq!(factory.count.load(Ordering::SeqCst), 1);
    release_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match client.connect().await {
                Err(MqttError::ConnectionRefused(msg)) if msg.contains("still running") => {
                    tokio::task::yield_now().await
                }
                Err(MqttError::ConnectionRefused(msg)) if msg.contains("factory refused") => break,
                other => panic!("unexpected {other:?}"),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(factory.count.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn exchange_factory_replacement_keeps_inflight_snapshot() {
    use mqtt_client::{MqttAuthData, MqttAuthExchange, MqttAuthExchangeFactory};
    struct Exchange(u8);
    impl MqttAuthExchange for Exchange {
        fn initial(&self, _: String) -> Option<MqttAuthData> {
            Some(MqttAuthData {
                data: Some(vec![self.0]),
            })
        }
        fn respond(&self, _: String, _: Option<Vec<u8>>) -> Option<MqttAuthData> {
            None
        }
        fn verify(&self, _: String, data: Option<Vec<u8>>) -> bool {
            data == Some(vec![self.0])
        }
    }
    struct Factory {
        id: u8,
        entered: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }
    impl MqttAuthExchangeFactory for Factory {
        fn create(&self, _: String) -> Option<Arc<dyn MqttAuthExchange>> {
            if let Some(tx) = self.entered.lock().unwrap().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = self.release.lock().unwrap().take() {
                let _ = rx.recv_timeout(Duration::from_secs(3));
            }
            Some(Arc::new(Exchange(self.id)))
        }
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let peer = tokio::spawn(async move {
        for id in [1, 2] {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::new();
            let Packet::Connect(connect) = read_packet(&mut stream, &mut buf).await else {
                panic!("expected CONNECT")
            };
            assert_eq!(
                connect.properties.auth_data().map(|d| d.as_ref()),
                Some(&[id][..])
            );
            stream
                .write_all(
                    &auth_ack(Properties::with_auth("X", Some(Bytes::from(vec![id]))))
                        .encode(MqttVersion::V5)
                        .unwrap(),
                )
                .await
                .unwrap();
            assert!(matches!(
                read_packet(&mut stream, &mut buf).await,
                Packet::Disconnect(_)
            ));
        }
    });
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let client = Arc::new(MqttClient::new(auth_options(port)));
    client.set_auth_exchange_factory(Arc::new(Factory {
        id: 1,
        entered: std::sync::Mutex::new(Some(entered_tx)),
        release: std::sync::Mutex::new(Some(release_rx)),
    }));
    let c = client.clone();
    let first = tokio::spawn(async move { c.connect().await });
    tokio::time::timeout(Duration::from_secs(2), entered_rx)
        .await
        .unwrap()
        .unwrap();
    client.set_auth_exchange_factory(Arc::new(Factory {
        id: 2,
        entered: std::sync::Mutex::new(None),
        release: std::sync::Mutex::new(None),
    }));
    release_tx.send(()).unwrap();
    first.await.unwrap().unwrap();
    client.disconnect().await.unwrap();
    client.connect().await.unwrap();
    client.disconnect().await.unwrap();
    peer.await.unwrap();
}
