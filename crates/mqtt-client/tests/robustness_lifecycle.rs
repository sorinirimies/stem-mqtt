//! Authentication and lifecycle robustness against a scripted MQTT peer.
#![allow(clippy::unwrap_used)] // Test harness: a failed setup step should panic.
use bytes::BytesMut;
use mqtt_client::protocol::packet::Packet;
use mqtt_client::protocol::properties::Properties;
use mqtt_client::{ConnectOptions, MqttClient, MqttError, MqttVersion};
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::time::Duration;
pub mod robustness_support;
use robustness_support::{auth_ack, auth_options, read_packet};

#[tokio::test]
async fn disconnect_cancels_pending_handshake_without_waiting_for_server() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = BytesMut::new();
        assert!(matches!(
            read_packet(&mut stream, &mut buf).await,
            Packet::Connect(_)
        ));
        let _ = seen_tx.send(());
        let _ = release_rx.await;
        let ack = auth_ack(Properties::new()).encode(MqttVersion::V5).unwrap();
        let _ = stream.write_all(&ack).await;
    });
    let opts = ConnectOptions::new("127.0.0.1", port, "cancel-handshake", MqttVersion::V5);
    let client = Arc::new(MqttClient::new(opts));
    let c = client.clone();
    let connecting = tokio::spawn(async move { c.connect().await });
    tokio::time::timeout(Duration::from_secs(2), seen_rx)
        .await
        .unwrap()
        .unwrap();
    let disconnected = tokio::time::timeout(Duration::from_millis(150), client.disconnect()).await;
    let result = tokio::time::timeout(Duration::from_secs(1), connecting).await;
    let _ = release_tx.send(());
    peer.await.unwrap();
    assert!(
        disconnected.is_ok(),
        "disconnect must not wait for a pending handshake"
    );
    assert!(
        result
            .expect("cancel must stop handshake without server response")
            .unwrap()
            .is_err(),
        "disconnected handshake must not activate"
    );
    assert!(!client.is_connected());
}

#[tokio::test]
async fn concurrent_connect_is_refused_and_disconnect_cancels_handshake() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let client = Arc::new(MqttClient::new(ConnectOptions::new(
        "127.0.0.1",
        port,
        "single-flight",
        MqttVersion::V5,
    )));
    let c = client.clone();
    let first = tokio::spawn(async move { c.connect().await });
    let (mut stream, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut buf = BytesMut::new();
    assert!(matches!(
        read_packet(&mut stream, &mut buf).await,
        Packet::Connect(_)
    ));
    assert!(
        matches!(client.connect().await, Err(MqttError::ConnectionRefused(message)) if message.contains("already in progress"))
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
    client.disconnect().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), first)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert!(!client.is_connected());
}

#[tokio::test]
async fn disconnect_cancels_factory_wait_but_does_not_release_running_callback_slot() {
    use mqtt_client::{MqttAuthExchange, MqttAuthExchangeFactory};
    struct Held {
        entered: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }
    impl MqttAuthExchangeFactory for Held {
        fn create(&self, _: String) -> Option<Arc<dyn MqttAuthExchange>> {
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
    let client = Arc::new(MqttClient::new(auth_options(1)));
    client.set_auth_exchange_factory(Arc::new(Held {
        entered: std::sync::Mutex::new(Some(entered_tx)),
        release: std::sync::Mutex::new(Some(release_rx)),
    }));
    let c = client.clone();
    let pending = tokio::spawn(async move { c.connect().await });
    tokio::time::timeout(Duration::from_secs(2), entered_rx)
        .await
        .unwrap()
        .unwrap();
    client.disconnect().await.unwrap();
    let result = tokio::time::timeout(Duration::from_secs(1), pending)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(result, Err(MqttError::ConnectionRefused(ref msg)) if msg.contains("cancelled"))
    );
    assert!(
        matches!(client.connect().await, Err(MqttError::ConnectionRefused(ref msg)) if msg.contains("still running"))
    );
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
}
