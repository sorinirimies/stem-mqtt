//! Callback panic containment: these tests also run on native macOS because
//! Darling cannot reliably unwind a panic across the callback boundary.
#![allow(clippy::unwrap_used)] // Test harness: a failed setup step should panic.
use mqtt_client::protocol::properties::Properties;
use mqtt_client::{MqttClient, MqttError};
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::time::Duration;
pub mod robustness_support;
use robustness_support::{auth_ack, auth_options, auth_reply_server};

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
