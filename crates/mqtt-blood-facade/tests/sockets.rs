use std::sync::Arc;

use mqtt_blood_facade::{Broker, Client, FacadeError};

#[tokio::test]
async fn real_socket_publish_subscribe_and_lifecycle() -> Result<(), Box<dyn std::error::Error>> {
    let broker = Broker::new("127.0.0.1".into(), 0, true);
    assert!(broker.bound_port().is_none());
    broker.start().await?;
    assert!(matches!(broker.start().await, Err(FacadeError::Broker(_))));
    let port = broker.bound_port().ok_or("no port")?;
    let client = Client::new("127.0.0.1".into(), port, "facade-smoke".into(), true, 4);
    client.connect().await?;
    assert!(client.is_connected());
    assert_eq!(client.subscribe("facade/+".into(), 1).await?, 1);
    client
        .publish("facade/test".into(), vec![0, 128, 255], 1, false)
        .await?;
    let message = client.next_message(2000).await.ok_or("missing message")?;
    assert_eq!(message.topic, "facade/test");
    assert_eq!(message.payload, [0, 128, 255]);
    assert_eq!(message.qos, 1);
    assert!(!message.retain);
    client.unsubscribe("facade/+".into()).await?;
    assert!(client.next_message(1).await.is_none());
    assert!(matches!(
        client.publish("x".into(), vec![], 3, false).await,
        Err(FacadeError::InvalidQos(3))
    ));
    client.disconnect().await?;
    broker.stop().await?;
    assert!(broker.bound_port().is_none());
    Ok(())
}

#[tokio::test]
async fn queued_authentication_can_deny_and_allow_without_blocking_runtime()
-> Result<(), Box<dyn std::error::Error>> {
    let broker = Arc::new(Broker::new("127.0.0.1".into(), 0, false));
    broker.enable_auth_queue(2);
    broker.start().await?;
    let port = broker.bound_port().ok_or("no port")?;
    let denied = Client::new("127.0.0.1".into(), port, "deny".into(), true, 1);
    let (result, decision) = tokio::join!(denied.connect(), async {
        let request = broker
            .next_auth_request(2000)
            .await
            .ok_or("missing auth request")?;
        assert_eq!(request.client_id, "deny");
        assert!(broker.resolve_auth_request(request.id, false));
        assert!(!broker.resolve_auth_request(request.id, true));
        Ok::<(), Box<dyn std::error::Error>>(())
    });
    decision?;
    assert!(result.is_err());
    let mut options =
        mqtt_blood_facade::client_options("127.0.0.1".into(), port, "allow".into(), false, 1);
    options.username = Some("user".into());
    options.password = Some(b"secret".to_vec());
    let allowed = Client::with_options(options)?;
    let (result, decision) = tokio::join!(allowed.connect(), async {
        let request = broker
            .next_auth_request(2000)
            .await
            .ok_or("missing auth request")?;
        assert_eq!(request.client_id, "allow");
        assert_eq!(request.username.as_deref(), Some("user"));
        assert_eq!(request.password.as_deref(), Some(&b"secret"[..]));
        assert!(broker.resolve_auth_request(request.id, true));
        Ok::<(), Box<dyn std::error::Error>>(())
    });
    decision?;
    result?;
    allowed.disconnect().await?;
    broker.stop().await?;
    Ok(())
}

#[test]
fn queued_topic_timeout_rejects_above_thirty_seconds() {
    let broker = Broker::new("127.0.0.1".into(), 0, true);
    assert!(matches!(
        broker.configure_topic_queue(1, 16_384, 30_001),
        Err(FacadeError::Broker(_))
    ));
    assert!(broker.configure_topic_queue(1, 16_384, 30_000).is_ok());
}

#[test]
fn authentication_debug_redacts_password() {
    let request = mqtt_blood_facade::AuthRequest {
        id: 1,
        client_id: "cid".into(),
        username: None,
        password: Some(b"super-secret".to_vec()),
    };
    assert!(!format!("{request:?}").contains("super-secret"));
}

#[tokio::test]
async fn tls_options_verify_server_and_reject_untrusted_certificates()
-> Result<(), Box<dyn std::error::Error>> {
    use mqtt_blood_facade::{BrokerTls, CertClientId, ClientTls, broker_options, client_options};
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()])?;
    let ca = cert.pem().into_bytes();
    let mut options = broker_options("127.0.0.1".into(), 0);
    options.tls = Some(BrokerTls {
        port: 0,
        cert_pem: ca.clone(),
        key_pem: signing_key.serialize_pem().into_bytes(),
        client_ca_pem: None,
        bind_client_id: CertClientId::None,
        tls_only: true,
    });
    let broker = Broker::with_options(options)?;
    broker.start().await?;
    assert!(broker.bound_port().is_none());
    let port = broker.bound_tls_port().ok_or("missing TLS port")?;
    let mut good = client_options("127.0.0.1".into(), port, "tls-good".into(), true, 4);
    good.tls = Some(ClientTls {
        ca_cert_pem: Some(ca),
        client_cert_pem: None,
        client_key_pem: None,
        insecure_skip_certificate_verification: false,
    });
    let client = Client::with_options(good)?;
    client.connect().await?;
    assert_eq!(client.subscribe("tls/topic".into(), 1).await?, 1);
    client
        .publish("tls/topic".into(), vec![1, 2, 255], 1, false)
        .await?;
    assert_eq!(
        client
            .next_message(2000)
            .await
            .ok_or("missing TLS message")?
            .payload,
        [1, 2, 255]
    );
    client.disconnect().await?;
    let rcgen::CertifiedKey { cert: wrong_ca, .. } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()])?;
    let mut bad = client_options("127.0.0.1".into(), port, "tls-bad".into(), true, 1);
    bad.tls = Some(ClientTls {
        ca_cert_pem: Some(wrong_ca.pem().into_bytes()),
        client_cert_pem: None,
        client_key_pem: None,
        insecure_skip_certificate_verification: false,
    });
    let bad_client = Client::with_options(bad)?;
    assert!(bad_client.connect().await.is_err());
    broker.stop().await?;
    assert!(broker.bound_tls_port().is_none());
    Ok(())
}

#[tokio::test]
async fn websocket_listener_accepts_real_mqtt_handshake() -> Result<(), Box<dyn std::error::Error>>
{
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::{
        Message,
        handshake::client::{Request, generate_key},
    };
    let mut config = mqtt_blood_facade::broker_options("127.0.0.1".into(), 0);
    config.ws_port = Some(0);
    let broker = Broker::with_options(config)?;
    broker.start().await?;
    let port = broker.bound_ws_port().ok_or("missing WebSocket port")?;
    let request = Request::builder()
        .uri(format!("ws://127.0.0.1:{port}/"))
        .header("Sec-WebSocket-Protocol", "mqtt")
        .header("Host", format!("127.0.0.1:{port}"))
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header("Sec-WebSocket-Key", generate_key())
        .body(())?;
    let (mut ws, response) = tokio_tungstenite::connect_async(request).await?;
    assert_eq!(
        response
            .headers()
            .get("sec-websocket-protocol")
            .and_then(|v| v.to_str().ok()),
        Some("mqtt")
    );
    ws.send(Message::Binary(
        vec![
            0x10, 0x0e, 0, 4, b'M', b'Q', b'T', b'T', 4, 2, 0, 30, 0, 2, b'w', b's',
        ]
        .into(),
    ))
    .await?;
    let response = tokio::time::timeout(std::time::Duration::from_secs(2), ws.next())
        .await?
        .ok_or("no frame")??;
    assert_eq!(response.into_data().as_ref(), [0x20, 2, 0, 0]);
    ws.close(None).await?;
    broker.stop().await?;
    assert!(broker.bound_ws_port().is_none());
    Ok(())
}

#[tokio::test]
async fn malformed_tls_and_invalid_option_qos_fail_without_listeners()
-> Result<(), Box<dyn std::error::Error>> {
    use mqtt_blood_facade::{BrokerTls, CertClientId, Will, broker_options, client_options};
    let mut options = broker_options("127.0.0.1".into(), 0);
    options.max_qos = 3;
    assert!(matches!(
        Broker::with_options(options),
        Err(FacadeError::InvalidQos(3))
    ));
    let mut client = client_options("127.0.0.1".into(), 1, "invalid".into(), true, 1);
    client.will = Some(Will {
        topic: "x".into(),
        payload: vec![],
        qos: 9,
        retain: false,
    });
    assert!(matches!(
        Client::with_options(client),
        Err(FacadeError::InvalidQos(9))
    ));
    let mut options = broker_options("127.0.0.1".into(), 0);
    options.ws_port = Some(0);
    options.tls = Some(BrokerTls {
        port: 0,
        cert_pem: vec![],
        key_pem: vec![],
        client_ca_pem: None,
        bind_client_id: CertClientId::None,
        tls_only: false,
    });
    let broker = Broker::with_options(options)?;
    assert!(broker.start().await.is_err());
    assert!(broker.bound_port().is_none());
    assert!(broker.bound_ws_port().is_none());
    assert!(broker.bound_tls_port().is_none());
    Ok(())
}

#[tokio::test]
async fn mutual_tls_requires_client_certificate() -> Result<(), Box<dyn std::error::Error>> {
    use mqtt_blood_facade::{BrokerTls, CertClientId, ClientTls, broker_options, client_options};
    let rcgen::CertifiedKey {
        cert: server,
        signing_key: server_key,
    } = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()])?;
    let rcgen::CertifiedKey {
        cert: identity,
        signing_key: identity_key,
    } = rcgen::generate_simple_self_signed(vec!["facade-mtls".into()])?;
    let mut options = broker_options("127.0.0.1".into(), 0);
    options.tls = Some(BrokerTls {
        port: 0,
        cert_pem: server.pem().into_bytes(),
        key_pem: server_key.serialize_pem().into_bytes(),
        client_ca_pem: Some(identity.pem().into_bytes()),
        bind_client_id: CertClientId::None,
        tls_only: true,
    });
    let broker = Broker::with_options(options)?;
    broker.start().await?;
    let port = broker.bound_tls_port().ok_or("missing TLS port")?;
    let mut allowed = client_options("127.0.0.1".into(), port, "with-cert".into(), true, 1);
    allowed.tls = Some(ClientTls {
        ca_cert_pem: Some(server.pem().into_bytes()),
        client_cert_pem: Some(identity.pem().into_bytes()),
        client_key_pem: Some(identity_key.serialize_pem().into_bytes()),
        insecure_skip_certificate_verification: false,
    });
    let client = Client::with_options(allowed)?;
    client.connect().await?;
    client.disconnect().await?;
    let mut denied = client_options("127.0.0.1".into(), port, "without-cert".into(), true, 1);
    denied.tls = Some(ClientTls {
        ca_cert_pem: Some(server.pem().into_bytes()),
        client_cert_pem: None,
        client_key_pem: None,
        insecure_skip_certificate_verification: false,
    });
    let client = Client::with_options(denied)?;
    assert!(client.connect().await.is_err());
    broker.stop().await?;
    Ok(())
}

#[tokio::test]
async fn configured_will_is_delivered_after_ungraceful_drop()
-> Result<(), Box<dyn std::error::Error>> {
    let broker = Broker::new("127.0.0.1".into(), 0, true);
    broker.start().await?;
    let port = broker.bound_port().ok_or("missing port")?;
    let subscriber = Client::new("127.0.0.1".into(), port, "will-reader".into(), true, 2);
    subscriber.connect().await?;
    subscriber.subscribe("will/topic".into(), 1).await?;
    let mut options =
        mqtt_blood_facade::client_options("127.0.0.1".into(), port, "will-sender".into(), true, 1);
    options.will = Some(mqtt_blood_facade::Will {
        topic: "will/topic".into(),
        payload: vec![0, 255],
        qos: 1,
        retain: false,
    });
    let publisher = Client::with_options(options)?;
    publisher.connect().await?;
    drop(publisher);
    let message = subscriber.next_message(2000).await.ok_or("missing will")?;
    assert_eq!(message.payload, [0, 255]);
    assert_eq!(message.qos, 1);
    subscriber.disconnect().await?;
    broker.stop().await?;
    Ok(())
}

#[tokio::test]
async fn exact_topic_acl_denies_by_default_and_preserves_previous_policy_on_error()
-> Result<(), Box<dyn std::error::Error>> {
    use mqtt_blood_facade::{TopicRule, Will, client_options};
    let broker = Broker::with_acl(
        mqtt_blood_facade::broker_options("127.0.0.1".into(), 0),
        vec![
            TopicRule {
                client_id: "member".into(),
                topic: "ok/topic".into(),
                allow_publish: true,
                allow_subscribe: true,
            },
            TopicRule {
                client_id: "member".into(),
                topic: "sensors/+".into(),
                allow_publish: false,
                allow_subscribe: true,
            },
        ],
    )?;
    broker.start().await?;
    let port = broker.bound_port().ok_or("missing port")?;
    let client = Client::new("127.0.0.1".into(), port, "member".into(), true, 4);
    client.connect().await?;
    assert_eq!(client.subscribe("ok/topic".into(), 1).await?, 1);
    assert_eq!(client.subscribe("sensors/+".into(), 1).await?, 1);
    assert_eq!(client.subscribe("sensors/#".into(), 1).await?, 0x87);
    client
        .publish("ok/topic".into(), b"allowed".to_vec(), 1, false)
        .await?;
    assert_eq!(
        client
            .next_message(2000)
            .await
            .ok_or("missing allowed message")?
            .payload,
        b"allowed"
    );
    assert!(
        client
            .publish("sensors/room".into(), vec![], 1, false)
            .await
            .is_err()
    );
    assert!(
        client
            .publish("sensors/room".into(), vec![], 2, false)
            .await
            .is_err()
    );
    // QoS 0 has no acknowledgement: the publish call succeeds, but policy
    // must still prevent delivery to the wildcard subscription.
    client
        .publish("sensors/room".into(), vec![42], 0, false)
        .await?;
    assert!(client.next_message(20).await.is_none());
    let invalid = vec![TopicRule {
        client_id: "member".into(),
        topic: "bad/#".into(),
        allow_publish: true,
        allow_subscribe: false,
    }];
    assert!(broker.set_topic_acl(invalid).is_err());
    client
        .publish("ok/topic".into(), b"still-allowed".to_vec(), 1, false)
        .await?;
    assert_eq!(
        client
            .next_message(2000)
            .await
            .ok_or("missing message after invalid policy")?
            .payload,
        b"still-allowed"
    );
    let mut will = client_options("127.0.0.1".into(), port, "no-will-rule".into(), true, 1);
    will.will = Some(Will {
        topic: "ok/topic".into(),
        payload: vec![],
        qos: 1,
        retain: false,
    });
    assert!(Client::with_options(will)?.connect().await.is_err());
    broker.set_topic_acl(vec![])?;
    assert!(
        client
            .publish("ok/topic".into(), vec![], 1, false)
            .await
            .is_err()
    );
    client.disconnect().await?;
    broker.stop().await?;
    Ok(())
}

#[tokio::test]
async fn bounded_observation_reports_overflow_and_events() -> Result<(), Box<dyn std::error::Error>>
{
    use mqtt_blood_facade::BrokerEvent;
    let broker = Broker::new("127.0.0.1".into(), 0, true);
    assert!(broker.enable_observation_queue(0, 64).is_err());
    assert!(broker.enable_observation_queue(4097, 64).is_err());
    assert!(broker.enable_event_queue(4097, 64).is_err());
    assert!(broker.enable_event_queue(1, 0).is_err());
    broker.enable_observation_queue(1, 64)?;
    broker.enable_event_queue(8, 64)?;
    broker.start().await?;
    let port = broker.bound_port().ok_or("missing port")?;
    let client = Client::new("127.0.0.1".into(), port, "observer".into(), true, 2);
    client.connect().await?;
    assert!(
        matches!(broker.next_event(2000).await, Some(BrokerEvent::ClientConnected { client_id }) if client_id == "observer")
    );
    client.publish("x".into(), vec![0, 255], 1, true).await?;
    client.publish("x".into(), vec![1], 1, false).await?;
    assert_eq!(broker.dropped_observations(), 1);
    let first = broker
        .next_observation(2000)
        .await
        .ok_or("missing observed event")?;
    assert_eq!(first.client_id, "observer");
    assert_eq!(first.topic, "x");
    assert_eq!(first.payload, [0, 255]);
    assert_eq!(first.qos, 1);
    assert!(first.retain);
    assert!(
        matches!(broker.next_event(2000).await, Some(BrokerEvent::MessagePublished { client_id, topic, qos: 1 }) if client_id == "observer" && topic == "x")
    );
    client.publish("x".into(), vec![0; 64], 1, false).await?;
    assert_eq!(broker.dropped_observations(), 2);
    assert!(broker.next_observation(1).await.is_none());
    assert!(broker.enable_observation_queue(1, 0).is_err());
    assert_eq!(broker.dropped_observations(), 2);
    broker.enable_observation_queue(2, 64)?;
    assert_eq!(broker.dropped_observations(), 0);
    client.publish("x".into(), vec![3], 1, false).await?;
    assert_eq!(
        broker
            .next_observation(2000)
            .await
            .ok_or("missing after replace")?
            .payload,
        [3]
    );
    broker.enable_event_queue(1, 64)?;
    assert_eq!(broker.dropped_events(), 0);
    assert!(broker.next_event(1).await.is_none());
    client.publish("x".into(), vec![], 1, false).await?;
    client.publish("x".into(), vec![], 1, false).await?;
    assert_eq!(broker.dropped_events(), 1);
    assert!(broker.next_event(2000).await.is_some());
    client.publish("x".repeat(64), vec![], 1, false).await?;
    assert_eq!(broker.dropped_events(), 2);
    assert!(broker.next_event(1).await.is_none());
    client.disconnect().await?;
    broker.stop().await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn full_notification_queues_do_not_wait_for_consumer()
-> Result<(), Box<dyn std::error::Error>> {
    let broker = Broker::new("127.0.0.1".into(), 0, true);
    broker.enable_event_queue(1, 128)?;
    broker.enable_observation_queue(1, 128)?;
    broker.start().await?;
    let port = broker.bound_port().ok_or("missing port")?;
    let client = Client::new("127.0.0.1".into(), port, "burst".into(), true, 1);
    client.connect().await?;
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        for _ in 0..64 {
            client.publish("burst".into(), vec![7], 1, false).await?;
        }
        Ok::<(), FacadeError>(())
    })
    .await??;
    assert_eq!(broker.dropped_observations(), 63);
    // The connected event fills the event queue before any publishes.
    assert_eq!(broker.dropped_events(), 64);
    client.disconnect().await?;
    broker.stop().await?;
    Ok(())
}

#[tokio::test]
async fn started_operations_allow_single_threaded_auth_and_topic_decisions()
-> Result<(), Box<dyn std::error::Error>> {
    use mqtt_blood_facade::{OperationResult, TopicAction};
    let broker = Broker::new("127.0.0.1".into(), 0, false);
    broker.enable_auth_queue(4);
    broker.configure_topic_queue(4, 1024 * 1024, 2000)?;
    broker.start().await?;
    let client = Arc::new(Client::new(
        "127.0.0.1".into(),
        broker.bound_port().unwrap(),
        "start-ops".into(),
        true,
        4,
    ));
    let connect = client.clone().start_connect().await?;
    let auth = broker.next_auth_request(1000).await.ok_or("missing auth")?;
    assert_eq!(auth.client_id, "start-ops");
    assert!(connect.poll()?.is_none());
    assert!(connect.wait(5).await?.is_none());
    assert!(matches!(
        client.clone().start_connect().await,
        Err(FacadeError::Client(_))
    ));
    assert!(matches!(
        client.clone().start_unsubscribe("single/#".into()).await,
        Err(FacadeError::Client(_))
    ));
    assert!(broker.resolve_auth_request(auth.id, true));
    assert!(matches!(
        connect.wait(2000).await?,
        Some(OperationResult::Connected { reason_code: 0, .. })
    ));
    assert!(connect.poll().is_err());

    let sub = client.clone().start_subscribe("single/#".into(), 1).await?;
    let req = broker
        .next_topic_request(1000)
        .await
        .ok_or("missing subscribe decision")?;
    assert!(matches!(req.action, TopicAction::Subscribe));
    assert_eq!(req.topic, "single/#");
    assert!(broker.resolve_topic_request(req.id, true));
    assert!(matches!(
        sub.wait(2000).await?,
        Some(OperationResult::Subscribed { reason_code: 1 })
    ));

    for quality in [1, 2] {
        let publish = client
            .clone()
            .start_publish("single/topic".into(), vec![quality], quality, false)
            .await?;
        let req = broker
            .next_topic_request(1000)
            .await
            .ok_or("missing publish decision")?;
        assert!(matches!(req.action, TopicAction::Publish));
        assert!(broker.resolve_topic_request(req.id, true));
        assert!(matches!(
            publish.wait(2000).await?,
            Some(OperationResult::Published)
        ));
        assert_eq!(
            client
                .next_message(2000)
                .await
                .ok_or("missing message")?
                .payload,
            vec![quality]
        );
    }
    let denied = client
        .clone()
        .start_publish("denied".into(), vec![], 1, false)
        .await?;
    let req = broker
        .next_topic_request(1000)
        .await
        .ok_or("missing deny decision")?;
    assert!(broker.resolve_topic_request(req.id, false));
    assert!(matches!(
        denied.wait(2000).await,
        Err(FacadeError::Client(_))
    ));
    assert!(denied.poll().is_err());

    let invalid = client
        .clone()
        .start_unsubscribe("invalid/#/filter".into())
        .await?;
    assert!(matches!(
        invalid.wait(2000).await,
        Err(FacadeError::Client(_))
    ));
    let unsub = client.clone().start_unsubscribe("single/#".into()).await?;
    assert!(matches!(
        unsub.wait(2000).await?,
        Some(OperationResult::Unsubscribed)
    ));
    assert!(unsub.poll().is_err());
    let after_unsub = client
        .clone()
        .start_publish("single/topic".into(), vec![9], 1, false)
        .await?;
    let req = broker
        .next_topic_request(1000)
        .await
        .ok_or("missing publish decision")?;
    assert!(broker.resolve_topic_request(req.id, true));
    assert!(matches!(
        after_unsub.wait(2000).await?,
        Some(OperationResult::Published)
    ));
    assert!(client.next_message(100).await.is_none());
    client.disconnect().await?;
    broker.stop().await?;
    Ok(())
}

#[tokio::test]
async fn dropping_operation_handle_does_not_cancel_or_release_slot_early()
-> Result<(), Box<dyn std::error::Error>> {
    use mqtt_blood_facade::OperationResult;
    let broker = Broker::new("127.0.0.1".into(), 0, false);
    broker.enable_auth_queue(2);
    broker.start().await?;
    let client = Arc::new(Client::new(
        "127.0.0.1".into(),
        broker.bound_port().unwrap(),
        "dropped-op".into(),
        true,
        1,
    ));
    let connect = client.clone().start_connect().await?;
    let auth = broker.next_auth_request(1000).await.ok_or("missing auth")?;
    drop(connect);
    assert!(matches!(
        client.clone().start_connect().await,
        Err(FacadeError::Client(_))
    ));
    assert!(broker.resolve_auth_request(auth.id, true));
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !client.is_connected() {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await?;
    let sub = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            match client.clone().start_subscribe("after/drop".into(), 0).await {
                Ok(operation) => break operation,
                Err(FacadeError::Client(_)) => tokio::task::yield_now().await,
                Err(other) => panic!("unexpected error: {other}"),
            }
        }
    })
    .await?;
    assert!(matches!(
        sub.wait(2000).await?,
        Some(OperationResult::Subscribed { reason_code: 0 })
    ));
    client.disconnect().await?;
    broker.stop().await?;
    Ok(())
}

#[tokio::test]
async fn native_client_and_broker_queued_enhanced_auth_exchange()
-> Result<(), Box<dyn std::error::Error>> {
    use mqtt_broker::{EnhancedAuthOutcome, EnhancedAuthStepV2};
    use mqtt_client::queued_auth::{Phase, Response};
    let config = mqtt_broker::MqttBrokerConfig::new("127.0.0.1", 0);
    let broker = Arc::new(mqtt_broker::MqttBroker::new(config));
    broker.configure_queued_enhanced_auth(1);
    broker.start().await?;
    let port = broker.bound_port().ok_or("missing port")?;
    let mut options = mqtt_client::ConnectOptions::new(
        "127.0.0.1",
        port,
        "native-queued",
        mqtt_client::MqttVersion::V5,
    );
    options.auth_method = Some("X".into());
    let client = Arc::new(mqtt_client::MqttClient::new(options));
    client.configure_queued_enhanced_auth(true);
    let c = client.clone();
    let connecting = tokio::spawn(async move { c.connect().await });
    let (id, request) = client
        .next_queued_enhanced_auth(2000)
        .await
        .ok_or("initial")?;
    assert_eq!(request.phase, Phase::Initial);
    let client_attempt = request.attempt_id;
    assert!(client.resolve_queued_enhanced_auth(
        id,
        Response {
            accept: true,
            data: Some(b"first".to_vec())
        }
    ));
    let (id, request) = broker
        .next_queued_enhanced_auth(2000)
        .await
        .ok_or("broker initial")?;
    assert_eq!(request.data.as_deref(), Some(&b"first"[..]));
    let broker_attempt = request.attempt_id;
    assert!(broker.resolve_queued_enhanced_auth(
        id,
        EnhancedAuthStepV2 {
            outcome: EnhancedAuthOutcome::Continue,
            data: None
        }
    ));
    let (id, request) = client
        .next_queued_enhanced_auth(2000)
        .await
        .ok_or("challenge")?;
    assert_eq!(request.phase, Phase::Challenge);
    assert_eq!(request.attempt_id, client_attempt);
    assert_eq!(request.data, None);
    assert!(client.resolve_queued_enhanced_auth(
        id,
        Response {
            accept: true,
            data: Some(vec![])
        }
    ));
    let (id, request) = broker
        .next_queued_enhanced_auth(2000)
        .await
        .ok_or("broker response")?;
    assert_eq!(request.attempt_id, broker_attempt);
    assert_eq!(request.round, 1);
    assert_eq!(request.data, Some(vec![]));
    assert!(broker.resolve_queued_enhanced_auth(
        id,
        EnhancedAuthStepV2 {
            outcome: EnhancedAuthOutcome::Success,
            data: Some(b"final".to_vec())
        }
    ));
    let (id, request) = client
        .next_queued_enhanced_auth(2000)
        .await
        .ok_or("verify")?;
    assert_eq!(request.phase, Phase::Verify);
    assert_eq!(request.data.as_deref(), Some(&b"final"[..]));
    assert!(!client.is_connected());
    assert!(client.resolve_queued_enhanced_auth(
        id,
        Response {
            accept: true,
            data: None
        }
    ));
    connecting.await??;
    assert!(client.is_connected());
    client.disconnect().await?;
    broker.stop().await?;
    Ok(())
}

#[tokio::test]
async fn facade_queued_enhanced_auth_uses_single_thread_operation_handle()
-> Result<(), Box<dyn std::error::Error>> {
    use mqtt_blood_facade::{BrokerAuthOutcome, ClientAuthPhase, OperationResult};
    let broker = Arc::new(Broker::new("127.0.0.1".into(), 0, true));
    broker.configure_enhanced_auth_queue(1);
    broker.start().await?;
    let options = mqtt_blood_facade::client_options(
        "127.0.0.1".into(),
        broker.bound_port().ok_or("port")?,
        "facade-queued-enhanced".into(),
        true,
        1,
    );
    let client = Arc::new(Client::with_queued_auth(options, "X".into())?);
    let operation = client.clone().start_connect().await?;
    let req = client
        .next_enhanced_auth_request(2000)
        .await
        .ok_or("initial")?;
    assert_eq!(req.phase, ClientAuthPhase::Initial);
    assert!(client.resolve_enhanced_auth_request(req.id, true, Some(b"first".to_vec())));
    let req = broker
        .next_enhanced_auth_request(2000)
        .await
        .ok_or("broker initial")?;
    let broker_attempt = req.attempt_id;
    assert_eq!(req.data.as_deref(), Some(&b"first"[..]));
    assert!(broker.resolve_enhanced_auth_request(req.id, BrokerAuthOutcome::Continue, None));
    let req = client
        .next_enhanced_auth_request(2000)
        .await
        .ok_or("challenge")?;
    assert_eq!(req.phase, ClientAuthPhase::Challenge);
    assert_eq!(req.data, None);
    assert!(client.resolve_enhanced_auth_request(req.id, true, Some(vec![])));
    let req = broker
        .next_enhanced_auth_request(2000)
        .await
        .ok_or("broker response")?;
    assert_eq!(req.attempt_id, broker_attempt);
    assert_eq!(req.data, Some(vec![]));
    assert!(broker.resolve_enhanced_auth_request(
        req.id,
        BrokerAuthOutcome::Success,
        Some(b"final".to_vec())
    ));
    let req = client
        .next_enhanced_auth_request(2000)
        .await
        .ok_or("verify")?;
    assert_eq!(req.phase, ClientAuthPhase::Verify);
    assert_eq!(req.data.as_deref(), Some(&b"final"[..]));
    assert!(!client.is_connected());
    assert!(client.resolve_enhanced_auth_request(req.id, true, None));
    assert!(matches!(
        operation.wait(2000).await?,
        Some(OperationResult::Connected { .. })
    ));
    client.disconnect().await?;
    broker.stop().await?;
    Ok(())
}
