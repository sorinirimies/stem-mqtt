//! Real-broker MQTT 5 session expiry interoperability for the ordinary client.
#![allow(clippy::unwrap_used)]

use mqtt_blood_facade::{Broker, BrokerEvent};
use mqtt_client::{ConnectOptions, MqttClient, MqttVersion, QoS};

#[tokio::test]
async fn mqtt5_expiry_controls_real_broker_session_and_subscription_resume() {
    let broker = Broker::new("127.0.0.1".into(), 0, true);
    broker.enable_event_queue(64, 4096).unwrap();
    broker.start().await.unwrap();
    let port = broker.bound_port().unwrap();
    let publisher = MqttClient::new(ConnectOptions::new(
        "127.0.0.1",
        port,
        "expiry-publisher",
        MqttVersion::V5,
    ));
    publisher.connect().await.unwrap();

    for (name, expiry, should_resume) in [
        ("omitted", None, false),
        ("zero", Some(0), false),
        ("positive", Some(60), true),
        ("maximum", Some(u32::MAX), true),
    ] {
        let mut options =
            ConnectOptions::new("127.0.0.1", port, format!("expiry-{name}"), MqttVersion::V5);
        options.clean_start = false;
        let subscriber = MqttClient::new(options);
        subscriber.enable_message_queue(8);
        subscriber.set_session_expiry_interval(expiry).unwrap();
        assert!(
            !subscriber.connect().await.unwrap().session_present,
            "{name}"
        );
        let topic = format!("expiry/{name}");
        subscriber
            .subscribe(topic.clone(), QoS::AtLeastOnce)
            .await
            .unwrap();
        subscriber.disconnect().await.unwrap();
        // Observe the broker's post-detach event before publishing offline.
        // DISCONNECT write completion alone does not prove broker processing.
        let expected_id = format!("expiry-{name}");
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                let event = broker.next_event(2000).await.expect("broker disconnect event");
                if matches!(event, BrokerEvent::ClientDisconnected { client_id, .. } if client_id == expected_id) {
                    break;
                }
            }
        }).await.expect("broker did not detach the subscriber");
        publisher
            .publish(topic.clone(), vec![21], QoS::AtLeastOnce, false)
            .await
            .unwrap();

        let resumed = subscriber.connect().await.unwrap();
        assert_eq!(resumed.session_present, should_resume, "{name}");
        let offline = subscriber
            .next_message(if should_resume { 2000 } else { 200 })
            .await;
        if should_resume {
            assert_eq!(offline.unwrap().payload, vec![21], "{name} offline queue");
        } else {
            assert!(
                offline.is_none(),
                "{name} unexpectedly retained an offline message"
            );
        }
        // No re-subscribe: the live message independently demonstrates whether
        // the broker retained the prior subscription, not just its CONNACK bit.
        publisher
            .publish(topic, vec![42], QoS::AtLeastOnce, false)
            .await
            .unwrap();
        let message = subscriber
            .next_message(if should_resume { 2000 } else { 200 })
            .await;
        if should_resume {
            assert_eq!(message.unwrap().payload, vec![42], "{name}");
        } else {
            assert!(
                message.is_none(),
                "{name} retained a subscription unexpectedly"
            );
        }
        subscriber.disconnect().await.unwrap();
    }
    publisher.disconnect().await.unwrap();
    broker.stop().await.unwrap();
}
