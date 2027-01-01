//! Bounded non-waiting bridges for broker notifications.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::{Mutex, mpsc};

use crate::FacadeError;

const MAX_QUEUE_CAPACITY: u32 = 4096;

/// One message accepted by the broker, including payload.
#[derive(Debug, Clone, uniffi::Record)]
pub struct Observation {
    /// Publishing client ID, including for Last Wills.
    pub client_id: String,
    /// MQTT topic name.
    pub topic: String,
    /// Message payload.
    pub payload: Vec<u8>,
    /// Published QoS, 0 to 2.
    pub qos: u8,
    /// Whether this publication was retained.
    pub retain: bool,
}

/// Broker notification, without the message payload.
#[derive(Debug, Clone, uniffi::Enum)]
pub enum BrokerEvent {
    /// A client attached.
    ClientConnected { client_id: String },
    /// A client disconnected.
    ClientDisconnected { client_id: String, reason: String },
    /// A message was published. Use observations when the payload is needed.
    MessagePublished {
        client_id: String,
        topic: String,
        qos: u8,
    },
}

#[derive(Debug)]
pub(crate) struct Queue<T> {
    receiver: Mutex<mpsc::Receiver<T>>,
    dropped: Arc<AtomicU64>,
}

#[derive(Debug)]
struct Sender<T> {
    tx: mpsc::Sender<T>,
    dropped: Arc<AtomicU64>,
    max_event_bytes: usize,
}

impl<T> Sender<T> {
    // The Rust broker has already allocated the callback arguments by this
    // point. This never waits for a consumer or enters foreign code.
    fn send(&self, item: T, bytes: Option<usize>) {
        if bytes.is_none_or(|n| n > self.max_event_bytes) || self.tx.try_send(item).is_err() {
            let mut current = self.dropped.load(Ordering::Relaxed);
            while current != u64::MAX {
                match self.dropped.compare_exchange_weak(
                    current,
                    current + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(actual) => current = actual,
                }
            }
        }
    }
}

impl<T> Queue<T> {
    fn channel(capacity: u32, max_event_bytes: u32) -> Result<(Arc<Self>, Sender<T>), FacadeError> {
        if capacity == 0 || capacity > MAX_QUEUE_CAPACITY || max_event_bytes == 0 {
            return Err(FacadeError::Broker(
                "notification capacity must be 1..=4096 and max_event_bytes must be nonzero".into(),
            ));
        }
        let (tx, rx) = mpsc::channel(capacity as usize);
        let dropped = Arc::new(AtomicU64::new(0));
        Ok((
            Arc::new(Self {
                receiver: Mutex::new(rx),
                dropped: dropped.clone(),
            }),
            Sender {
                tx,
                dropped,
                max_event_bytes: max_event_bytes as usize,
            },
        ))
    }

    pub(crate) async fn next(&self, timeout_ms: u32) -> Option<T> {
        tokio::time::timeout(Duration::from_millis(u64::from(timeout_ms)), async {
            self.receiver.lock().await.recv().await
        })
        .await
        .ok()
        .flatten()
    }

    pub(crate) fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

impl mqtt_broker::MqttMessageObserver for Sender<Observation> {
    fn on_message(&self, client_id: String, message: mqtt_broker::ObservedMessage) {
        let bytes = client_id
            .len()
            .checked_add(message.topic.len())
            .and_then(|n| n.checked_add(message.payload.len()));
        self.send(
            Observation {
                client_id,
                topic: message.topic,
                payload: message.payload,
                qos: mqtt_client::QoS::from(message.qos).as_u8(),
                retain: message.retain,
            },
            bytes,
        );
    }
}

impl mqtt_broker::MqttBrokerEventListener for Sender<BrokerEvent> {
    fn on_client_connected(&self, client_id: String) {
        let bytes = Some(client_id.len());
        self.send(BrokerEvent::ClientConnected { client_id }, bytes);
    }
    fn on_client_disconnected(&self, client_id: String, reason: String) {
        let bytes = client_id.len().checked_add(reason.len());
        self.send(BrokerEvent::ClientDisconnected { client_id, reason }, bytes);
    }
    fn on_message_published(&self, client_id: String, topic: String, qos: mqtt_broker::QoS) {
        let bytes = client_id.len().checked_add(topic.len());
        self.send(
            BrokerEvent::MessagePublished {
                client_id,
                topic,
                qos: mqtt_client::QoS::from(qos).as_u8(),
            },
            bytes,
        );
    }
}

type ObservationBridge = (
    Arc<Queue<Observation>>,
    Arc<dyn mqtt_broker::MqttMessageObserver>,
);
type EventBridge = (
    Arc<Queue<BrokerEvent>>,
    Arc<dyn mqtt_broker::MqttBrokerEventListener>,
);

pub(crate) fn observation_queue(
    capacity: u32,
    max_bytes: u32,
) -> Result<ObservationBridge, FacadeError> {
    let (queue, sender) = Queue::channel(capacity, max_bytes)?;
    Ok((queue, Arc::new(sender)))
}

pub(crate) fn event_queue(capacity: u32, max_bytes: u32) -> Result<EventBridge, FacadeError> {
    let (queue, sender) = Queue::channel(capacity, max_bytes)?;
    Ok((queue, Arc::new(sender)))
}
