//! Opt-in, callback-free durable QoS 2 experiment for foreign-owned transport.
//!
//! Linux only. Other targets expose the same types and return
//! [`DurableError::UnsupportedPlatform`] from creation/recovery/export.
//! This narrow subset has no subscriptions, keepalive, credentials, Will,
//! retain or MQTT 5 message properties. The caller must fence, close and join
//! every old foreign operation, process, task, inherited descriptor and buffered
//! write before claiming quiescence. It must independently remediate storage
//! after unclean exit or I/O error. Assertions cannot prove either condition.
//! The bounded append-only journal has no compaction and eventually backpressures
//! all new work. Delivery and outcomes persist until explicit application ACK;
//! external exactly-once effects require application atomicity or idempotency.

#[derive(Clone, Debug)]
pub struct DurableConfig {
    pub mqtt5: bool,
    pub client_id: String,
    /// A caller assertion, not endpoint authentication.
    pub peer_label: String,
    pub max_in_flight: u32,
    pub max_bytes: u32,
}

#[derive(Debug, thiserror::Error)]
pub enum DurableError {
    #[error("durable foreign QoS 2 is unavailable on this platform")]
    UnsupportedPlatform,
    #[error("recovery requires explicit storage and old-I/O attestations")]
    MissingAttestation,
    #[error("durable QoS 2 capacity exhausted; retire and resolve pending effects")]
    Capacity,
    #[error("invalid durable QoS 2 state or packet")]
    State,
    #[error("durable storage: {0}")]
    Storage(String),
}

#[derive(Clone)]
pub struct WriteRequest {
    pub id: u64,
    pub bytes: Vec<u8>,
}
#[derive(Clone)]
pub struct ConnectWrite {
    pub generation: u64,
    pub id: u64,
    pub bytes: Vec<u8>,
}
#[derive(Clone, Copy, Debug)]
pub enum Event {
    Connected { session_present: bool },
    SessionLost,
    Progress,
}
#[derive(Clone, Copy, Debug)]
pub enum OutcomeKind {
    Published,
    Rejected {
        reason: u8,
    },
    UnknownEffect {
        reason: Option<u8>,
        may_have_been_sent: bool,
    },
}
#[derive(Clone, Copy, Debug)]
pub enum DeliveryKind {
    Published,
    Recovered { pubrec_may_have_been_sent: bool },
}
#[derive(Clone)]
pub struct Delivery {
    pub id: u64,
    pub topic: String,
    pub payload: Vec<u8>,
    pub kind: DeliveryKind,
}
#[derive(Clone, Debug)]
pub struct Outcome {
    pub operation: u64,
    pub kind: OutcomeKind,
}
#[derive(Clone)]
pub struct HeldMessage {
    pub id: u64,
    pub topic: String,
    pub payload: Vec<u8>,
    pub pubrec_may_have_been_sent: bool,
}
#[derive(Clone)]
pub struct PendingOperation {
    pub operation: u64,
    pub topic: String,
    pub payload: Vec<u8>,
    pub may_have_been_sent: bool,
}
#[derive(Clone)]
pub struct Snapshot {
    /// Highest admitted operation ID, including acknowledged outcomes; zero if none.
    pub last_operation_id: u64,
    /// Highest assigned delivery ID, including acknowledged deliveries; zero if none.
    pub last_delivery_id: u64,
    pub fenced: bool,
    pub input_uncertain: bool,
    pub deliveries: Vec<Delivery>,
    pub outcomes: Vec<Outcome>,
    pub held_messages: Vec<HeldMessage>,
    pub pending_operations: Vec<PendingOperation>,
}
macro_rules! redacted_debug { ($($ty:ty),* $(,)?) => {$ (
    impl std::fmt::Debug for $ty {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(concat!(stringify!($ty), "([REDACTED])"))
        }
    }
)*}; }
redacted_debug!(
    WriteRequest,
    ConnectWrite,
    Delivery,
    HeldMessage,
    PendingOperation,
    Snapshot,
    DurableQos2Driver,
    DurableQos2Export
);

pub struct DurableQos2Driver {
    #[cfg(target_os = "linux")]
    inner: crate::foreign_qos2_durable_wire::DurableWire,
}
pub struct DurableQos2Export {
    #[cfg(target_os = "linux")]
    inner: crate::foreign_qos2_durable_store::RecoveryExport,
}

#[cfg(target_os = "linux")]
mod platform {
    use super::*;
    use crate::{
        foreign_qos2_durable_model::{self as model, ModelError, Version},
        foreign_qos2_durable_store::{Config, DurableStore, QuiescedForeignIo, StoreError},
        foreign_qos2_durable_wire::{DurableWire, WireError, WireEvent},
        foreign_qos2_journal::RevalidatedStorage,
    };
    use std::path::Path;
    fn config(value: DurableConfig) -> Config {
        Config {
            version: if value.mqtt5 {
                Version::V5
            } else {
                Version::V311
            },
            client_id: value.client_id,
            peer_label: value.peer_label,
            max_in_flight: value.max_in_flight as usize,
            max_bytes: value.max_bytes as usize,
        }
    }
    fn storage_error(error: StoreError) -> DurableError {
        match error {
            StoreError::Capacity | StoreError::Transition(ModelError::Capacity) => {
                DurableError::Capacity
            }
            StoreError::Transition(_) => DurableError::State,
            other => DurableError::Storage(other.to_string()),
        }
    }
    fn error(error: WireError) -> DurableError {
        match error {
            WireError::Capacity | WireError::Model(ModelError::Capacity) => DurableError::Capacity,
            WireError::Store(error) => storage_error(error),
            WireError::State | WireError::Wire | WireError::Model(_) | WireError::Exhausted => {
                DurableError::State
            }
        }
    }
    fn snapshot(state: &model::DurableModel) -> Snapshot {
        Snapshot {
            last_operation_id: state.last_operation_id(),
            last_delivery_id: state.last_delivery_id(),
            fenced: state.is_fenced(),
            input_uncertain: state.input_uncertain(),
            deliveries: state
                .deliveries()
                .iter()
                .map(|(id, item)| Delivery {
                    id: *id,
                    topic: item.topic.clone(),
                    payload: item.payload.clone(),
                    kind: match item.kind {
                        model::DeliveryKind::Published => DeliveryKind::Published,
                        model::DeliveryKind::Recovered {
                            pubrec_may_have_been_sent,
                        } => DeliveryKind::Recovered {
                            pubrec_may_have_been_sent,
                        },
                    },
                })
                .collect(),
            outcomes: state
                .outcomes()
                .iter()
                .map(|(operation, item)| Outcome {
                    operation: *operation,
                    kind: match item {
                        model::Outcome::Published => OutcomeKind::Published,
                        model::Outcome::Rejected { reason } => {
                            OutcomeKind::Rejected { reason: *reason }
                        }
                        model::Outcome::UnknownEffect {
                            reason,
                            may_have_been_sent,
                        } => OutcomeKind::UnknownEffect {
                            reason: *reason,
                            may_have_been_sent: *may_have_been_sent,
                        },
                    },
                })
                .collect(),
            held_messages: state
                .held_inbound_with_attempt()
                .map(|(_, id, topic, payload, sent)| HeldMessage {
                    id,
                    topic: topic.to_owned(),
                    payload: payload.to_vec(),
                    pubrec_may_have_been_sent: sent,
                })
                .collect(),
            pending_operations: state
                .outbound_with_attempt()
                .map(|(operation, _, topic, payload, sent)| PendingOperation {
                    operation,
                    topic: topic.to_owned(),
                    payload: payload.to_vec(),
                    may_have_been_sent: sent,
                })
                .collect(),
        }
    }
    impl DurableQos2Driver {
        /// Exclusively create a new absolute journal path on healthy storage.
        pub fn create_new(path: &str, value: DurableConfig) -> Result<Self, DurableError> {
            let store =
                DurableStore::create_new(Path::new(path), config(value)).map_err(storage_error)?;
            Ok(Self {
                inner: DurableWire::new(store).map_err(error)?,
            })
        }
        /// Assertions are explicit caller responsibilities, not verification.
        pub fn recover_existing(
            path: &str,
            value: DurableConfig,
            storage_revalidated: bool,
            old_io_quiesced: bool,
        ) -> Result<Self, DurableError> {
            if !storage_revalidated || !old_io_quiesced {
                return Err(DurableError::MissingAttestation);
            }
            let store = DurableStore::recover(
                Path::new(path),
                &config(value),
                RevalidatedStorage::caller_attests_remediated(),
                QuiescedForeignIo::caller_attests_quiesced(),
            )
            .map_err(storage_error)?;
            Ok(Self {
                inner: DurableWire::new(store).map_err(error)?,
            })
        }
        pub fn start_connect(
            &mut self,
            clean: bool,
            expiry: Option<u32>,
        ) -> Result<ConnectWrite, DurableError> {
            let (generation, request) = self.inner.start_connect(clean, expiry).map_err(error)?;
            Ok(ConnectWrite {
                generation,
                id: request.id,
                bytes: request.bytes,
            })
        }
        pub fn begin_read(&mut self, generation: u64) -> Result<u64, DurableError> {
            self.inner.begin_read(generation).map_err(error)
        }
        pub fn input_remaining(&self, generation: u64) -> Result<u32, DurableError> {
            Ok(self.inner.input_remaining(generation).map_err(error)? as u32)
        }
        pub fn complete_read(
            &mut self,
            generation: u64,
            id: u64,
            bytes: &[u8],
        ) -> Result<bool, DurableError> {
            self.inner
                .complete_read(generation, id, bytes)
                .map_err(error)
        }
        pub fn complete_write(
            &mut self,
            generation: u64,
            id: u64,
            accepted: bool,
        ) -> Result<bool, DurableError> {
            self.inner
                .complete_write(generation, id, accepted)
                .map_err(error)
        }
        pub fn publish(
            &mut self,
            generation: u64,
            operation: u64,
            topic: String,
            payload: Vec<u8>,
        ) -> Result<(), DurableError> {
            self.inner
                .publish(generation, operation, topic, payload)
                .map_err(error)
        }
        pub fn next_write(
            &mut self,
            generation: u64,
        ) -> Result<Option<WriteRequest>, DurableError> {
            Ok(self
                .inner
                .next_write(generation)
                .map_err(error)?
                .map(|w| WriteRequest {
                    id: w.id,
                    bytes: w.bytes,
                }))
        }
        pub fn poll(&mut self, generation: u64) -> Result<Option<Event>, DurableError> {
            Ok(self
                .inner
                .poll(generation)
                .map_err(error)?
                .map(|event| match event {
                    WireEvent::Connected { session_present } => {
                        Event::Connected { session_present }
                    }
                    WireEvent::SessionLost => Event::SessionLost,
                    WireEvent::Progress => Event::Progress,
                }))
        }
        pub fn begin_retirement(&mut self, generation: u64) -> Result<(), DurableError> {
            self.inner.begin_retirement(generation).map_err(error)
        }
        /// The caller attests all foreign operations have stopped and joined.
        pub fn acknowledge_retired(&mut self, generation: u64) -> Result<(), DurableError> {
            self.inner.acknowledge_retired(generation).map_err(error)
        }
        pub fn snapshot(&self) -> Result<Snapshot, DurableError> {
            Ok(snapshot(self.inner.state().map_err(error)?))
        }
        pub fn acknowledge_delivery(&mut self, id: u64) -> Result<(), DurableError> {
            self.inner.acknowledge_delivery(id).map_err(error)
        }
        pub fn acknowledge_outcome(&mut self, operation: u64) -> Result<(), DurableError> {
            self.inner.acknowledge_outcome(operation).map_err(error)
        }
        pub fn acknowledge_uncertain_input(&mut self) -> Result<(), DurableError> {
            self.inner.acknowledge_uncertain_input().map_err(error)
        }
        pub fn fence_session(&mut self) -> Result<(), DurableError> {
            self.inner.fence_session().map_err(error)
        }
        pub fn abandon_operation(&mut self, operation: u64) -> Result<(), DurableError> {
            let packet = self
                .inner
                .state()
                .map_err(error)?
                .unsettled_outbound()
                .into_iter()
                .find(|(id, _)| *id == operation)
                .map(|(_, packet)| packet)
                .ok_or(DurableError::State)?;
            self.inner.abandon_outbound(packet).map_err(error)
        }
        pub fn recover_held(&mut self, id: u64) -> Result<(), DurableError> {
            let packet = self
                .inner
                .state()
                .map_err(error)?
                .held_inbound()
                .find(|(_, delivery, _, _)| *delivery == id)
                .map(|(packet, _, _, _)| packet)
                .ok_or(DurableError::State)?;
            self.inner.recover_held(packet).map_err(error)
        }
        pub fn reset_uncertain(&mut self) -> Result<(), DurableError> {
            self.inner.reset_uncertain().map_err(error)
        }
        pub fn can_close(&self) -> bool {
            self.inner.can_close()
        }
    }
    impl DurableQos2Export {
        pub fn open(
            path: &str,
            value: DurableConfig,
            storage_revalidated: bool,
            old_io_quiesced: bool,
        ) -> Result<Self, DurableError> {
            if !storage_revalidated || !old_io_quiesced {
                return Err(DurableError::MissingAttestation);
            }
            let inner = DurableStore::export_read_only(
                Path::new(path),
                &config(value),
                RevalidatedStorage::caller_attests_remediated(),
                QuiescedForeignIo::caller_attests_quiesced(),
            )
            .map_err(storage_error)?;
            Ok(Self { inner })
        }
        pub fn snapshot(&self) -> Result<Snapshot, DurableError> {
            Ok(snapshot(self.inner.state().map_err(storage_error)?))
        }
    }
}

#[cfg(not(target_os = "linux"))]
mod unsupported {
    use super::*;
    fn unavailable<T>() -> Result<T, DurableError> {
        Err(DurableError::UnsupportedPlatform)
    }
    impl DurableQos2Driver {
        pub fn create_new(_: &str, _: DurableConfig) -> Result<Self, DurableError> {
            unavailable()
        }
        pub fn recover_existing(
            _: &str,
            _: DurableConfig,
            _: bool,
            _: bool,
        ) -> Result<Self, DurableError> {
            unavailable()
        }
        pub fn start_connect(
            &mut self,
            _: bool,
            _: Option<u32>,
        ) -> Result<ConnectWrite, DurableError> {
            unavailable()
        }
        pub fn begin_read(&mut self, _: u64) -> Result<u64, DurableError> {
            unavailable()
        }
        pub fn input_remaining(&self, _: u64) -> Result<u32, DurableError> {
            unavailable()
        }
        pub fn complete_read(&mut self, _: u64, _: u64, _: &[u8]) -> Result<bool, DurableError> {
            unavailable()
        }
        pub fn complete_write(&mut self, _: u64, _: u64, _: bool) -> Result<bool, DurableError> {
            unavailable()
        }
        pub fn publish(
            &mut self,
            _: u64,
            _: u64,
            _: String,
            _: Vec<u8>,
        ) -> Result<(), DurableError> {
            unavailable()
        }
        pub fn next_write(&mut self, _: u64) -> Result<Option<WriteRequest>, DurableError> {
            unavailable()
        }
        pub fn poll(&mut self, _: u64) -> Result<Option<Event>, DurableError> {
            unavailable()
        }
        pub fn begin_retirement(&mut self, _: u64) -> Result<(), DurableError> {
            unavailable()
        }
        pub fn acknowledge_retired(&mut self, _: u64) -> Result<(), DurableError> {
            unavailable()
        }
        pub fn snapshot(&self) -> Result<Snapshot, DurableError> {
            unavailable()
        }
        pub fn acknowledge_delivery(&mut self, _: u64) -> Result<(), DurableError> {
            unavailable()
        }
        pub fn acknowledge_outcome(&mut self, _: u64) -> Result<(), DurableError> {
            unavailable()
        }
        pub fn acknowledge_uncertain_input(&mut self) -> Result<(), DurableError> {
            unavailable()
        }
        pub fn fence_session(&mut self) -> Result<(), DurableError> {
            unavailable()
        }
        pub fn abandon_operation(&mut self, _: u64) -> Result<(), DurableError> {
            unavailable()
        }
        pub fn recover_held(&mut self, _: u64) -> Result<(), DurableError> {
            unavailable()
        }
        pub fn reset_uncertain(&mut self) -> Result<(), DurableError> {
            unavailable()
        }
        pub fn can_close(&self) -> bool {
            false
        }
    }
    impl DurableQos2Export {
        pub fn open(_: &str, _: DurableConfig, _: bool, _: bool) -> Result<Self, DurableError> {
            unavailable()
        }
        pub fn snapshot(&self) -> Result<Snapshot, DurableError> {
            unavailable()
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use bytes::BytesMut;
    use mqtt_proto::{
        MqttVersion,
        ack::SimpleAck,
        connect::{ConnAckPacket, ConnectReasonCode},
        packet::Packet,
        properties::Properties,
    };
    use std::{
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
    };
    static NEXT: AtomicU64 = AtomicU64::new(0);
    struct Dir(PathBuf);
    impl Dir {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "stem-durable-public-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir(&path).expect("create unique test directory");
            Self(path)
        }
        fn path(&self) -> String {
            self.0
                .join("journal")
                .to_str()
                .expect("UTF-8 test path")
                .into()
        }
    }
    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    fn config() -> DurableConfig {
        DurableConfig {
            mqtt5: false,
            client_id: "public-client".into(),
            peer_label: "peer".into(),
            max_in_flight: 2,
            max_bytes: 4096,
        }
    }
    fn receive(driver: &mut DurableQos2Driver, generation: u64, packet: Packet) -> Event {
        let bytes = packet
            .encode(MqttVersion::V311)
            .expect("encode test packet");
        let read = driver.begin_read(generation).expect("begin test read");
        driver
            .complete_read(generation, read, &bytes)
            .expect("complete test read");
        driver
            .poll(generation)
            .expect("poll test event")
            .expect("event available")
    }
    #[test]
    fn public_driver_requires_attestations_and_retains_acknowledged_outcomes() {
        let dir = Dir::new();
        let path = dir.path();
        assert!(matches!(
            DurableQos2Driver::recover_existing(&path, config(), false, true),
            Err(DurableError::MissingAttestation)
        ));
        assert!(matches!(
            DurableQos2Export::open(&path, config(), true, false),
            Err(DurableError::MissingAttestation)
        ));
        assert!(matches!(
            DurableQos2Driver::recover_existing(&path, config(), true, true),
            Err(DurableError::Storage(_))
        ));
        assert!(!std::path::Path::new(&path).exists());
        let mut driver = DurableQos2Driver::create_new(&path, config()).unwrap();
        assert!(matches!(
            DurableQos2Export::open(&path, config(), true, true),
            Err(DurableError::Storage(_))
        ));
        let connect = driver.start_connect(false, None).unwrap();
        let generation = connect.generation;
        assert!(!driver.can_close());
        driver.complete_write(generation, connect.id, true).unwrap();
        assert!(matches!(
            receive(
                &mut driver,
                generation,
                Packet::ConnAck(ConnAckPacket {
                    session_present: false,
                    reason_code: ConnectReasonCode(0),
                    properties: Properties::new()
                })
            ),
            Event::Connected {
                session_present: false
            }
        ));
        driver
            .publish(generation, 42, "topic".into(), vec![1, 2])
            .unwrap();
        let publish = driver.next_write(generation).unwrap().unwrap();
        assert!(
            matches!(Packet::decode(&mut BytesMut::from(publish.bytes.as_slice()), MqttVersion::V311).unwrap(), Some(Packet::Publish(p)) if p.topic == "topic")
        );
        driver.complete_write(generation, publish.id, true).unwrap();
        assert!(matches!(
            receive(
                &mut driver,
                generation,
                Packet::PubRec(SimpleAck::success(1))
            ),
            Event::Progress
        ));
        let rel = driver.next_write(generation).unwrap().unwrap();
        driver.complete_write(generation, rel.id, true).unwrap();
        assert!(matches!(
            receive(
                &mut driver,
                generation,
                Packet::PubComp(SimpleAck::success(1))
            ),
            Event::Progress
        ));
        assert!(matches!(
            driver.snapshot().unwrap().outcomes[0].kind,
            OutcomeKind::Published
        ));
        driver.begin_retirement(generation).unwrap();
        driver.acknowledge_retired(generation).unwrap();
        assert!(driver.can_close());
        drop(driver);
        let mut driver = DurableQos2Driver::recover_existing(&path, config(), true, true).unwrap();
        assert_eq!(driver.snapshot().unwrap().outcomes[0].operation, 42);
        driver.acknowledge_outcome(42).unwrap();
        drop(driver);
        let view = DurableQos2Export::open(&path, config(), true, true).unwrap();
        let snapshot = view.snapshot().unwrap();
        assert!(snapshot.outcomes.is_empty());
        assert_eq!(snapshot.last_operation_id, 42);
        assert_eq!(snapshot.last_delivery_id, 0);
    }
}
