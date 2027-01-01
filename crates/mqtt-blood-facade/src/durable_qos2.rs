//! Opt-in durable foreign QoS 2 facade. It owns no transport or TLS.
//! Caller attestations are not proof of storage health or I/O quiescence.

use crate::foreign_qos2::SessionPermit;
use mqtt_client_blocking::durable_foreign_qos2 as core;
use std::sync::{Arc, Mutex};

/// Errors specific to the opt-in durable API; existing facade errors are unchanged.
#[derive(Debug, thiserror::Error, uniffi::Error)]
#[uniffi(flat_error)]
pub enum DurableQos2Error {
    #[error("durable foreign QoS 2 is unsupported on this platform")]
    UnsupportedPlatform,
    #[error("storage remediation and old-I/O quiescence attestations are required")]
    MissingAttestation,
    #[error("durable QoS 2 capacity exhausted")]
    Capacity,
    #[error("durable QoS 2: {0}")]
    Failure(String),
}

fn map_error(value: core::DurableError) -> DurableQos2Error {
    match value {
        core::DurableError::UnsupportedPlatform => DurableQos2Error::UnsupportedPlatform,
        core::DurableError::MissingAttestation => DurableQos2Error::MissingAttestation,
        core::DurableError::Capacity => DurableQos2Error::Capacity,
        other => DurableQos2Error::Failure(other.to_string()),
    }
}
fn lock_error(_: impl std::fmt::Display) -> DurableQos2Error {
    DurableQos2Error::Failure("durable owner lock unavailable".into())
}

/// The peer label is a caller assertion, not endpoint authentication.
#[derive(Clone, uniffi::Record)]
pub struct DurableQos2Config {
    pub mqtt5: bool,
    pub client_id: String,
    pub peer_label: String,
    pub max_in_flight: u32,
    pub max_bytes: u32,
}
impl From<DurableQos2Config> for core::DurableConfig {
    fn from(value: DurableQos2Config) -> Self {
        Self {
            mqtt5: value.mqtt5,
            client_id: value.client_id,
            peer_label: value.peer_label,
            max_in_flight: value.max_in_flight,
            max_bytes: value.max_bytes,
        }
    }
}
#[derive(Clone, uniffi::Record)]
pub struct DurableQos2Write {
    pub id: u64,
    pub bytes: Vec<u8>,
}
#[derive(Clone, uniffi::Record)]
pub struct DurableQos2ConnectWrite {
    pub generation: u64,
    pub id: u64,
    pub bytes: Vec<u8>,
}
#[derive(Clone, uniffi::Enum)]
pub enum DurableQos2Event {
    Connected { session_present: bool },
    SessionLost,
    Progress,
}
#[derive(Clone, uniffi::Enum)]
pub enum DurableQos2DeliveryKind {
    Published,
    Recovered { pubrec_may_have_been_sent: bool },
}
#[derive(Clone, uniffi::Enum)]
pub enum DurableQos2OutcomeKind {
    Published,
    Rejected {
        reason: u8,
    },
    UnknownEffect {
        reason: Option<u8>,
        may_have_been_sent: bool,
    },
}
#[derive(Clone, uniffi::Record)]
pub struct DurableQos2Delivery {
    pub id: u64,
    pub topic: String,
    pub payload: Vec<u8>,
    pub kind: DurableQos2DeliveryKind,
}
#[derive(Clone, uniffi::Record)]
pub struct DurableQos2Outcome {
    pub operation: u64,
    pub kind: DurableQos2OutcomeKind,
}
#[derive(Clone, uniffi::Record)]
pub struct DurableQos2HeldMessage {
    pub id: u64,
    pub topic: String,
    pub payload: Vec<u8>,
    pub pubrec_may_have_been_sent: bool,
}
#[derive(Clone, uniffi::Record)]
pub struct DurableQos2PendingOperation {
    pub operation: u64,
    pub topic: String,
    pub payload: Vec<u8>,
    pub may_have_been_sent: bool,
}
#[derive(Clone, uniffi::Record)]
pub struct DurableQos2Snapshot {
    pub last_operation_id: u64,
    pub last_delivery_id: u64,
    pub fenced: bool,
    pub input_uncertain: bool,
    pub deliveries: Vec<DurableQos2Delivery>,
    pub outcomes: Vec<DurableQos2Outcome>,
    pub held_messages: Vec<DurableQos2HeldMessage>,
    pub pending_operations: Vec<DurableQos2PendingOperation>,
}
macro_rules! redacted_debug { ($($ty:ty),* $(,)?) => {$ (
    impl std::fmt::Debug for $ty {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(concat!(stringify!($ty), "([REDACTED])"))
        }
    }
)*}; }
redacted_debug!(
    DurableQos2Config,
    DurableQos2Write,
    DurableQos2ConnectWrite,
    DurableQos2Event,
    DurableQos2DeliveryKind,
    DurableQos2OutcomeKind,
    DurableQos2Delivery,
    DurableQos2Outcome,
    DurableQos2HeldMessage,
    DurableQos2PendingOperation,
    DurableQos2Snapshot,
    DurableQos2Session,
    DurableQos2Export
);

fn snapshot(value: core::Snapshot) -> DurableQos2Snapshot {
    DurableQos2Snapshot {
        last_operation_id: value.last_operation_id,
        last_delivery_id: value.last_delivery_id,
        fenced: value.fenced,
        input_uncertain: value.input_uncertain,
        deliveries: value
            .deliveries
            .into_iter()
            .map(|d| DurableQos2Delivery {
                id: d.id,
                topic: d.topic,
                payload: d.payload,
                kind: match d.kind {
                    core::DeliveryKind::Published => DurableQos2DeliveryKind::Published,
                    core::DeliveryKind::Recovered {
                        pubrec_may_have_been_sent,
                    } => DurableQos2DeliveryKind::Recovered {
                        pubrec_may_have_been_sent,
                    },
                },
            })
            .collect(),
        outcomes: value
            .outcomes
            .into_iter()
            .map(|o| DurableQos2Outcome {
                operation: o.operation,
                kind: match o.kind {
                    core::OutcomeKind::Published => DurableQos2OutcomeKind::Published,
                    core::OutcomeKind::Rejected { reason } => {
                        DurableQos2OutcomeKind::Rejected { reason }
                    }
                    core::OutcomeKind::UnknownEffect {
                        reason,
                        may_have_been_sent,
                    } => DurableQos2OutcomeKind::UnknownEffect {
                        reason,
                        may_have_been_sent,
                    },
                },
            })
            .collect(),
        held_messages: value
            .held_messages
            .into_iter()
            .map(|m| DurableQos2HeldMessage {
                id: m.id,
                topic: m.topic,
                payload: m.payload,
                pubrec_may_have_been_sent: m.pubrec_may_have_been_sent,
            })
            .collect(),
        pending_operations: value
            .pending_operations
            .into_iter()
            .map(|p| DurableQos2PendingOperation {
                operation: p.operation,
                topic: p.topic,
                payload: p.payload,
                may_have_been_sent: p.may_have_been_sent,
            })
            .collect(),
    }
}

/// Experimental opt-in owner. File and socket security remain the caller's duty.
#[derive(uniffi::Object)]
pub struct DurableQos2Session {
    inner: Mutex<Option<core::DurableQos2Driver>>,
    _permit: Mutex<Option<SessionPermit>>,
}
impl DurableQos2Session {
    fn with<T>(
        &self,
        f: impl FnOnce(&mut core::DurableQos2Driver) -> Result<T, core::DurableError>,
    ) -> Result<T, DurableQos2Error> {
        let mut slot = self.inner.lock().map_err(lock_error)?;
        let driver = slot
            .as_mut()
            .ok_or_else(|| DurableQos2Error::Failure("durable session is closed".into()))?;
        f(driver).map_err(map_error)
    }
}
#[uniffi::export]
impl DurableQos2Session {
    /// A new absolute direct file path on already healthy storage; never replaces a file.
    #[uniffi::constructor]
    pub fn create_new(
        path: String,
        config: DurableQos2Config,
    ) -> Result<Arc<Self>, DurableQos2Error> {
        if !cfg!(target_os = "linux") {
            return Err(DurableQos2Error::UnsupportedPlatform);
        }
        let permit = SessionPermit::acquire()
            .map_err(|error| DurableQos2Error::Failure(error.to_string()))?;
        let driver =
            core::DurableQos2Driver::create_new(&path, config.into()).map_err(map_error)?;
        Ok(Arc::new(Self {
            inner: Mutex::new(Some(driver)),
            _permit: Mutex::new(Some(permit)),
        }))
    }
    /// Both booleans are explicit caller attestations, not checks performed by Rust.
    #[uniffi::constructor]
    pub fn recover_existing(
        path: String,
        config: DurableQos2Config,
        storage_revalidated: bool,
        old_io_quiesced: bool,
    ) -> Result<Arc<Self>, DurableQos2Error> {
        if !cfg!(target_os = "linux") {
            return Err(DurableQos2Error::UnsupportedPlatform);
        }
        let permit = SessionPermit::acquire()
            .map_err(|error| DurableQos2Error::Failure(error.to_string()))?;
        let driver = core::DurableQos2Driver::recover_existing(
            &path,
            config.into(),
            storage_revalidated,
            old_io_quiesced,
        )
        .map_err(map_error)?;
        Ok(Arc::new(Self {
            inner: Mutex::new(Some(driver)),
            _permit: Mutex::new(Some(permit)),
        }))
    }
    pub fn start_connect(
        &self,
        clean: bool,
        expiry: Option<u32>,
    ) -> Result<DurableQos2ConnectWrite, DurableQos2Error> {
        self.with(|d| d.start_connect(clean, expiry))
            .map(|w| DurableQos2ConnectWrite {
                generation: w.generation,
                id: w.id,
                bytes: w.bytes,
            })
    }
    pub fn begin_read(&self, generation: u64) -> Result<u64, DurableQos2Error> {
        self.with(|d| d.begin_read(generation))
    }
    pub fn input_remaining(&self, generation: u64) -> Result<u32, DurableQos2Error> {
        self.with(|d| d.input_remaining(generation))
    }
    pub fn complete_read(
        &self,
        generation: u64,
        id: u64,
        bytes: Vec<u8>,
    ) -> Result<bool, DurableQos2Error> {
        self.with(|d| d.complete_read(generation, id, &bytes))
    }
    pub fn complete_write(
        &self,
        generation: u64,
        id: u64,
        accepted: bool,
    ) -> Result<bool, DurableQos2Error> {
        self.with(|d| d.complete_write(generation, id, accepted))
    }
    pub fn publish(
        &self,
        generation: u64,
        operation: u64,
        topic: String,
        payload: Vec<u8>,
    ) -> Result<(), DurableQos2Error> {
        self.with(|d| d.publish(generation, operation, topic, payload))
    }
    pub fn next_write(
        &self,
        generation: u64,
    ) -> Result<Option<DurableQos2Write>, DurableQos2Error> {
        Ok(self
            .with(|d| d.next_write(generation))?
            .map(|w| DurableQos2Write {
                id: w.id,
                bytes: w.bytes,
            }))
    }
    pub fn poll(&self, generation: u64) -> Result<Option<DurableQos2Event>, DurableQos2Error> {
        Ok(self.with(|d| d.poll(generation))?.map(|e| match e {
            core::Event::Connected { session_present } => {
                DurableQos2Event::Connected { session_present }
            }
            core::Event::SessionLost => DurableQos2Event::SessionLost,
            core::Event::Progress => DurableQos2Event::Progress,
        }))
    }
    pub fn begin_retirement(&self, generation: u64) -> Result<(), DurableQos2Error> {
        self.with(|d| d.begin_retirement(generation))
    }
    /// Call only after all old I/O is fenced, closed and joined.
    pub fn acknowledge_retired(&self, generation: u64) -> Result<(), DurableQos2Error> {
        self.with(|d| d.acknowledge_retired(generation))
    }
    pub fn snapshot(&self) -> Result<DurableQos2Snapshot, DurableQos2Error> {
        Ok(snapshot(self.with(|d| d.snapshot())?))
    }
    pub fn acknowledge_delivery(&self, id: u64) -> Result<(), DurableQos2Error> {
        self.with(|d| d.acknowledge_delivery(id))
    }
    pub fn acknowledge_outcome(&self, operation: u64) -> Result<(), DurableQos2Error> {
        self.with(|d| d.acknowledge_outcome(operation))
    }
    pub fn acknowledge_uncertain_input(&self) -> Result<(), DurableQos2Error> {
        self.with(|d| d.acknowledge_uncertain_input())
    }
    pub fn fence_session(&self) -> Result<(), DurableQos2Error> {
        self.with(|d| d.fence_session())
    }
    pub fn abandon_operation(&self, operation: u64) -> Result<(), DurableQos2Error> {
        self.with(|d| d.abandon_operation(operation))
    }
    pub fn recover_held(&self, id: u64) -> Result<(), DurableQos2Error> {
        self.with(|d| d.recover_held(id))
    }
    pub fn reset_uncertain(&self) -> Result<(), DurableQos2Error> {
        self.with(|d| d.reset_uncertain())
    }
    /// Release the journal lock after explicit retirement; no socket is closed here.
    pub fn close(&self) -> Result<(), DurableQos2Error> {
        let mut slot = self.inner.lock().map_err(lock_error)?;
        if let Some(driver) = slot.as_ref()
            && !driver.can_close()
        {
            return Err(DurableQos2Error::Failure(
                "retire and join old I/O before close".into(),
            ));
        }
        slot.take();
        self._permit.lock().map_err(lock_error)?.take();
        Ok(())
    }
}

/// A validated, locked, read-only view; it cannot ACK or resume a session.
#[derive(uniffi::Object)]
pub struct DurableQos2Export {
    inner: Mutex<Option<core::DurableQos2Export>>,
    _permit: Mutex<Option<SessionPermit>>,
}
#[uniffi::export]
impl DurableQos2Export {
    #[uniffi::constructor]
    pub fn open(
        path: String,
        config: DurableQos2Config,
        storage_revalidated: bool,
        old_io_quiesced: bool,
    ) -> Result<Arc<Self>, DurableQos2Error> {
        if !cfg!(target_os = "linux") {
            return Err(DurableQos2Error::UnsupportedPlatform);
        }
        let permit = SessionPermit::acquire()
            .map_err(|error| DurableQos2Error::Failure(error.to_string()))?;
        let view = core::DurableQos2Export::open(
            &path,
            config.into(),
            storage_revalidated,
            old_io_quiesced,
        )
        .map_err(map_error)?;
        Ok(Arc::new(Self {
            inner: Mutex::new(Some(view)),
            _permit: Mutex::new(Some(permit)),
        }))
    }
    pub fn snapshot(&self) -> Result<DurableQos2Snapshot, DurableQos2Error> {
        let guard = self.inner.lock().map_err(lock_error)?;
        let view = guard
            .as_ref()
            .ok_or_else(|| DurableQos2Error::Failure("durable export is closed".into()))?;
        Ok(snapshot(view.snapshot().map_err(map_error)?))
    }
    pub fn close(&self) -> Result<(), DurableQos2Error> {
        self.inner.lock().map_err(lock_error)?.take();
        self._permit.lock().map_err(lock_error)?.take();
        Ok(())
    }
}
