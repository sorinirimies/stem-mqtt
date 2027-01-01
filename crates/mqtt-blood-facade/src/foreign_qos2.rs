//! Experimental callback-free QoS 2 session over foreign-owned I/O.
//! No callbacks, socket ownership, TLS, or foreign thread cancellation.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

const MAX_SESSIONS: usize = 16;
static SESSIONS: AtomicUsize = AtomicUsize::new(0);

pub(crate) struct SessionPermit;
impl SessionPermit {
    pub(crate) fn acquire() -> Result<Self, FacadeError> {
        let mut current = SESSIONS.load(Ordering::Acquire);
        loop {
            if current >= MAX_SESSIONS {
                return Err(err("experimental QoS 2 session limit reached"));
            }
            match SESSIONS.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(Self),
                Err(actual) => current = actual,
            }
        }
    }
}
impl Drop for SessionPermit {
    fn drop(&mut self) {
        SESSIONS.fetch_sub(1, Ordering::AcqRel);
    }
}

use crate::FacadeError;
use mqtt_client_blocking::foreign_qos2::{DriverEvent, ForeignQos2Driver, UnprocessedEvent};

fn err(value: impl std::fmt::Display) -> FacadeError {
    FacadeError::Client(value.to_string())
}

/// One whole ordered frame and its non-reused completion token.
#[derive(Clone, uniffi::Record)]
pub struct ForeignQos2Write {
    pub id: u64,
    pub bytes: Vec<u8>,
}
impl std::fmt::Debug for ForeignQos2Write {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ForeignQos2Write([REDACTED])")
    }
}

/// One observable protocol outcome. Payloads and topics must be treated as sensitive.
#[derive(Clone, uniffi::Enum)]
pub enum ForeignQos2Event {
    Connected { session_present: bool },
    Progress,
    Published { operation: u64 },
    Rejected { operation: u64, reason: u8 },
    UnknownEffect { operation: u64, reason: u8 },
    Message { topic: String, payload: Vec<u8> },
}
impl std::fmt::Debug for ForeignQos2Event {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ForeignQos2Event([REDACTED])")
    }
}

/// An outbound operation explicitly abandoned after retirement.
#[derive(Debug, Clone, uniffi::Record)]
pub struct ForeignQos2Discarded {
    pub operation: u64,
    pub may_have_been_sent: bool,
}

/// A held inbound message recovered without promising application delivery.
#[derive(Clone, uniffi::Record)]
pub struct ForeignQos2Unsettled {
    pub topic: String,
    pub payload: Vec<u8>,
    pub may_have_been_acknowledged: bool,
}
impl std::fmt::Debug for ForeignQos2Unsettled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ForeignQos2Unsettled([REDACTED])")
    }
}

/// An unprocessable received event explicitly transferred to the caller.
#[derive(Clone, uniffi::Enum)]
pub enum ForeignQos2Unprocessed {
    Publish {
        packet_id: u16,
        topic: String,
        payload: Vec<u8>,
    },
    PubRec {
        packet_id: u16,
        reason: u8,
    },
    PubRel {
        packet_id: u16,
        reason: u8,
    },
    PubComp {
        packet_id: u16,
        reason: u8,
    },
}
impl std::fmt::Debug for ForeignQos2Unprocessed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ForeignQos2Unprocessed([REDACTED])")
    }
}

fn event(value: DriverEvent) -> ForeignQos2Event {
    match value {
        DriverEvent::Connected { session_present } => {
            ForeignQos2Event::Connected { session_present }
        }
        DriverEvent::Progress => ForeignQos2Event::Progress,
        DriverEvent::Published { operation } => ForeignQos2Event::Published { operation },
        DriverEvent::Rejected { operation, reason } => {
            ForeignQos2Event::Rejected { operation, reason }
        }
        DriverEvent::UnknownEffect { operation, reason } => {
            ForeignQos2Event::UnknownEffect { operation, reason }
        }
        DriverEvent::Message(message) => ForeignQos2Event::Message {
            topic: message.topic,
            payload: message.payload,
        },
    }
}

/// Narrow experimental in-memory QoS 2 session; not a full MQTT client.
/// The application exclusively owns socket/TLS operations. It must fence,
/// close and join all foreign I/O before calling `acknowledge_retired`.
/// That acknowledgement is a caller assertion, not a guarantee by Rust.
#[derive(uniffi::Object)]
pub struct ExperimentalQos2Session {
    inner: Mutex<ForeignQos2Driver>,
    _permit: SessionPermit,
}
impl std::fmt::Debug for ExperimentalQos2Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ExperimentalQos2Session([REDACTED])")
    }
}

#[uniffi::export]
impl ExperimentalQos2Session {
    #[uniffi::constructor]
    pub fn new(mqtt5: bool, max_in_flight: u32, max_bytes: u32) -> Result<Arc<Self>, FacadeError> {
        let permit = SessionPermit::acquire()?;
        Ok(Arc::new(Self {
            inner: Mutex::new(
                ForeignQos2Driver::new(mqtt5, max_in_flight as usize, max_bytes as usize)
                    .map_err(err)?,
            ),
            _permit: permit,
        }))
    }
    pub fn attach(&self, clean_start: bool, expiry: Option<u32>) -> Result<u64, FacadeError> {
        self.inner
            .lock()
            .map_err(err)?
            .attach(clean_start, expiry)
            .map_err(err)
    }
    /// `peer_label` is an application assertion and does not authenticate TLS or a broker.
    pub fn start_connect(
        &self,
        generation: u64,
        client_id: String,
        peer_label: String,
    ) -> Result<ForeignQos2Write, FacadeError> {
        let write = self
            .inner
            .lock()
            .map_err(err)?
            .start_connect(generation, &client_id, &peer_label)
            .map_err(err)?;
        Ok(ForeignQos2Write {
            id: write.id,
            bytes: write.bytes,
        })
    }
    /// True means the whole frame was accepted; false means partial or unknown effect.
    pub fn complete_write(
        &self,
        generation: u64,
        id: u64,
        accepted: bool,
    ) -> Result<bool, FacadeError> {
        self.inner
            .lock()
            .map_err(err)?
            .complete_write(generation, id, accepted)
            .map_err(err)
    }
    /// Capacity snapshot; read no more unless the caller can retain excess.
    pub fn input_remaining(&self, generation: u64) -> Result<u32, FacadeError> {
        self.inner
            .lock()
            .map_err(err)?
            .input_remaining(generation)
            .map_err(err)
    }
    pub fn begin_read(&self, generation: u64) -> Result<u64, FacadeError> {
        self.inner
            .lock()
            .map_err(err)?
            .begin_read(generation)
            .map_err(err)
    }
    pub fn complete_read(
        &self,
        generation: u64,
        id: u64,
        bytes: Vec<u8>,
    ) -> Result<bool, FacadeError> {
        self.inner
            .lock()
            .map_err(err)?
            .complete_read(generation, id, bytes)
            .map_err(err)
    }
    pub fn publish(
        &self,
        generation: u64,
        topic: String,
        payload: Vec<u8>,
    ) -> Result<u64, FacadeError> {
        self.inner
            .lock()
            .map_err(err)?
            .publish(generation, topic, payload)
            .map_err(err)
    }
    pub fn next_write(&self, generation: u64) -> Result<Option<ForeignQos2Write>, FacadeError> {
        Ok(self
            .inner
            .lock()
            .map_err(err)?
            .next_write(generation)
            .map_err(err)?
            .map(|w| ForeignQos2Write {
                id: w.id,
                bytes: w.bytes,
            }))
    }
    pub fn poll(&self, generation: u64) -> Result<Option<ForeignQos2Event>, FacadeError> {
        Ok(self
            .inner
            .lock()
            .map_err(err)?
            .poll(generation)
            .map_err(err)?
            .map(event))
    }
    /// Fence new I/O, then the foreign caller must close the socket and join all I/O.
    pub fn begin_retirement(&self, generation: u64) -> Result<(), FacadeError> {
        self.inner
            .lock()
            .map_err(err)?
            .begin_retirement(generation)
            .map_err(err)
    }
    /// Caller asserts close-and-join; Rust cannot verify foreign socket quiescence.
    pub fn acknowledge_retired(&self, generation: u64) -> Result<(), FacadeError> {
        self.inner
            .lock()
            .map_err(err)?
            .acknowledge_retired(generation)
            .map_err(err)
    }
    pub fn poll_retired(&self) -> Result<Option<ForeignQos2Event>, FacadeError> {
        Ok(self
            .inner
            .lock()
            .map_err(err)?
            .poll_retired()
            .map_err(err)?
            .map(event))
    }
    pub fn recover_unprocessed(&self) -> Result<Option<ForeignQos2Unprocessed>, FacadeError> {
        Ok(self
            .inner
            .lock()
            .map_err(err)?
            .recover_unprocessed()
            .map_err(err)?
            .map(|value| match value {
                UnprocessedEvent::Publish {
                    packet_id,
                    topic,
                    payload,
                } => ForeignQos2Unprocessed::Publish {
                    packet_id,
                    topic,
                    payload,
                },
                UnprocessedEvent::PubRec { packet_id, reason } => {
                    ForeignQos2Unprocessed::PubRec { packet_id, reason }
                }
                UnprocessedEvent::PubRel { packet_id, reason } => {
                    ForeignQos2Unprocessed::PubRel { packet_id, reason }
                }
                UnprocessedEvent::PubComp { packet_id, reason } => {
                    ForeignQos2Unprocessed::PubComp { packet_id, reason }
                }
            }))
    }
    pub fn recover_unsettled(&self) -> Result<Option<ForeignQos2Unsettled>, FacadeError> {
        Ok(self
            .inner
            .lock()
            .map_err(err)?
            .recover_unsettled()
            .map_err(err)?
            .map(|(message, acked)| ForeignQos2Unsettled {
                topic: message.topic,
                payload: message.payload,
                may_have_been_acknowledged: acked,
            }))
    }
    pub fn discard_uncertain(&self) -> Result<Vec<ForeignQos2Discarded>, FacadeError> {
        Ok(self
            .inner
            .lock()
            .map_err(err)?
            .discard_uncertain()
            .map_err(err)?
            .into_iter()
            .map(|item| ForeignQos2Discarded {
                operation: item.operation,
                may_have_been_sent: item.may_have_been_sent,
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn construction_failure_does_not_leak_a_session_permit() {
        for _ in 0..(MAX_SESSIONS + 1) {
            assert!(ExperimentalQos2Session::new(false, 0, 1024).is_err());
        }
        let sessions: Vec<_> = (0..MAX_SESSIONS)
            .map(|_| ExperimentalQos2Session::new(false, 1, 1024).unwrap())
            .collect();
        assert!(ExperimentalQos2Session::new(false, 1, 1024).is_err());
        drop(sessions);
        assert!(ExperimentalQos2Session::new(false, 1, 1024).is_ok());
    }
}
