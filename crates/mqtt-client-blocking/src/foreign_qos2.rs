//! Experimental bounded callback-free QoS 2 session driver.
//!
//! The application owns the socket, authentication and TLS. It must serialize
//! access, report actual I/O results, close the old transport and join every
//! read/write before acknowledging retirement. Tokens are process-local and
//! are not authentication credentials. This subset has no subscriptions,
//! keepalive, retain, credentials, Will or MQTT 5 message properties.

use std::sync::Mutex;

use crate::{
    MqttVersion,
    foreign_session_transport::{
        Completion, ForeignLease, ForeignSessionTransport, IoTicket, PeerEvent, PeerOutcome,
    },
    qos2_session::{
        Admission, PubCompOutcome, PubRecOutcome, ReceiveOutcome, ReleaseOutcome, ReplayItem,
        WriteKind,
    },
};

static TOKENS: Mutex<u64> = Mutex::new(0);

#[derive(Debug, thiserror::Error)]
#[error("foreign QoS 2 driver: {0}")]
pub struct DriverError(String);

fn error(value: impl std::fmt::Debug) -> DriverError {
    DriverError(format!("{value:?}"))
}

fn token() -> Result<u64, DriverError> {
    let mut counter = TOKENS
        .lock()
        .map_err(|_| DriverError("token allocator unavailable".into()))?;
    *counter = counter
        .checked_add(1)
        .ok_or_else(|| DriverError("token allocator exhausted".into()))?;
    Ok(*counter)
}

/// One caller-owned foreign write. A complete or failed report is required.
pub struct WriteRequest {
    pub id: u64,
    pub bytes: Vec<u8>,
}

/// A received message, without MQTT 5 properties or retain metadata.
pub struct DriverMessage {
    pub topic: String,
    pub payload: Vec<u8>,
}

/// Progress returned by `poll` or detached reconciliation.
pub enum DriverEvent {
    Connected { session_present: bool },
    Progress,
    Published { operation: u64 },
    Rejected { operation: u64, reason: u8 },
    UnknownEffect { operation: u64, reason: u8 },
    Message(DriverMessage),
}

/// Explicitly discarded outbound operation. Remote effects cannot be undone.
#[derive(Debug)]
pub struct DiscardedOperation {
    pub operation: u64,
    pub may_have_been_sent: bool,
}

/// A received event which the driver could not reconcile. Taking it forces an
/// explicit uncertain reset before reattachment.
pub enum UnprocessedEvent {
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

/// An in-memory driver. The foreign caller, not this object, owns I/O.
pub struct ForeignQos2Driver {
    inner: ForeignSessionTransport,
    lease: Option<(u64, ForeignLease)>,
    connected: bool,
    write: Option<(u64, IoTicket, bool)>,
    read: Option<(u64, IoTicket)>,
    operations: Vec<(u64, Admission)>,
}

macro_rules! redacted_debug {
    ($($name:ty),* $(,)?) => {$ (
        impl std::fmt::Debug for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(concat!(stringify!($name), "([REDACTED])"))
            }
        }
    )*};
}
redacted_debug!(
    WriteRequest,
    DriverMessage,
    DriverEvent,
    UnprocessedEvent,
    ForeignQos2Driver
);

impl ForeignQos2Driver {
    pub fn new(mqtt5: bool, max_in_flight: usize, max_bytes: usize) -> Result<Self, DriverError> {
        let version = if mqtt5 {
            MqttVersion::V5
        } else {
            MqttVersion::V311
        };
        Ok(Self {
            inner: ForeignSessionTransport::new(version, max_in_flight, max_bytes)
                .map_err(error)?,
            lease: None,
            connected: false,
            write: None,
            read: None,
            operations: Vec::new(),
        })
    }

    fn lease(&self, generation: u64) -> Result<ForeignLease, DriverError> {
        self.lease
            .filter(|(id, _)| *id == generation)
            .map(|(_, lease)| lease)
            .ok_or_else(|| DriverError("wrong generation".into()))
    }

    /// Attach only after the previous transport was explicitly retired.
    pub fn attach(&mut self, clean_start: bool, expiry: Option<u32>) -> Result<u64, DriverError> {
        if self.lease.is_some() {
            return Err(DriverError("transport already attached".into()));
        }
        let generation = token()?;
        let lease = self.inner.attach(clean_start, expiry).map_err(error)?;
        self.lease = Some((generation, lease));
        self.connected = false;
        Ok(generation)
    }

    /// The peer label is a caller assertion, not certificate or endpoint validation.
    pub fn start_connect(
        &mut self,
        generation: u64,
        client_id: &str,
        peer_label: &str,
    ) -> Result<WriteRequest, DriverError> {
        let lease = self.lease(generation)?;
        if self.write.is_some() {
            return Err(DriverError("write outstanding".into()));
        }
        let id = token()?;
        let (io, bytes) = self
            .inner
            .begin_connect(lease, client_id, peer_label)
            .map_err(error)?;
        self.write = Some((id, io, true));
        Ok(WriteRequest { id, bytes })
    }

    /// `accepted` means the whole frame was accepted; partial/failed writes
    /// must be reported as false and the foreign socket must be retired.
    pub fn complete_write(
        &mut self,
        generation: u64,
        id: u64,
        accepted: bool,
    ) -> Result<bool, DriverError> {
        self.lease(generation)?;
        let (expected, io, connect) = self
            .write
            .ok_or_else(|| DriverError("no write outstanding".into()))?;
        if id != expected {
            return Err(DriverError("wrong write token".into()));
        }
        let completion = if connect {
            self.inner.complete_connect(io, accepted)
        } else {
            self.inner.complete_session_write(io, accepted)
        }
        .map_err(error)?;
        self.write = None;
        Ok(completion == Completion::Active)
    }

    /// Current available wire-input capacity. A caller must not read more
    /// unless it can retain and retry excess bytes outside this driver.
    pub fn input_remaining(&self, generation: u64) -> Result<u32, DriverError> {
        let lease = self.lease(generation)?;
        Ok(self.inner.input_remaining(lease).map_err(error)? as u32)
    }

    /// Register *before* starting foreign read I/O. A read remains outstanding
    /// until `complete_read` even after timeout or retirement.
    pub fn begin_read(&mut self, generation: u64) -> Result<u64, DriverError> {
        let lease = self.lease(generation)?;
        if self.read.is_some() {
            return Err(DriverError("read outstanding".into()));
        }
        let id = token()?;
        let io = self.inner.begin_read(lease).map_err(error)?;
        self.read = Some((id, io));
        Ok(id)
    }

    pub fn complete_read(
        &mut self,
        generation: u64,
        id: u64,
        bytes: Vec<u8>,
    ) -> Result<bool, DriverError> {
        self.lease(generation)?;
        let (expected, io) = self
            .read
            .ok_or_else(|| DriverError("no read outstanding".into()))?;
        if id != expected {
            return Err(DriverError("wrong read token".into()));
        }
        // The adapter consumes a valid ticket even when the input cap fails.
        self.read = None;
        Ok(self.inner.finish_read_bytes(io, &bytes).map_err(error)? == Completion::Active)
    }

    /// Admit one outbound QoS 2 publish. Operation IDs are non-reused within
    /// this loaded library; completion is reported by `poll`.
    pub fn publish(
        &mut self,
        generation: u64,
        topic: String,
        payload: Vec<u8>,
    ) -> Result<u64, DriverError> {
        let lease = self.lease(generation)?;
        if !self.connected {
            return Err(DriverError("not connected".into()));
        }
        let id = token()?;
        let admission = self.inner.publish(lease, topic, payload).map_err(error)?;
        self.operations.push((id, admission));
        Ok(id)
    }

    /// Produce one whole QoS 2 frame, prioritizing inbound acknowledgements.
    /// A frame remains outstanding until the matching completion arrives.
    pub fn next_write(&mut self, generation: u64) -> Result<Option<WriteRequest>, DriverError> {
        let lease = self.lease(generation)?;
        if !self.connected {
            return Err(DriverError("not connected".into()));
        }
        if self.write.is_some() {
            return Ok(None);
        }
        let action = if let Some(ack) = self.inner.next_inbound_ack(lease).map_err(error)? {
            Some((ack.id, ack.ticket, ack.kind))
        } else {
            self.inner
                .next_outbound(lease)
                .map_err(error)?
                .map(|item| match item {
                    ReplayItem::Publish { id, ticket, .. } => (id, ticket, WriteKind::Publish),
                    ReplayItem::PubRel { id, ticket } => (id, ticket, WriteKind::PubRel),
                })
        };
        let Some((packet_id, ticket, kind)) = action else {
            return Ok(None);
        };
        let id = token()?;
        let (io, bytes) = self
            .inner
            .begin_encoded_write(lease, packet_id, ticket, kind)
            .map_err(error)?;
        self.write = Some((id, io, false));
        Ok(Some(WriteRequest { id, bytes }))
    }

    fn operation(&mut self, packet_id: u16) -> Result<u64, DriverError> {
        let index = self
            .operations
            .iter()
            .position(|(_, item)| item.id == packet_id)
            .ok_or_else(|| DriverError("missing operation correlation".into()))?;
        Ok(self.operations.remove(index).0)
    }

    fn outcome(&mut self, value: PeerOutcome) -> Result<DriverEvent, DriverError> {
        match value {
            PeerOutcome::Publish(ReceiveOutcome::New | ReceiveOutcome::Duplicate)
            | PeerOutcome::PubRec(PubRecOutcome::PubRelReady { .. })
            | PeerOutcome::PubRel(ReleaseOutcome::Duplicate | ReleaseOutcome::Unknown) => {
                Ok(DriverEvent::Progress)
            }
            PeerOutcome::PubRel(ReleaseOutcome::Delivered) => {
                let message = self
                    .inner
                    .pop_delivery()
                    .ok_or_else(|| DriverError("missing inbound delivery".into()))?;
                Ok(DriverEvent::Message(DriverMessage {
                    topic: message.topic,
                    payload: message.payload,
                }))
            }
            PeerOutcome::PubRec(PubRecOutcome::Rejected { id, reason }) => {
                Ok(DriverEvent::Rejected {
                    operation: self.operation(id)?,
                    reason,
                })
            }
            PeerOutcome::PubComp(PubCompOutcome::Completed { id }) => Ok(DriverEvent::Published {
                operation: self.operation(id)?,
            }),
            PeerOutcome::PubComp(PubCompOutcome::UnknownEffect { id, reason }) => {
                Ok(DriverEvent::UnknownEffect {
                    operation: self.operation(id)?,
                    reason,
                })
            }
        }
    }

    /// Process at most one result. `None` means no complete event is ready;
    /// callers must continue servicing writes and reads without blocking here.
    pub fn poll(&mut self, generation: u64) -> Result<Option<DriverEvent>, DriverError> {
        let lease = self.lease(generation)?;
        if !self.connected {
            return match self.inner.process_connack(lease).map_err(error)? {
                Some((present, _)) => {
                    self.connected = true;
                    Ok(Some(DriverEvent::Connected {
                        session_present: present,
                    }))
                }
                None => Ok(None),
            };
        }
        if let Some(event) = self.inner.process_peer_event(lease).map_err(error)? {
            return self.outcome(event).map(Some);
        }
        if !self.inner.queue_one_wire_frame(lease).map_err(error)? {
            return Ok(None);
        }
        match self.inner.process_peer_event(lease).map_err(error)? {
            Some(event) => self.outcome(event).map(Some),
            None => Ok(None),
        }
    }

    /// Fence this generation before the application closes the socket and
    /// joins all read/write work. A fence does not itself cancel foreign I/O.
    pub fn begin_retirement(&mut self, generation: u64) -> Result<(), DriverError> {
        let lease = self.lease(generation)?;
        self.inner.ensure_retiring(lease).map_err(error)?;
        self.connected = false;
        Ok(())
    }

    /// The application asserts close-and-join. Outstanding registered I/O
    /// must first be completed; this method cannot verify the assertion.
    pub fn acknowledge_retired(&mut self, generation: u64) -> Result<(), DriverError> {
        let lease = self.lease(generation)?;
        self.inner.acknowledge_retired(lease).map_err(error)?;
        self.lease = None;
        Ok(())
    }

    /// Reconcile one received event after retirement, before reattaching.
    pub fn poll_retired(&mut self) -> Result<Option<DriverEvent>, DriverError> {
        match self.inner.process_retired_peer_event().map_err(error)? {
            Some(event) => self.outcome(event).map(Some),
            None => Ok(None),
        }
    }

    pub fn recover_unprocessed(&mut self) -> Result<Option<UnprocessedEvent>, DriverError> {
        Ok(self
            .inner
            .recover_peer_event()
            .map_err(error)?
            .map(|event| match event {
                PeerEvent::Publish { id, topic, payload } => UnprocessedEvent::Publish {
                    packet_id: id,
                    topic,
                    payload,
                },
                PeerEvent::PubRec { id, reason } => UnprocessedEvent::PubRec {
                    packet_id: id,
                    reason,
                },
                PeerEvent::PubRel { id, reason } => UnprocessedEvent::PubRel {
                    packet_id: id,
                    reason,
                },
                PeerEvent::PubComp { id, reason } => UnprocessedEvent::PubComp {
                    packet_id: id,
                    reason,
                },
            }))
    }

    pub fn recover_unsettled(&mut self) -> Result<Option<(DriverMessage, bool)>, DriverError> {
        Ok(self
            .inner
            .recover_unsettled()
            .map_err(error)?
            .map(|(message, acked)| {
                (
                    DriverMessage {
                        topic: message.topic,
                        payload: message.payload,
                    },
                    acked,
                )
            }))
    }

    /// Explicitly abandon uncertain state after retirement. The returned flags
    /// do not prove delivery and do not undo any external effect.
    pub fn discard_uncertain(&mut self) -> Result<Vec<DiscardedOperation>, DriverError> {
        let discarded = self.inner.discard_uncertain().map_err(error)?;
        discarded
            .into_iter()
            .map(|item| {
                Ok(DiscardedOperation {
                    operation: self.operation(item.id)?,
                    may_have_been_sent: item.may_have_been_sent,
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BytesMut;
    use mqtt_proto::packet::Packet;
    use std::{
        io::{Read, Write},
        net::{Shutdown, TcpStream},
        time::Duration,
    };

    fn receive(
        driver: &mut ForeignQos2Driver,
        generation: u64,
        stream: &mut TcpStream,
        version: MqttVersion,
    ) {
        let token = driver.begin_read(generation).unwrap();
        let mut bytes = Vec::new();
        let mut decode = BytesMut::new();
        loop {
            let mut one = [0];
            stream.read_exact(&mut one).unwrap();
            bytes.push(one[0]);
            decode.extend_from_slice(&one);
            if Packet::decode(&mut decode, version).unwrap().is_some() {
                break;
            }
        }
        assert!(driver.complete_read(generation, token, bytes).unwrap());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn driver_resumes_qos2_against_real_broker_for_both_versions() {
        let broker =
            mqtt_broker::MqttBroker::new(mqtt_broker::MqttBrokerConfig::new("127.0.0.1", 0));
        broker.start().await.unwrap();
        let port = broker.bound_port().unwrap();
        tokio::task::spawn_blocking(move || {
            for version in [MqttVersion::V311, MqttVersion::V5] {
                let mut driver = ForeignQos2Driver::new(version.is_v5(), 4, 1024).unwrap();
                let expiry = version.is_v5().then_some(60);
                let client = if version.is_v5() { "driver-real-v5" } else { "driver-real-v311" };
                let mut socket = TcpStream::connect(("127.0.0.1", port)).unwrap();
                socket.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                let first = driver.attach(false, expiry).unwrap();
                let connect = driver.start_connect(first, client, "broker").unwrap();
                socket.write_all(&connect.bytes).unwrap();
                receive(&mut driver, first, &mut socket, version);
                assert!(driver.poll(first).unwrap().is_none());
                assert!(driver.complete_write(first, connect.id, true).unwrap());
                assert!(matches!(driver.poll(first).unwrap(), Some(DriverEvent::Connected { session_present: false })));
                let operation = driver.publish(first, "test/out".into(), vec![7]).unwrap();
                let publish = driver.next_write(first).unwrap().unwrap();
                socket.write_all(&publish.bytes).unwrap();
                receive(&mut driver, first, &mut socket, version);
                assert!(driver.poll(first).unwrap().is_none());
                driver.complete_write(first, publish.id, true).unwrap();
                driver.begin_retirement(first).unwrap();
                socket.shutdown(Shutdown::Both).unwrap();
                drop(socket);
                driver.acknowledge_retired(first).unwrap();
                assert!(matches!(driver.poll_retired().unwrap(), Some(DriverEvent::Progress)));
                let second = driver.attach(false, expiry).unwrap();
                let mut socket = TcpStream::connect(("127.0.0.1", port)).unwrap();
                socket.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                let connect = driver.start_connect(second, client, "broker").unwrap();
                socket.write_all(&connect.bytes).unwrap();
                driver.complete_write(second, connect.id, true).unwrap();
                receive(&mut driver, second, &mut socket, version);
                assert!(matches!(driver.poll(second).unwrap(), Some(DriverEvent::Connected { session_present: true })));
                let pubrel = driver.next_write(second).unwrap().unwrap();
                assert!(matches!(Packet::decode(&mut BytesMut::from(pubrel.bytes.as_slice()), version).unwrap(), Some(Packet::PubRel(_))));
                socket.write_all(&pubrel.bytes).unwrap();
                driver.complete_write(second, pubrel.id, true).unwrap();
                receive(&mut driver, second, &mut socket, version);
                assert!(matches!(driver.poll(second).unwrap(), Some(DriverEvent::Published { operation: id }) if id == operation));
                driver.begin_retirement(second).unwrap();
                socket.shutdown(Shutdown::Both).unwrap();
                driver.acknowledge_retired(second).unwrap();
            }
        }).await.unwrap();
        broker.stop().await.unwrap();
    }

    #[test]
    fn driver_reports_negative_pubrec_before_replaying_unrelated_failed_write() {
        let mut driver = ForeignQos2Driver::new(true, 4, 1024).unwrap();
        let first = driver.attach(false, Some(60)).unwrap();
        let connect = driver.start_connect(first, "client", "broker").unwrap();
        driver.complete_write(first, connect.id, true).unwrap();
        let read = driver.begin_read(first).unwrap();
        driver
            .complete_read(first, read, vec![0x20, 3, 0, 0, 0])
            .unwrap();
        assert!(matches!(
            driver.poll(first).unwrap(),
            Some(DriverEvent::Connected {
                session_present: false
            })
        ));
        let a = driver.publish(first, "a".into(), vec![]).unwrap();
        let write = driver.next_write(first).unwrap().unwrap();
        let Some(Packet::Publish(a_packet)) =
            Packet::decode(&mut BytesMut::from(write.bytes.as_slice()), MqttVersion::V5).unwrap()
        else {
            panic!("expected PUBLISH")
        };
        driver.complete_write(first, write.id, true).unwrap();
        let b = driver.publish(first, "b".into(), vec![]).unwrap();
        let write = driver.next_write(first).unwrap().unwrap();
        let Some(Packet::Publish(b_packet)) =
            Packet::decode(&mut BytesMut::from(write.bytes.as_slice()), MqttVersion::V5).unwrap()
        else {
            panic!("expected PUBLISH")
        };
        let id = a_packet.packet_id.unwrap().to_be_bytes();
        let read = driver.begin_read(first).unwrap();
        driver
            .complete_read(first, read, vec![0x50, 3, id[0], id[1], 0x87])
            .unwrap();
        assert!(driver.poll(first).unwrap().is_none());
        assert!(!driver.complete_write(first, write.id, false).unwrap());
        driver.acknowledge_retired(first).unwrap();
        assert!(driver.attach(false, Some(60)).is_err());
        assert!(
            matches!(driver.poll_retired().unwrap(), Some(DriverEvent::Rejected { operation, reason: 0x87 }) if operation == a)
        );
        let next = driver.attach(false, Some(60)).unwrap();
        let connect = driver.start_connect(next, "client", "broker").unwrap();
        driver.complete_write(next, connect.id, true).unwrap();
        let read = driver.begin_read(next).unwrap();
        driver
            .complete_read(next, read, vec![0x20, 3, 1, 0, 0])
            .unwrap();
        assert!(matches!(
            driver.poll(next).unwrap(),
            Some(DriverEvent::Connected {
                session_present: true
            })
        ));
        let replay = driver.next_write(next).unwrap().unwrap();
        let Some(Packet::Publish(replayed)) = Packet::decode(
            &mut BytesMut::from(replay.bytes.as_slice()),
            MqttVersion::V5,
        )
        .unwrap() else {
            panic!("expected replay")
        };
        assert!(replayed.dup);
        assert_eq!(replayed.packet_id, b_packet.packet_id);
        assert!(driver.operations.iter().any(|(id, _)| *id == b));
        assert!(!driver.operations.iter().any(|(id, _)| *id == a));
    }

    #[test]
    fn ack_for_unconfirmed_write_requires_explicit_uncertain_recovery() {
        let mut driver = ForeignQos2Driver::new(true, 2, 1024).unwrap();
        let generation = driver.attach(false, Some(60)).unwrap();
        let connect = driver
            .start_connect(generation, "client", "broker")
            .unwrap();
        driver.complete_write(generation, connect.id, true).unwrap();
        let read = driver.begin_read(generation).unwrap();
        driver
            .complete_read(generation, read, vec![0x20, 3, 0, 0, 0])
            .unwrap();
        assert!(matches!(
            driver.poll(generation).unwrap(),
            Some(DriverEvent::Connected { .. })
        ));
        let operation = driver.publish(generation, "a".into(), vec![]).unwrap();
        let publish = driver.next_write(generation).unwrap().unwrap();
        let Some(Packet::Publish(packet)) = Packet::decode(
            &mut BytesMut::from(publish.bytes.as_slice()),
            MqttVersion::V5,
        )
        .unwrap() else {
            panic!("expected PUBLISH")
        };
        let id = packet.packet_id.unwrap().to_be_bytes();
        let read = driver.begin_read(generation).unwrap();
        driver
            .complete_read(generation, read, vec![0x50, 3, id[0], id[1], 0x87])
            .unwrap();
        assert!(driver.poll(generation).unwrap().is_none());
        assert!(
            !driver
                .complete_write(generation, publish.id, false)
                .unwrap()
        );
        driver.acknowledge_retired(generation).unwrap();
        assert!(driver.poll_retired().is_err());
        assert!(matches!(
            driver.recover_unprocessed().unwrap(),
            Some(UnprocessedEvent::PubRec { reason: 0x87, .. })
        ));
        assert!(driver.attach(false, Some(60)).is_err());
        let discarded = driver.discard_uncertain().unwrap();
        assert_eq!(discarded.len(), 1);
        assert_eq!(discarded[0].operation, operation);
        assert!(discarded[0].may_have_been_sent);
        assert!(driver.attach(true, Some(60)).is_ok());
    }

    #[test]
    fn tokens_are_cross_owner_safe_and_late_reads_require_uncertain_reset() {
        let mut a = ForeignQos2Driver::new(false, 2, 1024).unwrap();
        let mut b = ForeignQos2Driver::new(false, 2, 1024).unwrap();
        let ga = a.attach(false, None).unwrap();
        let gb = b.attach(false, None).unwrap();
        let wa = a.start_connect(ga, "a", "broker").unwrap();
        let wb = b.start_connect(gb, "b", "broker").unwrap();
        assert!(b.complete_write(gb, wa.id, true).is_err());
        assert!(b.complete_write(ga, wb.id, true).is_err());
        assert!(b.complete_write(gb, wb.id, true).unwrap());
        assert!(a.complete_write(ga, wa.id, true).unwrap());
        assert_eq!(a.input_remaining(ga).unwrap(), 262_144);
        let read = a.begin_read(ga).unwrap();
        a.begin_retirement(ga).unwrap();
        assert!(a.acknowledge_retired(ga).is_err());
        assert!(!a.complete_read(ga, read, vec![0x20]).unwrap());
        a.acknowledge_retired(ga).unwrap();
        assert!(a.attach(false, None).is_err());
        assert!(a.discard_uncertain().unwrap().is_empty());
        assert!(a.attach(true, None).is_ok());
    }
}
