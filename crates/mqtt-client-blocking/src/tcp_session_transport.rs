//! Private TCP-only session transport stage. Not used by Client or the Blood
//! bridge. Socket ownership is transferred here; callers must not retain an
//! alias or independently perform I/O on the same connection.
//!
//! Retirement fences new I/O, attempts socket shutdown, and requires every
//! registered syscall to leave before the session's retirement barrier. This
//! is not a cancellation contract for generic Transport, TLS, or foreign I/O.

use crate::{
    MqttVersion,
    qos2_session::{
        AckReady, Admission, Discarded, InboundMessage, Lease as SessionLease, PubCompOutcome,
        PubRecOutcome, ReceiveOutcome, ReleaseOutcome, ReplayItem, SendAction, SessionClient,
        SessionError, Ticket, WriteKind,
    },
};
use std::{
    io::{self, Read, Write},
    net::{Shutdown, SocketAddr, TcpStream},
    sync::{Arc, Mutex, MutexGuard},
};

#[derive(Debug)]
pub(crate) enum LeaseError {
    Session(SessionError),
    WrongLeaseOrState,
    GenerationExhausted,
    PeerAddress(io::Error),
    PeerMismatch,
    Busy,
    RawIoStarted,
    /// A write error or a retired in-flight write can have external effects.
    WriteUncertain(Option<io::Error>),
    Read(io::Error),
    /// The socket is already fenced; retirement remains in progress.
    Shutdown(io::Error),
}

impl From<SessionError> for LeaseError {
    fn from(value: SessionError) -> Self {
        Self::Session(value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IoKind {
    Read,
    Write,
}

struct GateState {
    socket: Option<Arc<TcpStream>>,
    retiring: bool,
    reading: bool,
    writing: bool,
    framed: bool,
    raw_started: bool,
    connect_written: bool,
}

struct Gate {
    state: Mutex<GateState>,
}
impl Gate {
    fn lock(&self) -> MutexGuard<'_, GateState> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }
}

/// One non-reused generation, with private socket access. Clones do not keep
/// the socket open after a successful retirement barrier.
#[derive(Clone)]
pub(crate) struct TcpLease {
    generation: u64,
    gate: Arc<Gate>,
}

struct Permit {
    gate: Arc<Gate>,
    socket: Option<Arc<TcpStream>>,
    kind: IoKind,
    finished: bool,
}
impl Permit {
    fn complete(self, fence: bool) -> bool {
        self.complete_with(fence, || {})
    }

    fn complete_with(mut self, fence: bool, after_socket_release: impl FnOnce()) -> bool {
        // The socket reference itself is part of the quiescence barrier.
        // Release it before publishing an available in-flight slot.
        drop(self.socket.take());
        after_socket_release();
        let retired;
        {
            let mut gate = self.gate.lock();
            retired = gate.retiring;
            if fence {
                gate.retiring = true;
            }
            match self.kind {
                IoKind::Read => gate.reading = false,
                IoKind::Write => gate.writing = false,
            }
            self.finished = true;
        }
        retired
    }
}
impl Drop for Permit {
    fn drop(&mut self) {
        if !self.finished {
            drop(self.socket.take());
            let mut gate = self.gate.lock();
            match self.kind {
                IoKind::Read => gate.reading = false,
                IoKind::Write => gate.writing = false,
            }
        }
    }
}

impl TcpLease {
    fn permit(&self, kind: IoKind) -> Result<Permit, LeaseError> {
        self.permit_with_mode(kind, false)
    }

    fn permit_with_mode(&self, kind: IoKind, framed: bool) -> Result<Permit, LeaseError> {
        let mut state = self.gate.lock();
        if state.retiring {
            return Err(LeaseError::WrongLeaseOrState);
        }
        if state.framed != framed {
            return Err(LeaseError::Busy);
        }
        let busy = match kind {
            IoKind::Read => state.reading,
            IoKind::Write => state.writing,
        };
        if busy {
            return Err(LeaseError::Busy);
        }
        let socket = state
            .socket
            .as_ref()
            .ok_or(LeaseError::WrongLeaseOrState)?
            .clone();
        // Even a completed, failed, empty, or timed-out raw operation cannot
        // establish a frame boundary. Only a fresh generation may be framed.
        if !framed {
            state.raw_started = true;
        }
        match kind {
            IoKind::Read => state.reading = true,
            IoKind::Write => state.writing = true,
        }
        Ok(Permit {
            gate: self.gate.clone(),
            socket: Some(socket),
            kind,
            finished: false,
        })
    }

    /// Reads once. A retired read's buffer must be discarded. Even a read
    /// completed just before retirement must be applied using its session lease.
    pub(crate) fn read(&self, buf: &mut [u8]) -> Result<usize, LeaseError> {
        self.read_with_mode(buf, false)
    }

    fn read_with_mode(&self, buf: &mut [u8], framed: bool) -> Result<usize, LeaseError> {
        let permit = self.permit_with_mode(IoKind::Read, framed)?;
        let result = (&**permit.socket.as_ref().expect("active permit owns socket")).read(buf);
        let fence = match &result {
            Ok(0) => !buf.is_empty(),
            Ok(_) => false,
            Err(error) => !matches!(
                error.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut | io::ErrorKind::Interrupted
            ),
        };
        if permit.complete(fence) {
            return Err(LeaseError::WrongLeaseOrState);
        }
        result.map_err(LeaseError::Read)
    }

    /// Writes once and may be partial. Failure, including retirement racing
    /// the syscall, does not imply the external stream was unchanged.
    pub(crate) fn write(&self, buf: &[u8]) -> Result<usize, LeaseError> {
        let permit = self.permit(IoKind::Write)?;
        let result = (&**permit.socket.as_ref().expect("active permit owns socket")).write(buf);
        let fence = result.is_err() || matches!(&result, Ok(0) if !buf.is_empty());
        if permit.complete(fence) {
            return Err(LeaseError::WriteUncertain(result.err()));
        }
        match result {
            Ok(0) if !buf.is_empty() => Err(LeaseError::WriteUncertain(None)),
            Ok(n) => Ok(n),
            Err(error) => Err(LeaseError::WriteUncertain(Some(error))),
        }
    }
}

#[derive(Clone)]
pub(crate) struct TcpSessionLease {
    version: MqttVersion,
    clean_start: bool,
    requested_expiry: Option<u32>,
    session: SessionLease,
    tcp: TcpLease,
}
impl TcpSessionLease {
    pub(crate) fn tcp(&self) -> &TcpLease {
        &self.tcp
    }
}

enum TransportState {
    Detached,
    Active(TcpSessionLease),
    Retiring(TcpSessionLease),
}

/// Owns the model and its TCP lease on one control thread. The cloneable TCP
/// handle permits one read and one write on other threads; session events must
/// be serialized and checked against the session lease by the future driver.
pub(crate) struct TcpSessionTransport {
    version: MqttVersion,
    session: SessionClient,
    client_id: Option<String>,
    peer: Option<SocketAddr>,
    generation: u64,
    transport: TransportState,
}

impl TcpSessionTransport {
    pub(crate) fn new(
        version: MqttVersion,
        max_in_flight: usize,
        max_bytes: usize,
    ) -> Result<Self, SessionError> {
        Ok(Self {
            version,
            session: SessionClient::new(version, max_in_flight, max_bytes)?,
            client_id: None,
            peer: None,
            generation: 0,
            transport: TransportState::Detached,
        })
    }

    /// Transfer an already-connected, exclusively owned TCP stream into a new
    /// generation. No MQTT packet processing is performed here.
    pub(crate) fn attach(
        &mut self,
        stream: TcpStream,
        clean_start: bool,
        expiry: Option<u32>,
    ) -> Result<TcpSessionLease, LeaseError> {
        if !matches!(self.transport, TransportState::Detached) {
            return Err(LeaseError::WrongLeaseOrState);
        }
        let generation = self
            .generation
            .checked_add(1)
            .ok_or(LeaseError::GenerationExhausted)?;
        let peer = stream.peer_addr().map_err(LeaseError::PeerAddress)?;
        if self.peer.is_some_and(|known| known != peer) {
            return Err(LeaseError::PeerMismatch);
        }
        let session = self
            .session
            .begin_transport_with_expiry(clean_start, expiry)?;
        let lease = TcpSessionLease {
            version: self.version,
            clean_start,
            requested_expiry: expiry,
            session,
            tcp: TcpLease {
                generation,
                gate: Arc::new(Gate {
                    state: Mutex::new(GateState {
                        socket: Some(Arc::new(stream)),
                        retiring: false,
                        reading: false,
                        writing: false,
                        framed: false,
                        raw_started: false,
                        connect_written: false,
                    }),
                }),
            },
        };
        self.generation = generation;
        self.peer = Some(peer);
        self.transport = TransportState::Active(lease.clone());
        Ok(lease)
    }

    fn same(a: &TcpSessionLease, b: &TcpSessionLease) -> bool {
        a.tcp.generation == b.tcp.generation
            && Arc::ptr_eq(&a.tcp.gate, &b.tcp.gate)
            && a.session == b.session
    }

    fn accept_connack(
        &mut self,
        lease: &TcpSessionLease,
        present: bool,
        expiry: Option<u32>,
    ) -> Result<Vec<ReplayItem>, LeaseError> {
        {
            let gate = lease.tcp.gate.lock();
            if gate.framed && !gate.connect_written {
                return Err(LeaseError::WrongLeaseOrState);
            }
        }
        self.active_session(lease)?
            .accept_connack_with_expiry(lease.session, present, expiry)
            .map_err(Into::into)
    }

    fn active_session(
        &mut self,
        lease: &TcpSessionLease,
    ) -> Result<&mut SessionClient, LeaseError> {
        if !matches!(&self.transport, TransportState::Active(active) if Self::same(active, lease))
            || lease.tcp.gate.lock().retiring
        {
            return Err(LeaseError::WrongLeaseOrState);
        }
        Ok(&mut self.session)
    }

    pub(crate) fn publish(
        &mut self,
        lease: &TcpSessionLease,
        topic: String,
        payload: Vec<u8>,
    ) -> Result<Admission, LeaseError> {
        let session = self.active_session(lease)?;
        if !mqtt_proto::topic::is_valid_topic_name(&topic) {
            return Err(LeaseError::Session(SessionError::InvalidTopic));
        }
        session
            .publish(lease.session, topic, payload)
            .map_err(Into::into)
    }
    pub(crate) fn begin_write(
        &mut self,
        lease: &TcpSessionLease,
        id: u16,
        ticket: Ticket,
        kind: WriteKind,
    ) -> Result<SendAction, LeaseError> {
        self.active_session(lease)?
            .begin_write(lease.session, id, ticket, kind)
            .map_err(Into::into)
    }
    /// Call only after every byte of the authorized frame is accepted by the
    /// TCP lease. On partial/error/ambiguous effect retire the entire lease.
    pub(crate) fn write_complete(
        &mut self,
        lease: &TcpSessionLease,
        id: u16,
        ticket: Ticket,
        kind: WriteKind,
    ) -> Result<(), LeaseError> {
        self.active_session(lease)?
            .write_complete(lease.session, id, ticket, kind)
            .map_err(Into::into)
    }
    pub(crate) fn next_replay_action(
        &mut self,
        lease: &TcpSessionLease,
    ) -> Result<Option<ReplayItem>, LeaseError> {
        self.active_session(lease)?
            .next_replay_action(lease.session)
            .map_err(Into::into)
    }
    pub(crate) fn pubrec(
        &mut self,
        lease: &TcpSessionLease,
        id: u16,
        reason: u8,
    ) -> Result<PubRecOutcome, LeaseError> {
        self.active_session(lease)?
            .pubrec(lease.session, id, reason)
            .map_err(Into::into)
    }
    pub(crate) fn pubcomp(
        &mut self,
        lease: &TcpSessionLease,
        id: u16,
        reason: u8,
    ) -> Result<PubCompOutcome, LeaseError> {
        self.active_session(lease)?
            .pubcomp(lease.session, id, reason)
            .map_err(Into::into)
    }
    pub(crate) fn receive_publish(
        &mut self,
        lease: &TcpSessionLease,
        id: u16,
        topic: String,
        payload: Vec<u8>,
    ) -> Result<ReceiveOutcome, LeaseError> {
        self.active_session(lease)?
            .receive_publish(lease.session, id, topic, payload)
            .map_err(Into::into)
    }
    pub(crate) fn receive_pubrel(
        &mut self,
        lease: &TcpSessionLease,
        id: u16,
        reason: u8,
    ) -> Result<ReleaseOutcome, LeaseError> {
        self.active_session(lease)?
            .receive_pubrel(lease.session, id, reason)
            .map_err(Into::into)
    }
    pub(crate) fn next_inbound_ack(
        &mut self,
        lease: &TcpSessionLease,
    ) -> Result<Option<AckReady>, LeaseError> {
        self.active_session(lease)?
            .next_inbound_ack(lease.session)
            .map_err(Into::into)
    }
    pub(crate) fn pop_delivery(&mut self) -> Option<InboundMessage> {
        self.session.pop_delivery()
    }
    pub(crate) fn recover_unsettled(
        &mut self,
    ) -> Result<Option<(InboundMessage, bool)>, LeaseError> {
        self.session.recover_unsettled().map_err(Into::into)
    }
    pub(crate) fn discard_uncertain(&mut self) -> Result<Vec<Discarded>, LeaseError> {
        let result = self.session.discard_uncertain()?;
        self.client_id = None;
        self.peer = None;
        Ok(result)
    }

    pub(crate) fn advance_expiry(&mut self) -> bool {
        self.session.expire_session()
    }

    pub(crate) fn prepare_disconnect_expiry(
        &mut self,
        lease: &TcpSessionLease,
        expiry: Option<u32>,
    ) -> Result<(), LeaseError> {
        self.active_session(lease)?
            .prepare_disconnect_expiry(lease.session, expiry)
            .map_err(Into::into)
    }

    /// Fence both model and socket before shutdown. A shutdown error does not
    /// undo retirement; retry `try_finish_retirement` after operations exit.
    pub(crate) fn begin_retirement(&mut self, lease: &TcpSessionLease) -> Result<(), LeaseError> {
        if !matches!(&self.transport, TransportState::Active(active) if Self::same(active, lease)) {
            return Err(LeaseError::WrongLeaseOrState);
        }
        self.session.begin_retirement(lease.session)?;
        let socket = {
            let mut state = lease.tcp.gate.lock();
            state.retiring = true;
            state
                .socket
                .as_ref()
                .expect("active TCP has socket")
                .clone()
        };
        self.transport = TransportState::Retiring(lease.clone());
        socket
            .shutdown(Shutdown::Both)
            .map_err(LeaseError::Shutdown)
    }

    /// Nonblocking barrier. False means some registered syscall has not yet
    /// returned. No wall-clock wakeup or cancellation guarantee is made.
    pub(crate) fn try_finish_retirement(
        &mut self,
        lease: &TcpSessionLease,
    ) -> Result<bool, LeaseError> {
        if !matches!(&self.transport, TransportState::Retiring(active) if Self::same(active, lease))
        {
            return Err(LeaseError::WrongLeaseOrState);
        }
        let socket = {
            let mut state = lease.tcp.gate.lock();
            if state.reading || state.writing {
                return Ok(false);
            }
            state.socket.take()
        };
        drop(socket);
        self.session.retirement_complete(lease.session)?;
        self.transport = TransportState::Detached;
        Ok(true)
    }
}

impl Drop for TcpSessionTransport {
    fn drop(&mut self) {
        let lease = match &self.transport {
            TransportState::Active(lease) | TransportState::Retiring(lease) => lease,
            TransportState::Detached => return,
        };
        let socket = {
            let mut state = lease.tcp.gate.lock();
            state.retiring = true;
            state.socket.take()
        };
        if let Some(socket) = socket {
            let _ = socket.shutdown(Shutdown::Both);
        }
        // Drop is best effort, not a join: in-flight results/effects remain unknown.
    }
}

/// A per-generation, bounded framing stage. It never accepts bytes from a
/// replacement lease and is deliberately not exposed through Client or FFI.
pub(crate) struct TcpFrameCodec {
    version: MqttVersion,
    lease: TcpSessionLease,
    max_incoming: usize,
    max_outgoing: usize,
    input: bytes::BytesMut,
    connect_attempted: bool,
}

const MAX_FRAME_LOGICAL: usize = 16 * 1024 * 1024;

#[derive(Debug)]
pub(crate) enum FrameError {
    InvalidLimit,
    Lease(LeaseError),
    Protocol(mqtt_proto::MqttError),
    IncomingBufferFull,
    OutputTooLarge,
    Eof,
    Truncated,
    InvalidClientId,
    IdentityMismatch,
    ConnectAlreadyAttempted,
    ConnackRejected(u8),
    UnsupportedConnackProperty,
    DuplicateSessionExpiry,
    /// A frame write began; accepted bytes do not prove peer receipt. The
    /// generation is fenced and the session requires retirement.
    WriteUncertain {
        accepted: usize,
        source: Option<io::Error>,
    },
    /// All bytes were accepted locally but the session confirmation failed.
    ConfirmationUncertain {
        accepted: usize,
        source: LeaseError,
    },
}

impl From<LeaseError> for FrameError {
    fn from(value: LeaseError) -> Self {
        Self::Lease(value)
    }
}

impl TcpFrameCodec {
    pub(crate) fn new(
        lease: TcpSessionLease,
        max_incoming: usize,
        max_outgoing: usize,
    ) -> Result<Self, FrameError> {
        if !(2..=MAX_FRAME_LOGICAL).contains(&max_incoming)
            || !(2..=MAX_FRAME_LOGICAL).contains(&max_outgoing)
        {
            return Err(FrameError::InvalidLimit);
        }
        {
            let mut gate = lease.tcp.gate.lock();
            if gate.retiring || gate.socket.is_none() {
                return Err(FrameError::Lease(LeaseError::WrongLeaseOrState));
            }
            if gate.framed || gate.reading || gate.writing {
                return Err(FrameError::Lease(LeaseError::Busy));
            }
            if gate.raw_started {
                return Err(FrameError::Lease(LeaseError::RawIoStarted));
            }
            gate.framed = true;
        }
        Ok(Self {
            version: lease.version,
            lease,
            max_incoming,
            max_outgoing,
            input: bytes::BytesMut::new(),
            connect_attempted: false,
        })
    }

    fn fence(&self) {
        self.lease.tcp.gate.lock().retiring = true;
    }
    fn live(&self) -> Result<(), FrameError> {
        let inactive = {
            let gate = self.lease.tcp.gate.lock();
            gate.retiring || !gate.framed
        };
        if inactive {
            Err(FrameError::Lease(LeaseError::WrongLeaseOrState))
        } else {
            Ok(())
        }
    }
    fn check_connack_body(&self) -> Result<(), mqtt_proto::MqttError> {
        use mqtt_proto::{MqttError, varint::peek_varint};
        if self.input.first() != Some(&0x20) {
            return Ok(());
        }
        let Some((remaining, length_bytes)) = peek_varint(&self.input[1..])? else {
            return Ok(());
        };
        let header = 1 + length_bytes;
        let total = header + remaining as usize;
        // Let the shared decoder handle incomplete or over-limit frames.
        if total > self.max_incoming || self.input.len() < total {
            return Ok(());
        }
        let body = &self.input[header..total];
        let exact = if self.version.is_v5() {
            if body.len() < 2 {
                return Ok(());
            }
            let Some((property_bytes, property_length_bytes)) = peek_varint(&body[2..])? else {
                return Ok(());
            };
            2 + property_length_bytes + property_bytes as usize == body.len()
        } else {
            body.len() == 2
        };
        if !exact {
            return Err(MqttError::MalformedPacket(
                "CONNACK body has trailing or truncated property bytes".into(),
            ));
        }
        Ok(())
    }

    fn decode(&mut self) -> Result<Option<mqtt_proto::packet::Packet>, FrameError> {
        if let Err(error) = self.check_connack_body() {
            self.fence();
            return Err(FrameError::Protocol(error));
        }
        match mqtt_proto::packet::Packet::decode_with_limit(
            &mut self.input,
            self.version,
            self.max_incoming,
        ) {
            Ok(packet) => Ok(packet),
            Err(error) => {
                self.fence();
                Err(FrameError::Protocol(error))
            }
        }
    }

    /// Return at most one packet; `None` means partial input or a normal read
    /// timeout. Buffered packet bytes and caller-held results are distinct
    /// from session payload reservations. Decoded fields inherit parser limits.
    pub(crate) fn read_next(&mut self) -> Result<Option<mqtt_proto::packet::Packet>, FrameError> {
        self.live()?;
        if let Some(packet) = self.decode()? {
            return Ok(Some(packet));
        }
        let remaining = self.max_incoming - self.input.len();
        if remaining == 0 {
            self.fence();
            return Err(FrameError::IncomingBufferFull);
        }
        let mut scratch = [0; 1024];
        let n = match self
            .lease
            .tcp
            .read_with_mode(&mut scratch[..remaining.min(1024)], true)
        {
            Ok(0) if self.input.is_empty() => return Err(FrameError::Eof),
            Ok(0) => return Err(FrameError::Truncated),
            Ok(n) => n,
            Err(LeaseError::Read(error))
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                ) =>
            {
                return Ok(None);
            }
            Err(error) => return Err(FrameError::Lease(error)),
        };
        self.input.extend_from_slice(&scratch[..n]);
        self.decode()
    }

    /// Encode and write exactly one authorized QoS2 action. One write permit
    /// spans all partial syscalls so frames cannot interleave. A model write
    /// confirmation is committed only after the entire frame is accepted.
    pub(crate) fn write_action(
        &mut self,
        owner: &mut TcpSessionTransport,
        id: u16,
        ticket: Ticket,
        kind: WriteKind,
    ) -> Result<(), FrameError> {
        self.write_action_with(owner, id, ticket, kind, || {})
    }

    fn write_action_with(
        &mut self,
        owner: &mut TcpSessionTransport,
        id: u16,
        ticket: Ticket,
        kind: WriteKind,
        after_io: impl FnOnce(),
    ) -> Result<(), FrameError> {
        use mqtt_proto::{
            QoS, ack::SimpleAck, packet::Packet, properties::Properties, publish::PublishPacket,
        };
        self.live()?;
        let action = owner.begin_write(&self.lease, id, ticket, kind)?;
        let packet = match action {
            SendAction::Publish {
                id,
                dup,
                topic,
                payload,
                ..
            } => Packet::Publish(PublishPacket {
                dup,
                qos: QoS::ExactlyOnce,
                retain: false,
                topic,
                packet_id: Some(id),
                payload: bytes::Bytes::from(payload),
                properties: Properties::new(),
            }),
            SendAction::PubRel { id, .. } => Packet::PubRel(SimpleAck::success(id)),
            SendAction::PubRec { id, reason, .. } => Packet::PubRec(SimpleAck {
                packet_id: id,
                reason_code: reason,
                properties: Properties::new(),
            }),
            SendAction::PubComp { id, reason, .. } => Packet::PubComp(SimpleAck {
                packet_id: id,
                reason_code: reason,
                properties: Properties::new(),
            }),
        };
        let bytes = match packet.encode(self.version) {
            Ok(bytes) => bytes,
            Err(error) => {
                self.fence();
                return Err(FrameError::Protocol(error));
            }
        };
        if bytes.len() > self.max_outgoing {
            self.fence();
            return Err(FrameError::OutputTooLarge);
        }
        self.write_frame(&bytes)?;
        // If retirement raced after the syscall/permit, the session lease
        // check fails here rather than confirming it against a replacement.
        after_io();
        if let Err(source) = owner.write_complete(&self.lease, id, ticket, kind) {
            self.fence();
            return Err(FrameError::ConfirmationUncertain {
                accepted: bytes.len(),
                source,
            });
        }
        Ok(())
    }

    fn write_frame(&self, bytes: &[u8]) -> Result<(), FrameError> {
        let permit = match self.lease.tcp.permit_with_mode(IoKind::Write, true) {
            Ok(permit) => permit,
            Err(error) => {
                self.fence();
                return Err(FrameError::Lease(error));
            }
        };
        let mut offset = 0;
        let mut error = None;
        while offset < bytes.len() {
            if permit.gate.lock().retiring {
                break;
            }
            match (&**permit.socket.as_ref().expect("active permit owns socket"))
                .write(&bytes[offset..])
            {
                Ok(0) => {
                    error = Some(io::Error::from(io::ErrorKind::WriteZero));
                    break;
                }
                Ok(n) => offset += n,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => {
                    error = Some(err);
                    break;
                }
            }
        }
        let failed = offset != bytes.len() || error.is_some();
        let retired = permit.complete(failed);
        if failed || retired {
            return Err(FrameError::WriteUncertain {
                accepted: offset,
                source: error,
            });
        }
        Ok(())
    }

    /// Apply a successful CONNACK from this lease. This narrow stage accepts
    /// only Session Expiry Interval; other properties require functionality
    /// (flow control, aliases, auth, etc.) not implemented by this driver.
    pub(crate) fn apply_connack(
        &mut self,
        owner: &mut TcpSessionTransport,
        packet: mqtt_proto::connect::ConnAckPacket,
    ) -> Result<Vec<ReplayItem>, FrameError> {
        use mqtt_proto::properties::Property;
        self.live()?;
        if packet.reason_code.0 != 0 {
            self.fence();
            return Err(FrameError::ConnackRejected(packet.reason_code.0));
        }
        let mut expiry = None;
        for property in &packet.properties.0 {
            match property {
                Property::SessionExpiryInterval(value) if self.version.is_v5() => {
                    if expiry.replace(*value).is_some() {
                        self.fence();
                        return Err(FrameError::DuplicateSessionExpiry);
                    }
                }
                _ => {
                    self.fence();
                    return Err(FrameError::UnsupportedConnackProperty);
                }
            }
        }
        match owner.accept_connack(&self.lease, packet.session_present, expiry) {
            Ok(actions) => Ok(actions),
            Err(error) => {
                self.fence();
                Err(FrameError::Lease(error))
            }
        }
    }

    /// Send a minimal CONNECT without credentials, Will or enhanced auth.
    /// A nonempty client ID is pinned across reconnects until explicit reset.
    pub(crate) fn write_connect(
        &mut self,
        owner: &mut TcpSessionTransport,
        client_id: &str,
        keep_alive: u16,
    ) -> Result<(), FrameError> {
        use mqtt_proto::{
            connect::ConnectPacket,
            packet::Packet,
            properties::{Properties, Property},
        };
        self.live()?;
        if self.connect_attempted {
            return Err(FrameError::ConnectAlreadyAttempted);
        }
        if client_id.is_empty() || client_id.len() > u16::MAX as usize || client_id.contains('\0') {
            return Err(FrameError::InvalidClientId);
        }
        if !owner
            .active_session(&self.lease)?
            .is_connecting(self.lease.session)
        {
            return Err(FrameError::Lease(LeaseError::WrongLeaseOrState));
        }
        if owner
            .client_id
            .as_deref()
            .is_some_and(|known| known != client_id)
        {
            return Err(FrameError::IdentityMismatch);
        }
        let mut properties = Properties::new();
        if let Some(expiry) = self.lease.requested_expiry {
            properties.push(Property::SessionExpiryInterval(expiry));
        }
        let packet = Packet::Connect(ConnectPacket {
            version: self.version,
            client_id: client_id.to_owned(),
            clean_start: self.lease.clean_start,
            keep_alive,
            username: None,
            password: None,
            will: None,
            properties,
        });
        let bytes = packet.encode(self.version).map_err(FrameError::Protocol)?;
        if bytes.len() > self.max_outgoing {
            return Err(FrameError::OutputTooLarge);
        }
        if owner.client_id.is_none() {
            owner.client_id = Some(client_id.to_owned());
        }
        self.connect_attempted = true;
        self.write_frame(&bytes)?;
        let mut gate = self.lease.tcp.gate.lock();
        if gate.retiring {
            return Err(FrameError::ConfirmationUncertain {
                accepted: bytes.len(),
                source: LeaseError::WrongLeaseOrState,
            });
        }
        gate.connect_written = true;
        Ok(())
    }
}

impl Drop for TcpFrameCodec {
    fn drop(&mut self) {
        // Input may contain an incomplete or pipelined frame. Do not allow a
        // later reader to treat the remaining stream bytes as a fresh frame.
        self.fence();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::{Bytes, BytesMut};
    use mqtt_proto::{
        QoS,
        ack::SimpleAck,
        connect::{ConnAckPacket, ConnectPacket, ConnectReasonCode},
        packet::Packet,
        properties::{Properties, Property},
        publish::PublishPacket,
    };
    use std::{net::TcpListener, sync::mpsc, thread, time::Duration};

    fn pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        pair_at(&listener)
    }
    fn pair_at(listener: &TcpListener) -> (TcpStream, TcpStream) {
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (peer, _) = listener.accept().unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        (client, peer)
    }
    fn expiry(version: MqttVersion) -> Option<u32> {
        version.is_v5().then_some(30)
    }
    fn send_peer(io: &mut TcpStream, version: MqttVersion, packet: Packet) {
        io.write_all(&packet.encode(version).unwrap()).unwrap();
    }
    fn read_peer(io: &mut TcpStream, version: MqttVersion) -> Packet {
        let mut buf = BytesMut::new();
        loop {
            let mut byte = [0];
            io.read_exact(&mut byte).unwrap();
            buf.extend_from_slice(&byte);
            if let Some(packet) = Packet::decode(&mut buf, version).unwrap() {
                return packet;
            }
        }
    }
    fn send_lease(lease: &TcpSessionLease, version: MqttVersion, packet: Packet) {
        let bytes = packet.encode(version).unwrap();
        let mut offset = 0;
        while offset < bytes.len() {
            let n = lease.tcp().write(&bytes[offset..]).unwrap();
            assert!(n > 0);
            offset += n;
        }
    }
    fn read_lease(lease: &TcpSessionLease, version: MqttVersion) -> Packet {
        let mut buf = BytesMut::new();
        loop {
            let mut byte = [0];
            assert_eq!(lease.tcp().read(&mut byte).unwrap(), 1);
            buf.extend_from_slice(&byte);
            if let Some(packet) = Packet::decode(&mut buf, version).unwrap() {
                return packet;
            }
        }
    }
    fn connect_packet(version: MqttVersion) -> Packet {
        let mut properties = Properties::new();
        if version.is_v5() {
            properties.push(Property::SessionExpiryInterval(30));
        }
        Packet::Connect(ConnectPacket {
            version,
            client_id: "tcp-lease".into(),
            clean_start: false,
            keep_alive: 30,
            username: None,
            password: None,
            will: None,
            properties,
        })
    }
    fn begin_retirement(owner: &mut TcpSessionTransport, lease: &TcpSessionLease) {
        match owner.begin_retirement(lease) {
            Ok(()) | Err(LeaseError::Shutdown(_)) => {}
            Err(error) => panic!("retirement failed: {error:?}"),
        }
    }

    fn connack(present: bool) -> Packet {
        Packet::ConnAck(ConnAckPacket {
            session_present: present,
            reason_code: ConnectReasonCode::SUCCESS,
            properties: Properties::new(),
        })
    }

    #[test]
    fn retirement_waits_for_inflight_read_and_fences_old_generation_on_real_tcp() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let (socket, mut peer) = pair_at(&listener);
        let mut owner = TcpSessionTransport::new(MqttVersion::V5, 4, 1024).unwrap();
        let first = owner.attach(socket, false, Some(30)).unwrap();
        owner.accept_connack(&first, false, None).unwrap();
        let worker_lease = first.tcp().clone();
        let (started_tx, started_rx) = mpsc::channel();
        let (read_tx, read_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let worker = thread::spawn(move || {
            let permit = worker_lease.permit(IoKind::Read).unwrap();
            started_tx.send(()).unwrap();
            let mut buf = [0u8; 1];
            let result =
                (&**permit.socket.as_ref().expect("active permit owns socket")).read(&mut buf);
            read_tx.send(result.map(|n| n == 0)).unwrap();
            release_rx.recv().unwrap();
            permit.complete(false)
        });
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(read_rx.recv_timeout(Duration::from_millis(50)).is_err());
        owner.begin_retirement(&first).unwrap();
        assert!(
            read_rx
                .recv_timeout(Duration::from_secs(5))
                .unwrap()
                .is_ok()
        );
        assert!(!owner.try_finish_retirement(&first).unwrap());
        let (next_socket, next_peer) = pair_at(&listener);
        assert!(matches!(
            owner.attach(next_socket, false, Some(30)),
            Err(LeaseError::WrongLeaseOrState)
        ));
        assert!(matches!(
            first.tcp().write(b"old"),
            Err(LeaseError::WrongLeaseOrState)
        ));
        release_tx.send(()).unwrap();
        assert!(worker.join().unwrap());
        assert!(owner.try_finish_retirement(&first).unwrap());
        assert_eq!(peer.read(&mut [0u8; 1]).unwrap(), 0);
        // Retry with a new socket because failed attach consumed its stream.
        drop(next_peer);
        let (next_socket, mut next_peer) = pair_at(&listener);
        let second = owner.attach(next_socket, false, Some(30)).unwrap();
        owner.accept_connack(&second, true, None).unwrap();
        assert!(matches!(
            owner.accept_connack(&first, true, None),
            Err(LeaseError::WrongLeaseOrState)
        ));
        assert!(matches!(
            first.tcp().read(&mut [0]),
            Err(LeaseError::WrongLeaseOrState)
        ));
        assert_eq!(second.tcp().write(&[0xc0, 0]).unwrap(), 2);
        let mut ping = [0; 2];
        next_peer.read_exact(&mut ping).unwrap();
        assert_eq!(ping, [0xc0, 0]);
        next_peer.write_all(&[0xd0, 0]).unwrap();
        let mut pong = [0; 2];
        let mut received = 0;
        while received < 2 {
            received += second.tcp().read(&mut pong[received..]).unwrap();
        }
        assert_eq!(pong, [0xd0, 0]);
    }

    #[test]
    fn cross_owner_session_tickets_cannot_authorize_tcp_writes() {
        let (a_socket, _a_peer) = pair();
        let (b_socket, _b_peer) = pair();
        let mut a = TcpSessionTransport::new(MqttVersion::V311, 2, 100).unwrap();
        let mut b = TcpSessionTransport::new(MqttVersion::V311, 2, 100).unwrap();
        let a_lease = a.attach(a_socket, false, None).unwrap();
        let b_lease = b.attach(b_socket, false, None).unwrap();
        a.accept_connack(&a_lease, false, None).unwrap();
        b.accept_connack(&b_lease, false, None).unwrap();
        let a_item = a.publish(&a_lease, "a".into(), vec![]).unwrap();
        let b_item = b.publish(&b_lease, "b".into(), vec![]).unwrap();
        assert_eq!(a_item.id, b_item.id);
        assert!(matches!(
            b.begin_write(&a_lease, b_item.id, b_item.ticket, WriteKind::Publish),
            Err(LeaseError::WrongLeaseOrState)
        ));
        assert!(matches!(
            b.begin_write(&b_lease, b_item.id, a_item.ticket, WriteKind::Publish),
            Err(LeaseError::Session(SessionError::UnknownPacket))
        ));
        assert!(
            b.begin_write(&b_lease, b_item.id, b_item.ticket, WriteKind::Publish)
                .is_ok()
        );
    }

    #[test]
    fn registration_single_flight_and_drop_fence_the_socket() {
        let (socket, mut peer) = pair();
        let mut owner = TcpSessionTransport::new(MqttVersion::V311, 2, 100).unwrap();
        let lease = owner.attach(socket, false, None).unwrap();
        let permit = lease.tcp().permit(IoKind::Write).unwrap();
        assert!(matches!(lease.tcp().write(b"x"), Err(LeaseError::Busy)));
        drop(permit);
        assert_eq!(lease.tcp().write(b"x").unwrap(), 1);
        let mut input = [0];
        peer.read_exact(&mut input).unwrap();
        assert_eq!(&input, b"x");
        drop(owner);
        assert!(matches!(
            lease.tcp().write(b"y"),
            Err(LeaseError::WrongLeaseOrState)
        ));
        assert_eq!(peer.read(&mut input).unwrap(), 0);
    }

    #[test]
    fn eof_fences_new_io_but_read_timeout_does_not() {
        let (socket, mut peer) = pair();
        socket
            .set_read_timeout(Some(Duration::from_millis(50)))
            .unwrap();
        let mut owner = TcpSessionTransport::new(MqttVersion::V311, 2, 100).unwrap();
        let lease = owner.attach(socket, false, None).unwrap();
        owner.accept_connack(&lease, false, None).unwrap();
        assert!(matches!(lease.tcp().read(&mut []), Ok(0)));
        assert!(
            matches!(lease.tcp().read(&mut [0]), Err(LeaseError::Read(e)) if matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut))
        );
        peer.write_all(b"x").unwrap();
        let mut data = [0];
        assert_eq!(lease.tcp().read(&mut data).unwrap(), 1);
        assert_eq!(&data, b"x");
        drop(peer);
        assert_eq!(lease.tcp().read(&mut data).unwrap(), 0);
        assert!(matches!(
            lease.tcp().write(b"y"),
            Err(LeaseError::WrongLeaseOrState)
        ));
        assert!(matches!(
            owner.next_inbound_ack(&lease),
            Err(LeaseError::WrongLeaseOrState)
        ));
        begin_retirement(&mut owner, &lease);
        assert!(owner.try_finish_retirement(&lease).unwrap());
    }

    #[test]
    fn completion_releases_socket_before_retirement_flag() {
        let (socket, _peer) = pair();
        let mut owner = TcpSessionTransport::new(MqttVersion::V311, 2, 100).unwrap();
        let lease = owner.attach(socket, false, None).unwrap();
        let permit = lease.tcp().permit(IoKind::Write).unwrap();
        let weak = Arc::downgrade(permit.socket.as_ref().unwrap());
        begin_retirement(&mut owner, &lease);
        let (released_tx, released_rx) = mpsc::channel();
        let (continue_tx, continue_rx) = mpsc::channel();
        let worker = thread::spawn(move || {
            permit.complete_with(false, || {
                released_tx.send(()).unwrap();
                continue_rx.recv().unwrap();
            })
        });
        released_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(
            weak.strong_count(),
            1,
            "permit released its socket reference"
        );
        assert!(
            !owner.try_finish_retirement(&lease).unwrap(),
            "permit still holds its slot"
        );
        continue_tx.send(()).unwrap();
        assert!(worker.join().unwrap());
        assert!(owner.try_finish_retirement(&lease).unwrap());
        assert!(
            weak.upgrade().is_none(),
            "retirement released final descriptor owner"
        );
    }

    #[test]
    fn dropped_permit_releases_socket_before_retirement_flag() {
        let (socket, _peer) = pair();
        let mut owner = TcpSessionTransport::new(MqttVersion::V311, 2, 100).unwrap();
        let lease = owner.attach(socket, false, None).unwrap();
        let permit = lease.tcp().permit(IoKind::Read).unwrap();
        let weak = Arc::downgrade(permit.socket.as_ref().unwrap());
        begin_retirement(&mut owner, &lease);
        // Hold the gate so the destructor cannot clear the in-flight flag.
        let gate = lease.tcp.gate.lock();
        let (started_tx, started_rx) = mpsc::channel();
        let worker = thread::spawn(move || {
            started_tx.send(()).unwrap();
            drop(permit);
        });
        started_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while weak.strong_count() > 1 && std::time::Instant::now() < deadline {
            thread::yield_now();
        }
        assert_eq!(
            weak.strong_count(),
            1,
            "Drop releases socket before clearing slot"
        );
        assert!(gate.reading);
        drop(gate);
        worker.join().unwrap();
        assert!(owner.try_finish_retirement(&lease).unwrap());
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn failed_write_completion_atomically_fences_before_releasing_slot() {
        let (socket, _peer) = pair();
        let mut owner = TcpSessionTransport::new(MqttVersion::V311, 2, 100).unwrap();
        let lease = owner.attach(socket, false, None).unwrap();
        let permit = lease.tcp().permit(IoKind::Write).unwrap();
        assert!(!permit.complete(true));
        assert!(matches!(
            lease.tcp().write(b"x"),
            Err(LeaseError::WrongLeaseOrState)
        ));
        begin_retirement(&mut owner, &lease);
        assert!(owner.try_finish_retirement(&lease).unwrap());
    }

    #[test]
    fn session_loss_on_real_connack_preserves_accepted_inbound_for_recovery() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        for version in [MqttVersion::V311, MqttVersion::V5] {
            let (socket, mut peer) = pair_at(&listener);
            let mut owner = TcpSessionTransport::new(version, 4, 1024).unwrap();
            let first = owner.attach(socket, false, expiry(version)).unwrap();
            send_lease(&first, version, connect_packet(version));
            assert!(matches!(read_peer(&mut peer, version), Packet::Connect(_)));
            send_peer(&mut peer, version, connack(false));
            assert!(matches!(read_lease(&first, version), Packet::ConnAck(_)));
            owner.accept_connack(&first, false, None).unwrap();
            send_peer(
                &mut peer,
                version,
                Packet::Publish(PublishPacket {
                    dup: false,
                    qos: QoS::ExactlyOnce,
                    retain: false,
                    topic: "test/qos2".into(),
                    packet_id: Some(19),
                    payload: Bytes::from_static(b"held"),
                    properties: Properties::new(),
                }),
            );
            let Packet::Publish(publish) = read_lease(&first, version) else {
                panic!("expected PUBLISH")
            };
            owner
                .receive_publish(
                    &first,
                    publish.packet_id.unwrap(),
                    publish.topic,
                    publish.payload.to_vec(),
                )
                .unwrap();
            let ack = owner.next_inbound_ack(&first).unwrap().unwrap();
            owner
                .begin_write(&first, ack.id, ack.ticket, ack.kind)
                .unwrap();
            send_lease(&first, version, Packet::PubRec(SimpleAck::success(ack.id)));
            assert!(matches!(read_peer(&mut peer, version), Packet::PubRec(_)));
            owner
                .write_complete(&first, ack.id, ack.ticket, ack.kind)
                .unwrap();
            begin_retirement(&mut owner, &first);
            assert!(owner.try_finish_retirement(&first).unwrap());
            let (socket, mut peer) = pair_at(&listener);
            let second = owner.attach(socket, false, expiry(version)).unwrap();
            send_lease(&second, version, connect_packet(version));
            assert!(matches!(read_peer(&mut peer, version), Packet::Connect(_)));
            send_peer(&mut peer, version, connack(false));
            assert!(
                matches!(read_lease(&second, version), Packet::ConnAck(c) if !c.session_present)
            );
            assert!(matches!(
                owner.accept_connack(&second, false, None),
                Err(LeaseError::Session(SessionError::SessionLost))
            ));
            begin_retirement(&mut owner, &second);
            assert!(owner.try_finish_retirement(&second).unwrap());
            assert!(matches!(
                owner.discard_uncertain(),
                Err(LeaseError::Session(SessionError::UnresolvedInbound))
            ));
            let (message, may_have_been_acknowledged) = owner.recover_unsettled().unwrap().unwrap();
            assert_eq!(message.payload, b"held");
            assert!(may_have_been_acknowledged);
            owner.discard_uncertain().unwrap();
        }
    }

    #[test]
    fn rebind_cannot_silently_change_broker_endpoint() {
        let (socket, _peer) = pair();
        let mut owner = TcpSessionTransport::new(MqttVersion::V311, 4, 100).unwrap();
        let first = owner.attach(socket, false, None).unwrap();
        owner.accept_connack(&first, false, None).unwrap();
        let admission = owner.publish(&first, "out".into(), vec![]).unwrap();
        owner
            .begin_write(&first, admission.id, admission.ticket, WriteKind::Publish)
            .unwrap();
        begin_retirement(&mut owner, &first);
        assert!(owner.try_finish_retirement(&first).unwrap());
        let other_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let (other, _other_peer) = pair_at(&other_listener);
        assert!(matches!(
            owner.attach(other, false, None),
            Err(LeaseError::PeerMismatch)
        ));
        let discarded = owner.discard_uncertain().unwrap();
        assert_eq!(discarded.len(), 1);
        assert!(discarded[0].may_have_been_sent);
        let (other, _other_peer) = pair_at(&other_listener);
        assert!(
            owner.attach(other, true, None).is_ok(),
            "explicit reset permits a new endpoint"
        );
    }

    #[test]
    fn generation_exhaustion_never_reuses_an_old_lease() {
        let (socket, _) = pair();
        let mut owner = TcpSessionTransport::new(MqttVersion::V311, 2, 100).unwrap();
        owner.generation = u64::MAX;
        assert!(matches!(
            owner.attach(socket, false, None),
            Err(LeaseError::GenerationExhausted)
        ));
        assert!(matches!(owner.transport, TransportState::Detached));
    }

    fn read_framed(codec: &mut TcpFrameCodec) -> Packet {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            assert!(
                std::time::Instant::now() < deadline,
                "framed packet timed out"
            );
            if let Some(packet) = codec.read_next().unwrap() {
                return packet;
            }
            // Avoid spinning while retaining the deadline and packet assertions.
            thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn framing_claim_rejects_completed_partial_raw_read() {
        let (socket, mut peer) = pair();
        let mut owner = TcpSessionTransport::new(MqttVersion::V311, 4, 100).unwrap();
        let lease = owner.attach(socket, false, None).unwrap();
        peer.write_all(&[0xd0, 0x00]).unwrap();
        let mut first = [0];
        assert_eq!(lease.tcp().read(&mut first).unwrap(), 1);
        assert_eq!(first, [0xd0]);
        assert!(matches!(
            TcpFrameCodec::new(lease, 32, 32),
            Err(FrameError::Lease(LeaseError::RawIoStarted))
        ));
    }

    #[test]
    fn framing_claim_rejects_completed_partial_raw_write() {
        let (socket, mut peer) = pair();
        let mut owner = TcpSessionTransport::new(MqttVersion::V311, 4, 100).unwrap();
        let lease = owner.attach(socket, false, None).unwrap();
        assert_eq!(lease.tcp().write(&[0xc0]).unwrap(), 1);
        let mut first = [0];
        peer.read_exact(&mut first).unwrap();
        assert_eq!(first, [0xc0]);
        assert!(matches!(
            TcpFrameCodec::new(lease, 32, 32),
            Err(FrameError::Lease(LeaseError::RawIoStarted))
        ));
    }

    #[test]
    fn raw_attempts_without_transferred_bytes_still_preclude_framing() {
        for mode in 0..3 {
            let (socket, _peer) = pair();
            socket
                .set_read_timeout(Some(Duration::from_millis(30)))
                .unwrap();
            let mut owner = TcpSessionTransport::new(MqttVersion::V311, 4, 100).unwrap();
            let lease = owner.attach(socket, false, None).unwrap();
            match mode {
                0 => assert_eq!(lease.tcp().read(&mut []).unwrap(), 0),
                1 => assert_eq!(lease.tcp().write(&[]).unwrap(), 0),
                2 => assert!(
                    matches!(lease.tcp().read(&mut [0]), Err(LeaseError::Read(e)) if matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut))
                ),
                _ => unreachable!(),
            }
            assert!(matches!(
                TcpFrameCodec::new(lease, 32, 32),
                Err(FrameError::Lease(LeaseError::RawIoStarted))
            ));
        }
    }

    #[test]
    fn framed_connack_rejects_unconsumed_body_and_fences() {
        let (socket, mut peer) = pair();
        let mut owner = TcpSessionTransport::new(MqttVersion::V5, 4, 100).unwrap();
        let lease = owner.attach(socket, false, Some(30)).unwrap();
        let mut codec = TcpFrameCodec::new(lease.clone(), 32, 128).unwrap();
        codec
            .write_connect(&mut owner, "connack-trailing-test", 30)
            .unwrap();
        assert!(matches!(
            read_peer(&mut peer, MqttVersion::V5),
            Packet::Connect(_)
        ));
        peer.write_all(&[0x20, 0x06, 0x00]).unwrap();
        assert!(codec.read_next().unwrap().is_none());
        peer.write_all(&[0x00, 0x00, 0x21, 0x00, 0x01]).unwrap();
        loop {
            match codec.read_next() {
                Ok(None) => continue,
                Err(FrameError::Protocol(_)) => break,
                other => panic!("expected malformed CONNACK: {other:?}"),
            }
        }
        assert!(matches!(
            lease.tcp().read(&mut [0]),
            Err(LeaseError::WrongLeaseOrState)
        ));
        assert!(matches!(
            owner.next_inbound_ack(&lease),
            Err(LeaseError::WrongLeaseOrState)
        ));
        begin_retirement(&mut owner, &lease);
        assert!(owner.try_finish_retirement(&lease).unwrap());
    }

    #[test]
    fn framed_connack_v311_rejects_extra_body_bytes() {
        let (socket, mut peer) = pair();
        let mut owner = TcpSessionTransport::new(MqttVersion::V311, 4, 100).unwrap();
        let lease = owner.attach(socket, false, None).unwrap();
        let mut codec = TcpFrameCodec::new(lease.clone(), 32, 128).unwrap();
        codec
            .write_connect(&mut owner, "connack-v311-test", 30)
            .unwrap();
        assert!(matches!(
            read_peer(&mut peer, MqttVersion::V311),
            Packet::Connect(_)
        ));
        peer.write_all(&[0x20, 0x03, 0x00, 0x00, 0x00]).unwrap();
        loop {
            match codec.read_next() {
                Ok(None) => continue,
                Err(FrameError::Protocol(_)) => break,
                other => panic!("expected malformed CONNACK: {other:?}"),
            }
        }
        assert!(matches!(
            owner.next_inbound_ack(&lease),
            Err(LeaseError::WrongLeaseOrState)
        ));
        begin_retirement(&mut owner, &lease);
        assert!(owner.try_finish_retirement(&lease).unwrap());
    }

    #[test]
    fn framed_connack_exact_properties_and_pipelined_packet_remain_valid() {
        let (socket, mut peer) = pair();
        let mut owner = TcpSessionTransport::new(MqttVersion::V5, 4, 100).unwrap();
        let lease = owner.attach(socket, false, Some(30)).unwrap();
        let mut codec = TcpFrameCodec::new(lease.clone(), 128, 128).unwrap();
        codec
            .write_connect(&mut owner, "connack-pipeline-test", 30)
            .unwrap();
        assert!(matches!(
            read_peer(&mut peer, MqttVersion::V5),
            Packet::Connect(_)
        ));
        let mut properties = Properties::new();
        properties.push(Property::SessionExpiryInterval(8));
        let ack = Packet::ConnAck(ConnAckPacket {
            session_present: false,
            reason_code: ConnectReasonCode::SUCCESS,
            properties,
        });
        let mut frames = ack.encode(MqttVersion::V5).unwrap().to_vec();
        frames.extend_from_slice(&Packet::PingResp.encode(MqttVersion::V5).unwrap());
        peer.write_all(&frames).unwrap();
        let Packet::ConnAck(ack) = read_framed(&mut codec) else {
            panic!("expected CONNACK")
        };
        assert!(matches!(
            ack.properties.0.as_slice(),
            [Property::SessionExpiryInterval(8)]
        ));
        codec.apply_connack(&mut owner, ack).unwrap();
        assert!(matches!(read_framed(&mut codec), Packet::PingResp));
    }

    #[test]
    fn framing_claim_excludes_a_second_codec_and_raw_io() {
        let (socket, _peer) = pair();
        socket
            .set_read_timeout(Some(Duration::from_millis(50)))
            .unwrap();
        let mut owner = TcpSessionTransport::new(MqttVersion::V311, 4, 100).unwrap();
        let lease = owner.attach(socket, false, None).unwrap();
        owner.accept_connack(&lease, false, None).unwrap();
        let codec = TcpFrameCodec::new(lease.clone(), 32, 32).unwrap();
        assert!(matches!(
            TcpFrameCodec::new(lease.clone(), 32, 32),
            Err(FrameError::Lease(LeaseError::Busy))
        ));
        assert!(matches!(lease.tcp().write(b"raw"), Err(LeaseError::Busy)));
        assert!(matches!(lease.tcp().read(&mut [0]), Err(LeaseError::Busy)));
        drop(codec);
        assert!(matches!(
            lease.tcp().write(b"raw"),
            Err(LeaseError::WrongLeaseOrState)
        ));
    }

    #[test]
    fn framing_claim_waits_for_raw_io_and_drop_with_buffer_requires_retirement() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let (socket, peer) = pair_at(&listener);
        let mut owner = TcpSessionTransport::new(MqttVersion::V311, 4, 100).unwrap();
        let lease = owner.attach(socket, false, None).unwrap();
        owner.accept_connack(&lease, false, None).unwrap();
        let read = lease.tcp.permit(IoKind::Read).unwrap();
        assert!(matches!(
            TcpFrameCodec::new(lease.clone(), 32, 32),
            Err(FrameError::Lease(LeaseError::Busy))
        ));
        drop(read);
        let write = lease.tcp.permit(IoKind::Write).unwrap();
        assert!(matches!(
            TcpFrameCodec::new(lease.clone(), 32, 32),
            Err(FrameError::Lease(LeaseError::Busy))
        ));
        drop(write);
        assert!(matches!(
            TcpFrameCodec::new(lease.clone(), 32, 32),
            Err(FrameError::Lease(LeaseError::RawIoStarted))
        ));
        begin_retirement(&mut owner, &lease);
        assert!(owner.try_finish_retirement(&lease).unwrap());
        drop(peer);
        let (socket, mut peer) = pair_at(&listener);
        let lease = owner.attach(socket, false, None).unwrap();
        owner.accept_connack(&lease, true, None).unwrap();
        let mut codec = TcpFrameCodec::new(lease.clone(), 32, 32).unwrap();
        peer.write_all(&[0x30, 0x03, 0x00]).unwrap();
        assert!(codec.read_next().unwrap().is_none());
        drop(codec);
        assert!(matches!(
            lease.tcp().read(&mut [0]),
            Err(LeaseError::WrongLeaseOrState)
        ));
        assert!(matches!(
            TcpFrameCodec::new(lease.clone(), 32, 32),
            Err(FrameError::Lease(LeaseError::WrongLeaseOrState))
        ));
        begin_retirement(&mut owner, &lease);
        assert!(owner.try_finish_retirement(&lease).unwrap());
        let (socket, _peer) = pair_at(&listener);
        let next = owner.attach(socket, false, None).unwrap();
        owner.accept_connack(&next, true, None).unwrap();
        assert!(TcpFrameCodec::new(next, 32, 32).is_ok());
    }

    #[test]
    fn raw_and_framed_claims_race_atomically_for_each_direction() {
        for kind in [IoKind::Read, IoKind::Write] {
            let (socket, _peer) = pair();
            let mut owner = TcpSessionTransport::new(MqttVersion::V311, 4, 100).unwrap();
            let lease = owner.attach(socket, false, None).unwrap();
            let start = Arc::new(std::sync::Barrier::new(3));
            let finish = Arc::new(std::sync::Barrier::new(3));
            let (tx, rx) = mpsc::channel();
            let raw = {
                let lease = lease.clone();
                let start = start.clone();
                let finish = finish.clone();
                let tx = tx.clone();
                thread::spawn(move || {
                    start.wait();
                    let permit = lease.tcp.permit(kind);
                    tx.send(permit.is_ok()).unwrap();
                    finish.wait();
                    drop(permit);
                })
            };
            let framed = {
                let lease = lease.clone();
                let start = start.clone();
                let finish = finish.clone();
                thread::spawn(move || {
                    start.wait();
                    let codec = TcpFrameCodec::new(lease, 32, 32);
                    tx.send(codec.is_ok()).unwrap();
                    finish.wait();
                    drop(codec);
                })
            };
            start.wait();
            let results = [
                rx.recv_timeout(Duration::from_secs(5)).unwrap(),
                rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            ];
            assert_eq!(results.iter().filter(|won| **won).count(), 1);
            finish.wait();
            raw.join().unwrap();
            framed.join().unwrap();
            assert!(TcpFrameCodec::new(lease.clone(), 32, 32).is_err());
            begin_retirement(&mut owner, &lease);
            assert!(owner.try_finish_retirement(&lease).unwrap());
        }
    }

    #[test]
    fn simultaneous_framing_claims_have_exactly_one_winner() {
        let (socket, _peer) = pair();
        let mut owner = TcpSessionTransport::new(MqttVersion::V311, 4, 100).unwrap();
        let lease = owner.attach(socket, false, None).unwrap();
        owner.accept_connack(&lease, false, None).unwrap();
        let start = Arc::new(std::sync::Barrier::new(3));
        let finish = Arc::new(std::sync::Barrier::new(3));
        let (tx, rx) = mpsc::channel();
        let workers: Vec<_> = (0..2)
            .map(|_| {
                let start = start.clone();
                let finish = finish.clone();
                let tx = tx.clone();
                let lease = lease.clone();
                thread::spawn(move || {
                    start.wait();
                    let result = TcpFrameCodec::new(lease, 32, 32);
                    tx.send(result.is_ok()).unwrap();
                    finish.wait();
                    drop(result);
                })
            })
            .collect();
        start.wait();
        let results = [
            rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            rx.recv_timeout(Duration::from_secs(5)).unwrap(),
        ];
        assert_eq!(results.iter().filter(|won| **won).count(), 1);
        finish.wait();
        for worker in workers {
            worker.join().unwrap();
        }
        assert!(matches!(
            lease.tcp().write(b"raw"),
            Err(LeaseError::WrongLeaseOrState)
        ));
        begin_retirement(&mut owner, &lease);
        assert!(owner.try_finish_retirement(&lease).unwrap());
    }

    #[test]
    fn framed_connect_pins_identity_and_requires_explicit_reset_to_change_it() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        for version in [MqttVersion::V311, MqttVersion::V5] {
            let (socket, mut peer) = pair_at(&listener);
            let mut owner = TcpSessionTransport::new(version, 4, 1024).unwrap();
            let lease = owner.attach(socket, false, expiry(version)).unwrap();
            let mut codec = TcpFrameCodec::new(lease.clone(), 128, 128).unwrap();
            assert!(matches!(
                codec.write_connect(&mut owner, "", 30),
                Err(FrameError::InvalidClientId)
            ));
            assert!(matches!(
                codec.write_connect(&mut owner, "bad\0id", 30),
                Err(FrameError::InvalidClientId)
            ));
            codec.write_connect(&mut owner, "client-one", 30).unwrap();
            let Packet::Connect(connect) = read_peer(&mut peer, version) else {
                panic!("expected CONNECT")
            };
            assert_eq!(connect.client_id, "client-one");
            assert!(!connect.clean_start);
            if version.is_v5() {
                assert!(matches!(
                    connect.properties.0.as_slice(),
                    [Property::SessionExpiryInterval(30)]
                ));
            } else {
                assert!(connect.properties.0.is_empty());
            }
            assert!(matches!(
                codec.write_connect(&mut owner, "client-one", 30),
                Err(FrameError::ConnectAlreadyAttempted)
            ));
            send_peer(&mut peer, version, connack(false));
            let Packet::ConnAck(ack) = read_framed(&mut codec) else {
                panic!("expected CONNACK")
            };
            codec.apply_connack(&mut owner, ack).unwrap();
            begin_retirement(&mut owner, &lease);
            assert!(owner.try_finish_retirement(&lease).unwrap());
            let (socket, mut peer) = pair_at(&listener);
            let next = owner.attach(socket, false, expiry(version)).unwrap();
            let mut codec = TcpFrameCodec::new(next.clone(), 128, 128).unwrap();
            assert!(matches!(
                codec.write_connect(&mut owner, "client-two", 30),
                Err(FrameError::IdentityMismatch)
            ));
            codec.write_connect(&mut owner, "client-one", 30).unwrap();
            assert!(
                matches!(read_peer(&mut peer, version), Packet::Connect(c) if c.client_id == "client-one")
            );
            begin_retirement(&mut owner, &next);
            assert!(owner.try_finish_retirement(&next).unwrap());
            owner.discard_uncertain().unwrap();
            let (socket, mut peer) = pair_at(&listener);
            let next = owner.attach(socket, false, expiry(version)).unwrap();
            let mut codec = TcpFrameCodec::new(next, 128, 128).unwrap();
            codec.write_connect(&mut owner, "client-two", 30).unwrap();
            assert!(
                matches!(read_peer(&mut peer, version), Packet::Connect(c) if c.client_id == "client-two")
            );
        }
    }

    #[test]
    fn framed_connack_rejects_reasons_duplicate_expiry_and_unsupported_properties() {
        for scenario in 0..3 {
            let (socket, mut peer) = pair();
            let mut owner = TcpSessionTransport::new(MqttVersion::V5, 4, 100).unwrap();
            let lease = owner.attach(socket, false, Some(30)).unwrap();
            let mut codec = TcpFrameCodec::new(lease.clone(), 128, 128).unwrap();
            codec.write_connect(&mut owner, "test", 30).unwrap();
            assert!(matches!(
                read_peer(&mut peer, MqttVersion::V5),
                Packet::Connect(_)
            ));
            let mut ack = ConnAckPacket {
                session_present: false,
                reason_code: ConnectReasonCode::SUCCESS,
                properties: Properties::new(),
            };
            match scenario {
                0 => ack.reason_code = ConnectReasonCode::NOT_AUTHORIZED,
                1 => {
                    ack.properties.push(Property::SessionExpiryInterval(1));
                    ack.properties.push(Property::SessionExpiryInterval(2));
                }
                2 => ack.properties.push(Property::ReceiveMaximum(1)),
                _ => unreachable!(),
            }
            send_peer(&mut peer, MqttVersion::V5, Packet::ConnAck(ack));
            let Packet::ConnAck(ack) = read_framed(&mut codec) else {
                panic!("expected CONNACK")
            };
            let result = codec.apply_connack(&mut owner, ack);
            match scenario {
                0 => assert!(matches!(result, Err(FrameError::ConnackRejected(_)))),
                1 => assert!(matches!(result, Err(FrameError::DuplicateSessionExpiry))),
                2 => assert!(matches!(
                    result,
                    Err(FrameError::UnsupportedConnackProperty)
                )),
                _ => unreachable!(),
            }
            assert!(matches!(
                lease.tcp().write(b"raw"),
                Err(LeaseError::WrongLeaseOrState)
            ));
            begin_retirement(&mut owner, &lease);
            assert!(owner.try_finish_retirement(&lease).unwrap());
        }
    }

    #[test]
    fn framed_connack_expiry_override_is_applied_to_session_retirement() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let (socket, mut peer) = pair_at(&listener);
        let mut owner = TcpSessionTransport::new(MqttVersion::V5, 4, 1024).unwrap();
        let lease = owner.attach(socket, false, Some(30)).unwrap();
        let mut codec = TcpFrameCodec::new(lease.clone(), 128, 128).unwrap();
        codec
            .write_connect(&mut owner, "override-test", 30)
            .unwrap();
        assert!(matches!(
            read_peer(&mut peer, MqttVersion::V5),
            Packet::Connect(_)
        ));
        let mut properties = Properties::new();
        properties.push(Property::SessionExpiryInterval(0));
        send_peer(
            &mut peer,
            MqttVersion::V5,
            Packet::ConnAck(ConnAckPacket {
                session_present: false,
                reason_code: ConnectReasonCode::SUCCESS,
                properties,
            }),
        );
        let Packet::ConnAck(ack) = read_framed(&mut codec) else {
            panic!("expected CONNACK")
        };
        codec.apply_connack(&mut owner, ack).unwrap();
        let admission = owner
            .publish(&lease, "out".into(), b"payload".to_vec())
            .unwrap();
        codec
            .write_action(
                &mut owner,
                admission.id,
                admission.ticket,
                WriteKind::Publish,
            )
            .unwrap();
        assert!(matches!(
            read_peer(&mut peer, MqttVersion::V5),
            Packet::Publish(_)
        ));
        begin_retirement(&mut owner, &lease);
        assert!(owner.try_finish_retirement(&lease).unwrap());
        let (socket, _peer) = pair_at(&listener);
        assert!(matches!(
            owner.attach(socket, false, Some(30)),
            Err(LeaseError::Session(SessionError::ResetRequired))
        ));
        let discarded = owner.discard_uncertain().unwrap();
        assert!(discarded[0].may_have_been_sent);
    }

    #[test]
    fn framed_connack_cannot_be_applied_before_connect_is_written() {
        let (socket, _peer) = pair();
        let mut owner = TcpSessionTransport::new(MqttVersion::V311, 4, 100).unwrap();
        let lease = owner.attach(socket, false, None).unwrap();
        let mut codec = TcpFrameCodec::new(lease.clone(), 128, 128).unwrap();
        let Packet::ConnAck(ack) = connack(false) else {
            unreachable!()
        };
        assert!(matches!(
            codec.apply_connack(&mut owner, ack),
            Err(FrameError::Lease(LeaseError::WrongLeaseOrState))
        ));
        assert!(matches!(
            codec.write_connect(&mut owner, "test", 30),
            Err(FrameError::Lease(LeaseError::WrongLeaseOrState))
        ));
        begin_retirement(&mut owner, &lease);
        assert!(owner.try_finish_retirement(&lease).unwrap());
    }

    #[test]
    fn framed_input_handles_fragmentation_pipelining_and_per_generation_fencing() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let (socket, mut peer) = pair_at(&listener);
        let mut owner = TcpSessionTransport::new(MqttVersion::V311, 4, 100).unwrap();
        let lease = owner.attach(socket, false, None).unwrap();
        owner.accept_connack(&lease, false, None).unwrap();
        let mut codec = TcpFrameCodec::new(lease.clone(), 32, 32).unwrap();
        peer.write_all(&[0xd0]).unwrap();
        assert!(codec.read_next().unwrap().is_none());
        peer.write_all(&[0x00, 0xd0, 0x00]).unwrap();
        assert!(matches!(read_framed(&mut codec), Packet::PingResp));
        assert!(matches!(read_framed(&mut codec), Packet::PingResp));
        begin_retirement(&mut owner, &lease);
        assert!(owner.try_finish_retirement(&lease).unwrap());
        let (socket, _new_peer) = pair_at(&listener);
        let new_lease = owner.attach(socket, false, None).unwrap();
        owner.accept_connack(&new_lease, true, None).unwrap();
        assert!(matches!(
            codec.read_next(),
            Err(FrameError::Lease(LeaseError::WrongLeaseOrState))
        ));
    }

    #[test]
    fn framed_limits_accept_exact_size_and_reject_invalid_configuration() {
        let (socket, mut peer) = pair();
        let mut owner = TcpSessionTransport::new(MqttVersion::V311, 4, 100).unwrap();
        let lease = owner.attach(socket, false, None).unwrap();
        owner.accept_connack(&lease, false, None).unwrap();
        assert!(matches!(
            TcpFrameCodec::new(lease.clone(), 1, 2),
            Err(FrameError::InvalidLimit)
        ));
        assert!(matches!(
            TcpFrameCodec::new(lease.clone(), 2, MAX_FRAME_LOGICAL + 1),
            Err(FrameError::InvalidLimit)
        ));
        let mut codec = TcpFrameCodec::new(lease, 2, 2).unwrap();
        peer.write_all(&[0xd0, 0x00]).unwrap();
        assert!(matches!(read_framed(&mut codec), Packet::PingResp));
    }

    #[test]
    fn framed_input_rejects_oversize_header_and_truncated_eof() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let (socket, mut peer) = pair_at(&listener);
        let mut owner = TcpSessionTransport::new(MqttVersion::V311, 4, 100).unwrap();
        let lease = owner.attach(socket, false, None).unwrap();
        owner.accept_connack(&lease, false, None).unwrap();
        let mut codec = TcpFrameCodec::new(lease.clone(), 16, 16).unwrap();
        peer.write_all(&[0x30, 0x7f]).unwrap();
        assert!(matches!(codec.read_next(), Err(FrameError::Protocol(_))));
        assert!(matches!(
            owner.next_inbound_ack(&lease),
            Err(LeaseError::WrongLeaseOrState)
        ));
        begin_retirement(&mut owner, &lease);
        assert!(owner.try_finish_retirement(&lease).unwrap());
        let (socket, mut peer) = pair_at(&listener);
        let lease = owner.attach(socket, false, None).unwrap();
        owner.accept_connack(&lease, true, None).unwrap();
        let mut codec = TcpFrameCodec::new(lease.clone(), 16, 16).unwrap();
        peer.write_all(&[0xd0]).unwrap();
        assert!(codec.read_next().unwrap().is_none());
        drop(peer);
        assert!(matches!(codec.read_next(), Err(FrameError::Truncated)));
        assert!(matches!(
            owner.next_inbound_ack(&lease),
            Err(LeaseError::WrongLeaseOrState)
        ));
    }

    #[test]
    fn framed_qos2_writes_and_acknowledgements_over_real_tcp_for_both_versions() {
        for version in [MqttVersion::V311, MqttVersion::V5] {
            let (socket, mut peer) = pair();
            let mut owner = TcpSessionTransport::new(version, 4, 100).unwrap();
            let lease = owner.attach(socket, false, expiry(version)).unwrap();
            let mut codec = TcpFrameCodec::new(lease.clone(), 128, 128).unwrap();
            codec.write_connect(&mut owner, "tcp-lease", 30).unwrap();
            assert!(matches!(read_peer(&mut peer, version), Packet::Connect(_)));
            send_peer(&mut peer, version, connack(false));
            let Packet::ConnAck(connack) = read_framed(&mut codec) else {
                panic!("expected CONNACK")
            };
            assert!(!connack.session_present);
            codec.apply_connack(&mut owner, connack).unwrap();
            let admission = owner
                .publish(&lease, "out".into(), b"payload".to_vec())
                .unwrap();
            codec
                .write_action(
                    &mut owner,
                    admission.id,
                    admission.ticket,
                    WriteKind::Publish,
                )
                .unwrap();
            assert!(
                matches!(read_peer(&mut peer, version), Packet::Publish(p) if p.packet_id == Some(admission.id) && !p.dup && p.qos == QoS::ExactlyOnce && p.payload.as_ref() == b"payload")
            );
            send_peer(
                &mut peer,
                version,
                Packet::PubRec(SimpleAck::success(admission.id)),
            );
            let Packet::PubRec(rec) = read_framed(&mut codec) else {
                panic!("expected PUBREC")
            };
            let PubRecOutcome::PubRelReady { id, ticket } = owner
                .pubrec(&lease, rec.packet_id, rec.reason_code)
                .unwrap()
            else {
                panic!("expected PUBREL ready")
            };
            codec
                .write_action(&mut owner, id, ticket, WriteKind::PubRel)
                .unwrap();
            assert!(
                matches!(read_peer(&mut peer, version), Packet::PubRel(rel) if rel.packet_id == id)
            );
            send_peer(&mut peer, version, Packet::PubComp(SimpleAck::success(id)));
            let Packet::PubComp(comp) = read_framed(&mut codec) else {
                panic!("expected PUBCOMP")
            };
            assert_eq!(
                owner
                    .pubcomp(&lease, comp.packet_id, comp.reason_code)
                    .unwrap(),
                PubCompOutcome::Completed { id }
            );
        }
    }

    #[test]
    fn framed_confirmation_race_reports_unknown_effect_and_fences() {
        let (socket, mut peer) = pair();
        let mut owner = TcpSessionTransport::new(MqttVersion::V311, 4, 100).unwrap();
        let lease = owner.attach(socket, false, None).unwrap();
        owner.accept_connack(&lease, false, None).unwrap();
        let mut codec = TcpFrameCodec::new(lease.clone(), 32, 32).unwrap();
        let admission = owner
            .publish(&lease, "out".into(), b"payload".to_vec())
            .unwrap();
        let gate = lease.tcp.gate.clone();
        let result = codec.write_action_with(
            &mut owner,
            admission.id,
            admission.ticket,
            WriteKind::Publish,
            move || {
                gate.lock().retiring = true;
            },
        );
        assert!(
            matches!(result, Err(FrameError::ConfirmationUncertain { accepted, source: LeaseError::WrongLeaseOrState }) if accepted > 0)
        );
        assert!(matches!(
            read_peer(&mut peer, MqttVersion::V311),
            Packet::Publish(_)
        ));
        assert!(matches!(
            owner.next_replay_action(&lease),
            Err(LeaseError::WrongLeaseOrState)
        ));
        begin_retirement(&mut owner, &lease);
        assert!(owner.try_finish_retirement(&lease).unwrap());
        assert!(owner.discard_uncertain().unwrap()[0].may_have_been_sent);
    }

    #[test]
    fn framed_outbound_rejects_invalid_topic_before_admission() {
        let (socket, _peer) = pair();
        let mut owner = TcpSessionTransport::new(MqttVersion::V5, 4, 100).unwrap();
        let lease = owner.attach(socket, false, Some(30)).unwrap();
        owner.accept_connack(&lease, false, None).unwrap();
        assert!(matches!(
            owner.publish(&lease, "bad/+".into(), vec![]),
            Err(LeaseError::Session(SessionError::InvalidTopic))
        ));
        assert!(owner.publish(&lease, "valid".into(), vec![]).is_ok());
    }

    #[test]
    fn framed_write_limit_and_busy_writer_fence_until_retirement() {
        for busy in [false, true] {
            let (socket, mut peer) = pair();
            let mut owner = TcpSessionTransport::new(MqttVersion::V311, 4, 100).unwrap();
            let lease = owner.attach(socket, false, None).unwrap();
            owner.accept_connack(&lease, false, None).unwrap();
            let mut codec =
                TcpFrameCodec::new(lease.clone(), 32, if busy { 32 } else { 2 }).unwrap();
            let admission = owner
                .publish(&lease, "out".into(), b"payload".to_vec())
                .unwrap();
            let held = busy.then(|| lease.tcp.permit_with_mode(IoKind::Write, true).unwrap());
            let result = codec.write_action(
                &mut owner,
                admission.id,
                admission.ticket,
                WriteKind::Publish,
            );
            if busy {
                assert!(matches!(result, Err(FrameError::Lease(LeaseError::Busy))));
            } else {
                assert!(matches!(result, Err(FrameError::OutputTooLarge)));
            }
            assert!(matches!(
                owner.next_replay_action(&lease),
                Err(LeaseError::WrongLeaseOrState)
            ));
            begin_retirement(&mut owner, &lease);
            if busy {
                assert!(!owner.try_finish_retirement(&lease).unwrap());
            }
            drop(held);
            assert!(owner.try_finish_retirement(&lease).unwrap());
            assert_eq!(peer.read(&mut [0]).unwrap(), 0);
            let discarded = owner.discard_uncertain().unwrap();
            assert!(discarded[0].may_have_been_sent); // conservative begin-write boundary
        }
    }

    #[test]
    fn framed_outbound_replays_with_dup_after_resumed_session() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        for version in [MqttVersion::V311, MqttVersion::V5] {
            let (socket, mut peer) = pair_at(&listener);
            let mut owner = TcpSessionTransport::new(version, 4, 1024).unwrap();
            let first = owner.attach(socket, false, expiry(version)).unwrap();
            owner.accept_connack(&first, false, None).unwrap();
            let mut codec = TcpFrameCodec::new(first.clone(), 128, 128).unwrap();
            let admission = owner
                .publish(&first, "out".into(), b"payload".to_vec())
                .unwrap();
            codec
                .write_action(
                    &mut owner,
                    admission.id,
                    admission.ticket,
                    WriteKind::Publish,
                )
                .unwrap();
            assert!(
                matches!(read_peer(&mut peer, version), Packet::Publish(p) if !p.dup && p.packet_id == Some(admission.id))
            );
            begin_retirement(&mut owner, &first);
            assert!(owner.try_finish_retirement(&first).unwrap());
            let (socket, mut peer) = pair_at(&listener);
            let second = owner.attach(socket, false, expiry(version)).unwrap();
            let plan = owner.accept_connack(&second, true, None).unwrap();
            assert!(
                matches!(&plan[..], [ReplayItem::Publish { id, ticket, dup: true }] if *id == admission.id && *ticket == admission.ticket)
            );
            let mut codec = TcpFrameCodec::new(second.clone(), 128, 128).unwrap();
            codec
                .write_action(
                    &mut owner,
                    admission.id,
                    admission.ticket,
                    WriteKind::Publish,
                )
                .unwrap();
            assert!(
                matches!(read_peer(&mut peer, version), Packet::Publish(p) if p.dup && p.packet_id == Some(admission.id) && p.payload.as_ref() == b"payload")
            );
            send_peer(
                &mut peer,
                version,
                Packet::PubRec(SimpleAck::success(admission.id)),
            );
            let Packet::PubRec(rec) = read_framed(&mut codec) else {
                panic!("expected PUBREC")
            };
            let PubRecOutcome::PubRelReady { id, ticket } = owner
                .pubrec(&second, rec.packet_id, rec.reason_code)
                .unwrap()
            else {
                panic!("expected PUBREL ready")
            };
            codec
                .write_action(&mut owner, id, ticket, WriteKind::PubRel)
                .unwrap();
            assert!(
                matches!(read_peer(&mut peer, version), Packet::PubRel(p) if p.packet_id == id)
            );
            send_peer(&mut peer, version, Packet::PubComp(SimpleAck::success(id)));
            let Packet::PubComp(comp) = read_framed(&mut codec) else {
                panic!("expected PUBCOMP")
            };
            assert_eq!(
                owner
                    .pubcomp(&second, comp.packet_id, comp.reason_code)
                    .unwrap(),
                PubCompOutcome::Completed { id }
            );
        }
    }

    #[test]
    fn framed_inbound_reconnects_after_unconfirmed_pubrec_over_real_tcp() {
        for version in [MqttVersion::V311, MqttVersion::V5] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let (received_tx, received_rx) = mpsc::channel();
            let broker = thread::spawn(move || {
                let (mut first, _) = listener.accept().unwrap();
                first
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                assert!(matches!(read_peer(&mut first, version), Packet::Connect(_)));
                send_peer(&mut first, version, connack(false));
                send_peer(
                    &mut first,
                    version,
                    Packet::Publish(PublishPacket {
                        dup: false,
                        qos: QoS::ExactlyOnce,
                        retain: false,
                        topic: "test/qos2".into(),
                        packet_id: Some(19),
                        payload: Bytes::from_static(b"once"),
                        properties: Properties::new(),
                    }),
                );
                assert!(
                    matches!(read_peer(&mut first, version), Packet::PubRec(a) if a.packet_id == 19)
                );
                received_tx.send(()).unwrap();
                drop(first);
                let (mut second, _) = listener.accept().unwrap();
                second
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                assert!(matches!(
                    read_peer(&mut second, version),
                    Packet::Connect(_)
                ));
                send_peer(&mut second, version, connack(true));
                send_peer(&mut second, version, Packet::PubRel(SimpleAck::success(19)));
                assert!(
                    matches!(read_peer(&mut second, version), Packet::PubComp(a) if a.packet_id == 19)
                );
            });
            let mut owner = TcpSessionTransport::new(version, 4, 1024).unwrap();
            let socket = TcpStream::connect(address).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let first = owner.attach(socket, false, expiry(version)).unwrap();
            let mut codec = TcpFrameCodec::new(first.clone(), 128, 128).unwrap();
            codec.write_connect(&mut owner, "tcp-lease", 30).unwrap();
            let Packet::ConnAck(connack) = read_framed(&mut codec) else {
                panic!("expected CONNACK")
            };
            assert!(!connack.session_present);
            codec.apply_connack(&mut owner, connack).unwrap();
            let Packet::Publish(publish) = read_framed(&mut codec) else {
                panic!("expected PUBLISH")
            };
            owner
                .receive_publish(
                    &first,
                    publish.packet_id.unwrap(),
                    publish.topic,
                    publish.payload.to_vec(),
                )
                .unwrap();
            let rec = owner.next_inbound_ack(&first).unwrap().unwrap();
            let gate = first.tcp.gate.clone();
            let result =
                codec.write_action_with(&mut owner, rec.id, rec.ticket, rec.kind, move || {
                    received_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                    gate.lock().retiring = true;
                });
            assert!(matches!(
                result,
                Err(FrameError::ConfirmationUncertain { .. })
            ));
            begin_retirement(&mut owner, &first);
            assert!(owner.try_finish_retirement(&first).unwrap());
            let socket = TcpStream::connect(address).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let second = owner.attach(socket, false, expiry(version)).unwrap();
            let mut codec = TcpFrameCodec::new(second.clone(), 128, 128).unwrap();
            codec.write_connect(&mut owner, "tcp-lease", 30).unwrap();
            let Packet::ConnAck(connack) = read_framed(&mut codec) else {
                panic!("expected CONNACK")
            };
            assert!(connack.session_present);
            codec.apply_connack(&mut owner, connack).unwrap();
            let Packet::PubRel(rel) = read_framed(&mut codec) else {
                panic!("expected PUBREL")
            };
            assert_eq!(
                owner
                    .receive_pubrel(&second, rel.packet_id, rel.reason_code)
                    .unwrap(),
                ReleaseOutcome::Delivered
            );
            let comp = owner.next_inbound_ack(&second).unwrap().unwrap();
            codec
                .write_action(&mut owner, comp.id, comp.ticket, comp.kind)
                .unwrap();
            assert_eq!(owner.pop_delivery().unwrap().payload, b"once");
            assert!(owner.pop_delivery().is_none());
            broker.join().unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn framed_qos2_both_directions_against_real_broker_with_test_only_subscribe() {
        let broker =
            mqtt_broker::MqttBroker::new(mqtt_broker::MqttBrokerConfig::new("127.0.0.1", 0));
        broker.start().await.unwrap();
        let port = broker.bound_port().unwrap();
        tokio::task::spawn_blocking(move || {
            use mqtt_proto::subscribe::{SubscribeFilter, SubscribePacket};
            for version in [MqttVersion::V311, MqttVersion::V5] {
                let mut subscriber = TcpSessionTransport::new(version, 4, 1024).unwrap();
                let socket = TcpStream::connect(("127.0.0.1", port)).unwrap();
                // Bounded reads without SO_SNDTIMEO, which Darling rejects.
                socket.set_nonblocking(true).unwrap();
                let sub_lease = subscriber.attach(socket, false, expiry(version)).unwrap();
                let mut sub_codec = TcpFrameCodec::new(sub_lease.clone(), 1024, 1024).unwrap();
                let id = if version.is_v5() {
                    "framed-sub-v5"
                } else {
                    "framed-sub-v311"
                };
                sub_codec.write_connect(&mut subscriber, id, 30).unwrap();
                let Packet::ConnAck(ack) = read_framed(&mut sub_codec) else {
                    panic!("expected CONNACK")
                };
                sub_codec.apply_connack(&mut subscriber, ack).unwrap();
                // Test-only SUBSCRIBE with a reserved ID; this is not a public
                // subscription API or shared packet-ID allocator.
                let subscribe = Packet::Subscribe(SubscribePacket {
                    packet_id: u16::MAX,
                    filters: vec![SubscribeFilter::new("framed/inbound", QoS::ExactlyOnce)],
                    properties: Properties::new(),
                });
                let bytes = subscribe.encode(version).unwrap();
                sub_codec.write_frame(&bytes).unwrap();
                let Packet::SubAck(ack) = read_framed(&mut sub_codec) else {
                    panic!("expected SUBACK")
                };
                assert_eq!(ack.packet_id, u16::MAX);
                assert_eq!(ack.reason_codes.len(), 1);
                assert_eq!(ack.reason_codes[0].0, 2);

                let mut publisher = TcpSessionTransport::new(version, 4, 1024).unwrap();
                let socket = TcpStream::connect(("127.0.0.1", port)).unwrap();
                socket.set_nonblocking(true).unwrap();
                let pub_lease = publisher.attach(socket, false, expiry(version)).unwrap();
                let mut pub_codec = TcpFrameCodec::new(pub_lease.clone(), 1024, 1024).unwrap();
                let id = if version.is_v5() {
                    "framed-pub-v5"
                } else {
                    "framed-pub-v311"
                };
                pub_codec.write_connect(&mut publisher, id, 30).unwrap();
                let Packet::ConnAck(ack) = read_framed(&mut pub_codec) else {
                    panic!("expected CONNACK")
                };
                pub_codec.apply_connack(&mut publisher, ack).unwrap();
                let admission = publisher
                    .publish(
                        &pub_lease,
                        "framed/inbound".into(),
                        b"broker-message".to_vec(),
                    )
                    .unwrap();
                pub_codec
                    .write_action(
                        &mut publisher,
                        admission.id,
                        admission.ticket,
                        WriteKind::Publish,
                    )
                    .unwrap();
                let Packet::PubRec(rec) = read_framed(&mut pub_codec) else {
                    panic!("expected PUBREC")
                };
                let PubRecOutcome::PubRelReady { id, ticket } = publisher
                    .pubrec(&pub_lease, rec.packet_id, rec.reason_code)
                    .unwrap()
                else {
                    panic!("expected PUBREL ready")
                };
                pub_codec
                    .write_action(&mut publisher, id, ticket, WriteKind::PubRel)
                    .unwrap();
                let Packet::PubComp(comp) = read_framed(&mut pub_codec) else {
                    panic!("expected PUBCOMP")
                };
                assert_eq!(
                    publisher
                        .pubcomp(&pub_lease, comp.packet_id, comp.reason_code)
                        .unwrap(),
                    PubCompOutcome::Completed { id }
                );

                let Packet::Publish(message) = read_framed(&mut sub_codec) else {
                    panic!("expected PUBLISH")
                };
                assert_eq!(message.qos, QoS::ExactlyOnce);
                subscriber
                    .receive_publish(
                        &sub_lease,
                        message.packet_id.unwrap(),
                        message.topic,
                        message.payload.to_vec(),
                    )
                    .unwrap();
                let rec = subscriber.next_inbound_ack(&sub_lease).unwrap().unwrap();
                sub_codec
                    .write_action(&mut subscriber, rec.id, rec.ticket, rec.kind)
                    .unwrap();
                let Packet::PubRel(rel) = read_framed(&mut sub_codec) else {
                    panic!("expected PUBREL")
                };
                assert_eq!(
                    subscriber
                        .receive_pubrel(&sub_lease, rel.packet_id, rel.reason_code)
                        .unwrap(),
                    ReleaseOutcome::Delivered
                );
                let comp = subscriber.next_inbound_ack(&sub_lease).unwrap().unwrap();
                sub_codec
                    .write_action(&mut subscriber, comp.id, comp.ticket, comp.kind)
                    .unwrap();
                assert_eq!(
                    subscriber.pop_delivery().unwrap().payload,
                    b"broker-message"
                );
                assert!(subscriber.pop_delivery().is_none());
                begin_retirement(&mut subscriber, &sub_lease);
                assert!(subscriber.try_finish_retirement(&sub_lease).unwrap());
                begin_retirement(&mut publisher, &pub_lease);
                assert!(publisher.try_finish_retirement(&pub_lease).unwrap());
            }
        })
        .await
        .unwrap();
        broker.stop().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn framed_qos2_outbound_resume_against_real_broker_both_versions() {
        let broker =
            mqtt_broker::MqttBroker::new(mqtt_broker::MqttBrokerConfig::new("127.0.0.1", 0));
        broker.start().await.unwrap();
        let port = broker.bound_port().unwrap();
        tokio::task::spawn_blocking(move || {
            for version in [MqttVersion::V311, MqttVersion::V5] {
                let mut owner = TcpSessionTransport::new(version, 4, 1024).unwrap();
                let id = if version.is_v5() { "framed-real-v5" } else { "framed-real-v311" };
                let socket = TcpStream::connect(("127.0.0.1", port)).unwrap();
                socket.set_nonblocking(true).unwrap();
                let first = owner.attach(socket, false, expiry(version)).unwrap();
                let mut codec = TcpFrameCodec::new(first.clone(), 1024, 1024).unwrap();
                codec.write_connect(&mut owner, id, 30).unwrap();
                let Packet::ConnAck(ack) = read_framed(&mut codec) else { panic!("expected CONNACK") };
                assert!(!ack.session_present);
                codec.apply_connack(&mut owner, ack).unwrap();
                let admission = owner.publish(&first, "framed/real".into(), b"payload".to_vec()).unwrap();
                codec.write_action(&mut owner, admission.id, admission.ticket, WriteKind::Publish).unwrap();
                let Packet::PubRec(rec) = read_framed(&mut codec) else { panic!("expected PUBREC") };
                assert_eq!(rec.packet_id, admission.id);
                // The peer sent PUBREC, but this controller did not apply it.
                begin_retirement(&mut owner, &first);
                assert!(owner.try_finish_retirement(&first).unwrap());
                let socket = TcpStream::connect(("127.0.0.1", port)).unwrap();
                socket.set_nonblocking(true).unwrap();
                let second = owner.attach(socket, false, expiry(version)).unwrap();
                let mut codec = TcpFrameCodec::new(second.clone(), 1024, 1024).unwrap();
                codec.write_connect(&mut owner, id, 30).unwrap();
                let Packet::ConnAck(ack) = read_framed(&mut codec) else { panic!("expected CONNACK") };
                assert!(ack.session_present);
                let replay = codec.apply_connack(&mut owner, ack).unwrap();
                assert!(matches!(&replay[..], [ReplayItem::Publish { id, ticket, dup: true }] if *id == admission.id && *ticket == admission.ticket));
                codec.write_action(&mut owner, admission.id, admission.ticket, WriteKind::Publish).unwrap();
                let Packet::PubRec(rec) = read_framed(&mut codec) else { panic!("expected retransmitted PUBREC") };
                let PubRecOutcome::PubRelReady { id, ticket } = owner.pubrec(&second, rec.packet_id, rec.reason_code).unwrap() else { panic!("expected PUBREL ready") };
                codec.write_action(&mut owner, id, ticket, WriteKind::PubRel).unwrap();
                let Packet::PubComp(comp) = read_framed(&mut codec) else { panic!("expected PUBCOMP") };
                assert_eq!(owner.pubcomp(&second, comp.packet_id, comp.reason_code).unwrap(), PubCompOutcome::Completed { id });
                begin_retirement(&mut owner, &second);
                assert!(owner.try_finish_retirement(&second).unwrap());
            }
        }).await.unwrap();
        broker.stop().await.unwrap();
    }

    #[test]
    fn real_tcp_lease_and_session_rebind_after_ambiguous_pubrec_for_both_versions() {
        for version in [MqttVersion::V311, MqttVersion::V5] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let broker = thread::spawn(move || {
                let (mut first, _) = listener.accept().unwrap();
                first
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                assert!(matches!(read_peer(&mut first, version), Packet::Connect(_)));
                send_peer(&mut first, version, connack(false));
                send_peer(
                    &mut first,
                    version,
                    Packet::Publish(PublishPacket {
                        dup: false,
                        qos: QoS::ExactlyOnce,
                        retain: false,
                        topic: "test/qos2".into(),
                        packet_id: Some(19),
                        payload: Bytes::from_static(b"once"),
                        properties: Properties::new(),
                    }),
                );
                assert!(
                    matches!(read_peer(&mut first, version), Packet::PubRec(a) if a.packet_id == 19)
                );
                drop(first);
                let (mut second, _) = listener.accept().unwrap();
                second
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                assert!(matches!(
                    read_peer(&mut second, version),
                    Packet::Connect(_)
                ));
                send_peer(&mut second, version, connack(true));
                send_peer(&mut second, version, Packet::PubRel(SimpleAck::success(19)));
                assert!(
                    matches!(read_peer(&mut second, version), Packet::PubComp(a) if a.packet_id == 19)
                );
            });
            let mut owner = TcpSessionTransport::new(version, 4, 1024).unwrap();
            let socket = TcpStream::connect(address).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let first = owner.attach(socket, false, expiry(version)).unwrap();
            send_lease(&first, version, connect_packet(version));
            assert!(
                matches!(read_lease(&first, version), Packet::ConnAck(c) if !c.session_present)
            );
            owner.accept_connack(&first, false, None).unwrap();
            let Packet::Publish(publish) = read_lease(&first, version) else {
                panic!("expected PUBLISH")
            };
            owner
                .receive_publish(
                    &first,
                    publish.packet_id.unwrap(),
                    publish.topic,
                    publish.payload.to_vec(),
                )
                .unwrap();
            let ack = owner.next_inbound_ack(&first).unwrap().unwrap();
            assert!(matches!(
                owner
                    .begin_write(&first, ack.id, ack.ticket, ack.kind)
                    .unwrap(),
                SendAction::PubRec { .. }
            ));
            send_lease(&first, version, Packet::PubRec(SimpleAck::success(ack.id)));
            assert_eq!(first.tcp().read(&mut [0]).unwrap(), 0); // Server has received it.
            // Deliberately omit the session write confirmation.
            assert!(matches!(
                owner.next_inbound_ack(&first),
                Err(LeaseError::WrongLeaseOrState)
            ));
            begin_retirement(&mut owner, &first);
            assert!(owner.try_finish_retirement(&first).unwrap());
            assert!(matches!(
                owner.write_complete(&first, ack.id, ack.ticket, ack.kind),
                Err(LeaseError::WrongLeaseOrState)
            ));
            let socket = TcpStream::connect(address).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let second = owner.attach(socket, false, expiry(version)).unwrap();
            send_lease(&second, version, connect_packet(version));
            assert!(
                matches!(read_lease(&second, version), Packet::ConnAck(c) if c.session_present)
            );
            owner.accept_connack(&second, true, None).unwrap();
            let Packet::PubRel(rel) = read_lease(&second, version) else {
                panic!("expected PUBREL")
            };
            assert_eq!(
                owner
                    .receive_pubrel(&second, rel.packet_id, rel.reason_code)
                    .unwrap(),
                ReleaseOutcome::Delivered
            );
            assert_eq!(owner.pop_delivery().unwrap().payload, b"once");
            assert!(owner.pop_delivery().is_none());
            let comp = owner.next_inbound_ack(&second).unwrap().unwrap();
            assert!(matches!(
                owner
                    .begin_write(&second, comp.id, comp.ticket, comp.kind)
                    .unwrap(),
                SendAction::PubComp { .. }
            ));
            send_lease(
                &second,
                version,
                Packet::PubComp(SimpleAck::success(comp.id)),
            );
            owner
                .write_complete(&second, comp.id, comp.ticket, comp.kind)
                .unwrap();
            broker.join().unwrap();
        }
    }
}
