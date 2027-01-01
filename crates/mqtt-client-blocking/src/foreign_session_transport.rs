//! Private staging for a foreign-owned transport retirement barrier.
//!
//! This has a narrow QoS 2 input framing stage but no complete MQTT driver or
//! FFI. The caller must serialize access, close the old transport, and
//! truthfully acknowledge that no external I/O can continue. Tickets fence
//! stale completions but cannot prevent a foreign caller from writing bytes it
//! already pulled to an old socket.

use crate::{
    MqttVersion,
    qos2_session::{
        AckReady, Admission, Discarded, InboundMessage, Lease, PubCompOutcome, PubRecOutcome,
        ReceiveOutcome, ReleaseOutcome, ReplayItem, SendAction, SessionClient, SessionError,
        Ticket, WriteKind,
    },
};
use bytes::BytesMut;
use std::collections::VecDeque;

const MAX_WIRE_INPUT: usize = 262_144;
const MAX_WIRE_OUTPUT: usize = 262_144;

/// Validated framing and MQTT property checks remain the driver's responsibility.
/// Events are queued in wire order and must not contain topic-alias references.
#[derive(Clone)]
pub(crate) enum PeerEvent {
    Publish {
        id: u16,
        topic: String,
        payload: Vec<u8>,
    },
    PubRel {
        id: u16,
        reason: u8,
    },
    PubRec {
        id: u16,
        reason: u8,
    },
    PubComp {
        id: u16,
        reason: u8,
    },
}

impl PeerEvent {
    fn logical_bytes(&self) -> Option<usize> {
        match self {
            Self::Publish { topic, payload, .. } => topic.len().checked_add(payload.len()),
            _ => Some(0),
        }
    }

    fn compact(self) -> Self {
        match self {
            Self::Publish { id, topic, payload } => Self::Publish {
                id,
                topic: topic.into_boxed_str().into_string(),
                payload: payload.into_boxed_slice().into_vec(),
            },
            other => other,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum PeerOutcome {
    Publish(ReceiveOutcome),
    PubRel(ReleaseOutcome),
    PubRec(PubRecOutcome),
    PubComp(PubCompOutcome),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ForeignLease {
    generation: u64,
    session: Lease,
    clean_start: bool,
    expiry: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Direction {
    Read,
    Write,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IoTicket {
    lease: ForeignLease,
    id: u64,
    direction: Direction,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Completion {
    /// A current-generation completion may be considered by the driver.
    Active,
    /// The generation was fenced. The completion must not enter the model.
    Retired,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ForeignError {
    Session(SessionError),
    State,
    Busy,
    Outstanding,
    Exhausted,
    Wire,
}

impl From<SessionError> for ForeignError {
    fn from(value: SessionError) -> Self {
        Self::Session(value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Detached,
    Active(ForeignLease),
    Retiring(ForeignLease),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Handshake {
    NotStarted,
    Writing(IoTicket),
    AwaitConnack,
    Ready,
}

/// One control-thread owner. The external transport is *not* owned here.
///
/// At most one read and one write may be registered. A registered operation
/// remains outstanding until its exact ticket completes, even after fencing.
/// A dropped caller or timed-out operation is not evidence that foreign I/O
/// has stopped; the application must close and join it before acknowledgement.
pub(crate) struct ForeignSessionTransport {
    session: SessionClient,
    version: MqttVersion,
    wire_input: BytesMut,
    state: State,
    handshake: Handshake,
    identity: Option<(String, String)>,
    generation: u64,
    next_id: u64,
    read: Option<IoTicket>,
    write: Option<IoTicket>,
    session_write: Option<(IoTicket, u16, Ticket, WriteKind)>,
    peer_events: VecDeque<PeerEvent>,
    peer_bytes: usize,
    max_peer_events: usize,
    max_peer_bytes: usize,
    retired_lease: Option<ForeignLease>,
    peer_uncertain: bool,
}

impl ForeignSessionTransport {
    pub(crate) fn new(
        version: MqttVersion,
        max_in_flight: usize,
        max_bytes: usize,
    ) -> Result<Self, SessionError> {
        Ok(Self {
            session: SessionClient::new(version, max_in_flight, max_bytes)?,
            version,
            wire_input: BytesMut::new(),
            state: State::Detached,
            handshake: Handshake::NotStarted,
            identity: None,
            generation: 0,
            next_id: 0,
            read: None,
            write: None,
            session_write: None,
            peer_events: VecDeque::new(),
            peer_bytes: 0,
            max_peer_events: max_in_flight,
            max_peer_bytes: max_bytes,
            retired_lease: None,
            peer_uncertain: false,
        })
    }

    pub(crate) fn attach(
        &mut self,
        clean_start: bool,
        expiry: Option<u32>,
    ) -> Result<ForeignLease, ForeignError> {
        if self.state != State::Detached {
            return Err(ForeignError::State);
        }
        if !self.peer_events.is_empty() || self.peer_uncertain {
            return Err(ForeignError::Outstanding);
        }
        let generation = self
            .generation
            .checked_add(1)
            .ok_or(ForeignError::Exhausted)?;
        let session = self
            .session
            .begin_transport_with_expiry(clean_start, expiry)?;
        let lease = ForeignLease {
            generation,
            session,
            clean_start,
            expiry,
        };
        self.handshake = Handshake::NotStarted;
        self.generation = generation;
        self.state = State::Active(lease);
        Ok(lease)
    }

    fn accept_connack(
        &mut self,
        lease: ForeignLease,
        present: bool,
        expiry: Option<u32>,
    ) -> Result<Vec<ReplayItem>, ForeignError> {
        self.require_active(lease)?;
        let replay = self
            .session
            .accept_connack_with_expiry(lease.session, present, expiry)?;
        self.handshake = Handshake::Ready;
        Ok(replay)
    }

    /// Begin the single CONNECT for this generation. The foreign peer label
    /// is a caller assertion, not endpoint authentication. It and the client
    /// ID are pinned until an explicit uncertain reset.
    pub(crate) fn begin_connect(
        &mut self,
        lease: ForeignLease,
        client_id: &str,
        peer_label: &str,
    ) -> Result<(IoTicket, Vec<u8>), ForeignError> {
        use mqtt_proto::{
            connect::ConnectPacket,
            packet::Packet,
            properties::{Properties, Property},
        };
        self.require_active(lease)?;
        if self.handshake != Handshake::NotStarted {
            return Err(ForeignError::State);
        }
        if client_id.is_empty()
            || client_id.len() > 4096
            || client_id.contains('\0')
            || peer_label.is_empty()
            || peer_label.len() > 4096
            || peer_label.contains('\0')
        {
            return Err(ForeignError::Wire);
        }
        if self
            .identity
            .as_ref()
            .is_some_and(|(client, peer)| client != client_id || peer != peer_label)
        {
            return Err(ForeignError::State);
        }
        let mut properties = Properties::new();
        if let Some(expiry) = lease.expiry {
            properties.push(Property::SessionExpiryInterval(expiry));
        }
        let packet = Packet::Connect(ConnectPacket {
            version: self.version,
            client_id: client_id.to_owned(),
            clean_start: lease.clean_start,
            keep_alive: 0,
            username: None,
            password: None,
            will: None,
            properties,
        });
        let bytes = packet
            .encode(self.version)
            .map_err(|_| ForeignError::Wire)?;
        if bytes.len() > MAX_WIRE_OUTPUT {
            return Err(ForeignError::Wire);
        }
        let io = self.begin_io(lease, Direction::Write)?;
        self.identity
            .get_or_insert_with(|| (client_id.to_owned(), peer_label.to_owned()));
        self.handshake = Handshake::Writing(io);
        Ok((io, bytes.to_vec()))
    }

    /// Confirm only a complete CONNECT write; an ambiguous result fences the
    /// transport and requires the same external close-and-join barrier.
    pub(crate) fn complete_connect(
        &mut self,
        io: IoTicket,
        accepted: bool,
    ) -> Result<Completion, ForeignError> {
        if self.handshake != Handshake::Writing(io) {
            return Err(ForeignError::State);
        }
        if !accepted && self.state == State::Active(io.lease) {
            self.begin_retirement(io.lease)?;
        }
        let completion = self.complete_io(io)?;
        self.handshake = if completion == Completion::Active {
            Handshake::AwaitConnack
        } else {
            Handshake::NotStarted
        };
        Ok(completion)
    }

    /// Accept exactly one successful CONNACK after the CONNECT completion.
    /// A response arriving first stays in the bounded byte buffer.
    pub(crate) fn process_connack(
        &mut self,
        lease: ForeignLease,
    ) -> Result<Option<(bool, Vec<ReplayItem>)>, ForeignError> {
        use mqtt_proto::{packet::Packet, properties::Property, varint::peek_varint};
        self.require_active(lease)?;
        if matches!(self.handshake, Handshake::Writing(_)) {
            return Ok(None);
        }
        if self.handshake != Handshake::AwaitConnack {
            return Err(ForeignError::State);
        }
        if self.wire_input.is_empty() {
            return Ok(None);
        }
        if self.wire_input[0] != 0x20 {
            return self.wire_failure(lease);
        }
        let Some((remaining, length_bytes)) = (match peek_varint(&self.wire_input[1..]) {
            Ok(value) => value,
            Err(_) => return self.wire_failure(lease),
        }) else {
            return Ok(None);
        };
        if length_bytes > 1 && remaining < (1 << (7 * (length_bytes - 1))) {
            return self.wire_failure(lease);
        }
        let header = 1 + length_bytes;
        let total = header + remaining as usize;
        if total > MAX_WIRE_INPUT {
            return self.wire_failure(lease);
        }
        if self.wire_input.len() < total {
            return Ok(None);
        }
        let body = &self.wire_input[header..total];
        if body.first().is_none_or(|flags| flags & 0xfe != 0) {
            return self.wire_failure(lease);
        }
        let exact = if self.version.is_v5() && body.len() >= 3 {
            match peek_varint(&body[2..]) {
                Ok(Some((length, size))) => {
                    size == 1
                        && (length == 0 || (length == 5 && body.get(3) == Some(&0x11)))
                        && 2 + size + length as usize == body.len()
                }
                _ => false,
            }
        } else {
            !self.version.is_v5() && body.len() == 2
        };
        if !exact {
            return self.wire_failure(lease);
        }
        let packet =
            match Packet::decode_with_limit(&mut self.wire_input, self.version, MAX_WIRE_INPUT) {
                Ok(Some(Packet::ConnAck(packet))) => packet,
                _ => return self.wire_failure(lease),
            };
        if packet.reason_code.0 != 0 {
            return self.wire_failure(lease);
        }
        let mut expiry = None;
        for property in &packet.properties.0 {
            match property {
                Property::SessionExpiryInterval(value)
                    if self.version.is_v5() && expiry.is_none() =>
                {
                    expiry = Some(*value)
                }
                _ => return self.wire_failure(lease),
            }
        }
        match self.accept_connack(lease, packet.session_present, expiry) {
            Ok(replay) => Ok(Some((packet.session_present, replay))),
            Err(error) => {
                self.begin_retirement(lease)?;
                Err(error)
            }
        }
    }

    fn require_active(&self, lease: ForeignLease) -> Result<(), ForeignError> {
        if self.state == State::Active(lease) {
            Ok(())
        } else {
            Err(ForeignError::State)
        }
    }

    /// Register before transferring any operation or bytes to foreign code.
    fn begin_io(
        &mut self,
        lease: ForeignLease,
        direction: Direction,
    ) -> Result<IoTicket, ForeignError> {
        self.require_active(lease)?;
        let slot = match direction {
            Direction::Read => &mut self.read,
            Direction::Write => &mut self.write,
        };
        if slot.is_some() {
            return Err(ForeignError::Busy);
        }
        let id = self.next_id.checked_add(1).ok_or(ForeignError::Exhausted)?;
        let ticket = IoTicket {
            lease,
            id,
            direction,
        };
        self.next_id = id;
        *slot = Some(ticket);
        Ok(ticket)
    }

    pub(crate) fn begin_read(&mut self, lease: ForeignLease) -> Result<IoTicket, ForeignError> {
        self.begin_io(lease, Direction::Read)
    }

    pub(crate) fn input_remaining(&self, lease: ForeignLease) -> Result<usize, ForeignError> {
        self.require_active(lease)?;
        Ok(MAX_WIRE_INPUT - self.wire_input.len())
    }

    pub(crate) fn publish(
        &mut self,
        lease: ForeignLease,
        topic: String,
        payload: Vec<u8>,
    ) -> Result<Admission, ForeignError> {
        self.require_active(lease)?;
        if self.handshake != Handshake::Ready {
            return Err(ForeignError::State);
        }
        if !mqtt_proto::topic::is_valid_topic_name(&topic) {
            return Err(SessionError::InvalidTopic.into());
        }
        let remaining = 4usize
            .checked_add(topic.len())
            .and_then(|n| n.checked_add(usize::from(self.version.is_v5())))
            .and_then(|n| n.checked_add(payload.len()))
            .ok_or(SessionError::Capacity)?;
        if remaining > MAX_WIRE_OUTPUT
            || 1 + mqtt_proto::varint::varint_len(remaining as u32) + remaining > MAX_WIRE_OUTPUT
        {
            return Err(SessionError::Capacity.into());
        }
        Ok(self.session.publish(lease.session, topic, payload)?)
    }

    pub(crate) fn next_outbound(
        &self,
        lease: ForeignLease,
    ) -> Result<Option<ReplayItem>, ForeignError> {
        self.require_active(lease)?;
        if self.handshake != Handshake::Ready {
            return Err(ForeignError::State);
        }
        if self.session_write.is_some() {
            return Ok(None);
        }
        Ok(self.session.next_outbound(lease.session)?)
    }

    /// Atomically register one foreign write and authorize its QoS 2 frame.
    /// From this point the remote effect is uncertain until confirmed.
    fn begin_session_write(
        &mut self,
        lease: ForeignLease,
        id: u16,
        exchange: Ticket,
        kind: WriteKind,
    ) -> Result<(IoTicket, SendAction), ForeignError> {
        self.require_active(lease)?;
        if self.handshake != Handshake::Ready {
            return Err(ForeignError::State);
        }
        if !lease.session.owns(exchange) {
            return Err(ForeignError::State);
        }
        let io = self.begin_io(lease, Direction::Write)?;
        match self.session.begin_write(lease.session, id, exchange, kind) {
            Ok(action) => {
                self.session_write = Some((io, id, exchange, kind));
                Ok((io, action))
            }
            Err(error) => {
                self.write = None;
                Err(error.into())
            }
        }
    }

    /// Authorize and encode one whole QoS 2 frame. The returned bytes and
    /// exact ticket must remain paired until a full or failed completion.
    /// A size or encoding error fences the generation; no bytes are returned.
    pub(crate) fn begin_encoded_write(
        &mut self,
        lease: ForeignLease,
        id: u16,
        exchange: Ticket,
        kind: WriteKind,
    ) -> Result<(IoTicket, Vec<u8>), ForeignError> {
        use mqtt_proto::{
            QoS, ack::SimpleAck, packet::Packet, properties::Properties, publish::PublishPacket,
        };
        let (io, action) = self.begin_session_write(lease, id, exchange, kind)?;
        let packet = match action {
            SendAction::Publish {
                id,
                dup,
                topic,
                payload,
                ..
            } => {
                if topic
                    .len()
                    .checked_add(payload.len())
                    .is_none_or(|n| n > MAX_WIRE_OUTPUT)
                {
                    self.complete_session_write(io, false)?;
                    return Err(ForeignError::Wire);
                }
                Packet::Publish(PublishPacket {
                    dup,
                    qos: QoS::ExactlyOnce,
                    retain: false,
                    topic,
                    packet_id: Some(id),
                    payload: payload.into(),
                    properties: Properties::new(),
                })
            }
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
        match packet.encode(self.version) {
            Ok(bytes) if bytes.len() <= MAX_WIRE_OUTPUT => Ok((io, bytes.to_vec())),
            _ => {
                self.complete_session_write(io, false)?;
                Err(ForeignError::Wire)
            }
        }
    }

    /// Confirm only a fully accepted frame. A failed or partial write fences
    /// the generation, because its external effect cannot be rolled back.
    /// The caller still has to close and join the foreign transport.
    pub(crate) fn complete_session_write(
        &mut self,
        io: IoTicket,
        full_frame_accepted: bool,
    ) -> Result<Completion, ForeignError> {
        let Some((expected, id, exchange, kind)) = self.session_write else {
            return Err(ForeignError::State);
        };
        if io != expected {
            return Err(ForeignError::State);
        }
        if !full_frame_accepted && self.state == State::Active(io.lease) {
            self.begin_retirement(io.lease)?;
        }
        let completion = self.complete_io(io)?;
        if completion == Completion::Active
            && let Err(error) = self
                .session
                .write_complete(io.lease.session, id, exchange, kind)
        {
            self.begin_retirement(io.lease)?;
            self.session_write = None;
            return Err(error.into());
        }
        self.session_write = None;
        Ok(completion)
    }

    /// A received frame that cannot be accepted must not be silently skipped.
    fn received<T>(
        &mut self,
        lease: ForeignLease,
        result: Result<T, SessionError>,
    ) -> Result<T, ForeignError> {
        match result {
            Ok(value) => Ok(value),
            Err(error) => {
                self.begin_retirement(lease)?;
                Err(error.into())
            }
        }
    }

    /// Complete a registered read and retain the returned bytes. The entire
    /// chunk is accepted or the generation is fenced with unknown effect.
    /// A zero-length chunk does not itself signal EOF.
    pub(crate) fn finish_read_bytes(
        &mut self,
        io: IoTicket,
        bytes: &[u8],
    ) -> Result<Completion, ForeignError> {
        let completion = self.complete_read(io)?;
        if completion == Completion::Retired {
            return Ok(completion);
        }
        if self
            .wire_input
            .len()
            .checked_add(bytes.len())
            .is_none_or(|n| n > MAX_WIRE_INPUT)
        {
            self.peer_uncertain = true;
            self.begin_retirement(io.lease)?;
            return Err(SessionError::Capacity.into());
        }
        self.wire_input.extend_from_slice(bytes);
        Ok(completion)
    }

    fn wire_failure<T>(&mut self, lease: ForeignLease) -> Result<T, ForeignError> {
        self.peer_uncertain = true;
        self.begin_retirement(lease)?;
        Err(ForeignError::Wire)
    }

    /// Decode one supported QoS 2 frame and enqueue it in receive order.
    /// A complete CONNECT/CONNACK, other packet kinds, MQTT 5 properties,
    /// topic aliases, and retained messages are deliberately unsupported.
    /// Such packets fence this private stage rather than being ignored.
    pub(crate) fn queue_one_wire_frame(
        &mut self,
        lease: ForeignLease,
    ) -> Result<bool, ForeignError> {
        use mqtt_proto::{QoS, packet::Packet, varint::peek_varint};
        self.require_active(lease)?;
        if self.handshake != Handshake::Ready {
            return Err(ForeignError::State);
        }
        if self.wire_input.is_empty() {
            return Ok(false);
        }
        let Some((remaining, length_bytes)) = (match peek_varint(&self.wire_input[1..]) {
            Ok(value) => value,
            Err(_) => return self.wire_failure(lease),
        }) else {
            return Ok(false);
        };
        if length_bytes > 1 && remaining < (1 << (7 * (length_bytes - 1))) {
            return self.wire_failure(lease);
        }
        let header = 1 + length_bytes;
        let total = header + remaining as usize;
        if total > MAX_WIRE_INPUT {
            return self.wire_failure(lease);
        }
        if self.wire_input.len() < total {
            return Ok(false);
        }
        let packet_type = self.wire_input[0] >> 4;
        if packet_type == 3 && self.version.is_v5() {
            let body = &self.wire_input[header..total];
            // This subset permits only QoS 2 PUBLISH with an empty property
            // block. Check its canonical single-byte encoding because the
            // shared property decoder accepts overlong variable integers.
            if body.len() < 2 {
                return self.wire_failure(lease);
            }
            let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
            let property_offset = 2 + topic_len + 2;
            if body.get(property_offset) != Some(&0) {
                return self.wire_failure(lease);
            }
        }
        if matches!(packet_type, 5..=7) {
            let body = &self.wire_input[header..total];
            // SimpleAck's general parser permits trailing bytes, so enforce
            // the supported exact body shape before parsing.
            let exact = if self.version.is_v5() {
                body.len() == 2 || body.len() == 3 || (body.len() == 4 && body[3] == 0)
            } else {
                body.len() == 2
            };
            if !exact {
                return self.wire_failure(lease);
            }
        }
        let packet =
            match Packet::decode_with_limit(&mut self.wire_input, self.version, MAX_WIRE_INPUT) {
                Ok(Some(packet)) => packet,
                _ => return self.wire_failure(lease),
            };
        let event = match packet {
            Packet::Publish(p)
                if p.qos == QoS::ExactlyOnce && !p.retain && p.properties.0.is_empty() =>
            {
                let Some(id) = p.packet_id else {
                    return self.wire_failure(lease);
                };
                PeerEvent::Publish {
                    id,
                    topic: p.topic,
                    payload: p.payload.to_vec(),
                }
            }
            Packet::PubRec(a) if a.properties.0.is_empty() => PeerEvent::PubRec {
                id: a.packet_id,
                reason: a.reason_code,
            },
            Packet::PubRel(a) if a.properties.0.is_empty() => PeerEvent::PubRel {
                id: a.packet_id,
                reason: a.reason_code,
            },
            Packet::PubComp(a) if a.properties.0.is_empty() => PeerEvent::PubComp {
                id: a.packet_id,
                reason: a.reason_code,
            },
            _ => return self.wire_failure(lease),
        };
        self.queue_peer_event(lease, event)?;
        Ok(true)
    }

    /// Queue a decoded peer event before applying it. Count and logical bytes
    /// have their own bounds, in addition to the session's message budgets.
    /// A frame which cannot be retained fences the generation; it is never
    /// silently dropped while the connection remains active.
    fn queue_peer_event(
        &mut self,
        lease: ForeignLease,
        event: PeerEvent,
    ) -> Result<(), ForeignError> {
        self.require_active(lease)?;
        let bytes = event
            .logical_bytes()
            .and_then(|n| self.peer_bytes.checked_add(n));
        if self.peer_events.len() >= self.max_peer_events
            || bytes.is_none_or(|n| n > self.max_peer_bytes)
        {
            self.peer_uncertain = true;
            self.begin_retirement(lease)?;
            return Err(SessionError::Capacity.into());
        }
        self.peer_bytes = bytes.expect("capacity checked");
        self.peer_events.push_back(event.compact());
        Ok(())
    }

    /// Process exactly the oldest event. An outstanding session write delays
    /// processing without consuming the event; after completion, retry this
    /// method. This keeps peer input ordered even when notification races I/O.
    pub(crate) fn process_peer_event(
        &mut self,
        lease: ForeignLease,
    ) -> Result<Option<PeerOutcome>, ForeignError> {
        self.require_active(lease)?;
        if self.session_write.is_some() {
            return Ok(None);
        }
        let Some(event) = self.peer_events.front().cloned() else {
            return Ok(None);
        };
        let result = Self::apply_peer_event(&mut self.session, lease.session, event);
        let outcome = self.received(lease, result)?;
        let consumed = self.peer_events.pop_front().expect("front checked");
        self.peer_bytes -= consumed.logical_bytes().expect("admission checked");
        Ok(Some(outcome))
    }

    fn apply_peer_event(
        session: &mut SessionClient,
        lease: Lease,
        event: PeerEvent,
    ) -> Result<PeerOutcome, SessionError> {
        Ok(match event {
            PeerEvent::Publish { id, topic, payload } => {
                PeerOutcome::Publish(session.receive_publish(lease, id, topic, payload)?)
            }
            PeerEvent::PubRel { id, reason } => {
                PeerOutcome::PubRel(session.receive_pubrel(lease, id, reason)?)
            }
            PeerEvent::PubRec { id, reason } => {
                PeerOutcome::PubRec(session.pubrec(lease, id, reason)?)
            }
            PeerEvent::PubComp { id, reason } => {
                PeerOutcome::PubComp(session.pubcomp(lease, id, reason)?)
            }
        })
    }

    /// Process one already-received packet after the retirement barrier.
    /// A failed reconciliation leaves it in place and blocks reattachment.
    pub(crate) fn process_retired_peer_event(
        &mut self,
    ) -> Result<Option<PeerOutcome>, ForeignError> {
        if self.state != State::Detached {
            return Err(ForeignError::State);
        }
        let Some(event) = self.peer_events.front().cloned() else {
            return Ok(None);
        };
        let lease = self.retired_lease.ok_or(ForeignError::State)?;
        let outcome = self.session.reconcile_retired(lease.session, |session| {
            Self::apply_peer_event(session, lease.session, event)
        })?;
        let consumed = self.peer_events.pop_front().expect("front checked");
        self.peer_bytes -= consumed.logical_bytes().expect("admission checked");
        Ok(Some(outcome))
    }

    /// Hand an unprocessable event to the caller rather than silently losing
    /// it. Reattachment is forbidden until an explicit uncertain reset.
    pub(crate) fn recover_peer_event(&mut self) -> Result<Option<PeerEvent>, ForeignError> {
        if self.state != State::Detached {
            return Err(ForeignError::State);
        }
        let event = self.peer_events.pop_front();
        if let Some(event) = &event {
            self.peer_bytes -= event.logical_bytes().expect("admission checked");
            self.peer_uncertain = true;
        }
        Ok(event)
    }

    fn receive_publish(
        &mut self,
        lease: ForeignLease,
        id: u16,
        topic: String,
        payload: Vec<u8>,
    ) -> Result<ReceiveOutcome, ForeignError> {
        self.require_active(lease)?;
        let result = self
            .session
            .receive_publish(lease.session, id, topic, payload);
        self.received(lease, result)
    }

    fn receive_pubrel(
        &mut self,
        lease: ForeignLease,
        id: u16,
        reason: u8,
    ) -> Result<ReleaseOutcome, ForeignError> {
        self.require_active(lease)?;
        let result = self.session.receive_pubrel(lease.session, id, reason);
        self.received(lease, result)
    }

    pub(crate) fn next_inbound_ack(
        &self,
        lease: ForeignLease,
    ) -> Result<Option<AckReady>, ForeignError> {
        self.require_active(lease)?;
        Ok(self.session.next_inbound_ack(lease.session)?)
    }

    pub(crate) fn pop_delivery(&mut self) -> Option<InboundMessage> {
        self.session.pop_delivery()
    }

    fn pubrec(
        &mut self,
        lease: ForeignLease,
        id: u16,
        reason: u8,
    ) -> Result<PubRecOutcome, ForeignError> {
        self.require_active(lease)?;
        let result = self.session.pubrec(lease.session, id, reason);
        self.received(lease, result)
    }

    fn pubcomp(
        &mut self,
        lease: ForeignLease,
        id: u16,
        reason: u8,
    ) -> Result<PubCompOutcome, ForeignError> {
        self.require_active(lease)?;
        let result = self.session.pubcomp(lease.session, id, reason);
        self.received(lease, result)
    }

    /// A timeout is not completion: call this only after external I/O has
    /// stopped. A fenced completion is consumed but must not be applied.
    fn complete_io(&mut self, ticket: IoTicket) -> Result<Completion, ForeignError> {
        let completion = match self.state {
            State::Active(lease) if lease == ticket.lease => Completion::Active,
            State::Retiring(lease) if lease == ticket.lease => Completion::Retired,
            _ => return Err(ForeignError::State),
        };
        let slot = match ticket.direction {
            Direction::Read => &mut self.read,
            Direction::Write => &mut self.write,
        };
        if *slot != Some(ticket) {
            return Err(ForeignError::State);
        }
        *slot = None;
        Ok(completion)
    }

    fn complete_read(&mut self, io: IoTicket) -> Result<Completion, ForeignError> {
        if io.direction != Direction::Read {
            return Err(ForeignError::State);
        }
        let completion = self.complete_io(io)?;
        if completion == Completion::Retired {
            // Bytes may have been consumed before retirement even though the
            // foreign notification arrived later. Until a framing-aware read
            // interface can reconcile them, resumption is not safe.
            self.peer_uncertain = true;
        }
        Ok(completion)
    }

    pub(crate) fn ensure_retiring(&mut self, lease: ForeignLease) -> Result<(), ForeignError> {
        if self.state == State::Retiring(lease) {
            return Ok(());
        }
        self.begin_retirement(lease)
    }

    pub(crate) fn begin_retirement(&mut self, lease: ForeignLease) -> Result<(), ForeignError> {
        self.require_active(lease)?;
        self.session.begin_retirement(lease.session)?;
        self.state = State::Retiring(lease);
        if !self.wire_input.is_empty() {
            // Without a complete decoded packet we cannot infer what the peer
            // already sent. Do not silently resume after discarding bytes.
            self.peer_uncertain = true;
            self.wire_input.clear();
        }
        // Already-received packets remain ordered and must be reconciled or
        // explicitly recovered before a new transport may replay anything.
        Ok(())
    }

    /// Explicitly recover a held inbound message; only after retirement.
    pub(crate) fn recover_unsettled(
        &mut self,
    ) -> Result<Option<(InboundMessage, bool)>, ForeignError> {
        if self.state != State::Detached {
            return Err(ForeignError::State);
        }
        Ok(self.session.recover_unsettled()?)
    }

    /// Explicitly abandon uncertain exchanges; this cannot undo remote effects.
    pub(crate) fn discard_uncertain(&mut self) -> Result<Vec<Discarded>, ForeignError> {
        if self.state != State::Detached {
            return Err(ForeignError::State);
        }
        if !self.peer_events.is_empty() {
            return Err(ForeignError::Outstanding);
        }
        let discarded = self.session.discard_uncertain()?;
        self.peer_uncertain = false;
        self.identity = None;
        Ok(discarded)
    }

    /// Caller asserts the old socket is closed and all foreign I/O has been
    /// joined. Ticket accounting cannot independently verify this assertion.
    pub(crate) fn acknowledge_retired(&mut self, lease: ForeignLease) -> Result<(), ForeignError> {
        if self.state != State::Retiring(lease) {
            return Err(ForeignError::State);
        }
        if self.read.is_some() || self.write.is_some() {
            return Err(ForeignError::Outstanding);
        }
        self.session.retirement_complete(lease.session)?;
        self.retired_lease = Some(lease);
        self.state = State::Detached;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn owner() -> ForeignSessionTransport {
        ForeignSessionTransport::new(MqttVersion::V311, 8, 1024).unwrap()
    }

    #[test]
    fn cross_owner_leases_and_tickets_are_rejected() {
        let mut a = owner();
        let mut b = owner();
        let a_lease = a.attach(false, None).unwrap();
        let b_lease = b.attach(false, None).unwrap();
        a.accept_connack(a_lease, false, None).unwrap();
        b.accept_connack(b_lease, false, None).unwrap();
        let a_item = a.publish(a_lease, "a".into(), vec![]).unwrap();
        let b_item = b.publish(b_lease, "b".into(), vec![]).unwrap();
        let a_read = a.begin_read(a_lease).unwrap();
        let b_read = b.begin_read(b_lease).unwrap();
        assert_eq!(b.complete_read(a_read), Err(ForeignError::State));
        assert_eq!(b.begin_retirement(a_lease), Err(ForeignError::State));
        assert_eq!(
            b.begin_session_write(b_lease, b_item.id, a_item.ticket, WriteKind::Publish),
            Err(ForeignError::State)
        );
        assert_eq!(b.complete_read(b_read), Ok(Completion::Active));
        assert_eq!(a.complete_read(a_read), Ok(Completion::Active));
        let (a_write, _) = a
            .begin_session_write(a_lease, a_item.id, a_item.ticket, WriteKind::Publish)
            .unwrap();
        let (b_write, _) = b
            .begin_session_write(b_lease, b_item.id, b_item.ticket, WriteKind::Publish)
            .unwrap();
        assert_eq!(
            b.complete_session_write(a_write, true),
            Err(ForeignError::State)
        );
        assert_eq!(
            b.complete_session_write(b_write, true),
            Ok(Completion::Active)
        );
        assert_eq!(
            a.complete_session_write(a_write, true),
            Ok(Completion::Active)
        );
        a.receive_publish(a_lease, 7, "a".into(), vec![]).unwrap();
        b.receive_publish(b_lease, 7, "b".into(), vec![]).unwrap();
        let a_ack = a.next_inbound_ack(a_lease).unwrap().unwrap();
        let b_ack = b.next_inbound_ack(b_lease).unwrap().unwrap();
        assert_ne!(a_ack.ticket, b_ack.ticket);
        assert_eq!(
            b.begin_session_write(b_lease, b_ack.id, a_ack.ticket, b_ack.kind),
            Err(ForeignError::State)
        );
        let (io, _) = b
            .begin_session_write(b_lease, b_ack.id, b_ack.ticket, b_ack.kind)
            .unwrap();
        assert_eq!(b.complete_session_write(io, true), Ok(Completion::Active));
        a.begin_retirement(a_lease).unwrap();
        b.begin_retirement(b_lease).unwrap();
        assert_eq!(b.acknowledge_retired(a_lease), Err(ForeignError::State));
        a.acknowledge_retired(a_lease).unwrap();
        b.acknowledge_retired(b_lease).unwrap();
        drop(a);
        let mut replacement = owner();
        let replacement_lease = replacement.attach(false, None).unwrap();
        assert_ne!(a_lease, replacement_lease);
        assert_eq!(replacement.complete_read(a_read), Err(ForeignError::State));
    }

    #[test]
    fn pending_foreign_io_fences_retirement_and_stale_completion() {
        let mut s = owner();
        let old = s.attach(false, None).unwrap();
        s.accept_connack(old, false, None).unwrap();
        let read = s.begin_io(old, Direction::Read).unwrap();
        let write = s.begin_io(old, Direction::Write).unwrap();
        assert_eq!(s.begin_io(old, Direction::Read), Err(ForeignError::Busy));
        s.begin_retirement(old).unwrap();
        assert_eq!(s.begin_io(old, Direction::Write), Err(ForeignError::State));
        assert_eq!(s.acknowledge_retired(old), Err(ForeignError::Outstanding));
        assert_eq!(s.complete_read(read), Ok(Completion::Retired));
        assert_eq!(s.acknowledge_retired(old), Err(ForeignError::Outstanding));
        assert_eq!(s.complete_io(write), Ok(Completion::Retired));
        s.acknowledge_retired(old).unwrap();
        assert_eq!(s.attach(false, None), Err(ForeignError::Outstanding));
        assert!(s.discard_uncertain().unwrap().is_empty());
        let new = s.attach(false, None).unwrap();
        assert_ne!(old, new);
        let next = s.begin_io(new, Direction::Read).unwrap();
        assert_eq!(s.complete_read(read), Err(ForeignError::State));
        assert_eq!(s.complete_io(next), Ok(Completion::Active));
        assert_eq!(s.complete_io(next), Err(ForeignError::State));
    }

    #[test]
    fn retirement_must_be_explicit_and_never_implicitly_reattaches() {
        let mut s = owner();
        let old = s.attach(false, None).unwrap();
        assert_eq!(s.attach(false, None), Err(ForeignError::State));
        s.begin_retirement(old).unwrap();
        assert_eq!(s.attach(false, None), Err(ForeignError::State));
        s.acknowledge_retired(old).unwrap();
        assert!(s.attach(false, None).is_ok());
    }

    #[test]
    fn exhausted_ticket_does_not_consume_a_slot() {
        let mut s = owner();
        let lease = s.attach(false, None).unwrap();
        s.next_id = u64::MAX;
        assert_eq!(
            s.begin_io(lease, Direction::Read),
            Err(ForeignError::Exhausted)
        );
        s.begin_retirement(lease).unwrap();
        assert_eq!(s.acknowledge_retired(lease), Ok(()));
    }

    #[test]
    fn stale_wrong_and_duplicate_tickets_cannot_release_another_slot() {
        let mut s = owner();
        let lease = s.attach(false, None).unwrap();
        let first = s.begin_io(lease, Direction::Write).unwrap();
        assert_eq!(s.complete_io(first), Ok(Completion::Active));
        let second = s.begin_io(lease, Direction::Write).unwrap();
        assert_eq!(s.complete_io(first), Err(ForeignError::State));
        s.begin_retirement(lease).unwrap();
        assert_eq!(s.acknowledge_retired(lease), Err(ForeignError::Outstanding));
        assert_eq!(s.complete_io(second), Ok(Completion::Retired));
        assert_eq!(s.acknowledge_retired(lease), Ok(()));
    }

    #[test]
    fn ambiguous_write_is_replayed_only_after_explicit_retirement() {
        use crate::qos2_session::{ReplayItem, SendAction, WriteKind};
        let mut s = owner();
        let old = s.attach(false, None).unwrap();
        s.accept_connack(old, false, None).unwrap();
        let admission = s
            .session
            .publish(old.session, "sensors/x".into(), vec![1, 2])
            .unwrap();
        let io = s.begin_io(old, Direction::Write).unwrap();
        let action = s
            .session
            .begin_write(
                old.session,
                admission.id,
                admission.ticket,
                WriteKind::Publish,
            )
            .unwrap();
        assert!(matches!(action, SendAction::Publish { dup: false, .. }));
        // A timeout cannot release a still-running foreign operation.
        s.begin_retirement(old).unwrap();
        assert_eq!(s.acknowledge_retired(old), Err(ForeignError::Outstanding));
        assert_eq!(s.attach(false, None), Err(ForeignError::State));
        assert_eq!(s.complete_io(io), Ok(Completion::Retired));
        s.acknowledge_retired(old).unwrap();
        let new = s.attach(false, None).unwrap();
        let replay = s.accept_connack(new, true, None).unwrap();
        assert_eq!(
            replay,
            vec![ReplayItem::Publish {
                id: admission.id,
                ticket: admission.ticket,
                dup: true
            }]
        );
        assert_eq!(s.complete_io(io), Err(ForeignError::State));
    }

    #[test]
    fn session_loss_does_not_silently_replay_ambiguous_write() {
        use crate::qos2_session::WriteKind;
        let mut s = owner();
        let old = s.attach(false, None).unwrap();
        s.accept_connack(old, false, None).unwrap();
        let item = s.session.publish(old.session, "x".into(), vec![3]).unwrap();
        let io = s.begin_io(old, Direction::Write).unwrap();
        s.session
            .begin_write(old.session, item.id, item.ticket, WriteKind::Publish)
            .unwrap();
        s.begin_retirement(old).unwrap();
        s.complete_io(io).unwrap();
        s.acknowledge_retired(old).unwrap();
        let new = s.attach(false, None).unwrap();
        assert_eq!(
            s.accept_connack(new, false, None),
            Err(ForeignError::Session(SessionError::SessionLost))
        );
    }

    #[test]
    fn generation_exhaustion_leaves_transport_detached() {
        let mut s = owner();
        s.generation = u64::MAX;
        assert_eq!(s.attach(false, None), Err(ForeignError::Exhausted));
        assert_eq!(s.state, State::Detached);
    }

    #[test]
    fn mqtt5_retains_only_with_explicit_expiry_and_confirmed_resume() {
        use crate::qos2_session::{ReplayItem, WriteKind};
        let mut s = ForeignSessionTransport::new(MqttVersion::V5, 1, 16).unwrap();
        let old = s.attach(false, Some(60)).unwrap();
        s.accept_connack(old, false, None).unwrap();
        let item = s.session.publish(old.session, "x".into(), vec![7]).unwrap();
        let io = s.begin_io(old, Direction::Write).unwrap();
        s.session
            .begin_write(old.session, item.id, item.ticket, WriteKind::Publish)
            .unwrap();
        s.begin_retirement(old).unwrap();
        assert_eq!(s.complete_io(io), Ok(Completion::Retired));
        s.acknowledge_retired(old).unwrap();
        let resumed = s.attach(false, Some(60)).unwrap();
        assert_eq!(
            s.accept_connack(resumed, true, None).unwrap(),
            vec![ReplayItem::Publish {
                id: item.id,
                ticket: item.ticket,
                dup: true
            }]
        );
    }

    #[test]
    fn partial_foreign_write_fences_and_is_never_confirmed() {
        use crate::qos2_session::{ReplayItem, WriteKind};
        let mut s = owner();
        let lease = s.attach(false, None).unwrap();
        s.accept_connack(lease, false, None).unwrap();
        let item = s.publish(lease, "x".into(), vec![9]).unwrap();
        let (io, _) = s
            .begin_session_write(lease, item.id, item.ticket, WriteKind::Publish)
            .unwrap();
        assert_eq!(s.complete_session_write(io, false), Ok(Completion::Retired));
        assert_eq!(s.begin_read(lease), Err(ForeignError::State));
        s.acknowledge_retired(lease).unwrap();
        let new = s.attach(false, None).unwrap();
        assert_eq!(
            s.accept_connack(new, true, None).unwrap(),
            vec![ReplayItem::Publish {
                id: item.id,
                ticket: item.ticket,
                dup: true,
            }]
        );
        assert_eq!(s.complete_session_write(io, true), Err(ForeignError::State));
    }

    #[test]
    fn failed_authorization_releases_io_slot_without_marking_sent() {
        use crate::qos2_session::{ReplayItem, WriteKind};
        let mut s = owner();
        let lease = s.attach(false, None).unwrap();
        s.accept_connack(lease, false, None).unwrap();
        let item = s.publish(lease, "x".into(), vec![]).unwrap();
        assert!(matches!(
            s.begin_session_write(
                lease,
                item.id.wrapping_add(1),
                item.ticket,
                WriteKind::Publish
            ),
            Err(ForeignError::Session(SessionError::UnknownPacket))
        ));
        s.begin_retirement(lease).unwrap();
        s.acknowledge_retired(lease).unwrap();
        let new = s.attach(false, None).unwrap();
        assert_eq!(
            s.accept_connack(new, true, None).unwrap(),
            vec![ReplayItem::Publish {
                id: item.id,
                ticket: item.ticket,
                dup: false,
            }]
        );
    }

    #[test]
    fn foreign_owned_tcp_replays_ambiguous_publish_after_retirement() {
        use bytes::BytesMut;
        use mqtt_proto::{
            ack::SimpleAck,
            connect::{ConnAckPacket, ConnectPacket, ConnectReasonCode},
            packet::Packet,
            properties::{Properties, Property},
        };
        use std::{
            io::{Read, Write},
            net::{Shutdown, TcpListener, TcpStream},
            thread,
            time::Duration,
        };

        fn read_packet(stream: &mut TcpStream, version: MqttVersion) -> Packet {
            let mut input = BytesMut::new();
            loop {
                let mut byte = [0];
                stream.read_exact(&mut byte).unwrap();
                input.extend_from_slice(&byte);
                if let Some(packet) = Packet::decode(&mut input, version).unwrap() {
                    return packet;
                }
            }
        }
        fn write_packet(stream: &mut TcpStream, version: MqttVersion, packet: Packet) {
            stream.write_all(&packet.encode(version).unwrap()).unwrap();
        }
        fn read_and_queue(
            owner: &mut ForeignSessionTransport,
            lease: ForeignLease,
            stream: &mut TcpStream,
        ) {
            loop {
                let mut byte = [0];
                let read = owner.begin_read(lease).unwrap();
                stream.read_exact(&mut byte).unwrap();
                assert_eq!(owner.finish_read_bytes(read, &byte), Ok(Completion::Active));
                if owner.queue_one_wire_frame(lease).unwrap() {
                    break;
                }
            }
        }
        fn connect(version: MqttVersion) -> Packet {
            let mut properties = Properties::new();
            if version == MqttVersion::V5 {
                properties.push(Property::SessionExpiryInterval(60));
            }
            Packet::Connect(ConnectPacket {
                version,
                client_id: "foreign-test".into(),
                clean_start: false,
                keep_alive: 30,
                username: None,
                password: None,
                will: None,
                properties,
            })
        }
        fn connack(present: bool) -> Packet {
            Packet::ConnAck(ConnAckPacket {
                session_present: present,
                reason_code: ConnectReasonCode::SUCCESS,
                properties: Properties::new(),
            })
        }
        for version in [MqttVersion::V311, MqttVersion::V5] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let (seen_tx, seen_rx) = std::sync::mpsc::channel();
            let peer = thread::spawn(move || {
                let (mut first, _) = listener.accept().unwrap();
                first
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                assert!(matches!(
                    read_packet(&mut first, version),
                    Packet::Connect(_)
                ));
                write_packet(&mut first, version, connack(false));
                let Packet::Publish(initial) = read_packet(&mut first, version) else {
                    panic!("expected PUBLISH")
                };
                assert!(!initial.dup);
                let id = initial.packet_id.unwrap();
                seen_tx.send(()).unwrap();
                drop(first);
                let (mut second, _) = listener.accept().unwrap();
                second
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                assert!(matches!(
                    read_packet(&mut second, version),
                    Packet::Connect(_)
                ));
                write_packet(&mut second, version, connack(true));
                let Packet::Publish(resent) = read_packet(&mut second, version) else {
                    panic!("expected replay")
                };
                assert!(resent.dup);
                assert_eq!(resent.packet_id, Some(id));
                assert_eq!(resent.payload, initial.payload);
                write_packet(&mut second, version, Packet::PubRec(SimpleAck::success(id)));
                assert!(
                    matches!(read_packet(&mut second, version), Packet::PubRel(ack) if ack.packet_id == id)
                );
                write_packet(
                    &mut second,
                    version,
                    Packet::PubComp(SimpleAck::success(id)),
                );
            });
            let mut s = ForeignSessionTransport::new(version, 4, 1024).unwrap();
            let expiry = (version == MqttVersion::V5).then_some(60);
            let old = s.attach(false, expiry).unwrap();
            let mut socket = TcpStream::connect(address).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let ticket = s.begin_io(old, Direction::Write).unwrap();
            write_packet(&mut socket, version, connect(version));
            assert_eq!(s.complete_io(ticket), Ok(Completion::Active));
            let ticket = s.begin_read(old).unwrap();
            assert!(
                matches!(read_packet(&mut socket, version), Packet::ConnAck(ack) if !ack.session_present)
            );
            assert_eq!(s.complete_read(ticket), Ok(Completion::Active));
            s.accept_connack(old, false, None).unwrap();
            let item = s.publish(old, "sensors/x".into(), vec![1, 2, 3]).unwrap();
            let (io, bytes) = s
                .begin_encoded_write(old, item.id, item.ticket, WriteKind::Publish)
                .unwrap();
            socket.write_all(&bytes).unwrap();
            // The peer confirms receipt; the foreign completion is delayed.
            seen_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            s.begin_retirement(old).unwrap();
            assert_eq!(s.acknowledge_retired(old), Err(ForeignError::Outstanding));
            socket.shutdown(Shutdown::Both).unwrap();
            drop(socket);
            assert_eq!(s.complete_session_write(io, true), Ok(Completion::Retired));
            s.acknowledge_retired(old).unwrap();
            let new = s.attach(false, expiry).unwrap();
            let mut socket = TcpStream::connect(address).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let ticket = s.begin_io(new, Direction::Write).unwrap();
            write_packet(&mut socket, version, connect(version));
            assert_eq!(s.complete_io(ticket), Ok(Completion::Active));
            let ticket = s.begin_read(new).unwrap();
            assert!(
                matches!(read_packet(&mut socket, version), Packet::ConnAck(ack) if ack.session_present)
            );
            assert_eq!(s.complete_read(ticket), Ok(Completion::Active));
            assert_eq!(
                s.accept_connack(new, true, None).unwrap(),
                vec![ReplayItem::Publish {
                    id: item.id,
                    ticket: item.ticket,
                    dup: true
                }]
            );
            let (io, bytes) = s
                .begin_encoded_write(new, item.id, item.ticket, WriteKind::Publish)
                .unwrap();
            socket.write_all(&bytes).unwrap();
            // The peer responds before the delayed foreign write notification.
            read_and_queue(&mut s, new, &mut socket);
            assert_eq!(s.process_peer_event(new), Ok(None));
            assert_eq!(s.complete_session_write(io, true), Ok(Completion::Active));
            assert!(matches!(
                s.process_peer_event(new),
                Ok(Some(PeerOutcome::PubRec(PubRecOutcome::PubRelReady { .. })))
            ));
            let (io, bytes) = s
                .begin_encoded_write(new, item.id, item.ticket, WriteKind::PubRel)
                .unwrap();
            socket.write_all(&bytes).unwrap();
            assert_eq!(s.complete_session_write(io, true), Ok(Completion::Active));
            read_and_queue(&mut s, new, &mut socket);
            assert_eq!(
                s.process_peer_event(new),
                Ok(Some(PeerOutcome::PubComp(PubCompOutcome::Completed {
                    id: item.id
                })))
            );
            peer.join().unwrap();
        }
    }

    #[test]
    fn inbound_duplicates_reserve_once_and_survive_foreign_retirement() {
        let mut s = owner();
        let first = s.attach(false, None).unwrap();
        s.accept_connack(first, false, None).unwrap();
        assert_eq!(
            s.receive_publish(first, 9, "t".into(), vec![1]),
            Ok(ReceiveOutcome::New)
        );
        let ack = s.next_inbound_ack(first).unwrap().unwrap();
        let (io, _) = s
            .begin_session_write(first, ack.id, ack.ticket, ack.kind)
            .unwrap();
        s.begin_retirement(first).unwrap();
        assert_eq!(s.complete_session_write(io, true), Ok(Completion::Retired));
        s.acknowledge_retired(first).unwrap();
        let second = s.attach(false, None).unwrap();
        s.accept_connack(second, true, None).unwrap();
        assert_eq!(
            s.receive_publish(second, 9, "different".into(), vec![2]),
            Ok(ReceiveOutcome::Duplicate)
        );
        let ack = s.next_inbound_ack(second).unwrap().unwrap();
        let (io, _) = s
            .begin_session_write(second, ack.id, ack.ticket, ack.kind)
            .unwrap();
        assert_eq!(s.complete_session_write(io, true), Ok(Completion::Active));
        assert_eq!(
            s.receive_pubrel(second, 9, 0),
            Ok(ReleaseOutcome::Delivered)
        );
        assert_eq!(s.pop_delivery().unwrap().payload, vec![1]);
        assert!(s.pop_delivery().is_none());
        let ack = s.next_inbound_ack(second).unwrap().unwrap();
        let (io, _) = s
            .begin_session_write(second, ack.id, ack.ticket, ack.kind)
            .unwrap();
        assert_eq!(s.complete_session_write(io, true), Ok(Completion::Active));
        assert_eq!(s.receive_pubrel(second, 9, 0), Ok(ReleaseOutcome::Unknown));
        assert!(s.pop_delivery().is_none());
    }

    #[test]
    fn rejected_inbound_capacity_fences_without_losing_prior_delivery() {
        let mut s = ForeignSessionTransport::new(MqttVersion::V311, 1, 16).unwrap();
        let lease = s.attach(false, None).unwrap();
        s.accept_connack(lease, false, None).unwrap();
        assert_eq!(
            s.receive_publish(lease, 1, "t".into(), vec![7]),
            Ok(ReceiveOutcome::New)
        );
        let ack = s.next_inbound_ack(lease).unwrap().unwrap();
        let (io, _) = s
            .begin_session_write(lease, ack.id, ack.ticket, ack.kind)
            .unwrap();
        s.complete_session_write(io, true).unwrap();
        assert_eq!(s.receive_pubrel(lease, 1, 0), Ok(ReleaseOutcome::Delivered));
        let ack = s.next_inbound_ack(lease).unwrap().unwrap();
        let (io, _) = s
            .begin_session_write(lease, ack.id, ack.ticket, ack.kind)
            .unwrap();
        s.complete_session_write(io, true).unwrap();
        assert_eq!(
            s.receive_publish(lease, 2, "t".into(), vec![8]),
            Err(ForeignError::Session(SessionError::Capacity))
        );
        assert_eq!(s.begin_read(lease), Err(ForeignError::State));
        assert_eq!(s.pop_delivery().unwrap().payload, vec![7]);
        s.acknowledge_retired(lease).unwrap();
    }

    #[test]
    fn peer_event_waits_for_write_confirmation_and_preserves_wire_order() {
        for version in [MqttVersion::V311, MqttVersion::V5] {
            let mut s = ForeignSessionTransport::new(version, 2, 32).unwrap();
            let lease = s.attach(false, version.is_v5().then_some(60)).unwrap();
            s.accept_connack(lease, false, None).unwrap();
            let item = s.publish(lease, "out".into(), vec![]).unwrap();
            let (io, _) = s
                .begin_session_write(lease, item.id, item.ticket, WriteKind::Publish)
                .unwrap();
            s.queue_peer_event(
                lease,
                PeerEvent::PubRec {
                    id: item.id,
                    reason: 0,
                },
            )
            .unwrap();
            s.queue_peer_event(
                lease,
                PeerEvent::Publish {
                    id: 33,
                    topic: "in".into(),
                    payload: vec![5],
                },
            )
            .unwrap();
            assert_eq!(s.process_peer_event(lease), Ok(None));
            assert_eq!(s.process_peer_event(lease), Ok(None));
            assert_eq!(s.complete_session_write(io, true), Ok(Completion::Active));
            assert_eq!(
                s.process_peer_event(lease),
                Ok(Some(PeerOutcome::PubRec(PubRecOutcome::PubRelReady {
                    id: item.id,
                    ticket: item.ticket
                })))
            );
            assert_eq!(
                s.process_peer_event(lease),
                Ok(Some(PeerOutcome::Publish(ReceiveOutcome::New)))
            );
            assert_eq!(s.process_peer_event(lease), Ok(None));
            assert_eq!(s.next_inbound_ack(lease).unwrap().unwrap().id, 33);
        }
    }

    #[test]
    fn buffered_peer_events_are_bounded_and_fenced_on_retirement() {
        let mut s = ForeignSessionTransport::new(MqttVersion::V311, 2, 3).unwrap();
        let lease = s.attach(false, None).unwrap();
        s.accept_connack(lease, false, None).unwrap();
        let item = s.publish(lease, "x".into(), vec![]).unwrap();
        let (io, _) = s
            .begin_session_write(lease, item.id, item.ticket, WriteKind::Publish)
            .unwrap();
        s.queue_peer_event(
            lease,
            PeerEvent::Publish {
                id: 2,
                topic: "t".into(),
                payload: vec![1, 2],
            },
        )
        .unwrap();
        s.queue_peer_event(
            lease,
            PeerEvent::PubRec {
                id: item.id,
                reason: 0,
            },
        )
        .unwrap();
        assert_eq!(
            s.queue_peer_event(
                lease,
                PeerEvent::PubComp {
                    id: item.id,
                    reason: 0
                }
            ),
            Err(ForeignError::Session(SessionError::Capacity))
        );
        assert_eq!(s.process_peer_event(lease), Err(ForeignError::State));
        assert_eq!(s.peer_events.len(), 2);
        assert_eq!(s.peer_bytes, 3);
        assert_eq!(s.complete_session_write(io, true), Ok(Completion::Retired));
        s.acknowledge_retired(lease).unwrap();
        assert_eq!(s.attach(false, None), Err(ForeignError::Outstanding));
        assert_eq!(s.discard_uncertain(), Err(ForeignError::Outstanding));
        assert_eq!(
            s.process_retired_peer_event(),
            Ok(Some(PeerOutcome::Publish(ReceiveOutcome::New)))
        );
        assert_eq!(
            s.process_retired_peer_event(),
            Err(ForeignError::Session(SessionError::UnexpectedPacket))
        );
        assert!(matches!(
            s.recover_peer_event().unwrap(),
            Some(PeerEvent::PubRec { .. })
        ));
        assert_eq!(s.attach(false, None), Err(ForeignError::Outstanding));
        let (held, _) = s.recover_unsettled().unwrap().unwrap();
        assert_eq!(held.payload, vec![1, 2]);
        assert_eq!(
            s.discard_uncertain().unwrap(),
            vec![Discarded {
                id: item.id,
                ticket: item.ticket,
                may_have_been_sent: true
            }]
        );
        let new = s.attach(true, None).unwrap();
        s.accept_connack(new, false, None).unwrap();
        assert_eq!(
            s.queue_peer_event(
                lease,
                PeerEvent::PubRec {
                    id: item.id,
                    reason: 0
                }
            ),
            Err(ForeignError::State)
        );
        assert_eq!(
            s.queue_peer_event(
                new,
                PeerEvent::Publish {
                    id: 3,
                    topic: "ab".into(),
                    payload: vec![1, 2]
                }
            ),
            Err(ForeignError::Session(SessionError::Capacity))
        );
    }

    #[test]
    fn mqtt5_foreign_wire_rejects_noncanonical_empty_publish_properties() {
        let mut s = ForeignSessionTransport::new(MqttVersion::V5, 2, 1024).unwrap();
        let lease = s.attach(false, Some(60)).unwrap();
        s.accept_connack(lease, false, None).unwrap();
        let read = s.begin_read(lease).unwrap();
        s.finish_read_bytes(read, &[0x34, 8, 0, 1, b't', 0, 1, 0x80, 0, b'x'])
            .unwrap();
        assert_eq!(s.queue_one_wire_frame(lease), Err(ForeignError::Wire));
        s.acknowledge_retired(lease).unwrap();
        assert_eq!(s.attach(false, Some(60)), Err(ForeignError::Outstanding));
    }

    #[test]
    fn oversized_publish_is_rejected_before_admission_and_exact_wire_limit_works() {
        for version in [MqttVersion::V311, MqttVersion::V5] {
            let mut s = ForeignSessionTransport::new(version, 1, MAX_WIRE_OUTPUT).unwrap();
            let lease = s.attach(false, version.is_v5().then_some(60)).unwrap();
            s.accept_connack(lease, false, None).unwrap();
            let exact = MAX_WIRE_OUTPUT - 9 - usize::from(version.is_v5());
            assert_eq!(
                s.publish(lease, "x".into(), vec![1; exact + 1]),
                Err(ForeignError::Session(SessionError::Capacity))
            );
            let item = s.publish(lease, "x".into(), vec![1; exact]).unwrap();
            assert_eq!(item.id, 1);
            let (io, bytes) = s
                .begin_encoded_write(lease, item.id, item.ticket, WriteKind::Publish)
                .unwrap();
            assert_eq!(bytes.len(), MAX_WIRE_OUTPUT);
            s.complete_session_write(io, true).unwrap();
        }
    }

    #[test]
    fn invalid_outbound_topic_rejected_without_using_id_or_budget() {
        let mut s = ForeignSessionTransport::new(MqttVersion::V311, 1, 4).unwrap();
        let lease = s.attach(false, None).unwrap();
        s.accept_connack(lease, false, None).unwrap();
        for topic in ["", "a/+", "a/#", "bad\0topic"] {
            assert_eq!(
                s.publish(lease, topic.into(), vec![]),
                Err(ForeignError::Session(SessionError::InvalidTopic))
            );
        }
        let admission = s.publish(lease, "ok".into(), vec![1]).unwrap();
        assert_eq!(admission.id, 1);
    }

    #[test]
    fn session_loss_allows_only_explicit_detached_recovery_and_discard() {
        let mut s = owner();
        let first = s.attach(false, None).unwrap();
        s.accept_connack(first, false, None).unwrap();
        let out = s.publish(first, "x".into(), vec![1]).unwrap();
        let (io, _) = s
            .begin_session_write(first, out.id, out.ticket, WriteKind::Publish)
            .unwrap();
        s.complete_session_write(io, true).unwrap();
        s.queue_peer_event(
            first,
            PeerEvent::Publish {
                id: 5,
                topic: "held".into(),
                payload: vec![9],
            },
        )
        .unwrap();
        assert_eq!(
            s.process_peer_event(first),
            Ok(Some(PeerOutcome::Publish(ReceiveOutcome::New)))
        );
        let ack = s.next_inbound_ack(first).unwrap().unwrap();
        let (io, _) = s
            .begin_session_write(first, ack.id, ack.ticket, ack.kind)
            .unwrap();
        s.complete_session_write(io, true).unwrap();
        assert!(matches!(s.recover_unsettled(), Err(ForeignError::State)));
        assert_eq!(s.discard_uncertain(), Err(ForeignError::State));
        s.begin_retirement(first).unwrap();
        assert!(matches!(s.recover_unsettled(), Err(ForeignError::State)));
        s.acknowledge_retired(first).unwrap();
        let second = s.attach(false, None).unwrap();
        assert_eq!(
            s.accept_connack(second, false, None),
            Err(ForeignError::Session(SessionError::SessionLost))
        );
        s.begin_retirement(second).unwrap();
        s.acknowledge_retired(second).unwrap();
        assert_eq!(
            s.discard_uncertain(),
            Err(ForeignError::Session(SessionError::UnresolvedInbound))
        );
        let (held, may_be_acknowledged) = s.recover_unsettled().unwrap().unwrap();
        assert_eq!(held.payload, vec![9]);
        assert!(may_be_acknowledged);
        assert!(s.recover_unsettled().unwrap().is_none());
        assert_eq!(
            s.discard_uncertain().unwrap(),
            vec![Discarded {
                id: out.id,
                ticket: out.ticket,
                may_have_been_sent: true
            }]
        );
        let fresh = s.attach(true, None).unwrap();
        assert!(s.accept_connack(fresh, false, None).unwrap().is_empty());
    }

    #[test]
    fn rejected_pubrec_is_not_lost_when_unrelated_write_fails() {
        let mut s = ForeignSessionTransport::new(MqttVersion::V5, 4, 1024).unwrap();
        let old = s.attach(false, Some(60)).unwrap();
        s.accept_connack(old, false, None).unwrap();
        let a = s.publish(old, "a".into(), vec![]).unwrap();
        let (io, _) = s
            .begin_session_write(old, a.id, a.ticket, WriteKind::Publish)
            .unwrap();
        s.complete_session_write(io, true).unwrap();
        let b = s.publish(old, "b".into(), vec![]).unwrap();
        let (io, _) = s
            .begin_session_write(old, b.id, b.ticket, WriteKind::Publish)
            .unwrap();
        s.queue_peer_event(
            old,
            PeerEvent::PubRec {
                id: a.id,
                reason: 0x87,
            },
        )
        .unwrap();
        assert_eq!(s.complete_session_write(io, false), Ok(Completion::Retired));
        assert_eq!(
            s.peer_events.len(),
            1,
            "received rejection must survive retirement"
        );
        assert!(matches!(
            s.process_retired_peer_event(),
            Err(ForeignError::State)
        ));
        s.acknowledge_retired(old).unwrap();
        assert_eq!(s.attach(false, Some(60)), Err(ForeignError::Outstanding));
        assert_eq!(
            s.process_retired_peer_event(),
            Ok(Some(PeerOutcome::PubRec(PubRecOutcome::Rejected {
                id: a.id,
                reason: 0x87
            })))
        );
        assert_eq!(s.process_retired_peer_event(), Ok(None));
        let new = s.attach(false, Some(60)).unwrap();
        assert_eq!(
            s.accept_connack(new, true, None).unwrap(),
            vec![ReplayItem::Publish {
                id: b.id,
                ticket: b.ticket,
                dup: true
            }]
        );
    }

    #[test]
    fn foreign_wire_fragments_and_pipelines_reconcile_before_replay() {
        use bytes::Bytes;
        use mqtt_proto::{
            QoS, ack::SimpleAck, packet::Packet, properties::Properties, publish::PublishPacket,
        };
        for version in [MqttVersion::V311, MqttVersion::V5] {
            let mut s = ForeignSessionTransport::new(version, 4, 1024).unwrap();
            let expiry = version.is_v5().then_some(60);
            let lease = s.attach(false, expiry).unwrap();
            s.accept_connack(lease, false, None).unwrap();
            let a = s.publish(lease, "out".into(), vec![]).unwrap();
            let (io, _) = s
                .begin_session_write(lease, a.id, a.ticket, WriteKind::Publish)
                .unwrap();
            s.complete_session_write(io, true).unwrap();
            let b = s.publish(lease, "other".into(), vec![]).unwrap();
            let (write, _) = s
                .begin_session_write(lease, b.id, b.ticket, WriteKind::Publish)
                .unwrap();
            let ack = SimpleAck {
                packet_id: a.id,
                reason_code: if version.is_v5() { 0x87 } else { 0 },
                properties: Properties::new(),
            };
            let mut frame = Packet::PubRec(ack).encode(version).unwrap().to_vec();
            let publish = Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::ExactlyOnce,
                retain: false,
                topic: "in".into(),
                packet_id: Some(19),
                payload: Bytes::from_static(b"wire"),
                properties: Properties::new(),
            })
            .encode(version)
            .unwrap();
            let first = frame.remove(0);
            let read = s.begin_read(lease).unwrap();
            assert_eq!(s.finish_read_bytes(read, &[first]), Ok(Completion::Active));
            assert_eq!(s.queue_one_wire_frame(lease), Ok(false));
            frame.extend_from_slice(&publish);
            let read = s.begin_read(lease).unwrap();
            assert_eq!(s.finish_read_bytes(read, &frame), Ok(Completion::Active));
            assert_eq!(s.queue_one_wire_frame(lease), Ok(true));
            assert_eq!(s.queue_one_wire_frame(lease), Ok(true));
            assert_eq!(s.queue_one_wire_frame(lease), Ok(false));
            assert_eq!(s.process_peer_event(lease), Ok(None));
            assert_eq!(
                s.complete_session_write(write, false),
                Ok(Completion::Retired)
            );
            s.acknowledge_retired(lease).unwrap();
            assert_eq!(s.attach(false, expiry), Err(ForeignError::Outstanding));
            let first_outcome = s.process_retired_peer_event().unwrap().unwrap();
            if version.is_v5() {
                assert_eq!(
                    first_outcome,
                    PeerOutcome::PubRec(PubRecOutcome::Rejected {
                        id: a.id,
                        reason: 0x87
                    })
                );
            } else {
                assert_eq!(
                    first_outcome,
                    PeerOutcome::PubRec(PubRecOutcome::PubRelReady {
                        id: a.id,
                        ticket: a.ticket
                    })
                );
            }
            assert_eq!(
                s.process_retired_peer_event(),
                Ok(Some(PeerOutcome::Publish(ReceiveOutcome::New)))
            );
            let new = s.attach(false, expiry).unwrap();
            let replay = s.accept_connack(new, true, None).unwrap();
            assert!(replay.iter().any(
                |entry| matches!(entry, ReplayItem::Publish { id, dup: true, .. } if *id == b.id)
            ));
            if version.is_v5() {
                assert!(
                    !replay.iter().any(
                        |entry| matches!(entry, ReplayItem::Publish { id, .. } if *id == a.id)
                    )
                );
            } else {
                assert!(
                    replay
                        .iter()
                        .any(|entry| matches!(entry, ReplayItem::PubRel { id, .. } if *id == a.id))
                );
            }
        }
    }

    #[test]
    fn foreign_wire_invalid_or_undecoded_bytes_force_uncertain_reset() {
        let mut s = owner();
        let lease = s.attach(false, None).unwrap();
        s.accept_connack(lease, false, None).unwrap();
        let read = s.begin_read(lease).unwrap();
        // 3.1.1 PUBREC with forbidden trailing body byte.
        s.finish_read_bytes(read, &[0x50, 0x03, 0, 1, 0]).unwrap();
        assert_eq!(s.queue_one_wire_frame(lease), Err(ForeignError::Wire));
        s.acknowledge_retired(lease).unwrap();
        assert_eq!(s.attach(false, None), Err(ForeignError::Outstanding));
        s.discard_uncertain().unwrap();
        let next = s.attach(true, None).unwrap();
        s.accept_connack(next, false, None).unwrap();
        let read = s.begin_read(next).unwrap();
        s.finish_read_bytes(read, &[0x50]).unwrap();
        assert_eq!(s.queue_one_wire_frame(next), Ok(false));
        s.begin_retirement(next).unwrap();
        s.acknowledge_retired(next).unwrap();
        assert_eq!(s.attach(false, None), Err(ForeignError::Outstanding));
        s.discard_uncertain().unwrap();
        let next = s.attach(true, None).unwrap();
        s.accept_connack(next, false, None).unwrap();
        let read = s.begin_read(next).unwrap();
        assert_eq!(
            s.finish_read_bytes(read, &vec![0; MAX_WIRE_INPUT + 1]),
            Err(ForeignError::Session(SessionError::Capacity))
        );
    }

    #[test]
    fn encoded_inbound_acknowledgements_are_ticketed_and_bounded() {
        use mqtt_proto::packet::Packet;
        for version in [MqttVersion::V311, MqttVersion::V5] {
            let mut s = ForeignSessionTransport::new(version, 4, 1024).unwrap();
            let lease = s.attach(false, version.is_v5().then_some(60)).unwrap();
            s.accept_connack(lease, false, None).unwrap();
            s.queue_peer_event(
                lease,
                PeerEvent::Publish {
                    id: 8,
                    topic: "in".into(),
                    payload: vec![1],
                },
            )
            .unwrap();
            assert_eq!(
                s.process_peer_event(lease),
                Ok(Some(PeerOutcome::Publish(ReceiveOutcome::New)))
            );
            let ack = s.next_inbound_ack(lease).unwrap().unwrap();
            let (io, bytes) = s
                .begin_encoded_write(lease, ack.id, ack.ticket, ack.kind)
                .unwrap();
            assert!(
                matches!(Packet::decode(&mut BytesMut::from(bytes.as_slice()), version).unwrap(), Some(Packet::PubRec(a)) if a.packet_id == 8)
            );
            s.complete_session_write(io, true).unwrap();
            s.queue_peer_event(lease, PeerEvent::PubRel { id: 8, reason: 0 })
                .unwrap();
            assert_eq!(
                s.process_peer_event(lease),
                Ok(Some(PeerOutcome::PubRel(ReleaseOutcome::Delivered)))
            );
            let ack = s.next_inbound_ack(lease).unwrap().unwrap();
            let (io, bytes) = s
                .begin_encoded_write(lease, ack.id, ack.ticket, ack.kind)
                .unwrap();
            assert!(
                matches!(Packet::decode(&mut BytesMut::from(bytes.as_slice()), version).unwrap(), Some(Packet::PubComp(a)) if a.packet_id == 8)
            );
            s.complete_session_write(io, true).unwrap();
            assert_eq!(s.pop_delivery().unwrap().payload, vec![1]);
        }
        let mut s =
            ForeignSessionTransport::new(MqttVersion::V311, 1, MAX_WIRE_OUTPUT + 2).unwrap();
        let lease = s.attach(false, None).unwrap();
        s.accept_connack(lease, false, None).unwrap();
        // Bypass admission only to exercise the encoder's defense in depth.
        let item = s
            .session
            .publish(lease.session, "x".into(), vec![0; MAX_WIRE_OUTPUT])
            .unwrap();
        assert_eq!(
            s.begin_encoded_write(lease, item.id, item.ticket, WriteKind::Publish),
            Err(ForeignError::Wire)
        );
        assert_eq!(s.begin_read(lease), Err(ForeignError::State));
        s.acknowledge_retired(lease).unwrap();
        let next = s.attach(false, None).unwrap();
        assert_eq!(
            s.accept_connack(next, true, None).unwrap(),
            vec![ReplayItem::Publish {
                id: item.id,
                ticket: item.ticket,
                dup: true
            }]
        );
    }

    #[test]
    fn handshake_waits_for_confirmed_connect_and_pins_identity() {
        use mqtt_proto::{
            connect::{ConnAckPacket, ConnectReasonCode},
            packet::Packet,
            properties::Properties,
        };
        for version in [MqttVersion::V311, MqttVersion::V5] {
            let mut s = ForeignSessionTransport::new(version, 4, 1024).unwrap();
            let expiry = version.is_v5().then_some(60);
            let first = s.attach(false, expiry).unwrap();
            assert_eq!(
                s.publish(first, "a".into(), vec![]),
                Err(ForeignError::State)
            );
            let (io, bytes) = s.begin_connect(first, "client", "broker:1").unwrap();
            assert!(
                matches!(Packet::decode(&mut BytesMut::from(bytes.as_slice()), version).unwrap(), Some(Packet::Connect(p)) if p.client_id == "client" && p.keep_alive == 0)
            );
            let connack = Packet::ConnAck(ConnAckPacket {
                session_present: false,
                reason_code: ConnectReasonCode::SUCCESS,
                properties: Properties::new(),
            })
            .encode(version)
            .unwrap();
            let read = s.begin_read(first).unwrap();
            s.finish_read_bytes(read, &connack).unwrap();
            assert_eq!(s.process_connack(first), Ok(None));
            assert_eq!(s.complete_connect(io, true), Ok(Completion::Active));
            assert_eq!(s.process_connack(first), Ok(Some((false, vec![]))));
            assert_eq!(s.complete_connect(io, true), Err(ForeignError::State));
            s.begin_retirement(first).unwrap();
            s.acknowledge_retired(first).unwrap();
            let next = s.attach(false, expiry).unwrap();
            assert_eq!(
                s.begin_connect(next, "other", "broker:1"),
                Err(ForeignError::State)
            );
            assert_eq!(
                s.begin_connect(next, "client", "broker:2"),
                Err(ForeignError::State)
            );
            assert!(s.begin_connect(next, "client", "broker:1").is_ok());
        }
    }

    #[test]
    fn malformed_connack_fences_without_losing_uncertain_session() {
        let mut s = ForeignSessionTransport::new(MqttVersion::V311, 2, 1024).unwrap();
        let lease = s.attach(false, None).unwrap();
        let (io, _) = s.begin_connect(lease, "client", "broker").unwrap();
        s.complete_connect(io, true).unwrap();
        let read = s.begin_read(lease).unwrap();
        s.finish_read_bytes(read, &[0x20, 3, 0, 0, 0]).unwrap();
        assert_eq!(s.process_connack(lease), Err(ForeignError::Wire));
        s.acknowledge_retired(lease).unwrap();
        assert_eq!(s.attach(false, None), Err(ForeignError::Outstanding));
        s.discard_uncertain().unwrap();
    }

    #[test]
    fn handshake_rejects_reserved_flags_and_noncanonical_or_duplicate_properties() {
        let cases: &[(MqttVersion, &[u8])] = &[
            (MqttVersion::V311, &[0x20, 2, 2, 0]),
            (MqttVersion::V5, &[0x20, 4, 0, 0, 0x80, 0]),
            (MqttVersion::V5, &[0x20, 9, 0, 0, 6, 0x91, 0, 0, 0, 0, 1]),
            (
                MqttVersion::V5,
                &[0x20, 13, 0, 0, 10, 0x11, 0, 0, 0, 1, 0x11, 0, 0, 0, 1],
            ),
        ];
        for (version, bytes) in cases {
            let mut s = ForeignSessionTransport::new(*version, 2, 1024).unwrap();
            let lease = s.attach(false, version.is_v5().then_some(60)).unwrap();
            let (io, _) = s.begin_connect(lease, "client", "broker").unwrap();
            s.complete_connect(io, true).unwrap();
            let read = s.begin_read(lease).unwrap();
            s.finish_read_bytes(read, bytes).unwrap();
            assert_eq!(s.process_connack(lease), Err(ForeignError::Wire));
            s.acknowledge_retired(lease).unwrap();
            assert_eq!(
                s.attach(false, version.is_v5().then_some(60)),
                Err(ForeignError::Outstanding)
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn handshake_and_qos2_resume_against_real_broker() {
        use std::{
            io::{Read, Write},
            net::{Shutdown, TcpStream},
            time::Duration,
        };
        let broker =
            mqtt_broker::MqttBroker::new(mqtt_broker::MqttBrokerConfig::new("127.0.0.1", 0));
        broker.start().await.unwrap();
        let port = broker.bound_port().unwrap();
        tokio::task::spawn_blocking(move || {
            fn receive(
                s: &mut ForeignSessionTransport,
                lease: ForeignLease,
                socket: &mut TcpStream,
                version: MqttVersion,
            ) {
                let mut bytes = Vec::new();
                let mut decode = BytesMut::new();
                loop {
                    let mut byte = [0];
                    socket.read_exact(&mut byte).unwrap();
                    bytes.push(byte[0]);
                    decode.extend_from_slice(&byte);
                    if mqtt_proto::packet::Packet::decode(&mut decode, version)
                        .unwrap()
                        .is_some()
                    {
                        break;
                    }
                }
                let io = s.begin_read(lease).unwrap();
                assert_eq!(s.finish_read_bytes(io, &bytes), Ok(Completion::Active));
            }
            for version in [MqttVersion::V311, MqttVersion::V5] {
                let mut s = ForeignSessionTransport::new(version, 4, 1024).unwrap();
                let expiry = version.is_v5().then_some(60);
                let client = if version.is_v5() {
                    "foreign-real-v5"
                } else {
                    "foreign-real-v311"
                };
                let mut socket = TcpStream::connect(("127.0.0.1", port)).unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let first = s.attach(false, expiry).unwrap();
                let (connect, bytes) = s.begin_connect(first, client, "local-broker").unwrap();
                socket.write_all(&bytes).unwrap();
                receive(&mut s, first, &mut socket, version);
                assert_eq!(s.process_connack(first), Ok(None));
                s.complete_connect(connect, true).unwrap();
                assert_eq!(s.process_connack(first), Ok(Some((false, vec![]))));
                let item = s
                    .publish(first, "foreign/real".into(), b"payload".to_vec())
                    .unwrap();
                let (write, bytes) = s
                    .begin_encoded_write(first, item.id, item.ticket, WriteKind::Publish)
                    .unwrap();
                socket.write_all(&bytes).unwrap();
                receive(&mut s, first, &mut socket, version);
                s.queue_one_wire_frame(first).unwrap();
                assert_eq!(s.process_peer_event(first), Ok(None));
                s.complete_session_write(write, true).unwrap();
                s.begin_retirement(first).unwrap();
                socket.shutdown(Shutdown::Both).unwrap();
                drop(socket);
                s.acknowledge_retired(first).unwrap();
                assert_eq!(
                    s.process_retired_peer_event(),
                    Ok(Some(PeerOutcome::PubRec(PubRecOutcome::PubRelReady {
                        id: item.id,
                        ticket: item.ticket
                    })))
                );
                let mut socket = TcpStream::connect(("127.0.0.1", port)).unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let second = s.attach(false, expiry).unwrap();
                let (connect, bytes) = s.begin_connect(second, client, "local-broker").unwrap();
                socket.write_all(&bytes).unwrap();
                s.complete_connect(connect, true).unwrap();
                receive(&mut s, second, &mut socket, version);
                assert_eq!(
                    s.process_connack(second),
                    Ok(Some((
                        true,
                        vec![ReplayItem::PubRel {
                            id: item.id,
                            ticket: item.ticket
                        }]
                    )))
                );
                let (write, bytes) = s
                    .begin_encoded_write(second, item.id, item.ticket, WriteKind::PubRel)
                    .unwrap();
                socket.write_all(&bytes).unwrap();
                s.complete_session_write(write, true).unwrap();
                receive(&mut s, second, &mut socket, version);
                s.queue_one_wire_frame(second).unwrap();
                assert_eq!(
                    s.process_peer_event(second),
                    Ok(Some(PeerOutcome::PubComp(PubCompOutcome::Completed {
                        id: item.id
                    })))
                );
                s.begin_retirement(second).unwrap();
                socket.shutdown(Shutdown::Both).unwrap();
                s.acknowledge_retired(second).unwrap();
            }
        })
        .await
        .unwrap();
        broker.stop().await.unwrap();
    }
}
