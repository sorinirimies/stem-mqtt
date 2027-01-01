//! Private durable wire experiment; not exposed to applications or Blood.
//!
//! The foreign caller owns sockets and must close and join all old I/O before
//! asserting retirement. This adapter cannot enforce that assertion. No
//! integration/release guarantee is made until independent review and tests.

use crate::{
    foreign_qos2_durable_model::{AckKind, ModelError, NextOutbound, PendingAck, Record, Version},
    foreign_qos2_durable_store::{DurableStore, StoreError},
};
use bytes::BytesMut;
use mqtt_proto::{
    MqttVersion, QoS,
    ack::SimpleAck,
    connect::ConnectPacket,
    packet::Packet,
    properties::{Properties, Property},
    publish::PublishPacket,
    varint::peek_varint,
};
use std::{collections::VecDeque, sync::Mutex};

const MAX_WIRE: usize = 262_144;
// Staged (not yet admitted) PUBLISH frames. Raw input and staged bytes are
// budgeted separately so one full permitted frame can always be assembled in
// `input` and, independently, retained in `deferred` while the model waits for
// an application acknowledgement. Total retained wire memory is bounded by
// `MAX_WIRE + MAX_STAGED_BYTES`.
const MAX_STAGED_BYTES: usize = MAX_WIRE;
static NEXT_TOKEN: Mutex<u64> = Mutex::new(0);

#[derive(Debug, thiserror::Error)]
pub(crate) enum WireError {
    #[error("durable store: {0}")]
    Store(#[from] StoreError),
    #[error("invalid transition: {0:?}")]
    Model(ModelError),
    #[error("invalid transport state or ticket")]
    State,
    #[error("unsupported or malformed MQTT packet")]
    Wire,
    #[error("wire capacity exceeded")]
    Capacity,
    #[error("I/O token exhausted or unavailable")]
    Exhausted,
}
impl From<ModelError> for WireError {
    fn from(value: ModelError) -> Self {
        Self::Model(value)
    }
}
fn token() -> Result<u64, WireError> {
    let mut counter = NEXT_TOKEN.lock().map_err(|_| WireError::Exhausted)?;
    *counter = counter.checked_add(1).ok_or(WireError::Exhausted)?;
    Ok(*counter)
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Phase {
    Detached,
    WritingConnect,
    AwaitConnack,
    Connected,
    Retiring,
}
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum WriteType {
    Connect,
    Exchange,
}

pub(crate) struct WireWrite {
    pub id: u64,
    pub bytes: Vec<u8>,
}
pub(crate) enum WireEvent {
    Connected { session_present: bool },
    SessionLost,
    Progress,
}

struct DeferredPublish {
    packet: u16,
    topic: String,
    payload: Vec<u8>,
    wire_len: usize,
}

pub(crate) struct DurableWire {
    store: DurableStore,
    owner_pid: u32,
    version: MqttVersion,
    phase: Phase,
    generation: Option<u64>,
    read: Option<u64>,
    write: Option<(u64, WriteType)>,
    input: BytesMut,
    deferred: VecDeque<DeferredPublish>,
    deferred_bytes: usize,
    max_deferred: usize,
}
impl std::fmt::Debug for DurableWire {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DurableWire([REDACTED])")
    }
}

impl DurableWire {
    pub(crate) fn new(store: DurableStore) -> Result<Self, WireError> {
        let version = match store.config()?.version {
            Version::V311 => MqttVersion::V311,
            Version::V5 => MqttVersion::V5,
        };
        let max_deferred = store.config()?.max_in_flight;
        Ok(Self {
            store,
            owner_pid: std::process::id(),
            version,
            phase: Phase::Detached,
            generation: None,
            read: None,
            write: None,
            input: BytesMut::new(),
            deferred: VecDeque::new(),
            deferred_bytes: 0,
            max_deferred,
        })
    }

    fn commit(&mut self, record: Record) -> Result<(), WireError> {
        match self.store.commit(record) {
            Ok(()) => Ok(()),
            Err(StoreError::Transition(error)) => Err(WireError::Model(error)),
            Err(StoreError::Capacity) => Err(WireError::Capacity),
            Err(error) => {
                // No subsequent socket operations may be issued after an
                // ambiguous journal result, even if the caller ignores it.
                self.phase = Phase::Retiring;
                Err(error.into())
            }
        }
    }

    fn require_generation(&self, generation: u64) -> Result<(), WireError> {
        if self.owner_pid != std::process::id() {
            return Err(WireError::State);
        }
        if self.generation == Some(generation) && self.phase != Phase::Detached {
            Ok(())
        } else {
            Err(WireError::State)
        }
    }

    /// Commits CONNECT issuance before exposing bytes; a lost CONNACK fences
    /// recovery even if a later broker reports Session Present.
    pub(crate) fn start_connect(
        &mut self,
        clean: bool,
        expiry: Option<u32>,
    ) -> Result<(u64, WireWrite), WireError> {
        if self.owner_pid != std::process::id()
            || self.phase != Phase::Detached
            || self.generation.is_some()
        {
            return Err(WireError::State);
        }
        let generation = token()?;
        let write_id = token()?;
        let mut properties = Properties::new();
        if let Some(value) = expiry {
            properties.push(Property::SessionExpiryInterval(value));
        }
        if self.version.is_v5() {
            let maximum = u16::try_from(self.max_deferred).map_err(|_| WireError::Capacity)?;
            properties.push(Property::ReceiveMaximum(maximum));
            // Ask compliant peers for frames this driver can always assemble.
            properties.push(Property::MaximumPacketSize(MAX_WIRE as u32));
        }
        let packet = Packet::Connect(ConnectPacket {
            version: self.version,
            client_id: self.store.config()?.client_id.clone(),
            clean_start: clean,
            keep_alive: 0,
            username: None,
            password: None,
            will: None,
            properties,
        });
        let bytes = packet
            .encode(self.version)
            .map_err(|_| WireError::Wire)?
            .to_vec();
        if bytes.len() > MAX_WIRE {
            return Err(WireError::Capacity);
        }
        self.commit(Record::Connect { clean, expiry })?;
        self.generation = Some(generation);
        self.write = Some((write_id, WriteType::Connect));
        self.phase = Phase::WritingConnect;
        Ok((
            generation,
            WireWrite {
                id: write_id,
                bytes,
            },
        ))
    }

    pub(crate) fn begin_read(&mut self, generation: u64) -> Result<u64, WireError> {
        self.require_generation(generation)?;
        if self.phase == Phase::Retiring || self.read.is_some() {
            return Err(WireError::State);
        }
        let id = token()?;
        if !self.store.state()?.input_pending() {
            self.commit(Record::BeginInput)?;
        }
        self.read = Some(id);
        Ok(id)
    }

    /// Bytes of raw peer input that may still be handed to `complete_read`.
    /// Staged (deferred) frames are budgeted separately, so this always leaves
    /// room for one complete permitted frame.
    pub(crate) fn input_remaining(&self, generation: u64) -> Result<usize, WireError> {
        self.require_generation(generation)?;
        if self.phase == Phase::Retiring {
            return Err(WireError::State);
        }
        Ok(MAX_WIRE - self.input.len())
    }

    pub(crate) fn complete_read(
        &mut self,
        generation: u64,
        id: u64,
        bytes: &[u8],
    ) -> Result<bool, WireError> {
        self.require_generation(generation)?;
        if self.read != Some(id) {
            return Err(WireError::State);
        }
        self.read = None;
        if self.phase == Phase::Retiring {
            return Ok(false);
        }
        if self
            .input
            .len()
            .checked_add(bytes.len())
            .is_none_or(|n| n > MAX_WIRE)
        {
            self.mark_input_uncertain()?;
            return Err(WireError::Capacity);
        }
        self.input.extend_from_slice(bytes);
        self.finish_input_if_drained()?;
        Ok(true)
    }

    /// Register the application-chosen stable operation ID before returning.
    pub(crate) fn publish(
        &mut self,
        generation: u64,
        operation: u64,
        topic: String,
        payload: Vec<u8>,
    ) -> Result<(), WireError> {
        self.require_generation(generation)?;
        if self.phase != Phase::Connected {
            return Err(WireError::State);
        }
        // Reject oversized caller data before cloning it for packet encoding.
        if topic
            .len()
            .checked_add(payload.len())
            .is_none_or(|size| size > MAX_WIRE - 10)
        {
            return Err(WireError::Capacity);
        }
        let packet = self.store.state()?.next_packet_id()?;
        let wire = Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::ExactlyOnce,
            retain: false,
            topic: topic.clone(),
            packet_id: Some(packet),
            payload: payload.clone().into(),
            properties: Properties::new(),
        });
        if wire
            .encode(self.version)
            .map_err(|_| WireError::Wire)?
            .len()
            > MAX_WIRE
        {
            return Err(WireError::Capacity);
        }
        self.commit(Record::Admit {
            operation,
            packet,
            topic,
            payload,
        })?;
        Ok(())
    }

    /// Inspect already-consumed frames before authorizing a first inbound ACK.
    /// A later buffered response cannot become valid retroactively just because
    /// this method now exposes a write. Incomplete frames delay authorization.
    fn inbound_ack_is_ordered(&mut self, ack: PendingAck) -> Result<bool, WireError> {
        if self.store.state()?.inbound_ack_previously_attempted(ack) {
            return Ok(true);
        }
        if ack.kind == AckKind::PubComp
            && self.deferred.iter().any(|entry| entry.packet == ack.packet)
        {
            return self.bad_input();
        }
        let mut offset = 0;
        let mut bad = false;
        while offset < self.input.len() {
            let Some((remaining, length_bytes)) = (match peek_varint(&self.input[offset + 1..]) {
                Ok(value) => value,
                Err(_) => {
                    bad = true;
                    break;
                }
            }) else {
                if self.buffer_is_full() {
                    // The remaining-length field itself is incomplete and no
                    // further byte can arrive, so waiting would stall every
                    // pending acknowledgement forever.
                    return self.bad_input();
                }
                return Ok(false);
            };
            if length_bytes > 1 && remaining < (1 << (7 * (length_bytes - 1))) {
                bad = true;
                break;
            }
            let header = 1 + length_bytes;
            let total = header + remaining as usize;
            if total > MAX_WIRE {
                bad = true;
                break;
            }
            if self.input.len() - offset < total {
                if self.input.len() >= MAX_WIRE {
                    // No byte can still arrive for this frame, so waiting for
                    // it would stall every pending acknowledgement forever.
                    return self.bad_input();
                }
                return Ok(false);
            }
            let first = self.input[offset];
            let body = &self.input[offset + header..offset + total];
            if ack.kind == AckKind::PubRec && first >> 4 == 6 {
                if first != 0x62 || body.len() < 2 {
                    bad = true;
                    break;
                }
                if u16::from_be_bytes([body[0], body[1]]) == ack.packet {
                    bad = true;
                    break;
                }
            }
            if ack.kind == AckKind::PubComp && first >> 4 == 3 {
                if (first >> 1) & 3 != 2 || body.len() < 2 {
                    bad = true;
                    break;
                }
                let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
                let Some(id_bytes) = body.get(2 + topic_len..4 + topic_len) else {
                    bad = true;
                    break;
                };
                if u16::from_be_bytes([id_bytes[0], id_bytes[1]]) == ack.packet {
                    bad = true;
                    break;
                }
            }
            offset += total;
        }
        if bad {
            return self.bad_input();
        }
        Ok(true)
    }

    /// Return one fully encoded write only after its attempt is durable.
    pub(crate) fn next_write(&mut self, generation: u64) -> Result<Option<WireWrite>, WireError> {
        self.require_generation(generation)?;
        if self.phase != Phase::Connected {
            return Err(WireError::State);
        }
        // A foreign read issued before this write might already have consumed
        // a peer response. It must complete and be reconciled first.
        if self.write.is_some() || self.read.is_some() {
            return Ok(None);
        }
        let next_ack = self.store.state()?.next_inbound_ack()?;
        if let Some(ack) = next_ack
            && !self.inbound_ack_is_ordered(ack)?
        {
            return Ok(None);
        }
        let state = self.store.state()?;
        let (packet, record) = if let Some(ack) = next_ack {
            let simple = SimpleAck {
                packet_id: ack.packet,
                reason_code: ack.reason,
                properties: Properties::new(),
            };
            match ack.kind {
                AckKind::PubRec => (
                    Packet::PubRec(simple),
                    Record::BeginPubRec { packet: ack.packet },
                ),
                AckKind::PubComp => (
                    Packet::PubComp(simple),
                    Record::BeginPubComp { packet: ack.packet },
                ),
            }
        } else if !self.input.is_empty() || !self.deferred.is_empty() {
            // Buffered peer ACKs must be reconciled before authorizing any
            // new outbound publish or PUBREL. Inbound ACKs may progress.
            return Ok(None);
        } else if let Some(next) = state.next_outbound()? {
            match next {
                NextOutbound::Publish { packet, dup } => {
                    let (topic, payload) = state.outbound_content(packet)?;
                    (
                        Packet::Publish(PublishPacket {
                            dup,
                            qos: QoS::ExactlyOnce,
                            retain: false,
                            topic: topic.to_owned(),
                            packet_id: Some(packet),
                            payload: payload.to_vec().into(),
                            properties: Properties::new(),
                        }),
                        Record::BeginPublish { packet },
                    )
                }
                NextOutbound::PubRel { packet } => (
                    Packet::PubRel(SimpleAck::success(packet)),
                    Record::BeginPubRel { packet },
                ),
            }
        } else {
            return Ok(None);
        };
        let bytes = packet
            .encode(self.version)
            .map_err(|_| WireError::Wire)?
            .to_vec();
        if bytes.len() > MAX_WIRE {
            return Err(WireError::Capacity);
        }
        let id = token()?;
        self.commit(record)?;
        self.write = Some((id, WriteType::Exchange));
        Ok(Some(WireWrite { id, bytes }))
    }

    pub(crate) fn complete_write(
        &mut self,
        generation: u64,
        id: u64,
        accepted: bool,
    ) -> Result<bool, WireError> {
        self.require_generation(generation)?;
        let (expected, kind) = self.write.ok_or(WireError::State)?;
        if id != expected {
            return Err(WireError::State);
        }
        self.write = None;
        if self.phase == Phase::Retiring {
            return Ok(false);
        }
        if !accepted {
            self.begin_retirement(generation)?;
            return Ok(false);
        }
        match kind {
            WriteType::Connect if self.phase == Phase::WritingConnect => {
                self.phase = Phase::AwaitConnack;
            }
            WriteType::Exchange if self.phase == Phase::Connected => {
                if let Err(error) = self.commit(Record::CompleteWrite) {
                    if matches!(error, WireError::Capacity | WireError::Model(_)) {
                        // The failed record did not touch disk. Retire while
                        // still connected, consuming the reserved boundary;
                        // otherwise active_write would strand cleanup.
                        self.begin_retirement(generation)?;
                    }
                    return Err(error);
                }
            }
            _ => return Err(WireError::State),
        }
        Ok(true)
    }

    /// Fence immediately, before the caller closes and joins all foreign I/O.
    /// Late/buffered input is durably reported as uncertain, never discarded
    /// as if it were reconciled. This does not itself close the old socket.
    pub(crate) fn begin_retirement(&mut self, generation: u64) -> Result<(), WireError> {
        self.require_generation(generation)?;
        // A failed retirement record (for example journal backpressure) leaves
        // the phase fenced but the model still active: the caller may retry the
        // commit, but can never detach early.
        if self.phase == Phase::Retiring && self.store.state()?.is_detached() {
            return Ok(());
        }
        let uncertain = self.read.is_some() || !self.input.is_empty() || !self.deferred.is_empty();
        self.phase = Phase::Retiring;
        self.commit(if uncertain {
            Record::MarkInputUncertain
        } else {
            Record::Retire
        })?;
        self.input.clear();
        self.deferred.clear();
        self.deferred_bytes = 0;
        Ok(())
    }

    fn mark_input_uncertain(&mut self) -> Result<(), WireError> {
        self.phase = Phase::Retiring;
        self.commit(Record::MarkInputUncertain)?;
        self.input.clear();
        self.deferred.clear();
        self.deferred_bytes = 0;
        Ok(())
    }

    /// Caller asserts close-and-join; registered operations must also finish.
    /// The durable retirement record must have been committed, otherwise the
    /// owner would detach its transport while the journal still holds an
    /// active connection and an unresolved active write.
    pub(crate) fn acknowledge_retired(&mut self, generation: u64) -> Result<(), WireError> {
        self.require_generation(generation)?;
        if self.phase != Phase::Retiring || self.read.is_some() || self.write.is_some() {
            return Err(WireError::State);
        }
        if !self.store.state()?.is_detached() {
            return Err(WireError::State);
        }
        self.input.clear();
        self.deferred.clear();
        self.deferred_bytes = 0;
        self.phase = Phase::Detached;
        self.generation = None;
        Ok(())
    }

    fn finish_input_if_drained(&mut self) -> Result<(), WireError> {
        if self.read.is_none()
            && self.input.is_empty()
            && self.deferred.is_empty()
            && self.store.state()?.input_pending()
        {
            self.commit(Record::EndInput)?;
        }
        Ok(())
    }

    fn bad_input<T>(&mut self) -> Result<T, WireError> {
        self.mark_input_uncertain()?;
        Err(WireError::Wire)
    }

    fn buffer_is_full(&self) -> bool {
        self.input.len() >= MAX_WIRE
    }

    fn publish_record(&self, publish: &DeferredPublish) -> Result<Record, WireError> {
        let delivery = self.store.state()?.incoming_delivery_id(publish.packet)?;
        Ok(Record::InboundPublish {
            packet: publish.packet,
            delivery,
            topic: publish.topic.clone(),
            payload: publish.payload.clone(),
        })
    }

    fn defer_publish(&mut self, publish: DeferredPublish) -> Result<(), WireError> {
        if self.deferred.len() >= self.max_deferred
            || self
                .deferred_bytes
                .checked_add(publish.wire_len)
                .is_none_or(|n| n > MAX_STAGED_BYTES)
        {
            // A compliant peer can outrun application acknowledgement. The
            // staging policy is bounded, so excess fails closed with a durable
            // input-loss report instead of silently dropping a packet; callers
            // apply backpressure by not reading beyond `input_remaining`.
            self.mark_input_uncertain()?;
            return Err(WireError::Capacity);
        }
        self.deferred_bytes += publish.wire_len;
        self.deferred.push_back(publish);
        Ok(())
    }

    /// Drop staged frames that merely retransmit an exchange the model already
    /// tracks: the peer data is retained elsewhere, and keeping them would let
    /// a fresh admission FIFO block the acknowledgement that releases that
    /// exchange. Returns true when the packet still has a non-redundant staged
    /// copy, which must be admitted before the peer may be answered.
    fn discard_redundant_staged(&mut self, packet: u16) -> Result<bool, WireError> {
        if !self.deferred.iter().any(|entry| entry.packet == packet) {
            return Ok(false);
        }
        let redundant = {
            let state = self.store.state()?;
            self.deferred
                .iter()
                .enumerate()
                .filter(|(_, entry)| {
                    entry.packet == packet
                        && state.holds_unreleased(packet)
                        && state.staged_copy_is_redundant(packet, &entry.topic, &entry.payload)
                })
                .map(|(index, _)| index)
                .collect::<Vec<_>>()
        };
        if redundant.is_empty() {
            return Ok(true);
        }
        let mut kept = VecDeque::new();
        let mut bytes = 0usize;
        for (index, entry) in std::mem::take(&mut self.deferred).into_iter().enumerate() {
            if redundant.contains(&index) {
                continue;
            }
            bytes += entry.wire_len;
            kept.push_back(entry);
        }
        self.deferred = kept;
        self.deferred_bytes = bytes;
        Ok(self.deferred.iter().any(|entry| entry.packet == packet))
    }

    fn try_deferred(&mut self) -> Result<bool, WireError> {
        let Some(publish) = self.deferred.front() else {
            return Ok(false);
        };
        let record = self.publish_record(publish)?;
        match self.store.state()?.prepare(&record) {
            Ok(_) => {}
            Err(ModelError::Capacity) => return Ok(false),
            Err(_) => return self.bad_input(),
        }
        match self.commit(record) {
            Ok(()) => {}
            Err(WireError::Model(_)) => return self.bad_input(),
            Err(WireError::Capacity) => {
                self.mark_input_uncertain()?;
                return Err(WireError::Capacity);
            }
            Err(error) => return Err(error),
        }
        let publish = self.deferred.pop_front().ok_or(WireError::State)?;
        self.deferred_bytes -= publish.wire_len;
        self.finish_input_if_drained()?;
        Ok(true)
    }

    fn accept_or_defer_publish(&mut self, publish: DeferredPublish) -> Result<(), WireError> {
        let (held, redundant) = {
            let state = self.store.state()?;
            // Only an exchange still awaiting PUBREL can make an arriving copy
            // a retransmission. After PUBREL the identifier is released, so the
            // peer may reuse it for a genuinely new message that must take the
            // normal admission path and get a fresh delivery identifier.
            let held = state.holds_unreleased(publish.packet);
            let redundant = held
                && state.staged_copy_is_redundant(publish.packet, &publish.topic, &publish.payload);
            (held, redundant)
        };
        if held && !redundant {
            // A copy that disagrees with the tracked exchange can never be
            // valid, whatever the staging order, and must not consume capacity.
            return self.bad_input();
        }
        if !redundant {
            let max_bytes = self.store.config()?.max_bytes;
            let fits_empty_budget = publish
                .topic
                .len()
                .checked_add(publish.payload.len())
                .is_some_and(|bytes| bytes <= max_bytes);
            if !fits_empty_budget {
                // No amount of ACK or deferred draining can make this fit.
                self.mark_input_uncertain()?;
                return Err(WireError::Capacity);
            }
            if !self.deferred.is_empty() {
                return self.defer_publish(publish);
            }
        }
        let record = self.publish_record(&publish)?;
        match self.store.state()?.prepare(&record) {
            Ok(_) => {}
            Err(ModelError::Capacity) => return self.defer_publish(publish),
            Err(_) => return self.bad_input(),
        }
        match self.commit(record) {
            Ok(()) => {}
            Err(WireError::Model(_)) => return self.bad_input(),
            Err(WireError::Capacity) => {
                self.mark_input_uncertain()?;
                return Err(WireError::Capacity);
            }
            Err(error) => return Err(error),
        }
        self.finish_input_if_drained()?;
        Ok(())
    }

    /// Process one complete packet. A pending write delays packet processing,
    /// leaving bytes bounded in memory until its completion is reported.
    pub(crate) fn poll(&mut self, generation: u64) -> Result<Option<WireEvent>, WireError> {
        self.require_generation(generation)?;
        if self.phase == Phase::Retiring {
            return Err(WireError::State);
        }
        if self.write.is_some() {
            return Ok(None);
        }
        if self.phase == Phase::Connected {
            if self.store.state()?.next_inbound_ack()?.is_some() {
                return Ok(None);
            }
            if self.try_deferred()? {
                return Ok(Some(WireEvent::Progress));
            }
        }
        if self.input.is_empty() {
            return Ok(None);
        }
        let Some((remaining, length_bytes)) = (match peek_varint(&self.input[1..]) {
            Ok(value) => value,
            Err(_) => return self.bad_input(),
        }) else {
            if self.buffer_is_full() {
                // An incomplete remaining length at a full buffer can never be
                // satisfied; fail closed instead of reporting no progress.
                return self.bad_input();
            }
            return Ok(None);
        };
        if length_bytes > 1 && remaining < (1 << (7 * (length_bytes - 1))) {
            return self.bad_input();
        }
        let header = 1 + length_bytes;
        let total = header + remaining as usize;
        if total > MAX_WIRE {
            return self.bad_input();
        }
        if self.input.len() < total {
            return Ok(None);
        }
        let packet_type = self.input[0] >> 4;
        let body = &self.input[header..total];
        // A PUBREL whose staged duplicate still has to be admitted must not be
        // answered as an unknown packet ID. Evaluated below, after the body
        // borrow ends, because reconciling staging mutates the driver.
        let staged_pubrel = if packet_type == 6 && body.len() >= 2 {
            Some(u16::from_be_bytes([body[0], body[1]]))
        } else {
            None
        };
        if self.phase == Phase::AwaitConnack {
            if self.input[0] != 0x20 || body.first().is_none_or(|flags| flags & 0xfe != 0) {
                return self.bad_input();
            }
            let exact = if self.version.is_v5() && body.len() >= 3 {
                matches!(peek_varint(&body[2..]), Ok(Some((length, 1))) if (length == 0 || (length == 5 && body.get(3) == Some(&0x11))) && 3 + length as usize == body.len())
            } else {
                !self.version.is_v5() && body.len() == 2
            };
            if !exact {
                return self.bad_input();
            }
        } else if self.phase == Phase::Connected {
            if packet_type == 3 && self.version.is_v5() {
                if body.len() < 2 {
                    return self.bad_input();
                }
                let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
                if body.get(2 + topic_len + 2) != Some(&0) {
                    return self.bad_input();
                }
            }
            if matches!(packet_type, 5..=7) {
                let exact = if self.version.is_v5() {
                    body.len() == 2 || body.len() == 3 || (body.len() == 4 && body[3] == 0)
                } else {
                    body.len() == 2
                };
                if !exact {
                    return self.bad_input();
                }
            }
        } else {
            return Err(WireError::State);
        }
        if let Some(id) = staged_pubrel
            && self.discard_redundant_staged(id)?
        {
            return Ok(None);
        }
        let packet = match Packet::decode_with_limit(&mut self.input, self.version, MAX_WIRE) {
            Ok(Some(packet)) => packet,
            _ => return self.bad_input(),
        };
        if self.phase == Phase::AwaitConnack {
            let Packet::ConnAck(ack) = packet else {
                return self.bad_input();
            };
            if ack.reason_code.0 != 0 {
                return self.bad_input();
            }
            let expiry = match ack.properties.0.as_slice() {
                [] => None,
                [Property::SessionExpiryInterval(value)] if self.version.is_v5() => Some(*value),
                _ => return self.bad_input(),
            };
            match self.commit(Record::Connack {
                present: ack.session_present,
                expiry_override: expiry,
            }) {
                Ok(()) => {}
                Err(WireError::Model(_)) => return self.bad_input(),
                Err(WireError::Capacity) => {
                    self.mark_input_uncertain()?;
                    return Err(WireError::Capacity);
                }
                Err(error) => return Err(error),
            }
            if self.store.state()?.is_fenced() {
                self.phase = Phase::Retiring;
                return Ok(Some(WireEvent::SessionLost));
            }
            self.phase = Phase::Connected;
            self.finish_input_if_drained()?;
            return Ok(Some(WireEvent::Connected {
                session_present: ack.session_present,
            }));
        }
        let record = match packet {
            Packet::Publish(p)
                if p.qos == QoS::ExactlyOnce && !p.retain && p.properties.0.is_empty() =>
            {
                let Some(id) = p.packet_id else {
                    return self.bad_input();
                };
                self.accept_or_defer_publish(DeferredPublish {
                    packet: id,
                    topic: p.topic,
                    payload: p.payload.to_vec(),
                    wire_len: total,
                })?;
                return Ok(Some(WireEvent::Progress));
            }
            Packet::PubRec(a) if a.properties.0.is_empty() => Record::PubRec {
                packet: a.packet_id,
                reason: a.reason_code,
            },
            Packet::PubRel(a) if a.properties.0.is_empty() => Record::InboundPubRel {
                packet: a.packet_id,
                reason: a.reason_code,
            },
            Packet::PubComp(a) if a.properties.0.is_empty() => Record::PubComp {
                packet: a.packet_id,
                reason: a.reason_code,
            },
            _ => return self.bad_input(),
        };
        match self.commit(record) {
            Ok(()) => {}
            Err(WireError::Model(_)) => return self.bad_input(),
            Err(WireError::Capacity) => {
                self.mark_input_uncertain()?;
                return Err(WireError::Capacity);
            }
            Err(error) => return Err(error),
        }
        self.finish_input_if_drained()?;
        Ok(Some(WireEvent::Progress))
    }

    pub(crate) fn can_close(&self) -> bool {
        self.owner_pid == std::process::id()
            && self.phase == Phase::Detached
            && self.generation.is_none()
            && self.read.is_none()
            && self.write.is_none()
    }

    pub(crate) fn state(
        &self,
    ) -> Result<&crate::foreign_qos2_durable_model::DurableModel, WireError> {
        Ok(self.store.state()?)
    }
    pub(crate) fn acknowledge_delivery(&mut self, delivery: u64) -> Result<(), WireError> {
        self.commit(Record::AckDelivery { delivery })?;
        Ok(())
    }
    pub(crate) fn acknowledge_outcome(&mut self, operation: u64) -> Result<(), WireError> {
        self.commit(Record::AckOutcome { operation })?;
        Ok(())
    }
    pub(crate) fn acknowledge_uncertain_input(&mut self) -> Result<(), WireError> {
        if self.phase != Phase::Detached {
            return Err(WireError::State);
        }
        self.commit(Record::AckInputUncertain)?;
        Ok(())
    }
    pub(crate) fn fence_session(&mut self) -> Result<(), WireError> {
        if self.phase != Phase::Detached {
            return Err(WireError::State);
        }
        self.commit(Record::FenceSession)
    }
    pub(crate) fn abandon_outbound(&mut self, packet: u16) -> Result<(), WireError> {
        if self.phase != Phase::Detached {
            return Err(WireError::State);
        }
        self.commit(Record::AbandonOutbound { packet })
    }
    pub(crate) fn recover_held(&mut self, packet: u16) -> Result<(), WireError> {
        if self.phase != Phase::Detached {
            return Err(WireError::State);
        }
        self.commit(Record::RecoverHeld { packet })
    }
    pub(crate) fn reset_uncertain(&mut self) -> Result<(), WireError> {
        if self.phase != Phase::Detached {
            return Err(WireError::State);
        }
        self.commit(Record::Reset)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        foreign_qos2_durable_model::Outcome,
        foreign_qos2_durable_store::{Config, QuiescedForeignIo},
        foreign_qos2_journal::{JournalError, RevalidatedStorage},
    };
    use mqtt_proto::connect::{ConnAckPacket, ConnectReasonCode};
    use std::{
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
    };
    static N: AtomicU64 = AtomicU64::new(0);
    struct Dir(PathBuf);
    impl Dir {
        fn new() -> Self {
            let p = std::env::temp_dir().join(format!(
                "stem-durable-wire-{}-{}",
                std::process::id(),
                N.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir(&p).unwrap();
            Self(p)
        }
        fn file(&self) -> PathBuf {
            self.0.join("journal")
        }
    }
    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    fn config(version: Version) -> Config {
        Config {
            version,
            client_id: if version == Version::V5 {
                "durable-v5"
            } else {
                "durable-v311"
            }
            .into(),
            peer_label: "peer-assertion".into(),
            max_in_flight: 8,
            max_bytes: MAX_WIRE,
        }
    }
    fn create(dir: &Dir, version: Version) -> DurableWire {
        DurableWire::new(DurableStore::create_new(&dir.file(), config(version)).unwrap()).unwrap()
    }
    fn recover(dir: &Dir, version: Version) -> DurableWire {
        // A concurrently forked test child can duplicate the journal
        // descriptor; `flock` persists until it execs, so an immediate reopen
        // may legitimately observe `Locked`.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let result = DurableStore::recover(
                &dir.file(),
                &config(version),
                RevalidatedStorage::caller_attests_remediated(),
                QuiescedForeignIo::caller_attests_quiesced(),
            );
            match result {
                Err(StoreError::Journal(JournalError::Locked))
                    if std::time::Instant::now() < deadline =>
                {
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
                Err(StoreError::Journal(JournalError::Locked)) => {
                    use std::os::unix::fs::MetadataExt;
                    let inode = std::fs::metadata(dir.file())
                        .map(|m| m.ino())
                        .unwrap_or_default();
                    let locks = std::fs::read_to_string("/proc/locks").unwrap_or_default();
                    eprintln!("unexpected journal lock for inode {inode}; /proc/locks:\n{locks}");
                    panic!("journal stayed locked past the deadline");
                }
                other => break DurableWire::new(other.unwrap()).unwrap(),
            }
        }
    }
    fn feed(w: &mut DurableWire, generation: u64, packet: Packet) -> WireEvent {
        let bytes = packet.encode(w.version).unwrap();
        let id = w.begin_read(generation).unwrap();
        w.complete_read(generation, id, &bytes).unwrap();
        w.poll(generation).unwrap().unwrap()
    }
    fn connect(w: &mut DurableWire, present: bool) -> u64 {
        let expiry = w.version.is_v5().then_some(u32::MAX);
        let (generation, write) = w.start_connect(false, expiry).unwrap();
        assert_eq!(write.bytes[0], 0x10);
        w.complete_write(generation, write.id, true).unwrap();
        let ack = Packet::ConnAck(ConnAckPacket {
            session_present: present,
            reason_code: ConnectReasonCode(0),
            properties: Properties::new(),
        });
        assert!(
            matches!(feed(w, generation, ack), WireEvent::Connected { session_present } if session_present == present)
        );
        generation
    }
    fn decode(bytes: &[u8], version: MqttVersion) -> Packet {
        Packet::decode_with_limit(&mut BytesMut::from(bytes), version, MAX_WIRE)
            .unwrap()
            .unwrap()
    }

    fn publish_and_crash_after_pubrec(w: &mut DurableWire, generation: u64) {
        let w = &mut *w;
        w.publish(generation, 1, "sensor".into(), b"on".to_vec())
            .unwrap();
        let first = w.next_write(generation).unwrap().unwrap();
        assert!(
            matches!(decode(&first.bytes, w.version), Packet::Publish(p) if !p.dup && p.packet_id == Some(1))
        );
        w.complete_write(generation, first.id, true).unwrap();
        assert!(matches!(
            feed(w, generation, Packet::PubRec(SimpleAck::success(1))),
            WireEvent::Progress
        ));
    }

    #[test]
    fn wire_replays_publish_and_pubrel_after_restart_and_persists_outcome() {
        for version in [Version::V311, Version::V5] {
            let dir = Dir::new();
            let mut w = create(&dir, version);
            let generation = connect(&mut w, false);
            if version == Version::V5 {
                // Only an observed PUBREC makes the retransmission
                // unambiguous; the PUBLISH itself was already settled.
                publish_and_crash_after_pubrec(&mut w, generation);
            } else {
                w.publish(generation, 1, "sensor".into(), b"on".to_vec())
                    .unwrap();
                let first = w.next_write(generation).unwrap().unwrap();
                assert!(
                    matches!(decode(&first.bytes, w.version), Packet::Publish(p) if !p.dup && p.packet_id == Some(1))
                );
            }
            // Bytes may have escaped before any completion notification.
            drop(w);
            let mut w = recover(&dir, version);
            let generation = connect(&mut w, true);
            if version == Version::V311 {
                let retry = w.next_write(generation).unwrap().unwrap();
                assert!(
                    matches!(decode(&retry.bytes, w.version), Packet::Publish(p) if p.dup && p.packet_id == Some(1) && p.topic == "sensor" && p.payload.as_ref() == b"on")
                );
                w.complete_write(generation, retry.id, true).unwrap();
                assert!(matches!(
                    feed(&mut w, generation, Packet::PubRec(SimpleAck::success(1))),
                    WireEvent::Progress
                ));
            }
            let rel = w.next_write(generation).unwrap().unwrap();
            assert!(matches!(decode(&rel.bytes, w.version), Packet::PubRel(a) if a.packet_id == 1));
            drop(w);
            let mut w = recover(&dir, version);
            let generation = connect(&mut w, true);
            let rel = w.next_write(generation).unwrap().unwrap();
            assert!(matches!(decode(&rel.bytes, w.version), Packet::PubRel(a) if a.packet_id == 1));
            w.complete_write(generation, rel.id, true).unwrap();
            assert!(matches!(
                feed(&mut w, generation, Packet::PubComp(SimpleAck::success(1))),
                WireEvent::Progress
            ));
            assert_eq!(
                w.state().unwrap().outcomes().get(&1),
                Some(&Outcome::Published)
            );
            drop(w);
            let mut w = recover(&dir, version);
            assert_eq!(
                w.state().unwrap().outcomes().get(&1),
                Some(&Outcome::Published)
            );
            w.acknowledge_outcome(1).unwrap();
            drop(w);
            let w = recover(&dir, version);
            assert!(w.state().unwrap().outcomes().is_empty());
        }
    }

    #[test]
    fn inbound_delivery_requires_durable_explicit_application_ack() {
        for version in [Version::V311, Version::V5] {
            let dir = Dir::new();
            let mut w = create(&dir, version);
            let generation = connect(&mut w, false);
            let publish = Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::ExactlyOnce,
                retain: false,
                topic: "in".into(),
                packet_id: Some(5),
                payload: b"value".to_vec().into(),
                properties: Properties::new(),
            });
            assert!(matches!(
                feed(&mut w, generation, publish),
                WireEvent::Progress
            ));
            let rec = w.next_write(generation).unwrap().unwrap();
            assert!(matches!(decode(&rec.bytes, w.version), Packet::PubRec(a) if a.packet_id == 5));
            w.complete_write(generation, rec.id, true).unwrap();
            assert!(matches!(
                feed(&mut w, generation, Packet::PubRel(SimpleAck::success(5))),
                WireEvent::Progress
            ));
            assert_eq!(
                w.state().unwrap().deliveries().get(&1).unwrap().payload,
                b"value"
            );
            drop(w);
            let mut w = recover(&dir, version);
            assert_eq!(
                w.state().unwrap().deliveries().get(&1).unwrap().payload,
                b"value"
            );
            w.acknowledge_delivery(1).unwrap();
            drop(w);
            let w = recover(&dir, version);
            assert!(w.state().unwrap().deliveries().is_empty());
        }
    }

    #[test]
    fn inherited_owner_cannot_issue_foreign_io_tickets() {
        let dir = Dir::new();
        let mut w = create(&dir, Version::V311);
        let generation = connect(&mut w, false);
        let owner = w.owner_pid;
        w.owner_pid = owner.wrapping_add(1);
        assert!(matches!(w.begin_read(generation), Err(WireError::State)));
        assert!(matches!(w.next_write(generation), Err(WireError::State)));
        assert!(matches!(
            w.begin_retirement(generation),
            Err(WireError::State)
        ));
        w.owner_pid = owner;
        // PID simulation only; this does not exercise a real fork.
    }

    #[test]
    fn buffered_peer_events_are_applied_before_later_writes() {
        let dir = Dir::new();
        let mut w = create(&dir, Version::V5);
        let generation = connect(&mut w, false);
        for operation in [1, 2] {
            w.publish(generation, operation, "x".into(), vec![])
                .unwrap();
            let write = w.next_write(generation).unwrap().unwrap();
            w.complete_write(generation, write.id, true).unwrap();
        }
        let mut bytes = Packet::PubRec(SimpleAck::success(1))
            .encode(w.version)
            .unwrap()
            .to_vec();
        bytes.extend_from_slice(
            &Packet::PubRec(SimpleAck {
                packet_id: 2,
                reason_code: 0x87,
                properties: Properties::new(),
            })
            .encode(w.version)
            .unwrap(),
        );
        let read = w.begin_read(generation).unwrap();
        w.complete_read(generation, read, &bytes).unwrap();
        assert!(matches!(
            w.poll(generation).unwrap(),
            Some(WireEvent::Progress)
        ));
        assert!(w.next_write(generation).unwrap().is_none());
        assert!(matches!(
            w.poll(generation).unwrap(),
            Some(WireEvent::Progress)
        ));
        assert_eq!(
            w.state().unwrap().outcomes().get(&2),
            Some(&Outcome::Rejected { reason: 0x87 })
        );
        let rel = w.next_write(generation).unwrap().unwrap();
        assert!(matches!(decode(&rel.bytes, w.version), Packet::PubRel(a) if a.packet_id == 1));
    }

    fn incoming_publish(id: u16) -> Packet {
        Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::ExactlyOnce,
            retain: false,
            topic: "in".into(),
            packet_id: Some(id),
            payload: vec![id as u8].into(),
            properties: Properties::new(),
        })
    }

    #[test]
    fn coalesced_publishes_progress_with_one_inbound_slot() {
        for version in [Version::V311, Version::V5] {
            let dir = Dir::new();
            let mut cfg = config(version);
            cfg.max_in_flight = 1;
            let mut w =
                DurableWire::new(DurableStore::create_new(&dir.file(), cfg).unwrap()).unwrap();
            let (generation, connect) = w
                .start_connect(false, w.version.is_v5().then_some(u32::MAX))
                .unwrap();
            let Packet::Connect(packet) = decode(&connect.bytes, w.version) else {
                panic!("expected CONNECT")
            };
            assert_eq!(
                packet
                    .properties
                    .0
                    .iter()
                    .filter(|p| matches!(p, Property::ReceiveMaximum(1)))
                    .count(),
                usize::from(version == Version::V5)
            );
            // MQTT 5 peers are asked for frames the bounded staging and raw
            // input budgets can always assemble.
            assert_eq!(
                packet
                    .properties
                    .0
                    .iter()
                    .filter(|p| matches!(p, Property::MaximumPacketSize(262_144)))
                    .count(),
                usize::from(version == Version::V5)
            );
            w.complete_write(generation, connect.id, true).unwrap();
            assert!(matches!(
                feed(
                    &mut w,
                    generation,
                    Packet::ConnAck(ConnAckPacket {
                        session_present: false,
                        reason_code: ConnectReasonCode(0),
                        properties: Properties::new()
                    })
                ),
                WireEvent::Connected { .. }
            ));
            let mut bytes = incoming_publish(1).encode(w.version).unwrap().to_vec();
            bytes.extend_from_slice(&incoming_publish(2).encode(w.version).unwrap());
            let read = w.begin_read(generation).unwrap();
            w.complete_read(generation, read, &bytes).unwrap();
            assert!(matches!(
                w.poll(generation).unwrap(),
                Some(WireEvent::Progress)
            ));
            let rec1 = w.next_write(generation).unwrap().unwrap();
            assert!(
                matches!(decode(&rec1.bytes, w.version), Packet::PubRec(a) if a.packet_id == 1)
            );
            w.complete_write(generation, rec1.id, true).unwrap();
            assert!(matches!(
                w.poll(generation).unwrap(),
                Some(WireEvent::Progress)
            ));
            assert_eq!(w.deferred.len(), 1);
            assert!(w.state().unwrap().input_pending());
            assert!(matches!(
                feed(&mut w, generation, Packet::PubRel(SimpleAck::success(1))),
                WireEvent::Progress
            ));
            let comp1 = w.next_write(generation).unwrap().unwrap();
            assert!(
                matches!(decode(&comp1.bytes, w.version), Packet::PubComp(a) if a.packet_id == 1)
            );
            w.complete_write(generation, comp1.id, true).unwrap();
            assert_eq!(
                w.state().unwrap().deliveries().get(&1).unwrap().payload,
                vec![1]
            );
            assert!(w.poll(generation).unwrap().is_none()); // app ACK frees retention budget
            w.acknowledge_delivery(1).unwrap();
            assert!(matches!(
                w.poll(generation).unwrap(),
                Some(WireEvent::Progress)
            ));
            assert!(w.deferred.is_empty());
            let rec2 = w.next_write(generation).unwrap().unwrap();
            assert!(
                matches!(decode(&rec2.bytes, w.version), Packet::PubRec(a) if a.packet_id == 2)
            );
            w.complete_write(generation, rec2.id, true).unwrap();
            assert!(matches!(
                feed(&mut w, generation, Packet::PubRel(SimpleAck::success(2))),
                WireEvent::Progress
            ));
            let comp2 = w.next_write(generation).unwrap().unwrap();
            w.complete_write(generation, comp2.id, true).unwrap();
            assert_eq!(
                w.state().unwrap().deliveries().get(&2).unwrap().payload,
                vec![2]
            );
            assert!(!w.state().unwrap().is_fenced());
        }
    }

    #[test]
    fn buffered_ack_cannot_settle_an_unsent_outbound_publish() {
        let dir = Dir::new();
        let mut w = create(&dir, Version::V5);
        let generation = connect(&mut w, false);
        w.publish(generation, 1, "out".into(), vec![1]).unwrap();
        let read = w.begin_read(generation).unwrap();
        assert!(w.next_write(generation).unwrap().is_none());
        let forged = Packet::PubRec(SimpleAck::success(1))
            .encode(w.version)
            .unwrap();
        w.complete_read(generation, read, &forged).unwrap();
        assert!(w.next_write(generation).unwrap().is_none());
        assert!(matches!(w.poll(generation), Err(WireError::Wire)));
        assert!(w.state().unwrap().input_uncertain());
        assert!(w.state().unwrap().outcomes().is_empty());
    }

    #[test]
    fn full_raw_buffer_with_partial_frame_fences_instead_of_stalling() {
        for version in [Version::V311, Version::V5] {
            let dir = Dir::new();
            let mut w = create(&dir, version);
            let generation = connect(&mut w, false);
            // A pending inbound acknowledgement makes next_write run the
            // ordering scan over the bytes already consumed.
            assert!(matches!(
                feed(&mut w, generation, incoming_publish(1)),
                WireEvent::Progress
            ));
            // A complete frame the scan skips, then a truncated frame whose
            // declared body can never arrive, filling the raw budget exactly.
            let truncated = {
                let full = Packet::Publish(PublishPacket {
                    dup: false,
                    qos: QoS::ExactlyOnce,
                    retain: false,
                    topic: "in".into(),
                    packet_id: Some(3),
                    payload: vec![3u8; 4096].into(),
                    properties: Properties::new(),
                })
                .encode(w.version)
                .unwrap();
                full[..8].to_vec()
            };
            let target = MAX_WIRE - truncated.len();
            let mut payload = 0usize;
            let complete = loop {
                let encoded = Packet::Publish(PublishPacket {
                    dup: false,
                    qos: QoS::ExactlyOnce,
                    retain: false,
                    topic: "in".into(),
                    packet_id: Some(4),
                    payload: vec![4u8; payload].into(),
                    properties: Properties::new(),
                })
                .encode(w.version)
                .unwrap();
                let base = encoded.len() - payload;
                if base + payload == target {
                    break encoded;
                }
                payload = target - base;
            };
            let mut bytes = complete;
            bytes.extend_from_slice(&truncated);
            assert_eq!(bytes.len(), MAX_WIRE);
            let read = w.begin_read(generation).unwrap();
            w.complete_read(generation, read, &bytes).unwrap();
            assert_eq!(w.input_remaining(generation).unwrap(), 0);
            // Waiting for the missing body would stall every pending
            // acknowledgement forever, so the driver fails closed instead.
            assert!(matches!(w.next_write(generation), Err(WireError::Wire)));
            assert!(w.state().unwrap().input_uncertain());
            assert!(w.state().unwrap().is_fenced());
        }
    }

    #[test]
    fn staged_duplicate_never_blocks_the_acknowledgement_that_releases_it() {
        let dir = Dir::new();
        let mut cfg = config(Version::V311);
        cfg.max_in_flight = 2;
        let mut w = DurableWire::new(DurableStore::create_new(&dir.file(), cfg).unwrap()).unwrap();
        let generation = connect(&mut w, false);
        // Two held messages fill the retention budget, so later arrivals stage.
        for id in [5u16, 6] {
            assert!(matches!(
                feed(&mut w, generation, incoming_publish(id)),
                WireEvent::Progress
            ));
            let rec = w.next_write(generation).unwrap().unwrap();
            w.complete_write(generation, rec.id, true).unwrap();
        }
        assert!(matches!(
            feed(&mut w, generation, incoming_publish(7)),
            WireEvent::Progress
        ));
        assert_eq!(w.deferred.len(), 1);
        // A retransmission of an exchange we already hold stages as well.
        let duplicate = Packet::Publish(PublishPacket {
            dup: true,
            qos: QoS::ExactlyOnce,
            retain: false,
            topic: "in".into(),
            packet_id: Some(5),
            payload: vec![5u8].into(),
            properties: Properties::new(),
        });
        assert!(matches!(
            feed(&mut w, generation, duplicate),
            WireEvent::Progress
        ));
        // The tracked duplicate is validated against held state and admitted
        // through the deduplication path, so it spends no staging capacity.
        assert_eq!(w.deferred.len(), 1);
        let rec = w.next_write(generation).unwrap().unwrap();
        assert!(matches!(decode(&rec.bytes, w.version), Packet::PubRec(a) if a.packet_id == 5));
        w.complete_write(generation, rec.id, true).unwrap();
        // The PUBREL that releases packet 5 must not wait behind the staging.
        assert!(matches!(
            feed(&mut w, generation, Packet::PubRel(SimpleAck::success(5))),
            WireEvent::Progress
        ));
        let comp = w.next_write(generation).unwrap().unwrap();
        assert!(matches!(decode(&comp.bytes, w.version), Packet::PubComp(a) if a.packet_id == 5));
        w.complete_write(generation, comp.id, true).unwrap();
        let deliveries = w.state().unwrap().deliveries();
        assert_eq!(deliveries.len(), 1);
        let delivery = *deliveries.keys().next().unwrap();
        assert_eq!(deliveries[&delivery].payload, vec![5]);
        // The redundant staged copy is gone; the fresh message is still queued.
        assert_eq!(w.deferred.len(), 1);
        assert_eq!(w.deferred.front().unwrap().packet, 7);
        w.acknowledge_delivery(delivery).unwrap();
        assert!(matches!(
            w.poll(generation).unwrap(),
            Some(WireEvent::Progress)
        ));
        assert!(w.deferred.is_empty());
        assert_eq!(w.state().unwrap().held_inbound_packets(), vec![6, 7]);
    }

    /// The peer can legitimately reuse a packet identifier once it has sent
    /// PUBCOMP. If this process dies before recording that completion, the
    /// journal still holds a released exchange, and the reducer treats an
    /// arriving PUBLISH as a new message with a fresh delivery identifier. The
    /// wire must therefore not classify it as a mismatched duplicate.
    #[test]
    fn released_packet_id_may_be_reused_after_restart() {
        for version in [Version::V311, Version::V5] {
            let release_first = |dir: &Dir| {
                let mut w = create(dir, version);
                let generation = connect(&mut w, false);
                assert!(matches!(
                    feed(&mut w, generation, incoming_publish(5)),
                    WireEvent::Progress
                ));
                let rec = w.next_write(generation).unwrap().unwrap();
                w.complete_write(generation, rec.id, true).unwrap();
                assert!(matches!(
                    feed(&mut w, generation, Packet::PubRel(SimpleAck::success(5))),
                    WireEvent::Progress
                ));
                let comp = w.next_write(generation).unwrap().unwrap();
                assert!(matches!(
                    decode(&comp.bytes, w.version),
                    Packet::PubComp(a) if a.packet_id == 5
                ));
                // The peer receives PUBCOMP; completion is never recorded here.
                drop(w);
            };
            for (case, payload) in [("different", vec![0xABu8]), ("matching", vec![5u8])] {
                let dir = Dir::new();
                release_first(&dir);
                let mut w = recover(&dir, version);
                let generation = connect(&mut w, true);
                assert!(!w.state().unwrap().is_fenced(), "{case}: {version:?}");
                let reused = Packet::Publish(PublishPacket {
                    dup: false,
                    qos: QoS::ExactlyOnce,
                    retain: false,
                    topic: "in".into(),
                    packet_id: Some(5),
                    payload: payload.clone().into(),
                    properties: Properties::new(),
                });
                assert!(
                    matches!(feed(&mut w, generation, reused), WireEvent::Progress),
                    "{case}: a reused identifier must not be treated as a duplicate ({version:?})"
                );
                // It was admitted as a new held message, not deduplicated onto
                // the released exchange.
                assert_eq!(
                    w.state().unwrap().held_inbound_packets(),
                    vec![5],
                    "{case}: {version:?}"
                );
                let rec = w.next_write(generation).unwrap().unwrap();
                assert!(matches!(
                    decode(&rec.bytes, w.version),
                    Packet::PubRec(a) if a.packet_id == 5
                ));
                w.complete_write(generation, rec.id, true).unwrap();
                assert!(matches!(
                    feed(&mut w, generation, Packet::PubRel(SimpleAck::success(5))),
                    WireEvent::Progress
                ));
                let deliveries = w.state().unwrap().deliveries();
                assert_eq!(deliveries.len(), 2, "{case}: {version:?}");
                assert!(
                    deliveries.values().any(|d| d.payload == payload),
                    "{case}: the new message keeps its own delivery ({version:?})"
                );
            }

            // While the exchange is still held, a disagreeing copy remains a
            // protocol error.
            let dir = Dir::new();
            let mut w = create(&dir, version);
            let generation = connect(&mut w, false);
            assert!(matches!(
                feed(&mut w, generation, incoming_publish(5)),
                WireEvent::Progress
            ));
            // Answer the first copy so the acknowledgement queue is empty.
            let rec = w.next_write(generation).unwrap().unwrap();
            w.complete_write(generation, rec.id, true).unwrap();
            let mismatched = Packet::Publish(PublishPacket {
                dup: true,
                qos: QoS::ExactlyOnce,
                retain: false,
                topic: "in".into(),
                packet_id: Some(5),
                payload: vec![0xEE].into(),
                properties: Properties::new(),
            });
            let bytes = mismatched.encode(w.version).unwrap();
            let read = w.begin_read(generation).unwrap();
            w.complete_read(generation, read, &bytes).unwrap();
            assert!(matches!(w.poll(generation), Err(WireError::Wire)));
            assert!(w.state().unwrap().input_uncertain());
        }
    }

    #[test]
    fn incomplete_remaining_length_at_full_buffer_fences_instead_of_waiting() {
        for version in [Version::V311, Version::V5] {
            let dir = Dir::new();
            let mut w = create(&dir, version);
            let generation = connect(&mut w, false);
            // A pending inbound acknowledgement makes next_write scan the
            // already consumed bytes before it may emit anything.
            assert!(matches!(
                feed(&mut w, generation, incoming_publish(1)),
                WireEvent::Progress
            ));
            // One complete frame the scan skips, then a truncated length field
            // that no further byte can complete.
            let mut bytes = Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::ExactlyOnce,
                retain: false,
                topic: "in".into(),
                packet_id: Some(8),
                payload: vec![8u8; 32].into(),
                properties: Properties::new(),
            })
            .encode(w.version)
            .unwrap()
            .to_vec();
            bytes.extend(std::iter::repeat_n(0x00u8, MAX_WIRE - bytes.len() - 2));
            bytes.extend_from_slice(&[0x30, 0x80]);
            assert_eq!(bytes.len(), MAX_WIRE);

            // With one byte of room left the same prefix is merely incomplete:
            // the scan waits for more input instead of reporting an error.
            let read = w.begin_read(generation).unwrap();
            w.complete_read(generation, read, &bytes[..bytes.len() - 1])
                .unwrap();
            assert!(w.next_write(generation).unwrap().is_none());
            assert!(!w.state().unwrap().input_uncertain());

            let read = w.begin_read(generation).unwrap();
            w.complete_read(generation, read, &bytes[bytes.len() - 1..])
                .unwrap();
            assert_eq!(w.input_remaining(generation).unwrap(), 0);
            assert!(matches!(w.next_write(generation), Err(WireError::Wire)));
            assert!(w.state().unwrap().input_uncertain());
            assert!(w.state().unwrap().is_fenced());
        }
    }

    #[test]
    fn duplicate_copies_are_validated_before_they_spend_staging_capacity() {
        let dir = Dir::new();
        let mut cfg = config(Version::V311);
        cfg.max_in_flight = 1;
        let mut w = DurableWire::new(DurableStore::create_new(&dir.file(), cfg).unwrap()).unwrap();
        let generation = connect(&mut w, false);
        assert!(matches!(
            feed(&mut w, generation, incoming_publish(5)),
            WireEvent::Progress
        ));
        let rec = w.next_write(generation).unwrap().unwrap();
        w.complete_write(generation, rec.id, true).unwrap();
        // Retention is full, so a fresh message stages instead of being lost.
        assert!(matches!(
            feed(&mut w, generation, incoming_publish(6)),
            WireEvent::Progress
        ));
        assert_eq!(w.deferred.len(), 1);
        // A matching retransmission is deduplicated without touching staging.
        let matching = Packet::Publish(PublishPacket {
            dup: true,
            qos: QoS::ExactlyOnce,
            retain: false,
            topic: "in".into(),
            packet_id: Some(5),
            payload: vec![5u8].into(),
            properties: Properties::new(),
        });
        assert!(matches!(
            feed(&mut w, generation, matching),
            WireEvent::Progress
        ));
        assert_eq!(w.deferred.len(), 1);
        let rec = w.next_write(generation).unwrap().unwrap();
        assert!(matches!(decode(&rec.bytes, w.version), Packet::PubRec(a) if a.packet_id == 5));
        w.complete_write(generation, rec.id, true).unwrap();
        // A copy that disagrees with the tracked exchange can never be valid.
        let mismatched = Packet::Publish(PublishPacket {
            dup: true,
            qos: QoS::ExactlyOnce,
            retain: false,
            topic: "in".into(),
            packet_id: Some(5),
            payload: vec![0xEE].into(),
            properties: Properties::new(),
        });
        let bytes = mismatched.encode(w.version).unwrap();
        let read = w.begin_read(generation).unwrap();
        w.complete_read(generation, read, &bytes).unwrap();
        assert!(matches!(w.poll(generation), Err(WireError::Wire)));
        assert!(w.state().unwrap().input_uncertain());
    }

    #[test]
    fn staged_publish_and_raw_input_use_separate_budgets() {
        for version in [Version::V311, Version::V5] {
            let dir = Dir::new();
            let mut cfg = config(version);
            cfg.max_in_flight = 2;
            let mut w =
                DurableWire::new(DurableStore::create_new(&dir.file(), cfg).unwrap()).unwrap();
            let generation = connect(&mut w, false);

            // Two completed exchanges keep their retained deliveries until
            // the application acknowledges them, so the model cannot admit
            // more inbound messages in the meantime.
            for id in 1..=2u16 {
                assert!(matches!(
                    feed(&mut w, generation, incoming_publish(id)),
                    WireEvent::Progress
                ));
                let rec = w.next_write(generation).unwrap().unwrap();
                w.complete_write(generation, rec.id, true).unwrap();
                assert!(matches!(
                    feed(&mut w, generation, Packet::PubRel(SimpleAck::success(id))),
                    WireEvent::Progress
                ));
                let comp = w.next_write(generation).unwrap().unwrap();
                w.complete_write(generation, comp.id, true).unwrap();
            }
            assert_eq!(w.state().unwrap().deliveries().len(), 2);

            // A single packet larger than the old 128 KiB staging share is a
            // compliant frame; it must be staged, not treated as bad input.
            let large = Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::ExactlyOnce,
                retain: false,
                topic: "in".into(),
                packet_id: Some(3),
                payload: vec![9u8; 160 * 1024].into(),
                properties: Properties::new(),
            });
            assert!(matches!(
                feed(&mut w, generation, large),
                WireEvent::Progress
            ));
            assert_eq!(w.deferred.len(), 1);
            assert!(!w.state().unwrap().input_uncertain());

            // Staged bytes no longer shrink the raw read budget, so a valid
            // frame can always be assembled instead of stalling half read.
            assert_eq!(w.input_remaining(generation).unwrap(), MAX_WIRE);
            let staged = incoming_publish(4).encode(w.version).unwrap().to_vec();
            let split = staged.len() / 2;
            let read = w.begin_read(generation).unwrap();
            w.complete_read(generation, read, &staged[..split]).unwrap();
            assert_eq!(
                w.input_remaining(generation).unwrap(),
                MAX_WIRE - split,
                "staged frames must not consume the raw input budget"
            );
            let read = w.begin_read(generation).unwrap();
            w.complete_read(generation, read, &staged[split..]).unwrap();
            assert!(matches!(
                w.poll(generation).unwrap(),
                Some(WireEvent::Progress)
            ));
            assert_eq!(w.deferred.len(), 2);

            // Draining the retained deliveries admits both staged frames in
            // arrival order, still with one acknowledgement each.
            w.acknowledge_delivery(1).unwrap();
            assert!(matches!(
                w.poll(generation).unwrap(),
                Some(WireEvent::Progress)
            ));
            let rec3 = w.next_write(generation).unwrap().unwrap();
            assert!(
                matches!(decode(&rec3.bytes, w.version), Packet::PubRec(a) if a.packet_id == 3)
            );
            w.complete_write(generation, rec3.id, true).unwrap();
            assert_eq!(w.deferred.len(), 1, "retention is still full for packet 4");
            w.acknowledge_delivery(2).unwrap();
            assert!(matches!(
                w.poll(generation).unwrap(),
                Some(WireEvent::Progress)
            ));
            let rec4 = w.next_write(generation).unwrap().unwrap();
            assert!(
                matches!(decode(&rec4.bytes, w.version), Packet::PubRec(a) if a.packet_id == 4)
            );
            w.complete_write(generation, rec4.id, true).unwrap();
            assert!(w.deferred.is_empty());
            assert!(!w.state().unwrap().is_fenced());
        }
    }

    #[test]
    fn oversized_frame_still_fails_closed_instead_of_stalling() {
        let dir = Dir::new();
        let mut w = create(&dir, Version::V311);
        let generation = connect(&mut w, false);
        let mut header = vec![0x34];
        // Declare a body far beyond any assembler budget.
        let mut remaining = (MAX_WIRE + 4096) as u32;
        loop {
            let mut byte = (remaining & 0x7f) as u8;
            remaining >>= 7;
            if remaining != 0 {
                byte |= 0x80;
            }
            header.push(byte);
            if remaining == 0 {
                break;
            }
        }
        let read = w.begin_read(generation).unwrap();
        w.complete_read(generation, read, &header).unwrap();
        assert!(matches!(w.poll(generation), Err(WireError::Wire)));
        assert!(w.state().unwrap().input_uncertain());
    }

    /// An MQTT 5 peer may terminate a written PUBLISH with a negative PUBREC and
    /// then discard the exchange. When no read was registered the driver cannot
    /// distinguish that from a lost successful acknowledgement, and a resumed
    /// session does not prove the peer retained a rejected exchange. The
    /// generation is therefore fenced: the PUBLISH is never retransmitted, even
    /// if the peer would now accept it, and the application must report the
    /// unknown effect explicitly before it resets.
    #[test]
    fn unobserved_negative_pubrec_is_fenced_and_never_retransmitted() {
        let dir = Dir::new();
        let mut w = create(&dir, Version::V5);
        let generation = connect(&mut w, false);
        w.publish(generation, 1, "out".into(), b"v".to_vec())
            .unwrap();
        let publish = w.next_write(generation).unwrap().unwrap();
        assert!(matches!(
            decode(&publish.bytes, w.version),
            Packet::Publish(p) if !p.dup && p.packet_id == Some(1)
        ));
        // The peer rejected this PUBLISH with 0x87 and its answer was never
        // read. Bytes may also have escaped before any completion notification.
        drop(w);

        let mut w = recover(&dir, Version::V5);
        let state = w.state().unwrap();
        assert!(state.is_fenced());
        assert!(!state.input_pending());
        assert_eq!(state.unsettled_outbound(), vec![(1, 1)]);
        // A peer that would accept a retransmission must still not receive one:
        // the fenced owner refuses to start any session until it is resolved.
        assert!(matches!(
            w.start_connect(false, Some(u32::MAX)),
            Err(WireError::Model(ModelError::State))
        ));
        w.abandon_outbound(1).unwrap();
        assert_eq!(
            w.state().unwrap().outcomes().get(&1),
            Some(&Outcome::UnknownEffect {
                reason: None,
                may_have_been_sent: true
            })
        );
        // Until the peer confirms a fresh session the identifier stays
        // quarantined, so it cannot be handed to a new exchange.
        assert_ne!(w.state().unwrap().next_packet_id().unwrap(), 1);
        w.acknowledge_outcome(1).unwrap();
        // Recovery already fenced the owner; only the reset remains.
        w.reset_uncertain().unwrap();
        assert!(!w.state().unwrap().is_fenced());
        assert_ne!(
            w.state().unwrap().next_packet_id().unwrap(),
            1,
            "a reset alone must not release an abandoned identifier"
        );

        // Only after an explicit reset can a fresh session carry new work.
        let generation = connect(&mut w, false);
        w.publish(generation, 2, "out".into(), b"v".to_vec())
            .unwrap();
        let retry = w.next_write(generation).unwrap().unwrap();
        assert!(matches!(
            decode(&retry.bytes, w.version),
            Packet::Publish(p) if !p.dup && p.packet_id == Some(1)
        ));
    }

    #[test]
    fn coalesced_pubrel_cannot_be_validated_by_a_later_pubrec_write() {
        let dir = Dir::new();
        let mut w = create(&dir, Version::V311);
        let generation = connect(&mut w, false);
        let mut bytes = incoming_publish(1).encode(w.version).unwrap().to_vec();
        bytes.extend_from_slice(
            &Packet::PubRel(SimpleAck::success(1))
                .encode(w.version)
                .unwrap(),
        );
        let read = w.begin_read(generation).unwrap();
        w.complete_read(generation, read, &bytes).unwrap();
        assert!(matches!(
            w.poll(generation).unwrap(),
            Some(WireEvent::Progress)
        ));
        assert!(matches!(w.next_write(generation), Err(WireError::Wire)));
        assert!(w.state().unwrap().input_uncertain());
        assert!(w.state().unwrap().deliveries().is_empty());
    }

    #[test]
    fn buffered_packet_id_reuse_cannot_be_validated_by_a_later_pubcomp_write() {
        let dir = Dir::new();
        let mut w = create(&dir, Version::V311);
        let generation = connect(&mut w, false);
        assert!(matches!(
            feed(&mut w, generation, incoming_publish(1)),
            WireEvent::Progress
        ));
        let rec = w.next_write(generation).unwrap().unwrap();
        w.complete_write(generation, rec.id, true).unwrap();
        let mut bytes = Packet::PubRel(SimpleAck::success(1))
            .encode(w.version)
            .unwrap()
            .to_vec();
        bytes.extend_from_slice(&incoming_publish(1).encode(w.version).unwrap());
        let read = w.begin_read(generation).unwrap();
        w.complete_read(generation, read, &bytes).unwrap();
        assert!(matches!(
            w.poll(generation).unwrap(),
            Some(WireEvent::Progress)
        ));
        assert!(matches!(w.next_write(generation), Err(WireError::Wire)));
        assert!(w.state().unwrap().input_uncertain());
        assert_eq!(w.state().unwrap().deliveries().len(), 1);
    }

    #[test]
    fn mqtt311_deferred_overflow_is_bounded_and_fails_closed() {
        let dir = Dir::new();
        let mut cfg = config(Version::V311);
        cfg.max_in_flight = 1;
        let mut w = DurableWire::new(DurableStore::create_new(&dir.file(), cfg).unwrap()).unwrap();
        let generation = connect(&mut w, false);
        let mut bytes = Vec::new();
        for id in 1..=3 {
            bytes.extend_from_slice(&incoming_publish(id).encode(w.version).unwrap());
        }
        let read = w.begin_read(generation).unwrap();
        w.complete_read(generation, read, &bytes).unwrap();
        assert!(matches!(
            w.poll(generation).unwrap(),
            Some(WireEvent::Progress)
        ));
        let rec = w.next_write(generation).unwrap().unwrap();
        w.complete_write(generation, rec.id, true).unwrap();
        assert!(matches!(
            w.poll(generation).unwrap(),
            Some(WireEvent::Progress)
        ));
        assert!(matches!(w.poll(generation), Err(WireError::Capacity)));
        assert!(w.state().unwrap().is_fenced() && w.state().unwrap().input_uncertain());
    }

    #[test]
    fn impossible_inbound_budget_fences_instead_of_deferring_forever() {
        let dir = Dir::new();
        let mut cfg = config(Version::V311);
        cfg.max_bytes = 1;
        let mut w = DurableWire::new(DurableStore::create_new(&dir.file(), cfg).unwrap()).unwrap();
        let generation = connect(&mut w, false);
        let packet = Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::ExactlyOnce,
            retain: false,
            topic: "a".into(),
            packet_id: Some(1),
            payload: vec![7].into(),
            properties: Properties::new(),
        });
        let bytes = packet.encode(w.version).unwrap();
        let read = w.begin_read(generation).unwrap();
        w.complete_read(generation, read, &bytes).unwrap();
        assert!(matches!(w.poll(generation), Err(WireError::Capacity)));
        assert!(w.state().unwrap().input_uncertain());
        assert!(w.deferred.is_empty());
    }

    fn assert_capacity_retirement_cleans_up(w: &mut DurableWire, generation: u64, operation: u64) {
        let write = w.next_write(generation).unwrap().unwrap();
        let Packet::Publish(packet) = decode(&write.bytes, w.version) else {
            panic!("expected PUBLISH")
        };
        let packet = packet.packet_id.unwrap();
        assert!(matches!(
            w.complete_write(generation, write.id, true),
            Err(WireError::Capacity)
        ));
        w.acknowledge_retired(generation).unwrap();
        w.fence_session().unwrap();
        w.abandon_outbound(packet).unwrap();
        assert_eq!(
            w.state().unwrap().outcomes().get(&operation),
            Some(&Outcome::UnknownEffect {
                reason: None,
                may_have_been_sent: true
            })
        );
        w.acknowledge_outcome(operation).unwrap();
        w.reset_uncertain().unwrap();
        assert!(!w.state().unwrap().is_fenced());
    }

    #[test]
    fn complete_write_count_backpressure_retires_and_preserves_cleanup() {
        let dir = Dir::new();
        let mut w = create(&dir, Version::V311);
        let generation = connect(&mut w, false);
        w.publish(generation, 1, "x".into(), vec![1]).unwrap();
        while w.store.fixture_remaining().0 > 6 {
            w.store.append_fixture_record(Record::BeginInput);
            w.store.append_fixture_record(Record::EndInput);
        }
        assert_eq!(w.store.fixture_remaining().0, 6);
        w.store.sync_fixture();
        assert_capacity_retirement_cleans_up(&mut w, generation, 1);
        assert_eq!(w.store.fixture_remaining().0, 0);
    }

    #[test]
    fn complete_write_byte_backpressure_retires_and_preserves_cleanup() {
        let dir = Dir::new();
        let mut cfg = config(Version::V311);
        cfg.max_bytes = 16 * 1024 * 1024;
        let mut w = DurableWire::new(DurableStore::create_new(&dir.file(), cfg).unwrap()).unwrap();
        let generation = connect(&mut w, false);
        let payload = vec![0x5a; 16 * 1024 * 1024 - 8192];
        for operation in 1..=8 {
            for record in [
                Record::Admit {
                    operation,
                    packet: 2,
                    topic: "big".into(),
                    payload: payload.clone(),
                },
                Record::BeginPublish { packet: 2 },
                Record::CompleteWrite,
                Record::PubRec {
                    packet: 2,
                    reason: 0,
                },
                Record::BeginPubRel { packet: 2 },
                Record::CompleteWrite,
                Record::PubComp {
                    packet: 2,
                    reason: 0,
                },
                Record::AckOutcome { operation },
            ] {
                w.store.append_fixture_record(record);
            }
        }
        w.publish(generation, 9, "x".into(), vec![1]).unwrap();
        while w.store.fixture_remaining().1 > 188 {
            let remaining = w.store.fixture_remaining().1;
            w.store.append_fixture_record(Record::BeginInput);
            // A duplicate intent permits a 63-byte step instead of 42 bytes
            // so every possible fixture alignment reaches the target range.
            if remaining - 42 > 188 && (168..=188).contains(&(remaining - 63)) {
                w.store.append_fixture_record(Record::BeginInput);
            }
            w.store.append_fixture_record(Record::EndInput);
        }
        assert!((168..=188).contains(&w.store.fixture_remaining().1));
        w.store.sync_fixture();
        assert_capacity_retirement_cleans_up(&mut w, generation, 9);
    }

    #[test]
    fn lost_session_requires_explicit_uncertainty_resolution_before_reset() {
        for version in [Version::V311, Version::V5] {
            let dir = Dir::new();
            let mut w = create(&dir, version);
            let generation = connect(&mut w, false);
            w.publish(generation, 1, "sensor".into(), b"on".to_vec())
                .unwrap();
            let publish = w.next_write(generation).unwrap().unwrap();
            w.complete_write(generation, publish.id, true).unwrap();
            // Settle the PUBREC so this test isolates lost-session handling from
            // the conservative MQTT 5 unobserved-PUBREC fence.
            assert!(matches!(
                feed(&mut w, generation, Packet::PubRec(SimpleAck::success(1))),
                WireEvent::Progress
            ));
            w.begin_retirement(generation).unwrap();
            w.acknowledge_retired(generation).unwrap();
            let (generation, connect) = w
                .start_connect(false, w.version.is_v5().then_some(u32::MAX))
                .unwrap();
            w.complete_write(generation, connect.id, true).unwrap();
            assert!(matches!(
                feed(
                    &mut w,
                    generation,
                    Packet::ConnAck(ConnAckPacket {
                        session_present: false,
                        reason_code: ConnectReasonCode(0),
                        properties: Properties::new()
                    })
                ),
                WireEvent::SessionLost
            ));
            assert!(w.state().unwrap().input_uncertain());
            assert_eq!(w.state().unwrap().unsettled_outbound(), vec![(1, 1)]);
            assert!(matches!(w.abandon_outbound(1), Err(WireError::State)));
            w.acknowledge_retired(generation).unwrap();
            w.abandon_outbound(1).unwrap();
            assert_eq!(
                w.state().unwrap().outcomes().get(&1),
                Some(&Outcome::UnknownEffect {
                    reason: None,
                    may_have_been_sent: true
                })
            );
            assert!(w.reset_uncertain().is_err());
            w.acknowledge_outcome(1).unwrap();
            assert!(w.reset_uncertain().is_err());
            w.acknowledge_uncertain_input().unwrap();
            w.reset_uncertain().unwrap();
            assert!(!w.state().unwrap().is_fenced());
        }
    }

    #[test]
    fn retired_read_is_never_silently_discarded_or_applied() {
        let dir = Dir::new();
        let mut w = create(&dir, Version::V311);
        let generation = connect(&mut w, false);
        let read = w.begin_read(generation).unwrap();
        w.begin_retirement(generation).unwrap();
        assert!(w.state().unwrap().input_uncertain());
        assert!(matches!(
            w.acknowledge_retired(generation),
            Err(WireError::State)
        ));
        assert!(!w.complete_read(generation, read, b"late data").unwrap());
        w.acknowledge_retired(generation).unwrap();
        assert!(matches!(
            w.complete_read(generation, read, b""),
            Err(WireError::State)
        ));
        drop(w);
        let mut w = recover(&dir, Version::V311);
        assert!(w.state().unwrap().input_uncertain());
        w.acknowledge_uncertain_input().unwrap();
        assert!(!w.state().unwrap().input_uncertain());
    }

    fn read_wire(stream: &mut std::net::TcpStream) -> Vec<u8> {
        use std::io::Read;
        let mut bytes = vec![0; 1];
        stream.read_exact(&mut bytes).unwrap();
        let mut remaining = 0usize;
        let mut multiplier = 1usize;
        loop {
            let mut byte = [0];
            stream.read_exact(&mut byte).unwrap();
            bytes.push(byte[0]);
            remaining += ((byte[0] & 127) as usize) * multiplier;
            if byte[0] & 128 == 0 {
                break;
            }
            multiplier *= 128;
            assert!(multiplier <= 128usize.pow(3));
        }
        assert!(remaining <= MAX_WIRE);
        let start = bytes.len();
        bytes.resize(start + remaining, 0);
        stream.read_exact(&mut bytes[start..]).unwrap();
        bytes
    }
    fn send_wire(stream: &mut std::net::TcpStream, packet: Packet, version: MqttVersion) {
        use std::io::Write;
        stream.write_all(&packet.encode(version).unwrap()).unwrap();
    }
    fn socket_feed(
        w: &mut DurableWire,
        generation: u64,
        stream: &mut std::net::TcpStream,
    ) -> WireEvent {
        let bytes = read_wire(stream);
        let read = w.begin_read(generation).unwrap();
        w.complete_read(generation, read, &bytes).unwrap();
        w.poll(generation).unwrap().unwrap()
    }

    #[test]
    fn durable_socket_child() {
        use std::{io::Write, net::TcpStream, time::Duration};
        let Ok(stage) = std::env::var("STEM_DURABLE_WIRE_CHILD_STAGE") else {
            return;
        };
        let dir = PathBuf::from(std::env::var_os("STEM_DURABLE_WIRE_CHILD_DIR").unwrap());
        let version = if std::env::var("STEM_DURABLE_WIRE_CHILD_VERSION").unwrap() == "5" {
            Version::V5
        } else {
            Version::V311
        };
        let path = dir.join("journal");
        let mut child_config = config(version);
        child_config.client_id.push('-');
        child_config
            .client_id
            .push_str(&dir.file_name().unwrap().to_string_lossy());
        let store = if matches!(
            stage.as_str(),
            "first" | "broker-first" | "broker-send-first" | "negative-first"
        ) {
            DurableStore::create_new(&path, child_config.clone()).unwrap()
        } else {
            DurableStore::recover(
                &path,
                &child_config,
                RevalidatedStorage::caller_attests_remediated(),
                QuiescedForeignIo::caller_attests_quiesced(),
            )
            .unwrap()
        };
        let mut w = DurableWire::new(store).unwrap();
        if stage == "verify-input-uncertain" {
            assert!(w.state().unwrap().input_uncertain());
            assert!(w.state().unwrap().is_fenced());
            assert_eq!(w.state().unwrap().unsettled_outbound(), vec![(17, 1)]);
            let expiry = w.version.is_v5().then_some(u32::MAX);
            assert!(w.start_connect(false, expiry).is_err());
            w.acknowledge_uncertain_input().unwrap();
            assert!(w.start_connect(false, expiry).is_err());
            w.abandon_outbound(1).unwrap();
            assert_eq!(
                w.state().unwrap().outcomes().get(&17),
                Some(&Outcome::UnknownEffect {
                    reason: None,
                    may_have_been_sent: true
                })
            );
            assert!(w.reset_uncertain().is_err());
            w.acknowledge_outcome(17).unwrap();
            w.reset_uncertain().unwrap();
            return;
        }
        if stage == "verify-fenced" {
            // A written MQTT 5 PUBLISH whose PUBREC was never recorded may have
            // been rejected, so recovery must not retransmit it.
            assert!(w.state().unwrap().is_fenced());
            assert_eq!(w.state().unwrap().unsettled_outbound(), vec![(17, 1)]);
            let expiry = w.version.is_v5().then_some(u32::MAX);
            assert!(w.start_connect(false, expiry).is_err());
            w.abandon_outbound(1).unwrap();
            assert_eq!(
                w.state().unwrap().outcomes().get(&17),
                Some(&Outcome::UnknownEffect {
                    reason: None,
                    may_have_been_sent: true
                })
            );
            w.acknowledge_outcome(17).unwrap();
            w.reset_uncertain().unwrap();
            assert!(!w.state().unwrap().is_fenced());
            assert_ne!(
                w.state().unwrap().next_packet_id().unwrap(),
                1,
                "an abandoned packet identifier must not be reused"
            );
            return;
        }
        if stage == "verify" {
            assert_eq!(
                w.state().unwrap().outcomes().get(&17),
                Some(&Outcome::Published)
            );
            w.acknowledge_outcome(17).unwrap();
            return;
        }
        if stage == "verify-ack" {
            assert!(w.state().unwrap().outcomes().is_empty());
            return;
        }
        let mut stream =
            TcpStream::connect(std::env::var("STEM_DURABLE_WIRE_CHILD_ADDR").unwrap()).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(60)))
            .unwrap();
        let (generation, connect) = w
            .start_connect(false, w.version.is_v5().then_some(u32::MAX))
            .unwrap();
        stream.write_all(&connect.bytes).unwrap();
        w.complete_write(generation, connect.id, true).unwrap();
        assert!(matches!(
            socket_feed(&mut w, generation, &mut stream),
            WireEvent::Connected { .. }
        ));
        if matches!(
            stage.as_str(),
            "first" | "broker-first" | "broker-send-first" | "negative-first"
        ) {
            w.publish(generation, 17, "sensor".into(), b"durable".to_vec())
                .unwrap();
        }
        let publish = w.next_write(generation).unwrap().unwrap();
        stream.write_all(&publish.bytes).unwrap();
        if stage == "broker-first" || stage == "negative-first" {
            // Bytes may be consumed by registered foreign I/O before its
            // completion is delivered back to the durable driver.
            let _read = w.begin_read(generation).unwrap();
            let response = read_wire(&mut stream);
            let Packet::PubRec(ack) = decode(&response, w.version) else {
                panic!("expected PUBREC")
            };
            if stage == "negative-first" {
                assert_eq!(ack.reason_code, 0x87);
            }
            std::fs::write(dir.join("publish-seen"), b"yes").unwrap();
        }
        if stage == "broker-send-first" {
            std::fs::write(dir.join("publish-seen"), b"yes").unwrap();
        }
        if matches!(
            stage.as_str(),
            "first" | "broker-first" | "broker-send-first" | "negative-first"
        ) {
            loop {
                std::thread::park();
            }
        }
        w.complete_write(generation, publish.id, true).unwrap();
        assert!(matches!(
            socket_feed(&mut w, generation, &mut stream),
            WireEvent::Progress
        ));
        let rel = w.next_write(generation).unwrap().unwrap();
        stream.write_all(&rel.bytes).unwrap();
        w.complete_write(generation, rel.id, true).unwrap();
        assert!(matches!(
            socket_feed(&mut w, generation, &mut stream),
            WireEvent::Progress
        ));
        assert_eq!(
            w.state().unwrap().outcomes().get(&17),
            Some(&Outcome::Published)
        );
    }

    #[test]
    fn sigkill_with_real_tcp_then_resume_publish_for_both_versions() {
        use std::{
            net::TcpListener,
            os::unix::process::ExitStatusExt,
            process::{Command, Stdio},
            time::Duration,
        };
        for version in [Version::V311, Version::V5] {
            let dir = Dir::new();
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let spawn = |stage: &str| {
                Command::new(std::env::current_exe().unwrap())
                    .arg("--exact")
                    .arg("foreign_qos2_durable_wire::tests::durable_socket_child")
                    .arg("--nocapture")
                    .env("STEM_DURABLE_WIRE_CHILD_STAGE", stage)
                    .env("STEM_DURABLE_WIRE_CHILD_DIR", &dir.0)
                    .env(
                        "STEM_DURABLE_WIRE_CHILD_VERSION",
                        if version == Version::V5 { "5" } else { "4" },
                    )
                    .env("STEM_DURABLE_WIRE_CHILD_ADDR", addr.to_string())
                    .stdout(Stdio::null())
                    .spawn()
                    .unwrap()
            };
            let mqtt_version = if version == Version::V5 {
                MqttVersion::V5
            } else {
                MqttVersion::V311
            };
            let mut first = spawn("first");
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(60)))
                .unwrap();
            assert!(matches!(
                decode(&read_wire(&mut stream), mqtt_version),
                Packet::Connect(_)
            ));
            send_wire(
                &mut stream,
                Packet::ConnAck(ConnAckPacket {
                    session_present: false,
                    reason_code: ConnectReasonCode(0),
                    properties: Properties::new(),
                }),
                mqtt_version,
            );
            assert!(
                matches!(decode(&read_wire(&mut stream), mqtt_version), Packet::Publish(p) if !p.dup && p.packet_id == Some(1))
            );
            first.kill().unwrap();
            assert_eq!(first.wait().unwrap().signal(), Some(9));
            drop(stream);
            // Old process has exited and the old socket has been dropped before
            // the next worker asserts foreign-I/O quiescence.
            if version == Version::V5 {
                // The peer may have rejected this PUBLISH; the driver must not
                // retransmit it, so the application resolves the unknown effect.
                assert!(spawn("verify-fenced").wait().unwrap().success());
                continue;
            }
            let mut second = spawn("resume");
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(60)))
                .unwrap();
            assert!(matches!(
                decode(&read_wire(&mut stream), mqtt_version),
                Packet::Connect(_)
            ));
            send_wire(
                &mut stream,
                Packet::ConnAck(ConnAckPacket {
                    session_present: true,
                    reason_code: ConnectReasonCode(0),
                    properties: Properties::new(),
                }),
                mqtt_version,
            );
            assert!(
                matches!(decode(&read_wire(&mut stream), mqtt_version), Packet::Publish(p) if p.dup && p.packet_id == Some(1))
            );
            send_wire(
                &mut stream,
                Packet::PubRec(SimpleAck::success(1)),
                mqtt_version,
            );
            assert!(
                matches!(decode(&read_wire(&mut stream), mqtt_version), Packet::PubRel(a) if a.packet_id == 1)
            );
            send_wire(
                &mut stream,
                Packet::PubComp(SimpleAck::success(1)),
                mqtt_version,
            );
            assert!(second.wait().unwrap().success());
            drop(stream);
            assert!(spawn("verify").wait().unwrap().success());
            assert!(spawn("verify-ack").wait().unwrap().success());
        }
    }

    #[test]
    fn lost_negative_pubrec_cannot_be_retried_after_sigkill() {
        use std::{
            net::TcpListener,
            os::unix::process::ExitStatusExt,
            process::{Command, Stdio},
            time::{Duration, Instant},
        };
        let dir = Dir::new();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let spawn = |stage: &str| {
            Command::new(std::env::current_exe().unwrap())
                .arg("--exact")
                .arg("foreign_qos2_durable_wire::tests::durable_socket_child")
                .arg("--nocapture")
                .env("STEM_DURABLE_WIRE_CHILD_STAGE", stage)
                .env("STEM_DURABLE_WIRE_CHILD_DIR", &dir.0)
                .env("STEM_DURABLE_WIRE_CHILD_VERSION", "5")
                .env("STEM_DURABLE_WIRE_CHILD_ADDR", address.to_string())
                .stdout(Stdio::null())
                .spawn()
                .unwrap()
        };
        let mut first = spawn("negative-first");
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(60)))
            .unwrap();
        assert!(matches!(
            decode(&read_wire(&mut stream), MqttVersion::V5),
            Packet::Connect(_)
        ));
        send_wire(
            &mut stream,
            Packet::ConnAck(ConnAckPacket {
                session_present: false,
                reason_code: ConnectReasonCode(0),
                properties: Properties::new(),
            }),
            MqttVersion::V5,
        );
        assert!(
            matches!(decode(&read_wire(&mut stream), MqttVersion::V5), Packet::Publish(p) if p.packet_id == Some(1))
        );
        send_wire(
            &mut stream,
            Packet::PubRec(SimpleAck {
                packet_id: 1,
                reason_code: 0x87,
                properties: Properties::new(),
            }),
            MqttVersion::V5,
        );
        // A loaded parallel test run may schedule the child late; the
        // liveness assertions below still fail on a stalled or dead child.
        let deadline = Instant::now() + Duration::from_secs(60);
        while !dir.0.join("publish-seen").exists() {
            assert!(
                first.try_wait().unwrap().is_none(),
                "child exited before consuming negative PUBREC"
            );
            assert!(
                Instant::now() < deadline,
                "timed out waiting for negative PUBREC consumption"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        first.kill().unwrap();
        assert_eq!(first.wait().unwrap().signal(), Some(9));
        drop(stream);
        assert!(spawn("verify-input-uncertain").wait().unwrap().success());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sigkill_process_recovery_against_project_broker() {
        use std::{
            os::unix::process::ExitStatusExt,
            process::{Command, Stdio},
            time::{Duration, Instant},
        };
        let broker =
            mqtt_broker::MqttBroker::new(mqtt_broker::MqttBrokerConfig::new("127.0.0.1", 0));
        broker.start().await.unwrap();
        let address = format!("127.0.0.1:{}", broker.bound_port().unwrap());
        tokio::task::spawn_blocking(move || {
            for version in [Version::V311, Version::V5] {
                for read_in_flight in [false, true] {
                    let dir = Dir::new();
                    let spawn = |stage: &str| {
                        Command::new(std::env::current_exe().unwrap())
                            .arg("--exact")
                            .arg("foreign_qos2_durable_wire::tests::durable_socket_child")
                            .arg("--nocapture")
                            .env("STEM_DURABLE_WIRE_CHILD_STAGE", stage)
                            .env("STEM_DURABLE_WIRE_CHILD_DIR", &dir.0)
                            .env(
                                "STEM_DURABLE_WIRE_CHILD_VERSION",
                                if version == Version::V5 { "5" } else { "4" },
                            )
                            .env("STEM_DURABLE_WIRE_CHILD_ADDR", &address)
                            .stdout(Stdio::null())
                            .spawn()
                            .unwrap()
                    };
                    let mut first = spawn(if read_in_flight {
                        "broker-first"
                    } else {
                        "broker-send-first"
                    });
                    let deadline = Instant::now() + Duration::from_secs(60);
                    while !dir.0.join("publish-seen").exists() {
                        assert!(
                            first.try_wait().unwrap().is_none(),
                            "first child exited before PUBREC"
                        );
                        assert!(
                            Instant::now() < deadline,
                            "timed out waiting for broker PUBREC"
                        );
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    first.kill().unwrap();
                    assert_eq!(first.wait().unwrap().signal(), Some(9));
                    // The killed child owns the only client socket. Give the
                    // broker time to observe EOF before the resumed CONNECT.
                    std::thread::sleep(Duration::from_millis(100));
                    if read_in_flight {
                        assert!(spawn("verify-input-uncertain").wait().unwrap().success());
                    } else if version == Version::V5 {
                        // The written PUBLISH may have been rejected and its
                        // PUBREC never read, so MQTT 5 recovery is fenced.
                        assert!(spawn("verify-fenced").wait().unwrap().success());
                    } else {
                        assert!(spawn("resume").wait().unwrap().success());
                        assert!(spawn("verify").wait().unwrap().success());
                        assert!(spawn("verify-ack").wait().unwrap().success());
                    }
                }
            }
        })
        .await
        .unwrap();
        broker.stop().await.unwrap();
    }

    #[test]
    fn malformed_packet_is_durably_reported_and_blocks_future_io() {
        let dir = Dir::new();
        let mut w = create(&dir, Version::V311);
        let generation = connect(&mut w, false);
        let read = w.begin_read(generation).unwrap();
        w.complete_read(generation, read, &[0x50, 0x80, 0x00])
            .unwrap();
        assert!(matches!(w.poll(generation), Err(WireError::Wire)));
        assert!(matches!(w.begin_read(generation), Err(WireError::State)));
        w.acknowledge_retired(generation).unwrap();
        drop(w);
        let w = recover(&dir, Version::V311);
        assert!(w.state().unwrap().input_uncertain());
    }
}
