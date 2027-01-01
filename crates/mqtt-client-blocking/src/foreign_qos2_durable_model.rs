//! Private durable-transition experiment; **not** a durable client.
//!
//! This reducer is intentionally separate from the existing transport model.
//! It neither serializes records nor commits to storage and cannot authorize
//! external effects. Integration must validate a transition on a candidate
//! state, durably commit its record, and only then install/expose the result.
//! `CrashBoundary` and `Retire` require the caller to have independently
//! fenced and joined old foreign I/O. Review and end-to-end testing remain.

use std::collections::{BTreeMap, VecDeque};

const MAX_IN_FLIGHT: usize = 4096;
const MAX_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Version {
    V311,
    V5,
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) enum Record {
    Connect {
        clean: bool,
        expiry: Option<u32>,
    },
    Connack {
        present: bool,
        expiry_override: Option<u32>,
    },
    /// A quiesced foreign transport was retired, with possible unknown writes.
    Retire,
    /// Restart after old foreign I/O is fenced and quiescent; commit before I/O.
    CrashBoundary,
    Admit {
        operation: u64,
        packet: u16,
        topic: String,
        payload: Vec<u8>,
    },
    BeginPublish {
        packet: u16,
    },
    BeginPubRel {
        packet: u16,
    },
    BeginPubRec {
        packet: u16,
    },
    BeginPubComp {
        packet: u16,
    },
    CompleteWrite,
    PubRec {
        packet: u16,
        reason: u8,
    },
    PubComp {
        packet: u16,
        reason: u8,
    },
    InboundPublish {
        packet: u16,
        delivery: u64,
        topic: String,
        payload: Vec<u8>,
    },
    InboundPubRel {
        packet: u16,
        reason: u8,
    },
    AckDelivery {
        delivery: u64,
    },
    AckOutcome {
        operation: u64,
    },
    /// Register foreign input before any external read may consume bytes.
    BeginInput,
    /// Clear input intent only after all consumed bytes are durably reconciled.
    EndInput,
    /// Explicitly fence an already-quiesced session for destructive recovery.
    FenceSession,
    /// Fence a generation whose foreign input may have been lost or corrupted.
    MarkInputUncertain,
    /// Acknowledge the reported possible input loss after external quiescence.
    AckInputUncertain,
    /// Explicitly transfer a held message after uncertain session loss.
    RecoverHeld {
        packet: u16,
    },
    /// Explicitly abandon an outgoing exchange and retain its unknown outcome.
    AbandonOutbound {
        packet: u16,
    },
    /// Reset only after all application-visible effects are acknowledged.
    Reset,
}

impl std::fmt::Debug for Record {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Record([REDACTED])")
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum ModelError {
    State,
    Invalid,
    Capacity,
    Unknown,
    Ordering,
    Exhausted,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Connection {
    Detached,
    Connecting { clean: bool, expiry: Option<u32> },
    Active,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum OutStage {
    PublishReady,
    AwaitPubRec,
    PubRelReady,
    AwaitPubComp,
}

#[derive(Clone, PartialEq, Eq)]
struct Outbound {
    operation: u64,
    packet: u16,
    topic: String,
    payload: Vec<u8>,
    stage: OutStage,
    publish_order: Option<u64>,
    pubrec_order: Option<u64>,
    last_publish_generation: Option<u64>,
    last_pubrel_generation: Option<u64>,
}

#[derive(Clone, PartialEq, Eq)]
struct Inbound {
    packet: u16,
    delivery: u64,
    // Cleared on PUBREL; the message then lives in `deliveries` until ACK.
    message: Option<(String, Vec<u8>)>,
    pubrec_attempted: bool,
    released: bool,
    pubcomp_attempted: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum DeliveryKind {
    Published,
    /// The exchange was recovered after loss; PUBREC may have reached peer.
    Recovered {
        pubrec_may_have_been_sent: bool,
    },
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Delivery {
    pub delivery: u64,
    pub topic: String,
    pub payload: Vec<u8>,
    pub kind: DeliveryKind,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Outcome {
    Published,
    Rejected {
        reason: u8,
    },
    UnknownEffect {
        reason: Option<u8>,
        may_have_been_sent: bool,
    },
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ActiveWrite {
    Publish(u16),
    PubRel(u16),
    InboundAck(PendingAck),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum AckKind {
    PubRec,
    PubComp,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct PendingAck {
    pub packet: u16,
    pub kind: AckKind,
    pub reason: u8,
    owner: Option<u64>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum NextOutbound {
    Publish { packet: u16, dup: bool },
    PubRel { packet: u16 },
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct DurableModel {
    version: Version,
    max_in_flight: usize,
    max_bytes: usize,
    connection: Connection,
    known_session: bool,
    persistent: bool,
    fenced: bool,
    input_pending: bool,
    input_uncertain: bool,
    generation: u64,
    last_operation: u64,
    last_delivery: u64,
    next_publish_order: u64,
    next_pubrec_order: u64,
    active_write: Option<ActiveWrite>,
    /// Packet identifiers abandoned with a possible peer-side effect. Reusing
    /// one could be mistaken for the old exchange, so it stays unavailable
    /// until the application resets into a fresh session.
    quarantined_packets: Vec<u16>,
    outbound: VecDeque<Outbound>,
    inbound: VecDeque<Inbound>,
    inbound_acks: VecDeque<PendingAck>,
    deliveries: BTreeMap<u64, Delivery>,
    outcomes: BTreeMap<u64, Outcome>,
}

impl std::fmt::Debug for DurableModel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DurableModel([REDACTED])")
    }
}

impl DurableModel {
    pub(crate) fn new(
        version: Version,
        max_in_flight: usize,
        max_bytes: usize,
    ) -> Result<Self, ModelError> {
        if !(1..=MAX_IN_FLIGHT).contains(&max_in_flight) || !(1..=MAX_BYTES).contains(&max_bytes) {
            return Err(ModelError::Invalid);
        }
        Ok(Self {
            version,
            max_in_flight,
            max_bytes,
            connection: Connection::Detached,
            known_session: false,
            persistent: false,
            fenced: false,
            input_pending: false,
            input_uncertain: false,
            generation: 0,
            last_operation: 0,
            last_delivery: 0,
            next_publish_order: 0,
            next_pubrec_order: 0,
            active_write: None,
            quarantined_packets: Vec::new(),
            outbound: VecDeque::new(),
            inbound: VecDeque::new(),
            inbound_acks: VecDeque::new(),
            deliveries: BTreeMap::new(),
            outcomes: BTreeMap::new(),
        })
    }

    /// Apply to a clone first: rejection cannot partially mutate the owner.
    /// This does not commit the record. An integrator must durably commit the
    /// record before installing the candidate and before exposing any effect.
    pub(crate) fn prepare(&self, record: &Record) -> Result<Self, ModelError> {
        let mut candidate = self.clone();
        candidate.apply(record)?;
        Ok(candidate)
    }

    /// Replay only into a fresh, unpublished owner. On any error the entire
    /// owner must be discarded; `apply` can mutate before rejecting a record.
    pub(crate) fn replay_unpublished(&mut self, record: &Record) -> Result<(), ModelError> {
        self.apply(record)
    }

    /// Upper bound on records needed to fence, acknowledge all retained
    /// effects, and reset without further admissions or network operations.
    pub(crate) fn cleanup_reserve_records(&self) -> u64 {
        let held = self
            .inbound
            .iter()
            .filter(|entry| entry.message.is_some())
            .count() as u64;
        let work = 2 * self.outbound.len() as u64
            + 2 * held
            + self.deliveries.len() as u64
            + self.outcomes.len() as u64;
        let dirty = work != 0
            || !self.inbound.is_empty()
            || self.fenced
            || self.input_pending
            || self.input_uncertain
            || self.connection != Connection::Detached;
        if !dirty {
            return 0;
        }
        work + u64::from(self.connection != Connection::Detached || self.input_pending)
            + u64::from(!self.fenced)
            + u64::from(self.input_pending || self.input_uncertain)
            + 1 // final reset
    }

    pub(crate) fn is_fenced(&self) -> bool {
        self.fenced
    }
    /// True once a retirement/crash boundary has been committed. The wire must
    /// never report a detached transport while this is false.
    pub(crate) fn is_detached(&self) -> bool {
        self.connection == Connection::Detached
    }
    pub(crate) fn input_uncertain(&self) -> bool {
        self.input_uncertain
    }
    pub(crate) fn input_pending(&self) -> bool {
        self.input_pending
    }
    pub(crate) fn deliveries(&self) -> &BTreeMap<u64, Delivery> {
        &self.deliveries
    }
    pub(crate) fn outcomes(&self) -> &BTreeMap<u64, Outcome> {
        &self.outcomes
    }
    pub(crate) fn outbound_with_attempt(
        &self,
    ) -> impl Iterator<Item = (u64, u16, &str, &[u8], bool)> {
        self.outbound.iter().map(|entry| {
            (
                entry.operation,
                entry.packet,
                entry.topic.as_str(),
                entry.payload.as_slice(),
                entry.publish_order.is_some(),
            )
        })
    }
    pub(crate) fn unsettled_outbound(&self) -> Vec<(u64, u16)> {
        self.outbound
            .iter()
            .map(|entry| (entry.operation, entry.packet))
            .collect()
    }
    pub(crate) fn held_inbound(&self) -> impl Iterator<Item = (u16, u64, &str, &[u8])> {
        self.inbound.iter().filter_map(|entry| {
            entry.message.as_ref().map(|(topic, payload)| {
                (
                    entry.packet,
                    entry.delivery,
                    topic.as_str(),
                    payload.as_slice(),
                )
            })
        })
    }
    pub(crate) fn held_inbound_with_attempt(
        &self,
    ) -> impl Iterator<Item = (u16, u64, &str, &[u8], bool)> {
        self.inbound.iter().filter_map(|entry| {
            entry.message.as_ref().map(|(topic, payload)| {
                (
                    entry.packet,
                    entry.delivery,
                    topic.as_str(),
                    payload.as_slice(),
                    entry.pubrec_attempted,
                )
            })
        })
    }
    pub(crate) fn last_operation_id(&self) -> u64 {
        self.last_operation
    }
    pub(crate) fn last_delivery_id(&self) -> u64 {
        self.last_delivery
    }
    pub(crate) fn held_inbound_packets(&self) -> Vec<u16> {
        self.inbound
            .iter()
            .filter(|entry| !entry.released)
            .map(|entry| entry.packet)
            .collect()
    }
    /// True when `packet` is already tracked and a staged copy carries the same
    /// message, so the staged frame is a retransmission that may be discarded
    /// without losing peer data. A staged frame for an unknown packet is the
    /// only copy of that message and is never discarded.
    pub(crate) fn staged_copy_is_redundant(
        &self,
        packet: u16,
        topic: &str,
        payload: &[u8],
    ) -> bool {
        let Some(entry) = self.inbound.iter().find(|entry| entry.packet == packet) else {
            return false;
        };
        match &entry.message {
            Some((held_topic, held_payload)) => {
                held_topic == topic && held_payload.as_slice() == payload
            }
            None => self
                .deliveries
                .get(&entry.delivery)
                .is_some_and(|delivery| delivery.topic == topic && delivery.payload == payload),
        }
    }
    /// An attempted MQTT 5 PUBLISH whose PUBREC was never durably observed may
    /// have been terminally rejected by the peer, which is then entitled to
    /// discard the exchange and treat a retransmission as a new PUBLISH.
    /// True when `packet` is still held awaiting PUBREL. Only then can an
    /// arriving copy be a retransmission: a released exchange whose PUBCOMP was
    /// attempted may legitimately be reused by the peer for a new message.
    pub(crate) fn holds_unreleased(&self, packet: u16) -> bool {
        self.inbound
            .iter()
            .any(|entry| entry.packet == packet && !entry.released)
    }
    pub(crate) fn unacknowledged_attempted_publish(&self) -> bool {
        self.version == Version::V5
            && self.outbound.iter().any(|entry| {
                entry.publish_order.is_some()
                    && matches!(entry.stage, OutStage::PublishReady | OutStage::AwaitPubRec)
            })
    }
    pub(crate) fn next_packet_id(&self) -> Result<u16, ModelError> {
        (1..=u16::MAX)
            .find(|id| {
                !self.quarantined_packets.contains(id)
                    && !self.outbound.iter().any(|entry| entry.packet == *id)
            })
            .ok_or(ModelError::Capacity)
    }
    pub(crate) fn incoming_delivery_id(&self, packet: u16) -> Result<u64, ModelError> {
        if let Some(entry) = self
            .inbound
            .iter()
            .find(|entry| entry.packet == packet && !entry.released)
        {
            return Ok(entry.delivery);
        }
        self.last_delivery
            .checked_add(1)
            .ok_or(ModelError::Exhausted)
    }
    pub(crate) fn outbound_content(&self, packet: u16) -> Result<(&str, &[u8]), ModelError> {
        let entry = self
            .outbound
            .iter()
            .find(|entry| entry.packet == packet)
            .ok_or(ModelError::Unknown)?;
        Ok((&entry.topic, &entry.payload))
    }

    fn require_active(&self) -> Result<(), ModelError> {
        if !self.fenced && self.connection == Connection::Active {
            Ok(())
        } else {
            Err(ModelError::State)
        }
    }

    fn require_no_write(&self) -> Result<(), ModelError> {
        if self.active_write.is_none() {
            Ok(())
        } else {
            Err(ModelError::State)
        }
    }

    fn broker_unresolved(&self) -> bool {
        !self.inbound.is_empty()
            || self
                .outbound
                .iter()
                .any(|entry| entry.publish_order.is_some())
    }

    fn inbound_content(&self) -> Result<(usize, usize), ModelError> {
        let mut count = self.deliveries.len();
        let mut bytes = 0usize;
        for delivery in self.deliveries.values() {
            bytes = bytes
                .checked_add(delivery.topic.len())
                .and_then(|n| n.checked_add(delivery.payload.len()))
                .ok_or(ModelError::Capacity)?;
        }
        for entry in &self.inbound {
            if let Some((topic, payload)) = &entry.message {
                count = count.checked_add(1).ok_or(ModelError::Capacity)?;
                bytes = bytes
                    .checked_add(topic.len())
                    .and_then(|n| n.checked_add(payload.len()))
                    .ok_or(ModelError::Capacity)?;
            }
        }
        Ok((count, bytes))
    }

    pub(crate) fn inbound_ack_previously_attempted(&self, ack: PendingAck) -> bool {
        self.inbound
            .iter()
            .find(|entry| Some(entry.delivery) == ack.owner)
            .is_some_and(|entry| match ack.kind {
                AckKind::PubRec => entry.pubrec_attempted,
                AckKind::PubComp => entry.pubcomp_attempted,
            })
    }

    pub(crate) fn next_inbound_ack(&self) -> Result<Option<PendingAck>, ModelError> {
        self.require_active()?;
        self.require_no_write()?;
        Ok(self.inbound_acks.front().copied())
    }

    pub(crate) fn next_outbound(&self) -> Result<Option<NextOutbound>, ModelError> {
        self.require_active()?;
        self.require_no_write()?;
        let replay_publish = self
            .outbound
            .iter()
            .filter(|e| {
                matches!(e.stage, OutStage::PublishReady | OutStage::AwaitPubRec)
                    && e.publish_order.is_some()
                    && e.last_publish_generation != Some(self.generation)
            })
            .min_by_key(|e| e.publish_order);
        if let Some(e) = replay_publish {
            return Ok(Some(NextOutbound::Publish {
                packet: e.packet,
                dup: true,
            }));
        }
        let pubrel = self
            .outbound
            .iter()
            .filter(|e| {
                matches!(e.stage, OutStage::PubRelReady | OutStage::AwaitPubComp)
                    && e.last_pubrel_generation != Some(self.generation)
            })
            .min_by_key(|e| e.pubrec_order);
        if let Some(e) = pubrel {
            return Ok(Some(NextOutbound::PubRel { packet: e.packet }));
        }
        Ok(self
            .outbound
            .iter()
            .find(|e| e.stage == OutStage::PublishReady && e.publish_order.is_none())
            .map(|e| NextOutbound::Publish {
                packet: e.packet,
                dup: false,
            }))
    }

    fn apply(&mut self, record: &Record) -> Result<(), ModelError> {
        match record {
            Record::Connect { clean, expiry } => {
                if self.fenced || self.connection != Connection::Detached {
                    return Err(ModelError::State);
                }
                if self.version == Version::V311 && expiry.is_some() {
                    return Err(ModelError::Invalid);
                }
                if *clean && self.broker_unresolved() {
                    return Err(ModelError::State);
                }
                self.connection = Connection::Connecting {
                    clean: *clean,
                    expiry: *expiry,
                };
            }
            Record::Connack {
                present,
                expiry_override,
            } => {
                let Connection::Connecting { clean, expiry } = self.connection else {
                    return Err(ModelError::State);
                };
                if self.version == Version::V311 && expiry_override.is_some() {
                    return Err(ModelError::Invalid);
                }
                if self.version == Version::V5
                    && expiry.unwrap_or(0) == 0
                    && expiry_override.is_some_and(|value| value != 0)
                {
                    return Err(ModelError::Invalid);
                }
                let persistent = match self.version {
                    Version::V311 => !clean,
                    Version::V5 => expiry_override.or(expiry) == Some(u32::MAX),
                };
                if *present && (clean || !self.known_session) {
                    return Err(ModelError::Invalid);
                }
                if !*present {
                    // The peer confirmed it holds no session, so identifiers
                    // abandoned with a possible effect can no longer be live
                    // there. A resumed or unvalidated session keeps them.
                    self.quarantined_packets.clear();
                }
                if !present && self.known_session && self.broker_unresolved() {
                    self.fenced = true;
                    // A read may already have consumed bytes following this
                    // CONNACK. Do not silently erase that uncertainty if the
                    // process dies before the transport is joined.
                    self.input_uncertain = true;
                    self.input_pending = false;
                    self.connection = Connection::Detached;
                    return Ok(());
                }
                self.generation = self
                    .generation
                    .checked_add(1)
                    .ok_or(ModelError::Exhausted)?;
                self.known_session = true;
                self.persistent = persistent;
                self.connection = Connection::Active;
            }
            Record::Retire | Record::CrashBoundary => {
                if matches!(record, Record::Retire) && self.connection == Connection::Detached {
                    return Err(ModelError::State);
                }
                if self.input_pending {
                    self.input_pending = false;
                    self.input_uncertain = true;
                    self.fenced = true;
                }
                if matches!(self.connection, Connection::Connecting { .. }) {
                    self.fenced = true;
                }
                if self.connection == Connection::Active && !self.persistent {
                    if self.broker_unresolved() {
                        self.fenced = true;
                    }
                    self.known_session = false;
                }
                // A resumed MQTT 5 session does not prove the peer retained an
                // exchange it may have rejected: an unread negative PUBREC is
                // indistinguishable from a lost successful one. Replaying such
                // a PUBLISH could turn a rejection into a publication, so the
                // generation is fenced and the application must report the
                // unknown effect explicitly. Replaying a PUBREL after an
                // observed PUBREC stays unambiguous and remains enabled.
                if self.unacknowledged_attempted_publish() {
                    self.fenced = true;
                }
                self.connection = Connection::Detached;
                self.active_write = None;
                self.inbound_acks.clear();
            }
            Record::Admit {
                operation,
                packet,
                topic,
                payload,
            } => {
                self.require_active()?;
                if *operation == 0
                    || *operation <= self.last_operation
                    || *packet == 0
                    || !mqtt_proto::topic::is_valid_topic_name(topic)
                    || self.quarantined_packets.contains(packet)
                    || self.outbound.iter().any(|e| e.packet == *packet)
                {
                    return Err(ModelError::Invalid);
                }
                if self.outbound.len() + self.outcomes.len() >= self.max_in_flight {
                    return Err(ModelError::Capacity);
                }
                let used = self
                    .outbound
                    .iter()
                    .try_fold(0usize, |n, e| {
                        n.checked_add(e.topic.len())?.checked_add(e.payload.len())
                    })
                    .ok_or(ModelError::Capacity)?;
                let used = used
                    .checked_add(topic.len())
                    .and_then(|n| n.checked_add(payload.len()))
                    .ok_or(ModelError::Capacity)?;
                if used > self.max_bytes {
                    return Err(ModelError::Capacity);
                }
                self.last_operation = *operation;
                self.outbound.push_back(Outbound {
                    operation: *operation,
                    packet: *packet,
                    topic: topic.clone(),
                    payload: payload.clone(),
                    stage: OutStage::PublishReady,
                    publish_order: None,
                    pubrec_order: None,
                    last_publish_generation: None,
                    last_pubrel_generation: None,
                });
            }
            Record::BeginPublish { packet } => {
                if !matches!(self.next_outbound()?, Some(NextOutbound::Publish { packet: p, .. }) if p == *packet)
                {
                    return Err(ModelError::Ordering);
                }
                let entry = self
                    .outbound
                    .iter_mut()
                    .find(|e| e.packet == *packet)
                    .ok_or(ModelError::Unknown)?;
                if entry.publish_order.is_none() {
                    self.next_publish_order = self
                        .next_publish_order
                        .checked_add(1)
                        .ok_or(ModelError::Exhausted)?;
                    entry.publish_order = Some(self.next_publish_order);
                }
                entry.last_publish_generation = Some(self.generation);
                self.active_write = Some(ActiveWrite::Publish(*packet));
            }
            Record::BeginPubRel { packet } => {
                if !matches!(self.next_outbound()?, Some(NextOutbound::PubRel { packet: p }) if p == *packet)
                {
                    return Err(ModelError::Ordering);
                }
                let entry = self
                    .outbound
                    .iter_mut()
                    .find(|e| e.packet == *packet)
                    .ok_or(ModelError::Unknown)?;
                entry.last_pubrel_generation = Some(self.generation);
                self.active_write = Some(ActiveWrite::PubRel(*packet));
            }
            Record::BeginPubRec { packet } | Record::BeginPubComp { packet } => {
                self.require_active()?;
                self.require_no_write()?;
                let ack = *self.inbound_acks.front().ok_or(ModelError::Unknown)?;
                let kind = if matches!(record, Record::BeginPubRec { .. }) {
                    AckKind::PubRec
                } else {
                    AckKind::PubComp
                };
                if ack.packet != *packet || ack.kind != kind {
                    return Err(ModelError::Ordering);
                }
                if let Some(entry) = self
                    .inbound
                    .iter_mut()
                    .find(|e| e.packet == *packet && Some(e.delivery) == ack.owner)
                {
                    match kind {
                        AckKind::PubRec => entry.pubrec_attempted = true,
                        AckKind::PubComp => entry.pubcomp_attempted = true,
                    }
                }
                self.active_write = Some(ActiveWrite::InboundAck(ack));
            }
            Record::CompleteWrite => {
                self.require_active()?;
                let active = self.active_write.take().ok_or(ModelError::State)?;
                match active {
                    ActiveWrite::Publish(packet) => {
                        let entry = self
                            .outbound
                            .iter_mut()
                            .find(|e| e.packet == packet)
                            .ok_or(ModelError::Unknown)?;
                        entry.stage = OutStage::AwaitPubRec;
                    }
                    ActiveWrite::PubRel(packet) => {
                        let entry = self
                            .outbound
                            .iter_mut()
                            .find(|e| e.packet == packet)
                            .ok_or(ModelError::Unknown)?;
                        entry.stage = OutStage::AwaitPubComp;
                    }
                    ActiveWrite::InboundAck(ack) => {
                        if self.inbound_acks.pop_front() != Some(ack) {
                            return Err(ModelError::Ordering);
                        }
                        if ack.kind == AckKind::PubComp
                            && let Some(position) = self.inbound.iter().position(|e| {
                                e.packet == ack.packet
                                    && Some(e.delivery) == ack.owner
                                    && e.released
                            })
                        {
                            self.inbound.remove(position);
                        }
                    }
                }
            }
            Record::PubRec { packet, reason } => {
                self.require_active()?;
                self.require_no_write()?;
                let valid = match self.version {
                    Version::V311 => *reason == 0,
                    Version::V5 => matches!(
                        *reason,
                        0x00 | 0x10 | 0x80 | 0x83 | 0x87 | 0x90 | 0x91 | 0x97 | 0x99
                    ),
                };
                if !valid {
                    return Err(ModelError::Invalid);
                }
                let position = self
                    .outbound
                    .iter()
                    .position(|e| e.packet == *packet && e.stage == OutStage::AwaitPubRec)
                    .ok_or(ModelError::Unknown)?;
                if *reason >= 0x80 {
                    let entry = self.outbound.remove(position).ok_or(ModelError::Unknown)?;
                    self.outcomes
                        .insert(entry.operation, Outcome::Rejected { reason: *reason });
                } else {
                    self.next_pubrec_order = self
                        .next_pubrec_order
                        .checked_add(1)
                        .ok_or(ModelError::Exhausted)?;
                    let entry = self.outbound.get_mut(position).ok_or(ModelError::Unknown)?;
                    entry.pubrec_order = Some(self.next_pubrec_order);
                    entry.stage = OutStage::PubRelReady;
                }
            }
            Record::PubComp { packet, reason } => {
                self.require_active()?;
                self.require_no_write()?;
                if *reason != 0 && !(self.version == Version::V5 && *reason == 0x92) {
                    return Err(ModelError::Invalid);
                }
                let position = self
                    .outbound
                    .iter()
                    .position(|e| e.packet == *packet && e.stage == OutStage::AwaitPubComp)
                    .ok_or(ModelError::Unknown)?;
                let entry = self.outbound.remove(position).ok_or(ModelError::Unknown)?;
                let outcome = if *reason == 0 {
                    Outcome::Published
                } else {
                    Outcome::UnknownEffect {
                        reason: Some(*reason),
                        may_have_been_sent: true,
                    }
                };
                self.outcomes.insert(entry.operation, outcome);
            }
            Record::InboundPublish {
                packet,
                delivery,
                topic,
                payload,
            } => {
                self.require_active()?;
                self.require_no_write()?;
                if *packet == 0 || !mqtt_proto::topic::is_valid_topic_name(topic) {
                    return Err(ModelError::Invalid);
                }
                if self.inbound_acks.len() >= self.max_in_flight {
                    return Err(ModelError::Capacity);
                }
                let prior = self.inbound.iter().position(|e| e.packet == *packet);
                if let Some(position) = prior {
                    let entry = &self.inbound[position];
                    if !entry.released {
                        if entry.delivery != *delivery
                            || !entry
                                .message
                                .as_ref()
                                .is_some_and(|(t, p)| t == topic && p == payload)
                        {
                            return Err(ModelError::Invalid);
                        }
                        self.inbound_acks.push_back(PendingAck {
                            packet: *packet,
                            kind: AckKind::PubRec,
                            reason: 0,
                            owner: Some(*delivery),
                        });
                        return Ok(());
                    }
                    if !entry.pubcomp_attempted {
                        return Err(ModelError::State);
                    }
                }
                if *delivery == 0 || *delivery <= self.last_delivery {
                    return Err(ModelError::Invalid);
                }
                let (count, bytes) = self.inbound_content()?;
                let size = bytes
                    .checked_add(topic.len())
                    .and_then(|n| n.checked_add(payload.len()))
                    .ok_or(ModelError::Capacity)?;
                if count >= self.max_in_flight
                    || size > self.max_bytes
                    || self.inbound.len() - usize::from(prior.is_some()) >= self.max_in_flight
                {
                    return Err(ModelError::Capacity);
                }
                if let Some(position) = prior {
                    self.inbound.remove(position);
                }
                self.last_delivery = *delivery;
                self.inbound.push_back(Inbound {
                    packet: *packet,
                    delivery: *delivery,
                    message: Some((topic.clone(), payload.clone())),
                    pubrec_attempted: false,
                    released: false,
                    pubcomp_attempted: false,
                });
                self.inbound_acks.push_back(PendingAck {
                    packet: *packet,
                    kind: AckKind::PubRec,
                    reason: 0,
                    owner: Some(*delivery),
                });
            }
            Record::InboundPubRel { packet, reason } => {
                self.require_active()?;
                self.require_no_write()?;
                if *packet == 0
                    || (*reason != 0 && !(self.version == Version::V5 && *reason == 0x92))
                {
                    return Err(ModelError::Invalid);
                }
                if self.inbound_acks.len() >= self.max_in_flight {
                    return Err(ModelError::Capacity);
                }
                let mut owner = None;
                if let Some(entry) = self.inbound.iter_mut().find(|e| e.packet == *packet) {
                    if !entry.pubrec_attempted {
                        return Err(ModelError::State);
                    }
                    if !entry.released {
                        let (topic, payload) = entry.message.take().ok_or(ModelError::State)?;
                        if self
                            .deliveries
                            .insert(
                                entry.delivery,
                                Delivery {
                                    delivery: entry.delivery,
                                    topic,
                                    payload,
                                    kind: DeliveryKind::Published,
                                },
                            )
                            .is_some()
                        {
                            return Err(ModelError::Invalid);
                        }
                        entry.released = true;
                    }
                    owner = Some(entry.delivery);
                }
                let ack_reason = if owner.is_none() && self.version == Version::V5 {
                    0x92
                } else {
                    0
                };
                self.inbound_acks.push_back(PendingAck {
                    packet: *packet,
                    kind: AckKind::PubComp,
                    reason: ack_reason,
                    owner,
                });
            }
            Record::AckDelivery { delivery } => {
                self.deliveries
                    .remove(delivery)
                    .ok_or(ModelError::Unknown)?;
            }
            Record::AckOutcome { operation } => {
                self.outcomes.remove(operation).ok_or(ModelError::Unknown)?;
            }
            Record::BeginInput => {
                if self.fenced || self.connection == Connection::Detached {
                    return Err(ModelError::State);
                }
                self.input_pending = true;
            }
            Record::EndInput => {
                if self.fenced || self.connection == Connection::Detached || !self.input_pending {
                    return Err(ModelError::State);
                }
                self.input_pending = false;
            }
            Record::FenceSession => {
                if self.fenced || self.connection != Connection::Detached || self.input_pending {
                    return Err(ModelError::State);
                }
                self.fenced = true;
            }
            Record::MarkInputUncertain => {
                if self.connection == Connection::Detached && !self.input_pending {
                    return Err(ModelError::State);
                }
                self.input_pending = false;
                self.input_uncertain = true;
                self.fenced = true;
                self.connection = Connection::Detached;
                self.active_write = None;
                self.inbound_acks.clear();
            }
            Record::AckInputUncertain => {
                if !self.fenced || self.connection != Connection::Detached || !self.input_uncertain
                {
                    return Err(ModelError::State);
                }
                self.input_uncertain = false;
            }
            Record::RecoverHeld { packet } => {
                if !self.fenced || self.connection != Connection::Detached {
                    return Err(ModelError::State);
                }
                let position = self
                    .inbound
                    .iter()
                    .position(|e| e.packet == *packet && e.message.is_some())
                    .ok_or(ModelError::Unknown)?;
                let entry = self.inbound.remove(position).ok_or(ModelError::Unknown)?;
                let (topic, payload) = entry.message.ok_or(ModelError::State)?;
                if self
                    .deliveries
                    .insert(
                        entry.delivery,
                        Delivery {
                            delivery: entry.delivery,
                            topic,
                            payload,
                            kind: DeliveryKind::Recovered {
                                pubrec_may_have_been_sent: entry.pubrec_attempted,
                            },
                        },
                    )
                    .is_some()
                {
                    return Err(ModelError::Invalid);
                }
            }
            Record::AbandonOutbound { packet } => {
                if !self.fenced || self.connection != Connection::Detached {
                    return Err(ModelError::State);
                }
                let position = self
                    .outbound
                    .iter()
                    .position(|e| e.packet == *packet)
                    .ok_or(ModelError::Unknown)?;
                let entry = self.outbound.remove(position).ok_or(ModelError::Unknown)?;
                if !self.quarantined_packets.contains(&entry.packet) {
                    self.quarantined_packets.push(entry.packet);
                }
                self.outcomes.insert(
                    entry.operation,
                    Outcome::UnknownEffect {
                        reason: None,
                        may_have_been_sent: entry.publish_order.is_some(),
                    },
                );
            }
            Record::Reset => {
                if !self.fenced
                    || self.connection != Connection::Detached
                    || !self.outbound.is_empty()
                    || !self.deliveries.is_empty()
                    || !self.outcomes.is_empty()
                    || self.input_uncertain
                    || self.inbound.iter().any(|entry| entry.message.is_some())
                {
                    return Err(ModelError::State);
                }
                self.inbound.clear();
                self.known_session = false;
                self.persistent = false;
                self.fenced = false;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn apply(state: &mut DurableModel, records: &mut Vec<Record>, record: Record) {
        *state = state.prepare(&record).unwrap();
        records.push(record);
    }

    fn replay(version: Version, records: &[Record]) -> DurableModel {
        let mut model = DurableModel::new(version, 8, 1024).unwrap();
        for record in records {
            model = model.prepare(record).unwrap();
        }
        model
    }

    fn connected(version: Version) -> (DurableModel, Vec<Record>) {
        let mut state = DurableModel::new(version, 8, 1024).unwrap();
        let mut records = Vec::new();
        apply(
            &mut state,
            &mut records,
            Record::Connect {
                clean: false,
                expiry: (version == Version::V5).then_some(u32::MAX),
            },
        );
        apply(
            &mut state,
            &mut records,
            Record::Connack {
                present: false,
                expiry_override: None,
            },
        );
        (state, records)
    }

    fn published_prefix() -> Vec<Record> {
        let (_, mut records) = connected(Version::V311);
        records.extend([
            Record::Admit {
                operation: 100,
                packet: 7,
                topic: "topic".into(),
                payload: vec![1],
            },
            Record::BeginPublish { packet: 7 },
            Record::CompleteWrite,
            Record::PubRec {
                packet: 7,
                reason: 0,
            },
            Record::BeginPubRel { packet: 7 },
            Record::CompleteWrite,
            Record::PubComp {
                packet: 7,
                reason: 0,
            },
        ]);
        records
    }

    #[test]
    fn abandoned_packet_id_stays_quarantined_until_a_fresh_connack() {
        for version in [Version::V311, Version::V5] {
            let mut state = DurableModel::new(version, 8, 1024).unwrap();
            let mut records = Vec::new();
            apply(
                &mut state,
                &mut records,
                Record::Connect {
                    clean: false,
                    expiry: (version == Version::V5).then_some(u32::MAX),
                },
            );
            apply(
                &mut state,
                &mut records,
                Record::Connack {
                    present: false,
                    expiry_override: None,
                },
            );
            apply(
                &mut state,
                &mut records,
                Record::Admit {
                    operation: 1,
                    packet: 1,
                    topic: "out".into(),
                    payload: vec![1],
                },
            );
            apply(&mut state, &mut records, Record::BeginPublish { packet: 1 });
            apply(&mut state, &mut records, Record::CompleteWrite);
            // An attempted PUBLISH without a recorded PUBREC is fenced on
            // retirement, and its identifier is quarantined once abandoned.
            apply(&mut state, &mut records, Record::Retire);
            if version == Version::V5 {
                // Only MQTT 5 can terminally reject a written PUBLISH, so only
                // there is an ambiguity to fence automatically.
                assert!(state.is_fenced());
            } else {
                apply(&mut state, &mut records, Record::FenceSession);
            }
            apply(
                &mut state,
                &mut records,
                Record::AbandonOutbound { packet: 1 },
            );
            apply(
                &mut state,
                &mut records,
                Record::AckOutcome { operation: 1 },
            );
            assert_eq!(state.next_packet_id().unwrap(), 2, "{version:?}");
            apply(&mut state, &mut records, Record::Reset);
            assert_eq!(
                state.next_packet_id().unwrap(),
                2,
                "a reset alone must not release an abandoned identifier ({version:?})"
            );
            apply(
                &mut state,
                &mut records,
                Record::Connect {
                    clean: true,
                    expiry: (version == Version::V5).then_some(u32::MAX),
                },
            );
            apply(
                &mut state,
                &mut records,
                Record::Connack {
                    present: false,
                    expiry_override: None,
                },
            );
            assert_eq!(
                state.next_packet_id().unwrap(),
                1,
                "a validated fresh session releases the quarantine ({version:?})"
            );
            // The replayed prefix reproduces the same decision.
            assert_eq!(replay(version, &records).next_packet_id().unwrap(), 1);
        }
    }

    #[test]
    fn replay_every_outbound_prefix_preserves_admission_attempt_and_outcome() {
        let records = published_prefix();
        for end in 0..=records.len() {
            let mut state = replay(Version::V311, &records[..end]);
            if end >= 3 && end < records.len() {
                let entry = state.outbound.front().expect("admitted operation");
                assert_eq!(entry.operation, 100, "prefix {end}");
                assert_eq!(entry.publish_order.is_some(), end >= 4, "prefix {end}");
            }
            if end == records.len() {
                assert_eq!(state.outcomes.get(&100), Some(&Outcome::Published));
                assert!(state.outbound.is_empty());
            }
            state = state.prepare(&Record::CrashBoundary).unwrap();
            if end == 1 {
                assert!(state.is_fenced(), "CONNECT outcome was unknown");
            }
            if end >= 3 && end < records.len() {
                assert_eq!(state.outbound.front().unwrap().operation, 100);
            }
            if end == records.len() {
                assert_eq!(state.outcomes.get(&100), Some(&Outcome::Published));
                state = state
                    .prepare(&Record::AckOutcome { operation: 100 })
                    .unwrap();
                assert!(state.outcomes.is_empty());
            }
        }
    }

    #[test]
    fn replay_resumes_outbound_in_order_and_preserves_attempt_flags() {
        let (mut state, mut records) = connected(Version::V311);
        apply(
            &mut state,
            &mut records,
            Record::Admit {
                operation: 1,
                packet: 1,
                topic: "a".into(),
                payload: vec![],
            },
        );
        apply(
            &mut state,
            &mut records,
            Record::Admit {
                operation: 2,
                packet: 2,
                topic: "b".into(),
                payload: vec![],
            },
        );
        apply(&mut state, &mut records, Record::BeginPublish { packet: 1 });
        apply(&mut state, &mut records, Record::CrashBoundary);
        apply(
            &mut state,
            &mut records,
            Record::Connect {
                clean: false,
                expiry: None,
            },
        );
        apply(
            &mut state,
            &mut records,
            Record::Connack {
                present: true,
                expiry_override: None,
            },
        );
        assert_eq!(
            state.next_outbound().unwrap(),
            Some(NextOutbound::Publish {
                packet: 1,
                dup: true
            })
        );
        assert!(matches!(
            state.prepare(&Record::BeginPublish { packet: 2 }),
            Err(ModelError::Ordering)
        ));
        apply(&mut state, &mut records, Record::BeginPublish { packet: 1 });
        apply(&mut state, &mut records, Record::CompleteWrite);
        assert_eq!(
            state.next_outbound().unwrap(),
            Some(NextOutbound::Publish {
                packet: 2,
                dup: false
            })
        );
        assert_eq!(state, replay(Version::V311, &records));
    }

    #[test]
    fn inbound_delivery_survives_every_restart_until_explicit_ack() {
        let (mut state, mut records) = connected(Version::V311);
        let inbound = Record::InboundPublish {
            packet: 9,
            delivery: 42,
            topic: "in".into(),
            payload: vec![3],
        };
        apply(&mut state, &mut records, inbound.clone());
        assert!(state.deliveries().is_empty());
        apply(&mut state, &mut records, inbound); // duplicate PUBLISH
        apply(&mut state, &mut records, Record::BeginPubRec { packet: 9 });
        apply(&mut state, &mut records, Record::CompleteWrite);
        apply(
            &mut state,
            &mut records,
            Record::InboundPubRel {
                packet: 9,
                reason: 0,
            },
        );
        assert_eq!(state.deliveries().get(&42).unwrap().payload, vec![3]);
        for _ in 0..2 {
            apply(&mut state, &mut records, Record::CrashBoundary);
            assert_eq!(state.deliveries().get(&42).unwrap().topic, "in");
            apply(
                &mut state,
                &mut records,
                Record::Connect {
                    clean: false,
                    expiry: None,
                },
            );
            apply(
                &mut state,
                &mut records,
                Record::Connack {
                    present: true,
                    expiry_override: None,
                },
            );
            apply(
                &mut state,
                &mut records,
                Record::InboundPubRel {
                    packet: 9,
                    reason: 0,
                },
            );
            assert_eq!(state.deliveries().len(), 1);
        }
        apply(&mut state, &mut records, Record::BeginPubComp { packet: 9 });
        apply(&mut state, &mut records, Record::CompleteWrite);
        assert!(state.inbound.is_empty());
        apply(&mut state, &mut records, Record::CrashBoundary);
        assert_eq!(state.deliveries().get(&42).unwrap().payload, vec![3]);
        apply(
            &mut state,
            &mut records,
            Record::AckDelivery { delivery: 42 },
        );
        assert!(state.deliveries().is_empty());
        assert_eq!(state, replay(Version::V311, &records));
    }

    #[test]
    fn packet_id_reuse_does_not_replace_unacknowledged_delivery() {
        let (mut state, mut records) = connected(Version::V311);
        apply(
            &mut state,
            &mut records,
            Record::InboundPublish {
                packet: 7,
                delivery: 1,
                topic: "old".into(),
                payload: vec![1],
            },
        );
        apply(&mut state, &mut records, Record::BeginPubRec { packet: 7 });
        apply(&mut state, &mut records, Record::CompleteWrite);
        apply(
            &mut state,
            &mut records,
            Record::InboundPubRel {
                packet: 7,
                reason: 0,
            },
        );
        apply(&mut state, &mut records, Record::BeginPubComp { packet: 7 });
        apply(&mut state, &mut records, Record::CompleteWrite);
        apply(
            &mut state,
            &mut records,
            Record::InboundPublish {
                packet: 7,
                delivery: 2,
                topic: "new".into(),
                payload: vec![2],
            },
        );
        apply(&mut state, &mut records, Record::BeginPubRec { packet: 7 });
        apply(&mut state, &mut records, Record::CompleteWrite);
        apply(
            &mut state,
            &mut records,
            Record::InboundPubRel {
                packet: 7,
                reason: 0,
            },
        );
        assert_eq!(state.deliveries().get(&1).unwrap().topic, "old");
        assert_eq!(state.deliveries().get(&2).unwrap().topic, "new");
        apply(
            &mut state,
            &mut records,
            Record::AckDelivery { delivery: 1 },
        );
        assert!(state.deliveries().contains_key(&2));
        assert_eq!(state, replay(Version::V311, &records));
    }

    #[test]
    fn lost_connect_fences_old_session_and_explicit_recovery_keeps_effects() {
        let (mut state, mut records) = connected(Version::V311);
        apply(
            &mut state,
            &mut records,
            Record::Admit {
                operation: 1,
                packet: 1,
                topic: "a".into(),
                payload: vec![],
            },
        );
        apply(&mut state, &mut records, Record::BeginPublish { packet: 1 });
        apply(&mut state, &mut records, Record::CompleteWrite);
        apply(
            &mut state,
            &mut records,
            Record::InboundPublish {
                packet: 2,
                delivery: 3,
                topic: "b".into(),
                payload: vec![2],
            },
        );
        apply(&mut state, &mut records, Record::BeginPubRec { packet: 2 });
        apply(&mut state, &mut records, Record::CompleteWrite);
        apply(&mut state, &mut records, Record::Retire);
        apply(
            &mut state,
            &mut records,
            Record::Connect {
                clean: false,
                expiry: None,
            },
        );
        apply(&mut state, &mut records, Record::CrashBoundary);
        assert!(state.is_fenced());
        assert!(
            state
                .prepare(&Record::Connect {
                    clean: false,
                    expiry: None
                })
                .is_err()
        );
        assert!(state.prepare(&Record::Reset).is_err());
        apply(&mut state, &mut records, Record::RecoverHeld { packet: 2 });
        assert_eq!(
            state.deliveries().get(&3).unwrap().kind,
            DeliveryKind::Recovered {
                pubrec_may_have_been_sent: true
            }
        );
        apply(
            &mut state,
            &mut records,
            Record::AbandonOutbound { packet: 1 },
        );
        assert_eq!(
            state.outcomes().get(&1),
            Some(&Outcome::UnknownEffect {
                reason: None,
                may_have_been_sent: true
            })
        );
        assert!(state.prepare(&Record::Reset).is_err());
        apply(
            &mut state,
            &mut records,
            Record::AckDelivery { delivery: 3 },
        );
        apply(
            &mut state,
            &mut records,
            Record::AckOutcome { operation: 1 },
        );
        apply(&mut state, &mut records, Record::Reset);
        assert!(!state.is_fenced());
        assert_eq!(state, replay(Version::V311, &records));
    }

    #[test]
    fn input_intent_fences_unreconciled_reads_across_restart() {
        for version in [Version::V311, Version::V5] {
            let (mut state, mut records) = connected(version);
            apply(&mut state, &mut records, Record::BeginInput);
            assert!(state.input_pending());
            apply(&mut state, &mut records, Record::CrashBoundary);
            assert!(state.is_fenced() && state.input_uncertain());
            assert!(!state.input_pending());
            assert!(
                state
                    .prepare(&Record::Connect {
                        clean: false,
                        expiry: (version == Version::V5).then_some(u32::MAX)
                    })
                    .is_err()
            );
            assert_eq!(state, replay(version, &records));
            let (mut state, mut records) = connected(version);
            apply(&mut state, &mut records, Record::BeginInput);
            apply(&mut state, &mut records, Record::EndInput);
            apply(&mut state, &mut records, Record::CrashBoundary);
            assert!(!state.is_fenced() && !state.input_uncertain());
            assert_eq!(state, replay(version, &records));
        }
    }

    #[test]
    fn uncertain_input_requires_explicit_ack_before_reset_after_restart() {
        let (mut state, mut records) = connected(Version::V311);
        apply(&mut state, &mut records, Record::MarkInputUncertain);
        apply(&mut state, &mut records, Record::CrashBoundary);
        assert!(state.is_fenced() && state.input_uncertain());
        assert!(state.prepare(&Record::Reset).is_err());
        apply(&mut state, &mut records, Record::AckInputUncertain);
        assert!(!state.input_uncertain());
        assert!(state.is_fenced());
        apply(&mut state, &mut records, Record::Reset);
        assert!(!state.is_fenced());
        assert_eq!(state, replay(Version::V311, &records));
    }

    #[test]
    fn finite_expiry_fences_broker_unresolved_state_on_crash() {
        let mut state = DurableModel::new(Version::V5, 8, 1024).unwrap();
        let mut records = Vec::new();
        apply(
            &mut state,
            &mut records,
            Record::Connect {
                clean: false,
                expiry: Some(60),
            },
        );
        apply(
            &mut state,
            &mut records,
            Record::Connack {
                present: false,
                expiry_override: None,
            },
        );
        apply(
            &mut state,
            &mut records,
            Record::InboundPublish {
                packet: 1,
                delivery: 1,
                topic: "x".into(),
                payload: vec![],
            },
        );
        apply(&mut state, &mut records, Record::CrashBoundary);
        assert!(state.is_fenced());
        assert!(
            state
                .prepare(&Record::Connect {
                    clean: false,
                    expiry: Some(60)
                })
                .is_err()
        );
        apply(&mut state, &mut records, Record::RecoverHeld { packet: 1 });
        assert_eq!(
            state.deliveries().get(&1).unwrap().kind,
            DeliveryKind::Recovered {
                pubrec_may_have_been_sent: false
            }
        );
    }

    #[test]
    fn invalid_records_do_not_mutate_and_limits_include_unacknowledged_effects() {
        let mut state = DurableModel::new(Version::V311, 1, 4).unwrap();
        state = state
            .prepare(&Record::Connect {
                clean: false,
                expiry: None,
            })
            .unwrap();
        state = state
            .prepare(&Record::Connack {
                present: false,
                expiry_override: None,
            })
            .unwrap();
        state = state
            .prepare(&Record::Admit {
                operation: 1,
                packet: 1,
                topic: "a".into(),
                payload: vec![1],
            })
            .unwrap();
        let before = state.clone();
        assert!(
            state
                .prepare(&Record::Admit {
                    operation: 2,
                    packet: 2,
                    topic: "b".into(),
                    payload: vec![]
                })
                .is_err()
        );
        assert_eq!(state, before);
        state = state.prepare(&Record::BeginPublish { packet: 1 }).unwrap();
        state = state.prepare(&Record::CompleteWrite).unwrap();
        state = state
            .prepare(&Record::PubRec {
                packet: 1,
                reason: 0,
            })
            .unwrap();
        state = state.prepare(&Record::BeginPubRel { packet: 1 }).unwrap();
        state = state.prepare(&Record::CompleteWrite).unwrap();
        state = state
            .prepare(&Record::PubComp {
                packet: 1,
                reason: 0,
            })
            .unwrap();
        assert!(matches!(
            state.prepare(&Record::Admit {
                operation: 2,
                packet: 2,
                topic: "b".into(),
                payload: vec![]
            }),
            Err(ModelError::Capacity)
        ));
        state = state.prepare(&Record::AckOutcome { operation: 1 }).unwrap();
        assert!(
            state
                .prepare(&Record::Admit {
                    operation: 2,
                    packet: 2,
                    topic: "b".into(),
                    payload: vec![]
                })
                .is_ok()
        );
    }

    #[test]
    fn unknown_pubrel_has_version_specific_reason_without_delivery() {
        for (version, reason) in [(Version::V311, 0), (Version::V5, 0x92)] {
            let (mut state, mut records) = connected(version);
            apply(
                &mut state,
                &mut records,
                Record::InboundPubRel {
                    packet: 77,
                    reason: 0,
                },
            );
            assert!(state.deliveries().is_empty());
            assert_eq!(
                state.next_inbound_ack().unwrap(),
                Some(PendingAck {
                    packet: 77,
                    kind: AckKind::PubComp,
                    reason,
                    owner: None
                })
            );
            apply(
                &mut state,
                &mut records,
                Record::BeginPubComp { packet: 77 },
            );
            apply(&mut state, &mut records, Record::CompleteWrite);
            assert!(state.deliveries().is_empty());
            assert!(state.next_inbound_ack().unwrap().is_none());
            assert_eq!(state, replay(version, &records));
        }
    }

    #[test]
    fn ack_queue_is_fifo_bounded_and_recreated_on_retransmission() {
        let mut state = DurableModel::new(Version::V311, 2, 1024).unwrap();
        let mut records = Vec::new();
        apply(
            &mut state,
            &mut records,
            Record::Connect {
                clean: false,
                expiry: None,
            },
        );
        apply(
            &mut state,
            &mut records,
            Record::Connack {
                present: false,
                expiry_override: None,
            },
        );
        let publish = Record::InboundPublish {
            packet: 1,
            delivery: 1,
            topic: "x".into(),
            payload: vec![1],
        };
        apply(&mut state, &mut records, publish.clone());
        apply(&mut state, &mut records, publish.clone());
        assert!(matches!(state.prepare(&publish), Err(ModelError::Capacity)));
        assert!(matches!(
            state.prepare(&Record::BeginPubComp { packet: 1 }),
            Err(ModelError::Ordering)
        ));
        apply(&mut state, &mut records, Record::BeginPubRec { packet: 1 });
        apply(&mut state, &mut records, Record::CompleteWrite);
        apply(&mut state, &mut records, Record::CrashBoundary);
        apply(
            &mut state,
            &mut records,
            Record::Connect {
                clean: false,
                expiry: None,
            },
        );
        apply(
            &mut state,
            &mut records,
            Record::Connack {
                present: true,
                expiry_override: None,
            },
        );
        assert!(state.next_inbound_ack().unwrap().is_none());
        apply(&mut state, &mut records, publish);
        assert_eq!(
            state.next_inbound_ack().unwrap().unwrap().kind,
            AckKind::PubRec
        );
        // Replay with identical configured limits.
        let mut restored = DurableModel::new(Version::V311, 2, 1024).unwrap();
        for record in &records {
            restored = restored.prepare(record).unwrap();
        }
        assert_eq!(state, restored);
    }

    #[test]
    fn connack_expiry_override_is_recorded_and_fences_finite_restart() {
        let mut state = DurableModel::new(Version::V5, 2, 1024).unwrap();
        state = state
            .prepare(&Record::Connect {
                clean: false,
                expiry: Some(u32::MAX),
            })
            .unwrap();
        state = state
            .prepare(&Record::Connack {
                present: false,
                expiry_override: Some(5),
            })
            .unwrap();
        state = state
            .prepare(&Record::InboundPublish {
                packet: 1,
                delivery: 1,
                topic: "x".into(),
                payload: vec![],
            })
            .unwrap();
        state = state.prepare(&Record::CrashBoundary).unwrap();
        assert!(state.is_fenced());
        let mut invalid = DurableModel::new(Version::V5, 2, 1024).unwrap();
        invalid = invalid
            .prepare(&Record::Connect {
                clean: false,
                expiry: Some(0),
            })
            .unwrap();
        assert!(matches!(
            invalid.prepare(&Record::Connack {
                present: false,
                expiry_override: Some(1)
            }),
            Err(ModelError::Invalid)
        ));
        let mut v311 = DurableModel::new(Version::V311, 2, 1024).unwrap();
        v311 = v311
            .prepare(&Record::Connect {
                clean: false,
                expiry: None,
            })
            .unwrap();
        assert!(matches!(
            v311.prepare(&Record::Connack {
                present: false,
                expiry_override: Some(0)
            }),
            Err(ModelError::Invalid)
        ));
    }
}
