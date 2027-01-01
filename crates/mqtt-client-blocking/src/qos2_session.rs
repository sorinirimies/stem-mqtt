//! Internal, staged QoS 2 session state machine. A private TCP adapter can
//! couple it to a retired/rebound socket; it is not exposed by Client or FFI.
//! Broker expiry timing and complete production session integration remain
//! unimplemented.
//!
//! The generation barrier here is a *caller assertion*: `retirement_complete`
//! must not be called until all old foreign I/O is actually quiescent. It is not
//! itself capable of cancelling or joining a socket operation.

use crate::MqttVersion;
use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const MAX_IN_FLIGHT: usize = 4096;
const MAX_LOGICAL_BYTES: usize = 16 * 1024 * 1024;

// IDs are process-local capabilities, not durable or transferable tokens.
// This counter is never reset or wrapped during the life of this loaded module.
static NEXT_OWNER: Mutex<u64> = Mutex::new(0);

fn next_owner(counter: &Mutex<u64>) -> Result<u64, SessionError> {
    let mut previous = counter.lock().map_err(|_| SessionError::OwnerUnavailable)?;
    let next = previous
        .checked_add(1)
        .ok_or(SessionError::OwnerExhausted)?;
    *previous = next;
    Ok(next)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Lease(u64, u64);

impl Lease {
    pub(crate) fn owns(self, ticket: Ticket) -> bool {
        self.1 == ticket.1
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Ticket(u64, u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Transport {
    Detached,
    Connecting {
        lease: Lease,
        clean_start: bool,
        requested_expiry: Option<u32>,
    },
    Active(Lease),
    Retiring(Lease),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SessionError {
    InvalidLimits,
    OwnerExhausted,
    OwnerUnavailable,
    WrongLeaseOrState,
    GenerationExhausted,
    TicketExhausted,
    OrderExhausted,
    WriteInProgress,
    WrongWriteOrder,
    Capacity,
    PacketIdsExhausted,
    UnknownPacket,
    UnexpectedPacket,
    InvalidReason,
    InvalidSessionPresent,
    SessionLost,
    ResetRequired,
    InboundFenced,
    InvalidPacketId,
    UnresolvedInbound,
    AmbiguousInboundReuse,
    InvalidTopic,
    InvalidExpiry,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteKind {
    Publish,
    PubRel,
    PubRec,
    PubComp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WriteKey {
    id: u16,
    ticket: Ticket,
    kind: WriteKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Admission {
    pub(crate) id: u16,
    pub(crate) ticket: Ticket,
}

/// A scheduling descriptor, not a wire-send authorization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReplayItem {
    Publish { id: u16, ticket: Ticket, dup: bool },
    PubRel { id: u16, ticket: Ticket },
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) enum SendAction {
    Publish {
        id: u16,
        ticket: Ticket,
        dup: bool,
        topic: String,
        payload: Vec<u8>,
    },
    PubRel {
        id: u16,
        ticket: Ticket,
    },
    PubRec {
        id: u16,
        ticket: Ticket,
        reason: u8,
    },
    PubComp {
        id: u16,
        ticket: Ticket,
        reason: u8,
    },
}

impl WriteKey {
    fn from_replay(action: &ReplayItem) -> Self {
        match action {
            ReplayItem::Publish { id, ticket, .. } => Self {
                id: *id,
                ticket: *ticket,
                kind: WriteKind::Publish,
            },
            ReplayItem::PubRel { id, ticket } => Self {
                id: *id,
                ticket: *ticket,
                kind: WriteKind::PubRel,
            },
        }
    }
}

impl std::fmt::Debug for SendAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Publish {
                id, ticket, dup, ..
            } => f
                .debug_struct("Publish")
                .field("id", id)
                .field("ticket", ticket)
                .field("dup", dup)
                .field("content", &"[REDACTED]")
                .finish(),
            Self::PubRel { id, ticket } => f
                .debug_struct("PubRel")
                .field("id", id)
                .field("ticket", ticket)
                .finish(),
            Self::PubRec { id, ticket, reason } => f
                .debug_struct("PubRec")
                .field("id", id)
                .field("ticket", ticket)
                .field("reason", reason)
                .finish(),
            Self::PubComp { id, ticket, reason } => f
                .debug_struct("PubComp")
                .field("id", id)
                .field("ticket", ticket)
                .field("reason", reason)
                .finish(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Discarded {
    pub(crate) id: u16,
    pub(crate) ticket: Ticket,
    /// False only if no write attempt was ever authorized for this exchange.
    pub(crate) may_have_been_sent: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PubRecOutcome {
    PubRelReady { id: u16, ticket: Ticket },
    Rejected { id: u16, reason: u8 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PubCompOutcome {
    Completed {
        id: u16,
    },
    /// A valid MQTT 5 Packet Identifier not found response does not prove delivery.
    UnknownEffect {
        id: u16,
        reason: u8,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    PublishReady,
    AwaitPubRec,
    PubRelReady,
    AwaitPubComp,
}

struct Outbound {
    id: u16,
    ticket: Ticket,
    topic: String,
    payload: Vec<u8>,
    stage: Stage,
    publish_order: Option<u64>,
    pubrec_order: Option<u64>,
    last_publish_lease: Option<Lease>,
    last_pubrel_lease: Option<Lease>,
}

/// User-owned data is delivered only after the matching PUBREL. Debug output
/// never includes topics or payloads.
#[derive(PartialEq, Eq)]
pub(crate) struct InboundMessage {
    pub id: u16,
    pub topic: String,
    pub payload: Vec<u8>,
}
impl std::fmt::Debug for InboundMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InboundMessage")
            .field("id", &self.id)
            .field("content", &"[REDACTED]")
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InboundStage {
    AwaitPubRel,
    PubCompReady,
}

struct InboundEntry {
    id: u16,
    exchange: Ticket,
    message: Option<InboundMessage>,
    stage: InboundStage,
    pubrec_attempted: bool,
    pubcomp_attempted: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct InboundAck {
    key: WriteKey,
    reason: u8,
    owner: Option<Ticket>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AckReady {
    pub id: u16,
    pub ticket: Ticket,
    pub kind: WriteKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReceiveOutcome {
    New,
    Duplicate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReleaseOutcome {
    Delivered,
    Duplicate,
    Unknown,
}

/// Experimental outbound/inbound QoS2 session model. No application should use this
/// until it is integrated with real transport fencing and independently reviewed.
pub(crate) struct SessionClient {
    owner: u64,
    version: MqttVersion,
    max_in_flight: usize,
    max_bytes: usize,
    logical_bytes: usize,
    next_id: u16,
    next_ticket: u64,
    next_publish_order: u64,
    next_pubrec_order: u64,
    generation: u64,
    transport: Transport,
    last_retired: Option<Lease>,
    known_session: bool,
    expiry_seconds: u32,
    connect_expiry_seconds: u32,
    retired_since: Option<Instant>,
    lost: bool,
    inbound_fenced: bool,
    inbound_bytes: usize,
    inbound_messages: usize,
    inbound: VecDeque<InboundEntry>,
    inbound_acks: VecDeque<InboundAck>,
    deliveries: VecDeque<InboundMessage>,
    active_write: Option<WriteKey>,
    replay_pending: VecDeque<WriteKey>,
    outbound: VecDeque<Outbound>,
}

impl SessionClient {
    pub(crate) fn new(
        version: MqttVersion,
        max_in_flight: usize,
        max_bytes: usize,
    ) -> Result<Self, SessionError> {
        if !(1..=MAX_IN_FLIGHT).contains(&max_in_flight)
            || !(1..=MAX_LOGICAL_BYTES).contains(&max_bytes)
        {
            return Err(SessionError::InvalidLimits);
        }
        let owner = next_owner(&NEXT_OWNER)?;
        Ok(Self {
            owner,
            version,
            max_in_flight,
            max_bytes,
            logical_bytes: 0,
            next_id: 0,
            next_ticket: 0,
            next_publish_order: 0,
            next_pubrec_order: 0,
            generation: 0,
            transport: Transport::Detached,
            last_retired: None,
            known_session: false,
            expiry_seconds: 0,
            connect_expiry_seconds: 0,
            retired_since: None,
            lost: false,
            inbound_fenced: false,
            inbound_bytes: 0,
            inbound_messages: 0,
            inbound: VecDeque::new(),
            inbound_acks: VecDeque::new(),
            deliveries: VecDeque::new(),
            active_write: None,
            replay_pending: VecDeque::new(),
            outbound: VecDeque::new(),
        })
    }

    /// Absent MQTT 5 Session Expiry Interval means zero. MQTT 3.1.1 uses
    /// Clean Session to decide whether state survives disconnection.
    pub(crate) fn begin_transport(&mut self, clean_start: bool) -> Result<Lease, SessionError> {
        self.begin_transport_with_expiry(clean_start, None)
    }

    pub(crate) fn begin_transport_with_expiry(
        &mut self,
        clean_start: bool,
        requested_expiry: Option<u32>,
    ) -> Result<Lease, SessionError> {
        self.begin_transport_with_expiry_at(clean_start, requested_expiry, Instant::now())
    }

    fn begin_transport_with_expiry_at(
        &mut self,
        clean_start: bool,
        requested_expiry: Option<u32>,
        now: Instant,
    ) -> Result<Lease, SessionError> {
        if !self.version.is_v5() && requested_expiry.is_some() {
            return Err(SessionError::InvalidExpiry);
        }
        if self.transport != Transport::Detached {
            return Err(SessionError::WrongLeaseOrState);
        }
        self.expire_session_at(now);
        if self.lost
            || (!self.known_session
                && (!self.inbound.is_empty()
                    || self
                        .outbound
                        .iter()
                        .any(|entry| entry.publish_order.is_some())))
            || (clean_start
                && (!self.inbound.is_empty()
                    || self.outbound.iter().any(|e| e.publish_order.is_some())))
        {
            return Err(SessionError::ResetRequired);
        }
        let generation = self
            .generation
            .checked_add(1)
            .ok_or(SessionError::GenerationExhausted)?;
        let lease = Lease(generation, self.owner);
        self.generation = generation;
        self.transport = Transport::Connecting {
            lease,
            clean_start,
            requested_expiry,
        };
        Ok(lease)
    }

    pub(crate) fn is_connecting(&self, lease: Lease) -> bool {
        matches!(self.transport, Transport::Connecting { lease: current, .. } if current == lease)
    }

    /// Applies a successful CONNACK. The returned descriptors must be started
    /// in order with `begin_write`; they are not permission to write directly.
    /// Retried PUBLISHes follow actual first-send order, PUBRELs follow PUBREC
    /// receipt order, and never-attempted PUBLISHes follow after both groups.
    /// Descriptors do not contain payloads or authorize external I/O.
    pub(crate) fn accept_connack(
        &mut self,
        lease: Lease,
        present: bool,
    ) -> Result<Vec<ReplayItem>, SessionError> {
        self.accept_connack_with_expiry(lease, present, None)
    }

    /// CONNACK can override the MQTT 5 CONNECT expiry; an omitted override
    /// retains the request. Parsing duplicate/invalid properties is external.
    pub(crate) fn accept_connack_with_expiry(
        &mut self,
        lease: Lease,
        present: bool,
        override_expiry: Option<u32>,
    ) -> Result<Vec<ReplayItem>, SessionError> {
        self.accept_connack_with_expiry_at(lease, present, override_expiry, Instant::now())
    }

    fn accept_connack_with_expiry_at(
        &mut self,
        lease: Lease,
        present: bool,
        override_expiry: Option<u32>,
        now: Instant,
    ) -> Result<Vec<ReplayItem>, SessionError> {
        let Transport::Connecting {
            lease: expected,
            clean_start,
            requested_expiry,
        } = self.transport
        else {
            return Err(SessionError::WrongLeaseOrState);
        };
        if lease != expected {
            return Err(SessionError::WrongLeaseOrState);
        }
        if !self.version.is_v5() && override_expiry.is_some() {
            return Err(SessionError::InvalidExpiry);
        }
        self.expire_session_at(now);
        if self.lost {
            return Err(SessionError::SessionLost);
        }
        if present && (clean_start || !self.known_session) {
            return Err(SessionError::InvalidSessionPresent);
        }
        if !present
            && self.known_session
            && (!self.inbound.is_empty() || self.outbound.iter().any(|e| e.publish_order.is_some()))
        {
            self.lost = true;
            return Err(SessionError::SessionLost);
        }
        self.known_session = true;
        self.retired_since = None;
        self.connect_expiry_seconds = requested_expiry.unwrap_or(0);
        self.expiry_seconds = if self.version.is_v5() {
            override_expiry.or(requested_expiry).unwrap_or(0)
        } else if clean_start {
            0
        } else {
            u32::MAX
        };
        self.inbound_fenced = false;
        self.transport = Transport::Active(lease);
        let mut attempted = Vec::new();
        let mut pubrels = Vec::new();
        let mut unattempted = Vec::new();
        for entry in &self.outbound {
            match entry.stage {
                Stage::PublishReady | Stage::AwaitPubRec => {
                    let action = ReplayItem::Publish {
                        id: entry.id,
                        ticket: entry.ticket,
                        dup: entry.publish_order.is_some(),
                    };
                    if let Some(order) = entry.publish_order {
                        attempted.push((order, action));
                    } else {
                        unattempted.push(action);
                    }
                }
                Stage::PubRelReady | Stage::AwaitPubComp => {
                    pubrels.push((
                        entry.pubrec_order.expect("PUBREL has a PUBREC order"),
                        ReplayItem::PubRel {
                            id: entry.id,
                            ticket: entry.ticket,
                        },
                    ));
                }
            }
        }
        attempted.sort_by_key(|(order, _)| *order);
        pubrels.sort_by_key(|(order, _)| *order);
        let actions: Vec<ReplayItem> = attempted
            .into_iter()
            .map(|(_, action)| action)
            .chain(pubrels.into_iter().map(|(_, action)| action))
            .chain(unattempted)
            .collect();
        self.replay_pending = actions.iter().map(WriteKey::from_replay).collect();
        Ok(actions)
    }

    /// Fence this generation before the application retires external I/O.
    pub(crate) fn begin_retirement(&mut self, lease: Lease) -> Result<(), SessionError> {
        self.begin_retirement_at(lease, Instant::now())
    }

    fn begin_retirement_at(&mut self, lease: Lease, now: Instant) -> Result<(), SessionError> {
        match self.transport {
            Transport::Active(current) | Transport::Connecting { lease: current, .. }
                if current == lease =>
            {
                // The first active retirement starts the local abandonment
                // clock; failed connection attempts must not restart it.
                if matches!(self.transport, Transport::Active(_)) {
                    self.retired_since = (self.expiry_seconds != u32::MAX).then_some(now);
                }
                self.transport = Transport::Retiring(lease);
                self.expire_session_at(now);
                Ok(())
            }
            _ => Err(SessionError::WrongLeaseOrState),
        }
    }

    /// Advance the local expiry policy. No background task is created. This
    /// only abandons resume; retained deliveries require explicit recovery.
    pub(crate) fn expire_session(&mut self) -> bool {
        self.expire_session_at(Instant::now())
    }

    fn expire_session_at(&mut self, now: Instant) -> bool {
        let expired = self.retired_since.is_some_and(|start| {
            now.saturating_duration_since(start)
                >= Duration::from_secs(u64::from(self.expiry_seconds))
        });
        if !expired {
            return false;
        }
        self.retired_since = None;
        if !self.inbound.is_empty()
            || self
                .outbound
                .iter()
                .any(|entry| entry.publish_order.is_some())
        {
            self.lost = true;
        }
        self.known_session = false;
        true
    }

    /// Caller asserts every old read/write and completion is quiescent.
    pub(crate) fn retirement_complete(&mut self, lease: Lease) -> Result<(), SessionError> {
        self.retirement_complete_at(lease, Instant::now())
    }

    fn retirement_complete_at(&mut self, lease: Lease, now: Instant) -> Result<(), SessionError> {
        if self.transport != Transport::Retiring(lease) {
            return Err(SessionError::WrongLeaseOrState);
        }
        self.expire_session_at(now);
        self.transport = Transport::Detached;
        self.last_retired = Some(lease);
        self.active_write = None;
        self.replay_pending.clear();
        // PUBREC/PUBCOMP are responses, not reconnect retransmissions. The
        // peer repeats its PUBLISH/PUBREL; retain the exchange and delivery.
        self.inbound_acks.clear();
        Ok(())
    }

    /// Reconcile an event received before retirement after the external I/O
    /// barrier. No packet may be written while this temporary view is active.
    /// ACKs generated here cannot be sent on the retired socket; the peer
    /// must retransmit and trigger fresh ACKs after a confirmed session resume.
    pub(crate) fn reconcile_retired<T>(
        &mut self,
        lease: Lease,
        process: impl FnOnce(&mut Self) -> Result<T, SessionError>,
    ) -> Result<T, SessionError> {
        if self.transport != Transport::Detached || self.last_retired != Some(lease) {
            return Err(SessionError::WrongLeaseOrState);
        }
        struct Guard<'a>(&'a mut SessionClient);
        impl Drop for Guard<'_> {
            fn drop(&mut self) {
                self.0.transport = Transport::Detached;
                self.0.inbound_acks.clear();
            }
        }
        self.transport = Transport::Active(lease);
        let guard = Guard(self);
        process(guard.0)
    }

    /// Record a prospective MQTT 5 DISCONNECT, including an omitted expiry
    /// property (which uses the CONNECT value). As the write may fail
    /// ambiguously, never assume an extension took effect; shortening is
    /// conservative and can require an explicit reset even if not delivered.
    pub(crate) fn prepare_disconnect_expiry(
        &mut self,
        lease: Lease,
        expiry: Option<u32>,
    ) -> Result<(), SessionError> {
        self.require_active(lease)?;
        if self.active_write.is_some() {
            return Err(SessionError::WriteInProgress);
        }
        if !self.version.is_v5()
            || (self.connect_expiry_seconds == 0 && expiry.is_some_and(|value| value != 0))
        {
            return Err(SessionError::InvalidExpiry);
        }
        self.expiry_seconds = self
            .expiry_seconds
            .min(expiry.unwrap_or(self.connect_expiry_seconds));
        Ok(())
    }

    /// Explicitly discard entries after retirement, distinguishing never
    /// attempted from potentially sent exchanges. Does not undo remote effects.
    pub(crate) fn discard_uncertain(&mut self) -> Result<Vec<Discarded>, SessionError> {
        if self.transport != Transport::Detached {
            return Err(SessionError::WrongLeaseOrState);
        }
        if self.inbound.iter().any(|entry| entry.message.is_some()) {
            return Err(SessionError::UnresolvedInbound);
        }
        self.inbound.clear();
        self.inbound_acks.clear();
        let ids = self
            .outbound
            .drain(..)
            .map(|p| Discarded {
                id: p.id,
                ticket: p.ticket,
                may_have_been_sent: p.publish_order.is_some(),
            })
            .collect();
        self.logical_bytes = 0;
        self.known_session = false;
        self.retired_since = None;
        self.lost = false;
        Ok(ids)
    }

    fn require_active(&self, lease: Lease) -> Result<(), SessionError> {
        if self.transport == Transport::Active(lease) && self.inbound_fenced {
            Err(SessionError::InboundFenced)
        } else if self.transport == Transport::Active(lease) {
            Ok(())
        } else {
            Err(SessionError::WrongLeaseOrState)
        }
    }

    pub(crate) fn publish(
        &mut self,
        lease: Lease,
        topic: String,
        payload: Vec<u8>,
    ) -> Result<Admission, SessionError> {
        self.require_active(lease)?;
        let bytes = topic
            .len()
            .checked_add(payload.len())
            .and_then(|n| self.logical_bytes.checked_add(n))
            .ok_or(SessionError::Capacity)?;
        if self.outbound.len() >= self.max_in_flight || bytes > self.max_bytes {
            return Err(SessionError::Capacity);
        }
        let mut candidate = self.next_id;
        let id = (0..u16::MAX)
            .find_map(|_| {
                candidate = candidate.checked_add(1).unwrap_or(1);
                (!self.outbound.iter().any(|entry| entry.id == candidate)).then_some(candidate)
            })
            .ok_or(SessionError::PacketIdsExhausted)?;
        let ticket = Ticket(
            self.next_ticket
                .checked_add(1)
                .ok_or(SessionError::TicketExhausted)?,
            self.owner,
        );
        self.outbound.push_back(Outbound {
            id,
            ticket,
            topic,
            payload,
            stage: Stage::PublishReady,
            publish_order: None,
            pubrec_order: None,
            last_publish_lease: None,
            last_pubrel_lease: None,
        });
        self.next_id = id;
        self.next_ticket = ticket.0;
        self.logical_bytes = bytes;
        Ok(Admission { id, ticket })
    }

    /// Return the next model-ordered outbound action without authorizing I/O.
    /// Callers must still use `begin_write` and respect pending inbound ACKs.
    pub(crate) fn next_outbound(&self, lease: Lease) -> Result<Option<ReplayItem>, SessionError> {
        self.require_active(lease)?;
        if self.active_write.is_some() {
            return Err(SessionError::WriteInProgress);
        }
        if let Some(key) = self.replay_pending.front() {
            return Ok(Some(match key.kind {
                WriteKind::Publish => ReplayItem::Publish {
                    id: key.id,
                    ticket: key.ticket,
                    dup: self
                        .outbound
                        .iter()
                        .find(|entry| entry.id == key.id && entry.ticket == key.ticket)
                        .is_some_and(|entry| entry.publish_order.is_some()),
                },
                WriteKind::PubRel => ReplayItem::PubRel {
                    id: key.id,
                    ticket: key.ticket,
                },
                WriteKind::PubRec | WriteKind::PubComp => {
                    unreachable!("replay only contains outbound actions")
                }
            }));
        }
        if let Some(entry) = self
            .outbound
            .iter()
            .filter(|entry| {
                entry.stage == Stage::PubRelReady && entry.last_pubrel_lease != Some(lease)
            })
            .min_by_key(|entry| entry.pubrec_order.expect("PUBREL has PUBREC order"))
        {
            return Ok(Some(ReplayItem::PubRel {
                id: entry.id,
                ticket: entry.ticket,
            }));
        }
        Ok(self
            .outbound
            .iter()
            .find(|entry| entry.stage == Stage::PublishReady && entry.publish_order.is_none())
            .map(|entry| ReplayItem::Publish {
                id: entry.id,
                ticket: entry.ticket,
                dup: false,
            }))
    }

    /// Authorize exactly one foreign write. This is the uncertainty boundary:
    /// call immediately before handing the frame to external I/O. From this
    /// point, absent a completed write, the effect is treated as ambiguous.
    /// Only the returned action may be written; admission/replay descriptors
    /// alone are not authorization. At most one write may be active.
    pub(crate) fn begin_write(
        &mut self,
        lease: Lease,
        id: u16,
        ticket: Ticket,
        kind: WriteKind,
    ) -> Result<SendAction, SessionError> {
        self.require_active(lease)?;
        if self.active_write.is_some() {
            return Err(SessionError::WriteInProgress);
        }
        let key = WriteKey { id, ticket, kind };
        if matches!(kind, WriteKind::PubRec | WriteKind::PubComp) {
            return self.begin_inbound_ack(key);
        }
        if self
            .replay_pending
            .front()
            .is_some_and(|expected| *expected != key)
        {
            return Err(SessionError::WrongWriteOrder);
        }
        let pos = self
            .outbound
            .iter()
            .position(|e| e.id == id && e.ticket == ticket)
            .ok_or(SessionError::UnknownPacket)?;
        let entry = &self.outbound[pos];
        let replay = self.replay_pending.front() == Some(&key);
        match kind {
            WriteKind::Publish => {
                if !matches!(entry.stage, Stage::PublishReady | Stage::AwaitPubRec)
                    || entry.last_publish_lease == Some(lease)
                    || (entry.publish_order.is_some() && !replay)
                {
                    return Err(SessionError::UnexpectedPacket);
                }
            }
            WriteKind::PubRec | WriteKind::PubComp => unreachable!("handled above"),
            WriteKind::PubRel => {
                if !matches!(entry.stage, Stage::PubRelReady | Stage::AwaitPubComp)
                    || entry.last_pubrel_lease == Some(lease)
                    || (entry.stage == Stage::AwaitPubComp && !replay)
                {
                    return Err(SessionError::UnexpectedPacket);
                }
                let order = entry.pubrec_order.expect("PUBREL has PUBREC order");
                if self.outbound.iter().any(|e| {
                    e.stage == Stage::PubRelReady
                        && e.pubrec_order.is_some_and(|earlier| earlier < order)
                        && e.last_pubrel_lease != Some(lease)
                }) {
                    return Err(SessionError::WrongWriteOrder);
                }
            }
        }
        let new_order = if kind == WriteKind::Publish && entry.publish_order.is_none() {
            Some(
                self.next_publish_order
                    .checked_add(1)
                    .ok_or(SessionError::OrderExhausted)?,
            )
        } else {
            None
        };
        let entry = &mut self.outbound[pos];
        let action = match kind {
            WriteKind::Publish => {
                let dup = entry.publish_order.is_some();
                if let Some(order) = new_order {
                    self.next_publish_order = order;
                    entry.publish_order = Some(order);
                }
                entry.last_publish_lease = Some(lease);
                SendAction::Publish {
                    id,
                    ticket,
                    dup,
                    topic: entry.topic.clone(),
                    payload: entry.payload.clone(),
                }
            }
            WriteKind::PubRec | WriteKind::PubComp => unreachable!("handled above"),
            WriteKind::PubRel => {
                entry.last_pubrel_lease = Some(lease);
                SendAction::PubRel { id, ticket }
            }
        };
        if replay {
            self.replay_pending.pop_front();
        }
        self.active_write = Some(key);
        Ok(action)
    }

    /// Confirm one fully accepted foreign write. The matching begin_write must
    /// have happened first; ambiguous writes require transport retirement.
    pub(crate) fn write_complete(
        &mut self,
        lease: Lease,
        id: u16,
        ticket: Ticket,
        kind: WriteKind,
    ) -> Result<(), SessionError> {
        self.require_active(lease)?;
        let key = WriteKey { id, ticket, kind };
        if self.active_write != Some(key) {
            return Err(SessionError::WrongLeaseOrState);
        }
        if matches!(kind, WriteKind::PubRec | WriteKind::PubComp) {
            return self.complete_inbound_ack(key);
        }
        let entry = self
            .outbound
            .iter_mut()
            .find(|e| e.id == id && e.ticket == ticket)
            .ok_or(SessionError::UnknownPacket)?;
        match (kind, entry.stage) {
            (WriteKind::Publish, Stage::PublishReady | Stage::AwaitPubRec) => {
                entry.stage = Stage::AwaitPubRec
            }
            (WriteKind::PubRel, Stage::PubRelReady | Stage::AwaitPubComp) => {
                entry.stage = Stage::AwaitPubComp
            }
            _ => return Err(SessionError::UnexpectedPacket),
        }
        self.active_write = None;
        Ok(())
    }

    /// The latest replay descriptor may change if an ACK arrives before a
    /// planned retransmission. Fetch the next item again after every ACK.
    pub(crate) fn next_replay_action(
        &self,
        lease: Lease,
    ) -> Result<Option<ReplayItem>, SessionError> {
        self.require_active(lease)?;
        let Some(key) = self.replay_pending.front() else {
            return Ok(None);
        };
        let entry = self
            .outbound
            .iter()
            .find(|e| e.id == key.id && e.ticket == key.ticket)
            .ok_or(SessionError::UnknownPacket)?;
        Ok(Some(match key.kind {
            WriteKind::PubRec | WriteKind::PubComp => unreachable!("not replay actions"),
            WriteKind::Publish => ReplayItem::Publish {
                id: entry.id,
                ticket: entry.ticket,
                dup: entry.publish_order.is_some(),
            },
            WriteKind::PubRel => ReplayItem::PubRel {
                id: entry.id,
                ticket: entry.ticket,
            },
        }))
    }

    fn sort_replay(&mut self) {
        // Tickets are internally generated, non-reused identities. Build one
        // bounded lookup instead of rescanning every outbound entry on every
        // comparison as acknowledgements reorder a large replay queue.
        let orders: HashMap<_, _> = self
            .outbound
            .iter()
            .map(|entry| {
                (
                    entry.ticket,
                    (entry.id, entry.publish_order, entry.pubrec_order),
                )
            })
            .collect();
        self.replay_pending.make_contiguous().sort_by_key(|key| {
            let (id, publish_order, pubrec_order) =
                orders.get(&key.ticket).expect("replay key has an entry");
            debug_assert_eq!(*id, key.id);
            match (key.kind, publish_order) {
                (WriteKind::Publish, Some(order)) => (0u8, *order),
                (WriteKind::PubRel, _) => (1u8, pubrec_order.expect("PUBREL has a PUBREC order")),
                (WriteKind::Publish, None) => (2u8, key.ticket.0),
                (WriteKind::PubRec | WriteKind::PubComp, _) => unreachable!("not replay actions"),
            }
        });
    }

    pub(crate) fn pubrec(
        &mut self,
        lease: Lease,
        id: u16,
        reason: u8,
    ) -> Result<PubRecOutcome, SessionError> {
        self.require_active(lease)?;
        if self.active_write.is_some() {
            return Err(SessionError::WriteInProgress);
        }
        let pos = self
            .outbound
            .iter()
            .position(|p| p.id == id)
            .ok_or(SessionError::UnknownPacket)?;
        if self.outbound[pos].stage != Stage::AwaitPubRec {
            return Err(SessionError::UnexpectedPacket);
        }
        let valid = if self.version.is_v5() {
            matches!(
                reason,
                0x00 | 0x10 | 0x80 | 0x83 | 0x87 | 0x90 | 0x91 | 0x97 | 0x99
            )
        } else {
            reason == 0
        };
        if !valid {
            return Err(SessionError::InvalidReason);
        }
        if reason >= 0x80 {
            self.remove(pos);
            return Ok(PubRecOutcome::Rejected { id, reason });
        }
        let order = self
            .next_pubrec_order
            .checked_add(1)
            .ok_or(SessionError::OrderExhausted)?;
        self.next_pubrec_order = order;
        // Record PUBREC order before any PUBREL bytes can be offered to I/O.
        self.outbound[pos].pubrec_order = Some(order);
        self.outbound[pos].stage = Stage::PubRelReady;
        if !self.replay_pending.is_empty() {
            let ticket = self.outbound[pos].ticket;
            self.replay_pending
                .retain(|key| !(key.id == id && key.ticket == ticket));
            self.replay_pending.push_back(WriteKey {
                id,
                ticket,
                kind: WriteKind::PubRel,
            });
            self.sort_replay();
        }
        Ok(PubRecOutcome::PubRelReady {
            id,
            ticket: self.outbound[pos].ticket,
        })
    }

    pub(crate) fn pubcomp(
        &mut self,
        lease: Lease,
        id: u16,
        reason: u8,
    ) -> Result<PubCompOutcome, SessionError> {
        self.require_active(lease)?;
        if self.active_write.is_some() {
            return Err(SessionError::WriteInProgress);
        }
        let pos = self
            .outbound
            .iter()
            .position(|p| p.id == id)
            .ok_or(SessionError::UnknownPacket)?;
        if self.outbound[pos].stage != Stage::AwaitPubComp {
            return Err(SessionError::UnexpectedPacket);
        }
        if reason != 0 && !(self.version.is_v5() && reason == 0x92) {
            return Err(SessionError::InvalidReason);
        }
        self.remove(pos);
        if reason == 0 {
            Ok(PubCompOutcome::Completed { id })
        } else {
            Ok(PubCompOutcome::UnknownEffect { id, reason })
        }
    }

    #[cfg(test)]
    fn begin_persistent_transport(&mut self, clean_start: bool) -> Result<Lease, SessionError> {
        let requested = self.version.is_v5().then_some(u32::MAX);
        self.begin_transport_with_expiry(clean_start, requested)
    }

    fn inbound_fail<T>(&mut self, error: SessionError) -> Result<T, SessionError> {
        // A decoded frame could not be accepted or answered. Continuing to
        // consume the stream could silently skip it; force transport retirement.
        self.inbound_fenced = true;
        Err(error)
    }

    fn ack_ticket(&mut self) -> Result<Ticket, SessionError> {
        if self.inbound_acks.len() >= self.max_in_flight {
            return self.inbound_fail(SessionError::Capacity);
        }
        match self.next_ticket.checked_add(1) {
            Some(next) => Ok(Ticket(next, self.owner)),
            None => self.inbound_fail(SessionError::TicketExhausted),
        }
    }

    /// Admit a resolved inbound QoS2 PUBLISH. `topic` must already have had
    /// any MQTT 5 topic alias applied. Duplicate identifiers are re-ACKed
    /// without re-admission, even when the retransmitted payload differs.
    /// Topic/payload bytes in held and queued deliveries share one budget;
    /// in-flight IDs and queued ACKs are independently capped by max_in_flight.
    pub(crate) fn receive_publish(
        &mut self,
        lease: Lease,
        id: u16,
        topic: String,
        payload: Vec<u8>,
    ) -> Result<ReceiveOutcome, SessionError> {
        self.require_active(lease)?;
        if self.active_write.is_some() {
            return Err(SessionError::WriteInProgress);
        }
        if id == 0 {
            return self.inbound_fail(SessionError::InvalidPacketId);
        }
        if !mqtt_proto::topic::is_valid_topic_name(&topic) {
            return self.inbound_fail(SessionError::InvalidTopic);
        }
        let prior = self.inbound.iter().position(|entry| entry.id == id);
        if let Some(pos) = prior {
            if self.inbound[pos].stage == InboundStage::AwaitPubRel {
                let ack = self.ack_ticket()?;
                let owner = self.inbound[pos].exchange;
                self.next_ticket = ack.0;
                self.inbound_acks.push_back(InboundAck {
                    key: WriteKey {
                        id,
                        ticket: ack,
                        kind: WriteKind::PubRec,
                    },
                    reason: 0,
                    owner: Some(owner),
                });
                return Ok(ReceiveOutcome::Duplicate);
            }
            if !self.inbound[pos].pubcomp_attempted {
                // PUBREL arrived, but no PUBCOMP was even offered to I/O. A
                // compliant sender cannot yet have reused this identifier.
                return self.inbound_fail(SessionError::AmbiguousInboundReuse);
            }
            // Once PUBCOMP was possibly sent, a new PUBLISH after PUBREL is a
            // new exchange from a compliant peer: it cannot retransmit the old
            // PUBLISH after having sent PUBREL. Preserve old queued ACK tickets.
        }
        let size = match topic
            .len()
            .checked_add(payload.len())
            .and_then(|n| self.inbound_bytes.checked_add(n))
        {
            Some(size) => size,
            None => return self.inbound_fail(SessionError::Capacity),
        };
        let retained_ids = self.inbound.len() - usize::from(prior.is_some());
        if retained_ids >= self.max_in_flight
            || self.inbound_messages >= self.max_in_flight
            || self.inbound_acks.len() >= self.max_in_flight
            || size > self.max_bytes
        {
            return self.inbound_fail(SessionError::Capacity);
        }
        let exchange = match self.next_ticket.checked_add(1) {
            Some(n) => Ticket(n, self.owner),
            None => return self.inbound_fail(SessionError::TicketExhausted),
        };
        let ack = match self.next_ticket.checked_add(2) {
            Some(n) => Ticket(n, self.owner),
            None => return self.inbound_fail(SessionError::TicketExhausted),
        };
        self.next_ticket = ack.0;
        self.inbound_bytes = size;
        self.inbound_messages += 1;
        if let Some(pos) = prior {
            self.inbound.remove(pos);
        }
        self.inbound.push_back(InboundEntry {
            id,
            exchange,
            message: Some(InboundMessage { id, topic, payload }),
            stage: InboundStage::AwaitPubRel,
            pubrec_attempted: false,
            pubcomp_attempted: false,
        });
        self.inbound_acks.push_back(InboundAck {
            key: WriteKey {
                id,
                ticket: ack,
                kind: WriteKind::PubRec,
            },
            reason: 0,
            owner: Some(exchange),
        });
        Ok(ReceiveOutcome::New)
    }

    /// Process an inbound PUBREL and schedule exactly one PUBCOMP response.
    /// MQTT 5 accepts reason 0x00 or 0x92; MQTT 3.1.1 has no reason byte.
    /// The accepted payload is queued once, independent of PUBCOMP completion.
    pub(crate) fn receive_pubrel(
        &mut self,
        lease: Lease,
        id: u16,
        reason: u8,
    ) -> Result<ReleaseOutcome, SessionError> {
        self.require_active(lease)?;
        if self.active_write.is_some() {
            return Err(SessionError::WriteInProgress);
        }
        if id == 0 {
            return self.inbound_fail(SessionError::InvalidPacketId);
        }
        if reason != 0 && !(self.version.is_v5() && reason == 0x92) {
            return self.inbound_fail(SessionError::InvalidReason);
        }
        let pos = self.inbound.iter().position(|entry| entry.id == id);
        if pos.is_some_and(|p| {
            self.inbound[p].stage == InboundStage::AwaitPubRel && !self.inbound[p].pubrec_attempted
        }) {
            return self.inbound_fail(SessionError::UnexpectedPacket);
        }
        let ack = self.ack_ticket()?;
        let (owner, ack_reason, outcome) = if let Some(pos) = pos {
            let entry = &mut self.inbound[pos];
            let outcome = if entry.stage == InboundStage::AwaitPubRel {
                let message = entry.message.take().expect("awaiting PUBREL holds message");
                self.deliveries.push_back(message);
                entry.stage = InboundStage::PubCompReady;
                ReleaseOutcome::Delivered
            } else {
                ReleaseOutcome::Duplicate
            };
            (Some(entry.exchange), 0, outcome)
        } else {
            (
                None,
                if self.version.is_v5() { 0x92 } else { 0 },
                ReleaseOutcome::Unknown,
            )
        };
        self.next_ticket = ack.0;
        self.inbound_acks.push_back(InboundAck {
            key: WriteKey {
                id,
                ticket: ack,
                kind: WriteKind::PubComp,
            },
            reason: ack_reason,
            owner,
        });
        Ok(outcome)
    }

    /// ACKs are scheduled in incoming order, including duplicate PUBLISHes.
    pub(crate) fn next_inbound_ack(&self, lease: Lease) -> Result<Option<AckReady>, SessionError> {
        self.require_active(lease)?;
        Ok(self.inbound_acks.front().map(|ack| AckReady {
            id: ack.key.id,
            ticket: ack.key.ticket,
            kind: ack.key.kind,
        }))
    }

    fn begin_inbound_ack(&mut self, key: WriteKey) -> Result<SendAction, SessionError> {
        let ack = *self
            .inbound_acks
            .front()
            .ok_or(SessionError::UnknownPacket)?;
        if ack.key != key {
            return Err(SessionError::WrongWriteOrder);
        }
        if let Some(entry) = self
            .inbound
            .iter_mut()
            .find(|entry| entry.id == key.id && Some(entry.exchange) == ack.owner)
        {
            match key.kind {
                WriteKind::PubRec => entry.pubrec_attempted = true,
                WriteKind::PubComp => entry.pubcomp_attempted = true,
                _ => unreachable!("inbound ACK kind"),
            }
        }
        self.active_write = Some(key);
        Ok(match key.kind {
            WriteKind::PubRec => SendAction::PubRec {
                id: key.id,
                ticket: key.ticket,
                reason: ack.reason,
            },
            WriteKind::PubComp => SendAction::PubComp {
                id: key.id,
                ticket: key.ticket,
                reason: ack.reason,
            },
            _ => unreachable!("inbound ACK kind"),
        })
    }

    fn complete_inbound_ack(&mut self, key: WriteKey) -> Result<(), SessionError> {
        let ack = *self
            .inbound_acks
            .front()
            .ok_or(SessionError::UnknownPacket)?;
        if ack.key != key {
            return Err(SessionError::WrongWriteOrder);
        }
        self.inbound_acks.pop_front();
        if key.kind == WriteKind::PubComp
            && let Some(pos) = self.inbound.iter().position(|entry| {
                entry.id == key.id
                    && Some(entry.exchange) == ack.owner
                    && entry.stage == InboundStage::PubCompReady
            })
        {
            self.inbound.remove(pos);
        }
        self.active_write = None;
        Ok(())
    }

    /// Draining a delivered message releases its logical reservation. Caller-
    /// held messages are no longer covered by the session's byte/count budget.
    pub(crate) fn pop_delivery(&mut self) -> Option<InboundMessage> {
        let message = self.deliveries.pop_front()?;
        self.inbound_messages -= 1;
        self.inbound_bytes -= message.topic.len() + message.payload.len();
        Some(message)
    }

    /// Explicitly recover a held message after retiring transport. The boolean
    /// indicates whether PUBREC might have reached the peer. Resuming the old
    /// session is disallowed after this destructive recovery.
    pub(crate) fn recover_unsettled(
        &mut self,
    ) -> Result<Option<(InboundMessage, bool)>, SessionError> {
        if self.transport != Transport::Detached {
            return Err(SessionError::WrongLeaseOrState);
        }
        let Some(pos) = self
            .inbound
            .iter()
            .position(|entry| entry.message.is_some())
        else {
            return Ok(None);
        };
        let mut entry = self.inbound.remove(pos).expect("index checked");
        let message = entry.message.take().expect("message checked");
        self.inbound_messages -= 1;
        self.inbound_bytes -= message.topic.len() + message.payload.len();
        self.lost = true;
        Ok(Some((message, entry.pubrec_attempted)))
    }

    fn remove(&mut self, pos: usize) {
        let entry = self.outbound.remove(pos).expect("index checked");
        self.replay_pending
            .retain(|key| !(key.id == entry.id && key.ticket == entry.ticket));
        self.logical_bytes -= entry.topic.len() + entry.payload.len();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owner_ids_are_unique_concurrently_and_fail_closed_at_exhaustion() {
        let counter = Mutex::new(0);
        let ids = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        (0..128)
                            .map(|_| next_owner(&counter).unwrap())
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            handles
                .into_iter()
                .flat_map(|h| h.join().unwrap())
                .collect::<std::collections::HashSet<_>>()
        });
        assert_eq!(ids.len(), 1024);
        let exhausted = Mutex::new(u64::MAX - 1);
        assert_eq!(next_owner(&exhausted), Ok(u64::MAX));
        assert_eq!(next_owner(&exhausted), Err(SessionError::OwnerExhausted));
        assert_eq!(next_owner(&exhausted), Err(SessionError::OwnerExhausted));
    }

    #[test]
    fn owner_ids_fail_closed_when_counter_mutex_is_poisoned() {
        let poisoned = Mutex::new(0);
        std::thread::scope(|scope| {
            let _ = scope
                .spawn(|| {
                    let _guard = poisoned.lock().unwrap();
                    panic!("poison test");
                })
                .join();
        });
        assert_eq!(next_owner(&poisoned), Err(SessionError::OwnerUnavailable));
    }

    #[test]
    fn next_outbound_follows_publish_and_pubrec_order_and_reconciles_replay() {
        let (mut client, first) = connected(MqttVersion::V311);
        let a = client.publish(first, "a".into(), vec![]).unwrap();
        let b = client.publish(first, "b".into(), vec![]).unwrap();
        assert_eq!(
            client.next_outbound(first),
            Ok(Some(ReplayItem::Publish {
                id: a.id,
                ticket: a.ticket,
                dup: false
            }))
        );
        client
            .begin_write(first, a.id, a.ticket, WriteKind::Publish)
            .unwrap();
        assert_eq!(
            client.next_outbound(first),
            Err(SessionError::WriteInProgress)
        );
        client
            .write_complete(first, a.id, a.ticket, WriteKind::Publish)
            .unwrap();
        assert_eq!(
            client.next_outbound(first),
            Ok(Some(ReplayItem::Publish {
                id: b.id,
                ticket: b.ticket,
                dup: false
            }))
        );
        client
            .begin_write(first, b.id, b.ticket, WriteKind::Publish)
            .unwrap();
        client
            .write_complete(first, b.id, b.ticket, WriteKind::Publish)
            .unwrap();
        client.begin_retirement(first).unwrap();
        client.retirement_complete(first).unwrap();
        let second = client.begin_transport(false).unwrap();
        client.accept_connack(second, true).unwrap();
        assert_eq!(
            client.next_outbound(second),
            Ok(Some(ReplayItem::Publish {
                id: a.id,
                ticket: a.ticket,
                dup: true
            }))
        );
        assert!(matches!(
            client.pubrec(second, b.id, 0),
            Ok(PubRecOutcome::PubRelReady { .. })
        ));
        assert_eq!(
            client.next_outbound(second),
            Ok(Some(ReplayItem::Publish {
                id: a.id,
                ticket: a.ticket,
                dup: true
            }))
        );
        client
            .begin_write(second, a.id, a.ticket, WriteKind::Publish)
            .unwrap();
        client
            .write_complete(second, a.id, a.ticket, WriteKind::Publish)
            .unwrap();
        assert_eq!(
            client.next_outbound(second),
            Ok(Some(ReplayItem::PubRel {
                id: b.id,
                ticket: b.ticket
            }))
        );
        client
            .begin_write(second, b.id, b.ticket, WriteKind::PubRel)
            .unwrap();
        client
            .write_complete(second, b.id, b.ticket, WriteKind::PubRel)
            .unwrap();
        assert_eq!(client.next_outbound(second), Ok(None));
    }

    #[test]
    fn session_leases_and_exchange_tickets_are_bound_to_their_owner() {
        let (mut a, a_lease) = connected(MqttVersion::V311);
        let (mut b, b_lease) = connected(MqttVersion::V311);
        let a_item = a.publish(a_lease, "a".into(), vec![]).unwrap();
        let b_item = b.publish(b_lease, "b".into(), vec![]).unwrap();
        assert_eq!(a_item.id, b_item.id);
        assert_ne!(a_lease, b_lease);
        assert_ne!(a_item.ticket, b_item.ticket);
        assert_eq!(
            b.begin_retirement(a_lease),
            Err(SessionError::WrongLeaseOrState)
        );
        assert_eq!(
            b.begin_write(b_lease, b_item.id, a_item.ticket, WriteKind::Publish),
            Err(SessionError::UnknownPacket)
        );
        assert!(
            b.begin_write(b_lease, b_item.id, b_item.ticket, WriteKind::Publish)
                .is_ok()
        );
    }

    fn connected(version: MqttVersion) -> (SessionClient, Lease) {
        let mut client = SessionClient::new(version, 4, 32).unwrap();
        let lease = client.begin_persistent_transport(false).unwrap();
        assert_eq!(client.accept_connack(lease, false), Ok(vec![]));
        (client, lease)
    }

    fn id(admission: Admission) -> u16 {
        admission.id
    }

    fn ticket(client: &SessionClient, id: u16) -> Ticket {
        client.outbound.iter().find(|p| p.id == id).unwrap().ticket
    }

    fn written_publish(
        client: &mut SessionClient,
        lease: Lease,
        id: u16,
    ) -> Result<(), SessionError> {
        let token = ticket(client, id);
        client.begin_write(lease, id, token, WriteKind::Publish)?;
        client.write_complete(lease, id, token, WriteKind::Publish)
    }

    fn written_rel(client: &mut SessionClient, lease: Lease, id: u16) -> Result<(), SessionError> {
        let token = ticket(client, id);
        client.begin_write(lease, id, token, WriteKind::PubRel)?;
        client.write_complete(lease, id, token, WriteKind::PubRel)
    }

    fn start(client: &mut SessionClient, lease: Lease, topic: &str, payload: Vec<u8>) -> u16 {
        let id = id(client.publish(lease, topic.into(), payload).unwrap());
        written_publish(client, lease, id).unwrap();
        id
    }

    fn reconnect(
        client: &mut SessionClient,
        old: Lease,
        present: bool,
    ) -> (Lease, Result<Vec<ReplayItem>, SessionError>) {
        client.begin_retirement(old).unwrap();
        assert_eq!(
            client.begin_persistent_transport(false),
            Err(SessionError::WrongLeaseOrState)
        );
        client.retirement_complete(old).unwrap();
        let new = client.begin_persistent_transport(false).unwrap();
        let plan = client.accept_connack(new, present);
        (new, plan)
    }

    #[test]
    fn complete_exchange_releases_id_and_budget_only_at_pubcomp() {
        let (mut client, lease) = connected(MqttVersion::V5);
        let id = start(&mut client, lease, "ab", vec![7; 3]);
        assert_eq!(client.logical_bytes, 5);
        assert_eq!(
            client.pubrec(lease, id, 0x10),
            Ok(PubRecOutcome::PubRelReady {
                id,
                ticket: ticket(&client, id)
            })
        );
        assert_eq!(client.logical_bytes, 5);
        assert_eq!(
            client.pubcomp(lease, id, 0),
            Err(SessionError::UnexpectedPacket)
        );
        written_rel(&mut client, lease, id).unwrap();
        assert_eq!(
            client.pubcomp(lease, id, 0),
            Ok(PubCompOutcome::Completed { id })
        );
        assert_eq!(client.logical_bytes, 0);
        assert_eq!(
            client.pubcomp(lease, id, 0),
            Err(SessionError::UnknownPacket)
        );
    }

    #[test]
    fn reconnect_resends_only_the_unacknowledged_stage_in_original_order() {
        for version in [MqttVersion::V311, MqttVersion::V5] {
            let (mut client, first) = connected(version);
            let a = start(&mut client, first, "a", vec![1]);
            let b = start(&mut client, first, "b", vec![2]);
            assert_eq!(
                client.pubrec(first, b, 0),
                Ok(PubRecOutcome::PubRelReady {
                    id: b,
                    ticket: ticket(&client, b)
                })
            );
            let (second, plan) = reconnect(&mut client, first, true);
            assert_eq!(
                plan.unwrap(),
                vec![
                    ReplayItem::Publish {
                        id: a,
                        ticket: ticket(&client, a),
                        dup: true
                    },
                    ReplayItem::PubRel {
                        id: b,
                        ticket: ticket(&client, b)
                    }
                ]
            );
            assert_eq!(
                client.pubcomp(first, b, 0),
                Err(SessionError::WrongLeaseOrState)
            );
            assert_eq!(
                client.pubcomp(second, b, 0),
                Err(SessionError::UnexpectedPacket)
            );
            written_publish(&mut client, second, a).unwrap();
            written_rel(&mut client, second, b).unwrap();
            assert_eq!(
                client.pubcomp(second, b, 0),
                Ok(PubCompOutcome::Completed { id: b })
            );
            assert_eq!(
                client.pubrec(second, a, 0),
                Ok(PubRecOutcome::PubRelReady {
                    id: a,
                    ticket: ticket(&client, a)
                })
            );
            written_rel(&mut client, second, a).unwrap();
            assert_eq!(
                client.pubcomp(second, a, 0),
                Ok(PubCompOutcome::Completed { id: a })
            );
        }
    }

    #[test]
    fn session_loss_retains_entries_until_explicit_reset_reports_unknown_effects() {
        let (mut client, old) = connected(MqttVersion::V5);
        let a = start(&mut client, old, "a", vec![1]);
        let b = start(&mut client, old, "b", vec![2]);
        let (new, lost) = reconnect(&mut client, old, false);
        assert_eq!(lost, Err(SessionError::SessionLost));
        assert_eq!(client.outbound.len(), 2);
        assert_eq!(client.logical_bytes, 4);
        client.begin_retirement(new).unwrap();
        client.retirement_complete(new).unwrap();
        assert_eq!(
            client.begin_persistent_transport(true),
            Err(SessionError::ResetRequired)
        );
        let discarded = client.discard_uncertain().unwrap();
        assert_eq!(discarded.iter().map(|d| d.id).collect::<Vec<_>>(), [a, b]);
        assert!(discarded.iter().all(|d| d.may_have_been_sent));
        assert_eq!(client.logical_bytes, 0);
        let clean = client.begin_persistent_transport(true).unwrap();
        assert_eq!(client.accept_connack(clean, false), Ok(vec![]));
    }

    #[test]
    fn reason_validation_is_transactional_and_negative_pubrec_releases() {
        let (mut client, lease) = connected(MqttVersion::V5);
        let first = start(&mut client, lease, "x", vec![1]);
        assert_eq!(
            client.pubrec(lease, first, 0x11),
            Err(SessionError::InvalidReason)
        );
        assert_eq!(client.logical_bytes, 2);
        assert_eq!(
            client.pubrec(lease, first, 0x87),
            Ok(PubRecOutcome::Rejected {
                id: first,
                reason: 0x87
            })
        );
        assert_eq!(client.logical_bytes, 0);
        let second = start(&mut client, lease, "y", vec![2]);
        assert_eq!(
            client.pubrec(lease, second, 0),
            Ok(PubRecOutcome::PubRelReady {
                id: second,
                ticket: ticket(&client, second)
            })
        );
        written_rel(&mut client, lease, second).unwrap();
        assert_eq!(
            client.pubcomp(lease, second, 0x80),
            Err(SessionError::InvalidReason)
        );
        assert_eq!(client.logical_bytes, 2);
        assert_eq!(
            client.pubcomp(lease, second, 0x92),
            Ok(PubCompOutcome::UnknownEffect {
                id: second,
                reason: 0x92
            })
        );
        assert_eq!(client.logical_bytes, 0);
        let (mut legacy, lease) = connected(MqttVersion::V311);
        let first = start(&mut legacy, lease, "x", vec![]);
        assert_eq!(
            legacy.pubrec(lease, first, 0x87),
            Err(SessionError::InvalidReason)
        );
    }

    #[test]
    fn budgets_wrap_and_retirement_barrier_are_fail_closed() {
        let mut client = SessionClient::new(MqttVersion::V5, 2, 4).unwrap();
        let old = client.begin_persistent_transport(false).unwrap();
        client.accept_connack(old, false).unwrap();
        client.next_id = u16::MAX - 1;
        let a = start(&mut client, old, "a", vec![1]);
        let b = start(&mut client, old, "b", vec![2]);
        assert_eq!((a, b), (u16::MAX, 1));
        assert_eq!(
            client.publish(old, "c".into(), vec![]),
            Err(SessionError::Capacity)
        );
        assert_eq!(client.logical_bytes, 4);
        client.begin_retirement(old).unwrap();
        assert_eq!(
            client.pubrec(old, a, 0),
            Err(SessionError::WrongLeaseOrState)
        );
        assert_eq!(
            client.begin_persistent_transport(false),
            Err(SessionError::WrongLeaseOrState)
        );
        client.retirement_complete(old).unwrap();
        let new = client.begin_persistent_transport(false).unwrap();
        let plan = client.accept_connack(new, true).unwrap();
        assert!(
            matches!(plan.as_slice(), [ReplayItem::Publish { id, .. }, ReplayItem::Publish { .. }] if *id == u16::MAX)
        );
        assert_eq!(
            client.pubrec(old, a, 0),
            Err(SessionError::WrongLeaseOrState)
        );
    }

    #[test]
    fn ambiguous_unconfirmed_writes_resume_the_correct_stage_and_fence_old_callbacks() {
        let (mut client, first) = connected(MqttVersion::V5);
        let a = id(client.publish(first, "a".into(), vec![1]).unwrap());
        let token = ticket(&client, a);
        client
            .begin_write(first, a, token, WriteKind::Publish)
            .unwrap();
        let (second, plan) = reconnect(&mut client, first, true);
        assert_eq!(
            plan.unwrap(),
            vec![ReplayItem::Publish {
                id: a,
                ticket: ticket(&client, a),
                dup: true
            }]
        );
        assert_eq!(
            written_publish(&mut client, first, a),
            Err(SessionError::WrongLeaseOrState)
        );
        written_publish(&mut client, second, a).unwrap();
        assert_eq!(
            client.pubrec(second, a, 0),
            Ok(PubRecOutcome::PubRelReady {
                id: a,
                ticket: ticket(&client, a)
            })
        );
        let token = ticket(&client, a);
        client
            .begin_write(second, a, token, WriteKind::PubRel)
            .unwrap();
        let (third, plan) = reconnect(&mut client, second, true);
        assert_eq!(
            plan.unwrap(),
            vec![ReplayItem::PubRel {
                id: a,
                ticket: ticket(&client, a)
            }]
        );
        assert_eq!(
            written_rel(&mut client, second, a),
            Err(SessionError::WrongLeaseOrState)
        );
        written_rel(&mut client, third, a).unwrap();
        assert_eq!(
            client.pubcomp(third, a, 0),
            Ok(PubCompOutcome::Completed { id: a })
        );
    }

    #[test]
    fn stale_completion_cannot_confirm_reused_packet_id_on_same_transport() {
        let (mut client, lease) = connected(MqttVersion::V5);
        let first = id(client.publish(lease, "secret".into(), vec![1]).unwrap());
        let old_ticket = ticket(&client, first);
        client
            .begin_write(lease, first, old_ticket, WriteKind::Publish)
            .unwrap();
        client
            .write_complete(lease, first, old_ticket, WriteKind::Publish)
            .unwrap();
        assert_eq!(
            client.pubrec(lease, first, 0x87),
            Ok(PubRecOutcome::Rejected {
                id: first,
                reason: 0x87
            })
        );
        client.next_id = first - 1; // exercise wrap/reuse without 65,535 exchanges
        let reused = id(client.publish(lease, "new".into(), vec![2]).unwrap());
        let new_ticket = ticket(&client, reused);
        assert_eq!(first, reused);
        assert_ne!(old_ticket, new_ticket);
        assert_eq!(
            client.write_complete(lease, reused, old_ticket, WriteKind::Publish),
            Err(SessionError::WrongLeaseOrState)
        );
        assert_eq!(
            client.pubrec(lease, reused, 0),
            Err(SessionError::UnexpectedPacket)
        );
        client
            .begin_write(lease, reused, new_ticket, WriteKind::Publish)
            .unwrap();
        assert_eq!(
            client.write_complete(lease, reused, old_ticket, WriteKind::Publish),
            Err(SessionError::WrongLeaseOrState)
        );
        client
            .write_complete(lease, reused, new_ticket, WriteKind::Publish)
            .unwrap();
    }

    #[test]
    fn ticket_exhaustion_does_not_consume_an_id_or_budget() {
        let (mut client, lease) = connected(MqttVersion::V5);
        client.next_ticket = u64::MAX;
        assert_eq!(
            client.publish(lease, "x".into(), vec![1]),
            Err(SessionError::TicketExhausted)
        );
        assert_eq!(client.next_id, 0);
        assert_eq!(client.logical_bytes, 0);
        assert!(client.outbound.is_empty());
    }

    #[test]
    fn action_debug_redacts_topic_and_payload() {
        let (mut client, lease) = connected(MqttVersion::V5);
        let admitted = client
            .publish(lease, "sensitive-topic".into(), b"secret-payload".to_vec())
            .unwrap();
        let action = client
            .begin_write(lease, admitted.id, admitted.ticket, WriteKind::Publish)
            .unwrap();
        let debug = format!("{action:?}");
        assert!(!debug.contains("sensitive-topic"));
        assert!(!debug.contains("secret-payload"));
        assert!(debug.contains("REDACTED"));
    }

    #[test]
    fn premature_acknowledgements_are_not_accepted_before_write_confirmation() {
        let (mut client, lease) = connected(MqttVersion::V5);
        let packet_id = id(client.publish(lease, "x".into(), vec![1]).unwrap());
        assert_eq!(
            client.pubrec(lease, packet_id, 0),
            Err(SessionError::UnexpectedPacket)
        );
        assert_eq!(client.logical_bytes, 2);
        written_publish(&mut client, lease, packet_id).unwrap();
        assert_eq!(
            client.pubrec(lease, packet_id, 0),
            Ok(PubRecOutcome::PubRelReady {
                id: packet_id,
                ticket: ticket(&client, packet_id)
            })
        );
        assert_eq!(
            client.pubcomp(lease, packet_id, 0),
            Err(SessionError::UnexpectedPacket)
        );
        written_rel(&mut client, lease, packet_id).unwrap();
        assert_eq!(
            client.pubcomp(lease, packet_id, 0),
            Ok(PubCompOutcome::Completed { id: packet_id })
        );
    }

    #[test]
    fn byte_limit_rejection_and_wrong_ack_leave_state_unchanged() {
        let mut c = SessionClient::new(MqttVersion::V5, 3, 3).unwrap();
        let lease = c.begin_persistent_transport(false).unwrap();
        c.accept_connack(lease, false).unwrap();
        let first = start(&mut c, lease, "a", vec![1]);
        assert_eq!(
            c.publish(lease, "bc".into(), vec![]),
            Err(SessionError::Capacity)
        );
        assert_eq!(c.logical_bytes, 2);
        assert_eq!(c.outbound.len(), 1);
        assert_eq!(
            c.pubcomp(lease, first, 0),
            Err(SessionError::UnexpectedPacket)
        );
        assert_eq!(
            c.pubrec(lease, first, 0),
            Ok(PubRecOutcome::PubRelReady {
                id: first,
                ticket: ticket(&c, first)
            })
        );
        assert_eq!(
            c.pubrec(lease, first, 0),
            Err(SessionError::UnexpectedPacket)
        );
        assert_eq!(c.logical_bytes, 2);
        written_rel(&mut c, lease, first).unwrap();
        assert_eq!(
            c.pubcomp(lease, first, 0),
            Ok(PubCompOutcome::Completed { id: first })
        );
        let second = start(&mut c, lease, "b", vec![]);
        assert_eq!(second, first + 1, "failed admission must not consume an ID");
    }

    #[test]
    fn pending_exchange_cannot_be_implicitly_clean_started_or_discarded_while_active() {
        let (mut c, lease) = connected(MqttVersion::V5);
        let a = start(&mut c, lease, "a", vec![]);
        assert_eq!(c.discard_uncertain(), Err(SessionError::WrongLeaseOrState));
        c.begin_retirement(lease).unwrap();
        c.retirement_complete(lease).unwrap();
        assert_eq!(
            c.begin_persistent_transport(true),
            Err(SessionError::ResetRequired)
        );
        let discarded = c.discard_uncertain().unwrap();
        assert_eq!(discarded.len(), 1);
        assert_eq!(discarded[0].id, a);
        assert!(discarded[0].may_have_been_sent);
    }

    #[test]
    fn unsolicited_session_present_and_generation_wrap_are_rejected() {
        let mut c = SessionClient::new(MqttVersion::V5, 1, 1).unwrap();
        let lease = c.begin_persistent_transport(false).unwrap();
        assert_eq!(
            c.accept_connack(lease, true),
            Err(SessionError::InvalidSessionPresent)
        );
        c.begin_retirement(lease).unwrap();
        c.retirement_complete(lease).unwrap();
        c.generation = u64::MAX;
        assert_eq!(
            c.begin_persistent_transport(false),
            Err(SessionError::GenerationExhausted)
        );
        assert_eq!(c.transport, Transport::Detached);
    }
}

#[cfg(test)]
mod review_regressions {
    use super::*;

    fn initial(client: &mut SessionClient) -> Lease {
        let lease = client.begin_persistent_transport(false).unwrap();
        client.accept_connack(lease, false).unwrap();
        lease
    }
    fn admit(client: &mut SessionClient, lease: Lease, topic: &str) -> (u16, Ticket) {
        let admitted = client.publish(lease, topic.into(), vec![]).unwrap();
        (admitted.id, admitted.ticket)
    }
    fn resume(client: &mut SessionClient, lease: Lease) -> Vec<ReplayItem> {
        client.begin_retirement(lease).unwrap();
        client.retirement_complete(lease).unwrap();
        let next = client.begin_persistent_transport(false).unwrap();
        client.accept_connack(next, true).unwrap()
    }
    fn action_id(action: &ReplayItem) -> u16 {
        match action {
            ReplayItem::Publish { id, .. } | ReplayItem::PubRel { id, .. } => *id,
        }
    }

    #[test]
    fn resend_order_follows_actual_publish_send_order_for_both_versions() {
        for version in [MqttVersion::V311, MqttVersion::V5] {
            let mut client = SessionClient::new(version, 4, 20).unwrap();
            let lease = initial(&mut client);
            let (a, at) = admit(&mut client, lease, "a");
            let (b, bt) = admit(&mut client, lease, "b");
            client
                .begin_write(lease, b, bt, WriteKind::Publish)
                .unwrap();
            client
                .write_complete(lease, b, bt, WriteKind::Publish)
                .unwrap();
            client
                .begin_write(lease, a, at, WriteKind::Publish)
                .unwrap();
            client
                .write_complete(lease, a, at, WriteKind::Publish)
                .unwrap();
            let replay = resume(&mut client, lease);
            assert_eq!(replay.iter().map(action_id).collect::<Vec<_>>(), [b, a]);
        }
    }

    #[test]
    fn pubrel_replay_follows_pubrec_receipt_order_for_both_versions() {
        for version in [MqttVersion::V311, MqttVersion::V5] {
            let mut client = SessionClient::new(version, 4, 20).unwrap();
            let lease = initial(&mut client);
            let (a, at) = admit(&mut client, lease, "a");
            let (b, bt) = admit(&mut client, lease, "b");
            client
                .begin_write(lease, a, at, WriteKind::Publish)
                .unwrap();
            client
                .write_complete(lease, a, at, WriteKind::Publish)
                .unwrap();
            client
                .begin_write(lease, b, bt, WriteKind::Publish)
                .unwrap();
            client
                .write_complete(lease, b, bt, WriteKind::Publish)
                .unwrap();
            client.pubrec(lease, b, 0).unwrap();
            client.pubrec(lease, a, 0).unwrap();
            let replay = resume(&mut client, lease);
            assert_eq!(replay.iter().map(action_id).collect::<Vec<_>>(), [b, a]);
        }
    }

    fn send(
        client: &mut SessionClient,
        lease: Lease,
        id: u16,
        ticket: Ticket,
        kind: WriteKind,
    ) -> SendAction {
        let action = client.begin_write(lease, id, ticket, kind).unwrap();
        client.write_complete(lease, id, ticket, kind).unwrap();
        action
    }

    #[test]
    fn ordering_is_enforced_before_any_external_write_for_both_versions() {
        for version in [MqttVersion::V311, MqttVersion::V5] {
            let mut client = SessionClient::new(version, 4, 20).unwrap();
            let first = initial(&mut client);
            let (a, at) = admit(&mut client, first, "a");
            let (b, bt) = admit(&mut client, first, "b");
            send(&mut client, first, a, at, WriteKind::Publish);
            send(&mut client, first, b, bt, WriteKind::Publish);
            client.pubrec(first, b, 0).unwrap();
            client.pubrec(first, a, 0).unwrap();
            assert_eq!(
                client.begin_write(first, a, at, WriteKind::PubRel),
                Err(SessionError::WrongWriteOrder)
            );
            assert!(client.active_write.is_none());
            send(&mut client, first, b, bt, WriteKind::PubRel);
            send(&mut client, first, a, at, WriteKind::PubRel);
            client.begin_retirement(first).unwrap();
            client.retirement_complete(first).unwrap();
            let second = client.begin_persistent_transport(false).unwrap();
            let plan = client.accept_connack(second, true).unwrap();
            assert_eq!(plan.iter().map(action_id).collect::<Vec<_>>(), [b, a]);
            assert_eq!(
                client.begin_write(second, a, at, WriteKind::PubRel),
                Err(SessionError::WrongWriteOrder)
            );
            assert_eq!(
                client
                    .next_replay_action(second)
                    .unwrap()
                    .as_ref()
                    .map(action_id),
                Some(b)
            );
            send(&mut client, second, b, bt, WriteKind::PubRel);
            send(&mut client, second, a, at, WriteKind::PubRel);
        }
    }

    #[test]
    fn uncertain_attempts_get_dup_but_unattempted_messages_keep_dup_zero() {
        for version in [MqttVersion::V311, MqttVersion::V5] {
            let mut client = SessionClient::new(version, 4, 20).unwrap();
            let first = initial(&mut client);
            let (never, _) = admit(&mut client, first, "never");
            let (uncertain, token) = admit(&mut client, first, "uncertain");
            let initial_action = client
                .begin_write(first, uncertain, token, WriteKind::Publish)
                .unwrap();
            assert!(matches!(
                initial_action,
                SendAction::Publish { dup: false, .. }
            ));
            // No completion: zero, partial, or full foreign effect is unknown.
            client.begin_retirement(first).unwrap();
            client.retirement_complete(first).unwrap();
            let second = client.begin_persistent_transport(false).unwrap();
            let plan = client.accept_connack(second, true).unwrap();
            assert!(
                matches!(plan.as_slice(), [ReplayItem::Publish { id: a, dup: true, .. }, ReplayItem::Publish { id: b, dup: false, .. }] if *a == uncertain && *b == never)
            );
            assert_eq!(
                client.write_complete(first, uncertain, token, WriteKind::Publish),
                Err(SessionError::WrongLeaseOrState)
            );
        }
    }

    #[test]
    fn unattempted_messages_survive_session_reset_without_false_unknown_effect() {
        for version in [MqttVersion::V311, MqttVersion::V5] {
            let mut client = SessionClient::new(version, 4, 20).unwrap();
            let first = initial(&mut client);
            let (a, _) = admit(&mut client, first, "a");
            client.begin_retirement(first).unwrap();
            client.retirement_complete(first).unwrap();
            let second = client.begin_persistent_transport(true).unwrap();
            let plan = client.accept_connack(second, false).unwrap();
            assert!(
                matches!(plan.as_slice(), [ReplayItem::Publish { id, dup: false, .. }] if *id == a)
            );
            client.begin_retirement(second).unwrap();
            client.retirement_complete(second).unwrap();
            let discarded = client.discard_uncertain().unwrap();
            assert_eq!(discarded.len(), 1);
            assert!(!discarded[0].may_have_been_sent);
        }
    }

    #[test]
    fn acknowledgements_during_replay_update_the_ordered_plan() {
        for version in [MqttVersion::V311, MqttVersion::V5] {
            let mut client = SessionClient::new(version, 4, 20).unwrap();
            let first = initial(&mut client);
            let (a, at) = admit(&mut client, first, "a");
            let (b, bt) = admit(&mut client, first, "b");
            send(&mut client, first, a, at, WriteKind::Publish);
            send(&mut client, first, b, bt, WriteKind::Publish);
            client.begin_retirement(first).unwrap();
            client.retirement_complete(first).unwrap();
            let second = client.begin_persistent_transport(false).unwrap();
            let original = client.accept_connack(second, true).unwrap();
            assert_eq!(original.iter().map(action_id).collect::<Vec<_>>(), [a, b]);
            client.pubrec(second, a, 0).unwrap();
            assert_eq!(
                client
                    .next_replay_action(second)
                    .unwrap()
                    .as_ref()
                    .map(action_id),
                Some(b)
            );
            assert_eq!(
                client.begin_write(second, a, at, WriteKind::PubRel),
                Err(SessionError::WrongWriteOrder)
            );
            send(&mut client, second, b, bt, WriteKind::Publish);
            client.pubrec(second, b, 0).unwrap();
            assert_eq!(
                client.begin_write(second, b, bt, WriteKind::PubRel),
                Err(SessionError::WrongWriteOrder)
            );
            send(&mut client, second, a, at, WriteKind::PubRel);
            send(&mut client, second, b, bt, WriteKind::PubRel);
        }
    }

    #[test]
    fn sequence_exhaustion_and_overlapping_writes_fail_without_state_changes() {
        let mut client = SessionClient::new(MqttVersion::V5, 3, 10).unwrap();
        let lease = initial(&mut client);
        let (a, at) = admit(&mut client, lease, "a");
        client.next_publish_order = u64::MAX;
        assert_eq!(
            client.begin_write(lease, a, at, WriteKind::Publish),
            Err(SessionError::OrderExhausted)
        );
        assert!(client.active_write.is_none());
        assert_eq!(client.outbound[0].publish_order, None);
        client.next_publish_order = 0;
        client
            .begin_write(lease, a, at, WriteKind::Publish)
            .unwrap();
        assert_eq!(
            client.begin_write(lease, a, at, WriteKind::Publish),
            Err(SessionError::WriteInProgress)
        );
        assert_eq!(
            client.pubrec(lease, a, 0),
            Err(SessionError::WriteInProgress)
        );
        client
            .write_complete(lease, a, at, WriteKind::Publish)
            .unwrap();
        client.next_pubrec_order = u64::MAX;
        assert_eq!(
            client.pubrec(lease, a, 0),
            Err(SessionError::OrderExhausted)
        );
        assert_eq!(client.outbound[0].stage, Stage::AwaitPubRec);
    }

    #[test]
    fn never_attempted_publish_is_initial_not_duplicate_on_reconnect_for_both_versions() {
        for version in [MqttVersion::V311, MqttVersion::V5] {
            let mut client = SessionClient::new(version, 4, 20).unwrap();
            let lease = initial(&mut client);
            let (id, _) = admit(&mut client, lease, "a");
            let replay = resume(&mut client, lease);
            assert!(
                matches!(replay.as_slice(), [ReplayItem::Publish { id: got, dup: false, .. }] if *got == id)
            );
        }
    }
}

#[cfg(test)]
mod inbound_tests {
    use super::*;

    fn versions() -> [MqttVersion; 2] {
        [MqttVersion::V311, MqttVersion::V5]
    }
    fn connected(version: MqttVersion, count: usize, bytes: usize) -> (SessionClient, Lease) {
        let mut client = SessionClient::new(version, count, bytes).unwrap();
        let lease = client.begin_persistent_transport(false).unwrap();
        client.accept_connack(lease, false).unwrap();
        (client, lease)
    }
    fn recv(
        client: &mut SessionClient,
        lease: Lease,
        id: u16,
        text: &str,
    ) -> Result<ReceiveOutcome, SessionError> {
        client.receive_publish(lease, id, "t".into(), text.as_bytes().to_vec())
    }
    fn ack(client: &mut SessionClient, lease: Lease) -> SendAction {
        let ready = client.next_inbound_ack(lease).unwrap().unwrap();
        let action = client
            .begin_write(lease, ready.id, ready.ticket, ready.kind)
            .unwrap();
        client
            .write_complete(lease, ready.id, ready.ticket, ready.kind)
            .unwrap();
        action
    }
    fn reconnect(client: &mut SessionClient, lease: Lease) -> Lease {
        client.begin_retirement(lease).unwrap();
        client.retirement_complete(lease).unwrap();
        let next = client.begin_persistent_transport(false).unwrap();
        client.accept_connack(next, true).unwrap();
        next
    }

    #[test]
    fn duplicate_publish_and_pubrel_deliver_only_once_for_both_versions() {
        for version in versions() {
            let (mut client, lease) = connected(version, 4, 100);
            assert_eq!(
                recv(&mut client, lease, 7, "first"),
                Ok(ReceiveOutcome::New)
            );
            // Same identifier is a duplicate until PUBREL even if DUP/payload differs.
            assert_eq!(
                recv(&mut client, lease, 7, "different"),
                Ok(ReceiveOutcome::Duplicate)
            );
            assert!(matches!(
                ack(&mut client, lease),
                SendAction::PubRec {
                    id: 7,
                    reason: 0,
                    ..
                }
            ));
            assert!(matches!(
                ack(&mut client, lease),
                SendAction::PubRec {
                    id: 7,
                    reason: 0,
                    ..
                }
            ));
            assert!(client.pop_delivery().is_none());
            assert_eq!(
                client.receive_pubrel(lease, 7, 0),
                Ok(ReleaseOutcome::Delivered)
            );
            assert_eq!(
                client.receive_pubrel(lease, 7, 0),
                Ok(ReleaseOutcome::Duplicate)
            );
            assert_eq!(client.pop_delivery().unwrap().payload, b"first");
            assert!(client.pop_delivery().is_none());
            assert!(matches!(
                ack(&mut client, lease),
                SendAction::PubComp {
                    id: 7,
                    reason: 0,
                    ..
                }
            ));
            assert!(matches!(
                ack(&mut client, lease),
                SendAction::PubComp {
                    id: 7,
                    reason: 0,
                    ..
                }
            ));
            assert_eq!(
                client.receive_pubrel(lease, 7, 0),
                Ok(ReleaseOutcome::Unknown)
            );
            let expected = if version.is_v5() { 0x92 } else { 0 };
            assert!(
                matches!(ack(&mut client, lease), SendAction::PubComp { id: 7, reason, .. } if reason == expected)
            );
            assert_eq!((client.inbound_bytes, client.inbound_messages), (0, 0));
        }
    }

    #[test]
    fn pubrecs_are_written_in_packet_receipt_order_even_during_outbound_replay() {
        for version in versions() {
            let (mut client, old) = connected(version, 5, 100);
            let outgoing = client.publish(old, "out".into(), vec![]).unwrap();
            client
                .begin_write(old, outgoing.id, outgoing.ticket, WriteKind::Publish)
                .unwrap();
            client
                .write_complete(old, outgoing.id, outgoing.ticket, WriteKind::Publish)
                .unwrap();
            let lease = reconnect(&mut client, old);
            recv(&mut client, lease, 9, "a").unwrap();
            recv(&mut client, lease, 2, "b").unwrap();
            let second = client.inbound_acks[1].key;
            assert_eq!(
                client.begin_write(lease, second.id, second.ticket, second.kind),
                Err(SessionError::WrongWriteOrder)
            );
            assert!(matches!(
                ack(&mut client, lease),
                SendAction::PubRec { id: 9, .. }
            ));
            assert!(matches!(
                ack(&mut client, lease),
                SendAction::PubRec { id: 2, .. }
            ));
            assert!(client.next_replay_action(lease).unwrap().is_some());
        }
    }

    #[test]
    fn ambiguous_ack_writes_and_retransmissions_keep_delivery_once() {
        for version in versions() {
            let (mut client, first) = connected(version, 4, 100);
            recv(&mut client, first, 3, "body").unwrap();
            let pending = client.next_inbound_ack(first).unwrap().unwrap();
            client
                .begin_write(first, pending.id, pending.ticket, pending.kind)
                .unwrap();
            // No local PUBREC completion; peer could have received it.
            let second = reconnect(&mut client, first);
            assert_eq!(
                client.write_complete(first, pending.id, pending.ticket, pending.kind),
                Err(SessionError::WrongLeaseOrState)
            );
            assert_eq!(
                client.receive_pubrel(second, 3, 0),
                Ok(ReleaseOutcome::Delivered)
            );
            let pending = client.next_inbound_ack(second).unwrap().unwrap();
            client
                .begin_write(second, pending.id, pending.ticket, pending.kind)
                .unwrap();
            let third = reconnect(&mut client, second);
            assert_eq!(
                client.receive_pubrel(third, 3, 0),
                Ok(ReleaseOutcome::Duplicate)
            );
            assert_eq!(client.pop_delivery().unwrap().payload, b"body");
            assert!(client.pop_delivery().is_none());
            assert!(matches!(
                ack(&mut client, third),
                SendAction::PubComp {
                    id: 3,
                    reason: 0,
                    ..
                }
            ));
        }
    }

    #[test]
    fn attempted_pubcomp_then_reused_id_is_new_and_old_ticket_cannot_remove_it() {
        for version in versions() {
            let (mut client, first) = connected(version, 4, 100);
            recv(&mut client, first, 3, "old").unwrap();
            ack(&mut client, first);
            client.receive_pubrel(first, 3, 0).unwrap();
            let pending = client.next_inbound_ack(first).unwrap().unwrap();
            client
                .begin_write(first, pending.id, pending.ticket, pending.kind)
                .unwrap();
            let second = reconnect(&mut client, first);
            // The compliant peer got PUBCOMP despite the missing local completion.
            assert_eq!(recv(&mut client, second, 3, "new"), Ok(ReceiveOutcome::New));
            assert_eq!(
                client.write_complete(first, pending.id, pending.ticket, pending.kind),
                Err(SessionError::WrongLeaseOrState)
            );
            assert_eq!(client.pop_delivery().unwrap().payload, b"old");
            ack(&mut client, second);
            assert_eq!(
                client.receive_pubrel(second, 3, 0),
                Ok(ReleaseOutcome::Delivered)
            );
            assert_eq!(client.pop_delivery().unwrap().payload, b"new");
            ack(&mut client, second);
        }
    }

    #[test]
    fn stale_queued_pubcomp_does_not_remove_new_exchange_with_reused_id() {
        for version in versions() {
            let (mut client, lease) = connected(version, 5, 100);
            recv(&mut client, lease, 3, "old").unwrap();
            ack(&mut client, lease);
            client.receive_pubrel(lease, 3, 0).unwrap();
            client.receive_pubrel(lease, 3, 0).unwrap();
            ack(&mut client, lease); // One duplicate PUBCOMP still queued.
            recv(&mut client, lease, 3, "new").unwrap();
            ack(&mut client, lease); // Old duplicate PUBCOMP.
            ack(&mut client, lease); // New PUBREC.
            assert_eq!(
                client.receive_pubrel(lease, 3, 0),
                Ok(ReleaseOutcome::Delivered)
            );
            assert_eq!(client.pop_delivery().unwrap().payload, b"old");
            assert_eq!(client.pop_delivery().unwrap().payload, b"new");
        }
    }

    #[test]
    fn held_and_queued_messages_share_count_and_byte_budget_and_failure_fences() {
        for version in versions() {
            let (mut client, lease) = connected(version, 2, 6);
            recv(&mut client, lease, 1, "aa").unwrap();
            recv(&mut client, lease, 2, "bb").unwrap();
            ack(&mut client, lease);
            ack(&mut client, lease);
            client.receive_pubrel(lease, 1, 0).unwrap(); // held -> delivery, not freed
            assert_eq!((client.inbound_bytes, client.inbound_messages), (6, 2));
            assert_eq!(recv(&mut client, lease, 3, ""), Err(SessionError::Capacity));
            assert_eq!(
                client.next_inbound_ack(lease),
                Err(SessionError::InboundFenced)
            );
            assert_eq!(client.pop_delivery().unwrap().payload, b"aa");
            assert_eq!((client.inbound_bytes, client.inbound_messages), (3, 1));
            client.begin_retirement(lease).unwrap();
            client.retirement_complete(lease).unwrap();
            assert_eq!(
                client.discard_uncertain(),
                Err(SessionError::UnresolvedInbound)
            );
            let (message, may_have_been_acknowledged) =
                client.recover_unsettled().unwrap().unwrap();
            assert_eq!(message.payload, b"bb");
            assert!(may_have_been_acknowledged);
            assert_eq!((client.inbound_bytes, client.inbound_messages), (0, 0));
            client.discard_uncertain().unwrap();
        }
    }

    #[test]
    fn ack_flood_and_oversize_admission_fail_closed_without_losing_existing() {
        for version in versions() {
            let (mut client, lease) = connected(version, 2, 4);
            recv(&mut client, lease, 7, "abc").unwrap();
            recv(&mut client, lease, 7, "abc").unwrap();
            assert_eq!(
                recv(&mut client, lease, 7, "abc"),
                Err(SessionError::Capacity)
            );
            let next = reconnect(&mut client, lease);
            assert_eq!(
                recv(&mut client, next, 7, "abc"),
                Ok(ReceiveOutcome::Duplicate)
            );
            ack(&mut client, next);
            client.receive_pubrel(next, 7, 0).unwrap();
            assert_eq!(client.pop_delivery().unwrap().payload, b"abc");
            ack(&mut client, next);
            assert_eq!(
                recv(&mut client, next, 8, "abcd"),
                Err(SessionError::Capacity)
            );
            assert!(client.inbound.is_empty());
        }
    }

    #[test]
    fn session_loss_and_clean_start_never_implicitly_discard_held_delivery() {
        for version in versions() {
            let (mut client, lease) = connected(version, 2, 100);
            recv(&mut client, lease, 1, "held").unwrap();
            ack(&mut client, lease);
            client.begin_retirement(lease).unwrap();
            client.retirement_complete(lease).unwrap();
            assert_eq!(
                client.begin_persistent_transport(true),
                Err(SessionError::ResetRequired)
            );
            let next = client.begin_persistent_transport(false).unwrap();
            assert_eq!(
                client.accept_connack(next, false),
                Err(SessionError::SessionLost)
            );
            client.begin_retirement(next).unwrap();
            client.retirement_complete(next).unwrap();
            assert_eq!(
                client.discard_uncertain(),
                Err(SessionError::UnresolvedInbound)
            );
            let (message, uncertain) = client.recover_unsettled().unwrap().unwrap();
            assert_eq!(message.payload, b"held");
            assert!(uncertain);
            assert_eq!(
                client.begin_persistent_transport(false),
                Err(SessionError::ResetRequired)
            );
            client.discard_uncertain().unwrap();
            client.begin_persistent_transport(true).unwrap();
        }
    }

    #[test]
    fn pubrel_reason_codes_id_and_premature_pubrel_are_version_checked() {
        for version in versions() {
            let (mut client, lease) = connected(version, 4, 100);
            recv(&mut client, lease, 1, "body").unwrap();
            ack(&mut client, lease);
            let reason = if version.is_v5() { 0x92 } else { 0 };
            assert_eq!(
                client.receive_pubrel(lease, 1, reason),
                Ok(ReleaseOutcome::Delivered)
            );
            assert!(matches!(
                ack(&mut client, lease),
                SendAction::PubComp { reason: 0, .. }
            ));
            assert_eq!(client.pop_delivery().unwrap().payload, b"body");
            assert_eq!(
                client.receive_pubrel(lease, 0, 0),
                Err(SessionError::InvalidPacketId)
            );
        }
        let (mut client, lease) = connected(MqttVersion::V311, 2, 100);
        assert_eq!(
            client.receive_pubrel(lease, 1, 0x92),
            Err(SessionError::InvalidReason)
        );
        let (mut client, lease) = connected(MqttVersion::V5, 2, 100);
        recv(&mut client, lease, 1, "body").unwrap();
        assert_eq!(
            client.receive_pubrel(lease, 1, 0),
            Err(SessionError::UnexpectedPacket)
        );
        assert!(client.pop_delivery().is_none());
    }

    #[test]
    fn inbound_ticket_exhaustion_and_same_id_before_pubcomp_fail_closed() {
        for version in versions() {
            let (mut client, lease) = connected(version, 4, 100);
            client.next_ticket = u64::MAX - 1;
            assert_eq!(
                recv(&mut client, lease, 1, "body"),
                Err(SessionError::TicketExhausted)
            );
            assert_eq!((client.inbound_bytes, client.inbound_messages), (0, 0));
            assert!(client.inbound.is_empty());
            assert_eq!(client.next_ticket, u64::MAX - 1);
            let (mut client, lease) = connected(version, 4, 100);
            recv(&mut client, lease, 1, "old").unwrap();
            ack(&mut client, lease);
            client.receive_pubrel(lease, 1, 0).unwrap();
            assert_eq!(
                recv(&mut client, lease, 1, "new"),
                Err(SessionError::AmbiguousInboundReuse)
            );
            assert_eq!(client.pop_delivery().unwrap().payload, b"old");
            assert_eq!(client.inbound_messages, 0);
        }
    }

    #[test]
    fn ingress_waits_for_active_write_confirmation() {
        for version in versions() {
            let (mut client, lease) = connected(version, 4, 100);
            recv(&mut client, lease, 1, "body").unwrap();
            let pending = client.next_inbound_ack(lease).unwrap().unwrap();
            client
                .begin_write(lease, pending.id, pending.ticket, pending.kind)
                .unwrap();
            assert_eq!(
                client.receive_pubrel(lease, 1, 0),
                Err(SessionError::WriteInProgress)
            );
            assert_eq!(
                recv(&mut client, lease, 2, "second"),
                Err(SessionError::WriteInProgress)
            );
            client
                .write_complete(lease, pending.id, pending.ticket, pending.kind)
                .unwrap();
            assert_eq!(
                client.receive_pubrel(lease, 1, 0),
                Ok(ReleaseOutcome::Delivered)
            );
            assert_eq!(client.pop_delivery().unwrap().payload, b"body");
        }
    }

    #[test]
    fn debug_is_redacted_and_unattempted_recovery_is_explicit() {
        let (mut client, lease) = connected(MqttVersion::V5, 2, 100);
        client
            .receive_publish(lease, 1, "secret-topic".into(), b"secret-payload".to_vec())
            .unwrap();
        client.begin_retirement(lease).unwrap();
        client.retirement_complete(lease).unwrap();
        let (message, uncertain) = client.recover_unsettled().unwrap().unwrap();
        assert!(!uncertain);
        let debug = format!("{message:?}");
        assert!(!debug.contains("secret"));
        assert!(debug.contains("REDACTED"));
    }
}

#[cfg(test)]
mod expiry_tests {
    use super::*;

    fn retire(c: &mut SessionClient, lease: Lease) {
        c.begin_retirement(lease).unwrap();
        c.retirement_complete(lease).unwrap();
    }
    fn held(c: &mut SessionClient, lease: Lease) {
        c.receive_publish(lease, 1, "t".into(), vec![1]).unwrap();
    }

    #[test]
    fn mqtt5_absent_expiry_is_zero_and_preserves_unsettled_for_recovery() {
        let mut c = SessionClient::new(MqttVersion::V5, 2, 10).unwrap();
        let lease = c.begin_transport(false).unwrap();
        c.accept_connack(lease, false).unwrap();
        assert_eq!(c.expiry_seconds, 0);
        held(&mut c, lease);
        retire(&mut c, lease);
        assert_eq!(c.begin_transport(false), Err(SessionError::ResetRequired));
        assert_eq!(c.discard_uncertain(), Err(SessionError::UnresolvedInbound));
        let (_, possibly_acknowledged) = c.recover_unsettled().unwrap().unwrap();
        assert!(!possibly_acknowledged);
        c.discard_uncertain().unwrap();
        let next = c.begin_transport(false).unwrap();
        assert_eq!(
            c.accept_connack(next, true),
            Err(SessionError::InvalidSessionPresent)
        );
    }

    #[test]
    fn connack_override_and_connect_default_select_expiry() {
        let mut c = SessionClient::new(MqttVersion::V5, 2, 10).unwrap();
        let lease = c.begin_transport_with_expiry(false, Some(99)).unwrap();
        c.accept_connack_with_expiry(lease, false, Some(0)).unwrap();
        held(&mut c, lease);
        retire(&mut c, lease);
        assert_eq!(c.begin_transport(false), Err(SessionError::ResetRequired));
        c.recover_unsettled().unwrap();
        c.discard_uncertain().unwrap();
        let lease = c.begin_transport(false).unwrap();
        c.accept_connack_with_expiry(lease, false, Some(8)).unwrap();
        assert_eq!(c.expiry_seconds, 8);
        // DISCONNECT restriction uses the CONNECT value, not CONNACK override.
        assert_eq!(
            c.prepare_disconnect_expiry(lease, Some(1)),
            Err(SessionError::InvalidExpiry)
        );
        held(&mut c, lease);
        retire(&mut c, lease);
        let next = c.begin_transport_with_expiry(false, Some(3)).unwrap();
        assert!(c.accept_connack(next, true).is_ok());
        assert_eq!(c.expiry_seconds, 3);
    }

    #[test]
    fn finite_expiry_requires_broker_session_present_before_replay() {
        let mut c = SessionClient::new(MqttVersion::V5, 2, 10).unwrap();
        let lease = c.begin_transport_with_expiry(false, Some(1)).unwrap();
        c.accept_connack(lease, false).unwrap();
        held(&mut c, lease);
        retire(&mut c, lease);
        let next = c.begin_transport_with_expiry(false, Some(1)).unwrap();
        assert_eq!(
            c.accept_connack(next, false),
            Err(SessionError::SessionLost)
        );
        retire(&mut c, next);
        assert_eq!(c.discard_uncertain(), Err(SessionError::UnresolvedInbound));
        assert_eq!(c.recover_unsettled().unwrap().unwrap().0.payload, vec![1]);
    }

    #[test]
    fn mqtt311_clean_session_and_invalid_expiry_are_version_specific() {
        let mut c = SessionClient::new(MqttVersion::V311, 2, 10).unwrap();
        assert_eq!(
            c.begin_transport_with_expiry(false, Some(1)),
            Err(SessionError::InvalidExpiry)
        );
        let lease = c.begin_transport(false).unwrap();
        assert_eq!(
            c.accept_connack_with_expiry(lease, false, Some(1)),
            Err(SessionError::InvalidExpiry)
        );
        c.accept_connack(lease, false).unwrap();
        held(&mut c, lease);
        retire(&mut c, lease);
        let next = c.begin_transport(false).unwrap();
        assert!(c.accept_connack(next, true).is_ok());
        assert_eq!(
            c.prepare_disconnect_expiry(next, Some(0)),
            Err(SessionError::InvalidExpiry)
        );
        retire(&mut c, next);
        c.recover_unsettled().unwrap();
        c.discard_uncertain().unwrap();
        let clean = c.begin_transport(true).unwrap();
        c.accept_connack(clean, false).unwrap();
        held(&mut c, clean);
        retire(&mut c, clean);
        assert_eq!(c.begin_transport(false), Err(SessionError::ResetRequired));
    }

    #[test]
    fn finite_session_locally_expires_at_exact_boundary_and_retains_held_message() {
        let t0 = Instant::now();
        let mut c = SessionClient::new(MqttVersion::V5, 2, 10).unwrap();
        let lease = c
            .begin_transport_with_expiry_at(false, Some(1), t0)
            .unwrap();
        c.accept_connack_with_expiry_at(lease, false, None, t0)
            .unwrap();
        held(&mut c, lease);
        c.begin_retirement_at(lease, t0).unwrap();
        c.retirement_complete_at(lease, t0).unwrap();
        assert!(!c.expire_session_at(t0 + Duration::from_millis(999)));
        assert_eq!(
            c.begin_transport_with_expiry_at(false, Some(1), t0 + Duration::from_secs(1)),
            Err(SessionError::ResetRequired)
        );
        assert!(!c.expire_session_at(t0 + Duration::from_secs(2)));
        assert_eq!(c.discard_uncertain(), Err(SessionError::UnresolvedInbound));
        assert_eq!(c.recover_unsettled().unwrap().unwrap().0.payload, vec![1]);
    }

    #[test]
    fn failed_reconnect_does_not_restart_expiry_clock() {
        let t0 = Instant::now();
        let mut c = SessionClient::new(MqttVersion::V5, 2, 10).unwrap();
        let lease = c
            .begin_transport_with_expiry_at(false, Some(10), t0)
            .unwrap();
        c.accept_connack_with_expiry_at(lease, false, None, t0)
            .unwrap();
        held(&mut c, lease);
        c.begin_retirement_at(lease, t0).unwrap();
        c.retirement_complete_at(lease, t0 + Duration::from_secs(2))
            .unwrap();
        let next = c
            .begin_transport_with_expiry_at(false, Some(10), t0 + Duration::from_secs(3))
            .unwrap();
        c.begin_retirement_at(next, t0 + Duration::from_secs(8))
            .unwrap();
        c.retirement_complete_at(next, t0 + Duration::from_secs(9))
            .unwrap();
        assert_eq!(c.retired_since, Some(t0));
        assert_eq!(
            c.begin_transport_with_expiry_at(false, Some(10), t0 + Duration::from_secs(10)),
            Err(SessionError::ResetRequired)
        );
    }

    #[test]
    fn connack_after_local_deadline_cannot_activate_even_if_session_present() {
        let t0 = Instant::now();
        let mut c = SessionClient::new(MqttVersion::V5, 2, 10).unwrap();
        let lease = c
            .begin_transport_with_expiry_at(false, Some(5), t0)
            .unwrap();
        c.accept_connack_with_expiry_at(lease, false, None, t0)
            .unwrap();
        held(&mut c, lease);
        c.begin_retirement_at(lease, t0).unwrap();
        c.retirement_complete_at(lease, t0).unwrap();
        let next = c
            .begin_transport_with_expiry_at(false, Some(5), t0 + Duration::from_secs(4))
            .unwrap();
        assert_eq!(
            c.accept_connack_with_expiry_at(next, true, None, t0 + Duration::from_secs(5)),
            Err(SessionError::SessionLost)
        );
        assert!(matches!(c.transport, Transport::Connecting { .. }));
        c.begin_retirement_at(next, t0 + Duration::from_secs(5))
            .unwrap();
        c.retirement_complete_at(next, t0 + Duration::from_secs(5))
            .unwrap();
        assert_eq!(c.recover_unsettled().unwrap().unwrap().0.payload, vec![1]);
    }

    #[test]
    fn resumed_session_restarts_clock_only_after_successful_connack() {
        let t0 = Instant::now();
        let mut c = SessionClient::new(MqttVersion::V5, 2, 10).unwrap();
        let lease = c
            .begin_transport_with_expiry_at(false, Some(5), t0)
            .unwrap();
        c.accept_connack_with_expiry_at(lease, false, None, t0)
            .unwrap();
        held(&mut c, lease);
        c.begin_retirement_at(lease, t0).unwrap();
        c.retirement_complete_at(lease, t0).unwrap();
        let next = c
            .begin_transport_with_expiry_at(false, Some(5), t0 + Duration::from_secs(4))
            .unwrap();
        c.accept_connack_with_expiry_at(next, true, None, t0 + Duration::from_secs(4))
            .unwrap();
        assert_eq!(c.retired_since, None);
        c.begin_retirement_at(next, t0 + Duration::from_secs(8))
            .unwrap();
        c.retirement_complete_at(next, t0 + Duration::from_secs(8))
            .unwrap();
        assert!(!c.expire_session_at(t0 + Duration::from_secs(12)));
        assert!(c.expire_session_at(t0 + Duration::from_secs(13)));
    }

    #[test]
    fn infinite_expiry_is_not_subject_to_finite_local_clock() {
        for version in [MqttVersion::V311, MqttVersion::V5] {
            let t0 = Instant::now();
            let mut c = SessionClient::new(version, 2, 10).unwrap();
            let expiry = version.is_v5().then_some(u32::MAX);
            let lease = c.begin_transport_with_expiry_at(false, expiry, t0).unwrap();
            c.accept_connack_with_expiry_at(lease, false, None, t0)
                .unwrap();
            held(&mut c, lease);
            c.begin_retirement_at(lease, t0).unwrap();
            c.retirement_complete_at(lease, t0).unwrap();
            assert!(!c.expire_session_at(t0 + Duration::from_secs(u64::from(u32::MAX) + 1)));
            let next = c.begin_transport_with_expiry_at(false, expiry, t0).unwrap();
            c.accept_connack_with_expiry_at(next, true, None, t0)
                .unwrap();
        }
    }

    #[test]
    fn expiry_preserves_delivery_and_distinguishes_outbound_write_effects() {
        let t0 = Instant::now();
        let mut c = SessionClient::new(MqttVersion::V5, 4, 100).unwrap();
        let lease = c
            .begin_transport_with_expiry_at(false, Some(1), t0)
            .unwrap();
        c.accept_connack_with_expiry_at(lease, false, None, t0)
            .unwrap();
        let attempted = c.publish(lease, "sent".into(), vec![]).unwrap();
        c.begin_write(lease, attempted.id, attempted.ticket, WriteKind::Publish)
            .unwrap();
        c.write_complete(lease, attempted.id, attempted.ticket, WriteKind::Publish)
            .unwrap();
        let pending = c.publish(lease, "not-sent".into(), vec![]).unwrap();
        held(&mut c, lease);
        let ack = c.next_inbound_ack(lease).unwrap().unwrap();
        c.begin_write(lease, ack.id, ack.ticket, ack.kind).unwrap();
        c.write_complete(lease, ack.id, ack.ticket, ack.kind)
            .unwrap();
        c.receive_pubrel(lease, 1, 0).unwrap();
        c.begin_retirement_at(lease, t0).unwrap();
        c.retirement_complete_at(lease, t0 + Duration::from_secs(1))
            .unwrap();
        assert_eq!(c.pop_delivery().unwrap().payload, vec![1]);
        let discarded = c.discard_uncertain().unwrap();
        assert!(
            discarded
                .iter()
                .find(|x| x.id == attempted.id)
                .unwrap()
                .may_have_been_sent
        );
        assert!(
            !discarded
                .iter()
                .find(|x| x.id == pending.id)
                .unwrap()
                .may_have_been_sent
        );
        assert_eq!(c.inbound_bytes, 0);
    }

    #[test]
    fn disconnect_without_expiry_uses_connect_not_connack_value() {
        let mut c = SessionClient::new(MqttVersion::V5, 2, 10).unwrap();
        let lease = c.begin_transport(false).unwrap();
        c.accept_connack_with_expiry(lease, false, Some(10))
            .unwrap();
        held(&mut c, lease);
        c.prepare_disconnect_expiry(lease, None).unwrap();
        assert_eq!(c.expiry_seconds, 0);
        retire(&mut c, lease);
        assert_eq!(c.begin_transport(false), Err(SessionError::ResetRequired));
    }

    #[test]
    fn disconnect_override_only_shortens_on_ambiguous_write() {
        let mut c = SessionClient::new(MqttVersion::V5, 2, 10).unwrap();
        let lease = c.begin_transport_with_expiry(false, Some(5)).unwrap();
        c.accept_connack(lease, false).unwrap();
        c.prepare_disconnect_expiry(lease, Some(10)).unwrap();
        assert_eq!(c.expiry_seconds, 5); // Extension could have failed externally.
        held(&mut c, lease);
        c.prepare_disconnect_expiry(lease, Some(0)).unwrap();
        retire(&mut c, lease);
        assert_eq!(c.begin_transport(false), Err(SessionError::ResetRequired));
    }
}

#[cfg(test)]
mod socket_stage_tests {
    //! A scripted wire harness, not a production rebind implementation.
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
    use std::{
        io::{self, Read, Write},
        net::{TcpListener, TcpStream},
        thread,
        time::Instant,
    };

    // Nonblocking I/O gives the scripted peer a deadline without relying on
    // SO_SNDTIMEO/SO_RCVTIMEO, which Darling does not implement consistently.
    fn retry_io<T>(mut op: impl FnMut() -> io::Result<T>) -> io::Result<T> {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match op() {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    if Instant::now() >= deadline {
                        return Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "scripted peer I/O timed out",
                        ));
                    }
                    thread::sleep(Duration::from_millis(1));
                }
                result => return result,
            }
        }
    }
    fn write_packet(io: &mut TcpStream, version: MqttVersion, packet: Packet) {
        let bytes = packet.encode(version).unwrap();
        let mut written = 0;
        while written < bytes.len() {
            let count = retry_io(|| io.write(&bytes[written..])).unwrap();
            assert_ne!(count, 0, "scripted peer write returned zero");
            written += count;
        }
    }
    fn read_packet(io: &mut TcpStream, version: MqttVersion) -> Packet {
        let mut buf = BytesMut::new();
        loop {
            let mut byte = [0];
            assert_eq!(
                retry_io(|| io.read(&mut byte)).unwrap(),
                1,
                "scripted peer closed"
            );
            buf.extend_from_slice(&byte);
            if let Some(packet) = Packet::decode(&mut buf, version).unwrap() {
                assert!(buf.is_empty());
                return packet;
            }
        }
    }
    fn init_io(io: &TcpStream) {
        io.set_nonblocking(true).unwrap();
    }
    fn connect_packet(version: MqttVersion) -> Packet {
        let mut properties = Properties::new();
        if version.is_v5() {
            properties.push(Property::SessionExpiryInterval(30));
        }
        Packet::Connect(ConnectPacket {
            version,
            client_id: "qos2-stage".into(),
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

    #[test]
    fn real_tcp_script_rebinds_after_ambiguous_pubrec_write_for_both_versions() {
        for version in [MqttVersion::V311, MqttVersion::V5] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let broker = thread::spawn(move || {
                let (mut first, _) = listener.accept().unwrap();
                init_io(&first);
                assert!(matches!(
                    read_packet(&mut first, version),
                    Packet::Connect(_)
                ));
                write_packet(&mut first, version, connack(false));
                write_packet(
                    &mut first,
                    version,
                    Packet::Publish(PublishPacket {
                        dup: false,
                        qos: QoS::ExactlyOnce,
                        retain: false,
                        topic: "stage/topic".into(),
                        packet_id: Some(19),
                        payload: Bytes::from_static(b"wire-message"),
                        properties: Properties::new(),
                    }),
                );
                assert!(
                    matches!(read_packet(&mut first, version), Packet::PubRec(ack) if ack.packet_id == 19 && ack.reason_code == 0)
                );
                // Signal that the broker received PUBREC before the client
                // retires the transport, without depending on EOF delivery.
                assert_eq!(retry_io(|| first.write(&[0xff])).unwrap(), 1);
                drop(first);

                let (mut second, _) = listener.accept().unwrap();
                init_io(&second);
                assert!(matches!(
                    read_packet(&mut second, version),
                    Packet::Connect(_)
                ));
                write_packet(&mut second, version, connack(true));
                write_packet(&mut second, version, Packet::PubRel(SimpleAck::success(19)));
                assert!(
                    matches!(read_packet(&mut second, version), Packet::PubComp(ack) if ack.packet_id == 19 && ack.reason_code == 0)
                );
            });

            let requested_expiry = version.is_v5().then_some(30);
            let mut session = SessionClient::new(version, 4, 1024).unwrap();
            let old = session
                .begin_transport_with_expiry(false, requested_expiry)
                .unwrap();
            let mut first = TcpStream::connect(address).unwrap();
            init_io(&first);
            write_packet(&mut first, version, connect_packet(version));
            let Packet::ConnAck(connack) = read_packet(&mut first, version) else {
                panic!("expected CONNACK")
            };
            assert!(!connack.session_present);
            session
                .accept_connack(old, connack.session_present)
                .unwrap();
            let Packet::Publish(publish) = read_packet(&mut first, version) else {
                panic!("expected PUBLISH")
            };
            assert_eq!(publish.qos, QoS::ExactlyOnce);
            session
                .receive_publish(
                    old,
                    publish.packet_id.unwrap(),
                    publish.topic,
                    publish.payload.to_vec(),
                )
                .unwrap();
            let rec = session.next_inbound_ack(old).unwrap().unwrap();
            assert!(matches!(
                session
                    .begin_write(old, rec.id, rec.ticket, rec.kind)
                    .unwrap(),
                SendAction::PubRec { reason: 0, .. }
            ));
            write_packet(
                &mut first,
                version,
                Packet::PubRec(SimpleAck::success(rec.id)),
            );
            // The marker proves the server received PUBREC; the external
            // completion is deliberately absent when this socket is retired.
            let mut marker = [0];
            assert_eq!(retry_io(|| first.read(&mut marker)).unwrap(), 1);
            assert_eq!(marker, [0xff]);
            session.begin_retirement(old).unwrap();
            drop(first); // No outstanding foreign operations in this harness.
            session.retirement_complete(old).unwrap();
            assert_eq!(
                session.write_complete(old, rec.id, rec.ticket, rec.kind),
                Err(SessionError::WrongLeaseOrState)
            );

            let new = session
                .begin_transport_with_expiry(false, requested_expiry)
                .unwrap();
            let mut second = TcpStream::connect(address).unwrap();
            init_io(&second);
            write_packet(&mut second, version, connect_packet(version));
            let Packet::ConnAck(connack) = read_packet(&mut second, version) else {
                panic!("expected CONNACK")
            };
            assert!(connack.session_present);
            session
                .accept_connack(new, connack.session_present)
                .unwrap();
            let Packet::PubRel(rel) = read_packet(&mut second, version) else {
                panic!("expected PUBREL")
            };
            assert_eq!(
                session.receive_pubrel(new, rel.packet_id, rel.reason_code),
                Ok(ReleaseOutcome::Delivered)
            );
            assert_eq!(session.pop_delivery().unwrap().payload, b"wire-message");
            assert!(session.pop_delivery().is_none());
            let comp = session.next_inbound_ack(new).unwrap().unwrap();
            assert!(matches!(
                session
                    .begin_write(new, comp.id, comp.ticket, comp.kind)
                    .unwrap(),
                SendAction::PubComp { reason: 0, .. }
            ));
            write_packet(
                &mut second,
                version,
                Packet::PubComp(SimpleAck::success(comp.id)),
            );
            session
                .write_complete(new, comp.id, comp.ticket, comp.kind)
                .unwrap();
            broker.join().unwrap();
        }
    }
}
