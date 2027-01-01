//! A small **blocking** MQTT client on top of [`stem-mqtt-proto`](https://docs.rs/stem-mqtt-proto).
//!
//! No async runtime, no TLS stack of its own (the optional `rustls` feature adds [`tls`] for PCs): it drives the codec over any [`Transport`] (a
//! `std::net::TcpStream` on a PC or on an ESP32 with ESP-IDF `std`, a TLS stream, a test double).
//! The caller owns the loop: call [`Client::poll`] regularly, it receives messages and keeps the
//! connection alive (PINGREQ) by itself.
//!
//! ```no_run
//! use std::net::TcpStream;
//! use std::time::Duration;
//! use mqtt_client_blocking::{Client, Options, QoS};
//!
//! let stream = TcpStream::connect("192.168.1.10:1883")?;
//! let mut client = Client::connect(stream, Options::new("weather-c6"))?;
//! client.subscribe("home/+/command", QoS::AtLeastOnce)?;
//! client.publish("home/c6/status", b"online", QoS::AtLeastOnce, true)?;
//! loop {
//!     if let Some(msg) = client.poll(Duration::from_millis(500))? {
//!         println!("{}: {}", msg.topic, String::from_utf8_lossy(&msg.payload));
//!     }
//! }
//! # Ok::<(), mqtt_client_blocking::Error>(())
//! ```
//!
//! Scope: QoS 0 and 1 for publishing. Legacy receiving accepts QoS 2 but does not track packet
//! IDs, so a retransmitted PUBLISH can be delivered again; it is not exactly-once delivery.
//! Publishing at QoS 2 is refused with [`Error::Unsupported`]. Reconnecting is the caller's job: after an error, drop the
//! client and connect again.

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

/// Experimental callback-free QoS 2 driver; the foreign caller owns I/O.
#[cfg(feature = "foreign-qos2")]
pub mod foreign_qos2;

/// Opt-in durable foreign QoS 2 interface; unsupported platforms fail explicitly.
#[cfg(feature = "foreign-qos2")]
pub mod durable_foreign_qos2;

// Private durability reducer; not wired to storage, networking or FFI.
#[cfg(feature = "foreign-qos2")]
#[allow(dead_code)]
mod foreign_qos2_durable_model;

// Private wire adapter experiment; no public or Blood API.
#[cfg(all(feature = "foreign-qos2", target_os = "linux"))]
#[allow(dead_code)]
mod foreign_qos2_durable_wire;

// Private reducer/journal integration; not a network driver or public API.
#[cfg(all(feature = "foreign-qos2", target_os = "linux"))]
#[allow(dead_code)]
mod foreign_qos2_durable_store;

// Private storage experiment; not wired to any session or foreign API.
#[cfg(all(feature = "foreign-qos2", target_os = "linux"))]
#[allow(dead_code)]
mod foreign_qos2_journal;

// Staged foreign I/O retirement barrier; not wired to the legacy client or FFI.
#[allow(dead_code)]
mod foreign_session_transport;

// Staged internal model, deliberately not wired to the legacy client or FFI.
#[allow(dead_code)]
mod qos2_session;

// Private TCP retirement/rebind stage; not exposed by the legacy client or FFI.
#[allow(dead_code)]
mod tcp_session_transport;

#[cfg(feature = "rustls")]
pub mod tls;

use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use mqtt_proto::MqttError;
use mqtt_proto::ack::SimpleAck;
use mqtt_proto::connect::{ConnectPacket, Will};
use mqtt_proto::packet::{DisconnectPacket, MAX_PACKET_SIZE, Packet};
use mqtt_proto::properties::{Properties, Property};
use mqtt_proto::publish::PublishPacket;
use mqtt_proto::subscribe::{SubscribeFilter, SubscribePacket, UnsubscribePacket};
pub use mqtt_proto::{MqttVersion, QoS};

/// How long [`Client::connect`], [`Client::publish`] at QoS 1 and [`Client::subscribe`] wait for
/// the broker's answer.
pub const DEFAULT_ACK_TIMEOUT: Duration = Duration::from_secs(5);

/// A byte stream with a read timeout, so that [`Client::poll`] can wait a bounded time.
pub trait Transport: Read + Write {
    /// Make reads fail with `WouldBlock` / `TimedOut` after `timeout` (None: block).
    fn set_read_timeout(&mut self, timeout: Option<Duration>) -> io::Result<()>;
}

impl Transport for TcpStream {
    fn set_read_timeout(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        TcpStream::set_read_timeout(self, timeout)
    }
}

/// A message the client sends if the connection is lost without a DISCONNECT.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WillMessage {
    pub topic: String,
    pub payload: Vec<u8>,
    pub qos: QoS,
    pub retain: bool,
}

/// Connection settings.
#[derive(Debug, Clone)]
pub struct Options {
    pub client_id: String,
    pub username: Option<String>,
    pub password: Option<Vec<u8>>,
    /// Protocol version (default 3.1.1).
    pub version: MqttVersion,
    /// Keep-alive announced to the broker, in whole seconds (0 turns it off). Default 30 s.
    pub keep_alive: Duration,
    /// Start with a clean session (default true).
    pub clean_session: bool,
    pub will: Option<WillMessage>,
    /// How often to send PINGREQ when idle (default: half the keep-alive).
    pub ping_interval: Option<Duration>,
    /// How long to wait for CONNACK, PUBACK and SUBACK (default [`DEFAULT_ACK_TIMEOUT`]).
    pub ack_timeout: Duration,
}

impl Options {
    pub fn new(client_id: impl Into<String>) -> Self {
        Self {
            client_id: client_id.into(),
            username: None,
            password: None,
            version: MqttVersion::V311,
            keep_alive: Duration::from_secs(30),
            clean_session: true,
            will: None,
            ping_interval: None,
            ack_timeout: DEFAULT_ACK_TIMEOUT,
        }
    }

    pub fn credentials(
        mut self,
        username: impl Into<String>,
        password: impl Into<Vec<u8>>,
    ) -> Self {
        self.username = Some(username.into());
        self.password = Some(password.into());
        self
    }

    pub fn will(mut self, will: WillMessage) -> Self {
        self.will = Some(will);
        self
    }
}

/// Opt-in logical inbound limits for [`Client::connect_with_limits`].
///
/// `max_incoming_packet_size` counts the complete encoded first frame.
/// `max_inbox_bytes` counts only topic UTF-8 bytes plus payload bytes in the
/// queued inbox; `max_inbox_messages` counts queued messages. All three must
/// be nonzero, and the frame cap cannot exceed the MQTT protocol maximum.
/// Limits exclude the 1 KiB read chunk, parser allocations, packet/property
/// copies, spare capacity, transport/TLS state and messages handed to callers.
/// They are not a total-memory, time, or security bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientLimits {
    pub max_incoming_packet_size: usize,
    pub max_inbox_messages: usize,
    pub max_inbox_bytes: usize,
}

/// A message received from the broker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    pub topic: String,
    pub payload: Vec<u8>,
    pub qos: QoS,
    pub retain: bool,
}

/// What went wrong.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("i/o error: {0}")]
    Io(#[from] io::Error),
    #[error("protocol error: {0}")]
    Protocol(#[from] MqttError),
    /// The broker refused the connection (the CONNACK reason code).
    #[error("connection refused by the broker (code {0})")]
    Refused(u8),
    /// The connection was closed by the broker (or the DISCONNECT packet came).
    #[error("connection closed")]
    Closed,
    /// No answer in time (what was awaited).
    #[error("timed out waiting for {0}")]
    Timeout(&'static str),
    /// The broker answered with something that does not fit (what happened).
    #[error("unexpected answer: {0}")]
    Unexpected(&'static str),
    /// A feature this client does not have (publishing at QoS 2).
    #[error("not supported: {0}")]
    Unsupported(&'static str),
    /// The broker rejected a subscription.
    #[error("subscription refused (code {0})")]
    SubscribeRefused(u8),
}

pub type Result<T> = std::result::Result<T, Error>;

/// Traffic counters (for a status screen).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Stats {
    pub packets_tx: u64,
    pub packets_rx: u64,
    pub bytes_tx: u64,
    pub bytes_rx: u64,
    /// PUBLISH packets sent / received (application messages).
    pub messages_tx: u64,
    pub messages_rx: u64,
}

/// A connected client.
#[derive(Debug)]
pub struct Client<T: Transport> {
    io: T,
    version: MqttVersion,
    buf: BytesMut,
    keep_alive: Duration,
    ping_every: Duration,
    ack_timeout: Duration,
    last_tx: Instant,
    ping_sent: Option<Instant>,
    next_id: u16,
    stats: Stats,
    inbox: VecDeque<Message>,
    limits: Option<ClientLimits>,
    inbox_bytes: usize,
    terminal_inbound: Option<&'static str>,
    reject_incoming_qos2: bool,
    session_present: bool,
}

impl<T: Transport> Client<T> {
    /// Send CONNECT over `io` and wait for the broker's answer.
    pub fn connect(io: T, opts: Options) -> Result<Self> {
        Self::connect_inner(io, opts, None, None)
    }

    /// Connect with an explicit MQTT 5 Session Expiry Interval, in seconds.
    /// A zero interval expires the session on disconnect; `u32::MAX` requests
    /// no expiry. MQTT 3.1.1 cannot encode this property and is rejected before
    /// transport I/O. Clean Session/Start and expiry are independent.
    pub fn connect_with_session_expiry(io: T, opts: Options, seconds: u32) -> Result<Self> {
        Self::connect_inner(io, opts, None, Some(seconds))
    }

    /// Connect with explicit logical input bounds. After a limit failure, all
    /// operations except draining already queued messages with `poll` fail;
    /// the drain performs no transport I/O. Drop the client after draining.
    /// This constructor requires CONNACK as the first inbound packet and
    /// preserves bytes following it for the returned client. The original
    /// `connect` retains its existing behavior.
    pub fn connect_with_limits(io: T, opts: Options, limits: ClientLimits) -> Result<Self> {
        Self::connect_with_optional_expiry_and_limits(io, opts, limits, None)
    }

    /// Connect with both input bounds and an explicit MQTT 5 session expiry.
    pub fn connect_with_limits_and_session_expiry(
        io: T,
        opts: Options,
        limits: ClientLimits,
        seconds: u32,
    ) -> Result<Self> {
        Self::connect_with_optional_expiry_and_limits(io, opts, limits, Some(seconds))
    }

    fn connect_with_optional_expiry_and_limits(
        io: T,
        opts: Options,
        limits: ClientLimits,
        expiry: Option<u32>,
    ) -> Result<Self> {
        if limits.max_incoming_packet_size == 0
            || limits.max_incoming_packet_size > MAX_PACKET_SIZE
            || limits.max_inbox_messages == 0
            || limits.max_inbox_bytes == 0
        {
            return Err(Error::Protocol(MqttError::Protocol(
                "invalid inbound client limits".into(),
            )));
        }
        Self::connect_inner(io, opts, Some(limits), expiry)
    }

    fn connect_inner(
        mut io: T,
        opts: Options,
        limits: Option<ClientLimits>,
        expiry: Option<u32>,
    ) -> Result<Self> {
        if expiry.is_some() && !opts.version.is_v5() {
            return Err(Error::Protocol(MqttError::Protocol(
                "session expiry interval requires MQTT 5".into(),
            )));
        }
        let mut properties = Properties::new();
        if let Some(seconds) = expiry {
            properties.push(Property::SessionExpiryInterval(seconds));
        }
        let keep_alive_secs = u16::try_from(opts.keep_alive.as_secs()).unwrap_or(u16::MAX);
        let keep_alive = Duration::from_secs(u64::from(keep_alive_secs));
        let ping_every = opts.ping_interval.unwrap_or(keep_alive / 2);
        let connect = ConnectPacket {
            version: opts.version,
            client_id: opts.client_id,
            clean_start: opts.clean_session,
            keep_alive: keep_alive_secs,
            username: opts.username,
            password: opts.password.map(Bytes::from),
            will: opts.will.map(|w| Will {
                topic: w.topic,
                payload: Bytes::from(w.payload),
                qos: w.qos,
                retain: w.retain,
                properties: Properties::default(),
                delay_interval: 0,
            }),
            properties,
        };
        let mut client = Self {
            io: {
                // A TLS stream runs its handshake on the first write: give that the whole ack
                // timeout, not the short poll slice (`pump` sets its own timeout per read).
                io.set_read_timeout(Some(opts.ack_timeout.max(Duration::from_millis(50))))?;
                io
            },
            version: opts.version,
            buf: BytesMut::new(),
            keep_alive,
            ping_every,
            ack_timeout: opts.ack_timeout,
            last_tx: Instant::now(),
            ping_sent: None,
            next_id: 0,
            stats: Stats::default(),
            inbox: VecDeque::new(),
            limits,
            inbox_bytes: 0,
            terminal_inbound: None,
            reject_incoming_qos2: false,
            session_present: false,
        };
        client.send(&Packet::Connect(connect))?;
        let deadline = Instant::now() + client.ack_timeout;
        if let Some(limits) = limits {
            // Return immediately at CONNACK, leaving any later frames in the
            // read buffer for the returned client. No message can be ACKed
            // and then lost inside a failed constructor.
            loop {
                match Packet::decode_with_limit(
                    &mut client.buf,
                    client.version,
                    limits.max_incoming_packet_size,
                )? {
                    Some(Packet::ConnAck(ack)) => {
                        client.stats.packets_rx += 1;
                        if !ack.reason_code.is_success() {
                            return Err(Error::Refused(ack.reason_code.0));
                        }
                        client.session_present = ack.session_present;
                        return Ok(client);
                    }
                    Some(_) => return Err(Error::Unexpected("packet before CONNACK")),
                    None => {}
                }
                if Instant::now() >= deadline {
                    return Err(Error::Timeout("CONNACK"));
                }
                client.read_into_buffer(Duration::from_millis(50))?;
            }
        }
        loop {
            for packet in client.pump(Duration::from_millis(50))? {
                if let Packet::ConnAck(ack) = packet {
                    if !ack.reason_code.is_success() {
                        return Err(Error::Refused(ack.reason_code.0));
                    }
                    client.session_present = ack.session_present;
                    return Ok(client);
                }
            }
            if Instant::now() >= deadline {
                return Err(Error::Timeout("CONNACK"));
            }
        }
    }

    /// Whether the broker kept a session for this client id.
    pub fn session_present(&self) -> bool {
        self.session_present
    }

    pub fn stats(&self) -> Stats {
        self.stats
    }

    /// Number of received messages waiting for `poll`. These can be drained
    /// after a terminal inbound failure without performing further transport I/O.
    pub fn pending_messages(&self) -> usize {
        self.inbox.len()
    }

    /// Prevent future incoming QoS 2 PUBLISH/PUBREL processing. The first
    /// such packet makes the client terminal, without sending PUBREC/PUBCOMP;
    /// messages already queued can still be drained. Enable this immediately
    /// after a limited CONNECT to avoid untracked QoS 2 retransmissions.
    pub fn reject_incoming_qos2(&mut self) {
        self.reject_incoming_qos2 = true;
    }

    /// Publish a message. QoS 1 waits for the broker's PUBACK; QoS 2 is not supported.
    /// For compatibility this method does not inspect MQTT 5 PUBACK reason codes.
    pub fn publish(&mut self, topic: &str, payload: &[u8], qos: QoS, retain: bool) -> Result<()> {
        self.publish_impl(topic, payload, qos, retain, false)
    }

    /// Publish and check MQTT 5 PUBACK reason codes; success and no matching
    /// subscribers are accepted, all other codes return an error.
    pub fn publish_checked(
        &mut self,
        topic: &str,
        payload: &[u8],
        qos: QoS,
        retain: bool,
    ) -> Result<()> {
        self.publish_impl(topic, payload, qos, retain, true)
    }

    fn publish_impl(
        &mut self,
        topic: &str,
        payload: &[u8],
        qos: QoS,
        retain: bool,
        checked: bool,
    ) -> Result<()> {
        self.check_limit_state()?;
        let packet_id = match qos {
            QoS::AtMostOnce => None,
            QoS::AtLeastOnce => Some(self.next_packet_id()),
            QoS::ExactlyOnce => return Err(Error::Unsupported("publishing at QoS 2")),
        };
        self.send(&Packet::Publish(PublishPacket {
            dup: false,
            qos,
            retain,
            topic: topic.to_string(),
            packet_id,
            payload: Bytes::copy_from_slice(payload),
            properties: Properties::default(),
        }))?;
        self.stats.messages_tx += 1;
        if let Some(id) = packet_id {
            let code = self.wait_for("PUBACK", |p| match p {
                Packet::PubAck(a) if a.packet_id == id => Some(a.reason_code),
                _ => None,
            })?;
            if checked && self.version.is_v5() && !matches!(code, 0x00 | 0x10) {
                return Err(Error::Protocol(MqttError::Protocol(format!(
                    "PUBACK rejected or invalid reason code {code:#04x}"
                ))));
            }
        }
        Ok(())
    }

    /// Subscribe to a topic filter (`+` and `#` allowed) and wait for the SUBACK.
    pub fn subscribe(&mut self, filter: &str, qos: QoS) -> Result<()> {
        self.subscribe_impl(filter, qos, false)
    }

    /// Subscribe with exact single-filter SUBACK cardinality and granted QoS checks.
    pub fn subscribe_checked(&mut self, filter: &str, qos: QoS) -> Result<()> {
        self.subscribe_impl(filter, qos, true)
    }

    fn subscribe_impl(&mut self, filter: &str, qos: QoS, checked: bool) -> Result<()> {
        self.check_limit_state()?;
        let id = self.next_packet_id();
        self.send(&Packet::Subscribe(SubscribePacket {
            packet_id: id,
            filters: vec![SubscribeFilter::new(filter, qos)],
            properties: Properties::default(),
        }))?;
        let (count, code) = self.wait_for("SUBACK", |p| match p {
            Packet::SubAck(a) if a.packet_id == id => {
                Some((a.reason_codes.len(), a.reason_codes.first().copied()))
            }
            _ => None,
        })?;
        if checked && count != 1 {
            return Err(Error::Unexpected(
                "SUBACK reason count does not match the single filter",
            ));
        }
        match code {
            Some(c) if c.is_success() && (!checked || c.0 <= qos.as_u8()) => Ok(()),
            Some(c) if !c.is_success() => Err(Error::SubscribeRefused(c.0)),
            Some(_) => Err(Error::Unexpected("SUBACK granted invalid or higher QoS")),
            None => Err(Error::Unexpected("SUBACK without a reason code")),
        }
    }

    /// Unsubscribe and wait for UNSUBACK. For compatibility this method does
    /// not inspect MQTT 5 UNSUBACK reason codes.
    pub fn unsubscribe(&mut self, filter: &str) -> Result<()> {
        self.unsubscribe_impl(filter, false)
    }

    /// Unsubscribe and check the single MQTT 5 UNSUBACK reason code.
    pub fn unsubscribe_checked(&mut self, filter: &str) -> Result<()> {
        self.unsubscribe_impl(filter, true)
    }

    fn unsubscribe_impl(&mut self, filter: &str, checked: bool) -> Result<()> {
        self.check_limit_state()?;
        let id = self.next_packet_id();
        self.send(&Packet::Unsubscribe(UnsubscribePacket {
            packet_id: id,
            topic_filters: vec![filter.to_string()],
            properties: Properties::default(),
        }))?;
        let (count, code) = self.wait_for("UNSUBACK", |p| match p {
            Packet::UnsubAck(a) if a.packet_id == id => {
                Some((a.reason_codes.len(), a.reason_codes.first().copied()))
            }
            _ => None,
        })?;
        if checked && self.version.is_v5() {
            if count != 1 {
                return Err(Error::Unexpected(
                    "UNSUBACK reason count does not match the single filter",
                ));
            }
            let code = code.expect("count checked");
            if !matches!(code, 0x00 | 0x11) {
                return Err(Error::Protocol(MqttError::Protocol(format!(
                    "UNSUBACK rejected or invalid reason code {code:#04x}"
                ))));
            }
        }
        Ok(())
    }

    /// Wait up to `wait` for a message. Also answers the broker's acknowledgements and sends a
    /// PINGREQ when the connection has been idle, so call it at least every few seconds.
    /// After an opt-in inbound limit or QoS 2 rejection, this returns already
    /// queued messages without I/O, then returns the terminal error.
    pub fn poll(&mut self, wait: Duration) -> Result<Option<Message>> {
        // Already queued messages may have been acknowledged on the wire.
        // Even a terminal limit failure must not make those messages vanish.
        if let Some(m) = self.pop_inbox() {
            return Ok(Some(m));
        }
        self.check_limit_state()?;
        self.keep_alive_tick()?;
        self.pump(wait)?;
        self.keep_alive_tick()?;
        Ok(self.pop_inbox())
    }

    /// Say goodbye (no will message is sent) and give the transport back.
    pub fn disconnect(mut self) -> Result<T> {
        self.check_limit_state()?;
        self.send(&Packet::Disconnect(DisconnectPacket::normal()))?;
        Ok(self.io)
    }

    // ── internals ───────────────────────────────────────────────────────────

    fn check_limit_state(&self) -> Result<()> {
        if let Some(reason) = self.terminal_inbound {
            return Err(Error::Protocol(MqttError::Protocol(reason.into())));
        }
        Ok(())
    }

    fn pop_inbox(&mut self) -> Option<Message> {
        let message = self.inbox.pop_front()?;
        if self.limits.is_some() {
            self.inbox_bytes -= message.topic.len() + message.payload.len();
        }
        Some(message)
    }

    fn next_packet_id(&mut self) -> u16 {
        self.next_id = self.next_id.checked_add(1).unwrap_or(1);
        self.next_id
    }

    fn send(&mut self, packet: &Packet) -> Result<()> {
        let bytes = packet.encode(self.version)?;
        self.io.write_all(&bytes)?;
        self.io.flush()?;
        self.stats.packets_tx += 1;
        self.stats.bytes_tx += bytes.len() as u64;
        self.last_tx = Instant::now();
        Ok(())
    }

    /// Send a PINGREQ when idle, fail when the broker does not answer one.
    fn keep_alive_tick(&mut self) -> Result<()> {
        if self.keep_alive.is_zero() {
            return Ok(());
        }
        if let Some(sent) = self.ping_sent {
            if sent.elapsed() > self.keep_alive {
                return Err(Error::Timeout("PINGRESP"));
            }
        } else if self.last_tx.elapsed() >= self.ping_every {
            self.send(&Packet::PingReq)?;
            self.ping_sent = Some(Instant::now());
        }
        Ok(())
    }

    /// Read what arrives within `wait`, handle protocol packets, queue messages, and return the
    /// acknowledgement packets for the caller that is waiting for one.
    fn pump(&mut self, wait: Duration) -> Result<Vec<Packet>> {
        // Limited CONNECT may leave complete frames behind after CONNACK.
        // Parse them before another read, including when the peer has closed.
        // The legacy path retains its existing read-first behavior.
        if self.limits.is_some() && !self.buf.is_empty() {
            let (acks, progressed) = self.decode_buffer()?;
            if progressed {
                return Ok(acks);
            }
        }
        self.read_into_buffer(wait)?;
        self.decode_buffer().map(|(acks, _)| acks)
    }

    fn read_into_buffer(&mut self, wait: Duration) -> Result<()> {
        self.io
            .set_read_timeout(Some(wait.max(Duration::from_millis(1))))?;
        let mut chunk = [0u8; 1024];
        match self.io.read(&mut chunk) {
            Ok(0) => return Err(Error::Closed),
            Ok(n) => {
                self.stats.bytes_rx += n as u64;
                self.buf.extend_from_slice(&chunk[..n]);
            }
            // `Interrupted`: a signal arrived while the read was blocked (SIGINT or SIGTERM to a program that handles
            // them). Nothing was read and the connection is whole, so it is "nothing yet", not a broken link: a program
            // that is told to stop must still be able to say goodbye over this connection.
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                ) => {}
            Err(e) => return Err(e.into()),
        }
        Ok(())
    }

    fn decode_buffer(&mut self) -> Result<(Vec<Packet>, bool)> {
        let mut acks = Vec::new();
        let mut progressed = false;
        loop {
            let decoded = if let Some(limits) = self.limits {
                Packet::decode_with_limit(
                    &mut self.buf,
                    self.version,
                    limits.max_incoming_packet_size,
                )
            } else {
                Packet::decode(&mut self.buf, self.version)
            };
            let packet = match decoded {
                Ok(Some(packet)) => packet,
                Ok(None) => break,
                Err(error) => {
                    if self.limits.is_some() && matches!(error, MqttError::PacketTooLarge(_)) {
                        self.terminal_inbound = Some("inbound limit exceeded; client is terminal");
                    }
                    return Err(error.into());
                }
            };
            progressed = true;
            self.stats.packets_rx += 1;
            match packet {
                Packet::Publish(p) => {
                    if self.reject_incoming_qos2 && p.qos == QoS::ExactlyOnce {
                        self.terminal_inbound =
                            Some("incoming QoS 2 is unsupported; client is terminal");
                        return Err(Error::Unsupported("incoming QoS 2"));
                    }
                    self.stats.messages_rx += 1;
                    let ack = match (p.qos, p.packet_id) {
                        (QoS::AtLeastOnce, Some(id)) => {
                            Some(Packet::PubAck(SimpleAck::success(id)))
                        }
                        (QoS::ExactlyOnce, Some(id)) => {
                            Some(Packet::PubRec(SimpleAck::success(id)))
                        }
                        _ => None,
                    };
                    if let Some(limits) = self.limits {
                        let next_bytes = p
                            .topic
                            .len()
                            .checked_add(p.payload.len())
                            .and_then(|len| self.inbox_bytes.checked_add(len));
                        if self.inbox.len() >= limits.max_inbox_messages
                            || next_bytes.is_none_or(|len| len > limits.max_inbox_bytes)
                        {
                            self.terminal_inbound =
                                Some("inbound limit exceeded; client is terminal");
                            return Err(Error::Protocol(MqttError::Protocol(
                                "incoming message inbox limit exceeded".into(),
                            )));
                        }
                        self.inbox_bytes = next_bytes.expect("checked above");
                    }
                    self.inbox.push_back(Message {
                        topic: p.topic,
                        payload: p.payload.to_vec(),
                        qos: p.qos,
                        retain: p.retain,
                    });
                    if let Some(a) = ack {
                        self.send(&a)?;
                    }
                }
                Packet::PubRel(a) => {
                    if self.reject_incoming_qos2 {
                        self.terminal_inbound =
                            Some("incoming QoS 2 is unsupported; client is terminal");
                        return Err(Error::Unsupported("incoming QoS 2 PUBREL"));
                    }
                    self.send(&Packet::PubComp(SimpleAck::success(a.packet_id)))?
                }
                Packet::PingResp => self.ping_sent = None,
                Packet::Disconnect(_) => return Err(Error::Closed),
                other @ (Packet::ConnAck(_)
                | Packet::PubAck(_)
                | Packet::SubAck(_)
                | Packet::UnsubAck(_)) => {
                    acks.push(other);
                }
                _ => {}
            }
        }
        Ok((acks, progressed))
    }

    /// Wait for the first packet `matcher` accepts (messages that arrive meanwhile are queued).
    fn wait_for<R>(
        &mut self,
        what: &'static str,
        mut matcher: impl FnMut(&Packet) -> Option<R>,
    ) -> Result<R> {
        let deadline = Instant::now() + self.ack_timeout;
        loop {
            for packet in self.pump(Duration::from_millis(50))? {
                if let Some(r) = matcher(&packet) {
                    return Ok(r);
                }
            }
            self.keep_alive_tick()?;
            if Instant::now() >= deadline {
                return Err(Error::Timeout(what));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mqtt_proto::connect::{ConnAckPacket, ConnectReasonCode};
    use mqtt_proto::subscribe::{SubAckPacket, SubAckReasonCode};

    /// A scripted transport: `incoming` chunks come out one per read, everything written is kept.
    #[derive(Default)]
    struct Script {
        incoming: VecDeque<Vec<u8>>,
        written: Vec<u8>,
        closed_after_script: bool,
        /// The next reads fail this many times with `Interrupted`, as a read does when a signal arrives.
        interrupts: usize,
    }

    impl Read for Script {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.interrupts > 0 {
                self.interrupts -= 1;
                return Err(io::ErrorKind::Interrupted.into());
            }
            match self.incoming.pop_front() {
                Some(chunk) => {
                    let n = chunk.len().min(buf.len());
                    buf[..n].copy_from_slice(&chunk[..n]);
                    if n < chunk.len() {
                        self.incoming.push_front(chunk[n..].to_vec());
                    }
                    Ok(n)
                }
                None if self.closed_after_script => Ok(0),
                None => {
                    std::thread::sleep(Duration::from_millis(2));
                    Err(io::ErrorKind::TimedOut.into())
                }
            }
        }
    }

    impl Write for Script {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.written.extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl Transport for Script {
        fn set_read_timeout(&mut self, _: Option<Duration>) -> io::Result<()> {
            Ok(())
        }
    }

    fn bytes(p: &Packet) -> Vec<u8> {
        p.encode(MqttVersion::V311).expect("encodes").to_vec()
    }

    fn connack(code: u8) -> Vec<u8> {
        bytes(&Packet::ConnAck(ConnAckPacket {
            session_present: false,
            reason_code: ConnectReasonCode::from_v311_return_code(code),
            properties: Properties::default(),
        }))
    }

    fn publish_in(topic: &str, payload: &[u8], qos: QoS, id: Option<u16>) -> Vec<u8> {
        bytes(&Packet::Publish(PublishPacket {
            dup: false,
            qos,
            retain: false,
            topic: topic.into(),
            packet_id: id,
            payload: Bytes::copy_from_slice(payload),
            properties: Properties::default(),
        }))
    }

    fn connected(extra: Vec<Vec<u8>>) -> Client<Script> {
        let mut s = Script::default();
        s.incoming.push_back(connack(0));
        s.incoming.extend(extra);
        Client::connect(s, Options::new("test")).expect("connects")
    }

    fn decode_all(written: &[u8]) -> Vec<Packet> {
        let mut buf = BytesMut::from(written);
        let mut out = Vec::new();
        while let Some(p) = Packet::decode(&mut buf, MqttVersion::V311).expect("decodes") {
            out.push(p);
        }
        out
    }

    fn connected_v5() -> Client<Script> {
        let mut io = Script::default();
        io.incoming.push_back(vec![0x20, 3, 0, 0, 0]);
        let mut opts = Options::new("test-v5");
        opts.version = MqttVersion::V5;
        Client::connect(io, opts).unwrap()
    }

    #[test]
    fn checked_puback_reason_codes_and_legacy_compatibility() {
        for (code, success) in [
            (0x00, true),
            (0x10, true),
            (0x11, false),
            (0x80, false),
            (0x87, false),
        ] {
            let mut c = connected_v5();
            c.io.incoming.push_back(vec![0x40, 4, 0, 1, code, 0]);
            assert_eq!(
                c.publish_checked("a", b"x", QoS::AtLeastOnce, false)
                    .is_ok(),
                success,
                "code {code:#x}"
            );
        }
        let mut c = connected_v5();
        c.io.incoming.push_back(vec![0x40, 4, 0, 1, 0x87, 0]);
        assert!(
            c.publish("a", b"x", QoS::AtLeastOnce, false).is_ok(),
            "legacy method remains unchanged"
        );
    }

    #[test]
    fn checked_unsuback_reason_codes_cardinality_and_legacy_compatibility() {
        for (codes, success) in [
            (vec![0x00], true),
            (vec![0x11], true),
            (vec![0x12], false),
            (vec![0x87], false),
            (vec![], false),
            (vec![0, 0], false),
        ] {
            let mut c = connected_v5();
            let mut ack = vec![0xb0, (3 + codes.len()) as u8, 0, 1, 0];
            ack.extend_from_slice(&codes);
            c.io.incoming.push_back(ack);
            assert_eq!(
                c.unsubscribe_checked("a").is_ok(),
                success,
                "codes {codes:?}"
            );
        }
        let mut c = connected_v5();
        c.io.incoming.push_back(vec![0xb0, 4, 0, 1, 0, 0x87]);
        assert!(
            c.unsubscribe("a").is_ok(),
            "legacy method remains unchanged"
        );
        let mut c = connected(vec![vec![0xb0, 2, 0, 1]]);
        assert!(
            c.unsubscribe_checked("a").is_ok(),
            "MQTT 3.1.1 UNSUBACK has no reasons"
        );
    }

    #[test]
    fn checked_suback_rejects_overgrant_and_wrong_cardinality() {
        for (codes, success) in [
            (vec![0], true),
            (vec![1], true),
            (vec![2], false),
            (vec![0x80], false),
            (vec![], false),
            (vec![0, 1], false),
        ] {
            let mut c = connected_v5();
            let mut ack = vec![0x90, (3 + codes.len()) as u8, 0, 1, 0];
            ack.extend_from_slice(&codes);
            c.io.incoming.push_back(ack);
            assert_eq!(
                c.subscribe_checked("a", QoS::AtLeastOnce).is_ok(),
                success,
                "codes {codes:?}"
            );
        }
    }

    #[test]
    fn legacy_qos2_retransmission_remains_duplicated_for_compatibility() {
        let mut c = connected(vec![]);
        let first = publish_in("a", b"x", QoS::ExactlyOnce, Some(9));
        let mut duplicate = first.clone();
        duplicate[0] |= 0x08; // DUP=1, same packet id
        c.io.incoming.push_back(first);
        c.io.incoming.push_back(duplicate);
        assert_eq!(
            c.poll(Duration::from_millis(5)).unwrap().unwrap().payload,
            b"x"
        );
        assert_eq!(
            c.poll(Duration::from_millis(5)).unwrap().unwrap().payload,
            b"x"
        );
    }

    #[test]
    fn qos2_rejection_fences_publish_and_pubrel_without_acknowledgement() {
        for frame in [
            publish_in("a", b"x", QoS::ExactlyOnce, Some(9)),
            vec![0x62, 2, 0, 9],
        ] {
            let mut c = limited_client(small_limits());
            c.reject_incoming_qos2();
            let before = c.io.written.clone();
            c.io.incoming.push_back(frame);
            assert!(matches!(
                c.poll(Duration::from_millis(5)),
                Err(Error::Unsupported(_))
            ));
            assert_eq!(c.pending_messages(), 0);
            assert_eq!(c.io.written, before);
            assert!(c.poll(Duration::from_millis(5)).is_err());
        }
    }

    #[test]
    fn mqtt5_session_expiry_is_explicit_and_version_checked() {
        for (expiry, bounded, clean) in [
            (None, false, true),
            (None, false, false),
            (Some(0), false, true),
            (Some(60), true, false),
            (Some(u32::MAX), false, false),
        ] {
            let mut io = Script::default();
            io.incoming.push_back(vec![0x20, 3, 0, 0, 0]);
            let mut options = Options::new("expiry");
            options.version = MqttVersion::V5;
            options.clean_session = clean;
            let client = match (expiry, bounded) {
                (Some(seconds), true) => Client::connect_with_limits_and_session_expiry(
                    io,
                    options,
                    small_limits(),
                    seconds,
                ),
                (Some(seconds), false) => Client::connect_with_session_expiry(io, options, seconds),
                (None, _) => Client::connect(io, options),
            }
            .unwrap();
            let mut bytes = BytesMut::from(client.io.written.as_slice());
            let Some(Packet::Connect(connect)) =
                Packet::decode(&mut bytes, MqttVersion::V5).unwrap()
            else {
                panic!("expected CONNECT")
            };
            assert_eq!(connect.clean_start, clean);
            let got: Vec<_> = connect
                .properties
                .0
                .iter()
                .filter_map(|p| {
                    if let Property::SessionExpiryInterval(v) = p {
                        Some(*v)
                    } else {
                        None
                    }
                })
                .collect();
            assert_eq!(got, expiry.into_iter().collect::<Vec<_>>());
        }
        // Validation happens before even configuring the transport.
        struct Untouched;
        impl Read for Untouched {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                panic!("read")
            }
        }
        impl Write for Untouched {
            fn write(&mut self, _: &[u8]) -> io::Result<usize> {
                panic!("write")
            }
            fn flush(&mut self) -> io::Result<()> {
                panic!("flush")
            }
        }
        impl Transport for Untouched {
            fn set_read_timeout(&mut self, _: Option<Duration>) -> io::Result<()> {
                panic!("transport configured")
            }
        }
        assert!(matches!(
            Client::connect_with_session_expiry(Untouched, Options::new("v311"), 1),
            Err(Error::Protocol(MqttError::Protocol(_)))
        ));
    }

    #[test]
    fn connect_sends_the_options_and_accepts_a_connack() {
        let mut s = Script::default();
        s.incoming.push_back(connack(0));
        let opts = Options::new("c6").credentials("u", "p").will(WillMessage {
            topic: "dev/status".into(),
            payload: b"offline".to_vec(),
            qos: QoS::AtLeastOnce,
            retain: true,
        });
        let client = Client::connect(s, opts).expect("connects");
        let sent = decode_all(&client.io.written);
        let Packet::Connect(c) = &sent[0] else {
            panic!("first packet is CONNECT")
        };
        assert_eq!(
            (c.client_id.as_str(), c.keep_alive, c.clean_start),
            ("c6", 30, true)
        );
        assert_eq!(c.username.as_deref(), Some("u"));
        assert_eq!(
            c.will.as_ref().map(|w| w.topic.as_str()),
            Some("dev/status")
        );
        assert_eq!(client.stats().packets_tx, 1);
        assert_eq!(client.stats().packets_rx, 1);
    }

    #[test]
    fn a_read_that_a_signal_interrupts_is_not_a_broken_connection() {
        let mut c = connected(vec![publish_in("t", b"hello", QoS::AtMostOnce, None)]);
        c.io.interrupts = 3;
        // interrupted polls give nothing and no error; the message that was waiting arrives afterwards
        let mut got = None;
        for _ in 0..10 {
            got = c
                .poll(Duration::from_millis(5))
                .expect("an interrupt is not an error");
            if got.is_some() {
                break;
            }
        }
        assert_eq!(got.expect("the message").payload, b"hello");
        assert_eq!(c.io.interrupts, 0);
        // any other read error still ends the connection
        struct Broken;
        impl Read for Broken {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(io::ErrorKind::ConnectionReset.into())
            }
        }
        impl Write for Broken {
            fn write(&mut self, b: &[u8]) -> io::Result<usize> {
                Ok(b.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        impl Transport for Broken {
            fn set_read_timeout(&mut self, _: Option<Duration>) -> io::Result<()> {
                Ok(())
            }
        }
        assert!(matches!(
            Client::connect(Broken, Options::new("x")),
            Err(Error::Io(_))
        ));
    }

    #[test]
    fn a_refused_connection_says_why() {
        let mut s = Script::default();
        s.incoming.push_back(connack(5)); // not authorised
        assert!(matches!(
            Client::connect(s, Options::new("x")),
            Err(Error::Refused(_))
        ));
    }

    #[test]
    fn no_connack_times_out() {
        let opts = Options {
            ack_timeout: Duration::from_millis(100),
            ..Options::new("x")
        };
        assert!(matches!(
            Client::connect(Script::default(), opts),
            Err(Error::Timeout("CONNACK"))
        ));
    }

    #[test]
    fn qos0_publish_is_one_packet_and_qos2_is_refused() {
        let mut c = connected(vec![]);
        c.publish("a/b", b"hi", QoS::AtMostOnce, true)
            .expect("sent");
        let sent = decode_all(&c.io.written);
        let Packet::Publish(p) = &sent[1] else {
            panic!("a PUBLISH")
        };
        assert_eq!(
            (p.topic.as_str(), &p.payload[..], p.retain, p.packet_id),
            ("a/b", &b"hi"[..], true, None)
        );
        assert_eq!(c.stats().messages_tx, 1);
        assert!(matches!(
            c.publish("a", b"x", QoS::ExactlyOnce, false),
            Err(Error::Unsupported(_))
        ));
    }

    #[test]
    fn qos1_publish_waits_for_its_puback() {
        let puback = bytes(&Packet::PubAck(SimpleAck::success(1)));
        let mut c = connected(vec![puback]);
        c.publish("a", b"x", QoS::AtLeastOnce, false)
            .expect("acknowledged");
        // without an answer it times out
        let mut c2 = connected(vec![]);
        c2.ack_timeout = Duration::from_millis(80);
        assert!(matches!(
            c2.publish("a", b"x", QoS::AtLeastOnce, false),
            Err(Error::Timeout("PUBACK"))
        ));
    }

    #[test]
    fn subscribe_checks_the_suback_and_keeps_messages_that_arrive_first() {
        let early = publish_in("t/early", b"1", QoS::AtMostOnce, None);
        let suback = bytes(&Packet::SubAck(SubAckPacket {
            packet_id: 1,
            reason_codes: vec![SubAckReasonCode::granted(QoS::AtLeastOnce)],
            properties: Properties::default(),
        }));
        let mut c = connected(vec![early, suback]);
        c.subscribe("t/#", QoS::AtLeastOnce).expect("subscribed");
        let m = c
            .poll(Duration::from_millis(10))
            .expect("polls")
            .expect("the early message");
        assert_eq!(
            (m.topic.as_str(), m.payload.as_slice()),
            ("t/early", &b"1"[..])
        );
    }

    #[test]
    fn a_refused_subscription_is_an_error() {
        let suback = bytes(&Packet::SubAck(SubAckPacket {
            packet_id: 1,
            reason_codes: vec![SubAckReasonCode(0x80)],
            properties: Properties::default(),
        }));
        let mut c = connected(vec![suback]);
        assert!(matches!(
            c.subscribe("t", QoS::AtMostOnce),
            Err(Error::SubscribeRefused(0x80))
        ));
    }

    #[test]
    fn incoming_qos1_is_acknowledged_and_qos2_is_completed() {
        let mut c = connected(vec![
            publish_in("a", b"one", QoS::AtLeastOnce, Some(7)),
            publish_in("b", b"two", QoS::ExactlyOnce, Some(8)),
            bytes(&Packet::PubRel(SimpleAck::success(8))),
        ]);
        let first = c
            .poll(Duration::from_millis(10))
            .expect("polls")
            .expect("message");
        assert_eq!(first.topic, "a");
        let second = c
            .poll(Duration::from_millis(10))
            .expect("polls")
            .expect("message");
        assert_eq!(second.topic, "b");
        c.poll(Duration::from_millis(10)).expect("polls");
        let sent = decode_all(&c.io.written);
        assert!(
            sent.iter()
                .any(|p| matches!(p, Packet::PubAck(a) if a.packet_id == 7))
        );
        assert!(
            sent.iter()
                .any(|p| matches!(p, Packet::PubRec(a) if a.packet_id == 8))
        );
        assert!(
            sent.iter()
                .any(|p| matches!(p, Packet::PubComp(a) if a.packet_id == 8))
        );
        assert_eq!(c.stats().messages_rx, 2);
    }

    #[test]
    fn a_packet_split_over_several_reads_is_assembled() {
        let whole = publish_in("split/topic", b"payload", QoS::AtMostOnce, None);
        let (a, b) = whole.split_at(5);
        let (b1, b2) = b.split_at(3);
        let mut c = connected(vec![a.to_vec(), b1.to_vec(), b2.to_vec()]);
        let mut got = None;
        for _ in 0..5 {
            if let Some(m) = c.poll(Duration::from_millis(5)).expect("polls") {
                got = Some(m);
                break;
            }
        }
        assert_eq!(got.expect("assembled").topic, "split/topic");
    }

    #[test]
    fn an_idle_connection_is_pinged_and_a_silent_broker_is_a_timeout() {
        let opts = Options {
            keep_alive: Duration::from_secs(1),
            ping_interval: Some(Duration::from_millis(20)),
            ..Options::new("x")
        };
        let mut s = Script::default();
        s.incoming.push_back(connack(0));
        let mut c = Client::connect(s, opts).expect("connects");
        std::thread::sleep(Duration::from_millis(40));
        c.poll(Duration::from_millis(5)).expect("polls");
        assert!(
            decode_all(&c.io.written)
                .iter()
                .any(|p| matches!(p, Packet::PingReq)),
            "a PINGREQ went out"
        );
        // the broker never answers: after the keep-alive the connection is declared dead
        std::thread::sleep(Duration::from_millis(1050));
        assert!(matches!(
            c.poll(Duration::from_millis(5)),
            Err(Error::Timeout("PINGRESP"))
        ));
    }

    #[test]
    fn a_pingresp_clears_the_wait() {
        let opts = Options {
            keep_alive: Duration::from_secs(1),
            ping_interval: Some(Duration::from_millis(200)),
            ..Options::new("x")
        };
        let mut s = Script::default();
        s.incoming.push_back(connack(0));
        let mut c = Client::connect(s, opts).expect("connects");
        std::thread::sleep(Duration::from_millis(250));
        c.poll(Duration::from_millis(5)).expect("pings");
        c.io.incoming.push_back(bytes(&Packet::PingResp));
        c.poll(Duration::from_millis(5)).expect("pong read");
        assert!(c.ping_sent.is_none());
    }

    #[test]
    fn a_closed_connection_is_reported() {
        let mut c = connected(vec![]);
        c.io.closed_after_script = true;
        assert!(matches!(
            c.poll(Duration::from_millis(5)),
            Err(Error::Closed)
        ));
    }

    #[test]
    fn a_server_disconnect_is_reported() {
        let mut c = connected(vec![bytes(&Packet::Disconnect(DisconnectPacket::normal()))]);
        assert!(matches!(
            c.poll(Duration::from_millis(5)),
            Err(Error::Closed)
        ));
    }

    #[test]
    fn garbage_from_the_broker_is_a_protocol_error() {
        let mut c = connected(vec![vec![0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]]);
        assert!(matches!(
            c.poll(Duration::from_millis(5)),
            Err(Error::Protocol(_))
        ));
    }

    // Baseline characterization, not a desired security guarantee. A bridge
    // must not claim bounded client memory until configurable limits exist.
    #[test]
    fn baseline_announced_maximum_packet_is_not_rejected_early() {
        let header = vec![0x30, 0xff, 0xff, 0xff, 0x7f];
        let mut c = connected(vec![header.clone()]);
        assert!(c.poll(Duration::from_millis(5)).unwrap().is_none());
        assert_eq!(&c.buf[..], header);
    }

    #[test]
    fn baseline_messages_accumulate_in_inbox_while_waiting_for_ack() {
        const COUNT: usize = 2048;
        let mut c = connected(vec![]);
        for _ in 0..COUNT {
            c.io.incoming
                .push_back(bytes(&Packet::Publish(PublishPacket {
                    dup: false,
                    qos: QoS::AtMostOnce,
                    retain: false,
                    topic: "queued".into(),
                    packet_id: None,
                    payload: Bytes::from_static(&[7; 64]),
                    properties: Properties::new(),
                })));
        }
        c.io.incoming
            .push_back(bytes(&Packet::PubAck(SimpleAck::success(1))));
        c.publish("out", b"message", QoS::AtLeastOnce, false)
            .unwrap();
        assert_eq!(c.inbox.len(), COUNT);
    }

    fn limited_client(limits: ClientLimits) -> Client<Script> {
        let mut io = Script::default();
        io.incoming.push_back(connack(0));
        Client::connect_with_limits(io, Options::new("limited"), limits).unwrap()
    }

    fn small_limits() -> ClientLimits {
        ClientLimits {
            max_incoming_packet_size: 128,
            max_inbox_messages: 2,
            max_inbox_bytes: 16,
        }
    }

    #[test]
    fn opt_in_frame_limit_fails_on_announced_header_and_stays_terminal() {
        let mut c = limited_client(small_limits());
        c.io.incoming.push_back(vec![0x30, 0x80, 0x01]); // 128-byte body + header
        assert!(matches!(
            c.poll(Duration::from_millis(5)),
            Err(Error::Protocol(MqttError::PacketTooLarge(_)))
        ));
        assert!(c.publish("out", b"x", QoS::AtMostOnce, false).is_err());
        assert!(c.poll(Duration::from_millis(5)).is_err());
    }

    #[test]
    fn opt_in_inbox_count_and_byte_overflow_are_terminal() {
        for (count, bytes, payload, iterations) in [(2, 100, 1, 3), (10, 7, 2, 3)] {
            let mut limits = small_limits();
            limits.max_inbox_messages = count;
            limits.max_inbox_bytes = bytes;
            let mut c = limited_client(limits);
            for _ in 0..iterations {
                c.io.incoming
                    .push_back(publish_in("ab", &vec![7; payload], QoS::AtMostOnce, None));
            }
            c.io.incoming.push_back(bytes_for_ack(1));
            assert!(c.publish("out", b"x", QoS::AtLeastOnce, false).is_err());
            let expected = count.min(bytes / (2 + payload));
            assert_eq!(c.pending_messages(), expected);
            assert!(c.inbox_bytes <= bytes);
            assert!(c.subscribe("x", QoS::AtMostOnce).is_err());
            for _ in 0..expected {
                let m = c.poll(Duration::from_millis(5)).unwrap().unwrap();
                assert_eq!(m.topic, "ab");
                assert_eq!(m.payload, vec![7; payload]);
            }
            assert_eq!(c.pending_messages(), 0);
            assert!(c.poll(Duration::from_millis(5)).is_err());
        }
    }

    fn bytes_for_ack(id: u16) -> Vec<u8> {
        bytes(&Packet::PubAck(SimpleAck::success(id)))
    }

    #[test]
    fn opt_in_poll_releases_logical_inbox_reservation() {
        let mut c = limited_client(small_limits());
        c.io.incoming
            .push_back(publish_in("ab", b"12", QoS::AtMostOnce, None));
        c.io.incoming
            .push_back(publish_in("cd", b"34", QoS::AtMostOnce, None));
        c.io.incoming.push_back(bytes_for_ack(1));
        c.publish("out", b"x", QoS::AtLeastOnce, false).unwrap();
        assert_eq!(c.inbox_bytes, 8);
        assert!(c.poll(Duration::from_millis(5)).unwrap().is_some());
        assert_eq!(c.inbox_bytes, 4);
        assert!(c.poll(Duration::from_millis(5)).unwrap().is_some());
        assert_eq!(c.inbox_bytes, 0);
    }

    #[test]
    fn limited_overflow_keeps_previously_acked_messages_drainable() {
        let mut limits = small_limits();
        limits.max_inbox_messages = 1;
        let mut c = limited_client(limits);
        c.io.incoming
            .push_back(publish_in("a", b"first", QoS::AtLeastOnce, Some(41)));
        c.io.incoming
            .push_back(publish_in("b", b"second", QoS::AtLeastOnce, Some(42)));
        c.io.incoming.push_back(bytes_for_ack(1));
        assert!(c.publish("out", b"x", QoS::AtLeastOnce, false).is_err());
        let sent = decode_all(&c.io.written);
        assert!(
            sent.iter()
                .any(|p| matches!(p, Packet::PubAck(a) if a.packet_id == 41))
        );
        assert!(
            !sent
                .iter()
                .any(|p| matches!(p, Packet::PubAck(a) if a.packet_id == 42))
        );
        let before_writes = c.io.written.clone();
        let before_reads = c.io.incoming.clone();
        let drained = c.poll(Duration::from_secs(30)).unwrap().unwrap();
        assert_eq!(drained.payload, b"first");
        assert!(c.poll(Duration::from_secs(30)).is_err());
        assert!(c.publish("out", b"x", QoS::AtMostOnce, false).is_err());
        assert_eq!(c.io.written, before_writes);
        assert_eq!(c.io.incoming, before_reads);
    }

    #[test]
    fn limited_connack_and_messages_in_one_read_are_not_dropped() {
        let mut limits = small_limits();
        limits.max_inbox_messages = 1;
        let mut io = Script::default();
        let mut same_read = connack(0);
        same_read.extend_from_slice(&publish_in("a", b"first", QoS::AtLeastOnce, Some(41)));
        same_read.extend_from_slice(&publish_in("b", b"second", QoS::AtLeastOnce, Some(42)));
        io.incoming.push_back(same_read);
        io.closed_after_script = true;
        let mut c = Client::connect_with_limits(io, Options::new("combined"), limits).unwrap();
        assert_eq!(c.pending_messages(), 0);
        assert!(
            !decode_all(&c.io.written)
                .iter()
                .any(|p| matches!(p, Packet::PubAck(_)))
        );
        assert!(c.poll(Duration::from_millis(5)).is_err());
        let drained = c.poll(Duration::from_millis(5)).unwrap().unwrap();
        assert_eq!(drained.payload, b"first");
        let sent = decode_all(&c.io.written);
        assert!(
            sent.iter()
                .any(|p| matches!(p, Packet::PubAck(a) if a.packet_id == 41))
        );
        assert!(
            !sent
                .iter()
                .any(|p| matches!(p, Packet::PubAck(a) if a.packet_id == 42))
        );
        assert!(c.poll(Duration::from_millis(5)).is_err());
    }

    #[test]
    fn limited_connack_and_one_message_before_eof_are_processed() {
        let mut io = Script::default();
        let mut same_read = connack(0);
        same_read.extend_from_slice(&publish_in("a", b"payload", QoS::AtMostOnce, None));
        io.incoming.push_back(same_read);
        io.closed_after_script = true;
        let mut c =
            Client::connect_with_limits(io, Options::new("combined"), small_limits()).unwrap();
        assert_eq!(
            c.poll(Duration::from_millis(5)).unwrap().unwrap().payload,
            b"payload"
        );
        assert!(matches!(
            c.poll(Duration::from_millis(5)),
            Err(Error::Closed)
        ));
    }

    #[test]
    fn limited_connect_rejects_publish_before_connack_without_acknowledging() {
        use std::sync::{Arc, Mutex};
        struct RecordIo {
            script: Script,
            writes: Arc<Mutex<Vec<u8>>>,
        }
        impl Read for RecordIo {
            fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
                self.script.read(out)
            }
        }
        impl Write for RecordIo {
            fn write(&mut self, input: &[u8]) -> io::Result<usize> {
                self.writes.lock().unwrap().extend_from_slice(input);
                Ok(input.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        impl Transport for RecordIo {
            fn set_read_timeout(&mut self, _: Option<Duration>) -> io::Result<()> {
                Ok(())
            }
        }
        let writes = Arc::new(Mutex::new(Vec::new()));
        let mut script = Script::default();
        let mut same_read = publish_in("a", b"first", QoS::AtLeastOnce, Some(41));
        same_read.extend_from_slice(&connack(0));
        script.incoming.push_back(same_read);
        let io = RecordIo {
            script,
            writes: writes.clone(),
        };
        assert!(
            Client::connect_with_limits(io, Options::new("bad-order"), small_limits()).is_err()
        );
        assert!(
            !decode_all(&writes.lock().unwrap())
                .iter()
                .any(|p| matches!(p, Packet::PubAck(_)))
        );
    }

    #[test]
    fn opt_in_exact_frame_and_utf8_inbox_byte_limits_succeed() {
        let incoming = publish_in("é", b"ab", QoS::AtMostOnce, None);
        let limits = ClientLimits {
            max_incoming_packet_size: incoming.len(),
            max_inbox_messages: 1,
            max_inbox_bytes: 4, // two UTF-8 bytes + two payload bytes
        };
        let mut c = limited_client(limits);
        c.io.incoming.push_back(incoming);
        let msg = c.poll(Duration::from_millis(5)).unwrap().unwrap();
        assert_eq!(msg.topic, "é");
        assert_eq!(msg.payload, b"ab");
        assert_eq!(c.inbox_bytes, 0);
    }

    #[test]
    fn opt_in_inbox_overflow_does_not_ack_rejected_qos1() {
        let mut limits = small_limits();
        limits.max_inbox_messages = 1;
        let mut c = limited_client(limits);
        c.io.incoming
            .push_back(publish_in("a", b"one", QoS::AtLeastOnce, Some(41)));
        c.io.incoming
            .push_back(publish_in("b", b"two", QoS::AtLeastOnce, Some(42)));
        c.io.incoming.push_back(bytes_for_ack(1));
        assert!(c.publish("out", b"x", QoS::AtLeastOnce, false).is_err());
        let sent = decode_all(&c.io.written);
        assert!(
            sent.iter()
                .any(|p| matches!(p, Packet::PubAck(a) if a.packet_id == 41))
        );
        assert!(
            !sent
                .iter()
                .any(|p| matches!(p, Packet::PubAck(a) if a.packet_id == 42))
        );
    }

    #[test]
    fn opt_in_invalid_limits_fail_before_connect() {
        let mut limits = small_limits();
        limits.max_incoming_packet_size = 0;
        assert!(Client::connect_with_limits(Script::default(), Options::new("x"), limits).is_err());
        let mut limits = small_limits();
        limits.max_inbox_messages = 0;
        assert!(Client::connect_with_limits(Script::default(), Options::new("x"), limits).is_err());
        let mut limits = small_limits();
        limits.max_inbox_bytes = 0;
        assert!(Client::connect_with_limits(Script::default(), Options::new("x"), limits).is_err());
    }

    #[test]
    fn disconnect_sends_the_goodbye_and_returns_the_transport() {
        let c = connected(vec![]);
        let io = c.disconnect().expect("sent");
        assert!(
            decode_all(&io.written)
                .iter()
                .any(|p| matches!(p, Packet::Disconnect(_)))
        );
    }

    #[test]
    fn packet_ids_skip_zero_when_they_wrap() {
        let mut c = connected(vec![]);
        c.next_id = u16::MAX;
        assert_eq!(c.next_packet_id(), 1);
    }
}
