//! Experimental callback-free bridge to the blocking MQTT client.
//!
//! One dedicated native thread runs each client. Foreign code pushes received
//! bytes, pulls one ordered write at a time, and reports actual write progress.
//! This is not a TLS implementation or a total-memory/FFI safety guarantee.

use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::sync::{
    Arc, Condvar, Mutex,
    atomic::{AtomicU64, AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};

use crate::{FacadeError, Message, Will};
use mqtt_client_blocking::{
    Client, ClientLimits, MqttVersion, Options, QoS, Transport, WillMessage,
};

const MAX_WORKERS: usize = 16;
const MAX_INPUT: usize = 65_536;
const MAX_WRITE: usize = 16_384;
const MAX_INCOMING_PACKET: u32 = 262_144;
const MAX_INBOX_BYTES: u32 = 262_144;
const MAX_INBOX_MESSAGES: u32 = 256;
const MAX_COMMAND_PAYLOAD: usize = 65_536;
const MAX_TEXT: usize = 4096;
static WORKERS: AtomicUsize = AtomicUsize::new(0);
// IDs are process-local to this loaded copy; never recycle them between bridges.
static WRITE_IDS: AtomicU64 = AtomicU64::new(0);

fn next_write_id(ids: &AtomicU64) -> io::Result<u64> {
    let mut previous = ids.load(Ordering::Relaxed);
    loop {
        let next = previous
            .checked_add(1)
            .ok_or_else(|| io::Error::other("bridge write IDs exhausted"))?;
        match ids.compare_exchange_weak(previous, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return Ok(next),
            Err(observed) => previous = observed,
        }
    }
}

fn err(message: impl std::fmt::Display) -> FacadeError {
    FacadeError::Client(message.to_string())
}

/// Experimental blocking-client settings. The application supplies transport
/// bytes and is responsible for connecting, TLS and certificate validation.
#[derive(Clone, uniffi::Record)]
pub struct BridgeOptions {
    pub client_id: String,
    pub mqtt5: bool,
    pub clean_start: bool,
    pub keep_alive_secs: u16,
    pub username: Option<String>,
    pub password: Option<Vec<u8>>,
    pub will: Option<Will>,
    pub ack_timeout_ms: u32,
    pub write_timeout_ms: u32,
    pub input_capacity: u32,
    pub max_incoming_packet_size: u32,
    pub max_inbox_messages: u32,
    pub max_inbox_bytes: u32,
}
impl std::fmt::Debug for BridgeOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BridgeOptions([REDACTED])")
    }
}
/// Conservative bridge defaults, adjustable within the documented caps.
#[uniffi::export]
pub fn bridge_options(client_id: String, mqtt5: bool) -> BridgeOptions {
    BridgeOptions {
        client_id,
        mqtt5,
        clean_start: true,
        keep_alive_secs: 30,
        username: None,
        password: None,
        will: None,
        ack_timeout_ms: 5000,
        write_timeout_ms: 5000,
        input_capacity: 32_768,
        max_incoming_packet_size: MAX_INCOMING_PACKET,
        max_inbox_messages: 64,
        max_inbox_bytes: MAX_INBOX_BYTES,
    }
}
/// A pending, one-consumer outbound write. Request IDs are scoped to this
/// loaded library copy, predictable and non-reused; they are not authentication tokens.
#[derive(Clone, uniffi::Record)]
pub struct BridgeWrite {
    pub id: u64,
    pub bytes: Vec<u8>,
}
impl std::fmt::Debug for BridgeWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BridgeWrite")
            .field("id", &self.id)
            .field("bytes", &"[REDACTED]")
            .finish()
    }
}
/// A single completed command. A failure with queued messages requires draining.
#[derive(Clone, uniffi::Enum)]
pub enum BridgeResult {
    Connected {
        session_present: bool,
    },
    Subscribed,
    Published,
    Unsubscribed,
    Polled {
        message: Option<Message>,
    },
    Disconnected,
    Failed {
        message: String,
    },
    /// A graceful disconnect was not sent: poll `count` messages, then retry it.
    PendingMessages {
        count: u32,
    },
    /// The transport is terminal, but queued messages must still be polled.
    DrainRequired {
        message: String,
    },
    /// No queued messages remain and the failed bridge is closed.
    Drained,
}
impl std::fmt::Debug for BridgeResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BridgeResult([REDACTED])")
    }
}

enum Command {
    Connect,
    Subscribe(String, u8),
    Publish(String, Vec<u8>, u8, bool),
    Unsubscribe(String),
    Poll(u32),
    Disconnect,
}
struct PendingWrite {
    id: u64,
    bytes: Vec<u8>,
    claimed: bool,
    deadline: Instant,
    result: Option<io::Result<usize>>,
}
#[derive(Default)]
struct State {
    closed: bool,
    io_failed: bool,
    draining: bool,
    busy: bool,
    command: Option<Command>,
    result: Option<BridgeResult>,
    input: VecDeque<u8>,
    eof: bool,
    pending: Option<PendingWrite>,
}
struct Shared {
    state: Mutex<State>,
    wake: Condvar,
    input_capacity: usize,
    write_timeout: Duration,
}

struct WorkerPermit;
impl WorkerPermit {
    fn acquire() -> Result<Self, FacadeError> {
        let mut current = WORKERS.load(Ordering::Acquire);
        loop {
            if current >= MAX_WORKERS {
                return Err(err("bridge worker limit reached"));
            }
            match WORKERS.compare_exchange_weak(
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
impl Drop for WorkerPermit {
    fn drop(&mut self) {
        WORKERS.fetch_sub(1, Ordering::AcqRel);
    }
}

struct QueueTransport {
    shared: Arc<Shared>,
    read_timeout: Option<Duration>,
}
impl Read for QueueTransport {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        let deadline = self
            .read_timeout
            .and_then(|timeout| Instant::now().checked_add(timeout));
        let mut state = self
            .shared
            .state
            .lock()
            .map_err(|_| io::Error::other("bridge lock poisoned"))?;
        loop {
            if state.closed || state.io_failed {
                return Err(io::Error::new(
                    io::ErrorKind::ConnectionAborted,
                    "bridge closed",
                ));
            }
            if !state.input.is_empty() {
                let n = out.len().min(state.input.len());
                for slot in &mut out[..n] {
                    *slot = state.input.pop_front().expect("length checked");
                }
                return Ok(n);
            }
            if state.eof {
                return Ok(0);
            }
            if let Some(deadline) = deadline {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(io::Error::new(io::ErrorKind::TimedOut, "read timed out"));
                }
                let (next, _) = self
                    .shared
                    .wake
                    .wait_timeout(state, remaining)
                    .map_err(|_| io::Error::other("bridge lock poisoned"))?;
                state = next;
            } else {
                state = self
                    .shared
                    .wake
                    .wait(state)
                    .map_err(|_| io::Error::other("bridge lock poisoned"))?;
            }
        }
    }
}
impl Transport for QueueTransport {
    fn set_read_timeout(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        self.read_timeout = timeout;
        Ok(())
    }
}
impl Write for QueueTransport {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.is_empty() {
            return Ok(0);
        }
        let mut state = self
            .shared
            .state
            .lock()
            .map_err(|_| io::Error::other("bridge lock poisoned"))?;
        if state.closed || state.io_failed {
            return Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "bridge closed",
            ));
        }
        if state.pending.is_some() {
            return Err(io::Error::other("unexpected concurrent bridge write"));
        }
        let id = next_write_id(&WRITE_IDS)?;
        let deadline = Instant::now()
            .checked_add(self.shared.write_timeout)
            .ok_or_else(|| io::Error::other("invalid write timeout"))?;
        state.pending = Some(PendingWrite {
            id,
            bytes: bytes[..bytes.len().min(MAX_WRITE)].to_vec(),
            claimed: false,
            deadline,
            result: None,
        });
        self.shared.wake.notify_all();
        loop {
            if state.closed || state.io_failed {
                state.pending = None;
                return Err(io::Error::new(
                    io::ErrorKind::ConnectionAborted,
                    "bridge closed",
                ));
            }
            if state
                .pending
                .as_ref()
                .and_then(|p| p.result.as_ref())
                .is_some()
            {
                return state
                    .pending
                    .take()
                    .expect("pending checked")
                    .result
                    .expect("result checked");
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                state.io_failed = true;
                state.pending = None;
                self.shared.wake.notify_all();
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "bridge write completion timed out",
                ));
            }
            let (next, _) = self
                .shared
                .wake
                .wait_timeout(state, remaining)
                .map_err(|_| io::Error::other("bridge lock poisoned"))?;
            state = next;
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// One experimental, single-flight bridge with a dedicated bounded worker.
#[derive(uniffi::Object)]
pub struct BridgeClient {
    shared: Arc<Shared>,
}
impl std::fmt::Debug for BridgeClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BridgeClient([REDACTED])")
    }
}
fn terminate(shared: &Shared) {
    if let Ok(mut state) = shared.state.lock() {
        state.closed = true;
        state.input.clear();
        state.pending = None;
        state.command = None;
        if state.busy {
            state.busy = false;
            if state.result.is_none() {
                state.result = Some(BridgeResult::Failed {
                    message: "bridge closed".into(),
                });
            }
        }
        shared.wake.notify_all();
    }
}
impl Drop for BridgeClient {
    fn drop(&mut self) {
        terminate(&self.shared);
    }
}

fn validate(options: &BridgeOptions) -> Result<(), FacadeError> {
    if options.client_id.len() > MAX_TEXT
        || options
            .username
            .as_ref()
            .is_some_and(|v| v.len() > MAX_TEXT)
        || options
            .password
            .as_ref()
            .is_some_and(|v| v.len() > u16::MAX as usize)
        || options.will.as_ref().is_some_and(|w| {
            w.topic.len() > MAX_TEXT || w.payload.len() > u16::MAX as usize || w.qos > 2
        })
        || !(1..=30_000).contains(&options.ack_timeout_ms)
        || !(1..=30_000).contains(&options.write_timeout_ms)
        || options.input_capacity == 0
        || options.input_capacity as usize > MAX_INPUT
        || options.max_incoming_packet_size == 0
        || options.max_incoming_packet_size > MAX_INCOMING_PACKET
        || options.max_inbox_messages == 0
        || options.max_inbox_messages > MAX_INBOX_MESSAGES
        || options.max_inbox_bytes == 0
        || options.max_inbox_bytes > MAX_INBOX_BYTES
    {
        return Err(err("invalid bridge options or resource limits"));
    }
    Ok(())
}
fn converted(options: BridgeOptions) -> Result<(Options, ClientLimits), FacadeError> {
    validate(&options)?;
    let mut result = Options::new(options.client_id);
    result.version = if options.mqtt5 {
        MqttVersion::V5
    } else {
        MqttVersion::V311
    };
    result.clean_session = options.clean_start;
    result.keep_alive = Duration::from_secs(u64::from(options.keep_alive_secs));
    result.username = options.username;
    result.password = options.password;
    result.ack_timeout = Duration::from_millis(u64::from(options.ack_timeout_ms));
    result.will = options.will.map(|w| WillMessage {
        topic: w.topic,
        payload: w.payload,
        qos: QoS::from_u8(w.qos).expect("validated"),
        retain: w.retain,
    });
    Ok((
        result,
        ClientLimits {
            max_incoming_packet_size: options.max_incoming_packet_size as usize,
            max_inbox_messages: options.max_inbox_messages as usize,
            max_inbox_bytes: options.max_inbox_bytes as usize,
        },
    ))
}

impl BridgeClient {
    fn create(options: BridgeOptions, expiry: Option<u32>) -> Result<Arc<Self>, FacadeError> {
        validate(&options)?;
        if expiry.is_some() && !options.mqtt5 {
            return Err(err("session expiry interval requires MQTT 5"));
        }
        let capacity = options.input_capacity as usize;
        let timeout = Duration::from_millis(u64::from(options.write_timeout_ms));
        let (options, limits) = converted(options)?;
        let permit = WorkerPermit::acquire()?;
        let shared = Arc::new(Shared {
            state: Mutex::new(State::default()),
            wake: Condvar::new(),
            input_capacity: capacity,
            write_timeout: timeout,
        });
        let worker_shared = shared.clone();
        std::thread::Builder::new()
            .name("mqtt-blood-bridge".into())
            .spawn(move || {
                let _permit = permit;
                let worker = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    worker_loop(&worker_shared, options, limits, expiry)
                }));
                if let Ok(mut state) = worker_shared.state.lock() {
                    if worker.is_err() && state.busy && state.result.is_none() {
                        state.result = Some(BridgeResult::Failed {
                            message: "bridge worker panicked".into(),
                        });
                        state.busy = false;
                    }
                    state.closed = true;
                    state.input.clear();
                    state.pending = None;
                    worker_shared.wake.notify_all();
                }
            })
            .map_err(err)?;
        Ok(Arc::new(Self { shared }))
    }
}

#[uniffi::export]
impl BridgeClient {
    /// Starts an idle dedicated OS worker; no connection or I/O is performed
    /// until `start_connect`. At most 16 bridge workers exist per loaded copy.
    #[uniffi::constructor]
    pub fn new(options: BridgeOptions) -> Result<Arc<Self>, FacadeError> {
        Self::create(options, None)
    }

    /// Construct a bridge with explicit MQTT 5 session expiry seconds.
    /// Zero expires on disconnect; u32::MAX requests no expiry. Set clean_start
    /// false to resume a prior session. MQTT 3.1.1 is rejected.
    #[uniffi::constructor]
    pub fn with_session_expiry(
        options: BridgeOptions,
        seconds: u32,
    ) -> Result<Arc<Self>, FacadeError> {
        Self::create(options, Some(seconds))
    }
    pub fn start_connect(&self) -> Result<(), FacadeError> {
        self.submit(Command::Connect)
    }
    pub fn start_subscribe(&self, filter: String, qos: u8) -> Result<(), FacadeError> {
        if filter.len() > MAX_TEXT || qos > 1 {
            return Err(err("invalid subscription command"));
        }
        self.submit(Command::Subscribe(filter, qos))
    }
    pub fn start_publish(
        &self,
        topic: String,
        payload: Vec<u8>,
        qos: u8,
        retain: bool,
    ) -> Result<(), FacadeError> {
        if topic.len() > MAX_TEXT || payload.len() > MAX_COMMAND_PAYLOAD || qos > 1 {
            return Err(err("invalid publish command; QoS 2 is unsupported"));
        }
        self.submit(Command::Publish(topic, payload, qos, retain))
    }
    pub fn start_unsubscribe(&self, filter: String) -> Result<(), FacadeError> {
        if filter.len() > MAX_TEXT {
            return Err(err("unsubscribe filter too long"));
        }
        self.submit(Command::Unsubscribe(filter))
    }
    pub fn start_poll(&self, wait_ms: u32) -> Result<(), FacadeError> {
        if wait_ms > 30_000 {
            return Err(err("poll wait exceeds 30 seconds"));
        }
        self.submit(Command::Poll(wait_ms))
    }
    pub fn start_disconnect(&self) -> Result<(), FacadeError> {
        self.submit(Command::Disconnect)
    }
    /// Nonblocking; consumes the completed result. There is only one operation
    /// slot, and a result must be consumed before admitting another command.
    pub fn poll_result(&self) -> Result<Option<BridgeResult>, FacadeError> {
        let mut state = self.shared.state.lock().map_err(err)?;
        if let Some(result) = state.result.take() {
            return Ok(Some(result));
        }
        if state.closed && !state.busy {
            return Err(err("bridge closed"));
        }
        Ok(None)
    }
    /// Append a whole chunk or leave the FIFO unchanged. EOF must be signaled
    /// separately and follows all accepted input. FFI copies are outside the cap.
    pub fn feed_input(&self, bytes: Vec<u8>) -> Result<u32, FacadeError> {
        let mut state = self.shared.state.lock().map_err(err)?;
        if state.closed || state.io_failed || state.eof {
            return Err(err("bridge input closed"));
        }
        let next = state
            .input
            .len()
            .checked_add(bytes.len())
            .ok_or_else(|| err("input size overflow"))?;
        if next > self.shared.input_capacity {
            return Err(err("bridge input capacity exceeded"));
        }
        state.input.try_reserve(bytes.len()).map_err(err)?;
        state.input.extend(bytes);
        self.shared.wake.notify_all();
        Ok(next as u32)
    }
    /// Available inbound FIFO capacity at this instant. Read no more than this
    /// from a transport unless the caller can retain and retry excess bytes.
    /// A concurrent feed or close can make this snapshot stale.
    pub fn input_remaining(&self) -> Result<u32, FacadeError> {
        let state = self.shared.state.lock().map_err(err)?;
        if state.closed || state.io_failed || state.eof {
            return Err(err("bridge input closed"));
        }
        Ok((self.shared.input_capacity - state.input.len()) as u32)
    }

    /// Signal end of input after previously accepted bytes; no later feed is allowed.
    pub fn finish_input(&self) -> Result<(), FacadeError> {
        let mut state = self.shared.state.lock().map_err(err)?;
        if state.closed || state.io_failed || state.eof {
            return Err(err("bridge input already closed"));
        }
        state.eof = true;
        self.shared.wake.notify_all();
        Ok(())
    }
    /// Pull the next output exactly once. It remains charged until completion,
    /// timeout or closure; a missing completion eventually closes the bridge.
    pub fn take_write(&self) -> Result<Option<BridgeWrite>, FacadeError> {
        let mut state = self.shared.state.lock().map_err(err)?;
        if state.closed || state.io_failed {
            return Ok(None);
        }
        if state
            .pending
            .as_ref()
            .is_some_and(|p| p.result.is_none() && Instant::now() >= p.deadline)
        {
            state.io_failed = true;
            self.shared.wake.notify_all();
            return Ok(None);
        }
        if let Some(p) = state.pending.as_mut().filter(|p| !p.claimed) {
            p.claimed = true;
            return Ok(Some(BridgeWrite {
                id: p.id,
                bytes: p.bytes.clone(),
            }));
        }
        Ok(None)
    }
    /// Complete a claimed write with the actual number accepted by the foreign
    /// transport. `failed` means unknown effect and terminal closure. Zero or
    /// excessive progress is invalid and also closes the bridge.
    pub fn complete_write(&self, id: u64, written: u32, failed: bool) -> Result<bool, FacadeError> {
        let mut state = self.shared.state.lock().map_err(err)?;
        if state.closed || state.io_failed {
            return Ok(false);
        }
        let Some(p) = state
            .pending
            .as_mut()
            .filter(|p| p.id == id && p.claimed && p.result.is_none())
        else {
            return Ok(false);
        };
        if Instant::now() >= p.deadline {
            state.io_failed = true;
            self.shared.wake.notify_all();
            return Ok(false);
        }
        if failed || written == 0 || written as usize > p.bytes.len() {
            state.io_failed = true;
            self.shared.wake.notify_all();
            return Err(err(
                "write failed or invalid progress; transport effect may be unknown",
            ));
        }
        p.result = Some(Ok(written as usize));
        self.shared.wake.notify_all();
        Ok(true)
    }
    /// Terminally stop and wake the worker. Does not close or cancel the
    /// application's underlying socket and does not undo external effects.
    pub fn close(&self) {
        terminate(&self.shared);
    }
}
impl BridgeClient {
    fn submit(&self, command: Command) -> Result<(), FacadeError> {
        let mut state = self.shared.state.lock().map_err(err)?;
        if state.closed || (state.io_failed && !state.draining) {
            return Err(err("bridge closed"));
        }
        if state.draining && !matches!(&command, Command::Poll(_)) {
            return Err(err("bridge failed; only message draining is allowed"));
        }
        if state.busy || state.command.is_some() || state.result.is_some() {
            return Err(err("bridge operation slot is busy or result not consumed"));
        }
        state.busy = true;
        state.command = Some(command);
        self.shared.wake.notify_all();
        Ok(())
    }
}

fn worker_loop(shared: &Arc<Shared>, options: Options, limits: ClientLimits, expiry: Option<u32>) {
    let mut options = Some(options);
    let mut client: Option<Client<QueueTransport>> = None;
    let mut draining = false;
    loop {
        let command = {
            let Ok(mut state) = shared.state.lock() else {
                return;
            };
            while state.command.is_none() && !state.closed {
                let Ok(next) = shared.wake.wait(state) else {
                    return;
                };
                state = next;
            }
            if state.closed {
                return;
            }
            state.command.take().expect("command checked")
        };
        let mut finished = false;
        let result: Result<BridgeResult, String> = match command {
            Command::Connect => {
                if client.is_some() || options.is_none() {
                    Err("connect already attempted".into())
                } else {
                    let transport = QueueTransport {
                        shared: shared.clone(),
                        read_timeout: None,
                    };
                    let options = options.take().expect("options checked");
                    let connected = match expiry {
                        Some(seconds) => Client::connect_with_limits_and_session_expiry(
                            transport, options, limits, seconds,
                        ),
                        None => Client::connect_with_limits(transport, options, limits),
                    };
                    match connected {
                        Ok(mut c) => {
                            c.reject_incoming_qos2();
                            let present = c.session_present();
                            client = Some(c);
                            Ok(BridgeResult::Connected {
                                session_present: present,
                            })
                        }
                        Err(e) => Err(e.to_string()),
                    }
                }
            }
            Command::Subscribe(filter, qos) => client
                .as_mut()
                .ok_or_else(|| "not connected".to_string())
                .and_then(|c| {
                    c.subscribe_checked(&filter, QoS::from_u8(qos).expect("validated"))
                        .map(|()| BridgeResult::Subscribed)
                        .map_err(|e| e.to_string())
                }),
            Command::Publish(topic, payload, qos, retain) => client
                .as_mut()
                .ok_or_else(|| "not connected".to_string())
                .and_then(|c| {
                    c.publish_checked(
                        &topic,
                        &payload,
                        QoS::from_u8(qos).expect("validated"),
                        retain,
                    )
                    .map(|()| BridgeResult::Published)
                    .map_err(|e| e.to_string())
                }),
            Command::Unsubscribe(filter) => client
                .as_mut()
                .ok_or_else(|| "not connected".to_string())
                .and_then(|c| {
                    c.unsubscribe_checked(&filter)
                        .map(|()| BridgeResult::Unsubscribed)
                        .map_err(|e| e.to_string())
                }),
            Command::Poll(_)
                if draining && client.as_ref().is_some_and(|c| c.pending_messages() == 0) =>
            {
                finished = true;
                Ok(BridgeResult::Drained)
            }
            Command::Poll(ms) => client
                .as_mut()
                .ok_or_else(|| "not connected".to_string())
                .and_then(|c| {
                    c.poll(Duration::from_millis(u64::from(ms)))
                        .map(|message| BridgeResult::Polled {
                            message: message.map(|m| Message {
                                topic: m.topic,
                                payload: m.payload,
                                qos: m.qos.as_u8(),
                                retain: m.retain,
                            }),
                        })
                        .map_err(|e| e.to_string())
                }),
            Command::Disconnect if client.as_ref().is_some_and(|c| c.pending_messages() > 0) => {
                Ok(BridgeResult::PendingMessages {
                    count: client.as_ref().expect("checked").pending_messages() as u32,
                })
            }
            Command::Disconnect => {
                finished = true;
                client
                    .take()
                    .ok_or_else(|| "not connected".to_string())
                    .and_then(|c| {
                        c.disconnect()
                            .map(|_| BridgeResult::Disconnected)
                            .map_err(|e| e.to_string())
                    })
            }
        };
        let result = match result {
            Ok(value) => value,
            Err(message)
                if !draining && client.as_ref().is_some_and(|c| c.pending_messages() > 0) =>
            {
                draining = true;
                BridgeResult::DrainRequired { message }
            }
            Err(message) => {
                finished = true;
                BridgeResult::Failed { message }
            }
        };
        let Ok(mut state) = shared.state.lock() else {
            return;
        };
        if state.closed && !state.busy {
            // Explicit close already delivered a terminal result (or the
            // caller consumed it). Never resurrect a second completion.
            return;
        }
        state.busy = false;
        state.result = Some(result);
        if draining {
            // No further network data or writes may enter a failed stream;
            // queued client messages remain accessible through poll only.
            state.draining = true;
            state.io_failed = true;
            state.input.clear();
            state.pending = None;
        }
        if finished {
            state.closed = true;
        }
        shared.wake.notify_all();
        if finished || state.closed {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn expired_bridge(claimed: bool) -> BridgeClient {
        BridgeClient {
            shared: Arc::new(Shared {
                state: Mutex::new(State {
                    pending: Some(PendingWrite {
                        id: 1,
                        bytes: vec![42],
                        claimed,
                        deadline: Instant::now() - Duration::from_secs(1),
                        result: None,
                    }),
                    ..State::default()
                }),
                wake: Condvar::new(),
                input_capacity: 16,
                write_timeout: Duration::from_secs(1),
            }),
        }
    }

    #[test]
    fn write_ids_are_unique_under_concurrency_and_fail_closed_at_exhaustion() {
        let ids = AtomicU64::new(0);
        let allocated = std::thread::scope(|scope| {
            let threads: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        (0..128)
                            .map(|_| next_write_id(&ids).unwrap())
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            threads
                .into_iter()
                .flat_map(|thread| thread.join().unwrap())
                .collect::<std::collections::HashSet<_>>()
        });
        assert_eq!(allocated.len(), 1024);
        let ids = AtomicU64::new(u64::MAX - 1);
        assert_eq!(next_write_id(&ids).unwrap(), u64::MAX);
        assert!(next_write_id(&ids).is_err());
        assert!(next_write_id(&ids).is_err());
    }

    #[test]
    fn different_bridges_reject_each_others_write_completion() {
        let a = BridgeClient::new(bridge_options("a".into(), false)).unwrap();
        let b = BridgeClient::new(bridge_options("b".into(), false)).unwrap();
        a.start_connect().unwrap();
        b.start_connect().unwrap();
        let take = |bridge: &BridgeClient| {
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if let Some(write) = bridge.take_write().unwrap() {
                    break write;
                }
                assert!(Instant::now() < deadline, "worker did not produce CONNECT");
                std::thread::sleep(Duration::from_millis(1));
            }
        };
        let wa = take(&a);
        let wb = take(&b);
        assert!(
            !b.complete_write(wa.id, wb.bytes.len() as u32, false)
                .unwrap()
        );
        assert!(
            b.complete_write(wb.id, wb.bytes.len() as u32, false)
                .unwrap()
        );
        assert!(
            a.complete_write(wa.id, wa.bytes.len() as u32, false)
                .unwrap()
        );
    }

    #[test]
    fn rejects_binary_connect_fields_over_mqtt_wire_limit() {
        let mut options = bridge_options("client".into(), false);
        options.password = Some(vec![0; 65_536]);
        assert!(validate(&options).is_err());
        options.password = Some(vec![0; 65_535]);
        assert!(validate(&options).is_ok());
        options.will = Some(Will {
            topic: "w".into(),
            payload: vec![0; 65_536],
            qos: 0,
            retain: false,
        });
        assert!(validate(&options).is_err());
    }

    #[test]
    fn expired_write_cannot_be_claimed_even_before_worker_reaps() {
        let bridge = expired_bridge(false);
        assert!(bridge.take_write().unwrap().is_none());
        assert!(bridge.shared.state.lock().unwrap().io_failed);
    }

    #[test]
    fn expired_write_cannot_be_completed_even_before_worker_reaps() {
        let bridge = expired_bridge(true);
        assert!(!bridge.complete_write(1, 1, false).unwrap());
        assert!(bridge.shared.state.lock().unwrap().io_failed);
    }
}
