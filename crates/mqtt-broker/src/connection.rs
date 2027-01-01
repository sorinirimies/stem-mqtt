//! Per-connection task: CONNECT handshake, the read loop, and packet
//! dispatch into shared broker state.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::{BufMut, Bytes, BytesMut};
use mqtt_client::protocol::ack::SimpleAck;
use mqtt_client::protocol::connect::{ConnAckPacket, ConnectPacket, ConnectReasonCode};
use mqtt_client::protocol::packet::{AuthPacket, Packet};
use mqtt_client::protocol::properties::{Properties, Property};
use mqtt_client::protocol::publish::PublishPacket;
use mqtt_client::protocol::subscribe::{
    RetainHandling, SubAckPacket, SubAckReasonCode, SubscribePacket, UnsubAckPacket,
    UnsubscribePacket,
};
use mqtt_client::support::{LockExt, guard_callback};
use mqtt_client::{MqttError, MqttVersion, QoS};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};

use crate::broker::{BrokerState, HandshakePermit};
use crate::config::{EnhancedAuthOutcome, EnhancedAuthStepV2, SharedEnhancedAuth};
use crate::registry::{AttachError, AttachRequest, ReplayStep, SubscribeOutcome};
use crate::session::{
    ConnectionOutbound, OutboundBudget, QueuedMessage, ShutdownReason, Subscription,
};
use crate::topic::{is_valid_filter, is_valid_topic_name};
use mqtt_client::protocol::topic::{FilterKind, classify_filter};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

/// Longest an enhanced-authentication exchange may go on, so a provider that
/// always answers `Continue` can't hold a connection (and its task) forever.
const MAX_AUTH_ROUNDS: u32 = 16;

/// Upper bound on a whole enhanced-authentication exchange.
const AUTH_EXCHANGE_TIMEOUT: Duration = Duration::from_secs(30);

// V2 provider transcript keys are shared across broker instances and never
// reused in this process, even after cancellation. Exhaustion denies safely.
static NEXT_ENHANCED_AUTH_ATTEMPT: AtomicU64 = AtomicU64::new(1);

fn next_auth_attempt(counter: &AtomicU64) -> Option<u64> {
    let mut current = counter.load(Ordering::Relaxed);
    loop {
        let next = current.checked_add(1)?;
        match counter.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return Some(current),
            Err(observed) => current = observed,
        }
    }
}

/// MQTT 5.0 UNSUBACK reason code: "No subscription existed".
const UNSUB_NO_SUBSCRIPTION: u8 = 0x11;

// Queued mode commits a whole SUBSCRIBE batch atomically. Bound both the
// number and total text bytes so that batch cannot monopolize the commit gate.
const QUEUED_SUBSCRIBE_MAX_FILTERS: usize = 256;
const QUEUED_SUBSCRIBE_MAX_FILTER_BYTES: usize = 64 * 1024;
/// Maximum additional pipelined bytes retained while a policy is pending.
const POLICY_READ_AHEAD: usize = 4096;

/// Handle one accepted connection end-to-end — CONNECT handshake, session
/// (re)attachment, message loop, and teardown — generic over the byte
/// transport so the exact same logic drives both raw TCP
/// ([`crate::broker::MqttBroker::start`]) and MQTT-over-WebSocket
/// ([`crate::ws::WsByteStream`]) connections.
pub(crate) async fn handle_connection<S>(
    state: Arc<BrokerState>,
    stream: S,
    peer: String,
    handshake: HandshakePermit,
    transport: crate::tls::Peer,
    epoch: u64,
    transport_reservation: usize,
) where
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    let (mut reader, mut writer) = tokio::io::split(stream);
    let mut buf = BytesMut::with_capacity(1024);
    let max_packet_size = state.config.max_packet_size_bytes();

    let (connect, connect_bytes) = match read_connect(&mut reader, &mut buf, max_packet_size).await
    {
        Ok(c) => c,
        Err(e) => {
            tracing::debug!(%peer, error = %e, "connection closed before valid CONNECT");
            return;
        }
    };

    let version = connect.version;
    let mut receive_maximum = None;
    let mut requested_expiry = None;
    if version.is_v5() {
        for property in &connect.properties.0 {
            let invalid = match property {
                Property::ReceiveMaximum(value) => {
                    *value == 0 || receive_maximum.replace(*value).is_some()
                }
                Property::SessionExpiryInterval(value) => {
                    requested_expiry.replace(*value).is_some()
                }
                _ => false,
            };
            if invalid {
                reject(&mut writer, version, ConnectReasonCode(0x82)).await;
                return;
            }
        }
    }
    let receive_maximum = receive_maximum.unwrap_or(u16::MAX);
    let requested_expiry = requested_expiry.unwrap_or(0);
    let cap = state.config.session_expiry_secs;
    let effective_expiry = if cap != 0 {
        requested_expiry.min(cap)
    } else {
        requested_expiry
    };
    let session_expiry = if version.is_v5() {
        (effective_expiry != u32::MAX).then(|| Duration::from_secs(u64::from(effective_expiry)))
    } else if connect.clean_start {
        Some(Duration::ZERO)
    } else {
        state.config.session_expiry()
    };

    // MQTT-3.1.3-2: the will topic is a Topic Name — never a wildcard
    // filter. Unchecked, it would be published (and retained) verbatim.
    if let Some(will) = &connect.will
        && (!is_valid_topic_name(&will.topic) || will.topic.starts_with('$'))
    {
        reject(&mut writer, version, ConnectReasonCode::TOPIC_NAME_INVALID).await;
        return;
    }

    // MQTT-3.1.3-8: a zero-length client id is only acceptable together
    // with a clean session; otherwise the broker must refuse it.
    if connect.client_id.is_empty() && !connect.clean_start {
        reject(
            &mut writer,
            version,
            ConnectReasonCode::CLIENT_IDENTIFIER_NOT_VALID,
        )
        .await;
        return;
    }
    // With mutual TLS the client id is tied to the certificate: it must be the common name (or a DNS name), and a client
    // that sends none is given it. A client that is not who its certificate says cannot take another's id.
    let allowed_ids = match (
        &transport,
        state.config.tls.as_ref().map(|t| t.bind_client_id),
    ) {
        (crate::tls::Peer::Tls(identity), Some(binding))
            if binding != crate::CertClientId::None =>
        {
            Some(match (identity, binding) {
                (Some(i), crate::CertClientId::CommonName) => {
                    i.common_name.iter().cloned().collect::<Vec<_>>()
                }
                (Some(i), _) => i.dns_names.clone(),
                (None, _) => Vec::new(),
            })
        }
        _ => None,
    };
    let client_id = match (&allowed_ids, connect.client_id.is_empty()) {
        (Some(ids), true) if !ids.is_empty() => ids[0].clone(),
        (_, true) => generate_client_id(),
        _ => connect.client_id.clone(),
    };
    if let Some(ids) = &allowed_ids
        && !ids.contains(&client_id)
    {
        tracing::debug!(%peer, %client_id, "client id does not match the client certificate");
        reject(&mut writer, version, ConnectReasonCode::NOT_AUTHORIZED).await;
        return;
    }

    drop(allowed_ids);

    // MQTT 5.0 enhanced authentication (multi-round challenge/response) when
    // the CONNECT names a method; otherwise the username/password provider.
    let mut connack_properties = Properties::new();
    let mut auth_generation = None;
    let mut enhanced_auth_generation = None;
    let mut enhanced_auth_lease = None;
    let auth_fields = match connect.properties.checked_auth() {
        Ok(fields) => fields,
        Err(_) => {
            reject(&mut writer, version, ConnectReasonCode::MALFORMED_PACKET).await;
            return;
        }
    };
    if let Some((method, _)) = auth_fields {
        let (provider, generation, queued_ticket) = {
            let commit = state.commit.lock_safe();
            if !commit.running || commit.epoch != epoch {
                return;
            }
            let provider = state.enhanced_auth.lock_safe().clone();
            let queued_ticket = match &provider {
                Some(SharedEnhancedAuth::Queued(queue)) => queue.ticket(),
                _ => None,
            };
            (
                provider,
                commit.enhanced_auth_generation.clone(),
                queued_ticket,
            )
        };
        let Some(provider) = provider else {
            reject(
                &mut writer,
                version,
                ConnectReasonCode::BAD_AUTHENTICATION_METHOD,
            )
            .await;
            return;
        };
        enhanced_auth_generation = Some(generation);
        if let SharedEnhancedAuth::Queued(queue) = &provider {
            let Some(ticket) = queued_ticket.as_ref() else {
                reject(&mut writer, version, ConnectReasonCode::NOT_AUTHORIZED).await;
                return;
            };
            let retained = policy_retained_bytes(
                connect_bytes,
                &buf,
                transport_reservation,
                connect_metadata(&connect, &connack_properties),
            )
            .saturating_add(mqtt_client::queued_auth::frame_reservation());
            let Some(lease) = queue.reserve_attempt(ticket, retained) else {
                reject(&mut writer, version, ConnectReasonCode::NOT_AUTHORIZED).await;
                return;
            };
            enhanced_auth_lease = Some(lease);
        }
        // The whole exchange — not just each round — is bounded, so a client
        // that answers just inside the per-round timeout can't hold the
        // connection for MAX_AUTH_ROUNDS x CONNECT_TIMEOUT.
        let exchange = run_enhanced_auth(
            provider,
            state.enhanced_auth_callbacks.clone(),
            &client_id,
            method,
            &connect,
            queued_ticket,
            &mut reader,
            &mut writer,
            &mut buf,
            max_packet_size,
        );
        match tokio::time::timeout(AUTH_EXCHANGE_TIMEOUT, exchange)
            .await
            .unwrap_or(Err(ConnectReasonCode::NOT_AUTHORIZED))
        {
            Ok(final_data) => {
                connack_properties = Properties::with_auth(method, final_data);
            }
            Err(reason) => {
                reject(&mut writer, version, reason).await;
                return;
            }
        }
    } else {
        let retained = policy_retained_bytes(
            connect_bytes,
            &buf,
            transport_reservation,
            connect_metadata(&connect, &connack_properties),
        );
        if let Some(generation) = authenticate(
            &state,
            &client_id,
            &connect,
            epoch,
            retained,
            &mut reader,
            &mut buf,
        )
        .await
        {
            auth_generation = Some(generation);
        } else {
            reject(
                &mut writer,
                version,
                ConnectReasonCode::BAD_USERNAME_OR_PASSWORD,
            )
            .await;
            return;
        }
    }

    // A Last Will is admitted at CONNECT. Hold its queued-policy generation
    // through attachment so a mode change cannot apply a stale approval.
    let mut will_policy = None;
    if let Some(will) = &connect.will {
        let allowed = if let Some(ticket) = state.topic_policy_ticket(epoch) {
            let metadata = connect_metadata(&connect, &connack_properties);
            let retained =
                policy_retained_bytes(connect_bytes, &buf, transport_reservation, metadata);
            let decision = state.topic_requests.ask(
                ticket.queue_generation,
                client_id.clone(),
                crate::TopicAction::Publish,
                will.topic.clone(),
                retained,
            );
            let Ok(allowed) = with_peer_check(&mut reader, &mut buf, decision).await else {
                return;
            };
            will_policy = Some(ticket.policy_generation);
            allowed
        } else {
            state.authorized(&client_id, crate::TopicAction::Publish, &will.topic)
        };
        if !allowed {
            reject(&mut writer, version, ConnectReasonCode::NOT_AUTHORIZED).await;
            return;
        }
    }

    // ── Take over / create the session ───────────────────────────────────
    let (tx, mut rx) = mpsc::channel::<Bytes>(state.config.outbound_queue_capacity());
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<ShutdownReason>();
    let budget = OutboundBudget::new(state.config.outbound_queue_bytes());
    let outbound = ConnectionOutbound::new(client_id.clone(), tx.clone(), budget.clone(), version);
    let attached = {
        let commit = state.commit.lock_safe();
        if !commit.running
            || commit.epoch != epoch
            || auth_generation
                .as_ref()
                .is_some_and(|generation| !Arc::ptr_eq(generation, &commit.auth_generation))
            || enhanced_auth_generation.as_ref().is_some_and(|generation| {
                !Arc::ptr_eq(generation, &commit.enhanced_auth_generation)
            })
            || will_policy
                .as_ref()
                .is_some_and(|generation| !Arc::ptr_eq(generation, &commit.policy_generation))
        {
            Err(AttachError::Stopped)
        } else {
            state.sessions.attach(AttachRequest {
                client_id: client_id.clone(),
                version,
                clean_start: connect.clean_start,
                receive_maximum,
                session_expiry,
                will: connect.will.clone(),
                max_queued: state.config.max_queued_per_client as usize,
                max_clients: state.config.max_clients,
                sender: tx,
                budget: budget.clone(),
                shutdown: shutdown_tx,
            })
        }
    };
    let attached = match attached {
        Ok(attached) => attached,
        Err(AttachError::QuotaExceeded) => {
            reject(&mut writer, version, ConnectReasonCode::QUOTA_EXCEEDED).await;
            return;
        }
        Err(AttachError::Stopped) => {
            reject(&mut writer, version, ConnectReasonCode::SERVER_UNAVAILABLE).await;
            return;
        }
    };
    let conn_id = attached.conn_id;
    drop(enhanced_auth_lease);
    drop(handshake); // authenticated and attached: no longer a pending socket

    // Writer task: drains the channel to the socket.
    let writer_task = tokio::spawn(async move {
        while let Some(bytes) = rx.recv().await {
            let len = bytes.len();
            let written = writer.write_all(&bytes).await;
            budget.release(len);
            if written.is_err() {
                break;
            }
        }
        let _ = writer.shutdown().await;
    });

    if version.is_v5() && effective_expiry != requested_expiry {
        connack_properties.push(Property::SessionExpiryInterval(effective_expiry));
    }
    let connack = Packet::ConnAck(ConnAckPacket {
        session_present: attached.session_present,
        reason_code: ConnectReasonCode::SUCCESS,
        properties: connack_properties,
    });
    if !outbound.send_packet(&connack) {
        writer_task.abort();
        state.detach_session(&client_id, conn_id, epoch, true);
        return;
    }

    let Some(wake) = state.sessions.replay_wake_for(&client_id, conn_id) else {
        writer_task.abort();
        state.detach_session(&client_id, conn_id, epoch, false);
        return;
    };
    let replay_task = AbortOnDrop(tokio::spawn(pump_replay(
        state.clone(),
        client_id.clone(),
        conn_id,
        epoch,
        outbound.clone(),
        wake,
    )));
    state.events.notify_connected(&client_id);
    tracing::info!(%client_id, %peer, ?version, "client connected");

    let context = ConnectionContext {
        state: &state,
        client_id: &client_id,
        conn_id,
        epoch,
        outbound: &outbound,
    };
    let keep_alive = connect.keep_alive;
    let disconnect_reason: String;
    let mut graceful = false;
    let mut protocol_error = false;

    loop {
        let result = tokio::select! {
            reason = &mut shutdown_rx => {
                match reason {
                    Ok(ShutdownReason::TakenOver) => {
                        disconnect_reason = "replaced by a new connection with the same client id".into();
                    }
                    Ok(ShutdownReason::DeliveryFailure) => {
                        disconnect_reason = "outbound delivery capacity exceeded".into();
                    }
                    Ok(ShutdownReason::BrokerStopped) | Err(_) => {
                        graceful = true;
                        disconnect_reason = "broker stopped".into();
                    }
                }
                break;
            }
            result = read_next_packet(&mut reader, &mut buf, version, keep_alive, max_packet_size) => result,
        };
        let (packet, packet_bytes) = match result {
            Ok(packet) => packet,
            Err(e) => {
                disconnect_reason = e.to_string();
                break;
            }
        };
        let metadata = packet_metadata(&packet);
        let retained_bytes =
            policy_retained_bytes(packet_bytes, &buf, transport_reservation, metadata);
        if let Packet::Disconnect(ref disconnect) = packet {
            let publish_will = version.is_v5() && disconnect.reason_code == 0x04;
            let valid = handle_packet(&context, packet, retained_bytes).await;
            graceful = valid && !publish_will;
            protocol_error = !valid && version.is_v5();
            disconnect_reason = if valid {
                "client disconnected"
            } else {
                "invalid DISCONNECT"
            }
            .into();
            break;
        }
        // Only queued-policy operations can suspend awaiting a decision.
        // Synchronous mode must commit a received packet before subsequently
        // observed EOF, as it did before the queued-policy path existed.
        let monitor_peer = matches!(&packet, Packet::Publish(_) | Packet::Subscribe(_))
            && state.topic_policy_ticket(epoch).is_some();
        let handled = tokio::select! {
            biased;
            reason = &mut shutdown_rx => {
                match reason {
                    Ok(ShutdownReason::TakenOver) => {
                        disconnect_reason = "replaced by a new connection with the same client id".into();
                    }
                    Ok(ShutdownReason::DeliveryFailure) => {
                        disconnect_reason = "outbound delivery capacity exceeded".into();
                    }
                    Ok(ShutdownReason::BrokerStopped) | Err(_) => {
                        graceful = true;
                        disconnect_reason = "broker stopped".into();
                    }
                }
                break;
            }
            result = async {
                if monitor_peer {
                    with_peer_check(&mut reader, &mut buf, handle_packet(&context, packet, retained_bytes)).await
                } else {
                    Ok(handle_packet(&context, packet, retained_bytes).await)
                }
            } => result,
        };
        match handled {
            Ok(true) => (),
            Ok(false) => {
                disconnect_reason = "protocol error".into();
                break;
            }
            Err(reason) => {
                disconnect_reason = reason.into();
                break;
            }
        }
    }

    replay_task.0.abort();
    let may_report_error = protocol_error
        && context
            .commit(|| state.sessions.fail_delivery_for(&client_id, conn_id))
            .is_some();
    if may_report_error
        && outbound.send_packet(&Packet::Disconnect(
            mqtt_client::protocol::packet::DisconnectPacket {
                reason_code: 0x82,
                properties: Properties::new(),
            },
        ))
    {
        // Best effort: never let a stalled peer hold shutdown indefinitely.
        let _ = tokio::time::timeout(Duration::from_secs(1), outbound.wait_empty()).await;
    }
    writer_task.abort();
    state.detach_session(&client_id, conn_id, epoch, graceful);
    state
        .events
        .notify_disconnected(&client_id, &disconnect_reason);
    tracing::info!(%client_id, reason = %disconnect_reason, "client disconnected");
}

/// Decide whether `connect` may proceed: the registered
/// [`MqttAuthProvider`](crate::config::MqttAuthProvider) has the final say;
/// without one, `allow_anonymous` decides for everybody (there is nothing to
/// verify a username against, so supplying one grants nothing).
///
/// The provider is foreign code that may block (a database or network
/// lookup is typical), so it runs on the blocking pool rather than
/// stalling an async worker thread — and a panicking provider means
/// "denied", never "allowed".
async fn authenticate<R: AsyncRead + Unpin>(
    state: &Arc<BrokerState>,
    client_id: &str,
    connect: &ConnectPacket,
    epoch: u64,
    retained_bytes: usize,
    reader: &mut R,
    buf: &mut BytesMut,
) -> Option<Arc<()>> {
    let (generation, provider, ticket) = {
        let commit = state.commit.lock_safe();
        if !commit.running || commit.epoch != epoch {
            return None;
        }
        (
            commit.auth_generation.clone(),
            state.auth_provider.lock_safe().clone(),
            state.auth_requests.ticket(),
        )
    };
    let allowed = if let Some(provider) = provider {
        let client_id = client_id.to_string();
        let username = connect.username.clone();
        let password = connect.password.as_ref().map(|b| b.to_vec());
        tokio::task::spawn_blocking(move || {
            guard_callback("authenticate", || {
                provider.authenticate(client_id, username, password)
            })
            .unwrap_or(false)
        })
        .await
        .unwrap_or(false)
    } else if let Some(ticket) = ticket {
        with_peer_check(
            reader,
            buf,
            state.auth_requests.ask(
                ticket,
                client_id,
                connect.username.as_deref(),
                connect.password.as_deref(),
                retained_bytes,
            ),
        )
        .await
        .unwrap_or(false)
    } else {
        // A username alone proves nothing: anonymous policy decides.
        state.config.allow_anonymous
    };
    allowed.then_some(generation)
}

/// Refuse a connection: send a CONNACK carrying `reason`, then close.
async fn reject<W: AsyncWrite + Unpin>(
    writer: &mut W,
    version: MqttVersion,
    reason: ConnectReasonCode,
) {
    let ack = Packet::ConnAck(ConnAckPacket {
        session_present: false,
        reason_code: reason,
        properties: Properties::new(),
    });
    // A non-reading peer must not retain an authentication reservation
    // indefinitely while rejection is written or the transport is shut down.
    let _ = tokio::time::timeout(CONNECT_TIMEOUT, async {
        if let Ok(bytes) = ack.encode(version) {
            let _ = writer.write_all(&bytes).await;
        }
        let _ = writer.shutdown().await;
    })
    .await;
}

/// Charge the complete wire packet twice for its potentially retained backing
/// and decoded copies, existing buffer capacity, decoded vector metadata and
/// the bounded read-ahead reserved while waiting on policy.
fn policy_retained_bytes(
    packet_bytes: usize,
    buf: &BytesMut,
    transport_reservation: usize,
    metadata: usize,
) -> usize {
    packet_bytes
        .checked_mul(2)
        .and_then(|n| n.checked_add(buf.capacity()))
        .and_then(|n| n.checked_add(POLICY_READ_AHEAD + 1))
        .and_then(|n| n.checked_add(transport_reservation))
        .and_then(|n| n.checked_add(metadata))
        .unwrap_or(usize::MAX)
}

/// The wire bytes cover contents, but decoded vectors can be much larger than
/// their compact on-wire representations. Account for their allocated slots too.
fn property_metadata(properties: &Properties) -> usize {
    properties
        .0
        .capacity()
        .saturating_mul(std::mem::size_of::<Property>())
}

fn connect_metadata(connect: &ConnectPacket, connack: &Properties) -> usize {
    property_metadata(&connect.properties)
        .saturating_add(
            connect
                .will
                .as_ref()
                .map_or(0, |w| property_metadata(&w.properties)),
        )
        .saturating_add(property_metadata(connack))
        .saturating_add(connack.encoded_len())
}

fn packet_metadata(packet: &Packet) -> usize {
    match packet {
        Packet::Publish(p) => property_metadata(&p.properties),
        Packet::Subscribe(p) => {
            property_metadata(&p.properties).saturating_add(p.filters.capacity().saturating_mul(
                std::mem::size_of::<mqtt_client::protocol::subscribe::SubscribeFilter>(),
            ))
        }
        _ => 0,
    }
}

/// Await a policy-dependent future while also observing peer EOF. Retain up
/// to 4096 pipelined bytes plus one EOF-probe byte in order, then backpressure
/// further input until the decision. EOF behind unread bytes cannot be seen
/// without draining those bytes. Ready reads take priority, but after a bounded
/// burst the decision is polled first so an active sender cannot starve it.
async fn with_peer_check<R, F, T>(
    reader: &mut R,
    buf: &mut BytesMut,
    future: F,
) -> Result<T, &'static str>
where
    R: AsyncRead + Unpin,
    F: std::future::Future<Output = T>,
{
    enum Outcome<T> {
        Decision(T),
        Read(std::io::Result<usize>),
    }
    const READ_BURST: usize = 16;
    tokio::pin!(future);
    let mut remaining = POLICY_READ_AHEAD;
    let mut reads = 0;
    loop {
        if remaining == 0 {
            let mut probe = [0u8; 1];
            // Preserve the probe byte if it is data. Further reads stop until
            // policy completion; this is backpressure, not packet loss.
            let outcome = if reads >= READ_BURST {
                tokio::select! { biased;
                    output = &mut future => Outcome::Decision(output),
                    read = reader.read(&mut probe) => Outcome::Read(read),
                }
            } else {
                tokio::select! { biased;
                    read = reader.read(&mut probe) => Outcome::Read(read),
                    output = &mut future => Outcome::Decision(output),
                }
            };
            return match outcome {
                Outcome::Decision(output) => Ok(output),
                Outcome::Read(Err(_)) => Err("peer read failed during topic decision"),
                Outcome::Read(Ok(0)) => Err("peer closed during topic decision"),
                Outcome::Read(Ok(_)) => {
                    buf.extend_from_slice(&probe);
                    Ok(future.await)
                }
            };
        }
        let mut limited = (&mut *buf).limit(remaining);
        let outcome = if reads >= READ_BURST {
            reads = 0;
            tokio::select! { biased;
                output = &mut future => Outcome::Decision(output),
                read = reader.read_buf(&mut limited) => Outcome::Read(read),
            }
        } else {
            tokio::select! { biased;
                read = reader.read_buf(&mut limited) => Outcome::Read(read),
                output = &mut future => Outcome::Decision(output),
            }
        };
        match outcome {
            Outcome::Decision(output) => return Ok(output),
            Outcome::Read(Err(_)) => return Err("peer read failed during topic decision"),
            Outcome::Read(Ok(0)) => return Err("peer closed during topic decision"),
            Outcome::Read(Ok(n)) => {
                remaining -= n;
                reads += 1;
            }
        }
    }
}

/// Read exactly one packet, within `timeout` and `max_packet_size`.
async fn read_packet<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut BytesMut,
    version: MqttVersion,
    timeout: Duration,
    max_packet_size: usize,
) -> mqtt_client::error::MqttResult<(Packet, usize)> {
    tokio::time::timeout(timeout, async {
        loop {
            let before = buf.len();
            if let Some(packet) = Packet::decode_with_limit(buf, version, max_packet_size)? {
                return Ok((packet, before - buf.len()));
            }
            if reader.read_buf(buf).await? == 0 {
                return Err(MqttError::Io("connection closed".into()));
            }
        }
    })
    .await
    .map_err(|_| MqttError::Timeout)?
}

async fn read_connect<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut BytesMut,
    max_packet_size: usize,
) -> mqtt_client::error::MqttResult<(ConnectPacket, usize)> {
    // The version passed here is irrelevant: CONNECT decodes its own
    // protocol level from the packet body.
    let packet = read_packet(
        reader,
        buf,
        MqttVersion::V311,
        CONNECT_TIMEOUT,
        max_packet_size,
    )
    .await?;
    match packet {
        (Packet::Connect(c), len) => Ok((c, len)),
        (other, _) => Err(MqttError::MalformedPacket(format!(
            "expected CONNECT, got {other:?}"
        ))),
    }
}

/// Drive an MQTT 5.0 enhanced-authentication exchange (MQTT-5.0 §4.12) with
/// the registered provider: ask it for each round's verdict, relay its
/// challenges as AUTH packets, and read the client's responses. Returns the
/// provider's `final_data` for the CONNACK, or the reason code to refuse with.
#[allow(clippy::too_many_arguments)]
async fn run_enhanced_auth<R, W>(
    provider: SharedEnhancedAuth,
    callback_slots: Arc<tokio::sync::Semaphore>,
    client_id: &str,
    method: &str,
    connect: &ConnectPacket,
    queued_ticket: Option<mqtt_client::decision_queue::Ticket>,
    reader: &mut R,
    writer: &mut W,
    buf: &mut BytesMut,
    max_packet_size: usize,
) -> Result<Option<Bytes>, ConnectReasonCode>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut data = connect.properties.auth_data().map(|d| d.to_vec());
    let attempt_id = if !matches!(provider, SharedEnhancedAuth::Legacy(_)) {
        next_auth_attempt(&NEXT_ENHANCED_AUTH_ATTEMPT).ok_or(ConnectReasonCode::NOT_AUTHORIZED)?
    } else {
        0
    };

    for round in 0..MAX_AUTH_ROUNDS {
        let (p, id, m, d) = (
            provider.clone(),
            client_id.to_string(),
            method.to_string(),
            data.take(),
        );
        let step = match p {
            SharedEnhancedAuth::Queued(queue) => {
                let ticket = queued_ticket
                    .as_ref()
                    .ok_or(ConnectReasonCode::NOT_AUTHORIZED)?;
                let retained = id
                    .capacity()
                    .saturating_add(m.capacity())
                    .saturating_add(d.as_ref().map_or(0, Vec::capacity))
                    .saturating_add(std::mem::size_of::<crate::queued_auth::Request>());
                let request = crate::queued_auth::Request {
                    attempt_id,
                    client_id: id,
                    method: m,
                    round,
                    data: d,
                };
                with_peer_check(reader, buf, queue.ask(ticket, request, retained))
                    .await
                    .map_err(|_| ConnectReasonCode::NOT_AUTHORIZED)?
                    .ok_or(ConnectReasonCode::NOT_AUTHORIZED)?
            }
            callback => {
                // A permit remains held until the blocking closure really returns.
                let permit = callback_slots
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| ConnectReasonCode::NOT_AUTHORIZED)?;
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    guard_callback("enhanced_auth", || match callback {
                        SharedEnhancedAuth::Legacy(provider) => {
                            let step = provider.step(id, m, d, round);
                            let data = match step.outcome {
                                EnhancedAuthOutcome::Continue => Some(step.data),
                                EnhancedAuthOutcome::Success if !step.data.is_empty() => {
                                    Some(step.data)
                                }
                                _ => None,
                            };
                            EnhancedAuthStepV2 {
                                outcome: step.outcome,
                                data,
                            }
                        }
                        SharedEnhancedAuth::PresenceAware(provider) => {
                            provider.step(attempt_id, id, m, d, round)
                        }
                        SharedEnhancedAuth::Queued(_) => {
                            unreachable!("queued branch handled above")
                        }
                    })
                })
                .await
                .ok()
                .flatten()
                .unwrap_or(EnhancedAuthStepV2 {
                    outcome: EnhancedAuthOutcome::Failure,
                    data: None,
                })
            }
        };

        match step.outcome {
            EnhancedAuthOutcome::Success => {
                return Ok(step.data.map(Bytes::from));
            }
            EnhancedAuthOutcome::Failure => return Err(ConnectReasonCode::NOT_AUTHORIZED),
            EnhancedAuthOutcome::Continue => {
                let challenge = Packet::Auth(AuthPacket {
                    reason_code: AuthPacket::CONTINUE,
                    properties: Properties::with_auth(method, step.data.map(Bytes::from)),
                })
                .encode(MqttVersion::V5)
                .map_err(|_| ConnectReasonCode::UNSPECIFIED_ERROR)?;
                writer
                    .write_all(&challenge)
                    .await
                    .map_err(|_| ConnectReasonCode::UNSPECIFIED_ERROR)?;
                let (response, _) = read_packet(
                    reader,
                    buf,
                    MqttVersion::V5,
                    CONNECT_TIMEOUT,
                    if queued_ticket.is_some() {
                        max_packet_size.min(mqtt_client::queued_auth::MAX_FRAME_BYTES)
                    } else {
                        max_packet_size
                    },
                )
                .await
                .map_err(|_| ConnectReasonCode::NOT_AUTHORIZED)?;
                match response {
                    Packet::Auth(auth) if auth.reason_code == AuthPacket::CONTINUE => {
                        match auth.properties.checked_auth() {
                            Ok(Some((received, response))) if received == method => {
                                data = response.map(|d| d.to_vec());
                            }
                            _ => return Err(ConnectReasonCode::BAD_AUTHENTICATION_METHOD),
                        }
                    }
                    _ => return Err(ConnectReasonCode::MALFORMED_PACKET),
                }
            }
        }
    }
    Err(ConnectReasonCode::NOT_AUTHORIZED) // never converged
}

async fn read_next_packet<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut BytesMut,
    version: MqttVersion,
    keep_alive_secs: u16,
    max_packet_size: usize,
) -> mqtt_client::error::MqttResult<(Packet, usize)> {
    let body = async {
        loop {
            let before = buf.len();
            if let Some(packet) = Packet::decode_with_limit(buf, version, max_packet_size)? {
                return Ok((packet, before - buf.len()));
            }
            let n = reader.read_buf(buf).await?;
            if n == 0 {
                return Err(MqttError::Io("connection closed".into()));
            }
        }
    };
    if keep_alive_secs == 0 {
        return body.await;
    }
    // MQTT-3.1.2-24 / MQTT-5.0: a server MAY disconnect a client that fails
    // to send any control packet within 1.5x the keep-alive interval.
    let timeout =
        Duration::from_secs((u64::from(keep_alive_secs) * 3) / 2).max(Duration::from_secs(1));
    tokio::time::timeout(timeout, body)
        .await
        .map_err(|_| MqttError::Timeout)?
}

/// A packet's immutable connection identity and its original writer. A
/// commit checks both lifecycle and connection generation while holding the
/// same short gate as attach, detach and stop. No callback or await may occur
/// inside `commit`.
struct ConnectionContext<'a> {
    state: &'a BrokerState,
    client_id: &'a str,
    conn_id: u64,
    epoch: u64,
    outbound: &'a ConnectionOutbound,
}

impl ConnectionContext<'_> {
    fn commit<T>(&self, f: impl FnOnce() -> T) -> Option<T> {
        self.commit_policy(None, f)
    }

    fn commit_policy<T>(&self, policy: Option<&Arc<()>>, f: impl FnOnce() -> T) -> Option<T> {
        let commit = self.state.commit.lock_safe();
        if policy.is_some_and(|generation| !Arc::ptr_eq(generation, &commit.policy_generation))
            || !commit.running
            || commit.epoch != self.epoch
            || !self.state.sessions.is_current(self.client_id, self.conn_id)
        {
            return None;
        }
        Some(f())
    }
}

/// A connection cancellation must not leave its replay worker detached.
struct AbortOnDrop(tokio::task::JoinHandle<()>);
impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Incrementally replay and flush without holding registry locks across await.
/// ACK processing runs independently in the reader, and wakes this task when
/// a bounded in-flight window gains capacity. A stalled writer gets a bounded
/// reservation wait; disconnect/takeover aborts this task and refunds claims.
async fn pump_replay(
    state: Arc<BrokerState>,
    client_id: String,
    conn_id: u64,
    epoch: u64,
    outbound: ConnectionOutbound,
    wake: Arc<tokio::sync::Notify>,
) {
    let ctx = ConnectionContext {
        state: &state,
        client_id: &client_id,
        conn_id,
        epoch,
        outbound: &outbound,
    };
    loop {
        let notified = wake.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let Some(step) = ctx
            .commit(|| state.sessions.next_replay_for(&client_id, conn_id))
            .flatten()
        else {
            return;
        };
        match step {
            ReplayStep::Wait => notified.await,
            ReplayStep::Send(frame) => {
                let reserved =
                    tokio::time::timeout(CONNECT_TIMEOUT, outbound.reserve_packet(&frame.packet))
                        .await;
                let Ok(Some(reserved)) = reserved else {
                    ctx.commit(|| state.sessions.fail_delivery_for(&client_id, conn_id));
                    return;
                };
                if ctx
                    .commit(|| {
                        state
                            .sessions
                            .commit_replay_for(&client_id, conn_id, &frame, reserved)
                    })
                    .is_none()
                {
                    return;
                }
            }
        }
    }
}

/// Process a packet for the exact connection that received it. A stale
/// connection is closed rather than mutating its replacement's session.
async fn handle_packet(ctx: &ConnectionContext<'_>, packet: Packet, retained_bytes: usize) -> bool {
    match packet {
        Packet::Publish(p) => handle_publish(ctx, p, retained_bytes).await,
        Packet::PubRel(ack) => {
            let Some(message) = ctx.commit(|| {
                ctx.state
                    .sessions
                    .take_incoming_qos2(ctx.client_id, ack.packet_id)
            }) else {
                return false;
            };
            if let Some(message) = message {
                dispatch_publish(ctx.state, ctx.client_id, &message);
            }
            ctx.outbound
                .send_packet(&Packet::PubComp(SimpleAck::success(ack.packet_id)));
            true
        }
        Packet::PubAck(ack) => ctx
            .commit(|| {
                ctx.state
                    .sessions
                    .clear_pending_redelivery(ctx.client_id, ack.packet_id)
            })
            .is_some(),
        Packet::PubComp(ack) => ctx
            .commit(|| {
                ctx.state
                    .sessions
                    .complete_outgoing_pubrel(ctx.client_id, ack.packet_id)
            })
            .is_some(),
        Packet::PubRec(ack) => {
            if ctx.outbound.is_v5() && ack.reason_code >= 0x80 {
                return ctx
                    .commit(|| {
                        ctx.state
                            .sessions
                            .reject_outgoing_qos2(ctx.client_id, ack.packet_id)
                    })
                    .is_some();
            }
            let Some(complete) = ctx.commit(|| {
                ctx.state
                    .sessions
                    .complete_outgoing_qos2(ctx.client_id, ack.packet_id)
            }) else {
                return false;
            };
            if complete && !ctx.outbound.is_v5() {
                // Preserve MQTT 3.1.1's existing timer on a full queue.
                ctx.outbound
                    .send_packet(&Packet::PubRel(SimpleAck::success(ack.packet_id)));
            }
            true
        }
        Packet::Subscribe(p) => {
            if let Some(ticket) = ctx.state.topic_policy_ticket(ctx.epoch) {
                handle_subscribe_queued(ctx, p, ticket, retained_bytes).await
            } else {
                handle_subscribe(ctx, p)
            }
        }
        Packet::Unsubscribe(p) => handle_unsubscribe(ctx, p),
        Packet::PingReq => {
            if ctx.commit(|| ()).is_none() {
                return false;
            }
            ctx.outbound.send_packet(&Packet::PingResp);
            true
        }
        Packet::Disconnect(disconnect) => {
            let mut expiry = None;
            if ctx.outbound.is_v5() {
                let mut reason_seen = false;
                for property in &disconnect.properties.0 {
                    match property {
                        Property::SessionExpiryInterval(value) => {
                            if expiry.replace(*value).is_some() {
                                return false;
                            }
                        }
                        Property::ReasonString(_) if !reason_seen => reason_seen = true,
                        Property::UserProperty(_) => (),
                        _ => return false,
                    }
                }
            }
            ctx.commit(|| {
                ctx.state.sessions.apply_disconnect(
                    ctx.client_id,
                    ctx.conn_id,
                    expiry,
                    ctx.state.config.session_expiry_secs,
                    disconnect.reason_code != 0x04,
                )
            })
            .unwrap_or(false)
        }
        _ => false,
    }
}

async fn handle_publish(
    ctx: &ConnectionContext<'_>,
    p: PublishPacket,
    retained_bytes: usize,
) -> bool {
    if !is_valid_topic_name(&p.topic) {
        return false;
    }
    let reserved = p.topic.starts_with('$');
    // Foreign authorization is deliberately outside the commit gate. A
    // takeover or stop during it is detected atomically at commit below.
    let mut policy_generation = None;
    let allowed = if reserved {
        true
    } else if let Some(ticket) = ctx.state.topic_policy_ticket(ctx.epoch) {
        let allowed = ctx
            .state
            .topic_requests
            .ask(
                ticket.queue_generation,
                ctx.client_id.to_owned(),
                crate::TopicAction::Publish,
                p.topic.clone(),
                retained_bytes,
            )
            .await;
        policy_generation = Some(ticket.policy_generation);
        allowed
    } else {
        ctx.state
            .authorized(ctx.client_id, crate::TopicAction::Publish, &p.topic)
    };
    let Some(committed) = ctx.commit_policy(policy_generation.as_ref(), || {
        if !allowed {
            let denied = |id| SimpleAck {
                packet_id: id,
                reason_code: 0x87,
                properties: Properties::new(),
            };
            let ack = match (p.qos, p.packet_id) {
                (QoS::AtLeastOnce, Some(id)) => Some(Packet::PubAck(denied(id))),
                (QoS::ExactlyOnce, Some(id)) => Some(Packet::PubRec(denied(id))),
                _ => None,
            };
            return Some((None, ack));
        }
        if p.retain && !reserved {
            ctx.state.retained.update(&p);
        }
        match (p.qos, p.packet_id) {
            (QoS::AtMostOnce, _) if reserved => Some((None, None)),
            (QoS::AtLeastOnce, Some(id)) if reserved => {
                Some((None, Some(Packet::PubAck(SimpleAck::success(id)))))
            }
            (QoS::ExactlyOnce, Some(id)) if reserved => {
                Some((None, Some(Packet::PubRec(SimpleAck::success(id)))))
            }
            (QoS::AtMostOnce, _) => Some((Some(QueuedMessage::from(&p)), None)),
            (QoS::AtLeastOnce, id) => Some((
                Some(QueuedMessage::from(&p)),
                id.map(|id| Packet::PubAck(SimpleAck::success(id))),
            )),
            (QoS::ExactlyOnce, Some(id)) => {
                if !ctx.state.sessions.store_incoming_qos2(ctx.client_id, id, p) {
                    return None;
                }
                Some((None, Some(Packet::PubRec(SimpleAck::success(id)))))
            }
            (QoS::ExactlyOnce, None) => Some((None, None)),
        }
    }) else {
        return false;
    };
    let Some((message, ack)) = committed else {
        return false;
    };
    // A committed publish is an owned continuation: callbacks and fan-out
    // never run under the gate, and may finish after a concurrent takeover.
    if let Some(message) = message {
        dispatch_publish(ctx.state, ctx.client_id, &message);
    }
    if let Some(ack) = ack {
        ctx.outbound.send_packet(&ack);
    }
    true
}

/// Fan a message out to every matching subscriber (excluding `no_local`
/// subscribers publishing to their own topic), queueing it for offline
/// sessions.
fn dispatch_publish(state: &BrokerState, publisher_id: &str, message: &QueuedMessage) {
    state
        .events
        .notify_message_published(publisher_id, &message.topic, message.qos);
    state.observe(publisher_id, message);
    state.sessions.fan_out(publisher_id, message);
}

fn handle_subscribe(ctx: &ConnectionContext<'_>, p: SubscribePacket) -> bool {
    let mut reason_codes = Vec::with_capacity(p.filters.len());
    let mut newly_subscribed = Vec::new();
    for filter in &p.filters {
        let (shared, proper_filter) = match classify_filter(&filter.topic_filter) {
            FilterKind::Plain => (false, filter.topic_filter.as_str()),
            FilterKind::Shared { filter: inner, .. } => (true, inner),
            FilterKind::InvalidShared => {
                reason_codes.push(SubAckReasonCode::FAILURE);
                continue;
            }
        };
        if !is_valid_filter(proper_filter) {
            reason_codes.push(SubAckReasonCode::FAILURE);
            continue;
        }
        if !ctx
            .state
            .authorized(ctx.client_id, crate::TopicAction::Subscribe, proper_filter)
        {
            reason_codes.push(SubAckReasonCode(0x87));
            continue;
        }
        let granted_qos = filter.qos.min(ctx.state.config.max_qos_core());
        let Some(outcome) = ctx.commit(|| {
            ctx.state.sessions.add_subscription(
                ctx.client_id,
                &filter.topic_filter,
                Subscription {
                    qos: granted_qos,
                    no_local: filter.no_local,
                    retain_as_published: filter.retain_as_published,
                },
            )
        }) else {
            return false;
        };
        if outcome == SubscribeOutcome::LimitReached {
            reason_codes.push(SubAckReasonCode(0x97));
            continue;
        }
        let is_new = outcome == SubscribeOutcome::New;
        reason_codes.push(SubAckReasonCode::granted(granted_qos));
        if !shared {
            newly_subscribed.push((
                filter.topic_filter.clone(),
                granted_qos,
                filter.retain_handling,
                is_new,
            ));
        }
    }

    finish_subscribe(ctx, p.packet_id, reason_codes, newly_subscribed)
}

/// Resolve every valid filter before any queued-mode subscription is
/// committed. Cancellation/takeover while waiting leaves no partial batch.
async fn handle_subscribe_queued(
    ctx: &ConnectionContext<'_>,
    p: SubscribePacket,
    ticket: crate::broker::TopicPolicyTicket,
    retained_bytes: usize,
) -> bool {
    let filter_bytes = p.filters.iter().try_fold(0usize, |total, filter| {
        total.checked_add(filter.topic_filter.len())
    });
    if p.filters.len() > QUEUED_SUBSCRIBE_MAX_FILTERS
        || filter_bytes.is_none_or(|n| n > QUEUED_SUBSCRIBE_MAX_FILTER_BYTES)
    {
        if ctx
            .commit_policy(Some(&ticket.policy_generation), || ())
            .is_none()
        {
            return false;
        }
        return finish_subscribe(
            ctx,
            p.packet_id,
            vec![SubAckReasonCode(0x97); p.filters.len()],
            Vec::new(),
        );
    }
    let deadline = tokio::time::Instant::now() + ticket.timeout;
    let mut decisions = Vec::with_capacity(p.filters.len());
    for filter in &p.filters {
        let proper_filter = match classify_filter(&filter.topic_filter) {
            FilterKind::Plain => Some(filter.topic_filter.as_str()),
            FilterKind::Shared { filter: inner, .. } => Some(inner),
            FilterKind::InvalidShared => None,
        };
        let Some(proper_filter) = proper_filter.filter(|f| is_valid_filter(f)) else {
            decisions.push(None);
            continue;
        };
        let allow = tokio::time::timeout_at(
            deadline,
            ctx.state.topic_requests.ask(
                ticket.queue_generation.clone(),
                ctx.client_id.to_owned(),
                crate::TopicAction::Subscribe,
                proper_filter.to_owned(),
                retained_bytes,
            ),
        )
        .await
        .unwrap_or(false);
        decisions.push(Some(allow));
    }

    let Some((reason_codes, newly_subscribed)) =
        ctx.commit_policy(Some(&ticket.policy_generation), || {
            let mut reason_codes = Vec::with_capacity(p.filters.len());
            let mut newly_subscribed = Vec::new();
            for (filter, decision) in p.filters.iter().zip(decisions) {
                let Some(allow) = decision else {
                    reason_codes.push(SubAckReasonCode::FAILURE);
                    continue;
                };
                if !allow {
                    reason_codes.push(SubAckReasonCode(0x87));
                    continue;
                }
                let qos = filter.qos.min(ctx.state.config.max_qos_core());
                let outcome = ctx.state.sessions.add_subscription(
                    ctx.client_id,
                    &filter.topic_filter,
                    Subscription {
                        qos,
                        no_local: filter.no_local,
                        retain_as_published: filter.retain_as_published,
                    },
                );
                if outcome == SubscribeOutcome::LimitReached {
                    reason_codes.push(SubAckReasonCode(0x97));
                    continue;
                }
                reason_codes.push(SubAckReasonCode::granted(qos));
                if !matches!(
                    classify_filter(&filter.topic_filter),
                    FilterKind::Shared { .. }
                ) {
                    newly_subscribed.push((
                        filter.topic_filter.clone(),
                        qos,
                        filter.retain_handling,
                        outcome == SubscribeOutcome::New,
                    ));
                }
            }
            (reason_codes, newly_subscribed)
        })
    else {
        return false;
    };
    finish_subscribe(ctx, p.packet_id, reason_codes, newly_subscribed)
}

type RetainedReplay = Vec<(String, QoS, RetainHandling, bool)>;

fn finish_subscribe(
    ctx: &ConnectionContext<'_>,
    packet_id: u16,
    reason_codes: Vec<SubAckReasonCode>,
    newly_subscribed: RetainedReplay,
) -> bool {
    if ctx.commit(|| ()).is_none() {
        return false;
    }
    ctx.outbound.send_packet(&Packet::SubAck(SubAckPacket {
        packet_id,
        reason_codes,
        properties: Properties::new(),
    }));
    // Matching can scan a large retained store, so do it outside the commit
    // gate. Each replay is independently fenced before it touches a session.
    for (filter, qos, retain_handling, is_new) in newly_subscribed {
        let should_send = match retain_handling {
            RetainHandling::SendAtSubscribe => true,
            RetainHandling::SendIfNewSubscription => is_new,
            RetainHandling::DoNotSend => false,
        };
        if should_send {
            for (topic, msg) in ctx.state.retained.matching(&filter) {
                if ctx
                    .commit(|| {
                        ctx.state.sessions.send_retained(
                            ctx.client_id,
                            topic,
                            msg.payload,
                            msg.qos.min(qos),
                        )
                    })
                    .is_none()
                {
                    return false;
                }
            }
        }
    }
    true
}

fn handle_unsubscribe(ctx: &ConnectionContext<'_>, p: UnsubscribePacket) -> bool {
    let Some(reason_codes) = ctx.commit(|| {
        p.topic_filters
            .iter()
            .map(|filter| {
                if ctx
                    .state
                    .sessions
                    .remove_subscription(ctx.client_id, filter)
                {
                    0x00
                } else {
                    UNSUB_NO_SUBSCRIPTION
                }
            })
            .collect()
    }) else {
        return false;
    };
    ctx.outbound.send_packet(&Packet::UnsubAck(UnsubAckPacket {
        packet_id: p.packet_id,
        reason_codes,
        properties: Properties::new(),
    }));
    true
}

/// A broker-assigned client id for a client that connected with an empty
/// one. A process-wide counter guarantees uniqueness within this process;
/// the timestamp keeps ids from colliding across broker restarts (relevant
/// to persistent sessions) without pulling in a UUID dependency.
fn generate_client_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!(
        "anon-{nanos:x}-{:x}",
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{EnhancedAuthStep, TopicAction};

    #[tokio::test(start_paused = true)]
    async fn rejection_of_nonreading_peer_is_bounded() {
        let (_reader, mut writer) = tokio::io::duplex(1);
        reject(
            &mut writer,
            MqttVersion::V5,
            ConnectReasonCode::NOT_AUTHORIZED,
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn mqtt311_full_pubrel_queue_uses_legacy_timer_without_disconnect() {
        let state = Arc::new(BrokerState::new(crate::MqttBrokerConfig::new(
            "127.0.0.1",
            0,
        )));
        {
            let mut commit = state.commit.lock_safe();
            commit.running = true;
            commit.epoch = 1;
        }
        let (sender, mut receiver) = mpsc::channel(1);
        let budget = OutboundBudget::new(1024);
        let outbound = ConnectionOutbound::new(
            "v311-full".into(),
            sender.clone(),
            budget.clone(),
            MqttVersion::V311,
        );
        let (shutdown, mut shutdown_rx) = oneshot::channel();
        let attached = state
            .sessions
            .attach(AttachRequest {
                client_id: "v311-full".into(),
                version: MqttVersion::V311,
                clean_start: true,
                receive_maximum: u16::MAX,
                session_expiry: None,
                will: None,
                max_queued: 10,
                max_clients: 0,
                sender,
                budget: budget.clone(),
                shutdown,
            })
            .unwrap();
        assert!(matches!(
            state
                .sessions
                .next_replay_for("v311-full", attached.conn_id),
            Some(ReplayStep::Wait)
        ));
        state.sessions.add_subscription(
            "v311-full",
            "t",
            Subscription {
                qos: QoS::ExactlyOnce,
                no_local: false,
                retain_as_published: false,
            },
        );
        state.sessions.fan_out(
            "p",
            &QueuedMessage {
                topic: "t".into(),
                payload: Bytes::from_static(b"x"),
                qos: QoS::ExactlyOnce,
                retain: false,
            },
        );
        let bytes = receiver.try_recv().unwrap();
        budget.release(bytes.len());
        let mut frame = BytesMut::from(&bytes[..]);
        let Some(Packet::Publish(publish)) = Packet::decode(&mut frame, MqttVersion::V311).unwrap()
        else {
            panic!("expected PUBLISH")
        };
        let id = publish.packet_id.unwrap();
        assert!(outbound.send_packet(&Packet::PingResp));
        let wake = state
            .sessions
            .replay_wake_for("v311-full", attached.conn_id)
            .unwrap();
        let task = tokio::spawn(pump_replay(
            state.clone(),
            "v311-full".into(),
            attached.conn_id,
            1,
            outbound.clone(),
            wake,
        ));
        let ctx = ConnectionContext {
            state: &state,
            client_id: "v311-full",
            conn_id: attached.conn_id,
            epoch: 1,
            outbound: &outbound,
        };
        assert!(handle_packet(&ctx, Packet::PubRec(SimpleAck::success(id)), 0).await);
        tokio::task::yield_now().await;
        tokio::time::advance(CONNECT_TIMEOUT).await;
        tokio::task::yield_now().await;
        assert!(
            matches!(
                shutdown_rx.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            ),
            "legacy connection must not be closed for a full PUBREL queue"
        );
        let bytes = receiver.try_recv().unwrap();
        budget.release(bytes.len());
        tokio::task::yield_now().await;
        assert!(
            receiver.try_recv().is_err(),
            "legacy PUBREL waits for retry sweep"
        );
        state.sessions.retry_pending(Duration::ZERO);
        let bytes = receiver.try_recv().unwrap();
        budget.release(bytes.len());
        let mut frame = BytesMut::from(&bytes[..]);
        assert!(
            matches!(Packet::decode(&mut frame, MqttVersion::V311).unwrap(), Some(Packet::PubRel(a)) if a.packet_id == id)
        );
        task.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_replay_writer_times_out_without_losing_admitted_exchange() {
        let state = Arc::new(BrokerState::new(crate::MqttBrokerConfig::new(
            "127.0.0.1",
            0,
        )));
        {
            let mut commit = state.commit.lock_safe();
            commit.running = true;
            commit.epoch = 1;
        }
        let (sender, _receiver) = mpsc::channel(1);
        let budget = OutboundBudget::new(1024);
        let outbound = ConnectionOutbound::new(
            "stalled".into(),
            sender.clone(),
            budget.clone(),
            MqttVersion::V5,
        );
        let (shutdown, mut shutdown_rx) = oneshot::channel();
        let attached = state
            .sessions
            .attach(AttachRequest {
                client_id: "stalled".into(),
                version: MqttVersion::V5,
                clean_start: false,
                receive_maximum: u16::MAX,
                session_expiry: None,
                will: None,
                max_queued: 10,
                max_clients: 0,
                sender,
                budget,
                shutdown,
            })
            .unwrap();
        state.sessions.add_subscription(
            "stalled",
            "t",
            Subscription {
                qos: QoS::AtLeastOnce,
                no_local: false,
                retain_as_published: false,
            },
        );
        state.sessions.fan_out(
            "p",
            &QueuedMessage {
                topic: "t".into(),
                payload: Bytes::from_static(b"x"),
                qos: QoS::AtLeastOnce,
                retain: false,
            },
        );
        assert!(outbound.send_packet(&Packet::PingResp));
        let wake = state
            .sessions
            .replay_wake_for("stalled", attached.conn_id)
            .unwrap();
        let task = tokio::spawn(pump_replay(
            state.clone(),
            "stalled".into(),
            attached.conn_id,
            1,
            outbound,
            wake,
        ));
        tokio::task::yield_now().await;
        tokio::time::advance(CONNECT_TIMEOUT - Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        assert!(matches!(
            shutdown_rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        tokio::time::advance(Duration::from_millis(1)).await;
        task.await.unwrap();
        assert_eq!(shutdown_rx.try_recv(), Ok(ShutdownReason::DeliveryFailure));
        state.sessions.detach("stalled", attached.conn_id, false);
        let (sender, _receiver) = mpsc::channel(1);
        let (shutdown, _shutdown_rx) = oneshot::channel();
        let resumed = state
            .sessions
            .attach(AttachRequest {
                client_id: "stalled".into(),
                version: MqttVersion::V5,
                clean_start: false,
                receive_maximum: u16::MAX,
                session_expiry: None,
                will: None,
                max_queued: 10,
                max_clients: 0,
                sender,
                budget: OutboundBudget::new(1024),
                shutdown,
            })
            .unwrap();
        assert!(resumed.session_present);
        let Some(ReplayStep::Send(frame)) =
            state.sessions.next_replay_for("stalled", resumed.conn_id)
        else {
            panic!("expected retained exchange")
        };
        assert!(matches!(frame.packet, Packet::Publish(p) if !p.dup && p.topic == "t"));
    }

    #[test]
    fn auth_attempt_ids_never_wrap() {
        let counter = AtomicU64::new(u64::MAX - 1);
        assert_eq!(next_auth_attempt(&counter), Some(u64::MAX - 1));
        assert_eq!(next_auth_attempt(&counter), None);
        assert_eq!(next_auth_attempt(&counter), None);
    }

    #[tokio::test]
    async fn cancelled_enhanced_callback_retains_its_bounded_slot() {
        use std::sync::Mutex;
        struct Held {
            entered: Mutex<Option<oneshot::Sender<()>>>,
            release: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
        }
        impl crate::MqttEnhancedAuthProvider for Held {
            fn step(&self, _: String, _: String, _: Option<Vec<u8>>, _: u32) -> EnhancedAuthStep {
                if let Some(tx) = self.entered.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = self.release.lock().unwrap().take() {
                    let _ = rx.recv_timeout(Duration::from_secs(3));
                }
                EnhancedAuthStep::success(Vec::new())
            }
        }
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let provider = SharedEnhancedAuth::Legacy(Arc::new(Held {
            entered: Mutex::new(Some(entered_tx)),
            release: Mutex::new(Some(release_rx)),
        }));
        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        let connect = ConnectPacket {
            version: MqttVersion::V5,
            client_id: "client".into(),
            clean_start: true,
            keep_alive: 0,
            username: None,
            password: None,
            will: None,
            properties: Properties::with_auth("X", None),
        };
        let p = provider.clone();
        let s = slots.clone();
        let c = connect.clone();
        let task = tokio::spawn(async move {
            run_enhanced_auth(
                p,
                s,
                "client",
                "X",
                &c,
                None,
                &mut tokio::io::empty(),
                &mut tokio::io::sink(),
                &mut BytesMut::new(),
                1024,
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(2), entered_rx)
            .await
            .unwrap()
            .unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(slots.available_permits(), 0);
        let second = run_enhanced_auth(
            provider,
            slots.clone(),
            "client",
            "X",
            &connect,
            None,
            &mut tokio::io::empty(),
            &mut tokio::io::sink(),
            &mut BytesMut::new(),
            1024,
        )
        .await;
        assert_eq!(second, Err(ConnectReasonCode::NOT_AUTHORIZED));
        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while slots.available_permits() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn ready_eof_takes_priority_over_ready_policy_decision() {
        let (mut reader, writer) = tokio::io::duplex(16);
        drop(writer);
        let mut buf = BytesMut::new();
        assert_eq!(
            with_peer_check(&mut reader, &mut buf, std::future::ready(true)).await,
            Err("peer closed during topic decision")
        );
    }

    #[tokio::test]
    async fn ready_eof_behind_buffered_data_takes_priority() {
        let (mut reader, mut writer) = tokio::io::duplex(16);
        writer.write_all(b"x").await.unwrap();
        writer.shutdown().await.unwrap();
        let mut buf = BytesMut::new();
        assert_eq!(
            with_peer_check(&mut reader, &mut buf, std::future::ready(true)).await,
            Err("peer closed during topic decision")
        );
        assert_eq!(&buf[..], b"x");
    }

    #[tokio::test]
    async fn ready_data_is_preserved_before_ready_policy_decision() {
        let (mut reader, mut writer) = tokio::io::duplex(16);
        writer.write_all(b"x").await.unwrap();
        let mut buf = BytesMut::new();
        assert_eq!(
            with_peer_check(&mut reader, &mut buf, std::future::ready(true)).await,
            Ok(true)
        );
        assert_eq!(&buf[..], b"x");
    }

    #[tokio::test]
    async fn full_read_ahead_backpressures_and_preserves_probe_byte() {
        let (reader, mut writer) = tokio::io::duplex(8192);
        writer
            .write_all(&vec![b'x'; POLICY_READ_AHEAD + 2])
            .await
            .unwrap();
        writer.shutdown().await.unwrap();
        let (tx, rx) = oneshot::channel();
        let mut task = tokio::spawn(async move {
            let mut reader = reader;
            let mut buf = BytesMut::new();
            let result = with_peer_check(&mut reader, &mut buf, async { rx.await.unwrap() }).await;
            (result, buf, reader)
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut task)
                .await
                .is_err()
        );
        tx.send(true).unwrap();
        let (result, buf, mut reader) = task.await.unwrap();
        assert_eq!(result, Ok(true));
        assert_eq!(buf.len(), POLICY_READ_AHEAD + 1);
        let mut rest = Vec::new();
        reader.read_to_end(&mut rest).await.unwrap();
        assert_eq!(rest, vec![b'x']);
    }

    #[tokio::test(start_paused = true)]
    async fn saturated_closed_peer_releases_slot_at_maximum_deadline() {
        let queue = Arc::new(crate::topic_queue::TopicQueue::default());
        assert!(queue.configure(1, 1024 * 1024, Duration::from_secs(30)));
        queue.start();
        let (ticket, _) = queue.ticket().unwrap();
        let (mut reader, mut writer) = tokio::io::duplex(8192);
        writer
            .write_all(&vec![b'x'; POLICY_READ_AHEAD + 2])
            .await
            .unwrap();
        writer.shutdown().await.unwrap();
        let waiting_queue = queue.clone();
        let waiting_ticket = ticket.clone();
        let task = tokio::spawn(async move {
            let mut buf = BytesMut::new();
            let result = with_peer_check(
                &mut reader,
                &mut buf,
                waiting_queue.ask(
                    waiting_ticket,
                    "closed".into(),
                    TopicAction::Publish,
                    "a".into(),
                    0,
                ),
            )
            .await;
            (result, buf.len())
        });
        let request = queue.next(Duration::from_secs(1)).await.unwrap();
        assert!(
            !queue
                .ask(
                    ticket.clone(),
                    "second".into(),
                    TopicAction::Publish,
                    "b".into(),
                    0
                )
                .await
        );
        tokio::time::advance(Duration::from_millis(29_999)).await;
        assert!(!task.is_finished());
        assert!(
            !queue
                .ask(
                    ticket.clone(),
                    "second".into(),
                    TopicAction::Publish,
                    "b".into(),
                    0
                )
                .await
        );
        tokio::time::advance(Duration::from_millis(1)).await;
        let (result, retained) = task.await.unwrap();
        assert_eq!(result, Ok(false));
        assert_eq!(retained, POLICY_READ_AHEAD + 1);
        assert!(!queue.resolve(request.id, true));
        let next_queue = queue.clone();
        let next = tokio::spawn(async move {
            next_queue
                .ask(ticket, "second".into(), TopicAction::Publish, "b".into(), 0)
                .await
        });
        let request = queue.next(Duration::from_secs(1)).await.unwrap();
        assert!(queue.resolve(request.id, true));
        assert!(next.await.unwrap());
    }

    #[tokio::test]
    async fn continuously_ready_peer_cannot_starve_decision() {
        struct Endless;
        impl AsyncRead for Endless {
            fn poll_read(
                self: std::pin::Pin<&mut Self>,
                _: &mut std::task::Context<'_>,
                out: &mut tokio::io::ReadBuf<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                out.put_slice(b"x");
                std::task::Poll::Ready(Ok(()))
            }
        }
        let mut reader = Endless;
        let mut buf = BytesMut::new();
        assert_eq!(
            with_peer_check(&mut reader, &mut buf, std::future::ready(true)).await,
            Ok(true)
        );
        assert_eq!(buf.len(), 16);
    }

    #[tokio::test]
    async fn stale_pubrel_and_disconnect_cannot_mutate_replacement() {
        use mqtt_client::protocol::connect::Will;
        let state = BrokerState::new(crate::MqttBrokerConfig::new("127.0.0.1", 0));
        {
            let mut gate = state.commit.lock_safe();
            gate.running = true;
            gate.epoch = 1;
        }
        let attach = |will: Option<Will>| {
            let (sender, receiver) = mpsc::channel(8);
            let budget = OutboundBudget::new(1024);
            let outbound = ConnectionOutbound::new(
                "same".into(),
                sender.clone(),
                budget.clone(),
                MqttVersion::V5,
            );
            let (shutdown, _shutdown_rx) = oneshot::channel();
            let attached = state
                .sessions
                .attach(AttachRequest {
                    client_id: "same".into(),
                    version: MqttVersion::V5,
                    clean_start: false,
                    receive_maximum: u16::MAX,
                    session_expiry: None,
                    will,
                    max_queued: 0,
                    max_clients: 0,
                    sender,
                    budget,
                    shutdown,
                })
                .unwrap();
            (attached, outbound, receiver)
        };
        let (old, outbound, _old_rx) = attach(None);
        assert!(state.sessions.store_incoming_qos2(
            "same",
            7,
            PublishPacket {
                dup: false,
                qos: QoS::ExactlyOnce,
                retain: false,
                topic: "x".into(),
                packet_id: Some(7),
                payload: Bytes::from_static(b"x"),
                properties: Properties::new(),
            }
        ));
        let will = Will {
            topic: "new/will".into(),
            payload: Bytes::from_static(b"new"),
            qos: QoS::AtMostOnce,
            retain: true,
            properties: Properties::new(),
            delay_interval: 0,
        };
        let (replacement, _replacement_outbound, mut replacement_rx) = attach(Some(will));
        let ctx = ConnectionContext {
            state: &state,
            client_id: "same",
            conn_id: old.conn_id,
            epoch: 1,
            outbound: &outbound,
        };
        assert!(!handle_packet(&ctx, Packet::PubRel(SimpleAck::success(7)), 0).await);
        assert!(!handle_packet(&ctx, Packet::Disconnect(Default::default()), 0).await);
        assert!(state.sessions.take_incoming_qos2("same", 7).is_some());
        assert!(replacement_rx.try_recv().is_err());
        state.detach_session("same", replacement.conn_id, 1, false);
        assert_eq!(state.retained.matching("new/will").len(), 1);
    }

    #[test]
    fn generated_client_ids_are_unique() {
        let ids: std::collections::HashSet<_> = (0..1000).map(|_| generate_client_id()).collect();
        assert_eq!(ids.len(), 1000);
    }
}
