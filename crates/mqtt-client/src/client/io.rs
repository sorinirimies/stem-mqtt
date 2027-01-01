//! Wire I/O for a live connection: encoding/writing packets, the
//! background read loop that decodes incoming packets and dispatches
//! them, and the keep-alive ping loop. Everything here operates on
//! [`super::inner::Inner`] through its public helpers — no public API
//! surface (that's [`super`]) or type definitions (that's
//! [`super::types`]) live in this module.

use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::sync::MutexGuard;

use crate::MqttError;
use crate::error::MqttResult;
use crate::protocol::MqttVersion;
use crate::protocol::ack::SimpleAck;
use crate::protocol::connect::{ConnectPacket, Will};
use crate::protocol::packet::Packet;
use crate::protocol::properties::Properties;

use super::inner::{
    Inner, deliver, finish_disconnected, forget_pending, register_pending, report_disconnected,
    resolve_pending, wait_for,
};
use super::tls::Transport;
use super::types::{ConnectOptions, MqttMessage};
use crate::protocol::QoS;
use crate::support::LockExt;

/// Most inbound QoS 2 PUBLISHes (awaiting PUBREL) held at once. A broker that
/// never sends PUBREL would otherwise grow this map without bound.
const MAX_INCOMING_QOS2: usize = 1024;
/// Logical topic and payload bytes retained while awaiting PUBREL. This is not
/// a total allocation bound; decoder, metadata and delivery copies are separate.
const MAX_INCOMING_QOS2_BYTES: usize = 16 * 1024 * 1024;

/// Build the CONNECT packet body for a [`ConnectOptions`].
pub(super) fn build_connect_packet(options: &ConnectOptions, expiry: Option<u32>) -> ConnectPacket {
    let will = options.will.as_ref().map(|w| Will {
        topic: w.topic.clone(),
        payload: Bytes::from(w.payload.clone()),
        qos: w.qos,
        retain: w.retain,
        properties: Properties::new(),
        delay_interval: 0,
    });
    let mut properties = match &options.auth_method {
        Some(method) => Properties::with_auth(method, options.auth_data.clone().map(Bytes::from)),
        None => Properties::new(),
    };
    if let Some(seconds) = expiry {
        properties.push(crate::protocol::properties::Property::SessionExpiryInterval(seconds));
    }
    ConnectPacket {
        version: options.version,
        client_id: options.client_id.clone(),
        clean_start: options.clean_start,
        keep_alive: options.keep_alive_secs,
        username: options.username.clone(),
        password: options.password.clone().map(Bytes::from),
        will,
        properties,
    }
}

/// Encode `packet` and write it to the connection's write half.
///
/// A write that fails or stalls past the operation timeout leaves the byte
/// stream in an unknown (possibly half-written) state, so the connection is
/// declared dead rather than risking a corrupted packet stream — the same
/// path a read error takes, so listeners and the reconnect supervisor see
/// one consistent "connection lost" event.
// Owns the writer lock during the cancellation point. On future drop, fence
// the connection *before* releasing that lock; otherwise another sender could
// append a packet to a partially written frame. Notify listeners only after
// releasing the lock, so callbacks cannot deadlock on it.
type WriterGuard<'a> = MutexGuard<'a, Option<WriteHalf<Box<dyn Transport>>>>;
struct InProgressWrite<'a> {
    inner: &'a Arc<Inner>,
    writer: Option<WriterGuard<'a>>,
    armed: bool,
}
impl Drop for InProgressWrite<'_> {
    fn drop(&mut self) {
        if self.armed {
            let was_connected = self.inner.retire();
            if let Some(mut writer) = self.writer.take() {
                writer.take();
                drop(writer);
            }
            report_disconnected(self.inner, was_connected, "write cancelled".into());
            self.inner.shutdown_now();
        }
    }
}

pub(super) async fn send_packet(inner: &Arc<Inner>, packet: &Packet) -> MqttResult<()> {
    send_packet_with_start(inner, packet, || {}).await
}

async fn send_packet_with_start(
    inner: &Arc<Inner>,
    packet: &Packet,
    on_start: impl FnOnce(),
) -> MqttResult<()> {
    let encoded = packet
        .encode(inner.version)
        .map_err(|e| MqttError::Protocol(e.to_string()))?;
    let writer = inner.writer.lock().await;
    if !inner.is_connected() || writer.is_none() {
        return Err(MqttError::NotConnected);
    }
    let mut guard = InProgressWrite {
        inner,
        writer: Some(writer),
        armed: true,
    };
    // No cancellation point exists between marking the exchange uncertain
    // and polling its first write. Encoding and mutex wait are known-unsent.
    on_start();
    let writer = guard
        .writer
        .as_mut()
        .expect("lock held")
        .as_mut()
        .expect("writer checked");
    let result = tokio::select! {
        biased;
        () = inner.wait_retired() => Err(MqttError::NotConnected),
        result = tokio::time::timeout(inner.operation_timeout, writer.write_all(&encoded)) => {
            match result {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => Err(MqttError::Io(e.to_string())),
                Err(_) => Err(MqttError::Timeout),
            }
        }
    };
    // Normal completion owns explicit failure handling; only future drop
    // invokes the cancellation guard.
    guard.armed = false;
    let mut writer = guard.writer.take().expect("lock held");
    if !inner.is_connected() {
        writer.take();
        return Err(MqttError::NotConnected);
    }
    if let Err(error) = &result {
        writer.take();
        drop(writer);
        finish_disconnected(inner, format!("write failed: {error}"));
        inner.shutdown_now();
    }
    result
}

/// Send the packet built by `build(packet_id)` under a freshly allocated
/// packet id and wait (with the connection's operation timeout) for the
/// single acknowledgement that answers it. Used for SUBSCRIBE/UNSUBSCRIBE,
/// which are not retransmitted by this client.
pub(super) async fn exchange(
    inner: &Arc<Inner>,
    build: impl FnOnce(u16) -> Packet,
) -> MqttResult<Packet> {
    let mut lease = inner.reserve_packet_id()?;
    // Until the writer is acquired and a write can begin, cancellation is
    // known not to have transmitted anything and may release the identifier.
    lease.complete();
    let id = lease.id();
    let request = build(id);
    let rx = register_pending(inner, id);
    if let Err(e) = send_packet_with_start(inner, &request, || lease.mark_uncertain()).await {
        forget_pending(inner, id);
        return Err(e);
    }
    let response = wait_for(inner, id, rx).await?;
    if matches!(
        (&request, &response),
        (Packet::Subscribe(_), Packet::SubAck(_)) | (Packet::Unsubscribe(_), Packet::UnsubAck(_))
    ) {
        lease.complete();
    }
    Ok(response)
}

/// Like [`exchange`] for a fixed, caller-chosen `id`, but retransmitting
/// when no ack arrives in time: `build(dup)` is re-sent (with `dup = true`
/// from the second attempt on) up to `max_retries` extra times before
/// giving up with [`MqttError::Timeout`]. MQTT 5 callers must pass zero:
/// MQTT-4.4.0-1 prohibits retransmission on the active connection.
pub(super) async fn exchange_with_retry(
    inner: &Arc<Inner>,
    id: u16,
    max_retries: u32,
    build: impl Fn(bool) -> Packet,
    mut on_start: impl FnMut(),
) -> MqttResult<Packet> {
    let mut dup = false;
    let mut attempts = 0;
    loop {
        let rx = register_pending(inner, id);
        if let Err(e) = send_packet_with_start(inner, &build(dup), &mut on_start).await {
            forget_pending(inner, id);
            return Err(e);
        }
        // MQTT 5 must fence the connection before releasing the pending ID.
        // Otherwise another task could reuse it between the timeout and the
        // publish guard's drop while a late acknowledgement is still in flight.
        let result = if inner.version.is_v5() {
            match tokio::time::timeout(inner.operation_timeout, rx).await {
                Ok(Ok(packet)) => Ok(packet),
                Ok(Err(_)) => Err(MqttError::Session(
                    "connection closed while waiting for ack".into(),
                )),
                Err(_) => {
                    finish_disconnected(inner, "outbound QoS publish timed out".into());
                    inner.shutdown_now();
                    Err(MqttError::Timeout)
                }
            }
        } else {
            wait_for(inner, id, rx).await
        };
        match result {
            Err(MqttError::Timeout) if attempts < max_retries => {
                attempts += 1;
                dup = true;
            }
            other => return other,
        }
    }
}

/// Read exactly one packet during the CONNECT/CONNACK handshake, before
/// the background read loop exists.
pub(super) async fn read_one_packet(
    reader: &mut ReadHalf<Box<dyn Transport>>,
    buf: &mut BytesMut,
    version: MqttVersion,
    timeout: Duration,
    max_packet_size: usize,
) -> MqttResult<Packet> {
    tokio::time::timeout(timeout, async {
        loop {
            if let Some(packet) = Packet::decode_with_limit(buf, version, max_packet_size)? {
                return Ok(packet);
            }
            let n = reader.read_buf(buf).await?;
            if n == 0 {
                return Err(MqttError::Io("connection closed".into()));
            }
        }
    })
    .await
    .map_err(|_| MqttError::Timeout)?
}

/// Background task: decode packets off the socket for the lifetime of the
/// connection and dispatch each to [`handle_incoming`]. Exits (dropping
/// its `Arc<Inner>` clone and the read half, closing the socket) when the
/// peer closes the connection, a read error occurs, or a protocol error is
/// decoded.
pub(super) async fn read_loop(
    inner: Arc<Inner>,
    mut reader: ReadHalf<Box<dyn Transport>>,
    mut buf: BytesMut,
    max_packet_size: usize,
) {
    loop {
        match Packet::decode_with_limit(&mut buf, inner.version, max_packet_size) {
            Ok(Some(packet)) => {
                inner.touch();
                inner.set_busy(true);
                let keep_going = handle_incoming(&inner, packet).await;
                inner.set_busy(false);
                inner.touch(); // time spent in callbacks isn't broker silence
                if !keep_going {
                    return;
                }
            }
            Ok(None) => match reader.read_buf(&mut buf).await {
                Ok(0) => {
                    finish_disconnected(&inner, "connection closed by peer".into());
                    return;
                }
                Ok(_) => {}
                Err(e) => {
                    finish_disconnected(&inner, format!("read error: {e}"));
                    return;
                }
            },
            Err(e) => {
                finish_disconnected(&inner, format!("protocol error: {e}"));
                return;
            }
        }
    }
}

/// Dispatch one packet decoded from the broker: deliver PUBLISHes (driving
/// the QoS 1/2 ack handshakes), resolve pending client-initiated
/// operations (PUBACK/PUBREC/PUBCOMP/SUBACK/UNSUBACK), and answer
/// PINGRESP/DISCONNECT. Returns `false` if the connection should be
/// considered terminated.
pub(super) async fn handle_incoming(inner: &Arc<Inner>, packet: Packet) -> bool {
    // Acks that complete a client-initiated request (publish handshake
    // steps, SUBACK, UNSUBACK) all resolve the same way.
    if let Some(id) = packet.response_id() {
        resolve_pending(inner, id, packet);
        return true;
    }

    match packet {
        Packet::Publish(p) => {
            let message = MqttMessage::from(&p);
            match (p.qos, p.packet_id) {
                (QoS::AtMostOnce, _) => deliver(inner, message),
                (QoS::AtLeastOnce, Some(id)) => {
                    deliver(inner, message);
                    let _ = send_packet(inner, &Packet::PubAck(SimpleAck::success(id))).await;
                }
                (QoS::ExactlyOnce, Some(id)) => {
                    {
                        let mut session = inner.incoming_qos2.lock_safe();
                        if !Arc::ptr_eq(&session.generation, &inner.incoming_generation)
                            || !inner.is_connected()
                        {
                            return false;
                        }
                        if !session.held.contains_key(&id) {
                            let bytes = message.topic.len().saturating_add(message.payload.len());
                            if session.held.len() >= MAX_INCOMING_QOS2
                                || bytes
                                    > MAX_INCOMING_QOS2_BYTES.saturating_sub(session.held_bytes)
                            {
                                drop(session);
                                finish_disconnected(
                                    inner,
                                    "broker exceeded the inbound QoS 2 limit".into(),
                                );
                                return false;
                            }
                            session.held_bytes += bytes;
                            session.held.insert(id, message);
                        }
                    }
                    let _ = send_packet(inner, &Packet::PubRec(SimpleAck::success(id))).await;
                }
                // QoS > 0 without a packet id is rejected by the decoder.
                (_, None) => {}
            }
            true
        }
        Packet::PubRel(ack) => {
            let message = {
                let mut session = inner.incoming_qos2.lock_safe();
                if !Arc::ptr_eq(&session.generation, &inner.incoming_generation)
                    || !inner.is_connected()
                {
                    return false;
                }
                let message = session.held.remove(&ack.packet_id);
                if let Some(message) = &message {
                    session.held_bytes -= message.topic.len() + message.payload.len();
                }
                message
            };
            if let Some(message) = message {
                deliver(inner, message);
            }
            let _ = send_packet(inner, &Packet::PubComp(SimpleAck::success(ack.packet_id))).await;
            true
        }
        Packet::Disconnect(d) => {
            finish_disconnected(
                inner,
                format!("server disconnected (reason 0x{:02X})", d.reason_code),
            );
            false
        }
        // PINGRESP only needs to refresh the activity timestamp (done by the
        // read loop); AUTH and anything unexpected from a broker is ignored.
        _ => true,
    }
}

/// Background task: send a PINGREQ every `0.8 * keep_alive_secs`, per
/// MQTT-3.1.2-23's "should send well before" guidance, and declare the
/// connection dead if the broker has sent *nothing* for 1.5x the keep-alive
/// interval — the half-open-socket case (cable pulled, NAT entry expired)
/// where writes appear to succeed forever but no PINGRESP ever returns.
/// Exits once the connection is marked disconnected.
pub(super) async fn keepalive_loop(inner: Arc<Inner>, keep_alive_secs: u16) {
    let keep_alive = Duration::from_secs(u64::from(keep_alive_secs).max(1));
    let interval = keep_alive.mul_f32(0.8);
    let dead_after = keep_alive.mul_f32(1.5);
    let mut ticker = tokio::time::interval(interval);
    // `tokio::time::interval`'s first `.tick()` resolves immediately, not
    // after `interval` — without this, every connection would send a
    // spurious PINGREQ right after CONNECT instead of waiting a full
    // keep-alive interval like every subsequent ping does.
    ticker.tick().await;
    loop {
        ticker.tick().await;
        if !inner.is_connected() {
            return;
        }
        if !inner.is_busy() && inner.idle_for() > dead_after {
            finish_disconnected(&inner, "keep-alive timeout: no data from broker".into());
            // The read loop is likely parked on a dead socket; stop it so
            // the socket is released instead of lingering until the OS
            // notices.
            if let Some(handle) = inner.read_task.lock().await.take() {
                handle.abort();
            }
            return;
        }
        if send_packet(&inner, &Packet::PingReq).await.is_err() {
            // `send_packet` already reported the loss.
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::inner::ListenerSlot;
    use crate::protocol::MqttVersion;
    use crate::protocol::publish::PublishPacket;

    fn inner() -> Arc<Inner> {
        let (a, mut peer) = tokio::io::duplex(1 << 16);
        // Drain acknowledgements until the client side closes so that these
        // tests exercise inbound state rather than a disconnected writer.
        tokio::spawn(async move {
            let mut buf = [0; 1024];
            while let Ok(n) = peer.read(&mut buf).await {
                if n == 0 {
                    break;
                }
            }
        });
        let transport: Box<dyn Transport> = Box::new(a);
        let (_r, w) = tokio::io::split(transport);
        let slot: ListenerSlot = Arc::default();
        Arc::new(Inner::new(MqttVersion::V5, w, slot, Duration::from_secs(1)))
    }

    fn qos2(id: u16) -> Packet {
        Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::ExactlyOnce,
            retain: false,
            topic: "t".into(),
            packet_id: Some(id),
            payload: Bytes::from_static(b"x"),
            properties: Properties::new(),
        })
    }

    #[tokio::test]
    async fn cancelling_partial_qos0_or_subscribe_retires_before_the_next_write() {
        for subscribe in [false, true] {
            let (stream, mut peer) = tokio::io::duplex(64);
            let (reader, writer) = tokio::io::split(Box::new(stream) as Box<dyn Transport>);
            drop(reader);
            let inner = Arc::new(Inner::new(
                MqttVersion::V5,
                writer,
                Arc::default(),
                Duration::from_secs(30),
            ));
            let topic = "a".repeat(4096);
            let mut future: std::pin::Pin<
                Box<dyn std::future::Future<Output = MqttResult<()>> + '_>,
            > = if subscribe {
                Box::pin(async {
                    exchange(&inner, |id| {
                        crate::client::subscribe_packet(id, &topic, QoS::AtLeastOnce)
                    })
                    .await
                    .map(|_| ())
                })
            } else {
                Box::pin(async {
                    send_packet(
                        &inner,
                        &Packet::Publish(PublishPacket {
                            dup: false,
                            qos: QoS::AtMostOnce,
                            retain: false,
                            topic: "t".into(),
                            packet_id: None,
                            payload: Bytes::from(vec![0; 4096]),
                            properties: Properties::new(),
                        }),
                    )
                    .await
                })
            };
            tokio::select! { biased; result = &mut future => panic!("write unexpectedly completed: {result:?}"), _ = tokio::task::yield_now() => {} }
            let mut fragment = [0; 8];
            assert!(peer.read(&mut fragment).await.unwrap() > 0);
            assert!(inner.writer.try_lock().is_err());
            drop(future);
            assert!(
                !inner.is_connected(),
                "cancelled partial write must retire before mutex is released"
            );
            assert!(matches!(
                send_packet(&inner, &Packet::PingReq).await,
                Err(MqttError::NotConnected)
            ));
            let mut rest = Vec::new();
            tokio::time::timeout(Duration::from_secs(1), peer.read_to_end(&mut rest))
                .await
                .expect("transport must close")
                .unwrap();
        }
    }

    #[tokio::test]
    async fn cancellations_before_writer_acquisition_do_not_exhaust_ids() {
        let inner = inner();
        let lock = inner.writer.lock().await;
        for unsubscribe in [false, true] {
            for _ in 0..=u16::MAX {
                let mut future = Box::pin(exchange(&inner, |id| {
                    if unsubscribe {
                        Packet::Unsubscribe(crate::protocol::subscribe::UnsubscribePacket {
                            packet_id: id,
                            topic_filters: vec!["a".into()],
                            properties: Properties::new(),
                        })
                    } else {
                        crate::client::subscribe_packet(id, "a", QoS::AtLeastOnce)
                    }
                }));
                tokio::select! { biased; result = &mut future => panic!("waiting exchange unexpectedly completed: {result:?}"), _ = tokio::task::yield_now() => {} }
                drop(future);
            }
        }
        drop(lock);
        assert!(inner.is_connected());
    }

    #[tokio::test]
    async fn cancelled_request_after_complete_write_retains_id_without_retiring() {
        let (stream, mut peer) = tokio::io::duplex(128);
        let (reader, writer) = tokio::io::split(Box::new(stream) as Box<dyn Transport>);
        drop(reader);
        let inner = Arc::new(Inner::new(
            MqttVersion::V5,
            writer,
            Arc::default(),
            Duration::from_secs(30),
        ));
        let mut future = Box::pin(exchange(&inner, |id| {
            crate::client::subscribe_packet(id, "a", QoS::AtLeastOnce)
        }));
        tokio::select! { biased; result = &mut future => panic!("expected ACK wait: {result:?}"), _ = tokio::task::yield_now() => {} }
        let mut bytes = BytesMut::new();
        assert!(peer.read_buf(&mut bytes).await.unwrap() > 0);
        let Some(Packet::Subscribe(packet)) = Packet::decode(&mut bytes, MqttVersion::V5).unwrap()
        else {
            panic!("complete subscribe expected")
        };
        let sent_id = packet.packet_id;
        drop(future);
        assert!(inner.is_connected());
        let leases: Vec<_> = (0..u16::MAX - 1)
            .map(|_| inner.reserve_packet_id().unwrap())
            .collect();
        assert!(leases.iter().all(|lease| lease.id() != sent_id));
        assert!(matches!(
            inner.reserve_packet_id(),
            Err(MqttError::Session(_))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn publish_timeout_interrupts_busy_writer_and_closes_transport() {
        let (stream, mut peer) = tokio::io::duplex(64);
        let transport: Box<dyn Transport> = Box::new(stream);
        let (reader, writer) = tokio::io::split(transport);
        drop(reader);
        let inner = Arc::new(Inner::new(
            MqttVersion::V5,
            writer,
            Arc::default(),
            Duration::from_secs(1),
        ));
        let first = inner.clone();
        let publish = tokio::spawn(async move {
            exchange_with_retry(
                &first,
                7,
                0,
                |_| {
                    Packet::Publish(PublishPacket {
                        dup: false,
                        qos: QoS::AtLeastOnce,
                        retain: false,
                        topic: "first".into(),
                        packet_id: Some(7),
                        payload: Bytes::from_static(b"x"),
                        properties: Properties::new(),
                    })
                },
                || {},
            )
            .await
        });
        let mut buf = BytesMut::new();
        loop {
            if Packet::decode(&mut buf, MqttVersion::V5).unwrap().is_some() {
                break;
            }
            assert!(peer.read_buf(&mut buf).await.unwrap() > 0);
        }
        tokio::time::advance(Duration::from_millis(500)).await;
        let concurrent = inner.clone();
        let writer = tokio::spawn(async move {
            send_packet(
                &concurrent,
                &Packet::Publish(PublishPacket {
                    dup: false,
                    qos: QoS::AtMostOnce,
                    retain: false,
                    topic: "large".into(),
                    packet_id: None,
                    payload: Bytes::from(vec![0; 4096]),
                    properties: Properties::new(),
                }),
            )
            .await
        });
        let mut fragment = [0; 8];
        assert!(peer.read(&mut fragment).await.unwrap() > 0);
        assert!(
            inner.writer.try_lock().is_err(),
            "concurrent write must own the mutex"
        );
        tokio::time::advance(Duration::from_millis(600)).await;
        assert!(matches!(publish.await.unwrap(), Err(MqttError::Timeout)));
        assert!(matches!(
            tokio::time::timeout(Duration::from_millis(100), writer)
                .await
                .unwrap()
                .unwrap(),
            Err(MqttError::NotConnected)
        ));
        let mut remainder = Vec::new();
        tokio::time::timeout(Duration::from_millis(100), peer.read_to_end(&mut remainder))
            .await
            .expect("retired socket must close")
            .unwrap();
    }

    #[tokio::test]
    async fn shutdown_from_non_runtime_thread_interrupts_active_write() {
        let (stream, mut peer) = tokio::io::duplex(64);
        let transport: Box<dyn Transport> = Box::new(stream);
        let (reader, writer) = tokio::io::split(transport);
        drop(reader);
        let inner = Arc::new(Inner::new(
            MqttVersion::V5,
            writer,
            Arc::default(),
            Duration::from_secs(5),
        ));
        let sending = inner.clone();
        let writer = tokio::spawn(async move {
            send_packet(
                &sending,
                &Packet::Publish(PublishPacket {
                    dup: false,
                    qos: QoS::AtMostOnce,
                    retain: false,
                    topic: "large".into(),
                    packet_id: None,
                    payload: Bytes::from(vec![0; 4096]),
                    properties: Properties::new(),
                }),
            )
            .await
        });
        let mut fragment = [0; 8];
        assert!(peer.read(&mut fragment).await.unwrap() > 0);
        assert!(inner.writer.try_lock().is_err());
        let outside_runtime = inner.clone();
        std::thread::spawn(move || outside_runtime.shutdown_now())
            .join()
            .unwrap();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), writer)
                .await
                .unwrap()
                .unwrap(),
            Err(MqttError::NotConnected)
        ));
        let mut remainder = Vec::new();
        tokio::time::timeout(Duration::from_secs(1), peer.read_to_end(&mut remainder))
            .await
            .expect("retired socket must close")
            .unwrap();
    }

    #[tokio::test]
    async fn inbound_qos2_is_bounded() {
        let inner = inner();
        for id in 1..=MAX_INCOMING_QOS2 as u16 {
            assert!(handle_incoming(&inner, qos2(id)).await);
        }
        // A retransmitted id is fine; a new one past the cap is a violation.
        assert!(handle_incoming(&inner, qos2(1)).await);
        let over = MAX_INCOMING_QOS2 as u16 + 1;
        assert!(!handle_incoming(&inner, qos2(over)).await);
        assert!(!inner.is_connected());
    }

    #[tokio::test]
    async fn inbound_qos2_byte_limit_fails_closed_without_replacing_held_work() {
        let inner = inner();
        assert!(handle_incoming(&inner, qos2(5)).await);
        let Packet::Publish(mut oversized) = qos2(6) else {
            unreachable!()
        };
        oversized.payload = Bytes::from(vec![0; MAX_INCOMING_QOS2_BYTES]);
        assert!(!handle_incoming(&inner, Packet::Publish(oversized)).await);
        let session = inner.incoming_qos2.lock_safe();
        assert_eq!(session.held.len(), 1);
        assert_eq!(session.held_bytes, 2);
        assert!(session.held.contains_key(&5));
        assert!(!inner.is_connected());
    }

    #[tokio::test]
    async fn clean_session_disconnect_discards_held_messages_but_not_new_generation() {
        let mut old = inner();
        Arc::get_mut(&mut old)
            .unwrap()
            .discard_incoming_on_disconnect = true;
        assert!(handle_incoming(&old, qos2(5)).await);
        finish_disconnected(&old, "closed".into());
        assert!(old.incoming_qos2.lock_safe().held.is_empty());
        assert_eq!(old.incoming_qos2.lock_safe().held_bytes, 0);

        let mut stale = inner();
        Arc::get_mut(&mut stale)
            .unwrap()
            .discard_incoming_on_disconnect = true;
        let new_generation = Arc::new(());
        {
            let mut session = stale.incoming_qos2.lock_safe();
            session.generation = new_generation;
            let Packet::Publish(publish) = qos2(7) else {
                unreachable!()
            };
            session.held.insert(7, MqttMessage::from(&publish));
            session.held_bytes = 2;
        }
        finish_disconnected(&stale, "old closed".into());
        let session = stale.incoming_qos2.lock_safe();
        assert!(session.held.contains_key(&7));
        assert_eq!(session.held_bytes, 2);
    }

    #[tokio::test]
    async fn clean_shutdown_and_drop_path_discard_held_messages() {
        let mut graceful = inner();
        Arc::get_mut(&mut graceful)
            .unwrap()
            .discard_incoming_on_disconnect = true;
        assert!(handle_incoming(&graceful, qos2(5)).await);
        graceful.shutdown().await;
        assert!(graceful.incoming_qos2.lock_safe().held.is_empty());

        let mut immediate = inner();
        Arc::get_mut(&mut immediate)
            .unwrap()
            .discard_incoming_on_disconnect = true;
        assert!(handle_incoming(&immediate, qos2(5)).await);
        immediate.shutdown_now();
        assert!(immediate.incoming_qos2.lock_safe().held.is_empty());
    }

    #[tokio::test]
    async fn stale_connection_cannot_mutate_reused_session_ids() {
        let old = inner();
        let new = inner();
        let old_generation = old.incoming_generation.clone();
        {
            let mut session = old.incoming_qos2.lock_safe();
            session.generation = new.incoming_generation.clone();
        }
        assert!(!Arc::ptr_eq(&old_generation, &new.incoming_generation));
        assert!(!handle_incoming(&old, qos2(5)).await);
        assert!(old.incoming_qos2.lock_safe().held.is_empty());
        {
            let mut session = old.incoming_qos2.lock_safe();
            session.held.insert(
                5,
                MqttMessage::from(&match qos2(5) {
                    Packet::Publish(p) => p,
                    _ => unreachable!(),
                }),
            );
            session.held_bytes = 2;
        }
        assert!(!handle_incoming(&old, Packet::PubRel(SimpleAck::success(5))).await);
        assert!(old.incoming_qos2.lock_safe().held.contains_key(&5));
    }

    #[tokio::test]
    async fn qos2_duplicate_does_not_replace_original_message() {
        let inner = inner();
        assert!(handle_incoming(&inner, qos2(5)).await);
        let Packet::Publish(mut duplicate) = qos2(5) else {
            unreachable!()
        };
        duplicate.payload = Bytes::from_static(b"different");
        assert!(handle_incoming(&inner, Packet::Publish(duplicate)).await);
        let session = inner.incoming_qos2.lock_safe();
        assert_eq!(session.held[&5].payload, b"x");
        assert_eq!(session.held_bytes, 2);
    }

    #[tokio::test]
    async fn pubrel_releases_a_held_qos2_slot() {
        let inner = inner();
        assert!(handle_incoming(&inner, qos2(5)).await);
        assert_eq!(inner.incoming_qos2.lock_safe().held.len(), 1);
        let rel = Packet::PubRel(SimpleAck::success(5));
        assert!(handle_incoming(&inner, rel).await);
        assert!(inner.incoming_qos2.lock_safe().held.is_empty());
    }
}
