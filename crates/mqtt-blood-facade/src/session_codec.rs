//! Typed CONNECT and subscription packet families. This mirrors mqtt-proto,
//! and is not a complete MQTT protocol, authentication or security validator.

use crate::{
    WireProperty,
    codec::{CodecError, codec_decode_packet, invalid, version},
};
use bytes::{Bytes, BytesMut};
use mqtt_client::protocol::{
    QoS,
    connect::{ConnAckPacket, ConnectPacket, ConnectReasonCode, Will},
    packet::Packet,
    properties::Properties,
    subscribe::{
        RetainHandling, SubAckPacket, SubAckReasonCode, SubscribeFilter, SubscribePacket,
        UnsubAckPacket, UnsubscribePacket,
    },
};

/// The Will properties contain the Will Delay Interval when present.
#[derive(Clone, PartialEq, Eq, uniffi::Record)]
pub struct WireConnectWill {
    pub topic: String,
    pub payload: Vec<u8>,
    pub qos: u8,
    pub retain: bool,
    pub properties: Vec<WireProperty>,
}
/// CONNECT protocol version is carried in this record and must match the
/// encoding function's version argument. Password absence differs from empty.
#[derive(Clone, PartialEq, Eq, uniffi::Record)]
pub struct WireConnect {
    pub mqtt5: bool,
    pub client_id: String,
    pub clean_start: bool,
    pub keep_alive: u16,
    pub username: Option<String>,
    pub password: Option<Vec<u8>>,
    pub will: Option<WireConnectWill>,
    pub properties: Vec<WireProperty>,
}
/// For MQTT 3.1.1 the reason is represented in the Rust codec's canonical
/// MQTT 5-equivalent form: 0, 0x84, 0x85, 0x88, 0x86 or 0x87.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct WireConnAck {
    pub session_present: bool,
    pub reason_code: u8,
    pub properties: Vec<WireProperty>,
}
/// `retain_handling` is 0, 1 or 2. MQTT 3.1.1 permits only 0 and false flags.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct WireSubscribeFilter {
    pub topic_filter: String,
    pub qos: u8,
    pub no_local: bool,
    pub retain_as_published: bool,
    pub retain_handling: u8,
}
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct WireSubscribe {
    pub packet_id: u16,
    pub filters: Vec<WireSubscribeFilter>,
    pub properties: Vec<WireProperty>,
}
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct WireSubAck {
    pub packet_id: u16,
    pub reason_codes: Vec<u8>,
    pub properties: Vec<WireProperty>,
}
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct WireUnsubscribe {
    pub packet_id: u16,
    pub topic_filters: Vec<String>,
    pub properties: Vec<WireProperty>,
}
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct WireUnsubAck {
    pub packet_id: u16,
    pub reason_codes: Vec<u8>,
    pub properties: Vec<WireProperty>,
}
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Enum)]
pub enum WireSession {
    Connect { packet: WireConnect },
    ConnAck { packet: WireConnAck },
    Subscribe { packet: WireSubscribe },
    SubAck { packet: WireSubAck },
    Unsubscribe { packet: WireUnsubscribe },
    UnsubAck { packet: WireUnsubAck },
}
#[derive(Clone, PartialEq, Eq, uniffi::Record)]
pub struct DecodedSession {
    pub consumed: u32,
    pub frame: Vec<u8>,
    pub packet: WireSession,
}
// All of these can hold application secrets; even user names and will payloads
// are considered sensitive. Nested properties already have redacted Debug.
impl std::fmt::Debug for WireConnectWill {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WireConnectWill([REDACTED])")
    }
}
impl std::fmt::Debug for WireConnect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WireConnect([REDACTED])")
    }
}
impl std::fmt::Debug for DecodedSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DecodedSession")
            .field("consumed", &self.consumed)
            .field("frame", &"[REDACTED]")
            .field("packet", &self.packet)
            .finish()
    }
}
fn props(items: Vec<WireProperty>, mqtt5: bool) -> Result<Properties, CodecError> {
    if !mqtt5 && !items.is_empty() {
        return Err(invalid("MQTT 3.1.1 has no property block"));
    }
    Ok(Properties(items.into_iter().map(Into::into).collect()))
}
fn unprops(items: Properties) -> Vec<WireProperty> {
    items.0.into_iter().map(Into::into).collect()
}
fn packet_id(id: u16) -> Result<u16, CodecError> {
    if id == 0 {
        Err(invalid("packet ID must be nonzero"))
    } else {
        Ok(id)
    }
}
fn qos(value: u8) -> Result<QoS, CodecError> {
    QoS::from_u8(value).ok_or_else(|| invalid("invalid QoS"))
}
fn retain(value: u8) -> Result<RetainHandling, CodecError> {
    match value {
        0 => Ok(RetainHandling::SendAtSubscribe),
        1 => Ok(RetainHandling::SendIfNewSubscription),
        2 => Ok(RetainHandling::DoNotSend),
        _ => Err(invalid("invalid retain handling")),
    }
}
fn unretain(value: RetainHandling) -> u8 {
    match value {
        RetainHandling::SendAtSubscribe => 0,
        RetainHandling::SendIfNewSubscription => 1,
        RetainHandling::DoNotSend => 2,
    }
}

/// Encode one supported packet. Rejects some representational and version
/// errors, but does not check all MQTT packet/state/property requirements.
#[uniffi::export]
pub fn codec_encode_session(packet: WireSession, mqtt5: bool) -> Result<Vec<u8>, CodecError> {
    let packet = match packet {
        WireSession::Connect { packet: p } => {
            if p.mqtt5 != mqtt5 {
                return Err(invalid("CONNECT version differs from requested version"));
            }
            let will = p
                .will
                .map(|w| -> Result<Will, CodecError> {
                    Ok(Will {
                        topic: w.topic,
                        payload: Bytes::from(w.payload),
                        qos: qos(w.qos)?,
                        retain: w.retain,
                        properties: props(w.properties, mqtt5)?,
                        delay_interval: 0,
                    })
                })
                .transpose()?;
            Packet::Connect(ConnectPacket {
                version: version(mqtt5),
                client_id: p.client_id,
                clean_start: p.clean_start,
                keep_alive: p.keep_alive,
                username: p.username,
                password: p.password.map(Bytes::from),
                will,
                properties: props(p.properties, mqtt5)?,
            })
        }
        WireSession::ConnAck { packet: p } => {
            let code = ConnectReasonCode(p.reason_code);
            if !mqtt5
                && ConnectReasonCode::from_v311_return_code(code.to_v311_return_code()) != code
            {
                return Err(invalid(
                    "CONNACK reason cannot be represented losslessly in MQTT 3.1.1",
                ));
            }
            Packet::ConnAck(ConnAckPacket {
                session_present: p.session_present,
                reason_code: code,
                properties: props(p.properties, mqtt5)?,
            })
        }
        WireSession::Subscribe { packet: p } => {
            if p.filters.is_empty() {
                return Err(invalid("SUBSCRIBE requires at least one filter"));
            }
            let filters = p
                .filters
                .into_iter()
                .map(|f| {
                    if !mqtt5 && (f.no_local || f.retain_as_published || f.retain_handling != 0) {
                        return Err(invalid("MQTT 3.1.1 has no subscription options"));
                    }
                    Ok(SubscribeFilter {
                        topic_filter: f.topic_filter,
                        qos: qos(f.qos)?,
                        no_local: f.no_local,
                        retain_as_published: f.retain_as_published,
                        retain_handling: retain(f.retain_handling)?,
                    })
                })
                .collect::<Result<Vec<_>, CodecError>>()?;
            Packet::Subscribe(SubscribePacket {
                packet_id: packet_id(p.packet_id)?,
                filters,
                properties: props(p.properties, mqtt5)?,
            })
        }
        WireSession::SubAck { packet: p } => {
            if !mqtt5 && p.reason_codes.iter().any(|&v| !matches!(v, 0..=2 | 0x80)) {
                return Err(invalid("invalid or lossy MQTT 3.1.1 SUBACK code"));
            }
            Packet::SubAck(SubAckPacket {
                packet_id: packet_id(p.packet_id)?,
                reason_codes: p.reason_codes.into_iter().map(SubAckReasonCode).collect(),
                properties: props(p.properties, mqtt5)?,
            })
        }
        WireSession::Unsubscribe { packet: p } => {
            if p.topic_filters.is_empty() {
                return Err(invalid("UNSUBSCRIBE requires at least one filter"));
            }
            Packet::Unsubscribe(UnsubscribePacket {
                packet_id: packet_id(p.packet_id)?,
                topic_filters: p.topic_filters,
                properties: props(p.properties, mqtt5)?,
            })
        }
        WireSession::UnsubAck { packet: p } => {
            if !mqtt5 && !p.reason_codes.is_empty() {
                return Err(invalid("MQTT 3.1.1 UNSUBACK has no reason codes"));
            }
            Packet::UnsubAck(UnsubAckPacket {
                packet_id: packet_id(p.packet_id)?,
                reason_codes: p.reason_codes,
                properties: props(p.properties, mqtt5)?,
            })
        }
    };
    Ok(packet.encode(version(mqtt5)).map_err(invalid)?.to_vec())
}

/// Decode a supported first packet, returning None for incomplete input and an
/// error for a complete unsupported family. CONNECT carries its own version;
/// for all other packets the caller must supply the negotiated version. The
/// underlying parser is permissive and may accept invalid bytes/fields. Exact
/// frame bytes are retained; re-encoding may normalize or discard data.
#[uniffi::export]
pub fn codec_decode_session(
    input: Vec<u8>,
    mqtt5: bool,
    max_packet_size: u32,
) -> Result<Option<DecodedSession>, CodecError> {
    let Some(decoded) = codec_decode_packet(input, mqtt5, max_packet_size)? else {
        return Ok(None);
    };
    let mut buffer = BytesMut::from(decoded.frame.as_slice());
    let packet = Packet::decode_with_limit(&mut buffer, version(mqtt5), max_packet_size as usize)
        .map_err(invalid)?
        .ok_or_else(|| invalid("decoded frame unexpectedly incomplete"))?;
    let packet = match packet {
        Packet::Connect(p) => WireSession::Connect {
            packet: WireConnect {
                mqtt5: p.version.is_v5(),
                client_id: p.client_id,
                clean_start: p.clean_start,
                keep_alive: p.keep_alive,
                username: p.username,
                password: p.password.map(|v| v.to_vec()),
                will: p.will.map(|w| WireConnectWill {
                    topic: w.topic,
                    payload: w.payload.to_vec(),
                    qos: w.qos.as_u8(),
                    retain: w.retain,
                    properties: unprops(w.properties),
                }),
                properties: unprops(p.properties),
            },
        },
        Packet::ConnAck(p) => WireSession::ConnAck {
            packet: WireConnAck {
                session_present: p.session_present,
                reason_code: p.reason_code.0,
                properties: unprops(p.properties),
            },
        },
        Packet::Subscribe(p) => WireSession::Subscribe {
            packet: WireSubscribe {
                packet_id: p.packet_id,
                filters: p
                    .filters
                    .into_iter()
                    .map(|f| WireSubscribeFilter {
                        topic_filter: f.topic_filter,
                        qos: f.qos.as_u8(),
                        no_local: f.no_local,
                        retain_as_published: f.retain_as_published,
                        retain_handling: unretain(f.retain_handling),
                    })
                    .collect(),
                properties: unprops(p.properties),
            },
        },
        Packet::SubAck(p) => WireSession::SubAck {
            packet: WireSubAck {
                packet_id: p.packet_id,
                reason_codes: p.reason_codes.into_iter().map(|v| v.0).collect(),
                properties: unprops(p.properties),
            },
        },
        Packet::Unsubscribe(p) => WireSession::Unsubscribe {
            packet: WireUnsubscribe {
                packet_id: p.packet_id,
                topic_filters: p.topic_filters,
                properties: unprops(p.properties),
            },
        },
        Packet::UnsubAck(p) => WireSession::UnsubAck {
            packet: WireUnsubAck {
                packet_id: p.packet_id,
                reason_codes: p.reason_codes,
                properties: unprops(p.properties),
            },
        },
        _ => return Err(invalid("packet is not a supported typed session family")),
    };
    Ok(Some(DecodedSession {
        consumed: decoded.consumed,
        frame: decoded.frame,
        packet,
    }))
}
