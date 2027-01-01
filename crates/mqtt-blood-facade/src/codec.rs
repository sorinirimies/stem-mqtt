//! Callback-free access to a deliberately limited part of the MQTT wire codec.
//!
//! This mirrors the underlying parser rather than claiming complete MQTT
//! semantic validation. In particular it must not be used as an authenticator.

use bytes::{Bytes, BytesMut};
use mqtt_client::protocol::{
    MqttVersion, QoS,
    packet::{Packet, PacketType},
    properties::Properties,
    publish::PublishPacket,
    topic,
    varint::peek_varint,
};

/// Errors from the protocol-codec facade.
#[derive(Debug, thiserror::Error, uniffi::Error)]
#[uniffi(flat_error)]
pub enum CodecError {
    /// A frame or field could not be decoded or encoded.
    #[error("MQTT codec: {0}")]
    Invalid(String),
}

pub(crate) fn invalid(error: impl std::fmt::Display) -> CodecError {
    CodecError::Invalid(error.to_string())
}

pub(crate) fn version(mqtt5: bool) -> MqttVersion {
    if mqtt5 {
        MqttVersion::V5
    } else {
        MqttVersion::V311
    }
}

/// A PUBLISH packet, including the complete length-prefixed MQTT 5 property block.
/// For MQTT 3.1.1, `properties` must be empty. On decoding, MQTT 5 properties
/// are re-encoded in canonical form; use `DecodedPacket::frame` for exact bytes.
#[derive(Clone, PartialEq, Eq, uniffi::Record)]
pub struct WirePublish {
    pub dup: bool,
    pub qos: u8,
    pub retain: bool,
    pub topic: String,
    pub packet_id: Option<u16>,
    pub payload: Vec<u8>,
    pub properties: Vec<u8>,
}

/// The first decoded packet. `frame` is the exact consumed input; bytes after
/// `consumed` belong to subsequent packets. Typed fields are exposed only for
/// PUBLISH; other packet bodies are currently available only in `frame`.
#[derive(Clone, PartialEq, Eq, uniffi::Record)]
pub struct DecodedPacket {
    /// MQTT control packet type, 1 through 15.
    pub packet_type: u8,
    /// Bytes consumed from the input.
    pub consumed: u32,
    /// Exact original encoded bytes for this packet.
    pub frame: Vec<u8>,
    /// Parsed fields if this is a PUBLISH.
    pub publish: Option<WirePublish>,
}

// Payloads, properties and exact frames can contain credentials or arbitrary
// application secrets. They remain accessible to the caller, but not Debug.
impl std::fmt::Debug for WirePublish {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WirePublish")
            .field("dup", &self.dup)
            .field("qos", &self.qos)
            .field("retain", &self.retain)
            .field("topic", &"[REDACTED]")
            .field("packet_id", &self.packet_id)
            .field("payload", &"[REDACTED]")
            .field("properties", &"[REDACTED]")
            .finish()
    }
}

impl std::fmt::Debug for DecodedPacket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DecodedPacket")
            .field("packet_type", &self.packet_type)
            .field("consumed", &self.consumed)
            .field("frame", &"[REDACTED]")
            .field("publish", &self.publish)
            .finish()
    }
}

/// Check a concrete PUBLISH topic name using the Rust codec's limits and rules.
#[uniffi::export]
pub fn codec_is_valid_topic_name(name: String) -> bool {
    topic::is_valid_topic_name(&name)
}

/// Check filter syntax using the Rust codec's limits and rules. This does not
/// separately classify or validate MQTT 5 shared-subscription group names.
#[uniffi::export]
pub fn codec_is_valid_filter(filter: String) -> bool {
    topic::is_valid_filter(&filter)
}

/// Match a filter and topic using the Rust codec. This function does not
/// validate either input or unwrap shared subscriptions; validate beforehand.
#[uniffi::export]
pub fn codec_topic_matches(filter: String, name: String) -> bool {
    topic::topic_matches(&filter, &name)
}

/// Encode a PUBLISH as a complete MQTT 3.1.1 or 5.0 frame.
/// QoS 0 requires no packet ID; QoS 1/2 require a nonzero ID. For MQTT 5,
/// `properties` must contain exactly one complete length-prefixed property
/// block (use `[0]` for none). This is a wire codec, not a complete semantic
/// validation of legal topic names, property placement, or negotiated state.
#[uniffi::export]
pub fn codec_encode_publish(packet: WirePublish, mqtt5: bool) -> Result<Vec<u8>, CodecError> {
    let qos = QoS::from_u8(packet.qos).ok_or_else(|| invalid("invalid PUBLISH QoS"))?;
    if (packet.qos == 0 && packet.packet_id.is_some())
        || (packet.qos != 0 && !matches!(packet.packet_id, Some(1..=u16::MAX)))
    {
        return Err(invalid(
            "packet ID must be absent for QoS 0 and nonzero for QoS 1/2",
        ));
    }
    let properties = if mqtt5 {
        let mut input = Bytes::from(packet.properties);
        let props = Properties::decode(&mut input).map_err(invalid)?;
        if !input.is_empty() {
            return Err(invalid("trailing bytes after PUBLISH property block"));
        }
        props
    } else {
        if !packet.properties.is_empty() {
            return Err(invalid("MQTT 3.1.1 has no PUBLISH property block"));
        }
        Properties::new()
    };
    let packet = Packet::Publish(PublishPacket {
        dup: packet.dup,
        qos,
        retain: packet.retain,
        topic: packet.topic,
        packet_id: packet.packet_id,
        payload: Bytes::from(packet.payload),
        properties,
    });
    Ok(packet.encode(version(mqtt5)).map_err(invalid)?.to_vec())
}

/// Decode one packet from the front of `input`. `None` means more bytes are
/// needed; no caller-owned buffer is modified. `max_packet_size` bounds the
/// first complete frame, not the input vector, returned copies, or allocations
/// made by the underlying decoder. Packet-body parsing follows the Rust codec
/// and is not a full MQTT conformance or security validator.
#[uniffi::export]
pub fn codec_decode_packet(
    input: Vec<u8>,
    mqtt5: bool,
    max_packet_size: u32,
) -> Result<Option<DecodedPacket>, CodecError> {
    decode_packet_ref(&input, mqtt5, max_packet_size)
}

/// Shared borrowed implementation. An incomplete frame needs only its fixed
/// header parsed; copying its partial body would make repeated polling costly.
pub(crate) fn decode_packet_ref(
    input: &[u8],
    mqtt5: bool,
    max_packet_size: u32,
) -> Result<Option<DecodedPacket>, CodecError> {
    if max_packet_size == 0 {
        return Err(invalid("max_packet_size must be nonzero"));
    }
    if input
        .first()
        .is_some_and(|b| b >> 4 == PacketType::Auth as u8)
        && !mqtt5
    {
        return Err(invalid("AUTH is not available in MQTT 3.1.1"));
    }
    // Only copy the first frame into the parser, not unrelated pipelined input.
    // An incomplete header is at most five bytes, and must still go through the
    // parser so invalid packet types and fixed-header flags are rejected.
    let prefix_len = if input.is_empty() {
        0
    } else if let Some((remaining, length_bytes)) = peek_varint(&input[1..]).map_err(invalid)? {
        let total = 1 + length_bytes + remaining as usize;
        if total > max_packet_size as usize {
            return Err(invalid(format!(
                "packet size {total} exceeds limit {max_packet_size}"
            )));
        }
        if input.len() < total {
            1 + length_bytes
        } else {
            total
        }
    } else {
        input.len()
    };
    let mut buffer = BytesMut::from(&input[..prefix_len]);
    let Some(packet) =
        Packet::decode_with_limit(&mut buffer, version(mqtt5), max_packet_size as usize)
            .map_err(invalid)?
    else {
        return Ok(None);
    };
    let consumed = prefix_len - buffer.len();
    let packet_type = input[0] >> 4;
    let publish = if let Packet::Publish(p) = packet {
        let mut properties = BytesMut::new();
        if mqtt5 {
            p.properties.encode(&mut properties).map_err(invalid)?;
        }
        Some(WirePublish {
            dup: p.dup,
            qos: p.qos.as_u8(),
            retain: p.retain,
            topic: p.topic,
            packet_id: p.packet_id,
            payload: p.payload.to_vec(),
            properties: properties.to_vec(),
        })
    } else {
        None
    };
    Ok(Some(DecodedPacket {
        packet_type,
        consumed: consumed as u32,
        frame: input[..consumed].to_vec(),
        publish,
    }))
}
