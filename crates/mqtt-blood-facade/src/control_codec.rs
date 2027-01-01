//! Typed control packet families, with the same parser semantics as mqtt-proto.

use bytes::BytesMut;
use mqtt_client::protocol::{
    ack::SimpleAck,
    packet::{AuthPacket, DisconnectPacket, Packet},
    properties::Properties,
};

use crate::{
    WireProperty,
    codec::{CodecError, codec_decode_packet, invalid, version},
};

/// PUBACK/PUBREC/PUBREL/PUBCOMP fields. In MQTT 3.1.1 the reason must be
/// zero and properties empty when encoding. The encoder requires a nonzero ID.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct WireAck {
    pub packet_id: u16,
    pub reason_code: u8,
    pub properties: Vec<WireProperty>,
}

/// DISCONNECT/AUTH fields. MQTT 3.1.1 DISCONNECT requires a zero reason and
/// empty properties; AUTH is only available in MQTT 5.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct WireReason {
    pub reason_code: u8,
    pub properties: Vec<WireProperty>,
}

/// Supported packet families. This does not imply semantic or state validation.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Enum)]
pub enum WireControl {
    PubAck { ack: WireAck },
    PubRec { ack: WireAck },
    PubRel { ack: WireAck },
    PubComp { ack: WireAck },
    PingReq,
    PingResp,
    Disconnect { reason: WireReason },
    Auth { reason: WireReason },
}

/// A typed first control packet and its exact original frame. Any subsequent
/// input is unconsumed. Frame bytes may contain secrets and are debug-redacted.
#[derive(Clone, PartialEq, Eq, uniffi::Record)]
pub struct DecodedControl {
    pub consumed: u32,
    pub frame: Vec<u8>,
    pub control: WireControl,
}

impl std::fmt::Debug for DecodedControl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DecodedControl")
            .field("consumed", &self.consumed)
            .field("frame", &"[REDACTED]")
            .field("control", &self.control)
            .finish()
    }
}

fn encode_ack(ack: WireAck, mqtt5: bool) -> Result<SimpleAck, CodecError> {
    if ack.packet_id == 0 {
        return Err(invalid("packet ID must be nonzero"));
    }
    if !mqtt5 && (ack.reason_code != 0 || !ack.properties.is_empty()) {
        return Err(invalid(
            "MQTT 3.1.1 acknowledgements have no reason code or properties",
        ));
    }
    Ok(SimpleAck {
        packet_id: ack.packet_id,
        reason_code: ack.reason_code,
        properties: Properties(ack.properties.into_iter().map(Into::into).collect()),
    })
}

fn decode_ack(ack: SimpleAck) -> WireAck {
    WireAck {
        packet_id: ack.packet_id,
        reason_code: ack.reason_code,
        properties: ack.properties.0.into_iter().map(Into::into).collect(),
    }
}

fn decode_reason(reason_code: u8, properties: Properties) -> WireReason {
    WireReason {
        reason_code,
        properties: properties.0.into_iter().map(Into::into).collect(),
    }
}

/// Encode a complete supported packet. This checks version/ID and wire field
/// representation, not packet-specific reasons, property rules or state.
#[uniffi::export]
pub fn codec_encode_control(control: WireControl, mqtt5: bool) -> Result<Vec<u8>, CodecError> {
    let packet = match control {
        WireControl::PubAck { ack } => Packet::PubAck(encode_ack(ack, mqtt5)?),
        WireControl::PubRec { ack } => Packet::PubRec(encode_ack(ack, mqtt5)?),
        WireControl::PubRel { ack } => Packet::PubRel(encode_ack(ack, mqtt5)?),
        WireControl::PubComp { ack } => Packet::PubComp(encode_ack(ack, mqtt5)?),
        WireControl::PingReq => Packet::PingReq,
        WireControl::PingResp => Packet::PingResp,
        WireControl::Disconnect { reason } => {
            if !mqtt5 && (reason.reason_code != 0 || !reason.properties.is_empty()) {
                return Err(invalid(
                    "MQTT 3.1.1 DISCONNECT has no reason code or properties",
                ));
            }
            Packet::Disconnect(DisconnectPacket {
                reason_code: reason.reason_code,
                properties: Properties(reason.properties.into_iter().map(Into::into).collect()),
            })
        }
        WireControl::Auth { reason } => {
            if !mqtt5 {
                return Err(invalid("AUTH is not available in MQTT 3.1.1"));
            }
            Packet::Auth(AuthPacket {
                reason_code: reason.reason_code,
                properties: Properties(reason.properties.into_iter().map(Into::into).collect()),
            })
        }
    };
    Ok(packet.encode(version(mqtt5)).map_err(invalid)?.to_vec())
}

/// Decode one supported control family. `None` means incomplete; an unrelated
/// complete packet is an error. Frame limits and parsing semantics match
/// `codec_decode_packet`: in particular this is not strict MQTT validation.
/// The underlying parser may accept extraneous packet body bytes or zero IDs;
/// retain `frame` for exact bytes and enforce all required protocol rules.
#[uniffi::export]
pub fn codec_decode_control(
    input: Vec<u8>,
    mqtt5: bool,
    max_packet_size: u32,
) -> Result<Option<DecodedControl>, CodecError> {
    let Some(decoded) = codec_decode_packet(input, mqtt5, max_packet_size)? else {
        return Ok(None);
    };
    let mut buffer = BytesMut::from(decoded.frame.as_slice());
    let packet = Packet::decode_with_limit(&mut buffer, version(mqtt5), max_packet_size as usize)
        .map_err(invalid)?
        .ok_or_else(|| invalid("decoded frame unexpectedly incomplete"))?;
    let control = match packet {
        Packet::PubAck(ack) => WireControl::PubAck {
            ack: decode_ack(ack),
        },
        Packet::PubRec(ack) => WireControl::PubRec {
            ack: decode_ack(ack),
        },
        Packet::PubRel(ack) => WireControl::PubRel {
            ack: decode_ack(ack),
        },
        Packet::PubComp(ack) => WireControl::PubComp {
            ack: decode_ack(ack),
        },
        Packet::PingReq => WireControl::PingReq,
        Packet::PingResp => WireControl::PingResp,
        Packet::Disconnect(reason) => WireControl::Disconnect {
            reason: decode_reason(reason.reason_code, reason.properties),
        },
        Packet::Auth(reason) => WireControl::Auth {
            reason: decode_reason(reason.reason_code, reason.properties),
        },
        _ => return Err(invalid("packet is not a supported typed control family")),
    };
    Ok(Some(DecodedControl {
        consumed: decoded.consumed,
        frame: decoded.frame,
        control,
    }))
}
