//! Typed representation of the MQTT 5 property block supported by mqtt-proto.
//!
//! This mirrors wire parsing, not packet-specific semantic validation. Keep
//! ordered duplicates intact; applications must validate their context.

use crate::codec::CodecError;
use bytes::{Bytes, BytesMut};
use mqtt_client::protocol::properties::{Properties, Property};

/// One MQTT 5 property supported by the Rust codec. Duplicate entries and
/// insertion order are preserved. `AuthenticationData { value: vec![] }`
/// is present-empty; omit the variant to omit the property.
#[derive(Clone, PartialEq, Eq, uniffi::Enum)]
pub enum WireProperty {
    PayloadFormatIndicator { value: u8 },
    MessageExpiryInterval { value: u32 },
    ContentType { value: String },
    ResponseTopic { value: String },
    CorrelationData { value: Vec<u8> },
    SubscriptionIdentifier { value: u32 },
    SessionExpiryInterval { value: u32 },
    AssignedClientIdentifier { value: String },
    ServerKeepAlive { value: u16 },
    AuthenticationMethod { value: String },
    AuthenticationData { value: Vec<u8> },
    RequestProblemInformation { value: u8 },
    WillDelayInterval { value: u32 },
    RequestResponseInformation { value: u8 },
    ResponseInformation { value: String },
    ServerReference { value: String },
    ReasonString { value: String },
    ReceiveMaximum { value: u16 },
    TopicAliasMaximum { value: u16 },
    TopicAlias { value: u16 },
    MaximumQos { value: u8 },
    RetainAvailable { value: u8 },
    UserProperty { name: String, value: String },
    MaximumPacketSize { value: u32 },
    WildcardSubscriptionAvailable { value: u8 },
    SubscriptionIdentifierAvailable { value: u8 },
    SharedSubscriptionAvailable { value: u8 },
}

// Properties may contain credentials, authentication transcripts and
// arbitrary user metadata; never dump payloads into logs through Debug.
impl std::fmt::Debug for WireProperty {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WireProperty([REDACTED])")
    }
}

impl From<WireProperty> for Property {
    fn from(property: WireProperty) -> Self {
        match property {
            WireProperty::PayloadFormatIndicator { value } => Self::PayloadFormatIndicator(value),
            WireProperty::MessageExpiryInterval { value } => Self::MessageExpiryInterval(value),
            WireProperty::ContentType { value } => Self::ContentType(value),
            WireProperty::ResponseTopic { value } => Self::ResponseTopic(value),
            WireProperty::CorrelationData { value } => Self::CorrelationData(Bytes::from(value)),
            WireProperty::SubscriptionIdentifier { value } => Self::SubscriptionIdentifier(value),
            WireProperty::SessionExpiryInterval { value } => Self::SessionExpiryInterval(value),
            WireProperty::AssignedClientIdentifier { value } => {
                Self::AssignedClientIdentifier(value)
            }
            WireProperty::ServerKeepAlive { value } => Self::ServerKeepAlive(value),
            WireProperty::AuthenticationMethod { value } => Self::AuthenticationMethod(value),
            WireProperty::AuthenticationData { value } => {
                Self::AuthenticationData(Bytes::from(value))
            }
            WireProperty::RequestProblemInformation { value } => {
                Self::RequestProblemInformation(value)
            }
            WireProperty::WillDelayInterval { value } => Self::WillDelayInterval(value),
            WireProperty::RequestResponseInformation { value } => {
                Self::RequestResponseInformation(value)
            }
            WireProperty::ResponseInformation { value } => Self::ResponseInformation(value),
            WireProperty::ServerReference { value } => Self::ServerReference(value),
            WireProperty::ReasonString { value } => Self::ReasonString(value),
            WireProperty::ReceiveMaximum { value } => Self::ReceiveMaximum(value),
            WireProperty::TopicAliasMaximum { value } => Self::TopicAliasMaximum(value),
            WireProperty::TopicAlias { value } => Self::TopicAlias(value),
            WireProperty::MaximumQos { value } => Self::MaximumQos(value),
            WireProperty::RetainAvailable { value } => Self::RetainAvailable(value),
            WireProperty::UserProperty { name, value } => Self::UserProperty((name, value)),
            WireProperty::MaximumPacketSize { value } => Self::MaximumPacketSize(value),
            WireProperty::WildcardSubscriptionAvailable { value } => {
                Self::WildcardSubscriptionAvailable(value)
            }
            WireProperty::SubscriptionIdentifierAvailable { value } => {
                Self::SubscriptionIdentifierAvailable(value)
            }
            WireProperty::SharedSubscriptionAvailable { value } => {
                Self::SharedSubscriptionAvailable(value)
            }
        }
    }
}

impl From<Property> for WireProperty {
    fn from(property: Property) -> Self {
        match property {
            Property::PayloadFormatIndicator(value) => Self::PayloadFormatIndicator { value },
            Property::MessageExpiryInterval(value) => Self::MessageExpiryInterval { value },
            Property::ContentType(value) => Self::ContentType { value },
            Property::ResponseTopic(value) => Self::ResponseTopic { value },
            Property::CorrelationData(value) => Self::CorrelationData {
                value: value.to_vec(),
            },
            Property::SubscriptionIdentifier(value) => Self::SubscriptionIdentifier { value },
            Property::SessionExpiryInterval(value) => Self::SessionExpiryInterval { value },
            Property::AssignedClientIdentifier(value) => Self::AssignedClientIdentifier { value },
            Property::ServerKeepAlive(value) => Self::ServerKeepAlive { value },
            Property::AuthenticationMethod(value) => Self::AuthenticationMethod { value },
            Property::AuthenticationData(value) => Self::AuthenticationData {
                value: value.to_vec(),
            },
            Property::RequestProblemInformation(value) => Self::RequestProblemInformation { value },
            Property::WillDelayInterval(value) => Self::WillDelayInterval { value },
            Property::RequestResponseInformation(value) => {
                Self::RequestResponseInformation { value }
            }
            Property::ResponseInformation(value) => Self::ResponseInformation { value },
            Property::ServerReference(value) => Self::ServerReference { value },
            Property::ReasonString(value) => Self::ReasonString { value },
            Property::ReceiveMaximum(value) => Self::ReceiveMaximum { value },
            Property::TopicAliasMaximum(value) => Self::TopicAliasMaximum { value },
            Property::TopicAlias(value) => Self::TopicAlias { value },
            Property::MaximumQos(value) => Self::MaximumQos { value },
            Property::RetainAvailable(value) => Self::RetainAvailable { value },
            Property::UserProperty((name, value)) => Self::UserProperty { name, value },
            Property::MaximumPacketSize(value) => Self::MaximumPacketSize { value },
            Property::WildcardSubscriptionAvailable(value) => {
                Self::WildcardSubscriptionAvailable { value }
            }
            Property::SubscriptionIdentifierAvailable(value) => {
                Self::SubscriptionIdentifierAvailable { value }
            }
            Property::SharedSubscriptionAvailable(value) => {
                Self::SharedSubscriptionAvailable { value }
            }
        }
    }
}

/// Encode one complete length-prefixed MQTT 5 property block. This does not
/// validate allowed properties, multiplicity, authentication, or values for
/// any particular packet. The underlying wire encoder rejects overlong
/// strings/binary data, NUL strings and out-of-range variable integers.
#[uniffi::export]
pub fn codec_encode_properties(properties: Vec<WireProperty>) -> Result<Vec<u8>, CodecError> {
    let properties = Properties(properties.into_iter().map(Into::into).collect());
    let mut output = BytesMut::new();
    properties
        .encode(&mut output)
        .map_err(|e| CodecError::Invalid(e.to_string()))?;
    Ok(output.to_vec())
}

/// Decode exactly one length-prefixed MQTT 5 property block, rejecting
/// truncation, unknown identifiers and trailing bytes. This does not validate
/// packet-specific rules or authentication. The input and decoded values may
/// have already been copied at the FFI boundary; this is not a memory budget.
#[uniffi::export]
pub fn codec_decode_properties(input: Vec<u8>) -> Result<Vec<WireProperty>, CodecError> {
    let mut buffer = Bytes::from(input);
    let properties =
        Properties::decode(&mut buffer).map_err(|e| CodecError::Invalid(e.to_string()))?;
    if !buffer.is_empty() {
        return Err(CodecError::Invalid(
            "trailing bytes after property block".into(),
        ));
    }
    Ok(properties.0.into_iter().map(Into::into).collect())
}
