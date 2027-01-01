//! Test-only UniFFI boundary probe; this is not an MQTT client or broker.

uniffi::setup_scaffolding!();

/// A local representation of a delivered message, intentionally independent of
/// the remote UniFFI types in the real client component.
#[derive(Debug, PartialEq, Eq, uniffi::Record)]
pub struct ProbeMessage {
    pub topic: String,
    pub payload: Vec<u8>,
    pub qos: u8,
    pub retain: bool,
}

/// Errors used to check declared-error decoding at the boundary.
#[derive(Debug, PartialEq, Eq, uniffi::Error)]
#[uniffi(flat_error)]
pub enum ProbeError {
    InvalidTopic,
    InvalidQos,
}

impl std::fmt::Display for ProbeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidTopic => "invalid MQTT topic name",
            Self::InvalidQos => "invalid MQTT QoS",
        })
    }
}
impl std::error::Error for ProbeError {}

/// Validate using the real MQTT codec, construct the real client message and
/// return it. No network activity occurs and no callback traits cross the ABI.
#[uniffi::export]
pub fn roundtrip_message(input: ProbeMessage) -> Result<ProbeMessage, ProbeError> {
    if !mqtt_client::protocol::topic::is_valid_topic_name(&input.topic) {
        return Err(ProbeError::InvalidTopic);
    }
    let qos = mqtt_client::QoS::from_u8(input.qos).ok_or(ProbeError::InvalidQos)?;
    let message = mqtt_client::MqttMessage {
        topic: input.topic,
        payload: input.payload,
        qos,
        retain: input.retain,
    };
    Ok(ProbeMessage {
        topic: message.topic,
        payload: message.payload,
        qos: message.qos.as_u8(),
        retain: message.retain,
    })
}

/// Probe a Rust async entry point. The generated Blood wrapper blocks while
/// waiting for this future; this does not model callback dispatch.
#[uniffi::export]
pub async fn roundtrip_message_async(input: ProbeMessage) -> Result<ProbeMessage, ProbeError> {
    roundtrip_message(input)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(topic: &str, qos: u8, payload: Vec<u8>) -> ProbeMessage {
        ProbeMessage {
            topic: topic.into(),
            payload,
            qos,
            retain: true,
        }
    }

    #[test]
    fn valid_binary_messages_and_all_qos_values_roundtrip() {
        for qos in 0..=2 {
            let input = message("sensor/é", qos, vec![0, 128, 255]);
            assert_eq!(
                roundtrip_message(input),
                Ok(message("sensor/é", qos, vec![0, 128, 255]))
            );
        }
        assert_eq!(
            roundtrip_message(message("a", 0, vec![])),
            Ok(message("a", 0, vec![]))
        );
    }

    #[test]
    fn invalid_topic_and_qos_are_distinct_errors() {
        assert_eq!(
            roundtrip_message(message("a/+", 0, vec![])),
            Err(ProbeError::InvalidTopic)
        );
        assert_eq!(
            roundtrip_message(message("", 0, vec![])),
            Err(ProbeError::InvalidTopic)
        );
        assert_eq!(
            roundtrip_message(message("a", 3, vec![])),
            Err(ProbeError::InvalidQos)
        );
    }
}
