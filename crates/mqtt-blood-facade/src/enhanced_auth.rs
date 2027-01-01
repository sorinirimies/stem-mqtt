//! Experimental pull-style enhanced-authentication records.

/// The client decision needed for a single enhanced-auth attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum ClientAuthPhase {
    Initial,
    Challenge,
    Verify,
}

/// A client-side request. Attempt IDs are unique only within this client.
#[derive(Clone, uniffi::Record)]
pub struct ClientAuthRequest {
    pub id: u64,
    pub attempt_id: u64,
    pub phase: ClientAuthPhase,
    pub method: String,
    /// `None` means omitted; `Some(empty)` means present and empty.
    pub data: Option<Vec<u8>>,
}
mqtt_client::redacted_debug!(ClientAuthRequest { id, attempt_id, phase, method } secret { data });

/// A broker-side round. Attempt IDs are non-reused within this loaded broker
/// library, but are predictable and are not an authentication token.
#[derive(Clone, uniffi::Record)]
pub struct BrokerAuthRequest {
    pub id: u64,
    pub attempt_id: u64,
    pub client_id: String,
    pub method: String,
    pub round: u32,
    /// `None` means omitted; `Some(empty)` means present and empty.
    pub data: Option<Vec<u8>>,
}
mqtt_client::redacted_debug!(BrokerAuthRequest { id, attempt_id, client_id, method, round } secret { data });

/// The broker's decision for a round.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum BrokerAuthOutcome {
    Continue,
    Success,
    Failure,
}
