//! Native pull-decision records; not yet exposed to UniFFI or Blood.

/// One enhanced-authentication round, correlated by a non-reused attempt ID.
#[derive(Clone, PartialEq, Eq)]
pub struct Request {
    pub attempt_id: u64,
    pub client_id: String,
    pub method: String,
    pub round: u32,
    pub data: Option<Vec<u8>>,
}
mqtt_client::redacted_debug!(Request { attempt_id, client_id, method, round } secret { data });
