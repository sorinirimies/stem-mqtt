//! Native pull-decision records; not yet exposed to UniFFI or Blood.

/// Queued mode rejects larger AUTH/CONNACK frames, even if a larger general
/// packet limit was configured. This permits conservative attempt reservations.
pub const MAX_FRAME_BYTES: usize = 132 * 1024;

/// Conservative logical reservation for wire buffers and decoded property
/// vector amplification. Excludes allocator overhead and transient copies.
pub fn frame_reservation() -> usize {
    MAX_FRAME_BYTES
        .saturating_mul(2 + 2 * std::mem::size_of::<crate::protocol::properties::Property>())
}

/// Which client-side enhanced-auth decision is requested.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Initial,
    Challenge,
    Verify,
}

/// One step of an isolated connection attempt. `data` preserves absence.
#[derive(Clone, PartialEq, Eq)]
pub struct Request {
    pub attempt_id: u64,
    pub phase: Phase,
    pub method: String,
    pub data: Option<Vec<u8>>,
}
crate::redacted_debug!(Request { attempt_id, phase, method } secret { data });

/// `accept = false` denies. Initial/challenge data is optional; verification
/// accepts no output data and must explicitly set `accept = true`.
#[derive(Clone, PartialEq, Eq)]
pub struct Response {
    pub accept: bool,
    pub data: Option<Vec<u8>>,
}
crate::redacted_debug!(Response { accept } secret { data });
