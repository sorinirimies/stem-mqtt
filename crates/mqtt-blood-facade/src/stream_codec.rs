//! Bounded incremental buffering around the existing first-frame codec.

use std::sync::{Arc, Mutex};

use crate::codec::{CodecError, DecodedPacket, decode_packet_ref, invalid};

/// Maximum number of unconsumed wire bytes one stream may logically retain.
const MAX_BUFFERED: u32 = 16 * 1024 * 1024;

/// Callback-free incremental first-frame buffer. Its limit counts unconsumed
/// wire bytes, not allocation capacity, temporary/FFI copies or results.
/// Methods serialize with a synchronous mutex and do not perform I/O.
#[derive(uniffi::Object)]
pub struct CodecStream {
    max_packet_size: u32,
    max_buffered: u32,
    buffer: Mutex<StreamBuffer>,
}

#[derive(Default)]
struct StreamBuffer {
    bytes: Vec<u8>,
    start: usize,
}

impl StreamBuffer {
    fn len(&self) -> usize {
        self.bytes.len() - self.start
    }

    fn compact_if_needed(&mut self) {
        // Once consumed data is at least half the allocation's live contents,
        // one move reclaims at least as many bytes as it copies. The minimum
        // threshold avoids memmoves for small fragments. Empty buffers reset
        // immediately in `next`.
        if self.start >= 4096 && self.start >= self.len() {
            self.bytes.copy_within(self.start.., 0);
            self.bytes.truncate(self.len());
            self.start = 0;
        }
    }
}

// MQTT frames can contain passwords, authentication data and payloads.
impl std::fmt::Debug for CodecStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CodecStream")
            .field("max_packet_size", &self.max_packet_size)
            .field("max_buffered", &self.max_buffered)
            .field("buffer", &"[REDACTED]")
            .finish()
    }
}

#[uniffi::export]
impl CodecStream {
    /// Both limits must be nonzero, the packet limit cannot exceed the buffer
    /// limit, and the buffer limit is capped at 16 MiB. No space is reserved
    /// up front. The packet limit counts its entire wire frame.
    #[uniffi::constructor]
    pub fn new(max_packet_size: u32, max_buffered: u32) -> Result<Arc<Self>, CodecError> {
        if max_packet_size == 0 || max_buffered < max_packet_size || max_buffered > MAX_BUFFERED {
            return Err(invalid("limits require 0 < packet <= buffered <= 16 MiB"));
        }
        Ok(Arc::new(Self {
            max_packet_size,
            max_buffered,
            buffer: Mutex::new(StreamBuffer::default()),
        }))
    }

    /// Append the entire chunk or reject it without changing buffered bytes.
    /// Returns the new buffered byte count. FFI has already copied the input
    /// before this limit is checked. This method does not parse the chunk.
    pub fn feed(&self, input: Vec<u8>) -> Result<u32, CodecError> {
        let mut buffer = self
            .buffer
            .lock()
            .map_err(|_| invalid("stream buffer lock poisoned"))?;
        let size = buffer
            .len()
            .checked_add(input.len())
            .ok_or_else(|| invalid("stream buffer size overflow"))?;
        if size > self.max_buffered as usize {
            return Err(invalid("stream buffer limit exceeded"));
        }
        buffer.compact_if_needed();
        buffer.bytes.try_reserve(input.len()).map_err(invalid)?;
        buffer.bytes.extend_from_slice(&input);
        Ok(size as u32)
    }

    /// Parse and consume the first complete frame, or return None for an
    /// incomplete frame. Parse errors leave every buffered byte unchanged;
    /// clear explicitly if recovery is desired. The caller supplies the
    /// negotiated version on every call; CONNECT carries its own version.
    /// This shares all validation limitations of `codec_decode_packet`.
    pub fn next(&self, mqtt5: bool) -> Result<Option<DecodedPacket>, CodecError> {
        let mut buffer = self
            .buffer
            .lock()
            .map_err(|_| invalid("stream buffer lock poisoned"))?;
        let Some(packet) =
            decode_packet_ref(&buffer.bytes[buffer.start..], mqtt5, self.max_packet_size)?
        else {
            return Ok(None);
        };
        buffer.start += packet.consumed as usize;
        if buffer.start == buffer.bytes.len() {
            buffer.bytes.clear();
            buffer.start = 0;
        }
        Ok(Some(packet))
    }

    /// Current unconsumed wire-byte count (not allocated or total memory).
    pub fn buffered_len(&self) -> Result<u32, CodecError> {
        let buffer = self
            .buffer
            .lock()
            .map_err(|_| invalid("stream buffer lock poisoned"))?;
        Ok(buffer.len() as u32)
    }

    /// Discard all buffered bytes and return their count. This does not
    /// securely erase memory or affect decoded values held by the caller.
    pub fn clear(&self) -> Result<u32, CodecError> {
        let mut buffer = self
            .buffer
            .lock()
            .map_err(|_| invalid("stream buffer lock poisoned"))?;
        let old_len = buffer.len() as u32;
        buffer.bytes.clear();
        buffer.start = 0;
        Ok(old_len)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn consuming_many_frames_advances_cursor_without_moving_tail() {
        let stream = CodecStream::new(8192, 8192).unwrap();
        let mut frames = Vec::new();
        for _ in 0..4096 {
            frames.extend_from_slice(&[0xc0, 0]);
        }
        stream.feed(frames).unwrap();
        let pointer = stream.buffer.lock().unwrap().bytes.as_ptr();
        for i in 1..=2048 {
            assert_eq!(stream.next(false).unwrap().unwrap().frame, [0xc0, 0]);
            let state = stream.buffer.lock().unwrap();
            assert_eq!(state.bytes.as_ptr(), pointer);
            assert_eq!(state.bytes.len(), 8192); // no per-frame tail memmove
            assert_eq!(state.start, 2 * i);
        }
        // Admission uses unconsumed length; the first append compacts in one
        // amortized move before appending, rather than at each `next`.
        assert_eq!(stream.feed(vec![0xd0, 0]).unwrap(), 4098);
        let state = stream.buffer.lock().unwrap();
        assert_eq!(state.start, 0);
        assert_eq!(state.bytes.len(), 4098);
        assert_eq!(&state.bytes[4096..], &[0xd0, 0]);
    }
}
