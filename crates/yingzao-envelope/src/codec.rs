use crate::types::{
    Envelope, EnvelopeError, EnvelopeHeader, DEFAULT_MAX_FRAME_BYTES, FRAME_U32_BYTES,
    MAX_HEADER_BYTES,
};

/// Stateless encoder and single-frame decoder for the `v2.1` binary envelope
/// wire format:
///
/// `[u32 BE frame_remaining_len][u32 BE header_len][UTF-8 JSON header][raw body]`
///
/// Where `frame_remaining_len == 4 + header_len + body.len()`.
#[derive(Debug, Clone, Copy)]
pub struct EnvelopeCodec {
    pub max_frame_bytes: usize,
    pub max_header_bytes: usize,
}

impl Default for EnvelopeCodec {
    fn default() -> Self {
        Self {
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            max_header_bytes: MAX_HEADER_BYTES,
        }
    }
}

impl EnvelopeCodec {
    pub const fn new(max_frame_bytes: usize, max_header_bytes: usize) -> Self {
        Self {
            max_frame_bytes,
            max_header_bytes,
        }
    }

    /// Encodes `envelope` into wire bytes, enforcing header and total frame
    /// size limits before transmission.
    pub fn encode(&self, envelope: &Envelope) -> Result<Vec<u8>, EnvelopeError> {
        envelope.header.validate()?;
        let header_bytes = serde_json::to_vec(&envelope.header)
            .map_err(|e| EnvelopeError::Format(format!("failed to serialize header: {e}")))?;

        self.check_limits(header_bytes.len(), envelope.body.len())?;

        let remaining_len = FRAME_U32_BYTES + header_bytes.len() + envelope.body.len();
        let remaining_u32 = u32::try_from(remaining_len)
            .map_err(|_| EnvelopeError::Format("frame_remaining_len overflows u32".to_string()))?;
        let header_u32 = u32::try_from(header_bytes.len())
            .map_err(|_| EnvelopeError::Format("header_len overflows u32".to_string()))?;

        let mut out = Vec::with_capacity(FRAME_U32_BYTES + remaining_len);
        out.extend_from_slice(&remaining_u32.to_be_bytes());
        out.extend_from_slice(&header_u32.to_be_bytes());
        out.extend_from_slice(&header_bytes);
        out.extend_from_slice(&envelope.body);
        Ok(out)
    }

    /// Decodes exactly one complete wire frame, rejecting truncated or trailing
    /// bytes.
    pub fn decode_single_frame(&self, frame_bytes: &[u8]) -> Result<Envelope, EnvelopeError> {
        if frame_bytes.len() < FRAME_U32_BYTES * 2 {
            return Err(EnvelopeError::Format(format!(
                "frame too short: {} bytes",
                frame_bytes.len()
            )));
        }
        if frame_bytes.len() > self.max_frame_bytes {
            return Err(EnvelopeError::TooLarge {
                actual_bytes: frame_bytes.len(),
                max_bytes: self.max_frame_bytes,
                message: "incoming frame exceeds max_frame_bytes".to_string(),
            });
        }
        let remaining_len = u32::from_be_bytes([
            frame_bytes[0],
            frame_bytes[1],
            frame_bytes[2],
            frame_bytes[3],
        ]) as usize;
        let expected_total = FRAME_U32_BYTES.saturating_add(remaining_len);
        if expected_total != frame_bytes.len() {
            return Err(EnvelopeError::Format(format!(
                "frame length mismatch: declared {expected_total} bytes, got {}",
                frame_bytes.len()
            )));
        }
        decode_frame_payload(&frame_bytes[FRAME_U32_BYTES..], self.max_header_bytes)
    }

    fn check_limits(&self, header_len: usize, body_len: usize) -> Result<(), EnvelopeError> {
        if header_len == 0 {
            return Err(EnvelopeError::Format(
                "encoded JSON header cannot be empty".to_string(),
            ));
        }
        if header_len > self.max_header_bytes {
            return Err(EnvelopeError::TooLarge {
                actual_bytes: header_len,
                max_bytes: self.max_header_bytes,
                message: "envelope header exceeds max_header_bytes".to_string(),
            });
        }
        let total_bytes = FRAME_U32_BYTES
            .saturating_mul(2)
            .saturating_add(header_len)
            .saturating_add(body_len);
        if total_bytes > self.max_frame_bytes {
            return Err(EnvelopeError::TooLarge {
                actual_bytes: total_bytes,
                max_bytes: self.max_frame_bytes,
                message: "envelope frame exceeds unified max_frame_bytes".to_string(),
            });
        }
        Ok(())
    }
}

/// Stateful streaming decoder for byte-oriented transports (stdio pipes, UDS,
/// TCP, or chunked FFI callbacks).
///
/// Validates both `frame_remaining_len` and `header_len` as soon as the first
/// 8 bytes arrive, compacts unread bytes lazily in O(1) amortized time, and
/// permanently poisons itself on any framing or protocol violation.
#[derive(Debug)]
pub struct EnvelopeFrameDecoder {
    max_frame_bytes: usize,
    max_header_bytes: usize,
    buffer: Vec<u8>,
    read_offset: usize,
    poisoned: bool,
}

impl Default for EnvelopeFrameDecoder {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_FRAME_BYTES, MAX_HEADER_BYTES)
    }
}

impl EnvelopeFrameDecoder {
    pub fn new(max_frame_bytes: usize, max_header_bytes: usize) -> Self {
        Self {
            max_frame_bytes,
            max_header_bytes,
            buffer: Vec::new(),
            read_offset: 0,
            poisoned: false,
        }
    }

    pub const fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    pub fn buffered_bytes(&self) -> usize {
        self.buffer.len().saturating_sub(self.read_offset)
    }

    pub fn add_chunk(&mut self, chunk: &[u8]) -> Result<Vec<Envelope>, EnvelopeError> {
        if self.poisoned {
            return Err(EnvelopeError::Format(
                "decoder is poisoned after a prior framing error; reset connection".to_string(),
            ));
        }
        if chunk.is_empty() {
            return Ok(Vec::new());
        }

        self.buffer.extend_from_slice(chunk);
        let mut results = Vec::new();

        loop {
            let available = self.buffer.len() - self.read_offset;
            if available < FRAME_U32_BYTES {
                break;
            }
            let slice = &self.buffer[self.read_offset..];
            let remaining_len = u32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]) as usize;
            if remaining_len < FRAME_U32_BYTES {
                self.poison();
                return Err(EnvelopeError::Format(format!(
                    "invalid frame_remaining_len: {remaining_len} (< 4)"
                )));
            }
            let total_len = FRAME_U32_BYTES.saturating_add(remaining_len);
            if total_len > self.max_frame_bytes {
                self.poison();
                return Err(EnvelopeError::TooLarge {
                    actual_bytes: total_len,
                    max_bytes: self.max_frame_bytes,
                    message: "incoming stream frame exceeds max_frame_bytes".to_string(),
                });
            }

            if available >= FRAME_U32_BYTES * 2 {
                let header_len =
                    u32::from_be_bytes([slice[4], slice[5], slice[6], slice[7]]) as usize;
                if let Err(err) =
                    validate_header_length(header_len, remaining_len, self.max_header_bytes)
                {
                    self.poison();
                    return Err(err);
                }
            }

            if available < total_len {
                break;
            }

            match decode_frame_payload(
                &slice[FRAME_U32_BYTES..total_len],
                self.max_header_bytes,
            ) {
                Ok(env) => {
                    results.push(env);
                    self.read_offset += total_len;
                }
                Err(err) => {
                    self.poison();
                    return Err(err);
                }
            }
        }

        self.compact_if_needed();
        Ok(results)
    }

    fn poison(&mut self) {
        self.poisoned = true;
        self.buffer.clear();
        self.buffer.shrink_to_fit();
        self.read_offset = 0;
    }

    fn compact_if_needed(&mut self) {
        if self.read_offset == self.buffer.len() {
            self.buffer.clear();
            self.read_offset = 0;
            if self.buffer.capacity() > 65_536 {
                self.buffer.shrink_to_fit();
            }
        } else if self.read_offset >= 4096 && self.read_offset * 2 >= self.buffer.len() {
            let unread = self.buffer.len() - self.read_offset;
            self.buffer.copy_within(self.read_offset.., 0);
            self.buffer.truncate(unread);
            self.read_offset = 0;
        }
    }
}

fn validate_header_length(
    header_len: usize,
    remaining_len: usize,
    max_header_bytes: usize,
) -> Result<(), EnvelopeError> {
    let max_allowed_in_frame = remaining_len - FRAME_U32_BYTES;
    if header_len == 0 {
        return Err(EnvelopeError::Format("header_len must be > 0".to_string()));
    }
    if header_len > max_header_bytes {
        return Err(EnvelopeError::TooLarge {
            actual_bytes: header_len,
            max_bytes: max_header_bytes,
            message: "incoming header_len exceeds max_header_bytes".to_string(),
        });
    }
    if header_len > max_allowed_in_frame {
        return Err(EnvelopeError::Format(format!(
            "header_len ({header_len}) exceeds frame payload ({max_allowed_in_frame})"
        )));
    }
    Ok(())
}

fn decode_frame_payload(
    payload: &[u8],
    max_header_bytes: usize,
) -> Result<Envelope, EnvelopeError> {
    if payload.len() < FRAME_U32_BYTES {
        return Err(EnvelopeError::Format(format!(
            "invalid frame_remaining_len: {} (< 4)",
            payload.len()
        )));
    }
    let header_len = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]) as usize;
    validate_header_length(header_len, payload.len(), max_header_bytes)?;

    let header_slice = &payload[FRAME_U32_BYTES..FRAME_U32_BYTES + header_len];
    let header_str = std::str::from_utf8(header_slice)
        .map_err(|e| EnvelopeError::Format(format!("invalid UTF-8 in envelope header: {e}")))?;

    let header: EnvelopeHeader = serde_json::from_str(header_str)
        .map_err(|e| EnvelopeError::Format(format!("malformed JSON header: {e}")))?;
    header.validate()?;

    let body = payload[FRAME_U32_BYTES + header_len..].to_vec();
    Ok(Envelope::new(header, body))
}
