//! Polyglot Yingzao `v2.1` binary-framed envelope codec.

pub mod codec;
pub mod types;

pub use codec::{EnvelopeCodec, EnvelopeFrameDecoder};
pub use types::{
    Envelope, EnvelopeError, EnvelopeHeader, EnvelopeKind, HookKind, TerminalStatus,
    DEFAULT_MAX_FRAME_BYTES, ENVELOPE_PROTOCOL_VERSION, FRAME_U32_BYTES, MAX_HEADER_BYTES,
    MAX_SAFE_JS_INT,
};
