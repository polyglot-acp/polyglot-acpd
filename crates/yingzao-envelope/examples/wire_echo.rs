use std::io::{self, Read, Write};

use yingzao_envelope::{EnvelopeCodec, EnvelopeFrameDecoder};

/// Minimal stdio binary round-trip probe used to verify bit-for-bit Rust <-> Dart
/// wire interoperability. Reads framed `v2.1` envelopes from stdin, validates
/// and decodes each frame, and re-encodes them to stdout.
fn main() -> io::Result<()> {
    let mut stdin = io::stdin().lock();
    let mut stdout = io::stdout().lock();
    let mut input = Vec::new();
    stdin.read_to_end(&mut input)?;

    let codec = EnvelopeCodec::default();
    let mut decoder = EnvelopeFrameDecoder::default();
    let envelopes = decoder
        .add_chunk(&input)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    if decoder.buffered_bytes() != 0 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("trailing {} undecoded bytes", decoder.buffered_bytes()),
        ));
    }

    for env in &envelopes {
        let encoded = codec
            .encode(env)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        stdout.write_all(&encoded)?;
    }
    stdout.flush()
}
