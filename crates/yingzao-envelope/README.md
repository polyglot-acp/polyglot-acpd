# yingzao-envelope

Zero-baggage Rust implementation of the **Polyglot Yingzao `v2.1`** binary-framed envelope protocol, wire-compatible with Dart `polyglot-core` (JSON header semantic equivalence + exact byte-for-byte raw binary body fidelity).

## Wire Format

```text
[u32 BE frame_remaining_len][u32 BE header_len][UTF-8 JSON header][raw body bytes]
```

- `frame_remaining_len == 4 + header_len + body.len()`
- Top-level header MUST be a JSON object with known `v1` keys only; enum fields (`kind`, `terminal`, `hook_kind`) MUST be JSON strings.
- Zero base64 for binary payloads (`resume_blob` and command/event bodies live strictly in `raw body bytes`).
- All wire integers strictly `<= 2^53 - 1` (`9007199254740991`).
- Unified `1 MiB` frame cap (`DEFAULT_MAX_FRAME_BYTES`) and `64 KiB` JSON header cap (`MAX_HEADER_BYTES`), enforced before encoding and after the first 8 prefix bytes on decode.
- Poison-on-error streaming decoder (`EnvelopeFrameDecoder`) with amortized O(1) buffering.
