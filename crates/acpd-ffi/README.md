# `acpd-ffi` — Embedded Desktop C-ABI Bridge

Zero-IPC-hop C-ABI shared library (`acpd_ffi.dll` / `libacpd_ffi.dylib` / `libacpd_ffi.so`) embedding `acpd-core::runtime::AcpdEngine` directly inside `polyglot-client` Desktop (`dart:ffi`) — see [ADR 0003](../../docs/adr/0003-layered-runtime-architecture-and-turn-snapshots.md).

## Files & Responsibilities

- `src/lib.rs` — Owns the background Tokio runtime per `AcpdHandle`, JSON C-string boundary (`acpd_create_with_config`, `acpd_send_envelope`, `acpd_poll_event`, `acpd_set_event_callback`, `acpd_destroy`, `acpd_free_string`), and `engine.lagged` recovery notifications.

## Upstream / Downstream Map

- **Upstream callers:** `polyglot-client` Flutter Desktop FFI bindings (`app/lib/services/acpd_ffi_bridge.dart`).
- **Downstream callees:** `acpd-core` (`runtime::AcpdEngine`, `config`, `protocol::Envelope`, `providers::manifest`).
