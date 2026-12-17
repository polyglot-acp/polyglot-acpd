# `acpd-daemon` — Headless UDS / WebSocket / Cloud Worker Daemon

Thin transport binary wrapping `acpd-core::runtime::AcpdEngine` for headless deployments ([ADR 0003](../../docs/adr/0003-layered-runtime-architecture-and-turn-snapshots.md)):

- **AF_UNIX UDS server (`--socket`)**: Low-latency local IPC bridge for single-operator `polyglot-server` deployments.
- **Loopback WebSocket server (`--listen`)**: Fallback transport for environments without Unix domain sockets.
- **Outbound Cloud Worker mode (`--connect-ws` + Bearer token)**: Connects outbound from isolated container/MicroVM sandboxes to `polyglot-server` (`polyglot-server` ADR 0003 Track 2).

## Files & Responsibilities

- `src/main.rs` — CLI flag parsing, provider manifest loading, `AcpdEngine` initialization, and graceful `Ctrl+C` shutdown.
- `src/server.rs` — UDS NDJSON framing, inbound WebSocket framing, outbound Cloud Worker WebSocket client with reconnect/401 handling, and heartbeat keepalive.

## Upstream / Downstream Map

- **Upstream callers:** `polyglot-server` (Go Hub / Cloud Control Plane) or container supervisor launching `polyglot-acpd`.
- **Downstream callees:** `acpd-core` (`runtime::AcpdEngine`, `protocol::Envelope`, `providers::manifest`).
