# polyglot-acpd

The **single ACP Source of Truth (SoT)** for the Polyglot ecosystem:

1. **Static Specs & Fixtures (`spec/`):** Language-agnostic JSON Schemas, declarative provider manifests (`providers/*.yaml`), and golden NDJSON conformance fixtures consumed by Dart (`polyglot-client`), Go (`polyglot-server`), Rust (`polyglot-acpd`), and TypeScript (Web client).
2. **Stateless-Disk Rust ACP Runtime (`crates/`):** One high-performance, zero-database Rust core (`acpd-core`) owning ACP NDJSON transport, declarative provider adaptation, deterministic session reduction, 16 ms delta coalescing, in-memory `fromSeq` / `clientMessageId` sync primitives, 3-tier cold resume (`session.hydrate`), prompt queuing, single-winner approval routing, and subprocess/Job-Object hygiene — exposed through **two thin bindings**:
   - **FFI mode (`acpd-ffi`):** Direct zero-IPC-hop embedding into [`polyglot-client`](https://github.com/polyglot-acp/polyglot-client) Desktop (Windows / macOS).
   - **Daemon mode (`acpd-daemon`):** Headless cross-platform `AF_UNIX` UDS / loopback WS sidecar backend bridged to [`polyglot-server`](https://github.com/polyglot-acp/polyglot-server) (Go) over **Polyglot Node/Hub Protocol v1**.

> **Storage boundary:** `acpd-core` is purely an in-memory ACP compute and protocol engine with no embedded SQLite dependency. Durable session history, full-text search, and multi-device sync storage live cleanly in each Control Plane / Host (`polyglot-client` local SQLite on Desktop, or pluggable SQLite / PostgreSQL behind `polyglot-server` for self-hosted & cloud deployments).
>
> See [docs/architecture.md](docs/architecture.md) and [`polyglot-client` ADR 0005](https://github.com/polyglot-acp/polyglot-client/blob/main/docs/adr/0005-polyglot-server-and-rust-acpd.md).

## Repository Layout

```text
polyglot-acpd/
├── spec/
│   ├── acp-extensions.schema.json    # Standard ACP + Polyglot RPC/_meta extensions
│   ├── hub-protocol-v1.schema.json   # Normalized Node/Hub Protocol v1 (top contract)
│   ├── providers/                    # Declarative presets (antigravity.yaml, codex.yaml, grok.yaml)
│   └── fixtures/                     # Golden NDJSON streams & expected snapshots
├── crates/
│   ├── acpd-core/                    # Pure stateless-disk Rust ACP & session state-machine runtime
│   ├── acpd-ffi/                     # C-ABI FFI shared library for Desktop (0 IPC hop)
│   └── acpd-daemon/                  # Standalone AF_UNIX UDS / WS headless binary for polyglot-server
└── docs/
    └── architecture.md
```

## Milestones

- [x] **Phase 0 — Static Specs & Fixtures:** Finalized `hub-protocol-v1.schema.json`, `acp-extensions.schema.json`, `providers/*.yaml` (`antigravity`, `codex`, `grok`), and golden conformance fixtures.
- [x] **Phase 1 — Rust `acpd-core` + Daemon Mode (`UDS/WS`):** Implemented ACP NDJSON transport, declarative provider loader, deterministic reducer passing 100% of golden fixtures, 16 ms coalescer, in-memory sync ring (`fromSeq` + `clientMessageId`), 3-tier resume, process-tree hygiene, and `--exit-on-stdin-eof` watchdog.
- [x] **Phase 2 — Stateless-Disk Unification & Desktop FFI Cutover (`acpd-ffi`):** Decoupled storage from `acpd-core` (zero SQLite), added pure-protocol `session.hydrate` / `mcpServers` / `ContentBlock[]` / queue / fork / provider-switch / probe & auth RPCs, and unified `polyglot-client` Desktop onto Hub Protocol v1 over `acpd-ffi`.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
