# polyglot-acpd

The **single ACP Source of Truth (SoT)** for the Polyglot ecosystem:

1. **Static Specs & Codegen (`spec/`):** Language-agnostic JSON Schemas, declarative provider manifests (`providers/*.yaml`), golden NDJSON conformance fixtures, and schema/model codegen consumed by Dart (`polyglot-client`), Go (`polyglot-server`), Rust (`polyglot-acpd`), and TypeScript (Web client).
2. **Dynamic Rust ACP Engine (`crates/`):** One high-performance, low-memory Rust core (`acpd-core`) owning ACP transport, provider adapters, 3-tier cold resume, replay dedup, delta handoff, prompt queue, subprocess/Job-Object hygiene, and batched WAL SQLite + FTS5 persistence — exposed through **two thin bindings**:
   - **FFI mode (`acpd-ffi`):** Direct zero-IPC-hop embedding into [`polyglot-client`](https://github.com/polyglot-acp/polyglot-client) Desktop (Windows / macOS).
   - **Daemon mode (`acpd-daemon`):** Headless WS/UDS sidecar backend bridged to [`polyglot-server`](https://github.com/polyglot-acp/polyglot-server) (Go) over **Polyglot Node/Hub Protocol v1**.

> See [docs/architecture.md](docs/architecture.md) and [`polyglot-client` ADR 0005](https://github.com/polyglot-acp/polyglot-client/blob/main/docs/adr/0005-polyglot-server-and-rust-acpd.md).

## Planned Repository Layout

```text
polyglot-acpd/
├── spec/
│   ├── acp-extensions.schema.json    # Standard ACP + Polyglot RPC/_meta extensions
│   ├── hub-protocol-v1.schema.json   # Normalized Node/Hub Protocol v1 (top contract)
│   ├── providers/                    # Declarative presets (antigravity.yaml, codex.yaml, grok.yaml)
│   ├── fixtures/                     # Golden NDJSON streams & expected snapshots
│   └── codegen/                      # Schema → Dart / Go / Rust / TS generators
├── crates/
│   ├── acpd-core/                    # Pure Rust ACP & session state-machine engine
│   ├── acpd-ffi/                     # FFI / flutter_rust_bridge binding for Desktop (0 IPC hop)
│   └── acpd-daemon/                  # Standalone WS/UDS headless binary for polyglot-server
└── docs/
    └── architecture.md
```

## Milestones

- [ ] **Phase 0 — Static Specs & Fixtures:** Finalize `hub-protocol-v1.schema.json`, extract `providers/*.yaml` (`antigravity`, `codex`, `grok`), and export golden conformance fixtures from `polyglot-client`.
- [ ] **Phase 1 — Rust `acpd-core` + Daemon Mode (`WS/UDS`):** Implement ACP NDJSON transport, provider adapters, 3-tier resume, delta handoff, SQLite WAL+FTS5, and pass 100% of golden conformance tests to power `polyglot-server` M2 (C2S).
- [ ] **Phase 2 — Rust FFI Mode (`acpd-ffi`):** Expose zero-IPC-hop FFI bindings for `polyglot-client` Desktop to complete the single Rust ACP SoT across all platforms.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
