# Agent Guidelines (`polyglot-acpd`)

Engineering charter and mandatory conventions for human contributors and coding agents working in `polyglot-acpd`.

## 1. Documentation, Wire Ownership & Entity Provenance

- **Single-Writer Ownership Rule:** Every wire protocol field in `crates/acpd-core/src/protocol/` MUST have a single clear authoritative writer (Engine, Host, or Client). Non-owning peers MUST treat the field as read-only and never clobber it during unrelated control-plane updates or hydration (for example, the engine advances `SessionHeader.updated_at` only on initial creation or real conversational content activity; control-plane metadata updates and cold hydration preserve it verbatim).
- **Mandatory Brief SVO Doc Comment Rule (Compiler-Enforced):** Every public item, struct field, and enum variant in `crates/acpd-core/src/protocol/` MUST carry a brief, clear Subject-Verb-Object (SVO) `///` doc comment stating who writes it, when it changes, and who treats it as read-only. Enforced natively by `#![deny(missing_docs)]` inside `crates/acpd-core/src/protocol/mod.rs` — never via hand-maintained allowlists or regex/source-text scanners.
- **No Manual Enumeration by Default (如非必要切勿穷举):** Never introduce hand-maintained allowlists, blacklists, keyword-scanning scripts, or ad-hoc string enumerations whenever the compiler (`#![deny(missing_docs)]`, exhaustive `match`, strong types), schema validation, or a structural invariant can enforce the rule natively.
- **Business-origin documentation:** Every domain entity, struct, enum variant, or public RPC type introduced for a business or product requirement MUST carry a doc comment stating:
  1. **Origin** (which requirement, ADR, or protocol section introduced it), and
  2. **Purpose / invariant** (why it exists and what guarantee it preserves).
- **Upstream / downstream annotations:** At every module README and cross-layer boundary (FFI exports, Hub RPC dispatch entrypoints, provider adapter entrypoints, and state transition boundaries), explicitly note:
  - **Callers (upstream):** who invokes this module/entrypoint, and
  - **Callees (downstream):** what lower-level modules or external systems it delegates to.
  Do not litter tiny internal helper functions with caller lists that rot on refactor.

## 2. Two-Tier Directory README Contract

Every top-level domain directory and every secondary subdirectory inside `crates/acpd-core/src/` (and each crate root under `crates/`) MUST maintain a `README.md`:

- **Read directory `README.md` first:** Before entering a directory, read its `README.md` (or the nearest ancestor directory's `README.md` if absent) and use it to decide which files to open.
- **Top-level domain `README.md` (Boundary & Admission Gate):**
  - Defines the **domain scope** and explicit **exclusion boundaries** (what belongs here and what MUST NOT enter this directory).
  - Do **not** enumerate every feature ever added at the top level (exhaustive lists encourage unbounded scope creep); enforce architectural boundaries instead.
  - Summarizes upstream callers and downstream dependencies of the domain.
- **Secondary subdirectory `README.md` (Concrete Responsibility Index):**
  - Enumerates every submodule/file in the subdirectory and states the exact responsibility each owns.
  - Whenever files are added, renamed, split, or removed, update the enclosing `README.md` in the same PR.

## 3. Constants, Timeouts, and Retries

- **No ungrounded magic constants in business logic:** Do not hardcode arbitrary numeric thresholds, timeouts, retry counts, backoff durations, or truncation limits inside feature or domain code.
- **Centralized externalized configuration:** Any unavoidable runtime knob (timeouts, retry/backoff budgets, coalescing intervals, buffer bounds, fan-out caps) MUST live in a dedicated configuration/policy module (`config/` or injected `RuntimeConfig` / `HostPolicy`) with documented rationale and external override support, or delegate to an external/upstream scheduling and cancellation primitive (`CancellationToken`, caller-managed timeouts).

## 4. Testing Policy

- **Test only what carries contract value:** Avoid bloated tests that mirror internal implementation details or glue code.
- **Zero timing-dependent flaky concurrency tests:** Never write tests that rely on wall-clock `sleep`, arbitrary timeout races, or nondeterministic scheduler interleaving to pass. Use deterministic channels, barriers, or pure synchronous state tests instead.
- **Required deterministic test classes:**
  1. **Protocol golden conformance:** `spec/` schema and golden fixture parity across `polyglot-acpd`, `polyglot-server`, `polyglot-client`, and `polyglot-web`.
  2. **Pure `state/` invariants:** Deterministic, zero-IO state-machine transitions (mainline reset/undo, merge convergence, branch landing, delta emission).
  3. **Concrete regression coverage:** Targeted, deterministic tests for real bugs observed in production or live provider integration (e.g., provider casing quirks, permission allowlist/denial behavior).

## 5. Workspace Isolation, Public Repo Hygiene & Git Discipline

- Treat this repository as a self-contained workspace (sibling `polyglot-*` repos may only be referenced during explicit cross-repo protocol sync).
- Use only standards-reserved synthetic placeholders in tests, fixtures, docs, and commits (`example.com`, RFC 5737 IPs, `acme/demo-app`, `example0001`). Never commit real hostnames, tokens, credentials, or local filesystem user paths.
- Respect all configured Git hooks (`pre-commit`, `pre-push`, secret scanners). **Never use `--no-verify` or `-n`.**
- Before committing Rust changes, keep `cargo fmt --check` and `cargo clippy --all-targets -- -D warnings` green, and locally run only the tests for the code being edited; CI runs the full suite.
