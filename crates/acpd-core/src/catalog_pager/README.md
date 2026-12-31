# `acpd-core::catalog_pager` — 256 KiB Envelope-Inclusive Catalog/Detail Projector & Paginator

## Domain Scope & Admission Boundary

This domain owns the pure, stateless-disk projection and pagination boundary defined by [ADR 0007](../../../../docs/adr/0007-catalog-detail-separation-and-wire-pagination.md). It transforms internal in-process `TranscriptEntry`, `SessionSnapshotEvent`, `SessionDelta`, and `ApprovalRequestedEvent` records into strict `<= 256 KiB` outer-`Envelope` wire payloads exclusively for the `acpd-daemon` network relay boundary.

### Allowed in `catalog_pager/`

- Outer-envelope UTF-8 byte budget measurement (`EnvelopeShell`) and UTF-8 scalar-boundary binary search.
- Exact-match image asset resolution (constant 64 KiB RAM streaming SHA-256) and `rawOutput` deduplication.
- Pure diff line summaries and first-party `polyglot_app` MCP `SessionPortalMeta` projection.
- Normalized detail-part extraction, hashing, forward budget packing, and restart-safe opaque `detailTag` / `partGeneration` tracking.
- Reverse catalog pagination (`session.snapshot`, `session.entries.page.result`), forward detail pagination (`session.entry.detail.result`), paginated approval projection (`approval.requested`), and live catalog delta chunking (`session.delta`).

### Explicitly Excluded from `catalog_pager/`

- **No async runtime, I/O, or locks:** No `tokio`, sockets, disk access, or `Mutex`.
- **No mutations of `acpd-ffi` persistence payloads:** In-process `TranscriptEntry` / `SessionSnapshotEvent` / `SessionDelta` remain untouched.
- **No cyclic cross-file imports:** All 14 files form a strict acyclic 4-layer DAG (`cycles == 0`); submodules always import lower layers directly rather than re-exports from `mod.rs`.

## Layered Submodule Index (Strict Acyclic DAG)

### Facade

- `mod.rs` — Thin module root declaring the 13 private submodules and re-exporting the 8 public API symbols (`DEFAULT_CATALOG_PAGE_MAX_ENTRIES`, `HARD_CATALOG_PAGE_MAX_ENTRIES`, `EnvelopeShell`, `ResolvedEntryAsset`, `CatalogProjectionState`, `DetailSourceRef`, `resolve_entry_asset`, `dedup_raw_output_exact_images`).

### Layer 0 — Pure Leaf Primitives (zero internal `catalog_pager` dependencies)

- `wire_budget.rs` — Page-size constants (`DEFAULT_CATALOG_PAGE_MAX_ENTRIES`, `HARD_CATALOG_PAGE_MAX_ENTRIES`), outer-envelope byte measurer (`EnvelopeShell`), and UTF-8 scalar-boundary binary search helpers.
- `assets.rs` — `ResolvedEntryAsset`, constant-memory `resolve_entry_asset` (64 KiB streaming SHA-256 ETag + HTTP MIME sanitization), and exact-match `dedup_raw_output_exact_images`.
- `diff_summary.rs` — O(N) prefix/suffix diff line counter, per-tool-call changed-file extractor, and snapshot `touched_files` aggregator.
- `portal.rs` — First-party `polyglot_app` MCP canonical tool-name extraction and `SessionPortalMeta` projection.

### Layer 1 — Detail Engine & Tag Tracker

- `detail_part.rs` — Normalized `RawDetailPart` model, SHA-256 content/prefix hashing, offset validation, full/sliced `DetailPageItem` builders (including Diff `can_emit_single_remaining_item` guard), part summarization, and value encoding.
- `detail_extract.rs` — Deterministic ordered extraction (`tool_input -> terminal -> diff -> tool_output -> image`) for tool calls, thoughts, local shells, and permission approvals.
- `detail_pack.rs` — Shared budget-constrained forward packer (`pack_detail_parts_into_budget`) used by both `detail_page` and `approval`.
- `tag_tracker.rs` — `CatalogProjectionState` and private tracking tables (`TrackedPart`, `TrackedEntry`) issuing restart-safe `live:<boot_id>:<seq>` / `sha256:<16hex>` tokens with bounded capacity eviction.

### Layer 2 — Entry Projection

- `entry_projection.rs` — `project_entry`, `project_landed_trace_entry`, `project_branch_peek_result`, queued-prompt timestamp projection, and thought duration computation.

### Layer 3 — Orthogonal Pagers (zero mutual dependencies)

- `catalog_page.rs` — Reverse catalog window packer for `build_catalog_snapshot`, `build_catalog_entries_page`, and `build_catalog_entries_page_from_window` with backward UTF-8 prose slicing.
- `detail_page.rs` — `DetailSourceRef` and `build_entry_detail_page` with `If-None-Match` ETag short-circuiting and Case 2/Case 3 generation mismatch resolution (snapshots `prev_gen_kinds` strictly before `resolve_tags`).
- `approval.rs` — `build_paginated_approval_requested` for `Question` (6-key `ElicitationRequest` allowlist -> `PendingQuestionPayload`) and `Permission` (inline page 1 with `fail_on_empty_overflow = false` degradation).
- `delta.rs` — `project_single_running_patch` and `project_catalog_delta` translating internal `SessionDelta` frames and splitting oversized prose ops into `<= 256 KiB` frames.

## Load-Bearing Invariants

1. **Snapshot `prev_gen_kinds` before `resolve_tags` (`detail_page.rs`):** Settling a running entry removes its key from `tracked`; reading `prev_gen_kinds` beforehand preserves `ADR 0007 §4.5` Case 3 (`reset_to_start: true`) on running -> completed part-kind changes.
2. **Mid-`oldText` Diff slicing (`detail_part.rs`):** `can_emit_single_remaining_item` returns `false` when resuming mid-`oldText` with non-empty `newText`, preventing ambiguous `section: "new"` bundling.
3. **Approval boundary parity (`approval.rs`):** `Question` validates the 6-key elicitation allowlist while preserving `question: None` passthrough; `Permission` packs inline detail with `fail_on_empty_overflow = false`.
4. **Constant-RAM asset hashing (`assets.rs`):** `resolve_entry_asset` delegates directly to `transfer::sha256_base64_hex_and_size` without buffering decoded image bytes.

## Upstream / Downstream Map

- **Upstream callers:** `crates/acpd-daemon/src/catalog_bridge.rs`, `crates/acpd-daemon/src/file_stream.rs`, `crates/acpd-core/src/runtime/session.rs` (`HARD_CATALOG_PAGE_MAX_ENTRIES`).
- **Downstream callees:** `crate::hub` (`protocol`) wire types & budget constants, `crate::acp` content/elicitation types, and `crate::transfer` streaming SHA-256 / base64 helpers.
