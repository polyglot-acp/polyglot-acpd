# ADR 0001: Cross-Node File Transfer Protocol (`node.file.transfer.*`)

- Status: Accepted (Step 1)
- Repositories: `polyglot-acpd`, `polyglot-server`, `polyglot-client`, `polyglot-web`

## Context

Previously, remote file attachment handling across Polyglot repositories had four structural gaps:

1. `polyglot-web` only supported clipboard-pasted images (`<= 4 MB`) inlined as base64 on `prompt.send`, with no file picker or drag-and-drop upload for non-image files or mobile photo libraries.
2. Remote image persistence lived exclusively in Flutter Desktop (`relay_host_handler.dart::persistRemoteImageAttachments`), leaving non-image attachments unhandled and headless `acpd-daemon` nodes without parity.
3. Large binary payloads shared the same WebSocket JSON control channel as heartbeats, approvals, and `session.delta`, inflating payloads by ~33% (base64) and risking head-of-line blocking.
4. `acpd-core::build_blocks_from_attachments` required a host-local `path` for `file`/`folder` attachments and only emitted `ContentBlock::Image` when inline `bytesBase64` was provided.

## Decision

Introduce a canonical, transport-decoupled file transfer primitive set in Polyglot Node/Hub Protocol v1:

- `node.file.transfer.init` — Idempotently initializes or resumes a transfer (`transferId`, `direction`, `sessionId`, `filename`, `mimeType`, `byteSize`, `sha256`, `targetScope`). Returns `transport` (`"relay_chunked"` in Step 1), `chunkSize` (512 KiB default), `maxBytes` (50 MiB default), and `resumeOffset` from the target Node's `.part` file.
- `node.file.transfer.chunk` — Delivers an ordered chunk at `offset` over a dedicated low-priority transfer queue between Hub and Node (isolated from `priorityQueue` approvals/heartbeats and `deltaQueue` streams). Browser clients send raw binary chunks via `PUT /v1/nodes/{nodeId}/transfers/{transferId}/chunks?offset=<n>` so browser-to-Hub avoids base64 inflation and supports native progress/retry.
- `node.file.transfer.commit` — Verifies final byte length and full-file SHA-256 on the target Node, atomically renames `<transferId>.part` to `<staging>/<session_scope>/<transferId>/<sanitizedFilename>`, and returns canonical file metadata (`resolvedPath`, `displayName`, `mimeType`, `byteSize`, `sha256`, `isImage`).
- `node.file.transfer.abort` — Cancels an in-flight transfer and deletes `.part` temporary state.

### Key Invariants

1. **Zero Hub Disk Persistence by Default (Self-Host First)**: In Step 1 (`transport: "relay_chunked"`), `polyglot-server` relays one chunk at a time in bounded memory with end-to-end backpressure (waiting for Node ACK before completing the HTTP chunk request). Resumability is anchored in the target Node's `.part` file (`resumeOffset`), requiring zero server disk or cloud storage configuration.
2. **Controlled Node Staging & Hygiene**: Uploaded files default to a Node-managed staging directory (`<staging>/<session_scope>/<transferId>/<sanitizedFilename>`) so user uploads never pollute project Git worktrees. Filenames and transfer IDs are strictly sanitized against path traversal. Stale `.part` files (>24h) and aged staging directories (>7d) are lazily pruned on `init`, and session deletion prunes that session's staging directory (zero background polling loops).
3. **Unified ACP Attachment Resolution**: After `commit`, `prompt.send` sends lightweight attachment references carrying `path: resolvedPath` (no inline base64 bloat). `acpd-core` converts `file` attachments into `ContentBlock::ResourceLink` (with POSIX `file://` and Windows `file:///C:/` URI normalization) and loads `image` attachments from local `path` into `ContentBlock::Image` when within inline limits. Legacy inline `bytesBase64` images remain supported during transition.
4. **Future Transport Extensibility**: Retaining `transport` in the `init` response allows an optional future `spool_http` mode backed by a pluggable `TransferSpool` (`local_disk` or `s3_compatible` with delete-on-consume + TTL) without breaking protocol or client/Node contracts.
