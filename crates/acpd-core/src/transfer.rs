//! Cross-node resumable chunked file transfer staging manager for `acpd-core`.
//!
//! Implements the Node side of `node.file.transfer.{init,chunk,commit,abort}` using
//! zero external cryptographic/encoding crates (FIPS 180-4 SHA-256 + RFC 4648 Base64)
//! and strictly sanitized staging paths isolated from project Git worktrees.

use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, SystemTime};

use crate::hub::{
    FileTransferDirection, FileTransferTargetScope, NodeFileTransferAbortRequest,
    NodeFileTransferChunkRequest, NodeFileTransferCommitRequest, NodeFileTransferInitRequest,
    NodeFileTransferResultFile,
};

/// Default maximum single-file upload size (50 MiB) for `relay_chunked`.
pub const DEFAULT_MAX_TRANSFER_BYTES: u64 = 50 * 1024 * 1024;

/// Default recommended chunk size (512 KiB).
pub const DEFAULT_TRANSFER_CHUNK_SIZE: u64 = 512 * 1024;

/// Maximum raw decoded bytes accepted in a single `node.file.transfer.chunk` frame (2 MiB).
pub const MAX_SINGLE_CHUNK_BYTES: u64 = 2 * 1024 * 1024;

/// Maximum concurrent active uploads per Node.
pub const MAX_CONCURRENT_TRANSFERS: usize = 12;

/// Stale `.part` expiration age for lazy pruning on `init` (24 hours).
const STALE_PART_MAX_AGE: Duration = Duration::from_secs(24 * 60 * 60);

/// Committed staging file retention age for lazy/periodic pruning (7 days).
const STAGING_FILE_MAX_AGE: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// Aggregate disk budget (`200 MiB`) for committed staging storage per node (`ADR 0006`).
pub const DEFAULT_STAGING_MAX_BYTES: u64 = 200 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct TransferInitOutcome {
    pub transfer_id: String,
    pub transport: &'static str,
    pub chunk_size: u64,
    pub max_bytes: u64,
    pub resume_offset: u64,
    pub already_committed: bool,
    pub file: Option<NodeFileTransferResultFile>,
}

#[derive(Debug, Clone)]
pub struct TransferChunkOutcome {
    pub transfer_id: String,
    pub received_offset: u64,
    pub byte_size: u64,
}

#[derive(Debug, Clone)]
pub struct TransferError {
    pub code: &'static str,
    pub message: String,
}

impl TransferError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

#[derive(Debug, Clone)]
struct ActiveTransfer {
    transfer_id: String,
    session_scope: String,
    display_name: String,
    sanitized_filename: String,
    mime_type: String,
    expected_size: u64,
    expected_sha256: Option<String>,
    part_path: PathBuf,
    final_dir: PathBuf,
    final_path: PathBuf,
    received_offset: u64,
}

/// Manages Node-local `.part` staging, resumption, integrity verification, and atomic commit.
pub struct FileTransferManager {
    staging_root: PathBuf,
    max_bytes: u64,
    chunk_size: u64,
    state: Mutex<TransferState>,
}

#[derive(Default)]
struct TransferState {
    active: HashMap<String, ActiveTransfer>,
    committed: HashMap<String, NodeFileTransferResultFile>,
}

impl FileTransferManager {
    pub fn new(staging_root: PathBuf) -> Self {
        Self {
            staging_root,
            max_bytes: DEFAULT_MAX_TRANSFER_BYTES,
            chunk_size: DEFAULT_TRANSFER_CHUNK_SIZE,
            state: Mutex::new(TransferState::default()),
        }
    }

    pub fn for_node(node_id: &str) -> Self {
        let root = std::env::var_os("POLYGLOT_TRANSFER_STAGING_DIR")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                std::env::temp_dir()
                    .join("polyglot-acpd-transfers")
                    .join(sanitize_token(node_id, "node"))
            });
        Self::new(root)
    }

    pub fn staging_root(&self) -> &Path {
        &self.staging_root
    }

    pub fn init(
        &self,
        req: &NodeFileTransferInitRequest,
    ) -> std::result::Result<TransferInitOutcome, TransferError> {
        let FileTransferDirection::Upload = req.direction.unwrap_or_default();

        let transfer_id = validate_transfer_id(&req.transfer_id)?;
        if req.byte_size > self.max_bytes {
            return Err(TransferError::new(
                "file_too_large",
                format!(
                    "file size {} bytes exceeds node transfer limit of {} bytes",
                    req.byte_size, self.max_bytes
                ),
            ));
        }

        match req.target_scope.unwrap_or_default() {
            FileTransferTargetScope::Staging => {}
            FileTransferTargetScope::Workspace => {
                return Err(TransferError::new(
                    "unsupported_target_scope",
                    "targetScope \"workspace\" is not enabled on this node",
                ));
            }
        }

        let display_name = req.filename.trim();
        if display_name.is_empty() {
            return Err(TransferError::new(
                "invalid_payload",
                "filename must not be empty",
            ));
        }
        let sanitized_filename = sanitize_filename(display_name);
        let mime_type = req
            .mime_type
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| infer_mime_type(&sanitized_filename).to_string());
        let session_scope = req
            .session_id
            .as_deref()
            .map(|s| sanitize_token(s, "global"))
            .unwrap_or_else(|| "global".to_string());
        let expected_sha256 = req
            .sha256
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_ascii_lowercase());
        if let Some(ref hex) = expected_sha256 {
            validate_sha256_hex(hex)?;
        }

        // Opportunistic lazy pruning (complemented by periodic engine maintenance).
        let _ = self.prune_stale_entries_with_cap(DEFAULT_STAGING_MAX_BYTES);

        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing_file) = guard.committed.get(&transfer_id) {
            if Path::new(&existing_file.resolved_path).exists() {
                return Ok(TransferInitOutcome {
                    transfer_id,
                    transport: "relay_chunked",
                    chunk_size: self.chunk_size,
                    max_bytes: self.max_bytes,
                    resume_offset: existing_file.byte_size,
                    already_committed: true,
                    file: Some(existing_file.clone()),
                });
            }
            guard.committed.remove(&transfer_id);
        }

        if let Some(existing) = guard.active.get(&transfer_id) {
            if existing.expected_size != req.byte_size
                || existing.sanitized_filename != sanitized_filename
                || existing.session_scope != session_scope
            {
                return Err(TransferError::new(
                    "transfer_conflict",
                    format!("transfer \"{transfer_id}\" already exists with different metadata"),
                ));
            }
            let disk_len = fs::metadata(&existing.part_path)
                .map(|m| m.len())
                .unwrap_or(0)
                .min(existing.expected_size);
            return Ok(TransferInitOutcome {
                transfer_id,
                transport: "relay_chunked",
                chunk_size: self.chunk_size,
                max_bytes: self.max_bytes,
                resume_offset: disk_len,
                already_committed: false,
                file: None,
            });
        }

        if guard.active.len() >= MAX_CONCURRENT_TRANSFERS {
            return Err(TransferError::new(
                "too_many_transfers",
                format!(
                    "node already has {} concurrent file transfers in progress",
                    guard.active.len()
                ),
            ));
        }

        let scope_dir = self.staging_root.join(&session_scope);
        let parts_dir = scope_dir.join(".parts");
        fs::create_dir_all(&parts_dir).map_err(|err| {
            TransferError::new(
                "staging_io_error",
                format!("failed to create staging directory: {err}"),
            )
        })?;

        let part_path = parts_dir.join(format!("{transfer_id}.part"));
        let final_dir = scope_dir.join(&transfer_id);
        let final_path = final_dir.join(&sanitized_filename);

        // Resume existing on-disk `.part` file if present and within bounds; otherwise create fresh.
        let resume_offset = match fs::metadata(&part_path) {
            Ok(meta) if meta.is_file() && meta.len() <= req.byte_size => meta.len(),
            _ => {
                File::create(&part_path).map_err(|err| {
                    TransferError::new(
                        "staging_io_error",
                        format!("failed to initialize staging file: {err}"),
                    )
                })?;
                0
            }
        };

        guard.active.insert(
            transfer_id.clone(),
            ActiveTransfer {
                transfer_id: transfer_id.clone(),
                session_scope,
                display_name: display_name.to_string(),
                sanitized_filename,
                mime_type,
                expected_size: req.byte_size,
                expected_sha256,
                part_path,
                final_dir,
                final_path,
                received_offset: resume_offset,
            },
        );

        Ok(TransferInitOutcome {
            transfer_id,
            transport: "relay_chunked",
            chunk_size: self.chunk_size,
            max_bytes: self.max_bytes,
            resume_offset,
            already_committed: false,
            file: None,
        })
    }

    pub fn write_chunk(
        &self,
        req: &NodeFileTransferChunkRequest,
    ) -> std::result::Result<TransferChunkOutcome, TransferError> {
        let transfer_id = validate_transfer_id(&req.transfer_id)?;
        let decoded = base64_decode(&req.data_base64).map_err(|msg| {
            TransferError::new(
                "invalid_chunk_encoding",
                format!("invalid base64 chunk: {msg}"),
            )
        })?;
        let chunk_len = decoded.len() as u64;
        if chunk_len > MAX_SINGLE_CHUNK_BYTES {
            return Err(TransferError::new(
                "chunk_too_large",
                format!(
                    "chunk size {chunk_len} exceeds single-chunk limit {MAX_SINGLE_CHUNK_BYTES}"
                ),
            ));
        }

        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let entry = guard.active.get_mut(&transfer_id).ok_or_else(|| {
            TransferError::new(
                "transfer_not_found",
                format!("transfer \"{transfer_id}\" is unknown or not initialized"),
            )
        })?;

        // Idempotent retry handling: if this exact range was already durably written,
        // return the current offset so weak-network retries converge cleanly.
        if req.offset + chunk_len <= entry.received_offset {
            return Ok(TransferChunkOutcome {
                transfer_id,
                received_offset: entry.received_offset,
                byte_size: entry.expected_size,
            });
        }

        if req.offset != entry.received_offset {
            return Err(TransferError::new(
                "offset_mismatch",
                format!(
                    "expected chunk offset {} for transfer \"{}\" but received {}",
                    entry.received_offset, transfer_id, req.offset
                ),
            ));
        }

        let next_offset = req
            .offset
            .checked_add(chunk_len)
            .ok_or_else(|| TransferError::new("invalid_offset", "chunk offset overflow"))?;
        if next_offset > entry.expected_size {
            return Err(TransferError::new(
                "file_size_exceeded",
                format!(
                    "chunk would exceed declared file size ({next_offset} > {})",
                    entry.expected_size
                ),
            ));
        }

        if !decoded.is_empty() {
            let mut file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .open(&entry.part_path)
                .map_err(|err| {
                    TransferError::new(
                        "staging_io_error",
                        format!("failed to open staging file: {err}"),
                    )
                })?;
            file.seek(SeekFrom::Start(req.offset)).map_err(|err| {
                TransferError::new(
                    "staging_io_error",
                    format!("failed to seek staging file: {err}"),
                )
            })?;
            file.write_all(&decoded).map_err(|err| {
                TransferError::new(
                    "staging_io_error",
                    format!("failed to write staging chunk: {err}"),
                )
            })?;
            file.flush().map_err(|err| {
                TransferError::new(
                    "staging_io_error",
                    format!("failed to flush staging chunk: {err}"),
                )
            })?;
        }

        entry.received_offset = next_offset;
        Ok(TransferChunkOutcome {
            transfer_id,
            received_offset: entry.received_offset,
            byte_size: entry.expected_size,
        })
    }

    pub fn commit(
        &self,
        req: &NodeFileTransferCommitRequest,
    ) -> std::result::Result<NodeFileTransferResultFile, TransferError> {
        let transfer_id = validate_transfer_id(&req.transfer_id)?;
        let req_sha = req
            .sha256
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_ascii_lowercase());
        if let Some(ref hex) = req_sha {
            validate_sha256_hex(hex)?;
        }

        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = guard.committed.get(&transfer_id) {
            if Path::new(&existing.resolved_path).exists() {
                return Ok(existing.clone());
            }
            guard.committed.remove(&transfer_id);
        }

        let entry = guard.active.get(&transfer_id).cloned().ok_or_else(|| {
            TransferError::new(
                "transfer_not_found",
                format!("transfer \"{transfer_id}\" is unknown or already aborted"),
            )
        })?;

        let disk_len = fs::metadata(&entry.part_path).map(|m| m.len()).unwrap_or(0);
        if entry.received_offset != entry.expected_size || disk_len != entry.expected_size {
            return Err(TransferError::new(
                "transfer_incomplete",
                format!(
                    "transfer \"{}\" is incomplete (received {} / {} bytes)",
                    transfer_id, disk_len, entry.expected_size
                ),
            ));
        }

        let computed_sha = sha256_file_hex(&entry.part_path).map_err(|err| {
            TransferError::new(
                "staging_io_error",
                format!("failed to hash staged file: {err}"),
            )
        })?;

        if let Some(expected) = req_sha.as_deref().or(entry.expected_sha256.as_deref()) {
            if computed_sha != expected {
                return Err(TransferError::new(
                    "checksum_mismatch",
                    format!(
                        "sha256 mismatch for transfer \"{transfer_id}\": expected {expected}, got {computed_sha}"
                    ),
                ));
            }
        }

        fs::create_dir_all(&entry.final_dir).map_err(|err| {
            TransferError::new(
                "staging_io_error",
                format!("failed to prepare final staging dir: {err}"),
            )
        })?;
        if entry.final_path.exists() {
            let _ = fs::remove_file(&entry.final_path);
        }
        fs::rename(&entry.part_path, &entry.final_path).map_err(|err| {
            TransferError::new(
                "staging_io_error",
                format!("failed to finalize staged file: {err}"),
            )
        })?;

        let resolved_path = entry.final_path.to_string_lossy().to_string();
        let is_image = entry.mime_type.to_ascii_lowercase().starts_with("image/");
        let result = NodeFileTransferResultFile {
            transfer_id: entry.transfer_id.clone(),
            resolved_path,
            display_name: entry.display_name,
            sanitized_filename: entry.sanitized_filename,
            mime_type: entry.mime_type,
            byte_size: entry.expected_size,
            sha256: computed_sha,
            is_image,
        };

        guard.active.remove(&transfer_id);
        guard.committed.insert(transfer_id, result.clone());
        Ok(result)
    }

    pub fn abort(
        &self,
        req: &NodeFileTransferAbortRequest,
    ) -> std::result::Result<bool, TransferError> {
        let transfer_id = validate_transfer_id(&req.transfer_id)?;
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let removed = guard.active.remove(&transfer_id);
        if let Some(entry) = removed {
            let _ = fs::remove_file(&entry.part_path);
            return Ok(true);
        }
        Ok(false)
    }

    pub fn cleanup_session(&self, session_id: &str) {
        let scope = sanitize_token(session_id, "");
        if scope.is_empty() {
            return;
        }
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.active.retain(|_, v| v.session_scope != scope);
        let scope_dir = self.staging_root.join(&scope);
        guard
            .committed
            .retain(|_, v| !Path::new(&v.resolved_path).starts_with(&scope_dir));
        let _ = fs::remove_dir_all(&scope_dir);
    }

    /// Prunes expired `.part` / committed staging files, enforces the `200 MiB`
    /// aggregate disk budget (oldest-first while preserving in-flight uploads),
    /// and collapses empty subdirectories (`ADR 0006`).
    pub fn prune_stale_entries_now(&self) {
        let _ = self.prune_stale_entries_with_cap(DEFAULT_STAGING_MAX_BYTES);
    }

    fn prune_stale_entries_with_cap(&self, max_total_bytes: u64) -> std::io::Result<()> {
        if !self.staging_root.exists() {
            return Ok(());
        }
        let (active_paths, active_dirs): (HashSet<PathBuf>, HashSet<PathBuf>) = {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let mut files = HashSet::with_capacity(guard.active.len() * 2);
            let mut dirs = HashSet::with_capacity(guard.active.len() * 2);
            for item in guard.active.values() {
                files.insert(item.part_path.clone());
                files.insert(item.final_path.clone());
                for mut cur in [
                    item.final_dir.as_path(),
                    item.part_path.parent().unwrap_or(&self.staging_root),
                ] {
                    while cur != self.staging_root && cur.starts_with(&self.staging_root) {
                        dirs.insert(cur.to_path_buf());
                        let Some(parent) = cur.parent() else {
                            break;
                        };
                        cur = parent;
                    }
                }
            }
            (files, dirs)
        };

        let now = SystemTime::now();
        let mut survivors: Vec<(SystemTime, u64, PathBuf)> = Vec::new();
        let mut total_bytes: u64 = 0;

        let mut stack: Vec<PathBuf> = vec![self.staging_root.clone()];
        let mut visited_dirs: Vec<PathBuf> = Vec::new();
        while let Some(dir) = stack.pop() {
            let Ok(entries) = fs::read_dir(&dir) else {
                continue;
            };
            let is_parts_dir = dir.file_name().and_then(|n| n.to_str()) == Some(".parts");
            for entry in entries.flatten() {
                let path = entry.path();
                let Ok(file_type) = entry.file_type() else {
                    continue;
                };
                if file_type.is_symlink() {
                    continue;
                }
                if file_type.is_dir() {
                    visited_dirs.push(path.clone());
                    stack.push(path);
                    continue;
                }
                if !file_type.is_file() || active_paths.contains(&path) {
                    continue;
                }
                let Ok(meta) = entry.metadata() else {
                    continue;
                };
                let modified = meta.modified().unwrap_or(now);
                let age = now.duration_since(modified).unwrap_or_default();
                let max_age = if is_parts_dir {
                    STALE_PART_MAX_AGE
                } else {
                    STAGING_FILE_MAX_AGE
                };
                if age > max_age {
                    let _ = fs::remove_file(&path);
                    continue;
                }
                let size = meta.len();
                total_bytes = total_bytes.saturating_add(size);
                survivors.push((modified, size, path));
            }
        }

        if total_bytes > max_total_bytes {
            survivors.sort_by_key(|(modified, _, _)| *modified);
            for (_, size, path) in survivors {
                if total_bytes <= max_total_bytes {
                    break;
                }
                if fs::remove_file(&path).is_ok() {
                    total_bytes = total_bytes.saturating_sub(size);
                }
            }
        }

        // Collapse empty subdirectories deepest-first (never deleting `staging_root` or active dirs).
        visited_dirs.sort_by_key(|p| std::cmp::Reverse(p.as_os_str().len()));
        for dir in visited_dirs {
            if active_dirs.contains(&dir) {
                continue;
            }
            if let Ok(mut rd) = fs::read_dir(&dir) {
                if rd.next().is_none() {
                    let _ = fs::remove_dir(&dir);
                }
            }
        }

        // Prune committed metadata entries whose staged files were expired or evicted above.
        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard
                .committed
                .retain(|_, v| Path::new(&v.resolved_path).exists());
        }
        Ok(())
    }
}

fn validate_transfer_id(raw: &str) -> std::result::Result<String, TransferError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 128 {
        return Err(TransferError::new(
            "invalid_transfer_id",
            "transferId must be 1..=128 characters",
        ));
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(TransferError::new(
            "invalid_transfer_id",
            "transferId may only contain ASCII letters, digits, '-' and '_'",
        ));
    }
    Ok(trimmed.to_string())
}

fn validate_sha256_hex(hex: &str) -> std::result::Result<(), TransferError> {
    if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(TransferError::new(
            "invalid_checksum",
            "sha256 must be a 64-character hex digest",
        ));
    }
    Ok(())
}

fn sanitize_token(raw: &str, fallback: &str) -> String {
    let cleaned: String = raw
        .trim()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .take(64)
        .collect();
    let trimmed = cleaned.trim_matches('_');
    if trimmed.is_empty() {
        fallback.to_string()
    } else {
        trimmed.to_string()
    }
}

/// Sanitizes an arbitrary client filename into a safe single path component.
pub fn sanitize_filename(raw: &str) -> String {
    let leaf = raw
        .trim()
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or("upload.bin")
        .trim();
    let mut out = String::with_capacity(leaf.len().min(160));
    for ch in leaf.chars() {
        if ch.is_control() || matches!(ch, '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|') {
            out.push('_');
        } else {
            out.push(ch);
        }
        if out.chars().count() >= 160 {
            break;
        }
    }
    let cleaned = out.trim().trim_matches('.');
    if cleaned.is_empty() || cleaned == "." || cleaned == ".." {
        "upload.bin".to_string()
    } else {
        cleaned.to_string()
    }
}

pub fn infer_mime_type(filename: &str) -> &'static str {
    let ext = Path::new(filename)
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();
    match ext.as_str() {
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "svg" => "image/svg+xml",
        "bmp" => "image/bmp",
        "pdf" => "application/pdf",
        "json" => "application/json",
        "md" | "markdown" => "text/markdown",
        "txt" | "log" => "text/plain",
        "csv" => "text/csv",
        "html" | "htm" => "text/html",
        "xml" => "application/xml",
        "yaml" | "yml" => "text/yaml",
        "zip" => "application/zip",
        "gz" | "tgz" => "application/gzip",
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "mp4" => "video/mp4",
        "webm" => "video/webm",
        _ => "application/octet-stream",
    }
}

/// Sniffs the canonical image MIME type directly from magic header bytes so
/// ACP `ContentBlock::Image.mimeType` never disagrees with the payload header
/// when a client filename extension or OS content resolver mislabels a file
/// (e.g. PNG/WebP bytes saved with a `.jpg` extension).
pub fn sniff_image_mime_type(bytes: &[u8]) -> Option<&'static str> {
    if bytes.len() >= 8 && bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        return Some("image/png");
    }
    if bytes.len() >= 3 && bytes[0] == 0xff && bytes[1] == 0xd8 && bytes[2] == 0xff {
        return Some("image/jpeg");
    }
    if bytes.len() >= 6 && (bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a")) {
        return Some("image/gif");
    }
    if bytes.len() >= 12 && bytes.starts_with(b"RIFF") && &bytes[8..12] == b"WEBP" {
        return Some("image/webp");
    }
    if bytes.len() >= 2 && bytes.starts_with(b"BM") {
        return Some("image/bmp");
    }
    None
}

/// Converts a local filesystem path (POSIX or Windows drive path) to a `file://` URI.
pub fn path_to_file_uri(raw_path: &str) -> String {
    let trimmed = raw_path.trim();
    if trimmed.starts_with("file://") {
        return trimmed.to_string();
    }
    if trimmed.starts_with('/') {
        return format!("file://{trimmed}");
    }
    let bytes = trimmed.as_bytes();
    if bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && (bytes[2] == b'\\' || bytes[2] == b'/')
    {
        let normalized = trimmed.replace('\\', "/");
        return format!("file:///{normalized}");
    }
    trimmed.to_string()
}

// ============================================================================
// Zero-Dependency RFC 4648 Base64 Encode/Decode
// ============================================================================

const B64_ENCODE_TABLE: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

pub fn base64_encode(input: &[u8]) -> String {
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    let mut chunks = input.chunks_exact(3);
    for c in &mut chunks {
        let n = ((c[0] as u32) << 16) | ((c[1] as u32) << 8) | (c[2] as u32);
        out.push(B64_ENCODE_TABLE[((n >> 18) & 0x3f) as usize] as char);
        out.push(B64_ENCODE_TABLE[((n >> 12) & 0x3f) as usize] as char);
        out.push(B64_ENCODE_TABLE[((n >> 6) & 0x3f) as usize] as char);
        out.push(B64_ENCODE_TABLE[(n & 0x3f) as usize] as char);
    }
    let rem = chunks.remainder();
    if rem.len() == 1 {
        let n = (rem[0] as u32) << 16;
        out.push(B64_ENCODE_TABLE[((n >> 18) & 0x3f) as usize] as char);
        out.push(B64_ENCODE_TABLE[((n >> 12) & 0x3f) as usize] as char);
        out.push('=');
        out.push('=');
    } else if rem.len() == 2 {
        let n = ((rem[0] as u32) << 16) | ((rem[1] as u32) << 8);
        out.push(B64_ENCODE_TABLE[((n >> 18) & 0x3f) as usize] as char);
        out.push(B64_ENCODE_TABLE[((n >> 12) & 0x3f) as usize] as char);
        out.push(B64_ENCODE_TABLE[((n >> 6) & 0x3f) as usize] as char);
        out.push('=');
    }
    out
}

pub fn base64_decode(input: &str) -> std::result::Result<Vec<u8>, &'static str> {
    let mut clean = Vec::with_capacity(input.len());
    for b in input.bytes() {
        if matches!(b, b' ' | b'\n' | b'\r' | b'\t') {
            continue;
        }
        clean.push(b);
    }
    if clean.is_empty() {
        return Ok(Vec::new());
    }
    if clean.len() % 4 != 0 {
        return Err("base64 length must be a multiple of 4");
    }
    let mut out = Vec::with_capacity((clean.len() / 4) * 3);
    for chunk in clean.chunks_exact(4) {
        let a = b64_val(chunk[0]).ok_or("invalid base64 character")?;
        let b = b64_val(chunk[1]).ok_or("invalid base64 character")?;
        let c_pad = chunk[2] == b'=';
        let d_pad = chunk[3] == b'=';
        if c_pad && !d_pad {
            return Err("invalid base64 padding");
        }
        let c = if c_pad {
            0
        } else {
            b64_val(chunk[2]).ok_or("invalid base64 character")?
        };
        let d = if d_pad {
            0
        } else {
            b64_val(chunk[3]).ok_or("invalid base64 character")?
        };
        let n = ((a as u32) << 18) | ((b as u32) << 12) | ((c as u32) << 6) | (d as u32);
        out.push(((n >> 16) & 0xff) as u8);
        if !c_pad {
            out.push(((n >> 8) & 0xff) as u8);
        }
        if !d_pad {
            out.push((n & 0xff) as u8);
        }
    }
    Ok(out)
}

/// Computes the exact decoded binary byte size of an RFC 4648 base64 string without allocating.
pub fn base64_decoded_byte_size(input: &str) -> std::result::Result<u64, &'static str> {
    let mut non_ws: u64 = 0;
    let mut pad: u64 = 0;
    let mut saw_pad = false;
    for b in input.bytes() {
        if matches!(b, b' ' | b'\n' | b'\r' | b'\t') {
            continue;
        }
        non_ws += 1;
        if b == b'=' {
            saw_pad = true;
            pad += 1;
            if pad > 2 {
                return Err("invalid base64 padding");
            }
        } else {
            if saw_pad {
                return Err("invalid base64 padding");
            }
            if b64_val(b).is_none() {
                return Err("invalid base64 character");
            }
        }
    }
    if non_ws == 0 {
        return Ok(0);
    }
    if non_ws % 4 != 0 {
        return Err("base64 length must be a multiple of 4");
    }
    Ok((non_ws / 4) * 3 - pad)
}

/// Incrementally decodes an RFC 4648 base64 string into fixed-size binary chunks (`O(chunk_size)`
/// peak memory) and invokes `on_chunk` for each non-empty decoded slice. Returns total decoded bytes.
pub fn base64_decode_streaming<F, E>(
    input: &str,
    chunk_size: usize,
    mut on_chunk: F,
) -> std::result::Result<u64, E>
where
    F: FnMut(&[u8]) -> std::result::Result<(), E>,
    E: From<&'static str>,
{
    let cap = chunk_size.max(3);
    let mut out = Vec::with_capacity(cap);
    let mut quad = [0u8; 4];
    let mut qlen = 0usize;
    let mut total: u64 = 0;
    let mut finished = false;

    for b in input.bytes() {
        if matches!(b, b' ' | b'\n' | b'\r' | b'\t') {
            continue;
        }
        if finished {
            return Err(E::from("invalid base64 padding"));
        }
        quad[qlen] = b;
        qlen += 1;
        if qlen < 4 {
            continue;
        }
        qlen = 0;
        let a = b64_val(quad[0]).ok_or_else(|| E::from("invalid base64 character"))?;
        let b_val = b64_val(quad[1]).ok_or_else(|| E::from("invalid base64 character"))?;
        let c_pad = quad[2] == b'=';
        let d_pad = quad[3] == b'=';
        if c_pad && !d_pad {
            return Err(E::from("invalid base64 padding"));
        }
        let c = if c_pad {
            0
        } else {
            b64_val(quad[2]).ok_or_else(|| E::from("invalid base64 character"))?
        };
        let d = if d_pad {
            0
        } else {
            b64_val(quad[3]).ok_or_else(|| E::from("invalid base64 character"))?
        };
        if c_pad || d_pad {
            finished = true;
        }
        let n = ((a as u32) << 18) | ((b_val as u32) << 12) | ((c as u32) << 6) | (d as u32);
        if out.len() + 3 > cap && !out.is_empty() {
            on_chunk(&out)?;
            out.clear();
        }
        out.push(((n >> 16) & 0xff) as u8);
        total += 1;
        if !c_pad {
            out.push(((n >> 8) & 0xff) as u8);
            total += 1;
        }
        if !d_pad {
            out.push((n & 0xff) as u8);
            total += 1;
        }
    }

    if qlen != 0 {
        return Err(E::from("base64 length must be a multiple of 4"));
    }
    if !out.is_empty() {
        on_chunk(&out)?;
    }
    Ok(total)
}

/// Computes `(sha256_hex, decoded_byte_size)` for a base64 payload using constant `64 KiB` RAM.
pub fn sha256_base64_hex_and_size(input: &str) -> std::result::Result<(String, u64), &'static str> {
    let mut hasher = Sha256::new();
    let total = base64_decode_streaming::<_, &'static str>(input, 64 * 1024, |chunk| {
        hasher.update(chunk);
        Ok(())
    })?;
    Ok((hasher.finalize_hex(), total))
}

fn b64_val(b: u8) -> Option<u8> {
    match b {
        b'A'..=b'Z' => Some(b - b'A'),
        b'a'..=b'z' => Some(b - b'a' + 26),
        b'0'..=b'9' => Some(b - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

// ============================================================================
// Zero-Dependency FIPS 180-4 SHA-256 Streaming Hasher
// ============================================================================

const SHA256_K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

pub struct Sha256 {
    state: [u32; 8],
    buf: [u8; 64],
    buf_len: usize,
    total_bits: u64,
}

impl Sha256 {
    pub fn new() -> Self {
        Self {
            state: [
                0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
                0x5be0cd19,
            ],
            buf: [0u8; 64],
            buf_len: 0,
            total_bits: 0,
        }
    }

    pub fn update(&mut self, mut data: &[u8]) {
        self.total_bits = self.total_bits.wrapping_add((data.len() as u64) * 8);
        if self.buf_len > 0 {
            let need = 64 - self.buf_len;
            if data.len() < need {
                self.buf[self.buf_len..self.buf_len + data.len()].copy_from_slice(data);
                self.buf_len += data.len();
                return;
            }
            self.buf[self.buf_len..64].copy_from_slice(&data[..need]);
            let block = self.buf;
            self.compress(&block);
            self.buf_len = 0;
            data = &data[need..];
        }
        for chunk in data.chunks_exact(64) {
            let mut block = [0u8; 64];
            block.copy_from_slice(chunk);
            self.compress(&block);
        }
        let rem = data.len() % 64;
        if rem > 0 {
            self.buf[..rem].copy_from_slice(&data[data.len() - rem..]);
            self.buf_len = rem;
        }
    }

    pub fn finalize_hex(mut self) -> String {
        let total_bits = self.total_bits;
        self.buf[self.buf_len] = 0x80;
        self.buf_len += 1;
        if self.buf_len > 56 {
            self.buf[self.buf_len..64].fill(0);
            let block = self.buf;
            self.compress(&block);
            self.buf_len = 0;
        }
        self.buf[self.buf_len..56].fill(0);
        self.buf[56..64].copy_from_slice(&total_bits.to_be_bytes());
        let block = self.buf;
        self.compress(&block);

        let mut out = String::with_capacity(64);
        for word in self.state {
            use std::fmt::Write as _;
            let _ = write!(out, "{word:08x}");
        }
        out
    }

    fn compress(&mut self, block: &[u8; 64]) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                block[i * 4],
                block[i * 4 + 1],
                block[i * 4 + 2],
                block[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = self.state;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = h
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(SHA256_K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }

        self.state[0] = self.state[0].wrapping_add(a);
        self.state[1] = self.state[1].wrapping_add(b);
        self.state[2] = self.state[2].wrapping_add(c);
        self.state[3] = self.state[3].wrapping_add(d);
        self.state[4] = self.state[4].wrapping_add(e);
        self.state[5] = self.state[5].wrapping_add(f);
        self.state[6] = self.state[6].wrapping_add(g);
        self.state[7] = self.state[7].wrapping_add(h);
    }
}

impl Default for Sha256 {
    fn default() -> Self {
        Self::new()
    }
}

pub fn sha256_bytes_hex(data: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(data);
    h.finalize_hex()
}

pub fn sha256_file_hex(path: &Path) -> std::io::Result<String> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize_hex())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_staging(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "polyglot-transfer-test-{}-{}",
            name,
            uuid::Uuid::new_v4().simple()
        ))
    }

    #[test]
    fn sha256_matches_nist_vectors() {
        assert_eq!(
            sha256_bytes_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_bytes_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn base64_roundtrips_binary_payloads() {
        for payload in [b"".as_slice(), b"a", b"ab", b"abc", &[0u8, 1, 2, 254, 255]] {
            let enc = base64_encode(payload);
            let dec = base64_decode(&enc).expect("decode");
            assert_eq!(dec, payload);
        }
    }

    #[test]
    fn chunked_upload_resume_commit_and_sanitize() {
        let root = temp_staging("resume");
        let mgr = FileTransferManager::new(root.clone());
        let payload = b"hello polyglot chunked file transfer payload!";
        let expected_sha = sha256_bytes_hex(payload);

        let init1 = mgr
            .init(&NodeFileTransferInitRequest {
                node_id: None,
                transfer_id: "tx_01".to_string(),
                direction: Some(FileTransferDirection::Upload),
                session_id: Some("sess/1".to_string()),
                workspace_path: None,
                filename: "../../secret:report.pdf".to_string(),
                mime_type: Some("application/pdf".to_string()),
                byte_size: payload.len() as u64,
                sha256: Some(expected_sha.clone()),
                target_scope: None,
                preferred_transport: None,
            })
            .expect("init1");
        assert_eq!(init1.resume_offset, 0);
        assert_eq!(init1.transport, "relay_chunked");

        let c1 = mgr
            .write_chunk(&NodeFileTransferChunkRequest {
                node_id: None,
                transfer_id: "tx_01".to_string(),
                offset: 0,
                data_base64: base64_encode(&payload[..16]),
                is_last: Some(false),
            })
            .expect("chunk1");
        assert_eq!(c1.received_offset, 16);

        // Simulated reconnect resumes at byte 16
        let init2 = mgr
            .init(&NodeFileTransferInitRequest {
                node_id: None,
                transfer_id: "tx_01".to_string(),
                direction: Some(FileTransferDirection::Upload),
                session_id: Some("sess/1".to_string()),
                workspace_path: None,
                filename: "../../secret:report.pdf".to_string(),
                mime_type: Some("application/pdf".to_string()),
                byte_size: payload.len() as u64,
                sha256: Some(expected_sha.clone()),
                target_scope: None,
                preferred_transport: None,
            })
            .expect("init2");
        assert_eq!(init2.resume_offset, 16);

        // Idempotent replay of chunk 1 succeeds
        let replay = mgr
            .write_chunk(&NodeFileTransferChunkRequest {
                node_id: None,
                transfer_id: "tx_01".to_string(),
                offset: 0,
                data_base64: base64_encode(&payload[..16]),
                is_last: Some(false),
            })
            .expect("replay");
        assert_eq!(replay.received_offset, 16);

        // Chunk 2 completes upload
        let c2 = mgr
            .write_chunk(&NodeFileTransferChunkRequest {
                node_id: None,
                transfer_id: "tx_01".to_string(),
                offset: 16,
                data_base64: base64_encode(&payload[16..]),
                is_last: Some(true),
            })
            .expect("chunk2");
        assert_eq!(c2.received_offset, payload.len() as u64);

        let committed = mgr
            .commit(&NodeFileTransferCommitRequest {
                node_id: None,
                transfer_id: "tx_01".to_string(),
                sha256: Some(expected_sha.clone()),
            })
            .expect("commit");
        assert_eq!(committed.sha256, expected_sha);
        assert_eq!(committed.sanitized_filename, "secret_report.pdf");
        assert!(!committed.is_image);
        assert_eq!(fs::read(&committed.resolved_path).expect("read"), payload);

        mgr.cleanup_session("sess/1");
        assert!(!Path::new(&committed.resolved_path).exists());
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn path_to_file_uri_handles_posix_and_windows() {
        assert_eq!(path_to_file_uri("/tmp/a.pdf"), "file:///tmp/a.pdf");
        assert_eq!(
            path_to_file_uri(r"C:\Users\demo\report.pdf"),
            "file:///C:/Users/demo/report.pdf"
        );
    }

    #[test]
    fn sniff_image_mime_type_detects_real_magic_headers() {
        assert_eq!(
            sniff_image_mime_type(b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR"),
            Some("image/png")
        );
        assert_eq!(
            sniff_image_mime_type(&[0xff, 0xd8, 0xff, 0xe0, 0x00, 0x10]),
            Some("image/jpeg")
        );
        assert_eq!(
            sniff_image_mime_type(b"RIFF\x24\x00\x00\x00WEBPVP8 "),
            Some("image/webp")
        );
        assert_eq!(sniff_image_mime_type(b"GIF89a\x01\x00"), Some("image/gif"));
        assert_eq!(sniff_image_mime_type(b"BM\x00\x00"), Some("image/bmp"));
        assert_eq!(sniff_image_mime_type(b"not-an-image"), None);
    }

    #[test]
    fn prune_stale_entries_enforces_cap_preserves_active_uploads_and_collapses_empty_dirs() {
        let root =
            std::env::temp_dir().join(format!("acpd_transfer_prune_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let mgr = FileTransferManager::new(root.clone());

        let active_init = mgr
            .init(&NodeFileTransferInitRequest {
                node_id: None,
                transfer_id: "tx_active".to_string(),
                session_id: Some("sess-active".to_string()),
                direction: Some(FileTransferDirection::Upload),
                target_scope: Some(FileTransferTargetScope::Staging),
                filename: "in_flight.bin".to_string(),
                mime_type: None,
                byte_size: 400,
                sha256: None,
                preferred_transport: None,
                workspace_path: None,
            })
            .expect("init active");
        assert_eq!(active_init.transfer_id, "tx_active");

        let old_dir = root.join("sess-old").join("xfer-1");
        let new_dir = root.join("sess-new").join("xfer-2");
        let empty_dir = root.join("sess-empty").join("nested");
        fs::create_dir_all(&old_dir).unwrap();
        fs::create_dir_all(&new_dir).unwrap();
        fs::create_dir_all(&empty_dir).unwrap();

        let older_file = old_dir.join("a.bin");
        fs::write(&older_file, vec![1u8; 600]).unwrap();
        let older_mtime = SystemTime::now() - Duration::from_secs(60);
        fs::File::options()
            .write(true)
            .open(&older_file)
            .unwrap()
            .set_modified(older_mtime)
            .unwrap();
        let newer_file = new_dir.join("b.bin");
        fs::write(&newer_file, vec![2u8; 500]).unwrap();

        mgr.prune_stale_entries_with_cap(700).expect("prune cap");

        assert!(
            !older_file.exists(),
            "oldest committed file must be evicted under cap"
        );
        assert!(
            newer_file.exists(),
            "newest committed file within cap must remain"
        );
        assert!(!empty_dir.exists(), "empty subdirectory must collapse");
        assert!(!old_dir.exists(), "emptied parent directory must collapse");
        let active_part = root
            .join("sess-active")
            .join(".parts")
            .join("tx_active.part");
        assert!(
            active_part.exists(),
            "active in-flight upload must never be evicted"
        );

        let _ = fs::remove_dir_all(&root);
    }
}
