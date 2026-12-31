//! Restart-safe opaque `detailTag` and `partGeneration` tracking state machine (`ADR 0007 §4.1`).

use std::collections::HashMap;

use uuid::Uuid;

use crate::hub::DetailKind;
use crate::transfer::Sha256;

use super::detail_part::RawDetailPart;

/// Maximum number of running/settled entries tracked in [`CatalogProjectionState`] memory.
const MAX_TRACKED_ENTRIES: usize = 4_096;

#[derive(Debug, Clone)]
struct TrackedPart {
    kind: DetailKind,
    part_generation: String,
    last_len: usize,
    last_sha256: String,
}

#[derive(Debug, Clone)]
struct TrackedEntry {
    detail_tag: String,
    last_content_sha256: String,
    parts: Vec<TrackedPart>,
    gen_kinds: HashMap<String, DetailKind>,
}

/// Stateful projector that tracks restart-safe opaque `detailTag` and `partGeneration` tokens
/// across running and settled entries (`ADR 0007 §4.1`).
#[derive(Debug)]
pub struct CatalogProjectionState {
    boot_id: String,
    live_seq: u64,
    tracked: HashMap<String, TrackedEntry>,
}

impl Default for CatalogProjectionState {
    fn default() -> Self {
        Self::new()
    }
}

impl CatalogProjectionState {
    /// Constructs a projector with a fresh random 16-hex process `boot_id`.
    pub fn new() -> Self {
        let raw = Uuid::new_v4().simple().to_string();
        Self {
            boot_id: raw[..16].to_string(),
            live_seq: 0,
            tracked: HashMap::new(),
        }
    }

    /// Constructs a projector with an explicit `boot_id` for deterministic test tokens.
    pub fn with_boot_id(boot_id: impl Into<String>) -> Self {
        Self {
            boot_id: boot_id.into(),
            live_seq: 0,
            tracked: HashMap::new(),
        }
    }

    /// Evicts all tracked entry keys belonging to `session_id` from in-memory state.
    pub fn evict_session(&mut self, session_id: &str) {
        let prefix = format!("{session_id}/");
        self.tracked.retain(|k, _| !k.starts_with(&prefix));
    }

    pub(super) fn next_live_token(&mut self) -> String {
        self.live_seq = self.live_seq.saturating_add(1);
        format!("live:{}:{}", self.boot_id, self.live_seq)
    }

    pub(super) fn prev_gen_kinds(&self, key: &str) -> HashMap<String, DetailKind> {
        self.tracked
            .get(key)
            .map(|e| e.gen_kinds.clone())
            .unwrap_or_default()
    }

    fn enforce_tracker_cap(&mut self) {
        if self.tracked.len() >= MAX_TRACKED_ENTRIES {
            // Bound memory deterministically without retaining stale entries indefinitely.
            let drop_count = self.tracked.len() / 4;
            let keys: Vec<String> = self.tracked.keys().take(drop_count).cloned().collect();
            for k in keys {
                self.tracked.remove(&k);
            }
        }
    }

    /// Computes `(detail_tag, part_generations)` for an entry's extracted parts, preserving
    /// `partGeneration` on strict prefix appends and bumping it on non-prefix replacements.
    pub(super) fn resolve_tags(
        &mut self,
        key: &str,
        is_running: bool,
        parts: &[RawDetailPart],
    ) -> (String, Vec<String>) {
        if parts.is_empty() {
            if !is_running {
                self.tracked.remove(key);
                return ("empty".to_string(), Vec::new());
            }
            if let Some(prev) = self.tracked.get(key) {
                if prev.last_content_sha256 == "empty" && prev.parts.is_empty() {
                    return (prev.detail_tag.clone(), Vec::new());
                }
            }
            let tag = self.next_live_token();
            self.enforce_tracker_cap();
            self.tracked.insert(
                key.to_string(),
                TrackedEntry {
                    detail_tag: tag.clone(),
                    last_content_sha256: "empty".to_string(),
                    parts: Vec::new(),
                    gen_kinds: HashMap::new(),
                },
            );
            return (tag, Vec::new());
        }

        let mut whole_hasher = Sha256::new();
        let mut part_hashes = Vec::with_capacity(parts.len());
        for p in parts {
            let h = p.content_sha256();
            whole_hasher.update(p.kind_tag().as_bytes());
            whole_hasher.update(b":");
            whole_hasher.update(h.as_bytes());
            whole_hasher.update(b"\n");
            part_hashes.push(h);
        }
        let whole_sha = whole_hasher.finalize_hex();

        if !is_running {
            let detail_tag = format!("sha256:{}", &whole_sha[..16]);
            let gens: Vec<String> = part_hashes
                .iter()
                .map(|h| format!("sha256:{}", &h[..16]))
                .collect();
            self.tracked.remove(key);
            return (detail_tag, gens);
        }

        // Running entry: detect strict prefix preservation vs non-prefix full replacement.
        let prev_entry = self.tracked.get(key).cloned();
        let mut next_parts = Vec::with_capacity(parts.len());
        let mut gens = Vec::with_capacity(parts.len());

        for (idx, part) in parts.iter().enumerate() {
            let cur_len = part.linear_byte_len();
            let cur_sha = &part_hashes[idx];
            let prev_part = prev_entry
                .as_ref()
                .and_then(|e| e.parts.get(idx))
                .filter(|pp| pp.kind == part.kind());

            let part_gen = if let Some(pp) = prev_part {
                let unchanged = cur_len == pp.last_len && cur_sha == &pp.last_sha256;
                let prefix_extended = cur_len > pp.last_len
                    && part.prefix_sha256_matches(pp.last_len, &pp.last_sha256);
                if unchanged || prefix_extended {
                    pp.part_generation.clone()
                } else {
                    self.next_live_token()
                }
            } else {
                self.next_live_token()
            };

            gens.push(part_gen.clone());
            next_parts.push(TrackedPart {
                kind: part.kind(),
                part_generation: part_gen,
                last_len: cur_len,
                last_sha256: cur_sha.clone(),
            });
        }

        let detail_tag = match prev_entry {
            Some(ref prev) if prev.last_content_sha256 == whole_sha => prev.detail_tag.clone(),
            _ => self.next_live_token(),
        };

        let mut gen_kinds = prev_entry
            .as_ref()
            .map(|e| e.gen_kinds.clone())
            .unwrap_or_default();
        if gen_kinds.len() > 64 {
            gen_kinds.clear();
        }
        for (p, g) in parts.iter().zip(gens.iter()) {
            gen_kinds.insert(g.clone(), p.kind());
        }

        self.enforce_tracker_cap();
        self.tracked.insert(
            key.to_string(),
            TrackedEntry {
                detail_tag: detail_tag.clone(),
                last_content_sha256: whole_sha,
                parts: next_parts,
                gen_kinds,
            },
        );
        (detail_tag, gens)
    }
}
