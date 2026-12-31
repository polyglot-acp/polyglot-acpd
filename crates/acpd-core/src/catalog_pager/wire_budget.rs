//! Wire-budget constants, outer `Envelope` byte measurement, and UTF-8 scalar-boundary
//! binary search primitives shared across catalog and detail pagers (`ADR 0007`).

use serde::Serialize;
use serde_json::Value;

use crate::hub::Envelope;

/// Default maximum catalog entries that the pager emits per `session.entries.page` response (`ADR 0007 §4.3`).
pub const DEFAULT_CATALOG_PAGE_MAX_ENTRIES: u32 = 80;

/// Hard upper bound that clamps `maxEntries` on `session.entries.page` requests (`ADR 0007 §4.3`).
pub const HARD_CATALOG_PAGE_MAX_ENTRIES: u32 = 200;

/// Envelope header template that measures exact serialized outer [`Envelope`] UTF-8 wire sizes (`ADR 0007 §4.3`).
#[derive(Debug, Clone)]
pub struct EnvelopeShell {
    /// Envelope `id` string copied verbatim into measured outer frames.
    pub id: String,
    /// Envelope `type` string (e.g. `"session.snapshot"`, `"session.entries.page.result"`).
    pub message_type: String,
    /// Envelope UTC RFC 3339 `timestamp` copied verbatim into measured outer frames.
    pub timestamp: String,
    /// Optional owning `nodeId` stamped onto measured outer frames.
    pub node_id: Option<String>,
    /// Optional request `correlationId` stamped onto measured outer frames.
    pub correlation_id: Option<String>,
}

impl EnvelopeShell {
    /// Wraps `payload` in an [`Envelope`] using this shell's header fields.
    pub fn wrap<P: Serialize>(&self, payload: &P) -> Envelope {
        let mut env = Envelope::new(
            self.id.clone(),
            self.message_type.clone(),
            self.timestamp.clone(),
            serde_json::to_value(payload).unwrap_or(Value::Null),
        );
        env.node_id = self.node_id.clone();
        env.correlation_id = self.correlation_id.clone();
        env
    }

    /// Returns the exact serialized UTF-8 byte length of the outer [`Envelope`] wrapping `payload`.
    pub fn encoded_len<P: Serialize>(&self, payload: &P) -> usize {
        let env = self.wrap(payload);
        serde_json::to_vec(&env)
            .map(|v| v.len())
            .unwrap_or(usize::MAX)
    }
}

/// Binary-searches the largest valid UTF-8 `end > start` in `text` for which `fits(end, end == text.len())` holds.
pub(super) fn binary_search_forward_end<F>(
    text: &str,
    start: usize,
    fits: F,
) -> Option<(usize, bool)>
where
    F: Fn(usize, bool) -> bool,
{
    if start >= text.len() {
        return fits(start, true).then_some((start, true));
    }
    let mut lo = start;
    let mut hi = text.len();
    let mut best: Option<usize> = None;

    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        let aligned = align_char_boundary_down(text, mid, lo);
        if aligned <= lo {
            // `mid` fell inside the UTF-8 scalar immediately following `lo`.
            // Probe that single scalar; if it fits, advance `lo`, otherwise we found the exact maximum.
            let next_char = text[lo..]
                .chars()
                .next()
                .map(|c| lo + c.len_utf8())
                .unwrap_or(text.len());
            if next_char <= hi && fits(next_char, next_char == text.len()) {
                best = Some(next_char);
                lo = next_char;
                continue;
            }
            break;
        }
        if fits(aligned, aligned == text.len()) {
            best = Some(aligned);
            lo = aligned;
        } else {
            hi = aligned.saturating_sub(1);
        }
    }

    best.map(|end| (end, end == text.len()))
}

pub(super) fn align_char_boundary_down(s: &str, mut idx: usize, floor: usize) -> usize {
    idx = idx.min(s.len());
    while idx > floor && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

pub(super) fn align_char_boundary_up(s: &str, mut idx: usize, ceil: usize) -> usize {
    let cap = ceil.min(s.len());
    while idx < cap && !s.is_char_boundary(idx) {
        idx += 1;
    }
    idx
}
