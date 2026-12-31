//! Unified 256 KiB envelope-inclusive Catalog/Detail projector and paginator (`ADR 0007`).
//!
//! Used exclusively on the `acpd-daemon` network relay boundary while keeping in-process
//! `acpd-ffi` persistence events (`TranscriptEntry`, `SessionSnapshotEvent`, `SessionDelta`)
//! completely untouched.
//!
//! ## Internal Architecture (Strict Acyclic DAG)
//!
//! - **Layer 0 (Pure Leaf Primitives):** `wire_budget`, `assets`, `diff_summary`, `portal`.
//! - **Layer 1 (Detail Engine & Tag Tracker):** `detail_part`, `detail_extract`, `detail_pack`,
//!   `tag_tracker`.
//! - **Layer 2 (Entry Projection):** `entry_projection`.
//! - **Layer 3 (Orthogonal Pagers):** `catalog_page`, `detail_page`, `approval`, `delta`.

mod approval;
mod assets;
mod catalog_page;
mod delta;
mod detail_extract;
mod detail_pack;
mod detail_page;
mod detail_part;
mod diff_summary;
mod entry_projection;
mod portal;
mod tag_tracker;
mod wire_budget;

pub use assets::{dedup_raw_output_exact_images, resolve_entry_asset, ResolvedEntryAsset};
pub use detail_page::DetailSourceRef;
pub use tag_tracker::CatalogProjectionState;
pub use wire_budget::{
    EnvelopeShell, DEFAULT_CATALOG_PAGE_MAX_ENTRIES, HARD_CATALOG_PAGE_MAX_ENTRIES,
};
