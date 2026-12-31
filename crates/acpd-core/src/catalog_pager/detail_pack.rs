//! Budget-constrained forward packer shared by `session.entry.detail.result` and
//! `approval.requested` inline detail page 1 (`ADR 0007 §4.5, §4.7`).

use crate::hub::{DetailPageCursor, DetailPageItem};

use super::detail_part::RawDetailPart;

pub(super) fn pack_detail_parts_into_budget<F>(
    parts: &[(RawDetailPart, String)],
    start_part_idx: usize,
    start_offset: usize,
    mut first_item_replaced: bool,
    fail_on_empty_overflow: bool,
    fits_page: F,
) -> Result<(Vec<DetailPageItem>, Option<DetailPageCursor>), crate::hub::CatalogErrorCode>
where
    F: Fn(Vec<DetailPageItem>, Option<DetailPageCursor>) -> bool,
{
    let mut items: Vec<DetailPageItem> = Vec::new();
    let mut next_cursor: Option<DetailPageCursor> = None;
    let mut cur_part_idx = start_part_idx;
    let mut cur_offset = start_offset;

    while cur_part_idx < parts.len() {
        let (ref part, ref gen_token) = parts[cur_part_idx];
        let replaced = first_item_replaced;
        first_item_replaced = false;

        let total_part_bytes = part.linear_byte_len();
        if cur_offset == total_part_bytes && cur_part_idx + 1 < parts.len() && items.is_empty() {
            cur_part_idx += 1;
            cur_offset = 0;
            continue;
        }

        let part_index_u32 = cur_part_idx as u32;
        let next_after_part = if cur_part_idx + 1 < parts.len() {
            Some(DetailPageCursor {
                part_index: (cur_part_idx + 1) as u32,
                part_generation: parts[cur_part_idx + 1].1.clone(),
                byte_offset: 0,
            })
        } else {
            None
        };

        if part.can_emit_single_remaining_item(cur_offset) {
            let full_item =
                part.build_full_remaining_item(part_index_u32, gen_token, replaced, cur_offset);
            let mut trial_items = items.clone();
            trial_items.push(full_item.clone());
            if fits_page(trial_items, next_after_part.clone()) {
                items.push(full_item);
                cur_part_idx += 1;
                cur_offset = 0;
                next_cursor = next_after_part;
                continue;
            }
        }

        if !items.is_empty() && !part.is_sliceable() {
            next_cursor = Some(DetailPageCursor {
                part_index: part_index_u32,
                part_generation: gen_token.clone(),
                byte_offset: cur_offset as u64,
            });
            break;
        }

        if part.is_sliceable() {
            if let Some((sliced_item, new_offset, part_done)) = part.slice_forward_fitting(
                part_index_u32,
                gen_token,
                replaced,
                cur_offset,
                |cand_item, cand_offset, done| {
                    let cand_next = if !done {
                        Some(DetailPageCursor {
                            part_index: part_index_u32,
                            part_generation: gen_token.clone(),
                            byte_offset: cand_offset as u64,
                        })
                    } else if cur_part_idx + 1 < parts.len() {
                        Some(DetailPageCursor {
                            part_index: (cur_part_idx + 1) as u32,
                            part_generation: parts[cur_part_idx + 1].1.clone(),
                            byte_offset: 0,
                        })
                    } else {
                        None
                    };
                    let mut cand_items = items.clone();
                    cand_items.push(cand_item);
                    fits_page(cand_items, cand_next)
                },
            ) {
                items.push(sliced_item);
                if !part_done {
                    next_cursor = Some(DetailPageCursor {
                        part_index: part_index_u32,
                        part_generation: gen_token.clone(),
                        byte_offset: new_offset as u64,
                    });
                    break;
                }
                cur_part_idx += 1;
                cur_offset = 0;
                next_cursor = next_after_part;
                continue;
            }
        }

        if !items.is_empty() || !fail_on_empty_overflow {
            next_cursor = Some(DetailPageCursor {
                part_index: part_index_u32,
                part_generation: gen_token.clone(),
                byte_offset: cur_offset as u64,
            });
            break;
        }
        return Err(crate::hub::CatalogErrorCode::PayloadTooLarge);
    }

    Ok((items, next_cursor))
}
