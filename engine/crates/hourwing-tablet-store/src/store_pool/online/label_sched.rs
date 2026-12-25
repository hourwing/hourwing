// SPDX-License-Identifier: Apache-2.0
//! §4B label-page scheduler: accounts for `source + merged` total input rows
//! and transient builder heap bytes outside the pool lock, elevates aged sealed
//! generations, guarantees exclusive progress for oversized multi-run merges,
//! and coalesces each wave's distinct tablets into one shared anonymous backing.

use super::LABEL_ROWS_PER_STEP;
use hourwing_faultfs::{Fs, PageKind};
use hourwing_tablet_contract::ids::TabletId;
use hourwing_tablet_contract::label_index::LabelPagePlan;
use std::collections::{BTreeSet, VecDeque};
use std::path::Path;
use std::time::Instant;

const MIN_TRANSIENT_BYTE_BUDGET: usize = 2 << 20;
const MAX_TRANSIENT_BYTE_BUDGET: usize = 8 << 20;
pub(super) const STARVATION_WAIT_MS: u64 = 5_000;

/// Compute the per-step transient builder heap budget from the node's effective
/// label cache allowance (clamped to `[2 MiB, 8 MiB]`).
pub(super) fn transient_byte_budget(label_cache_bytes: Option<usize>) -> usize {
    label_cache_bytes.map_or(MAX_TRANSIENT_BYTE_BUDGET, |bytes| {
        (bytes / 8).clamp(MIN_TRANSIENT_BYTE_BUDGET, MAX_TRANSIENT_BYTE_BUDGET)
    })
}

/// Execute bounded waves of label page builds outside the storage pool lock.
///
/// Each wave selects distinct tablets whose `source + merged` total input rows
/// and transient builder heap bytes fit within the remaining step budget (with
/// exclusive progress for an oversized first task so wide merges never starve),
/// packs the wave into ONE shared anonymous backing (`PageKind::Label`), syncs
/// once, installs with dual `(pages, sealed.first)` verification, and enqueues
/// any follow-up generations for the next wave while budget remains.
#[allow(clippy::too_many_arguments)]
pub(super) fn run_label_paging_step<F: Fs>(
    fs: &F,
    root: &Path,
    mut queue: VecDeque<(TabletId, LabelPagePlan)>,
    byte_budget: usize,
    max_files: usize,
    label_after: &mut Option<TabletId>,
    label_failure: &mut Option<Instant>,
    before_sync: &mut dyn FnMut(),
) {
    if queue.is_empty() || max_files == 0 {
        return;
    }

    // Elevate any tablet whose oldest sealed generation has waited past the
    // starvation guard while preserving relative round-robin order within each tier.
    let mut aged = VecDeque::new();
    let mut normal = VecDeque::new();
    for item in queue.drain(..) {
        if item.1.cost().wait_age_ms >= STARVATION_WAIT_MS {
            aged.push_back(item);
        } else {
            normal.push_back(item);
        }
    }
    queue = aged;
    queue.extend(normal);

    let mut rows_left = LABEL_ROWS_PER_STEP;
    let mut bytes_left = byte_budget.max(MIN_TRANSIENT_BYTE_BUDGET);
    let mut files_left = max_files;
    let mut total_scheduled = 0usize;

    while files_left > 0 && !queue.is_empty() {
        let mut wave: Vec<(TabletId, LabelPagePlan)> = Vec::new();
        let mut wave_tablets: BTreeSet<TabletId> = BTreeSet::new();
        let mut wave_expected_bytes = 0usize;

        while files_left > 0 {
            let Some((id, plan)) = queue.front() else {
                break;
            };
            // Each tablet's next sealed generation depends on installing its
            // current head first, so keep at most one plan per tablet per wave.
            if wave_tablets.contains(id) {
                break;
            }
            let cost = plan.cost();
            let oversized = cost.total_input_rows > LABEL_ROWS_PER_STEP
                || cost.estimated_transient_bytes > byte_budget;
            let fits =
                cost.total_input_rows <= rows_left && cost.estimated_transient_bytes <= bytes_left;

            if !fits {
                // Guarantee exclusive progress when the head task itself exceeds
                // the step budget and nothing has run in this step yet.
                if total_scheduled == 0 && wave.is_empty() && oversized {
                    let Some((id, plan)) = queue.pop_front() else {
                        break;
                    };
                    rows_left = 0;
                    bytes_left = 0;
                    files_left = 0;
                    wave_expected_bytes =
                        wave_expected_bytes.saturating_add(cost.estimated_output_bytes);
                    wave_tablets.insert(id);
                    wave.push((id, plan));
                    break;
                }
                // Otherwise leave the head task first in line for the next step.
                break;
            }

            let Some((id, plan)) = queue.pop_front() else {
                break;
            };
            rows_left = rows_left.saturating_sub(cost.total_input_rows);
            bytes_left = bytes_left.saturating_sub(cost.estimated_transient_bytes);
            files_left -= 1;
            wave_expected_bytes = wave_expected_bytes.saturating_add(cost.estimated_output_bytes);
            wave_tablets.insert(id);
            wave.push((id, plan));
        }

        if wave.is_empty() {
            break;
        }

        before_sync();
        let writer = match fs.page_writer(root) {
            Ok(Some(writer)) => writer,
            Ok(None) => return,
            Err(_) => {
                *label_failure = Some(Instant::now());
                return;
            }
        };

        let mut batch = match writer.into_shared_batch(PageKind::Label) {
            Ok(batch) => batch,
            Err(_) => {
                *label_failure = Some(Instant::now());
                return;
            }
        };
        let ps = batch.page_size();
        let padded_expected = wave_expected_bytes.saturating_add(wave.len().saturating_mul(ps));
        if batch.preflight_batch(padded_expected).is_err() {
            *label_failure = Some(Instant::now());
            return;
        }

        let mut prepared = Vec::with_capacity(wave.len());
        for (id, plan) in wave {
            match plan.prepare_in_batch(&mut batch) {
                Ok(item) => {
                    *label_after = Some(id);
                    prepared.push((id, item));
                }
                Err(_) => {
                    *label_failure = Some(Instant::now());
                    return;
                }
            }
        }

        let files = match batch.seal() {
            Ok(files) => files,
            Err(_) => {
                *label_failure = Some(Instant::now());
                return;
            }
        };

        total_scheduled += prepared.len();
        for ((id, item), file) in prepared.into_iter().zip(files) {
            if let Some(next_plan) = item.install_and_next(file) {
                queue.push_back((id, next_plan));
            }
        }
    }
}
