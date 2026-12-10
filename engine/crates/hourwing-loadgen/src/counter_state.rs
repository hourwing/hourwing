//! Rolling counter sums for consecutive generation windows. The checkpoint stores one little-endian
//! u64 per counter, in target, counter metric, and series order, at the final round of the window.

use crate::util;
use crate::workload::{SeriesKey, Workload, SCRAPE_INTERVAL_MS};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::Path;

const FILE: &str = "counter-state.bin";
const FORMAT: &str = "hourwing-counter-state/1";

pub struct CounterState {
    sums: Vec<u64>,
}

impl CounterState {
    pub fn open(w: &Workload, previous: Option<&Path>) -> Result<Self, String> {
        let file_bytes = u64::from(w.shape.targets)
            .checked_mul(u64::from(w.shape.counters))
            .and_then(|n| n.checked_mul(u64::from(w.shape.series_per_metric)))
            .and_then(|n| n.checked_mul(8))
            .and_then(|n| usize::try_from(n).ok())
            .filter(|&n| n <= isize::MAX as usize)
            .ok_or("counter state is too large")?;
        let sums = match (w.round_offset, previous) {
            (0, None) => vec![0; file_bytes / 8],
            (0, Some(_)) => return Err("round 0 cannot use --previous-window".into()),
            (_, None) => {
                return Err(
                    "nonzero --round-offset with --counter-state needs --previous-window".into(),
                )
            }
            (_, Some(dir)) => Self::load(w, dir, file_bytes)?,
        };
        Ok(Self { sums })
    }

    fn load(w: &Workload, dir: &Path, file_bytes: usize) -> Result<Vec<u64>, String> {
        let manifest_path = dir.join("manifest.json");
        let manifest: Value = serde_json::from_slice(
            &fs::read(&manifest_path).map_err(|e| format!("{}: {e}", manifest_path.display()))?,
        )
        .map_err(|e| format!("{}: {e}", manifest_path.display()))?;
        let next_round = manifest["round_offset"]
            .as_u64()
            .zip(manifest["rounds"].as_u64().filter(|&n| n != 0))
            .and_then(|(offset, rounds)| offset.checked_add(rounds));
        if manifest["format"] != "hourwing-loadgen/1"
            || next_round != Some(u64::from(w.round_offset))
        {
            return Err(
                "--previous-window must be a completed, contiguous generator window".into(),
            );
        }
        let state = &manifest["counter_state"];
        let sha = state["sha256"]
            .as_str()
            .ok_or("--previous-window has no counter state checksum")?;
        if *state != metadata(w, w.round_offset - 1, file_bytes, sha) {
            return Err(
                "--previous-window counter state metadata does not match this workload".into(),
            );
        }

        let path = dir.join(FILE);
        let file = File::open(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        let mut bytes = Vec::with_capacity(file_bytes);
        file.take(file_bytes as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        if bytes.len() != file_bytes {
            return Err(format!(
                "{}: expected {file_bytes} bytes, got {}",
                path.display(),
                bytes.len()
            ));
        }
        if util::hex(&Sha256::digest(&bytes)) != sha {
            return Err(format!(
                "{}: counter state SHA-256 mismatch",
                path.display()
            ));
        }
        Ok(bytes
            .chunks_exact(8)
            .map(|bytes| u64::from_le_bytes(bytes.try_into().unwrap()))
            .collect())
    }

    /// Advance by exactly one scrape. A continuing cycle adds a term only on even rounds.
    /// At a churn boundary the new series starts with the term for its birth epoch, even if
    /// the preceding round used the same epoch for the old series.
    pub fn advance(&mut self, w: &Workload, round: u32) {
        let absolute_round = w.round_offset + round;
        let new_epoch = absolute_round.is_multiple_of(2);
        let new_cycle = w
            .churn
            .is_some_and(|c| absolute_round.is_multiple_of(c.every));
        if self.sums.is_empty() || (!new_epoch && !new_cycle) {
            return;
        }
        let epoch = absolute_round / 2;
        let cycle = w.cycle(0, round);
        let churning_series = w.churning_per_metric() as usize;
        let spm = w.shape.series_per_metric as usize;
        let counters = w.shape.counters as usize;
        let update_count = if new_epoch { spm } else { churning_series };
        for (index, values) in self.sums.chunks_exact_mut(spm).enumerate() {
            let target = (index / counters) as u32;
            let metric = w.shape.gauges + (index % counters) as u32;
            for (series, sum) in values[..update_count].iter_mut().enumerate() {
                let churning = series < churning_series;
                if churning && new_cycle {
                    *sum = 0;
                }
                let key = SeriesKey {
                    target,
                    metric,
                    series: series as u32,
                    cycle: if churning { cycle } else { 0 },
                };
                *sum += w.counter_increment(key, epoch);
            }
        }
    }

    pub fn value(&self, w: &Workload, target: u32, metric: u32, series: u32, round: u32) -> f64 {
        if w.is_gauge(metric) {
            return w.value(target, metric, series, round);
        }
        let index = (target as usize * w.shape.counters as usize
            + (metric - w.shape.gauges) as usize)
            * w.shape.series_per_metric as usize
            + series as usize;
        self.sums[index] as f64
    }

    pub fn publish(&self, w: &Workload, dir: &Path) -> Result<Value, String> {
        let bytes: Vec<u8> = self.sums.iter().flat_map(|sum| sum.to_le_bytes()).collect();
        let tmp = dir.join("counter-state.bin.tmp");
        let path = dir.join(FILE);
        let mut file = File::create(&tmp).map_err(|e| format!("{}: {e}", tmp.display()))?;
        file.write_all(&bytes)
            .and_then(|()| file.sync_all())
            .map_err(|e| format!("{}: {e}", tmp.display()))?;
        fs::rename(&tmp, &path).map_err(|e| format!("{}: {e}", path.display()))?;
        Ok(metadata(
            w,
            w.round_offset + w.rounds - 1,
            bytes.len(),
            &util::hex(&Sha256::digest(&bytes)),
        ))
    }
}

fn metadata(w: &Workload, through_round: u32, file_bytes: usize, sha256: &str) -> Value {
    json!({
        "format": FORMAT,
        "through_round": through_round,
        "file_bytes": file_bytes,
        "sha256": sha256,
        "seed": w.seed,
        "batch": w.batch,
        "origin_ms": w.start_ms - i64::from(w.round_offset) * SCRAPE_INTERVAL_MS,
        "scrape_interval_ms": SCRAPE_INTERVAL_MS,
        "shape": {
            "targets": w.shape.targets,
            "gauges": w.shape.gauges,
            "counters": w.shape.counters,
            "series_per_metric": w.shape.series_per_metric,
        },
        "churn": w.churn.map(|c| json!({"every_rounds": c.every, "fraction_bits": c.fraction.to_bits()})),
    })
}
