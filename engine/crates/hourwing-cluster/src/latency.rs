// SPDX-License-Identifier: Apache-2.0
//! Process-wide timings. Only a fixed list of labels is allowed here. RPC time
//! includes work on the other node, so individual stages must not be summed.
use hourwing_faultfs::latency::{
    Histogram, BOUNDS_US, DATA_SYNC, FULL_SYNC, SESSION_SYNC_WAIT, SESSION_WRITE_WAIT,
};
use hourwing_tablet_store::wal::WAL_PREFIX_WAIT;
use std::fmt::Write;

macro_rules! stages {
    ($($stage:ident => $label:literal),+ $(,)?) => {
        $(pub(crate) static $stage: Histogram=Histogram::new();)+
        fn stages()->impl Iterator<Item=(&'static str,&'static Histogram)>{
            [
                $(($label, &$stage),)+
                ("session_write_wait", &SESSION_WRITE_WAIT),
                ("session_sync_wait", &SESSION_SYNC_WAIT),
                ("wal_prefix_wait", &WAL_PREFIX_WAIT),
                ("sync_data", &DATA_SYNC),
                ("sync_all", &FULL_SYNC),
            ].into_iter()
        }
    }
}

stages! {
    WRITE => "write",
    QUERY => "query",
    DECODE => "decode_route",
    SERIES_ROUTE => "series_route",
    BODY_DIGEST => "body_digest",
    SORT_DIGEST => "sort_digest",
    PRIMARY_QUEUE => "primary_queue",
    PRIMARY_GROUP => "primary_group",
    PRIMARY_LOCK_WAIT => "primary_prepare_wait",
    PRIMARY_PREPARE => "primary_prepare",
    PRIMARY_RESOLVE => "primary_resolve",
    PRIMARY_PUBLISH => "primary_publish",
    WAL_GATE => "wal_gate",
    PRIMARY_FLUSH => "primary_flush",
    REPLICA_RPC => "replica_rpc",
    REPLICA_LOCK_WAIT => "replica_prepare_wait",
    REPLICA_PREPARE => "replica_prepare",
    REPLICA_FLUSH => "replica_flush",
    COMMIT_FLUSH => "commit_flush",
    WRITE_VERIFY => "write_verify",
    VERIFY_ROUTING => "verify_routing",
    VERIFY_LOCK_WAIT => "verify_lock_wait",
    REPAIR_WAIT => "repair_wait",
    PROMOTION_BUILD => "promotion_build",
    ROLE_INSTALL => "role_install",
    ENROLL_INSTALL => "enroll_install",
    PAGE_INSTALL => "backfill_install",
    COPY => "backfill_page",
    THROTTLE => "backfill_throttle",
    RETRY => "retry_wait",
}

pub(crate) fn append(out: &mut String) {
    let _ = writeln!(out, "# TYPE hourwing_operation_seconds histogram");
    for (stage, bins) in stages() {
        let counts = bins.cumulative();
        if counts[BOUNDS_US.len()] == 0 {
            continue;
        }
        for (us, count) in BOUNDS_US.iter().zip(counts) {
            let _ = writeln!(
                out,
                "hourwing_operation_seconds_bucket{{stage=\"{stage}\",le=\"{}\"}} {count}",
                *us as f64 / 1e6
            );
        }
        let count = counts[BOUNDS_US.len()];
        let _ = writeln!(
            out,
            "hourwing_operation_seconds_bucket{{stage=\"{stage}\",le=\"+Inf\"}} {count}"
        );
        let _ = writeln!(
            out,
            "hourwing_operation_seconds_sum{{stage=\"{stage}\"}} {}",
            bins.sum_seconds()
        );
        let _ = writeln!(
            out,
            "hourwing_operation_seconds_count{{stage=\"{stage}\"}} {count}"
        );
    }
    let _ = writeln!(out, "# TYPE hourwing_operation_max_seconds gauge");
    for (stage, bins) in stages() {
        let _ = writeln!(
            out,
            "hourwing_operation_max_seconds{{stage=\"{stage}\"}} {}",
            bins.max_seconds()
        );
    }
    let _ = writeln!(
        out,
        "# HELP hourwing_storage_slow_syncs_total File and directory syncs taking over 100 ms."
    );
    let _ = writeln!(out, "# TYPE hourwing_storage_slow_syncs_total counter");
    let _ = writeln!(out, "hourwing_storage_slow_syncs_total {}", slow_syncs());
}

pub(crate) fn slow_syncs() -> u64 {
    DATA_SYNC.slow_syncs() + FULL_SYNC.slow_syncs()
}

pub(crate) fn summary() -> serde_json::Value {
    let maxima: std::collections::BTreeMap<_, _> = stages()
        .map(|(name, h)| (name, h.max_seconds() * 1000.0))
        .collect();
    serde_json::json!({"max_ms":maxima,"slow_syncs":slow_syncs()})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_waits_use_separate_operation_histograms() {
        let waits = [
            ("verify_routing", &VERIFY_ROUTING),
            ("verify_lock_wait", &VERIFY_LOCK_WAIT),
            ("session_write_wait", &SESSION_WRITE_WAIT),
            ("session_sync_wait", &SESSION_SYNC_WAIT),
            ("wal_prefix_wait", &WAL_PREFIX_WAIT),
        ];
        for (stage, bins) in waits {
            assert!(stages().any(|(name, h)| name == stage && std::ptr::eq(h, bins)));
            bins.observe(std::time::Duration::from_micros(10));
        }
        let mut metrics = String::new();
        append(&mut metrics);
        for (stage, _) in waits {
            let label = format!("stage=\"{stage}\"");
            for suffix in [
                "seconds_bucket",
                "seconds_sum",
                "seconds_count",
                "max_seconds",
            ] {
                assert!(metrics.contains(&format!("hourwing_operation_{suffix}{{{label}")));
            }
        }
    }

    #[test]
    fn exposes_cumulative_stages_with_bounded_labels() {
        PRIMARY_QUEUE.observe(std::time::Duration::from_millis(1));
        let mut metrics = String::new();
        append(&mut metrics);
        let lines: Vec<_> = metrics
            .lines()
            .filter(|s| s.contains("stage=\"primary_queue\""))
            .collect();
        assert_eq!(lines.len(), BOUNDS_US.len() + 4);
        assert!(lines[BOUNDS_US.len()].contains("le=\"+Inf\""));
        assert_eq!(
            lines[BOUNDS_US.len()].split_whitespace().last(),
            lines[BOUNDS_US.len() + 2].split_whitespace().last()
        );
        assert!(metrics.contains("hourwing_storage_slow_syncs_total "));
    }
}
