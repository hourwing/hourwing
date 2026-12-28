// SPDX-License-Identifier: Apache-2.0

use super::*;
use hourwing_tablet_store::store_pool::cold_index::window::entity::metrics::ColdPodMetricsEstimate;

pub(super) fn compare_estimate(estimate: ColdPodMetricsEstimate, batch: &ColdPodMetrics<'_>) {
    // Exhaustive: the caller gets neither the planner's parts nor series data.
    let ColdPodMetricsEstimate {
        covered_l1,
        recovery,
        query,
        total,
    } = estimate;
    assert_eq!(covered_l1, batch.covered_l1.range);
    assert_eq!(recovery, batch.recovery);
    assert_eq!(query, batch.query);
    assert_eq!(total.gets, batch.recovery.gets + batch.query.gets);
    assert_eq!(total.bytes, batch.recovery.bytes + batch.query.bytes);
}

#[test]
fn preview_twice_then_read_the_same_shared_union() {
    let mut store = Restart::new();
    let history = history();
    let mut budget = BUDGET;
    let bytes = store.expected[0].1 + store.expected[1].1;
    budget.objects = ArchiveBudget {
        parts: 4,
        bytes: 2 * bytes,
    };
    let prepare = |budget| {
        ColdPodMetricsRead::prepare(&store.pool, &history, &policy(OLD), request(OLD), budget)
            .unwrap()
    };
    let mut short = budget;
    short.objects.bytes -= 1;
    assert!(prepare(short).estimate(&store.pool).is_err());
    let plan = prepare(budget);
    let estimate = plan.estimate(&store.pool).unwrap();
    assert_eq!(estimate, plan.estimate(&store.pool).unwrap());
    store.expect_gets(&[]);
    assert_eq!(estimate.total.gets, 4);
    assert_eq!(estimate.total.bytes, (2 * bytes) as u64);
    let batch = store.read(plan).unwrap();
    store.expect_gets(&[1, 2, 1, 2]);
    assert_eq!(batch.work.candidates, 3 * batch.work.selections);
    compare_estimate(estimate, &batch);
}

#[test]
fn preview_does_not_pin_a_directory_or_disclose_missing_part_ids() {
    let mut store = Restart::new();
    let history = history();
    let plan =
        ColdPodMetricsRead::prepare(&store.pool, &history, &policy(OLD), request(OLD), BUDGET)
            .unwrap();
    let id = store.pool.lock().l1_parts(TABLET).unwrap()[1].part_id;
    let path = store.root.path().join(l1_part_filename(id));
    let saved = path.with_extension("saved");
    fs::rename(&path, &saved).unwrap();
    assert_eq!(
        plan.estimate(&store.pool).unwrap_err(),
        ColdPodError::from(ContractError::StorageIo(
            "cold Pod metadata unavailable".into()
        ))
    );
    fs::rename(saved, path).unwrap();
    let _estimate = plan.estimate(&store.pool).unwrap();
    // The committed cut and sealed parts stay unchanged.
    append(
        &mut store.pool.lock(),
        OWNER.scope,
        &[LATER],
        &[(LATER, 11)],
        false,
    );
    assert_eq!(
        plan.estimate(&store.pool).unwrap_err(),
        ColdPodError::StaleSnapshot
    );
    assert_eq!(store.read(plan).unwrap_err(), ColdPodError::StaleSnapshot);
    store.expect_gets(&[]);
}
