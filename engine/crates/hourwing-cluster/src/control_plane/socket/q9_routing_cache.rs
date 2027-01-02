// SPDX-License-Identifier: Apache-2.0
//! Q9 (task 484) deterministic reproduction for production [`RoutingCache`] + [`SimClock`].
//!
//! Separates gateway routing-cache lag (leader -> gateway cache hit vs explicit `fetch_now`)
//! from storage-to-leader heartbeat under-reporting, and checks claim adoption vs expiry when
//! a freshly elected leader has not yet received heartbeats.

use super::*;

const SECOND_NS: u64 = 1_000_000_000;

fn state_with_watermarks(
    healthy: bool,
    leased: bool,
    primary_seq: u64,
    secondary_seq: u64,
    valid_for_ns: u64,
) -> RoutingState {
    let mut catalog = CpReplicatedCatalog::default();
    catalog
        .insert_tablet_spec(&SerTabletSpec {
            scope_group: 0,
            tablet_id: 1,
            slot_start: 0,
            slot_end_inclusive: SlotRange::ALL.end_inclusive,
            epoch: 1,
            primary: 1,
            secondary: Some(2),
        })
        .unwrap();
    for node in 1..=2 {
        catalog.storage_nodes.insert(node, true);
    }
    RoutingState {
        catalog,
        reconfiguring: false,
        healthy: [(NodeId(1), healthy), (NodeId(2), healthy)]
            .into_iter()
            .collect(),
        watermarks: vec![
            ((ScopeGroupId::SHARED, TabletId(1), NodeId(1)), primary_seq),
            (
                (ScopeGroupId::SHARED, TabletId(1), NodeId(2)),
                secondary_seq,
            ),
        ],
        leases: vec![((TabletId(1), Epoch(1), NodeId(1)), leased)],
        valid_for_ns,
    }
}

fn tablet1_seqs(snapshot: &RoutingTableSnapshot) -> (u64, u64, bool, bool) {
    let route = &snapshot
        .group_topology(ScopeGroupId::SHARED)
        .unwrap()
        .tablets()[0];
    let sec_seq = route.secondary.as_ref().unwrap().committed_seq.0;
    (
        route.primary.committed_seq.0,
        sec_seq,
        route.primary.healthy,
        route.primary.read_lease_valid,
    )
}

#[test]
fn q9_routing_cache_hit_vs_fetch_now_separates_cache_lag() {
    let clock = SimClock::new(10 * SECOND_NS);
    let timing = LeaseTimingConfig::default();
    let cache = RoutingCache::default();
    let leader_seq = AtomicU64::new(0);
    let fetches = AtomicU64::new(0);

    let fetch_leader = || {
        fetches.fetch_add(1, Ordering::SeqCst);
        let seq = leader_seq.load(Ordering::SeqCst);
        Ok(FetchedRouting {
            sent: clock.now(),
            state: state_with_watermarks(true, true, seq, seq, 5 * SECOND_NS),
        })
    };

    // 1. Seed the gateway cache at t=10s while the control-plane leader still reports 0.
    let seeded = cache.get(&clock, 0, timing, fetch_leader).unwrap();
    assert_eq!(fetches.load(Ordering::SeqCst), 1);
    assert_eq!(tablet1_seqs(&seeded), (0, 0, true, true));

    // 2. Leader receives storage heartbeats and advances volatile watermarks to 1
    //    (catalog_version stays 1 because heartbeats commit 0 Raft log entries).
    leader_seq.store(1, Ordering::SeqCst);

    // 3a. Within ROUTING_MIN_REFRESH_NS (50ms), even request_refresh() still serves cached 0.
    clock.advance_ns(10_000_000); // +10ms < 50ms
    cache.request_refresh();
    let hit_after_early_invalidate = cache.get(&clock, 0, timing, fetch_leader).unwrap();
    assert_eq!(
        fetches.load(Ordering::SeqCst),
        1,
        "within ROUTING_MIN_REFRESH_NS cache.get must not hit leader"
    );
    let (early_pri, early_sec, _, _) = tablet1_seqs(&hit_after_early_invalidate);
    assert_eq!((early_pri, early_sec), (0, 0));

    // 3b. On a fresh cache seeded at 0 without request_refresh(), at +500ms (< ROUTING_REFRESH_NS=1s),
    //     compare cache.get() (cache hit) vs cache.fetch_now() at the exact same clock instant.
    let clock2 = SimClock::new(10 * SECOND_NS);
    let cache2 = RoutingCache::default();
    let leader_seq2 = AtomicU64::new(0);
    let fetches2 = AtomicU64::new(0);
    let fetch_leader2 = || {
        fetches2.fetch_add(1, Ordering::SeqCst);
        let seq = leader_seq2.load(Ordering::SeqCst);
        Ok(FetchedRouting {
            sent: clock2.now(),
            state: state_with_watermarks(true, true, seq, seq, 5 * SECOND_NS),
        })
    };

    let seeded2 = cache2.get(&clock2, 0, timing, fetch_leader2).unwrap();
    assert_eq!(fetches2.load(Ordering::SeqCst), 1);
    assert_eq!(tablet1_seqs(&seeded2), (0, 0, true, true));

    leader_seq2.store(1, Ordering::SeqCst);
    clock2.advance_ns(500_000_000); // +500ms < ROUTING_REFRESH_NS (1s)

    let cached_hit = cache2.get(&clock2, 0, timing, fetch_leader2).unwrap();
    assert_eq!(
        fetches2.load(Ordering::SeqCst),
        1,
        "within ROUTING_REFRESH_NS cache.get must be a pure cache hit"
    );
    let (hit_pri, hit_sec, _, _) = tablet1_seqs(&cached_hit);
    assert_eq!(
        (hit_pri, hit_sec),
        (0, 0),
        "precondition: cache hit must lag behind leader=1"
    );

    let fetched_now = cache2.fetch_now(&clock2, timing, fetch_leader2).unwrap();
    assert_eq!(
        fetches2.load(Ordering::SeqCst),
        2,
        "fetch_now must bypass fresh cache and consult leader"
    );
    let (now_pri, now_sec, _, _) = tablet1_seqs(&fetched_now);
    assert_eq!((now_pri, now_sec), (1, 1));

    let cache_lag_primary = leader_seq2.load(Ordering::SeqCst) - hit_pri;
    let cache_lag_secondary = leader_seq2.load(Ordering::SeqCst) - hit_sec;
    let fetch_now_delta_primary = now_pri - hit_pri;
    let fetch_now_delta_secondary = now_sec - hit_sec;
    assert_eq!((cache_lag_primary, cache_lag_secondary), (1, 1));
    assert_eq!((fetch_now_delta_primary, fetch_now_delta_secondary), (1, 1));

    // Subsequent cache.get() immediately reflects the newly installed 1 without extra RPC.
    let post_hit = cache2.get(&clock2, 0, timing, fetch_leader2).unwrap();
    assert_eq!(fetches2.load(Ordering::SeqCst), 2);
    assert_eq!(tablet1_seqs(&post_hit), (1, 1, true, true));

    // 4. Verify claim adoption vs expiry when a newly elected leader has empty volatile state (0):
    //    - While earlier claims are still valid, fetch_now adopts healthy/lease and keeps max watermark 1.
    //    - Once earlier claims expire, fetch_now reflects the new leader's unheated state (0, false, false).
    let valid_end = 10 * SECOND_NS + 500_000_000 + local_validity_ns(timing, 5 * SECOND_NS);
    clock2.advance_ns(valid_end - clock2.now().0 - 1);
    let borrowed = cache2
        .fetch_now(&clock2, timing, || {
            fetches2.fetch_add(1, Ordering::SeqCst);
            Ok(FetchedRouting {
                sent: clock2.now(),
                state: state_with_watermarks(false, false, 0, 0, 5 * SECOND_NS),
            })
        })
        .unwrap();
    assert_eq!(fetches2.load(Ordering::SeqCst), 3);
    assert_eq!(
        tablet1_seqs(&borrowed),
        (1, 1, true, true),
        "before earlier valid_until, adopt_claims preserves healthy/lease and max watermark"
    );

    clock2.advance_ns(1);
    let expired = cache2
        .fetch_now(&clock2, timing, || {
            fetches2.fetch_add(1, Ordering::SeqCst);
            Ok(FetchedRouting {
                sent: clock2.now(),
                state: state_with_watermarks(false, false, 0, 0, 5 * SECOND_NS),
            })
        })
        .unwrap();
    assert_eq!(fetches2.load(Ordering::SeqCst), 4);
    assert_eq!(
        tablet1_seqs(&expired),
        (0, 0, false, false),
        "at/after earlier valid_until, no stale claims may be borrowed"
    );

    eprintln!(
        "[Q9-1B] leader_seq=1 cache_hit=({hit_pri},{hit_sec}) fetch_now=({now_pri},{now_sec}) \
         segment2_cache_lag=({cache_lag_primary},{cache_lag_secondary}) \
         early_invalidate_10ms_hit=({early_pri},{early_sec}) \
         borrowed_before_expiry={:?} after_expiry={:?}",
        tablet1_seqs(&borrowed),
        tablet1_seqs(&expired)
    );
}
