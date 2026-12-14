// SPDX-License-Identifier: Apache-2.0

//! Reuse one small instant partial per tablet. The storage token proves the
//! data is unchanged. The plan must still match exactly. Range queries keep
//! their normal series-step accounting and never consult this cache.

use super::*;
use hourwing_tablet_store::part_pages::PartialCharge;
use hourwing_tablet_store::store_pool::RateWindow;
use std::sync::Weak;

const MAX_ENTRY: usize = 8 << 10;

struct Saved {
    input: Weak<RateWindow>,
    last_used: Instant,
    expression: Box<str>,
    ts: i64,
    lookback: i64,
    subquery_step: i64,
    use_start_timestamps: bool,
    batch: Box<[u8]>,
    _held: PartialCharge,
}

#[derive(Default)]
pub(in crate::runtime) struct RateReplies {
    by_tablet: Mutex<BTreeMap<TabletId, Box<Saved>>>,
    hits: AtomicU64,
}

impl RateReplies {
    pub(in crate::runtime::product) fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    pub(super) fn read(
        &self,
        window: &Weak<RateWindow>,
        request: &RateRequest,
        held: &mut QueryReservation,
    ) -> Result<Option<Vec<u8>>, QueryBusy> {
        let mut saved = self.by_tablet.lock();
        let Some(entry) = saved.get_mut(&request.tablet) else {
            return Ok(None);
        };
        if !entry.input.ptr_eq(window)
            || entry.expression.as_ref() != request.expression
            || entry.ts != request.ts
            || entry.lookback != request.lookback
            || entry.subquery_step != request.subquery_step
            || entry.use_start_timestamps != request.use_start_timestamps
        {
            return Ok(None);
        }
        held.add(entry.batch.len())?;
        entry.last_used = Instant::now();
        self.hits.fetch_add(1, Ordering::Relaxed);
        Ok(Some(entry.batch.to_vec()))
    }

    pub(super) fn save(&self, window: &Weak<RateWindow>, request: &RateRequest, batch: &[u8]) {
        // Allow for the weak allocation and map node, even for a sparse map.
        let bytes = 512 + size_of::<Saved>() + request.expression.len() + batch.len();
        if bytes > MAX_ENTRY {
            return;
        }
        let mut saved = self.by_tablet.lock();
        // Storage alone owns the strong reference between saves. A slow
        // scan cannot displace a newer window that has already finished.
        let Some(current) = window.upgrade() else {
            return;
        };
        saved.remove(&request.tablet);
        let Some(held) = current
            .charge_partial(bytes)
            .or_else(|| {
                saved.retain(|_, entry| entry.input.strong_count() > 0);
                current.charge_partial(bytes)
            })
            .or_else(|| {
                let (&oldest, _) = saved.iter().min_by_key(|(_, entry)| entry.last_used)?;
                saved.remove(&oldest);
                current.charge_partial(bytes)
            })
        else {
            return;
        };
        saved.insert(
            request.tablet,
            Box::new(Saved {
                input: window.clone(),
                last_used: Instant::now(),
                expression: request.expression.as_str().into(),
                ts: request.ts,
                lookback: request.lookback,
                subquery_step: request.subquery_step,
                use_start_timestamps: request.use_start_timestamps,
                batch: batch.into(),
                _held: held,
            }),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_faultfs::CrashFs;
    use hourwing_tablet_contract::SimClock;

    #[test]
    fn partials_cannot_reuse_other_plans_or_displace_a_newer_window() {
        let mut pool = PersistentTabletPool::open(
            CrashFs::new(),
            "/rate",
            Arc::new(SimClock::default()),
            TabletPoolConfig {
                page_cache_bytes: 32 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        let group = ScopeGroupId::SHARED;
        let epoch = Epoch(1);
        for (tablet, first) in [(TabletId(1), 0), (TabletId(2), 64)] {
            let slots = SlotRange::new(first, first + 63).unwrap();
            pool.register_tablet(TabletRegistration::standard(
                group,
                tablet,
                slots,
                epoch,
                TabletRole::Primary,
                CoverageManifest::new_full(group, tablet, slots, epoch),
            ))
            .unwrap();
        }
        let mut request = RateRequest {
            expression: "sum(rate(x_total[5m]))".into(),
            ts: RATE_WINDOW_MS,
            grid: None,
            lookback: 300_000,
            subquery_step: 60_000,
            use_start_timestamps: false,
            group,
            tablet: TabletId(1),
            scope: ScopeId(2),
            minimum: ReadWatermark::new(epoch, TabletSeq(0)),
            range: TimeRange::inclusive(0, RATE_WINDOW_MS).unwrap(),
            remaining_ns: 1_000_000_000,
        };
        let pin = |r: &RateRequest| {
            pool.pin_instant_rate_read(r.tablet, r.scope, r.minimum, r.range)
                .unwrap()
                .window()
                .unwrap()
        };
        let replies = RateReplies::default();
        let memory = QueryMemory::new(16);
        let read = |window: &Weak<RateWindow>, r: &RateRequest| {
            replies.read(window, r, &mut memory.reservation()).unwrap()
        };
        let old = pin(&request);
        replies.save(&old, &request, &[1, 2]);
        assert!(replies
            .read(&old, &request, &mut QueryMemory::new(1).reservation())
            .is_err());
        assert_eq!(read(&old, &request), Some(vec![1, 2]));
        request.use_start_timestamps = true;
        assert_eq!(read(&old, &request), None);
        request.use_start_timestamps = false;
        request.lookback -= 1;
        assert_eq!(read(&old, &request), None);
        request.lookback += 1;
        request.scope = ScopeId(3);
        let current = pin(&request);
        assert_eq!(read(&current, &request), None);
        replies.save(&current, &request, &[7, 9]);
        // A slower request for the former scope finished out of order.
        request.scope = ScopeId(2);
        replies.save(&old, &request, &[1, 2]);
        request.scope = ScopeId(3);
        assert_eq!(read(&current, &request), Some(vec![7, 9]));
        replies.save(&current, &request, &[0; MAX_ENTRY]);
        assert_eq!(read(&current, &request), Some(vec![7, 9]));
        // Only one entry fits. Tablet 1 remains valid but cannot own
        // the entire budget indefinitely.
        request.tablet = TabletId(2);
        let second = pin(&request);
        replies.save(&second, &request, &[6]);
        assert_eq!(read(&second, &request), Some(vec![6]));
        request.tablet = TabletId(1);
        assert_eq!(read(&current, &request), None);
        assert!(pool.part_pages_stats().partial_bytes <= 1024);
        drop(replies);
        assert_eq!(pool.part_pages_stats().partial_bytes, 0);
    }
}
