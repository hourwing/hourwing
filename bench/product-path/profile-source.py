"""Instrument an isolated R-02 source export with request ACKs and optional pool timings."""

import argparse
from pathlib import Path

from telemetry import POOL_LOCK_BOUNDS_US

METER = """
const R02_LIMIT_US: &[u64] = &[BOUNDS_US];
const R02_BUCKETS: usize = R02_LIMIT_US.len() + 1;

struct R02Pool<T> {
    raw: Mutex<T>,
    wait: [AtomicU64; R02_BUCKETS],
    held: [AtomicU64; R02_BUCKETS],
}

impl<T> R02Pool<T> {
    fn new(value: T) -> Self {
        Self { raw: Mutex::new(value), wait: Default::default(), held: Default::default() }
    }

    fn lock(&self) -> R02Guard<'_, T> {
        let started = Instant::now();
        let guard = self.raw.lock();
        let acquired = Instant::now();
        r02_sample(&self.wait, (acquired - started).as_micros());
        R02Guard { guard, _timer: R02Timer { at: acquired, held: &self.held } }
    }

    fn append_metrics(&self, out: &mut String) {
        use std::fmt::Write as _;
        for (kind, counters) in [("wait", &self.wait), ("held", &self.held)] {
            let mut total = 0u64;
            for (i, count) in counters.iter().enumerate() {
                total += count.load(Ordering::Relaxed);
                let upper = R02_LIMIT_US
                    .get(i)
                    .map_or_else(|| "+Inf".into(), u64::to_string);
                let _ = writeln!(out, "hourwing_r02_pool_lock_{kind}_us_bucket{{le=\\"{upper}\\"}} {total}");
            }
        }
    }
}

fn r02_sample(bins: &[AtomicU64; R02_BUCKETS], micros: u128) {
    let index = R02_LIMIT_US.partition_point(|bound| u128::from(*bound) < micros);
    if let Some(bin) = bins.get(index) {
        bin.fetch_add(1, Ordering::Relaxed);
    }
}

impl<T> std::ops::Deref for R02Pool<T> {
    type Target = Mutex<T>;
    fn deref(&self) -> &Self::Target { &self.raw }
}

// The guard's field is dropped before the timer, so recording does not extend the hold.
struct R02Guard<'a, T> {
    guard: parking_lot::MutexGuard<'a, T>,
    _timer: R02Timer<'a>,
}

impl<T> std::ops::Deref for R02Guard<'_, T> {
    type Target = T;
    fn deref(&self) -> &T { &self.guard }
}

impl<T> std::ops::DerefMut for R02Guard<'_, T> {
    fn deref_mut(&mut self) -> &mut T { &mut self.guard }
}

struct R02Timer<'a> {
    at: Instant,
    held: &'a [AtomicU64; R02_BUCKETS],
}

impl Drop for R02Timer<'_> {
    fn drop(&mut self) { r02_sample(self.held, self.at.elapsed().as_micros()); }
}
""".replace("BOUNDS_US", ", ".join(map(str, POOL_LOCK_BOUNDS_US)))


def patch(path, replacements):
    contents = path.read_text()
    for before, after in replacements:
        if contents.count(before) != 1:
            raise RuntimeError(f"did not find one expected profiling anchor in {path}")
        contents = contents.replace(before, after)
    return contents


def changes(root, sender_only):
    sender = root / "engine/crates/hourwing-loadgen/src/replay.rs"
    yield sender, patch(sender, [
        ('    finished: Vec<AtomicBool>,',
         '    finished: Vec<AtomicBool>,\n    r02_ack_ns: Vec<AtomicU64>,'),
        ('                    sh.last_ack_ns.fetch_max(sh.ns(), Relaxed);',
         '                    let ack_ns = sh.ns();\n'
         '                    sh.last_ack_ns.fetch_max(ack_ns, Relaxed);\n'
         '                    sh.r02_ack_ns[(i - sh.begin) as usize].store(ack_ns, Relaxed);'),
        ('        finished: (begin..end).map(|_| AtomicBool::new(false)).collect(),',
         '        finished: (begin..end).map(|_| AtomicBool::new(false)).collect(),\n'
         '        r02_ack_ns: (begin..end).map(|_| AtomicU64::new(0)).collect(),'),
        ('        "acked_samples": acked,',
         '        "acked_samples": acked,\n'
         '        "r02_ack_ns_by_request": sh.r02_ack_ns.iter().map(|n| n.load(Relaxed)).collect::<Vec<_>>(),'),
    ])
    if sender_only:
        return
    source = root / "engine/crates/hourwing-cluster"
    allocator = source / "Cargo.toml"
    yield allocator, patch(allocator, [
        ('tikv-jemallocator = { version = "0.7", optional = true }',
         'tikv-jemallocator = { version = "0.7", optional = true, features = ["stats"] }'),
    ])
    runtime = source / "src/runtime.rs"
    yield runtime, patch(runtime, [
        ('struct StorageNode {', METER + '\nstruct StorageNode {'),
        ('pool: Mutex<PersistentTabletPool<RealFs, SystemMonoClock>>,',
         'pool: R02Pool<PersistentTabletPool<RealFs, SystemMonoClock>>,'),
        ('pool: Mutex::new(pool),', 'pool: R02Pool::new(pool),'),
    ])
    product = source / "src/runtime/product.rs"
    yield product, patch(product, [
        ('pool: Mutex::new(pool),', 'pool: R02Pool::new(pool),'),
        ('        let status = *product.maintenance.lock();',
         '        if let Ok((_, node)) = self.product_node() {\n'
         '            node.pool.append_metrics(out);\n'
         '        }\n        let status = *product.maintenance.lock();'),
    ])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source_export", type=Path)
    parser.add_argument("--sender-only", action="store_true")
    args = parser.parse_args()
    planned = list(changes(args.source_export, args.sender_only))
    for path, contents in planned:
        path.write_text(contents)


if __name__ == "__main__":
    main()
