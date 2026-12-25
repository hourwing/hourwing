// SPDX-License-Identifier: Apache-2.0
//! Process-local admission and cache targets. They are not replicated cluster identity.
//! Query reservations cover tracked results and buffers. They do not measure RSS.

use hourwing_promql::pushdown::QueryMemoryBudget;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use std::fmt::Write;
use std::path::Path;

const MIB: usize = 1 << 20;
const UNKNOWN_CAPACITY: u64 = 1 << 30;

#[derive(Clone, Copy, Debug)]
pub struct MemoryBudget {
    capacity: u64,
    detected: bool,
    percent: u8,
    pub(crate) target: usize,
    label_cap: usize,
}

impl MemoryBudget {
    pub fn detect(percent: u8, limit_mib: Option<u64>) -> Result<Self, String> {
        let host = crate::runtime::ClusterRuntime::host_memory_total_bytes();
        let container = cgroup_limit();
        Self::resolve(host, container, percent, limit_mib)
    }

    fn resolve(
        host: Option<u64>,
        container: Option<u64>,
        percent: u8,
        limit_mib: Option<u64>,
    ) -> Result<Self, String> {
        if !(1..=90).contains(&percent) {
            return Err("--memory-percent must be in 1..=90".into());
        }
        let detected = host.into_iter().chain(container).filter(|&n| n > 0).min();
        let capacity = detected.unwrap_or(UNKNOWN_CAPACITY);
        let share = (u128::from(capacity) * u128::from(percent) / 100) as u64;
        let cap = match limit_mib {
            Some(0) => return Err("--memory-budget-mib must be positive".into()),
            Some(value) => value
                .checked_mul(MIB as u64)
                .ok_or("--memory-budget-mib overflow")?,
            None => u64::MAX,
        };
        let target = usize::try_from(share.min(cap)).unwrap_or(usize::MAX);
        if target < 16 * MIB {
            return Err(
                "memory target below 16 MiB, check the percentage and the process limit".into(),
            );
        }
        Ok(Self {
            capacity,
            detected: detected.is_some(),
            percent,
            target,
            label_cap: usize::MAX,
        })
    }

    /// A smaller optional cap for nodes serving cold archives. Zero forces time-index scans.
    pub fn with_label_cap(mut self, mib: Option<usize>) -> Result<Self, String> {
        if let Some(value) = mib {
            self.label_cap = value.checked_mul(MIB).ok_or("--label-cache-mib overflow")?;
        }
        Ok(self)
    }

    pub(crate) fn label_bytes(self) -> usize {
        (self.target / 8).min(self.label_cap)
    }
    /// Independent hot-write residency budget for `PageKind::Allocator` mappings
    /// while foreground writes are active (`(label_bytes / 2).min(64 MiB)`).
    pub(crate) fn allocator_hot_bytes(self) -> usize {
        (self.label_bytes() / 2).min(64 * MIB)
    }
    pub(crate) fn page_bytes(self) -> usize {
        self.target / 32
    }
    pub(crate) fn write_bytes(self) -> usize {
        (self.target / 8).min(1024 * MIB)
    }
    pub(crate) fn primary_bytes(self) -> usize {
        (self.target / 16).min(192 * MIB)
    }
    pub(crate) fn query_bytes(self) -> usize {
        self.target / 4
    }
    pub(crate) fn query_slots(self) -> usize {
        (self.query_bytes() / (64 * MIB)).clamp(1, 32)
    }
    pub(crate) fn read_slots(self) -> usize {
        (self.target / 8 / (64 * MIB)).clamp(1, 16)
    }

    pub(crate) fn append_metrics(self, out: &mut String) {
        for (field, value) in [
            ("capacity_bytes", self.capacity),
            ("capacity_detected", u64::from(self.detected)),
            ("percent", u64::from(self.percent)),
            ("target_bytes", self.target as u64),
            ("http_write_credits_bytes", self.write_bytes() as u64),
            ("primary_write_credits_bytes", self.primary_bytes() as u64),
            ("http_query_slots", self.query_slots() as u64),
            ("http_read_slots", self.read_slots() as u64),
        ] {
            let _ = writeln!(
                out,
                "# TYPE hourwing_memory_{field} gauge\nhourwing_memory_{field} {value}"
            );
        }
    }
}

/// The node runtime and every local and remote read worker share this counter.
/// Per-query cost limits still apply independently, including on large nodes.
#[derive(Debug)]
pub(crate) struct QueryMemory {
    bytes: QueryMemoryBudget,
    rejected: AtomicU64,
}

pub(crate) const QUERY_BUSY: &str = "node query memory budget exhausted";

#[derive(Debug)]
pub(crate) struct QueryReservation {
    pool: Arc<QueryMemory>,
    held: usize,
}

impl QueryMemory {
    pub(crate) fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            bytes: QueryMemoryBudget::new(limit),
            rejected: AtomicU64::new(0),
        })
    }

    pub(crate) fn reservation(self: &Arc<Self>) -> QueryReservation {
        QueryReservation {
            pool: self.clone(),
            held: 0,
        }
    }

    pub(crate) fn append_metrics(&self, out: &mut String) {
        for (field, value) in [
            ("limit_bytes", self.bytes.limit_bytes()),
            ("retained_bytes", self.bytes.used_bytes()),
            ("peak_bytes", self.bytes.peak_bytes()),
        ] {
            let _ = writeln!(
                out,
                "# TYPE hourwing_memory_query_{field} gauge\nhourwing_memory_query_{field} {value}"
            );
        }
        let _ = writeln!(out, "# TYPE hourwing_memory_query_rejections_total counter\nhourwing_memory_query_rejections_total {}", self.rejected.load(Ordering::Relaxed));
    }

    #[cfg(test)]
    pub(crate) fn used(&self) -> usize {
        self.bytes.used_bytes()
    }
}

#[derive(Debug)]
pub(crate) struct QueryBusy;

impl From<QueryBusy> for String {
    fn from(_: QueryBusy) -> Self {
        QUERY_BUSY.to_owned()
    }
}

impl From<QueryBusy> for std::io::Error {
    fn from(_: QueryBusy) -> Self {
        Self::other(QUERY_BUSY)
    }
}

impl From<QueryBusy> for crate::runtime::ClusterHttpError {
    fn from(_: QueryBusy) -> Self {
        // Keep admission failures out of placement retries and evaluator fallbacks.
        Self::new(503, "query_memory", QUERY_BUSY, false)
    }
}

impl QueryReservation {
    pub(crate) fn temporary(&self) -> Self {
        self.pool.reservation()
    }

    pub(crate) fn add(&mut self, bytes: usize) -> Result<(), QueryBusy> {
        self.pool.bytes.charge(bytes).map_err(|_| {
            self.pool.rejected.fetch_add(1, Ordering::Relaxed);
            QueryBusy
        })?;
        self.held += bytes;
        Ok(())
    }

    pub(crate) fn resize(&mut self, bytes: usize) -> Result<(), QueryBusy> {
        self.replace(self.held, bytes)
    }

    pub(crate) fn replace(&mut self, old: usize, new: usize) -> Result<(), QueryBusy> {
        if new > old {
            self.add(new - old)?;
        } else {
            self.release(old - new);
        }
        Ok(())
    }

    pub(crate) fn release(&mut self, bytes: usize) {
        self.held -= bytes;
        self.pool.bytes.release(bytes);
    }

    pub(crate) fn bind(self, bytes: Vec<u8>) -> Result<bytes::Bytes, QueryBusy> {
        Ok(bytes::Bytes::from_owner(QueryOutput::new(bytes, self)?))
    }
}

/// HTTP and peer bodies keep the reservation through the last shared slice.
/// Direct Vec callers take ownership outside the runtime at the API boundary.
pub(crate) struct QueryOutput {
    pub(crate) bytes: Vec<u8>,
    _held: QueryReservation,
}

impl QueryOutput {
    pub(crate) fn new(bytes: Vec<u8>, mut held: QueryReservation) -> Result<Self, QueryBusy> {
        held.resize(bytes.capacity())?;
        Ok(Self { bytes, _held: held })
    }
}

impl AsRef<[u8]> for QueryOutput {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Drop for QueryReservation {
    fn drop(&mut self) {
        self.pool.bytes.release(self.held);
    }
}

impl Default for MemoryBudget {
    fn default() -> Self {
        Self::detect(60, None).unwrap_or(Self {
            capacity: UNKNOWN_CAPACITY,
            detected: false,
            percent: 60,
            target: 16 * MIB,
            label_cap: usize::MAX,
        })
    }
}

fn cgroup_limit() -> Option<u64> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    let membership = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    read_limits(&membership, |path| std::fs::read_to_string(path).ok())
}

fn read_limits(membership: &str, read: impl Fn(&Path) -> Option<String>) -> Option<u64> {
    let mut lowest = None;
    for (root, file, unified) in [
        ("/sys/fs/cgroup", "memory.max", true),
        ("/sys/fs/cgroup/memory", "memory.limit_in_bytes", false),
    ] {
        let root = Path::new(root);
        let relative = membership.lines().find_map(|line| {
            let mut fields = line.splitn(3, ':');
            fields.next()?;
            let controllers = fields.next()?;
            if !(if unified {
                controllers.is_empty()
            } else {
                controllers.split(',').any(|name| name == "memory")
            }) {
                return None;
            }
            let path = Path::new(fields.next()?).strip_prefix("/").ok()?;
            path.components()
                .all(|c| matches!(c, std::path::Component::Normal(_)))
                .then_some(path)
        });
        let leaf = root.join(relative.unwrap_or(Path::new("")));
        for parent in leaf.ancestors().take_while(|path| path.starts_with(root)) {
            let Some(limit) =
                read(&parent.join(file)).and_then(|text| text.trim().parse::<u64>().ok())
            else {
                continue;
            };
            if limit > 0 && limit < (1 << 60) {
                lowest = Some(lowest.map_or(limit, |old: u64| old.min(limit)));
            }
        }
    }
    lowest
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn small_reads_share_the_node_and_failed_growth_does_not_leak() {
        let limit = MemoryBudget::resolve(Some(16 << 30), None, 50, Some(16))
            .unwrap()
            .query_bytes();
        let pool = QueryMemory::new(limit);
        let mut coordinator = pool.reservation();
        coordinator.add(13).unwrap();
        let peer = pool.clone();
        std::thread::spawn(move || {
            let mut held = peer.reservation();
            held.add(limit - 13).unwrap();
            assert!(held.add(1).is_err());
            assert_eq!(peer.used(), limit);
            assert!(held.add(usize::MAX).is_err());
        })
        .join()
        .unwrap();
        assert_eq!(pool.used(), 13);
        let response = coordinator.bind(vec![1; 8]).unwrap();
        let tail = response.slice(1..);
        drop(response);
        assert_eq!(pool.used(), 8);
        drop(tail);
        assert_eq!(pool.used(), 0);
        let mut metrics = String::new();
        pool.append_metrics(&mut metrics);
        assert!(metrics.contains("hourwing_memory_query_rejections_total 2\n"));
        assert!(metrics.contains(&format!("hourwing_memory_query_peak_bytes {limit}\n")));
        assert!(metrics.contains("hourwing_memory_query_retained_bytes 0\n"));
    }

    #[test]
    fn use_strictest_visible_ancestor_and_reserve_before_sharing() {
        let limit = read_limits("0::/team/node\n", |path| match path.to_str()? {
            "/sys/fs/cgroup/team/node/memory.max" => Some("max\n".into()),
            "/sys/fs/cgroup/team/memory.max" => Some("2147483648\n".into()),
            "/sys/fs/cgroup/memory.max" => Some("4294967296".into()),
            _ => None,
        });
        let budget = MemoryBudget::resolve(Some(16 << 30), limit, 50, None).unwrap();
        assert_eq!(budget.target, 1 << 30);
        assert_eq!(budget.write_bytes(), 128 * MIB);
        assert_eq!(budget.primary_bytes(), 64 * MIB);
        assert_eq!((budget.query_slots(), budget.read_slots()), (4, 2));
        let limited = MemoryBudget::resolve(Some(16 << 30), limit, 50, Some(256)).unwrap();
        assert_eq!(limited.label_bytes(), 32 * MIB);
        assert_eq!(limited.page_bytes(), 8 * MIB);
        assert_eq!(limited.with_label_cap(Some(0)).unwrap().label_bytes(), 0);
        assert_eq!(
            limited.with_label_cap(Some(1024)).unwrap().label_bytes(),
            32 * MIB
        );
        assert!(limited.with_label_cap(Some(usize::MAX)).is_err());
        assert_eq!((limited.query_slots(), limited.read_slots()), (1, 1));
    }

    #[test]
    fn legacy_and_namespaced_containers_ignore_unlimited_values_and_path_traversal() {
        let limit = read_limits("9:memory,cpu:/run/pod\n0::/../../other", |path| match path
            .to_str()?
        {
            "/sys/fs/cgroup/memory/run/pod/memory.limit_in_bytes" => Some("1073741824".into()),
            "/sys/fs/cgroup/memory/memory.limit_in_bytes" => Some("9223372036854771712".into()),
            _ => {
                assert!(!path.to_string_lossy().contains(".."));
                None
            }
        });
        assert_eq!(limit, Some(1 << 30));
        assert_eq!(
            MemoryBudget::resolve(Some(512 << 20), limit, 50, Some(8192))
                .unwrap()
                .target,
            256 * MIB
        );
        assert!(MemoryBudget::resolve(None, None, 0, None).is_err());
        assert!(MemoryBudget::resolve(None, None, 91, None).is_err());
        assert!(MemoryBudget::resolve(None, None, 60, Some(0)).is_err());
        assert!(MemoryBudget::resolve(None, None, 60, Some(u64::MAX)).is_err());
    }
}
