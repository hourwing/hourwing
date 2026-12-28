// SPDX-License-Identifier: Apache-2.0
//! E1 input and primary-assigned ID ledger. No entity lookup supplies expected rows.

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::{EntityScope, PodPlacement};
use hourwing_tablet_contract::{
    protocol_digest, CanonicalLabel, CoverageManifest, Epoch, NodeWriteBatch, OriginSeq,
    ReadWatermark, SampleValue, ScopeGroupId, ScopeId, SeriesId, SimClock, SimStepEngine, SlotId,
    SlotRange, SubBatchId, TabletId, TabletRegistration, TabletRole, TabletSeq,
    TabletStorageEngine, TabletWriteSubBatch, TimeRange, TimedSample,
};
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

pub(super) const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: None,
    namespace: "prod",
};
pub(super) const TABLET: TabletId = TabletId(1);
const EPOCH: Epoch = Epoch(1);
pub(super) const REPLICAS: usize = 4;
pub(super) const GENERATION_MS: i64 = 360_000;
pub(super) const STEP_MS: i64 = 120_000;
pub(super) const SCRAPES: usize = 3;
// Exclusive end of the recorded E1 reuse interval. Both sizes share its last two generations.
pub(super) const END_MS: i64 = 1_797_782_160_000;
pub(super) const REUSED: &str = "10.24.0.1:8080";
pub(super) const HTTP: &str = "http_requests_total";
pub(super) const POD_INFO: &str = "kube_pod_info";
pub(super) const TARGET: &str = "target_info";
pub(super) const RS_OWNER: &str = "kube_replicaset_owner";

// UIDs are an independent fixture input. The original scrape labels carry display
// names and aliases only. Even the first three synthetic UIDs share a prefix.
pub(super) struct Pod {
    pub(super) deployment: String,
    pub(super) node: String,
    name: String,
    rs: String,
    instance: String,
    deployment_uid: String,
    rs_uid: String,
    pod_uid: String,
    node_uid: String,
    from_ms: i64,
    replica: usize,
}

impl Pod {
    pub(super) fn placement(&self) -> PodPlacement<'_> {
        PodPlacement {
            owner: OWNER,
            deployment_uid: &self.deployment_uid,
            replica_set_uid: &self.rs_uid,
            pod_uid: &self.pod_uid,
            node_uid: &self.node_uid,
            pod: &self.name,
            instance: &self.instance,
            from_ms: self.from_ms,
            until_ms: Some(self.from_ms + GENERATION_MS),
        }
    }
}

pub(super) fn generate(deployments: usize, generations: usize) -> Vec<Pod> {
    assert!((14..=50).contains(&deployments) && (3..=150).contains(&generations));
    let mut pods = Vec::with_capacity(deployments * generations * REPLICAS);
    for g in 0..generations {
        let from_ms = END_MS - (generations - g) as i64 * GENERATION_MS;
        for d in 0..deployments {
            let (deployment, deployment_uid) = match d {
                0 => ("checkout".to_owned(), "uid-d7".to_owned()),
                1 => ("checkout-canary".to_owned(), "uid-d70".to_owned()),
                2 => ("checkout-worker".to_owned(), "uid-d71".to_owned()),
                _ => (format!("svc-{:03}", d - 3), format!("uid-s{d}")),
            };
            let rs = format!("{deployment}-{g:04x}a1b2");
            for r in 0..REPLICAS {
                let node = (d + g + r) % 16;
                let instance = if r == 0
                    && ((g == generations - 2 && d == 0) || (g == generations - 1 && d == 13))
                {
                    REUSED.to_owned()
                } else {
                    let slot = (d * REPLICAS + r + g * 7) % 239 + 2;
                    format!("10.24.0.{slot}:8080")
                };
                pods.push(Pod {
                    deployment: deployment.clone(),
                    node: format!("k8s-node-{node:02}"),
                    name: format!("{rs}-r{r}{}x{}", g % 10, d % 10),
                    rs: rs.clone(),
                    instance,
                    deployment_uid: deployment_uid.clone(),
                    rs_uid: format!("uid-r{g}-{d}"),
                    pod_uid: format!("uid-p{g}-{d}-{r}"),
                    node_uid: format!("uid-n{node:02}"),
                    from_ms,
                    replica: r,
                });
            }
        }
    }
    pods
}

#[derive(Clone, Copy)]
enum Kind {
    Http(&'static str, u32),
    PodInfo,
    Target,
    Owner,
}

#[derive(Clone, Copy)]
pub(super) struct Series<'a> {
    pub(super) pod: &'a Pod,
    kind: Kind,
    first_seq: u64,
}

impl Series<'_> {
    pub(super) fn metric(self) -> &'static str {
        match self.kind {
            Kind::Http(..) => HTTP,
            Kind::PodInfo => POD_INFO,
            Kind::Target => TARGET,
            Kind::Owner => RS_OWNER,
        }
    }

    fn labels(self) -> Vec<CanonicalLabel> {
        let p = self.pod;
        let mut pairs: Vec<(&str, &str)> =
            vec![("__name__", self.metric()), ("namespace", OWNER.namespace)];
        match self.kind {
            Kind::Http(status, _) => pairs.extend([
                ("pod", p.name.as_str()),
                ("instance", p.instance.as_str()),
                ("status", status),
            ]),
            Kind::PodInfo => pairs.extend([
                ("pod", p.name.as_str()),
                ("node", p.node.as_str()),
                ("pod_ip", p.instance.strip_suffix(":8080").unwrap()),
                ("created_by_kind", "ReplicaSet"),
                ("created_by_name", p.rs.as_str()),
            ]),
            Kind::Target => pairs.extend([
                ("pod", p.name.as_str()),
                ("instance", p.instance.as_str()),
                ("service_name", p.deployment.as_str()),
                ("k8s_node_name", p.node.as_str()),
            ]),
            Kind::Owner => pairs.extend([
                ("replicaset", p.rs.as_str()),
                ("owner_kind", "Deployment"),
                ("owner_name", p.deployment.as_str()),
            ]),
        }
        pairs.sort_unstable_by_key(|pair| pair.0);
        pairs
            .into_iter()
            .map(|(k, v)| CanonicalLabel::new(k, v).unwrap())
            .collect()
    }

    pub(super) fn sample(self, series_id: SeriesId, step: usize) -> TimedSample {
        let value = match self.kind {
            Kind::Http(_, increment) => f64::from((step as u32 + 1) * increment),
            _ => 1.0,
        };
        TimedSample {
            series_id,
            timestamp_ms: self.pod.from_ms + step as i64 * STEP_MS,
            start_timestamp_ms: 0,
            value: SampleValue::Float(value),
            origin: OriginSeq::new(EPOCH, TabletSeq(self.first_seq + step as u64), 0),
        }
    }
}

pub(super) type Pool = PersistentTabletPool<RealFs, SimClock>;
pub(super) type Ledger<'a> = BTreeMap<SeriesId, Series<'a>>;

fn open(root: &Path) -> Pool {
    let config = TabletPoolConfig {
        label_cache_bytes: None, // eager exact postings
        page_cache_bytes: 16 << 20,
        max_wal_segment_bytes: 8 << 20,
        ..TabletPoolConfig::default()
    };
    Pool::open(RealFs::default(), root, Arc::new(SimClock::new(1)), config).unwrap()
}

// Logical file lengths in this fixture's TempDir only. Check between generations
// and after publication. This is a stop threshold, not an OS quota or peak usage.
fn check_space(root: &Path) -> u64 {
    fn bytes(dir: &Path) -> u64 {
        std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                let meta = entry.metadata().unwrap();
                if meta.is_dir() {
                    bytes(&entry.path())
                } else {
                    meta.len()
                }
            })
            .sum()
    }
    let used = bytes(root);
    assert!(
        used <= 512 << 20,
        "E1 temp file budget exceeded at {used} bytes"
    );
    used
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Counts {
    series: usize,
    samples: usize,
}

pub(super) fn write_and_reopen<'a>(
    root: &Path,
    pods: &'a [Pod],
    deployments: usize,
) -> (Pool, ReadWatermark, Ledger<'a>) {
    let mut pool = open(root);
    let slots = SlotRange::new(0, 127).unwrap();
    let group = ScopeGroupId::SHARED;
    pool.register_tablet(TabletRegistration::standard(
        group,
        TABLET,
        slots,
        EPOCH,
        TabletRole::Primary,
        CoverageManifest::new_full(group, TABLET, slots, EPOCH),
    ))
    .unwrap();
    let mut ledger = Ledger::new();
    let mut generated = Counts::default();
    let mut committed = Counts::default();
    let mut seq = 0u64;
    for generation in pods.chunks(deployments * REPLICAS) {
        let mut defs = Vec::new();
        let mut current = Vec::new();
        for pod in generation {
            for kind in [
                Kind::Http("200", 120),
                Kind::Http("400", 7),
                Kind::Http("500", 8),
                Kind::PodInfo,
                Kind::Target,
                Kind::Owner,
            ] {
                if matches!(kind, Kind::Owner) && pod.replica != 0 {
                    continue;
                }
                let series = Series {
                    pod,
                    kind,
                    first_seq: seq + 1,
                };
                let (def, fresh) = pool
                    .allocate_series(
                        TABLET,
                        OWNER.scope,
                        SlotId(1),
                        series.labels(),
                        OriginSeq::ZERO,
                    )
                    .unwrap();
                assert!(fresh, "duplicate E1 labels for {:?}", def.series_id);
                assert!(ledger.insert(def.series_id, series).is_none());
                current.push((def.series_id, series));
                defs.push(def);
            }
        }
        // One batch per scrape, at most 1,050 new definitions and 1,050 floats.
        for step in 0..SCRAPES {
            seq += 1;
            let samples: Vec<_> = current
                .iter()
                .map(|&(id, series)| {
                    let point = series.sample(id, step);
                    (id, point.timestamp_ms, point.value)
                })
                .collect();
            let new_series = defs.len();
            let points = samples.len();
            generated.series += new_series;
            generated.samples += points;
            let outcome = pool.submit_node_write_batch(NodeWriteBatch {
                sub_batches: vec![TabletWriteSubBatch {
                    tablet_id: TABLET,
                    epoch: EPOCH,
                    scope_id: OWNER.scope,
                    sub_batch_id: SubBatchId(seq.into()),
                    payload_sha256: protocol_digest(b"e1-scrape", &seq.to_le_bytes()),
                    series_defs: std::mem::take(&mut defs),
                    samples,
                    exemplars: Vec::new(),
                }],
            });
            let [Ok(ack)] = outcome.results.as_slice() else {
                panic!("seq={seq} generated={generated:?} committed={committed:?} {outcome:?}");
            };
            assert!(!ack.deduplicated_from_ledger);
            assert_eq!(ack.tablet_id, TABLET);
            assert_eq!(ack.receipt.epoch, EPOCH);
            assert_eq!(ack.receipt.tablet_seq, TabletSeq(seq));
            let cut = pool
                .advance_committed_seq(TABLET, EPOCH, ack.receipt.tablet_seq)
                .unwrap();
            assert_eq!(cut, TabletSeq(seq));
            committed.series += new_series;
            committed.samples += points;
        }
        check_space(root);
    }
    eprintln!("E1 generated={generated:?} committed={committed:?} batches={seq}");
    let series = pods.len() * 5 + pods.len() / REPLICAS;
    assert_eq!(
        generated,
        Counts {
            series,
            samples: series * SCRAPES
        }
    );
    assert_eq!(committed, generated);
    assert_eq!(ledger.len(), series);
    let parts = pool.sim_step_checkpoint_l0().unwrap();
    assert_eq!(parts.len(), 1);
    let section = parts[0].section_for_scope(OWNER.scope).unwrap();
    assert_eq!(section.series_bitmap.len(), committed.series as u64);
    assert_eq!(section.sample_count, committed.samples as u64);
    drop(parts);
    drop(pool);
    eprintln!("E1 store_file_bytes_after_checkpoint={}", check_space(root));
    let pool = open(root);
    let fence = pool.tablet_fence_state(TABLET).unwrap();
    assert_eq!(fence.committed_seq, TabletSeq(seq));
    assert_eq!(fence.checkpoint_cut_seq, TabletSeq(seq));
    let watermark = ReadWatermark::new(EPOCH, fence.committed_seq);
    check_raw(&pool, watermark, &ledger);
    check_space(root);
    (pool, watermark, ledger)
}

fn check_raw(pool: &Pool, watermark: ReadWatermark, ledger: &Ledger<'_>) {
    // Stream all committed rows in ID order, including owner metrics with no Pod alias.
    // No bitmap, label matcher, entity history or series candidate list participates.
    let all = TimeRange::inclusive(i64::MIN, i64::MAX).unwrap();
    let mut expected = ledger.iter();
    let mut read = Counts::default();
    pool.open_selected_read_view(TABLET, OWNER.scope, watermark, &[all])
        .unwrap()
        .visit_series(
            &[all],
            |_, windows| windows.push(all),
            std::convert::identity,
            |def, rows| {
                let (&id, series) = expected.next().expect("unexpected committed series");
                assert_eq!(def.series_id, id);
                assert_eq!(def.scope_id, OWNER.scope);
                assert_eq!(def.canonical_labels, series.labels(), "series {id:?}");
                assert_eq!(def.first_origin, series.sample(id, 0).origin);
                assert_eq!(rows.len(), SCRAPES, "series {id:?}");
                for (step, row) in rows.into_iter().enumerate() {
                    assert_eq!(row, series.sample(id, step), "series {id:?}");
                    read.samples += 1;
                }
                read.series += 1;
                Ok(())
            },
        )
        .unwrap();
    eprintln!("E1 reopened_committed_read={read:?}");
    assert_eq!(read.series, ledger.len());
    assert_eq!(read.samples, ledger.len() * SCRAPES);
}
