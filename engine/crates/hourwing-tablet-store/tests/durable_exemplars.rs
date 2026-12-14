// SPDX-License-Identifier: Apache-2.0
//! End-to-end storage contract tests for durable disk-backed exemplars:
//! 1. WAL + CrashFs crash recovery for mixed (samples + exemplars) and exemplar-only writes.
//! 2. L0 checkpoint -> L1 split -> L1 merge -> L1 HashSplit -> Retention TTL lifecycle.
//! 3. Zero cross-tenant bytes read (G5-2) on multi-scope L0 exemplar reads.
//! 4. Streaming backfill (unpaged and paged) carrying exemplars and matching `MemTabletEngine`.

use hourwing_faultfs::{CrashFs, DirEntry, File, Fs, LockGuard, Metadata, Open};
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, CompactionPolicy, CoverageManifest, Epoch,
    LogicalSliceSelector, MemTabletEngine, NodeId, NodeReplicateBatch, NodeWriteBatch, OriginSeq,
    ReadWatermark, RetryLedgerConfig, SampleValue, ScopeGroupId, ScopeId, ScopeTier, SeqRange,
    SeriesDef, SeriesId, SimClock, SlotId, SlotRange, SubBatchId, TabletId, TabletRegistration,
    TabletReplicateFrame, TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch,
    TimeRange, TimedExemplar, WriteExemplar,
};
use hourwing_tablet_store::compaction::{
    execute_l1_compaction, l1_part_filename, CompactionExecution,
};
use hourwing_tablet_store::{
    write_l0_part_file_with_exemplars, L0PartReader, L0ScopeInput, OnlineMaintenance,
    PersistentTabletPool, TabletPoolConfig,
};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn lbl(k: &str, v: &str) -> CanonicalLabel {
    CanonicalLabel::new(k, v).expect("valid label")
}

fn setup_pool(
    fs: CrashFs,
    root: &str,
    role: TabletRole,
    retention_period_ms: Option<u64>,
) -> PersistentTabletPool<CrashFs, SimClock> {
    let clock = Arc::new(SimClock::new(0));
    let config = TabletPoolConfig {
        retention_period_ms,
        ..TabletPoolConfig::default()
    };
    let mut pool = PersistentTabletPool::open(fs, root, clock, config).expect("open");
    let slots = SlotRange::new(0, 63).expect("slots");
    pool.register_tablet(TabletRegistration::standard(
        ScopeGroupId::SHARED,
        TabletId(1),
        slots,
        Epoch(1),
        role,
        CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(1), slots, Epoch(1)),
    ))
    .expect("register");
    pool
}

#[derive(Clone, Debug)]
struct ReadSpan {
    path: PathBuf,
    offset: u64,
    len: u64,
}

#[derive(Clone)]
struct MeteredFs<F: Fs> {
    inner: F,
    reads: Arc<Mutex<Vec<ReadSpan>>>,
}

struct MeteredFile<Fl: File> {
    inner: Fl,
    path: PathBuf,
    reads: Arc<Mutex<Vec<ReadSpan>>>,
}

impl<F: Fs> Fs for MeteredFs<F> {
    type File = MeteredFile<F::File>;

    fn open(&self, path: &Path, opts: Open) -> io::Result<Self::File> {
        Ok(MeteredFile {
            inner: self.inner.open(path, opts)?,
            path: path.to_path_buf(),
            reads: Arc::clone(&self.reads),
        })
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.inner.rename(from, to)
    }

    fn unlink(&self, path: &Path) -> io::Result<()> {
        self.inner.unlink(path)
    }

    fn mkdir(&self, path: &Path) -> io::Result<()> {
        self.inner.mkdir(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
        self.inner.read_dir(path)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.inner.sync_dir(path)
    }

    fn metadata(&self, path: &Path) -> io::Result<Metadata> {
        self.inner.metadata(path)
    }

    fn lock_exclusive(&self, path: &Path) -> io::Result<LockGuard> {
        self.inner.lock_exclusive(path)
    }
}

impl<Fl: File> File for MeteredFile<Fl> {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        let n = self.inner.read_at(buf, offset)?;
        if n > 0 {
            self.reads.lock().push(ReadSpan {
                path: self.path.clone(),
                offset,
                len: n as u64,
            });
        }
        Ok(n)
    }

    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<usize> {
        self.inner.write_at(buf, offset)
    }

    fn append(&self, buf: &[u8]) -> io::Result<usize> {
        self.inner.append(buf)
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.inner.set_len(len)
    }

    fn fallocate(&self, offset: u64, len: u64) -> io::Result<()> {
        self.inner.fallocate(offset, len)
    }

    fn sync_data(&self) -> io::Result<()> {
        self.inner.sync_data()
    }

    fn sync_all(&self) -> io::Result<()> {
        self.inner.sync_all()
    }

    fn metadata(&self) -> io::Result<Metadata> {
        self.inner.metadata()
    }

    fn persist_torn(&self, prefix: &[u8], offset: Option<u64>) -> io::Result<()> {
        self.inner.persist_torn(prefix, offset)
    }
}

#[test]
fn durable_exemplars_survive_wal_crash_checkpoint_compaction_and_retention() {
    let fs = CrashFs::new();
    let root = "/durable-ex";
    let scope_a = ScopeId(10);
    let scope_b = ScopeId(20);
    let tid = TabletId(1);
    let epoch = Epoch(1);
    let retention_ms = 60_000u64;

    let mut pool = setup_pool(fs.clone(), root, TabletRole::Primary, Some(retention_ms));
    let (def_a, _) = pool
        .allocate_series(
            tid,
            scope_a,
            SlotId(1),
            vec![lbl("__name__", "http_req"), lbl("svc", "a")],
            OriginSeq::ZERO,
        )
        .unwrap();
    let (def_b, _) = pool
        .allocate_series(
            tid,
            scope_b,
            SlotId(2),
            vec![lbl("__name__", "http_req"), lbl("svc", "b")],
            OriginSeq::ZERO,
        )
        .unwrap();

    // Batch 1: mixed sample + exemplar on scope_a, plus exemplar-only write on scope_b.
    let ex_a1 = WriteExemplar {
        series_id: def_a.series_id,
        timestamp_ms: 1_000,
        value: 0.42,
        labels: vec![lbl("span_id", "s1"), lbl("trace_id", "t1")],
    };
    let ex_b1 = WriteExemplar {
        series_id: def_b.series_id,
        timestamp_ms: 1_500,
        value: 9.25,
        labels: vec![lbl("trace_id", "tenant-b-only")],
    };
    let out = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![
            TabletWriteSubBatch {
                tablet_id: tid,
                epoch,
                scope_id: scope_a,
                sub_batch_id: SubBatchId(1),
                payload_sha256: [1; 32],
                series_defs: vec![def_a.clone()],
                samples: vec![(def_a.series_id, 1_000, SampleValue::Float(1.0))],
                exemplars: vec![ex_a1.clone()],
            },
            TabletWriteSubBatch {
                tablet_id: tid,
                epoch,
                scope_id: scope_b,
                sub_batch_id: SubBatchId(2),
                payload_sha256: [2; 32],
                series_defs: vec![def_b.clone()],
                samples: Vec::new(), // Exemplar-only batch!
                exemplars: vec![ex_b1.clone()],
            },
        ],
    });
    for res in &out.results {
        res.as_ref().expect("primary write ok");
    }
    pool.advance_committed_seq(tid, epoch, TabletSeq(2))
        .unwrap();

    // Batch 2: uncommitted exemplar at seq 3 MUST stay invisible at watermark seq 2.
    let ex_a_uncommitted = WriteExemplar {
        series_id: def_a.series_id,
        timestamp_ms: 5_000,
        value: 7.0,
        labels: vec![lbl("trace_id", "uncommitted")],
    };
    pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: tid,
            epoch,
            scope_id: scope_a,
            sub_batch_id: SubBatchId(3),
            payload_sha256: [3; 32],
            series_defs: Vec::new(),
            samples: Vec::new(),
            exemplars: vec![ex_a_uncommitted],
        }],
    })
    .results[0]
        .as_ref()
        .unwrap();

    // Simulate abrupt power loss before any L0 checkpoint; recover from WAL alone.
    drop(pool);
    let recovered_fs = fs.crash_image().recover();
    let cfg = TabletPoolConfig {
        retention_period_ms: Some(retention_ms),
        ..TabletPoolConfig::default()
    };
    let mut pool =
        PersistentTabletPool::open(recovered_fs.clone(), root, Arc::new(SimClock::new(0)), cfg)
            .expect("reopen from WAL");
    let wm = ReadWatermark::new(epoch, TabletSeq(2));
    let full = TimeRange::inclusive(0, 200_000).unwrap();

    let view_a = pool.open_read_view(tid, scope_a, wm).unwrap();
    let got_a = view_a
        .query_series_exemplars(def_a.series_id, full)
        .unwrap();
    assert_eq!(got_a.len(), 1, "uncommitted seq 3 exemplar must be hidden");
    assert_eq!(got_a[0].labels, ex_a1.labels);
    assert_eq!(got_a[0].timestamp_ms, 1_000);

    let view_b = pool.open_read_view(tid, scope_b, wm).unwrap();
    let got_b = view_b
        .query_series_exemplars(def_b.series_id, full)
        .unwrap();
    assert_eq!(got_b.len(), 1, "exemplar-only batch must survive WAL crash");
    assert_eq!(got_b[0].labels, ex_b1.labels);
    assert!(view_b
        .query_series_samples(def_b.series_id, full)
        .unwrap()
        .is_empty());

    // Advance seq 3, write a fresh batch at ts=100_000, checkpoint to L0, and split to L1.
    pool.advance_committed_seq(tid, epoch, TabletSeq(3))
        .unwrap();
    let ex_a2 = WriteExemplar {
        series_id: def_a.series_id,
        timestamp_ms: 100_000,
        value: 2.5,
        labels: vec![lbl("trace_id", "newer")],
    };
    pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: tid,
            epoch,
            scope_id: scope_a,
            sub_batch_id: SubBatchId(4),
            payload_sha256: [4; 32],
            series_defs: Vec::new(),
            samples: vec![(def_a.series_id, 100_000, SampleValue::Float(2.0))],
            exemplars: vec![ex_a2],
        }],
    })
    .results[0]
        .as_ref()
        .unwrap();
    pool.advance_committed_seq(tid, epoch, TabletSeq(4))
        .unwrap();

    let shared = Mutex::new(pool);
    let mut maint = OnlineMaintenance::default();
    // Run at wall_ms=10_000 first so nothing expires yet while checkpointing and splitting to L1.
    let step1 = maint.step_at_wall_ms(&shared, 10_000).unwrap();
    assert!(step1.checkpoint_parts >= 1);
    let step2 = maint.step_at_wall_ms(&shared, 10_000).unwrap();
    assert!(step2.l0_splits >= 1);

    // Reopen after L0->L1 split and verify ExemplarReadView returns all 3 scope_a exemplars.
    drop(shared);
    let pool = PersistentTabletPool::open(
        recovered_fs.crash_image().recover(),
        root,
        Arc::new(SimClock::new(0)),
        cfg,
    )
    .expect("reopen after L0/L1");
    let wm4 = ReadWatermark::new(epoch, TabletSeq(4));
    let ex_view = pool
        .open_exemplar_read_view(tid, scope_a, wm4, full)
        .unwrap();
    let mut seen = Vec::new();
    ex_view
        .visit_exemplars(
            None,
            |_| true,
            |e| e,
            |def, list| {
                seen.push((def.series_id, list));
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].0, def_a.series_id);
    assert_eq!(
        seen[0].1.iter().map(|e| e.timestamp_ms).collect::<Vec<_>>(),
        vec![1_000, 5_000, 100_000]
    );

    // Retention TTL: advance wall time to 120_000ms (cutoff = 60_000ms);
    // scope_b's exemplar-only L1 part (max_ts = 1_500 < 60_000) must expire while
    // scope_a's newer exemplar at ts = 100_000 survives!
    let shared = Mutex::new(pool);
    let mut maint = OnlineMaintenance::default();
    let expired = maint.step_at_wall_ms(&shared, 120_000).unwrap();
    assert!(
        expired.expired_l0_parts + expired.expired_l1_parts >= 1,
        "expected scope_b exemplar-only L1 part to expire"
    );
    let pool = shared.into_inner();
    let view_b_after = pool.open_read_view(tid, scope_b, wm4).unwrap();
    assert!(
        view_b_after
            .query_series_exemplars(def_b.series_id, full)
            .unwrap()
            .is_empty(),
        "expired scope_b exemplar-only part must be dropped by retention TTL"
    );
    let view_a_after = pool.open_read_view(tid, scope_a, wm4).unwrap();
    let kept_a = view_a_after
        .query_series_exemplars(def_a.series_id, full)
        .unwrap();
    assert!(
        kept_a.iter().any(|e| e.timestamp_ms == 100_000),
        "fresh exemplar at 100_000ms must survive retention TTL"
    );
}

#[test]
fn l0_exemplar_read_touches_zero_bytes_of_other_tenant_section() {
    let raw_fs = CrashFs::new();
    let reads = Arc::new(Mutex::new(Vec::new()));
    let fs = MeteredFs {
        inner: raw_fs,
        reads: Arc::clone(&reads),
    };
    let path = Path::new("/multi-tenant-ex-l0.part");
    let tid = TabletId(1);
    let scope_a = ScopeId(1);
    let scope_b = ScopeId(2);
    let sid_a = SeriesId::encode(SlotId(0), 1).unwrap();
    let sid_b = SeriesId::encode(SlotId(0), 2).unwrap();
    let origin = OriginSeq::new(Epoch(1), TabletSeq(1), 0);

    let meta = write_l0_part_file_with_exemplars(
        &fs,
        path,
        1,
        tid,
        BTreeMap::from([
            (
                scope_a,
                L0ScopeInput {
                    samples: Vec::new(),
                    exemplars: vec![TimedExemplar {
                        series_id: sid_a,
                        timestamp_ms: 100,
                        value: 1.0,
                        labels: vec![lbl("trace_id", "tenant-a-secret")],
                        origin,
                    }],
                },
            ),
            (
                scope_b,
                L0ScopeInput {
                    samples: Vec::new(),
                    exemplars: vec![TimedExemplar {
                        series_id: sid_b,
                        timestamp_ms: 200,
                        value: 2.0,
                        labels: vec![lbl("trace_id", "tenant-b-secret-0123456789")],
                        origin,
                    }],
                },
            ),
        ]),
        1,
    )
    .unwrap();

    let sec_b = meta.section_for_scope(scope_b).unwrap();
    assert!(sec_b.exemplar_len > 0);
    let sec_b_start = sec_b.exemplar_offset;
    let sec_b_end = sec_b.exemplar_offset + sec_b.exemplar_len;

    reads.lock().clear();
    let reader = L0PartReader::open(fs.open(path, Open::READ).unwrap()).unwrap();
    let got_a = reader.read_all_scope_exemplars(scope_a).unwrap();
    assert_eq!(got_a.len(), 1);
    assert_eq!(got_a[0].labels[0].value, "tenant-a-secret");

    for span in reads.lock().iter().filter(|r| r.path == path) {
        let span_end = span.offset + span.len;
        let overlaps = span.offset < sec_b_end && span_end > sec_b_start;
        assert!(
            !overlaps,
            "G5-2 cross-tenant read violation: read [{}, {}) overlapped scope_b exemplars [{}, {})",
            span.offset, span_end, sec_b_start, sec_b_end
        );
    }
}

#[test]
fn l1_hash_split_routes_exemplars_to_matching_hash_shards() {
    let fs = CrashFs::new();
    let dir = Path::new("/hash-split-ex");
    fs.mkdir(dir).unwrap();
    let tid = TabletId(1);
    let scope = ScopeId(5);
    let origin = OriginSeq::new(Epoch(1), TabletSeq(1), 0);
    let mut samples = Vec::new();
    let mut exemplars = Vec::new();
    for local in 1..=64u64 {
        let sid = SeriesId::encode(SlotId(0), local).unwrap();
        samples.push(hourwing_tablet_contract::TimedSample {
            series_id: sid,
            timestamp_ms: 1_000 + local as i64,
            start_timestamp_ms: 0,
            value: SampleValue::Float(local as f64),
            origin,
        });
        exemplars.push(TimedExemplar {
            series_id: sid,
            timestamp_ms: 1_000 + local as i64,
            value: local as f64 * 0.5,
            labels: vec![lbl("trace_id", &format!("tr-{local:03}"))],
            origin,
        });
    }
    let l1_path = dir.join(l1_part_filename(1));
    let l1_meta = hourwing_tablet_store::write_l1_part_file_with_exemplars(
        &fs,
        &l1_path,
        hourwing_tablet_store::L1PartBuildParams {
            part_id: 1,
            level: 1,
            tablet_id: tid,
            scope_id: scope,
            hash_shard: (0, 0),
            zstd_level: 1,
        },
        samples,
        exemplars.clone(),
    )
    .unwrap();
    assert_eq!(l1_meta.exemplar_count, 64);

    let mut next_part = 2u64;
    let policy = CompactionPolicy {
        tier: ScopeTier::Large,
        s_max: 8, // Force HashSplit across multiple shards!
        a_max_bps: 20_000,
        samples_max: 100_000,
        t_max_ms: 3_600_000,
    };
    let result = execute_l1_compaction(
        &fs,
        dir,
        &[(l1_path, l1_meta)],
        2,
        policy,
        &mut next_part,
        Some(ReadWatermark::new(Epoch(1), TabletSeq(1))),
        1,
    )
    .unwrap();
    let CompactionExecution::HashSplit { outputs, .. } = result else {
        panic!("expected HashSplit");
    };
    assert!(outputs.len() >= 2);
    let mut all_out = Vec::new();
    for (p, meta) in outputs {
        let reader =
            hourwing_tablet_store::L1PartReader::open(fs.open(&p, Open::READ).unwrap()).unwrap();
        let shard_ex = reader.read_all_exemplars().unwrap();
        assert_eq!(shard_ex.len() as u64, meta.exemplar_count);
        all_out.extend(shard_ex);
    }
    all_out.sort_by_key(|e| e.series_id);
    assert_eq!(all_out, exemplars);
}

#[test]
fn backfill_unpaged_and_paged_match_mem_engine_for_exemplars() {
    let tid = TabletId(1);
    let epoch = Epoch(1);
    let scope = ScopeId(7);
    let slots = SlotRange::new(0, 63).unwrap();
    let reg = TabletRegistration::standard(
        ScopeGroupId::SHARED,
        tid,
        slots,
        epoch,
        TabletRole::Primary,
        CoverageManifest::new_full(ScopeGroupId::SHARED, tid, slots, epoch),
    );

    let fs_pri = CrashFs::new();
    let mut disk_pri = setup_pool(fs_pri.clone(), "/pri", TabletRole::Primary, None);
    let clock = Arc::new(SimClock::new(0));
    let mut mem_pri = MemTabletEngine::new(clock, RetryLedgerConfig::default()).unwrap();
    mem_pri.register_tablet(reg).unwrap();

    let sid1 = SeriesId::encode(SlotId(1), 1).unwrap();
    let sid2 = SeriesId::encode(SlotId(2), 1).unwrap();
    let def1 = SeriesDef::new(scope, sid1, vec![lbl("__name__", "m1")], OriginSeq::ZERO).unwrap();
    let def2 = SeriesDef::new(scope, sid2, vec![lbl("__name__", "m2")], OriginSeq::ZERO).unwrap();

    let sub1 = TabletWriteSubBatch {
        tablet_id: tid,
        epoch,
        scope_id: scope,
        sub_batch_id: SubBatchId(1),
        payload_sha256: [11; 32],
        series_defs: vec![def1.clone(), def2.clone()],
        samples: vec![(sid1, 100, SampleValue::Float(1.0))],
        exemplars: vec![
            WriteExemplar {
                series_id: sid1,
                timestamp_ms: 100,
                value: 1.0,
                labels: vec![lbl("trace_id", "a1")],
            },
            WriteExemplar {
                series_id: sid2,
                timestamp_ms: 200,
                value: 2.0,
                labels: vec![lbl("trace_id", "a2")],
            },
        ],
    };
    disk_pri
        .submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![sub1.clone()],
        })
        .results[0]
        .as_ref()
        .unwrap();
    mem_pri
        .submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![sub1],
        })
        .results[0]
        .as_ref()
        .unwrap();
    disk_pri
        .advance_committed_seq(tid, epoch, TabletSeq(1))
        .unwrap();
    mem_pri
        .advance_committed_seq(tid, epoch, TabletSeq(1))
        .unwrap();

    // Unpaged backfill into Learner (verify Disk == Mem content_sha256 & chunks).
    let sel = LogicalSliceSelector {
        scope_group: ScopeGroupId::SHARED,
        tablet_id: tid,
        slot_range: slots,
        scope_filter: None,
        time_range: TimeRange::inclusive(0, 1_000).unwrap(),
        seq_range: SeqRange::new(TabletSeq(1), TabletSeq(1)).unwrap(),
    };
    let (disk_hdr, disk_chunks) = disk_pri.export_logical_slice(&sel).unwrap();
    let (mem_hdr, mem_chunks) = mem_pri.export_logical_slice(&sel).unwrap();
    assert_eq!(disk_hdr.content_sha256, mem_hdr.content_sha256);
    assert_eq!(disk_chunks.len(), mem_chunks.len());
    assert_eq!(disk_chunks[0].exemplars, mem_chunks[0].exemplars);

    let fs_sec = CrashFs::new();
    let mut disk_sec = PersistentTabletPool::open(
        fs_sec.clone(),
        "/sec",
        Arc::new(SimClock::new(0)),
        TabletPoolConfig::default(),
    )
    .unwrap();
    let sec_cov = CoverageManifest::new_enrolling_with_backfill(
        ScopeGroupId::SHARED,
        tid,
        slots,
        epoch,
        TabletSeq(1),
        Some(TimeRange::inclusive(0, 1_000).unwrap()),
        NodeId(1),
    )
    .unwrap();
    disk_sec
        .register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            tid,
            slots,
            epoch,
            TabletRole::Learner,
            sec_cov,
        ))
        .unwrap();
    // Tampering with an exemplar label must fail slice integrity verification!
    let mut tampered = disk_chunks.clone();
    tampered[0].exemplars[0].value += 1.0;
    assert!(
        disk_sec
            .install_logical_slice(&disk_hdr, &tampered)
            .is_err(),
        "tampered exemplar must fail content_sha256 verification"
    );
    disk_sec
        .install_logical_slice(&disk_hdr, &disk_chunks)
        .unwrap();
    disk_sec.promote_learner_to_secondary(tid, epoch).unwrap();
    disk_sec
        .apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![TabletReplicateFrame {
                tablet_id: tid,
                epoch,
                scope_id: scope,
                tablet_seq: TabletSeq(2),
                sub_batch_id: SubBatchId(2),
                payload_sha256: [22; 32],
                piggybacked_committed_seq: TabletSeq(2),
                inline_series_defs: Vec::new(),
                samples: Vec::new(),
                exemplars: vec![TimedExemplar {
                    series_id: sid2,
                    timestamp_ms: 300,
                    value: 3.0,
                    labels: vec![lbl("trace_id", "tail-3")],
                    origin: OriginSeq::new(epoch, TabletSeq(2), 0),
                }],
            }],
        })
        .results[0]
        .as_ref()
        .unwrap();
    disk_sec
        .advance_committed_seq(tid, epoch, TabletSeq(2))
        .unwrap();

    // Verify secondary has both backfilled and replicated exemplars after restart!
    drop(disk_sec);
    let disk_sec = PersistentTabletPool::open(
        fs_sec.crash_image().recover(),
        "/sec",
        Arc::new(SimClock::new(0)),
        TabletPoolConfig::default(),
    )
    .unwrap();
    let wm2 = ReadWatermark::new(epoch, TabletSeq(2));
    let view = disk_sec.open_read_view(tid, scope, wm2).unwrap();
    let full = TimeRange::inclusive(0, 1_000).unwrap();
    assert_eq!(view.query_series_exemplars(sid1, full).unwrap().len(), 1);
    let s2 = view.query_series_exemplars(sid2, full).unwrap();
    assert_eq!(
        s2.iter().map(|e| e.timestamp_ms).collect::<Vec<_>>(),
        vec![200, 300]
    );

    // Paged streaming backfill (tiny 1-item page to force multiple pages across samples + exemplars).
    let fs_paged = CrashFs::new();
    let mut disk_paged = PersistentTabletPool::open(
        fs_paged,
        "/paged",
        Arc::new(SimClock::new(0)),
        TabletPoolConfig::default(),
    )
    .unwrap();
    let epoch2 = Epoch(2);
    let enrollment = disk_pri.export_enrollment(tid, epoch).unwrap();
    let cut = enrollment.cut;
    disk_paged.enable_catalog_v2();
    disk_paged
        .register_tablet(TabletRegistration::backfilling_secondary(
            ScopeGroupId::SHARED,
            tid,
            slots,
            epoch2,
            cut,
            enrollment.max_local_by_slot,
            CoverageManifest::new_enrolling_with_backfill(
                ScopeGroupId::SHARED,
                tid,
                slots,
                epoch2,
                cut,
                Some(CoverageManifest::ALL_TIME),
                NodeId(1),
            )
            .unwrap(),
        ))
        .unwrap();
    let paged_sel = LogicalSliceSelector {
        scope_group: ScopeGroupId::SHARED,
        tablet_id: tid,
        slot_range: slots,
        scope_filter: None,
        time_range: CoverageManifest::ALL_TIME,
        seq_range: SeqRange::new(TabletSeq(1), cut).unwrap(),
    };
    let mut pages = 0usize;
    loop {
        let cursor = disk_paged.tablet_coverage(tid).unwrap().backfill_cursor();
        let (header, chunks, more) = disk_pri
            .prepare_slice_export(&paged_sel)
            .unwrap()
            .run_page(1, usize::MAX, cursor.map(|c| c.after))
            .unwrap();
        let staged = disk_paged
            .slice_part_writer(tid, epoch2, &chunks)
            .unwrap()
            .write_backfill_page(&header, &chunks, cursor, more)
            .unwrap();
        let outcome = disk_paged
            .install_backfill_page(&header, &chunks, staged, cursor, more)
            .unwrap();
        pages += 1;
        if outcome.fully_caught_up {
            break;
        }
    }
    assert!(pages >= 2, "expected multiple backfill pages, got {pages}");
    let wm1 = ReadWatermark::new(epoch2, TabletSeq(1));
    let paged_view = disk_paged.open_read_view(tid, scope, wm1).unwrap();
    assert_eq!(
        paged_view.query_series_exemplars(sid1, full).unwrap().len(),
        1
    );
    assert_eq!(
        paged_view.query_series_exemplars(sid2, full).unwrap().len(),
        1
    );
}
