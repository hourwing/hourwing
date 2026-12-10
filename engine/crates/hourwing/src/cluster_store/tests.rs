use super::*;
use hourwing_engine::query::{Matcher, Op};
use hourwing_remote::{encode_series, Sample};
use std::fs;

struct Nodes {
    dir: tempfile::TempDir,
}

impl Nodes {
    fn new() -> Self {
        let nodes = Self {
            dir: tempfile::tempdir().unwrap(),
        };
        for member in [Member::A, Member::B, Member::C] {
            ClusterStore::initialize(&nodes.path(member), config(member)).unwrap();
        }
        nodes
    }

    fn path(&self, member: Member) -> PathBuf {
        self.dir.path().join(format!("{member:?}"))
    }

    fn open(&self, member: Member) -> ClusterStore {
        ClusterStore::open(&self.path(member), config(member)).unwrap()
    }
}

fn config(member: Member) -> ClusterConfig {
    ClusterConfig::new(49, member)
}

fn raw(time: i64) -> RawWrite {
    let mut payload = Vec::new();
    for name in ["route_0", "route_1"] {
        encode_series(
            &mut payload,
            &[("__name__", name)],
            &[Sample {
                timestamp: time,
                value: time as f64,
            }],
        );
    }
    RawWrite {
        protocol: WriteProtocol::V1,
        payload: payload.into(),
    }
}

fn ab(
    a: &mut ClusterStore,
    b: &mut ClusterStore,
    c: &mut ClusterStore,
    raw: &RawWrite,
) -> CommitRecord {
    let plan = b.begin_write(1, raw).unwrap();
    let replica = a.replicate(&plan, raw).unwrap();
    let record = b.prepare_commit(&plan, &replica).unwrap();
    a.publish(&record).unwrap();
    let witnessed = c.record_commit(&record).unwrap();
    b.finish_commit(&record, &witnessed).unwrap()
}

fn bc(b: &mut ClusterStore, c: &mut ClusterStore, raw: &RawWrite) -> CommitRecord {
    let plan = b.begin_write(2, raw).unwrap();
    let replica = c.replicate(&plan, raw).unwrap();
    let record = b.prepare_commit(&plan, &replica).unwrap();
    let witnessed = c.record_commit(&record).unwrap();
    b.finish_commit(&record, &witnessed).unwrap()
}

fn times(stores: &[Store<RealFs>; 2]) -> [Vec<i64>; 2] {
    let selector = [Matcher::new(b"__name__", Op::Re, b"route_[01]").unwrap()];
    stores.each_ref().map(|store| {
        let mut values = Vec::new();
        store
            .export(&selector, i64::MIN, i64::MAX, |_, ts, _| {
                values.extend_from_slice(ts);
                Ok(())
            })
            .unwrap();
        values
    })
}

#[test]
fn fences_unwitnessed_ab_and_migrates_the_same_native_b_rows() {
    let nodes = Nodes::new();
    let mut a = nodes.open(Member::A);
    let mut b = nodes.open(Member::B);
    let mut c = nodes.open(Member::C);
    let first = ab(&mut a, &mut b, &mut c, &raw(10));
    assert_eq!(first.plan.counts(), (2, 0));

    let incoming = raw(20);
    let old = b.begin_write(1, &incoming).unwrap();
    assert_eq!(old.shards.each_ref().map(|s| s.floats), [1, 1]);
    let receipt = a.replicate(&old, &incoming).unwrap();
    let prepared = b.prepare_commit(&old, &receipt).unwrap();
    assert!(b.with_stores_at(&c.status(), times).is_err());

    a.close().unwrap();
    drop(a);
    let fence = b.begin_fence().unwrap();
    assert!(b.begin_write(1, &incoming).is_err());
    let witnessed = c.record_fence(&fence).unwrap();
    assert!(c.record_commit(&prepared).is_err());
    assert!(b
        .finish_fence(
            &fence,
            &Fence {
                sequence: 0,
                ..fence.clone()
            }
        )
        .is_err());
    b.finish_fence(&fence, &witnessed).unwrap();
    assert!(b.begin_write(1, &incoming).is_err());
    assert!(b.begin_write(2, &raw(30)).is_err());

    b.close().unwrap();
    c.close().unwrap();
    drop((b, c));
    let mut b = nodes.open(Member::B);
    let mut c = nodes.open(Member::C);
    let (migrated, original) = b.pending_write().unwrap().unwrap();
    assert_eq!(migrated.epoch, 2);
    assert_eq!(migrated.sequence, old.sequence);
    assert_eq!(original, incoming);
    assert!(b.with_stores_at(&c.status(), times).is_err());
    let record = bc(&mut b, &mut c, &incoming);
    assert_eq!(
        record.primary.shards.each_ref().map(|s| s.last_lsn),
        prepared.primary.shards.each_ref().map(|s| s.last_lsn),
    );
    assert_eq!(b.committed_retry(2, &raw(10)).unwrap(), Some(first));
    assert_eq!(
        b.with_stores_at(&c.status(), times).unwrap(),
        [vec![10, 20], vec![10, 20]]
    );
    assert_eq!(times(&c.stores), [vec![20], vec![20]]);
    assert_eq!(
        c.status().coverage,
        DataCoverage {
            complete_history: false,
            missing_through: Some(1),
            first_data_sequence: Some(2),
            through_sequence: Some(2),
        }
    );
    assert!(c.with_stores_at(&b.status(), times).is_err());

    b.close().unwrap();
    c.close().unwrap();
    drop((b, c));
    let b = nodes.open(Member::B);
    let c = nodes.open(Member::C);
    assert_eq!(
        b.with_stores_at(&c.status(), times).unwrap(),
        [vec![10, 20], vec![10, 20]]
    );
    assert_eq!(times(&c.stores), [vec![20], vec![20]]);
    assert_eq!(c.committed_certificate(2).unwrap(), Some(record));
}

#[test]
fn a_legitimate_older_b_root_cannot_open_reads_against_c() {
    fn copy_dir(from: &Path, to: &Path) {
        fs::create_dir(to).unwrap();
        for entry in fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            let dest = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy_dir(&entry.path(), &dest);
            } else {
                fs::copy(entry.path(), dest).unwrap();
            }
        }
    }

    let nodes = Nodes::new();
    let mut a = nodes.open(Member::A);
    let mut b = nodes.open(Member::B);
    let mut c = nodes.open(Member::C);
    ab(&mut a, &mut b, &mut c, &raw(1));
    b.close().unwrap();
    drop(b);
    let old_root = nodes.dir.path().join("old-b");
    copy_dir(&nodes.path(Member::B), &old_root);
    let mut b = nodes.open(Member::B);
    ab(&mut a, &mut b, &mut c, &raw(2));

    let old = ClusterStore::open(&old_root, config(Member::B)).unwrap();
    assert!(old.with_stores_at(&c.status(), times).is_err());
    assert_eq!(
        b.with_stores_at(&c.status(), times).unwrap(),
        [vec![1, 2], vec![1, 2]]
    );
}

#[test]
fn late_c_commit_recovers_before_new_fence_and_rejects_wrong_shard_receipt() {
    let nodes = Nodes::new();
    let mut a = nodes.open(Member::A);
    let mut b = nodes.open(Member::B);
    let mut c = nodes.open(Member::C);
    let incoming = raw(1);
    let plan = b.begin_write(1, &incoming).unwrap();
    let receipt = a.replicate(&plan, &incoming).unwrap();
    let mut wrong = receipt.clone();
    wrong.shards.swap(0, 1);
    assert!(b.prepare_commit(&plan, &wrong).is_err());
    let record = b.prepare_commit(&plan, &receipt).unwrap();
    a.publish(&record).unwrap();
    let premature = b.begin_fence().unwrap();
    let witnessed = c.record_commit(&record).unwrap();
    assert!(c.record_fence(&premature).is_err());
    b.finish_commit(&record, &witnessed).unwrap();
    let fence = b.begin_fence().unwrap();
    assert_eq!(fence.sequence, 1);
    assert!(c.record_fence(&fence).is_ok());
}

#[test]
fn reopens_b_with_only_the_first_shard_durable() {
    let nodes = Nodes::new();
    let mut a = nodes.open(Member::A);
    let mut b = nodes.open(Member::B);
    let mut c = nodes.open(Member::C);
    let incoming = raw(5);
    let mut decoded = Decoded::new(&incoming).unwrap();
    let plan = decoded.plan(&b.journal, &incoming, &b.catalogs).unwrap();
    b.begin_intent(&plan, &incoming).unwrap();
    let lsn = super::disk::test_only_append_first(&b, &plan, &mut decoded);
    b.close().unwrap();
    drop(b);

    let mut b = nodes.open(Member::B);
    assert!(b.with_stores_at(&c.status(), times).is_err());
    assert!(b.begin_write(1, &raw(6)).is_err());
    let record = ab(&mut a, &mut b, &mut c, &incoming);
    assert_eq!(record.primary.shards[0].last_lsn, Some(lsn));
    assert_eq!(
        b.with_stores_at(&c.status(), times).unwrap(),
        [vec![5], vec![5]]
    );
}

fn seal(b: &mut ClusterStore, c: &mut ClusterStore) -> Fence {
    let fence = b.begin_fence().unwrap();
    let witnessed = c.record_fence(&fence).unwrap();
    b.finish_fence(&fence, &witnessed).unwrap();
    fence
}

fn apply_next(b: &ClusterStore, c: &ClusterStore) {
    let repair = c.history_repair().unwrap();
    let step = c.history_step().unwrap().unwrap();
    let input = (step.record.plan.epoch == 1).then(|| {
        let source = b.history_source(step.record.plan.sequence).unwrap();
        (
            source.fence.clone(),
            source.record.clone(),
            source.read().unwrap(),
        )
    });
    repair.apply(step, input).unwrap();
}

fn proto_message(output: &mut Vec<u8>, tag: u8, body: &[u8]) {
    output.push(tag);
    let mut size = body.len();
    while size >= 128 {
        output.push((size as u8 & 0x7f) | 0x80);
        size >>= 7;
    }
    output.push(size as u8);
    output.extend_from_slice(body);
}

fn sample_with_metadata(time: Option<(i64, f64)>, notes: &[&[u8]]) -> RawWrite {
    let mut payload = Vec::new();
    if let Some((timestamp, value)) = time {
        encode_series(
            &mut payload,
            &[("__name__", "route_0")],
            &[Sample { timestamp, value }],
        );
    }
    for note in notes {
        let mut record = vec![8, 2];
        proto_message(&mut record, 0x12, b"route_0");
        proto_message(&mut record, 0x22, note);
        proto_message(&mut payload, 0x1a, &record);
    }
    RawWrite {
        protocol: WriteProtocol::V1,
        payload: payload.into(),
    }
}

fn histogram_at(timestamp: i64) -> RawWrite {
    use hourwing_remote::histogram::{encode_sample, Histogram, HistogramCounts, ResetHint};
    let mut histogram = Vec::new();
    encode_sample(
        timestamp,
        &Histogram {
            schema: 0,
            zero_threshold: 0.0,
            sum: 0.0,
            reset_hint: ResetHint::Unknown,
            positive_spans: vec![],
            negative_spans: vec![],
            custom_values: vec![],
            counts: HistogramCounts::Integer {
                count: 2,
                zero_count: 2,
                positive_deltas: vec![],
                negative_deltas: vec![],
            },
        },
        &mut histogram,
    );
    let mut name = Vec::new();
    proto_message(&mut name, 0x0a, b"__name__");
    proto_message(&mut name, 0x12, b"route_0");
    let mut series = Vec::new();
    proto_message(&mut series, 0x0a, &name);
    proto_message(&mut series, 0x22, &histogram);
    let mut payload = Vec::new();
    proto_message(&mut payload, 0x0a, &series);
    RawWrite {
        protocol: WriteProtocol::V1,
        payload: payload.into(),
    }
}

fn typed_rows(stores: &[Store<RealFs>; 2]) -> [Vec<(i64, hourwing_remote::SampleValue)>; 2] {
    stores.each_ref().map(|store| {
        let mut rows = Vec::new();
        let mut budget = hourwing_engine::store::ExportBudget::new(64, 128);
        store
            .export_typed_bounded(&[], i64::MIN, i64::MAX, &mut budget, |_, times, values| {
                rows.extend(times.iter().copied().zip(values.iter().cloned()));
                Ok(())
            })
            .unwrap();
        rows
    })
}

#[test]
fn repairs_in_original_order_with_metadata_duplicates_late_rows_and_histogram_conflicts() {
    let nodes = Nodes::new();
    let mut a = nodes.open(Member::A);
    let mut b = nodes.open(Member::B);
    let mut c = nodes.open(Member::C);
    c.enable_history_repair().unwrap();
    assert!(c.history_step().unwrap().is_none());

    let original = sample_with_metadata(Some((20, 2.0)), &[b"original", b"original"]);
    let old = ab(&mut a, &mut b, &mut c, &original);
    let empty = sample_with_metadata(None, &[]);
    ab(&mut a, &mut b, &mut c, &empty);
    ab(&mut a, &mut b, &mut c, &histogram_at(20));
    assert!(b.history_source(old.plan.sequence).is_err());
    let fence = seal(&mut b, &mut c);
    assert!(b.history_source(0).is_err());
    assert!(b.history_source(fence.sequence + 1).is_err());

    // First replay can start at the fixed fence without application traffic.
    c.certify_history(&b.status()).unwrap();
    assert!(c.with_repaired_stores(typed_rows).is_err());
    let repair = c.history_repair().unwrap();
    let duplicate = c.history_step().unwrap().unwrap();
    apply_next(&b, &c);
    repair
        .apply(
            duplicate,
            Some((fence.clone(), old.clone(), original.clone())),
        )
        .unwrap();
    assert_eq!(repair.progress().unwrap(), 1);

    let metadata = sample_with_metadata(None, &[b"original", b"new help", b"new help"]);
    let meta_record = bc(&mut b, &mut c, &metadata);
    assert_eq!(meta_record.plan.counts(), (0, 0));
    assert_eq!(
        meta_record
            .plan
            .shards
            .iter()
            .flat_map(|shard| &shard.metadata_indices)
            .copied()
            .collect::<Vec<_>>(),
        vec![1]
    );
    let overlap = sample_with_metadata(Some((20, 5.0)), &[]);
    let overlapping_record = bc(&mut b, &mut c, &overlap);
    let late_histogram = bc(&mut b, &mut c, &histogram_at(10));

    assert_eq!(b.committed_retry(2, &original).unwrap(), Some(old));
    let native_watermarks = c.status().sample_watermarks;
    assert!(c.with_repaired_stores(typed_rows).is_err());
    while c.history_step().unwrap().is_some() {
        apply_next(&b, &c);
    }
    let expected = b.with_stores_at(&c.status(), typed_rows).unwrap();
    let expected_catalogs = b
        .with_stores_at(&c.status(), disk::catalogs)
        .unwrap()
        .unwrap();
    assert!(c.with_repaired_stores(typed_rows).is_err());
    c.certify_history(&b.status()).unwrap();
    assert_eq!(c.with_repaired_stores(typed_rows).unwrap(), expected);
    assert_eq!(
        c.with_repaired_stores(disk::catalogs).unwrap().unwrap(),
        expected_catalogs
    );
    assert_eq!(expected.iter().map(Vec::len).sum::<usize>(), 2);
    assert!(expected
        .iter()
        .flatten()
        .any(|(time, value)| *time == 10
            && matches!(value, hourwing_remote::SampleValue::Histogram(_))));
    let status = c.status();
    assert_eq!(status.sample_watermarks, native_watermarks);
    assert_eq!(
        c.committed_certificate(overlapping_record.plan.sequence)
            .unwrap(),
        Some(overlapping_record)
    );
    assert_eq!(
        c.committed_certificate(late_histogram.plan.sequence)
            .unwrap(),
        Some(late_histogram)
    );
    let history = status.history_repair.unwrap();
    assert_eq!(history.planned_ab, history.installed_ab);
    assert_eq!(history.planned_ab.batches, 3);
    assert_eq!(history.planned_ab.points, 2);
    assert!(history.complete && history.read_ready);
    assert!(history.completed_unix_ms >= history.started_unix_ms);
    assert_ne!(status.store_ids, history.store_ids);

    drop(repair);
    c.close().unwrap();
    drop(c);
    let mut c = nodes.open(Member::C);
    assert!(c.status().history_repair.is_none());
    assert!(c.with_repaired_stores(typed_rows).is_err());
    c.enable_history_repair().unwrap();
    assert!(c.with_repaired_stores(typed_rows).is_err());
    let (repaired, native) = c
        .with_audited_history(|repaired, native| (typed_rows(repaired), typed_rows(native)))
        .unwrap();
    assert_eq!(repaired, expected);
    assert_eq!(native, typed_rows(&c.stores));
    assert_eq!(c.status().sample_watermarks, native_watermarks);
    let offline = ClusterStore::status_at(&nodes.path(Member::C), config(Member::C)).unwrap();
    assert!(offline.history_repair.as_ref().unwrap().complete);
    assert!(!offline.history_repair.unwrap().read_ready);
}

#[test]
fn empty_fence_and_offline_bc_replay_pin_only_the_certified_prefix() {
    let nodes = Nodes::new();
    let mut b = nodes.open(Member::B);
    let mut c = nodes.open(Member::C);
    c.enable_history_repair().unwrap();
    assert_eq!(seal(&mut b, &mut c).sequence, 0);
    assert!(c.history_step().unwrap().is_none());
    c.certify_history(&b.status()).unwrap();
    assert!(c
        .with_repaired_stores(times)
        .unwrap()
        .iter()
        .all(Vec::is_empty));

    let first = bc(&mut b, &mut c, &raw(10));
    let old_status = b.status();
    c.certify_history(&old_status).unwrap();
    assert!(c.with_repaired_stores(times).is_err());
    let repair = c.history_repair().unwrap();
    // B's final certification can arrive before C's local projection catches up.
    repair
        .apply(c.history_step().unwrap().unwrap(), None)
        .unwrap();
    assert_eq!(c.with_repaired_stores(times).unwrap(), [vec![10], vec![10]]);

    let next = raw(20);
    let plan = b.begin_write(2, &next).unwrap();
    let receipt = c.replicate(&plan, &next).unwrap();
    assert_eq!(c.status().sequence, first.plan.sequence);
    assert!(c.status().pending.is_some());
    assert!(c.status().history_repair.unwrap().read_ready);
    assert!(c.history_step().unwrap().is_none());
    assert!(b.with_stores_at(&c.status(), times).is_err());
    assert_eq!(c.with_repaired_stores(times).unwrap(), [vec![10], vec![10]]);

    let next = b.prepare_commit(&plan, &receipt).unwrap();
    c.record_commit(&next).unwrap();
    assert!(c.with_repaired_stores(times).is_err());
    b.finish_commit(&next, &next).unwrap();
    c.certify_history(&b.status()).unwrap();
    assert!(c.certify_history(&old_status).is_err());
    drop(b);
    let native_raw = nodes
        .path(Member::C)
        .join("raw")
        .join(disk::raw_name(next.plan.sequence));
    let original = fs::read(&native_raw).unwrap();
    fs::write(&native_raw, &raw(99).payload).unwrap();
    assert!(repair
        .apply(c.history_step().unwrap().unwrap(), None)
        .is_err());
    assert!(c.with_repaired_stores(times).is_err());
    fs::write(&native_raw, &original).unwrap();
    repair
        .apply(c.history_step().unwrap().unwrap(), None)
        .unwrap();
    assert_eq!(
        c.with_repaired_stores(times).unwrap(),
        [vec![10, 20], vec![10, 20]]
    );
}

#[test]
fn rejects_wrong_fence_wrong_body_and_swapped_archive_then_resumes_partial_shard() {
    let nodes = Nodes::new();
    let mut a = nodes.open(Member::A);
    let mut b = nodes.open(Member::B);
    let mut c = nodes.open(Member::C);
    let first_raw = raw(10);
    let first = ab(&mut a, &mut b, &mut c, &first_raw);
    let second = ab(&mut a, &mut b, &mut c, &raw(20));
    let fence = seal(&mut b, &mut c);
    c.enable_history_repair().unwrap();
    let repair = c.history_repair().unwrap();
    let wrong_fence = Fence {
        sequence: 1,
        ..fence.clone()
    };
    assert!(repair
        .apply(
            c.history_step().unwrap().unwrap(),
            Some((wrong_fence, first.clone(), first_raw.clone()))
        )
        .is_err());
    assert!(repair
        .apply(
            c.history_step().unwrap().unwrap(),
            Some((fence.clone(), second, first_raw.clone()))
        )
        .is_err());
    assert!(repair
        .apply(
            c.history_step().unwrap().unwrap(),
            Some((fence.clone(), first.clone(), raw(99)))
        )
        .is_err());
    assert_eq!(repair.progress().unwrap(), 0);

    repair.test_stage_first(&c.history_step().unwrap().unwrap(), &first_raw);
    drop(repair);
    c.close().unwrap();
    drop(c);
    let mut c = nodes.open(Member::C);
    c.enable_history_repair().unwrap();
    assert_eq!(c.history_repair().unwrap().progress().unwrap(), 1);
    apply_next(&b, &c);
    c.certify_history(&b.status()).unwrap();
    assert_eq!(
        c.with_repaired_stores(times).unwrap(),
        [vec![10, 20], vec![10, 20]]
    );
    c.close().unwrap();
    drop(c);

    let repair_raw = nodes.path(Member::C).join("history-v1/raw");
    fs::copy(
        repair_raw.join(disk::raw_name(2)),
        repair_raw.join(disk::raw_name(1)),
    )
    .unwrap();
    let mut c = nodes.open(Member::C);
    assert!(c.enable_history_repair().is_err());
    assert!(c.with_repaired_stores(times).is_err());
    assert_eq!(c.status().sequence, 2);
}

#[test]
fn offline_compaction_preserves_pending_native_and_partial_history() {
    let nodes = Nodes::new();
    let mut a = nodes.open(Member::A);
    let mut b = nodes.open(Member::B);
    let mut c = nodes.open(Member::C);
    let padded = |time| {
        let mut input = raw(time);
        let mut body = input.payload.to_vec();
        proto_message(&mut body, 0x7a, &vec![0; 64 << 10]);
        input.payload = body.into();
        input
    };
    let first = padded(10);
    let second = padded(20);
    let third = padded(30);
    let fourth = padded(40);
    let ab_commit = ab(&mut a, &mut b, &mut c, &first);
    let interrupted_ab = ab(&mut a, &mut b, &mut c, &second);
    seal(&mut b, &mut c);
    let bc_commit = bc(&mut b, &mut c, &third);
    let plan = b.begin_write(2, &fourth).unwrap();
    let receipt = c.replicate(&plan, &fourth).unwrap();

    let c_root = nodes.path(Member::C);
    let history = c_root.join("history-v1");
    assert!(ClusterStore::compact_archive_at(&c_root, config(Member::C)).is_err());
    assert!(!history.exists());
    c.enable_history_repair().unwrap();
    apply_next(&b, &c);
    c.history_repair()
        .unwrap()
        .test_stage_first(&c.history_step().unwrap().unwrap(), &second);
    c.close().unwrap();
    drop(c);

    let cursor = fs::read(history.join("progress.json")).unwrap();
    let native_pending = c_root.join(disk::RAW).join(disk::raw_name(plan.sequence));
    let history_pending = history
        .join(disk::RAW)
        .join(disk::raw_name(interrupted_ab.plan.sequence));
    let native_committed = c_root
        .join(disk::RAW)
        .join(disk::raw_name(bc_commit.plan.sequence));
    let mut corrupted = first.payload.to_vec();
    corrupted[0] ^= 1;
    let applied_body = history
        .join(disk::RAW)
        .join(disk::raw_name(ab_commit.plan.sequence));
    fs::write(&applied_body, corrupted).unwrap();
    assert!(ClusterStore::compact_archive_at(&c_root, config(Member::C)).is_err());
    assert_eq!(&fs::read(native_committed).unwrap()[..], &third.payload[..]);
    fs::write(applied_body, &first.payload).unwrap();
    let report =
        serde_json::to_value(ClusterStore::compact_archive_at(&c_root, config(Member::C)).unwrap())
            .unwrap();
    assert_eq!(report["history_through_sequence"], ab_commit.plan.sequence);
    assert_eq!(report["native_pending"]["sequence"], plan.sequence);
    assert_eq!(
        report["history_pending"]["sequence"],
        interrupted_ab.plan.sequence
    );
    assert_eq!(report["history_pending"]["archive"], "history");
    assert_eq!(
        report["history_applied"]["logical_bytes"],
        first.payload.len() as u64
    );
    assert!(report["reclaimed_allocated_bytes"].as_u64().unwrap() > 0);
    assert_eq!(fs::read(history.join("progress.json")).unwrap(), cursor);
    assert_eq!(&fs::read(native_pending).unwrap()[..], &fourth.payload[..]);
    assert_eq!(&fs::read(history_pending).unwrap()[..], &second.payload[..]);

    let mut c = nodes.open(Member::C);
    c.enable_history_repair().unwrap();
    assert_eq!(
        c.history_repair().unwrap().progress().unwrap(),
        interrupted_ab.plan.sequence
    );
    c.history_repair()
        .unwrap()
        .test_stage_first(&c.history_step().unwrap().unwrap(), &third);
    c.close().unwrap();
    drop(c);
    let report =
        serde_json::to_value(ClusterStore::compact_archive_at(&c_root, config(Member::C)).unwrap())
            .unwrap();
    assert_eq!(
        report["history_pending"]["sequence"],
        bc_commit.plan.sequence
    );
    assert_eq!(report["history_pending"]["archive"], "native");
    assert_eq!(report["native_committed"]["reclaimed_bytes"], 0);

    let mut c = nodes.open(Member::C);
    c.enable_history_repair().unwrap();
    assert_eq!(
        c.history_repair().unwrap().progress().unwrap(),
        bc_commit.plan.sequence
    );
    assert_eq!(
        c.pending_write().unwrap(),
        Some((plan.clone(), fourth.clone()))
    );
    let record = b.prepare_commit(&plan, &receipt).unwrap();
    let witnessed = c.record_commit(&record).unwrap();
    b.finish_commit(&record, &witnessed).unwrap();
    apply_next(&b, &c);
    assert_eq!(
        c.with_audited_history(|stores, _| times(stores)).unwrap(),
        [vec![10, 20, 30, 40], vec![10, 20, 30, 40]]
    );

    let source = b.history_source(ab_commit.plan.sequence).unwrap();
    b.close().unwrap();
    drop(b);
    let b_root = nodes.path(Member::B);
    assert!(ClusterStore::compact_archive_at(&b_root, config(Member::B)).is_err());
    assert_eq!(source.read().unwrap(), first);
    assert!(ClusterStore::compact_archive_at(&b_root, config(Member::A)).is_err());
    ClusterStore::compact_archive_at(&b_root, config(Member::B)).unwrap();
    let b = nodes.open(Member::B);
    assert_eq!(
        b.history_source(ab_commit.plan.sequence)
            .unwrap()
            .read()
            .unwrap(),
        first
    );
    assert_eq!(b.committed_retry(2, &first).unwrap(), Some(ab_commit));
}

#[test]
fn ac_rewitnesses_published_ab_head_across_interrupted_fence() {
    let nodes = Nodes::new();
    let mut a = nodes.open(Member::A);
    let mut b = nodes.open(Member::B);
    let mut c = nodes.open(Member::C);
    ab(&mut a, &mut b, &mut c, &raw(10));

    let incoming = raw(20);
    let plan = b.begin_write(1, &incoming).unwrap();
    let receipt = a.replicate(&plan, &incoming).unwrap();
    let record = b.prepare_commit(&plan, &receipt).unwrap();
    a.publish(&record).unwrap();

    let stale = c.status();
    let competing = b.begin_fence().unwrap();
    let pin = a.begin_fence_to(3).unwrap();
    assert_eq!(
        (pin.sequence, pin.chain),
        (record.plan.sequence, record.chain)
    );
    assert!(c.record_fence_to(3, &pin).is_err());
    assert!(a.finish_fence_to(3, &pin, &competing).is_err());

    a.close().unwrap();
    drop(a);
    let mut a = nodes.open(Member::A);
    assert!(a.status().fencing);
    assert_eq!(a.begin_fence_to(3).unwrap(), pin);
    assert_eq!(a.pending_write().unwrap(), None);
    assert!(a.with_stores_at(&stale, times).is_err());

    let published = a.committed_certificate(pin.sequence).unwrap().unwrap();
    assert_eq!(published, record);
    c.record_commit(&published).unwrap();
    assert!(c.record_fence(&competing).is_err());
    let decision = c.record_fence_to(3, &pin).unwrap();

    c.close().unwrap();
    drop(c);
    let mut c = nodes.open(Member::C);
    assert_eq!(c.record_fence_to(3, &pin).unwrap(), decision);
    assert_eq!(a.status().epoch, 1);
    assert!(a.with_stores_at(&c.status(), times).is_err());
    a.finish_fence_to(3, &pin, &decision).unwrap();
    assert_eq!(a.committed_retry(3, &incoming).unwrap(), Some(record));
    assert_eq!(
        a.with_stores_at(&c.status(), times).unwrap(),
        [vec![10, 20], vec![10, 20]]
    );
    assert!(b.with_stores_at(&c.status(), times).is_err());
    assert!(c.with_stores_at(&a.status(), times).is_err());
}

#[test]
fn a_reproposes_unpublished_ab_intent_and_recovers_prepared_ac() {
    let nodes = Nodes::new();
    let mut a = nodes.open(Member::A);
    let mut b = nodes.open(Member::B);
    let mut c = nodes.open(Member::C);
    let first = ab(&mut a, &mut b, &mut c, &raw(10));
    let input = raw(20);
    let plan = b.begin_write(1, &input).unwrap();
    let ab_receipt = a.replicate(&plan, &input).unwrap();
    let delayed = b.prepare_commit(&plan, &ab_receipt).unwrap();

    assert!(a.begin_write(1, &input).is_err());
    let pin = a.begin_fence_to(3).unwrap();
    assert_eq!(pin.chain, first.chain);
    assert!(a.replicate(&plan, &input).is_err());
    assert!(a.publish(&delayed).is_err());

    let decision = c.record_fence_to(3, &pin).unwrap();
    assert!(c.record_commit(&delayed).is_err());
    assert!(a.publish(&delayed).is_err());
    a.finish_fence_to(3, &pin, &decision).unwrap();
    assert!(a.with_stores_at(&c.status(), times).is_err());
    assert!(a.begin_write(3, &raw(30)).is_err());

    a.close().unwrap();
    drop(a);
    let mut a = nodes.open(Member::A);
    let (reproposed, archived) = a.pending_write().unwrap().unwrap();
    assert_eq!(archived, input);
    assert_eq!(reproposed, WritePlan { epoch: 3, ..plan });
    assert_eq!(a.begin_write(3, &input).unwrap(), reproposed);

    let receipt = c.replicate(&reproposed, &input).unwrap();
    let mut wrong = receipt.clone();
    wrong.epoch = 2;
    assert!(a.prepare_commit(&reproposed, &wrong).is_err());
    let prepared = a.prepare_commit(&reproposed, &receipt).unwrap();
    assert_eq!(
        prepared.primary,
        MemberReceipt {
            epoch: 3,
            ..ab_receipt
        }
    );
    assert!(a.with_stores_at(&c.status(), times).is_err());

    let witnessed = c.record_commit(&prepared).unwrap();
    a.close().unwrap();
    c.close().unwrap();
    drop((a, c));
    let mut a = nodes.open(Member::A);
    let c = nodes.open(Member::C);
    assert_eq!(a.prepared_commit(), Some(prepared.clone()));
    assert_eq!(
        c.committed_certificate(reproposed.sequence).unwrap(),
        Some(witnessed.clone())
    );
    assert!(a.with_stores_at(&c.status(), times).is_err());
    a.finish_commit(&prepared, &witnessed).unwrap();
    assert_eq!(
        a.with_stores_at(&c.status(), times).unwrap(),
        [vec![10, 20], vec![10, 20]]
    );
    assert_eq!(times(&c.stores), [vec![20], vec![20]]);
    assert_eq!(c.status().coverage.missing_through, Some(1));
    assert_eq!(c.status().coverage.first_data_sequence, Some(2));
    assert_eq!(a.committed_retry(3, &input).unwrap(), Some(prepared));
    assert_eq!(a.committed_retry(3, &raw(10)).unwrap(), Some(first));
}

#[test]
fn ac_reuses_first_shard_wal_after_crash_before_a_applied_both() {
    let nodes = Nodes::new();
    let mut a = nodes.open(Member::A);
    let mut b = nodes.open(Member::B);
    let mut c = nodes.open(Member::C);
    let input = raw(10);
    let plan = b.begin_write(1, &input).unwrap();
    let mut decoded = Decoded::new(&input).unwrap();
    a.begin_intent(&plan, &input).unwrap();
    let lsn = disk::test_only_append_first(&a, &plan, &mut decoded);
    let pin = a.begin_fence_to(3).unwrap();
    let witnessed = c.record_fence_to(3, &pin).unwrap();
    a.close().unwrap();
    drop(a);

    let mut a = nodes.open(Member::A);
    assert!(a.replicate(&plan, &input).is_err());
    a.finish_fence_to(3, &pin, &witnessed).unwrap();
    let record = ac(&mut a, &mut c, &input);
    assert_eq!(record.plan, WritePlan { epoch: 3, ..plan });
    assert_eq!(record.primary.shards[0].last_lsn, Some(lsn));
    assert_eq!(a.stores[0].replica_receipts().unwrap().len(), 1);
    assert_eq!(
        a.with_stores_at(&c.status(), times).unwrap(),
        [vec![10], vec![10]]
    );
}

#[test]
fn c_keeps_one_successor_at_the_same_cut_after_reopen() {
    for target in [2, 3] {
        let nodes = Nodes::new();
        let mut a = nodes.open(Member::A);
        let mut b = nodes.open(Member::B);
        let mut c = nodes.open(Member::C);
        ab(&mut a, &mut b, &mut c, &raw(10));
        assert!(a.begin_fence().is_err());
        assert!(b.begin_fence_to(3).is_err());

        let bc = b.begin_fence().unwrap();
        let ac = a.begin_fence_to(3).unwrap();
        assert_eq!(bc.layout, ac.layout);
        assert_eq!(bc.sequence, ac.sequence);
        assert_eq!(bc.chain, ac.chain);
        assert_ne!(bc, ac);
        let legacy = serde_json::to_value(&bc).unwrap();
        assert!(legacy.get("target_epoch").is_none());
        assert_eq!(serde_json::from_value::<Fence>(legacy).unwrap(), bc);
        assert_eq!(serde_json::to_value(&ac).unwrap()["target_epoch"], 3);

        let (chosen, other) = if target == 2 { (&bc, &ac) } else { (&ac, &bc) };
        assert!(c.record_fence_to(target, other).is_err());
        c.record_fence_to(target, chosen).unwrap();
        c.close().unwrap();
        drop(c);

        let mut c = nodes.open(Member::C);
        assert_eq!(c.status().epoch, target);
        assert_eq!(c.record_fence_to(target, chosen).unwrap(), *chosen);
        assert!(c.record_fence_to(other.target_epoch, other).is_err());
        assert!(c.record_fence_to(other.target_epoch, chosen).is_err());
        assert!(c.record_fence_to(1, chosen).is_err());
        let stale = Fence {
            chain: GENESIS,
            ..chosen.clone()
        };
        assert!(c.record_fence_to(target, &stale).is_err());
        if target == 2 {
            assert!(a.finish_fence_to(3, &ac, chosen).is_err());
        } else {
            assert!(b.finish_fence(&bc, chosen).is_err());
        }
    }
}

fn ac(a: &mut ClusterStore, c: &mut ClusterStore, raw: &RawWrite) -> CommitRecord {
    let plan = a.begin_write(3, raw).unwrap();
    let replica = c.replicate(&plan, raw).unwrap();
    let record = a.prepare_commit(&plan, &replica).unwrap();
    let witnessed = c.record_commit(&record).unwrap();
    a.finish_commit(&record, &witnessed).unwrap()
}

#[test]
fn ac_history_replays_ab_and_typed_ac_with_separate_catalogs() {
    let nodes = Nodes::new();
    let mut a = nodes.open(Member::A);
    let mut b = nodes.open(Member::B);
    let mut c = nodes.open(Member::C);
    c.enable_history_repair().unwrap();
    let mut ab_input = sample_with_metadata(Some((10, 2.0)), &[b"in AB"]);
    let mut padded = ab_input.payload.to_vec();
    proto_message(&mut padded, 0x7a, &vec![0; 64 << 10]);
    ab_input.payload = padded.into();
    let ab_record = ab(&mut a, &mut b, &mut c, &ab_input);
    let pin = a.begin_fence_to(3).unwrap();
    let witnessed = c.record_fence_to(3, &pin).unwrap();
    a.finish_fence_to(3, &pin, &witnessed).unwrap();

    let typed = histogram_at(20);
    let histogram = ac(&mut a, &mut c, &typed);
    assert_eq!(histogram.plan.counts(), (0, 1));
    let metadata = sample_with_metadata(None, &[b"in AB", b"in AC", b"in AC"]);
    let record = ac(&mut a, &mut c, &metadata);
    assert_eq!(record.plan.counts(), (0, 0));
    assert_eq!(
        record
            .plan
            .shards
            .iter()
            .flat_map(|s| s.metadata_indices.iter())
            .copied()
            .collect::<Vec<_>>(),
        vec![1]
    );
    assert_ne!(
        record.primary.shards.each_ref().map(|s| s.metadata_bytes),
        record.replica.shards.each_ref().map(|s| s.metadata_bytes)
    );

    assert!(b.history_source(ab_record.plan.sequence).is_err());
    assert!(a.history_source(histogram.plan.sequence).is_err());
    assert!(c.certify_history(&b.status()).is_err());
    c.certify_history(&a.status()).unwrap();
    assert!(c.with_repaired_stores(typed_rows).is_err());
    apply_next(&a, &c);
    let expected_rows = a.with_stores_at(&c.status(), typed_rows).unwrap();
    let expected_catalogs = a
        .with_stores_at(&c.status(), disk::catalogs)
        .unwrap()
        .unwrap();

    a.close().unwrap();
    c.close().unwrap();
    drop((a, c));
    let a_root = nodes.path(Member::A);
    ClusterStore::compact_archive_at(&a_root, config(Member::A)).unwrap();
    assert!(!a_root
        .join(disk::RAW)
        .join(disk::raw_name(ab_record.plan.sequence))
        .exists());

    let a = nodes.open(Member::A);
    assert_eq!(
        a.committed_retry(3, &ab_input).unwrap(),
        Some(ab_record.clone())
    );
    assert_eq!(
        a.history_source(ab_record.plan.sequence)
            .unwrap()
            .read()
            .unwrap(),
        ab_input
    );
    let mut c = nodes.open(Member::C);
    c.enable_history_repair().unwrap();
    assert_eq!(c.history_repair().unwrap().progress().unwrap(), 1);
    assert!(!c.status().coverage.complete_history);
    assert_ne!(typed_rows(&c.stores), expected_rows);
    while c.history_step().unwrap().is_some() {
        apply_next(&a, &c);
    }
    assert!(c.with_repaired_stores(typed_rows).is_err());
    c.certify_history(&a.status()).unwrap();
    assert_eq!(c.with_repaired_stores(typed_rows).unwrap(), expected_rows);
    assert_eq!(
        c.with_repaired_stores(disk::catalogs).unwrap().unwrap(),
        expected_catalogs
    );
    assert!(c.status().history_repair.unwrap().read_ready);
    assert!(!c.status().coverage.complete_history);
}

#[test]
fn cold_c_rejects_wrong_ac_destination_cut_and_receipt_role() {
    let nodes = Nodes::new();
    let mut a = nodes.open(Member::A);
    let mut b = nodes.open(Member::B);
    let mut c = nodes.open(Member::C);
    ab(&mut a, &mut b, &mut c, &raw(10));
    let pin = a.begin_fence_to(3).unwrap();
    let witnessed = c.record_fence_to(3, &pin).unwrap();
    a.finish_fence_to(3, &pin, &witnessed).unwrap();
    let record = ac(&mut a, &mut c, &raw(20));
    c.close().unwrap();
    drop(c);

    let mut wrong_primary = record.primary.clone();
    wrong_primary.member = Member::B;
    for (shard, receipt) in wrong_primary.shards.iter_mut().enumerate() {
        receipt.store_id = config(Member::C).store_ids[Member::B.index()][shard];
    }
    let wrong_role = CommitRecord::new(record.plan, wrong_primary, record.replica);
    let root = nodes.path(Member::C);
    let state_path = root.join(log::STATE);
    let original = fs::read(&state_path).unwrap();
    let snapshot: serde_json::Value = serde_json::from_slice(&original).unwrap();
    for bad in [
        ("target_epoch", serde_json::json!(2)),
        ("sequence", serde_json::json!(0)),
        ("chain", serde_json::json!(GENESIS)),
    ] {
        let mut state = snapshot.clone();
        state["fence"][bad.0] = bad.1;
        fs::write(&state_path, serde_json::to_vec(&state).unwrap()).unwrap();
        assert!(ClusterStore::open(&root, config(Member::C)).is_err());
    }
    let mut state = snapshot;
    state["commits"][1] = serde_json::to_value(wrong_role).unwrap();
    fs::write(&state_path, serde_json::to_vec(&state).unwrap()).unwrap();
    assert!(ClusterStore::open(&root, config(Member::C)).is_err());
    fs::write(&state_path, original).unwrap();
    assert_eq!(nodes.open(Member::C).status().epoch, 3);
}
