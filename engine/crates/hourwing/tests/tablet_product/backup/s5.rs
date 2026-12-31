// SPDX-License-Identifier: Apache-2.0
//! Bind each S5 sample to the same committed sub-batch on both stopped source disks.
//! The restore can only check this decision, never supply a missing receipt.
use super::*;
use hourwing_cluster::{backup_inspect::inspect_backup_node_dir, runtime::SystemMonoClock};
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    protocol_digest, ExportedRetryLedgerEntry, ScopeGroupId, SubBatchId, TabletId,
    TabletStorageEngine, DEFAULT_MACRO_SEGMENTS, SLOTS_PER_MACRO_SEGMENT,
};
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use std::ops::Range;

const METRIC: &str = "s5_backup_metric";
const WRITE: &str = "/r/s5:bak/api/v1/write";
const SERIES: usize = 16;
const BEFORE: &str = "s5_before_cut";
const AFTER: &str = "s5_after_cut";

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[derive(Debug)]
pub(super) struct Batch {
    pub ts: i64,
    pub value: f64,
    start: u64,
    end: u64,
    body: Vec<u8>,
}

pub(super) fn write_batch(addr: SocketAddr, ts: i64, value: f64) -> Result<Batch, String> {
    let mut raw = Vec::new();
    for s in 0..SERIES {
        let sid = format!("s-{s:02}");
        encode_series(
            &mut raw,
            &[("__name__", METRIC), ("s", &sid)],
            &[Sample {
                timestamp: ts,
                value,
            }],
        );
    }
    let body = snappy_compress(&raw);
    let start = now_ms();
    let (status, reply) =
        post_raw_backup(addr, WRITE, &body).map_err(|e| format!("ts={ts} transport: {e}"))?;
    let end = now_ms();
    if status != 204 {
        return Err(format!(
            "ts={ts} HTTP {status}: {}",
            String::from_utf8_lossy(&reply)
        ));
    }
    Ok(Batch {
        ts,
        value,
        start,
        end,
        body,
    })
}

pub(super) struct Reservation {
    owner: Value,
    probe: Batch,
}

pub(super) fn create_during_writes(
    node: &Node,
    command: &mut Command,
) -> (std::process::Output, Option<Reservation>) {
    // Keep the periodic writer unchanged. Submit one distinct batch on observing ReserveV2,
    // without blocking the cut. A late request does not qualify as an overlap.
    let path = node.dir.join("disk/backups-v2/s5-live-cut-1/owner.json");
    thread::scope(|scope| {
        let create = scope.spawn(move || command.output().expect("run online.py create"));
        let mut reservation = None;
        while !create.is_finished() {
            if let Some(owner) = fs::read(&path)
                .ok()
                .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
            {
                let probe = write_batch(node.external, TIME_MS - 1000, 0.25).unwrap();
                reservation = Some(Reservation { owner, probe });
                break;
            }
            thread::sleep(Duration::from_millis(1));
        }
        (create.join().unwrap(), reservation)
    })
}

fn check_metadata(node: &Node, stage: &str, after: bool) {
    let (code, body) = node.http("GET", "/r/s5:bak/api/v1/metadata", &[]).unwrap();
    let doc: Value = serde_json::from_slice(&body).unwrap();
    eprintln!(
        "S5_METADATA {}",
        json!({"stage":stage,"node":node.id,"code":code,"response":doc})
    );
    let mut expected = json!({});
    for family in [BEFORE, AFTER].into_iter().take(if after { 2 } else { 1 }) {
        expected[family] = json!([{"type":"gauge","help":family,"unit":"seconds"}]);
    }
    assert_eq!(code, 200);
    assert_eq!(
        doc,
        json!({"status":"success","data":expected}),
        "{stage} node {}",
        node.id
    );
}

pub(super) fn metadata_marker(node: &Node, after: bool) {
    let name = if after { AFTER } else { BEFORE };
    let mut raw = Vec::new();
    encode_metric_metadata(&mut raw, name, name, "seconds");
    let start = now_ms();
    let (code, body) = post_raw_backup(node.external, WRITE, &snappy_compress(&raw)).unwrap();
    eprintln!(
        "S5_MARKER {}",
        json!({"name":name,"start_ms":start,"end_ms":now_ms(),"code":code})
    );
    assert_eq!(code, 204, "{name}: {}", String::from_utf8_lossy(&body));
    check_metadata(node, name, after);
}

pub(super) struct Routes {
    scope: ScopeId,
    by_tablet: BTreeMap<u64, Vec<String>>,
    tablets: Vec<Value>,
}

fn status(node: &Node) -> Option<Value> {
    let (code, body) = node.http("GET", "/api/v1/status/cluster", &[]).ok()?;
    let mut doc: Value = serde_json::from_slice(&body).ok()?;
    (code == 200 && doc["status"] == "success").then(|| doc["data"].take())
}

pub(super) fn routes(node: &Node, config: &Path) -> Routes {
    let config: Value = serde_json::from_slice(&fs::read(config).unwrap()).unwrap();
    let k = u16::try_from(config["route_key_shared_k"]["s5:bak"].as_u64().unwrap()).unwrap();
    let (scope, tablets) = eventually("registered S5 scope and placement", || {
        let view = status(node)?;
        let route = view["routes"]
            .as_array()?
            .iter()
            .find(|r| r["route_key"] == "s5:bak")?;
        let scope = ScopeId(u32::try_from(route["scope_id"].as_u64()?).ok()?);
        let tablets = view["tablets"].as_array()?;
        (tablets.len() == 8).then(|| (scope, tablets.clone()))
    });
    let subset = select_shared_macro_subset(scope, DEFAULT_MACRO_SEGMENTS, k).unwrap();
    let mut by_tablet = BTreeMap::<u64, Vec<String>>::new();
    for i in 0..SERIES {
        let id = format!("s-{i:02}");
        let labels = [
            CanonicalLabel::new("__name__", METRIC).unwrap(),
            CanonicalLabel::new("s", id.as_str()).unwrap(),
        ];
        let slot = route_shared_slot(
            scope,
            &encode_canonical_label_bytes(&labels),
            &subset,
            SLOTS_PER_MACRO_SEGMENT,
        )
        .unwrap()
        .0 as u64;
        let mut matching = tablets.iter().filter(|t| {
            t["scope_group"] == ScopeGroupId::SHARED.0
                && (t["slot_start"].as_u64().unwrap()..=t["slot_end"].as_u64().unwrap())
                    .contains(&slot)
        });
        let tablet = matching.next().unwrap()["tablet_id"].as_u64().unwrap();
        assert!(matching.next().is_none(), "ambiguous slot {slot}");
        by_tablet.entry(tablet).or_default().push(id);
    }
    eprintln!(
        "S5_ROUTE {}",
        json!({"path":WRITE,"scope":scope.0,"shared_k":k,"by_tablet":by_tablet,"tablets":tablets})
    );
    Routes {
        scope,
        by_tablet,
        tablets,
    }
}

struct Replica {
    primary: bool,
    epoch: u64,
    stable: bool,
    entries: BTreeMap<SubBatchId, ExportedRetryLedgerEntry>,
}

fn source_copy(node: &Node, dest: &Path) -> PersistentTabletPool<RealFs, SystemMonoClock> {
    // Opening a store can reclaim files or repair a WAL tail. Use independent copies,
    // never hard links, original disks, or the V2 payload.
    let store = node.pool_dir();
    fs::create_dir(dest).unwrap();
    for file in fs::read_dir(&store).unwrap() {
        let file = file.unwrap();
        assert!(
            file.file_type().unwrap().is_file(),
            "unexpected store entry {file:?}"
        );
        fs::copy(file.path(), dest.join(file.file_name())).unwrap();
    }
    assert!(dest.join("MANIFEST").is_file());
    PersistentTabletPool::open_product(
        RealFs::default(),
        dest,
        Arc::new(SystemMonoClock::new()),
        TabletPoolConfig {
            max_wal_segment_bytes: 32 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap()
}

type Replicas = BTreeMap<(u64, u64), Replica>;

fn source_receipts(nodes: &[Node], routes: &Routes) -> Replicas {
    assert!(nodes.iter().all(|node| node.child.is_none()));
    let copies = tempfile::tempdir().unwrap();
    let mut replicas = Replicas::new();
    for node in nodes {
        let pool = source_copy(node, &copies.path().join(node.id.to_string()));
        for (group, f) in pool.tablet_fences() {
            assert_eq!(group, ScopeGroupId::SHARED);
            let tid = f.tablet_id.0;
            let route = routes
                .tablets
                .iter()
                .find(|t| t["tablet_id"] == tid)
                .unwrap();
            let role = f.role.as_str();
            let stable = f.installed_epoch == f.fenced_epoch
                && route["epoch"] == f.installed_epoch.0
                && ((role == "Primary" && route["primary_node"] == node.id)
                    || (role == "Secondary" && route["secondary_node"] == node.id));
            assert!(f.committed_seq <= f.durable_seq);
            let mut entries = BTreeMap::new();
            for entry in pool.export_portable_retry_ledger(f.tablet_id).unwrap() {
                if entry.key.scope_id == routes.scope {
                    assert!(entry.receipt.tablet_seq <= f.committed_seq);
                    assert!(entries.insert(entry.key.sub_batch_id, entry).is_none());
                }
            }
            eprintln!(
                "S5_SOURCE {}",
                json!({"node":node.id,"group":group.0,"tablet":tid,"role":role,"epoch":f.installed_epoch.0,
                "fenced_epoch":f.fenced_epoch.0,"committed":f.committed_seq.0,"durable":f.durable_seq.0,
                "checkpoint_cut_seq":f.checkpoint_cut_seq.0,"stable":stable,"scope":routes.scope.0,"entries":entries.len()})
            );
            let replica = Replica {
                primary: role == "Primary",
                epoch: f.installed_epoch.0,
                stable,
                entries,
            };
            assert!(replicas.insert((node.id, tid), replica).is_none());
        }
    }
    replicas
}

#[derive(Clone, Copy)]
struct Cut {
    epoch: u64,
    seq: u64,
    nodes: [u64; 2],
}

fn cut_watermarks(bundle: &Path, receipt: &Value) -> BTreeMap<u64, Cut> {
    let mut pairs = BTreeMap::<u64, Cut>::new();
    let nodes = receipt["nodes"].as_array().unwrap();
    assert_eq!(nodes.len(), 3);
    for node in nodes {
        let id = node["node_id"].as_u64().unwrap();
        let report = inspect_backup_node_dir(&bundle.join(format!("data/node-{id}"))).unwrap();
        assert_eq!(report.node_id, id);
        assert_eq!(report.rf, 2);
        assert_eq!(receipt["cut_point_sha256"], report.cut_point_sha256);
        assert_eq!(
            receipt["expected_tablets_sha256"],
            report.expected_tablets_sha256
        );
        eprintln!(
            "S5_CUT {}",
            json!({"node":id,"generation":node["generation"],"cut_point_sha256":report.cut_point_sha256,
                "cluster_meta_sha256":report.cluster_meta_sha256,"actual_tablets":report.actual_tablets})
        );
        for t in report.actual_tablets {
            assert_eq!(t.scope_group, ScopeGroupId::SHARED.0);
            assert_eq!(t.fenced_epoch, t.epoch);
            assert_eq!(t.durable_seq, t.committed_seq);
            assert!(t.checkpoint_cut_seq <= t.committed_seq);
            let pair = pairs.entry(t.tablet_id).or_insert(Cut {
                epoch: t.epoch,
                seq: t.committed_seq,
                nodes: [0; 2],
            });
            assert_eq!((pair.epoch, pair.seq), (t.epoch, t.committed_seq));
            let slot = match t.role.as_str() {
                "primary" => 0,
                "secondary" => 1,
                other => panic!("unexpected role {other}"),
            };
            assert_eq!(pair.nodes[slot], 0);
            pair.nodes[slot] = id;
        }
    }
    assert_eq!(pairs.len(), 8);
    for pair in pairs.values() {
        assert!(!pair.nodes.contains(&0) && pair.nodes[0] != pair.nodes[1]);
    }
    pairs
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Expect {
    Required,
    Forbidden,
    Unknown,
}

type SourceReceipt = (bool, u64, u64, String);

impl Cut {
    fn compare(self, entries: &[Option<SourceReceipt>; 2]) -> (Expect, Option<&'static str>) {
        match entries {
            [None, _] | [_, None] => (Expect::Unknown, Some("missing_receipt")),
            [Some((true, epoch, seq, _)), Some(_)]
                if entries[0] == entries[1] && *epoch == self.epoch && *seq > 0 =>
            {
                if *seq <= self.seq {
                    (Expect::Required, None)
                } else {
                    (Expect::Forbidden, None)
                }
            }
            _ => (Expect::Unknown, Some("inconsistent_receipts")),
        }
    }

    fn classify(self, sources: &Replicas, tid: u64, id: SubBatchId) -> (Expect, Value) {
        let entries = self.nodes.map(|node| {
            let replica = sources.get(&(node, tid))?;
            let entry = replica.entries.get(&id)?;
            Some((
                replica.stable
                    && replica.epoch == self.epoch
                    && replica.primary == (node == self.nodes[0]),
                entry.receipt.epoch.0,
                entry.receipt.tablet_seq.0,
                hex(&entry.payload_sha256),
            ))
        });
        let (verdict, unknown_reason) = self.compare(&entries);
        let evidence = entries.map(|entry| {
            entry.map(|(stable, epoch, seq, digest)| {
                json!({
                    "stable":stable,"epoch":epoch,"seq":seq,"digest":digest
                })
            })
        });
        (
            verdict,
            json!({"tablet":tid,"sub_batch_id_le":hex(&id.to_le_bytes()),"primary":evidence[0],
            "secondary":evidence[1],"cut_epoch":self.epoch,"cut_seq":self.seq,
            "class":format!("{verdict:?}"),"unknown_reason":unknown_reason}),
        )
    }
}

// HTTP timing describes coverage only. Membership uses both receipts and the actual tablet cut.
#[derive(Clone, Copy, Debug)]
struct Windows {
    overlap: bool,
    freeze_window: bool,
    spans_t: bool,
}

impl Windows {
    fn for_request(request: Range<u64>, v2: Range<u64>, freeze: Range<u64>) -> Self {
        assert!(request.start <= request.end);
        let intersects = |w: &Range<u64>| request.start < w.end && request.end > w.start;
        Self {
            overlap: intersects(&v2),
            freeze_window: intersects(&freeze),
            spans_t: request.start < freeze.start && request.end > freeze.start,
        }
    }
}

#[derive(Default)]
struct Coverage {
    all: [usize; 3],
    overlap: [usize; 3],
    freeze_window: [usize; 3],
    spans_t: [usize; 3],
}

impl Coverage {
    fn add(&mut self, windows: Windows, class: Expect, points: usize) {
        let i = class as usize;
        self.all[i] += points;
        if windows.overlap {
            self.overlap[i] += points;
        }
        if windows.freeze_window {
            self.freeze_window[i] += points;
        }
        if windows.spans_t {
            self.spans_t[i] += points;
        }
    }

    fn overlap_only(&self) -> [usize; 3] {
        std::array::from_fn(|i| self.overlap[i] - self.freeze_window[i])
    }

    fn report(&self) -> Value {
        let timing = if self.freeze_window != [0; 3] {
            "freeze_window"
        } else if self.overlap != [0; 3] {
            "overlap_only"
        } else {
            "no_overlap"
        };
        let sides = |points: [usize; 3]| match points {
            [0, 0, 0] => "unobserved",
            [_, _, unknown] if unknown > 0 => "unknown",
            [_, 0, 0] => "required_only",
            [0, _, 0] => "forbidden_only",
            _ => "both",
        };
        json!({"timing":timing,"overlap_only":counts(self.overlap_only()),
            "overlap_sides":sides(self.overlap),"freeze_sides":sides(self.freeze_window),
            "spans_t_sides":sides(self.spans_t)})
    }
}

type Samples = BTreeMap<(String, i64), (f64, Expect, Windows)>;

pub(super) struct Sealed {
    points: Samples,
    cuts: BTreeMap<u64, Cut>,
    overlaps: usize,
    unknown: usize,
}

fn counts([required, forbidden, unknown]: [usize; 3]) -> Value {
    json!({"required":required,"forbidden":forbidden,"unknown":unknown})
}

pub(super) fn seal(
    nodes: &[Node],
    bundle: &Path,
    bundle_sha: &str,
    routes: Routes,
    mut batches: Vec<Batch>,
    reservation: Option<Reservation>,
) -> Sealed {
    let sources = source_receipts(nodes, &routes);
    let receipt: Value =
        serde_json::from_slice(&fs::read(bundle.join("data/cut-receipt.json")).unwrap()).unwrap();
    assert_eq!(receipt["format"], "hourwing-online-v2");
    assert_eq!(receipt["rf"], 2);
    assert_eq!(receipt["cut_id"], "s5-live-cut-1");
    assert_eq!(receipt["check_passed"], true);
    let cuts = cut_watermarks(bundle, &receipt);
    let Reservation { owner, probe } =
        reservation.expect("no S5 reservation observed; overlap unproved");
    assert_eq!(owner["format"], "hourwing-online-v2-owner");
    assert_eq!(owner["node_id"], 1);
    assert_eq!(owner["cut_id"], receipt["cut_id"]);
    assert_eq!(owner["attempt"], receipt["attempt"]);
    let origin = receipt["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["node_id"] == owner["node_id"])
        .unwrap();
    assert_eq!(owner["nonce"], origin["owner"]["nonce"]);
    batches.push(probe);

    // Same host and clock as ReserveV2 / Finalize. Exclude millisecond ties and
    // all time spent launching Python, assembling, verifying and cleaning up.
    let begin = owner["created_at_ms"].as_u64().expect("S5 created_at_ms");
    let frozen = receipt["t_observed_ms"].as_u64().expect("S5 t_observed_ms");
    let unfrozen = receipt["unfrozen_at_ms"]
        .as_u64()
        .expect("S5 unfrozen_at_ms");
    let end = receipt["completed_at_ms"]
        .as_u64()
        .expect("S5 completed_at_ms");
    assert!(
        begin <= frozen && frozen <= unfrozen && unfrozen <= end,
        "inconsistent S5 times: reserved={begin} T={frozen} unfrozen={unfrozen} completed={end}"
    );
    let mut coverage = Coverage::default();
    let mut points = Samples::new();
    let mut records = Vec::new();
    let mut seen = BTreeSet::new();
    for batch in &batches {
        let windows = Windows::for_request(batch.start..batch.end, begin..end, frozen..unfrozen);
        let request = protocol_digest(b"remote-write-request-body-v1", &batch.body);
        let mut subs = Vec::new();
        for (&tid, ids) in &routes.by_tablet {
            let sub = SubBatchId::derive(&request, ScopeGroupId::SHARED, TabletId(tid));
            assert!(seen.insert(sub), "reused S5 sub-batch identity");
            let (class, detail) = cuts[&tid].classify(&sources, tid, sub);
            subs.push(detail);
            coverage.add(windows, class, ids.len());
            for sid in ids {
                assert!(points
                    .insert((sid.clone(), batch.ts), (batch.value, class, windows))
                    .is_none());
            }
        }
        records.push(
            json!({"timestamp_ms":batch.ts,"value":batch.value,"start_ms":batch.start,
            "end_ms":batch.end,"http":204,"overlap":windows.overlap,
            "spans_t":windows.spans_t,"freeze_window":windows.freeze_window,
            "snappy":hex(&batch.body),"request_digest":hex(&request),"sub_batches":subs}),
        );
    }
    assert_eq!(points.len(), batches.len() * SERIES);
    let summary = json!({"bundle_sha256":bundle_sha,"cut_id":receipt["cut_id"],"attempt":receipt["attempt"],
        "cut_point_sha256":receipt["cut_point_sha256"],"reserved_ms":begin,"t_observed_ms":frozen,
        "unfrozen_ms":unfrozen,"completed_ms":end,"scope":routes.scope.0,
        "batches":batches.len(),"points":points.len(),"all":counts(coverage.all),
        "overlap":counts(coverage.overlap),"freeze_window":counts(coverage.freeze_window),
        "spans_t":counts(coverage.spans_t),"coverage":coverage.report()});
    let mut file = File::create_new(bundle.with_file_name("s5-source.jsonl")).unwrap();
    for record in &records {
        writeln!(file, "{record}").unwrap();
        eprintln!("S5_BATCH {record}");
    }
    writeln!(file, "{summary}").unwrap();
    file.sync_all().unwrap();
    eprintln!("S5_SEALED {summary}");
    Sealed {
        points,
        cuts,
        overlaps: coverage.overlap.iter().sum(),
        unknown: coverage.all[Expect::Unknown as usize],
    }
}

impl Sealed {
    fn check_export(&self, node: &Node, stage: &str) {
        let path = format!("/r/s5:bak/api/v1/export?match%5B%5D={METRIC}");
        let mut stream = node.send_request("GET", &path, &[], None, |_| {}).unwrap();
        let (code, body) = read_http_reply(&mut stream).unwrap();
        let raw = String::from_utf8(body).unwrap();
        let id = node.id;
        eprintln!(
            "S5_EXPORT {}",
            json!({"stage":stage,"node":id,"code":code,"body":raw})
        );
        assert_eq!(code, 200, "{stage} node {id}: {raw}");
        let mut seen = BTreeSet::new();
        for line in raw.lines() {
            let row: Value = serde_json::from_str(line).unwrap();
            let sid = row["metric"]["s"].as_str().unwrap();
            assert_eq!(row["metric"], json!({"__name__":METRIC,"s":sid}));
            let times = row["timestamps"].as_array().unwrap();
            let values = row["values"].as_array().unwrap();
            assert!(!times.is_empty() && times.len() == values.len(), "{row}");
            for (ts, v) in times.iter().zip(values) {
                let key = (sid.to_owned(), ts.as_i64().unwrap());
                let (expected, class, windows) = self
                    .points
                    .get(&key)
                    .unwrap_or_else(|| panic!("{stage} node {id}: extra {key:?}"));
                assert!(
                    seen.insert(key.clone()),
                    "{stage} node {id}: duplicate {key:?}"
                );
                assert_ne!(
                    *class,
                    Expect::Forbidden,
                    "{stage} node {id}: post-cut leak {key:?} {windows:?}"
                );
                assert_eq!(
                    v.as_f64().unwrap().to_bits(),
                    expected.to_bits(),
                    "{stage} node {id}: wrong value {key:?}"
                );
            }
        }
        let mut present = Coverage::default();
        let mut absent = Coverage::default();
        for (key, (_, class, windows)) in &self.points {
            if seen.contains(key) {
                present.add(*windows, *class, 1);
            } else {
                absent.add(*windows, *class, 1);
                assert_ne!(
                    *class,
                    Expect::Required,
                    "{stage} node {id}: missing {key:?} {windows:?}"
                );
            }
        }
        let parity = |seen, missing| json!({"present":counts(seen),"absent":counts(missing)});
        eprintln!(
            "S5_PARITY {}",
            json!({"stage":stage,"node":id,"present":counts(present.all),"absent":counts(absent.all),
                "overlap_only":parity(present.overlap_only(),absent.overlap_only()),
                "freeze_window":parity(present.freeze_window,absent.freeze_window),
                "spans_t":parity(present.spans_t,absent.spans_t)})
        );
    }

    fn read_all(&self, nodes: &[Node], stage: &str) {
        thread::scope(|scope| {
            for node in nodes {
                scope.spawn(move || self.check_export(node, stage));
            }
        });
        for node in nodes {
            check_metadata(node, stage, false);
        }
    }

    fn caught_up(&self, nodes: &[Node]) -> Option<Value> {
        let peers: Vec<_> = nodes
            .iter()
            .map(|n| n.status().ok())
            .collect::<Option<_>>()?;
        let leader = peers[0]["raft"]["leader"].as_u64()?;
        let term = peers[0]["raft"]["term"].as_u64()?;
        let version = peers[0]["raft"]["catalog_version"].as_u64()?;
        if !peers.iter().all(|p| {
            p["raft"]["leader"] == leader
                && p["raft"]["term"] == term
                && p["raft"]["catalog_version"] == version
                && !p["raft"]["applied"].is_null()
                && p["raft"]["applied"] == p["raft"]["committed"]
                && p["storage"]["poisoned"] == false
        }) {
            return None;
        }
        let view = status(nodes.iter().find(|n| n.id == leader)?)?;
        let tablets = view["tablets"].as_array()?;
        if tablets.len() != self.cuts.len() || !view["raft"]["expansion"].is_null() {
            return None;
        }
        let mut rows = Vec::new();
        for (&tid, cut) in &self.cuts {
            let t = tablets.iter().find(|t| t["tablet_id"] == tid)?;
            let epoch = t["epoch"].as_u64()?;
            if t["primary_healthy"] != true
                || t["primary_caught_up"] != true
                || t["secondary_healthy"] != true
                || t["secondary_caught_up"] != true
                || t["primary_lease_valid"] != true
                || epoch < cut.epoch
            {
                return None;
            }
            for (id, role) in cut.nodes.into_iter().zip(["Primary", "Secondary"]) {
                let p = peers.iter().find(|p| p["storage"]["node"] == id)?;
                let row = p["storage"]["tablets"]
                    .as_array()?
                    .iter()
                    .find(|r| r["tablet"] == tid)?;
                let route = if role == "Primary" {
                    "primary_node"
                } else {
                    "secondary_node"
                };
                if t[route] != id
                    || row["role"] != role
                    || row["epoch"] != epoch
                    || row["committed"] != cut.seq
                    || row["durable"] != cut.seq
                {
                    return None;
                }
                rows.push(json!({"node":id,"tablet":tid,"role":role,"epoch":epoch,"committed":row["committed"],"durable":row["durable"]}));
            }
        }
        Some(json!(rows))
    }

    pub(super) fn verify(&self, nodes: &[Node]) {
        // No STATUS, warm-up reads or retries before every first response.
        self.read_all(nodes, "first_ready");
        let caught_up = eventually("S5 restored RF=2 cut watermarks", || self.caught_up(nodes));
        eprintln!("S5_CAUGHT_UP {caught_up}");
        self.read_all(nodes, "caught_up");
        assert!(self.overlaps > 0, "no writes proven concurrent with V2");
        assert_eq!(self.unknown, 0, "S5 receipts incomplete or crossed epochs");
        for class in [Expect::Required, Expect::Forbidden] {
            assert!(
                self.points.values().any(|(_, c, _)| *c == class),
                "no {class:?} points"
            );
        }
    }
}

#[test]
fn s5_freeze_coverage_excludes_ordinary_overlap() {
    // Five requests from one S5 run, in ms relative to 1_798_609_500_000.
    // Each of these batches had all 16 points on the same side of the cut.
    let windows = |request| Windows::for_request(request, 3843..4237, 3905..3961);
    let mut coverage = Coverage::default();
    coverage.add(windows(3231..3247), Expect::Required, SERIES);
    assert_eq!(coverage.report()["timing"], "no_overlap");

    coverage.add(windows(3846..3895), Expect::Required, SERIES);
    coverage.add(windows(3987..3997), Expect::Forbidden, SERIES);
    let ordinary = coverage.report();
    assert_eq!(ordinary["timing"], "overlap_only");
    assert_eq!(ordinary["overlap_sides"], "both");
    assert_eq!(ordinary["freeze_sides"], "unobserved");

    coverage.add(windows(3852..3906), Expect::Required, SERIES);
    assert_eq!(coverage.report()["freeze_sides"], "required_only");
    coverage.add(windows(3926..3967), Expect::Forbidden, SERIES);
    let frozen = coverage.report();
    assert_eq!(frozen["timing"], "freeze_window");
    assert_eq!(frozen["freeze_sides"], "both");
    assert_eq!(frozen["spans_t_sides"], "required_only");
    assert_eq!(frozen["overlap_only"], counts([16, 16, 0]));
    assert_eq!(coverage.freeze_window, [16, 16, 0]);
}

#[test]
fn s5_freeze_timing_cannot_replace_matching_source_receipts() {
    // Tablet 1 in the two observed freeze requests. Drop or mix their receipts
    // only for the negative controls.
    let cut = Cut {
        epoch: 1,
        seq: 23,
        nodes: [1, 2],
    };
    let at_cut = Some((
        true,
        1,
        23,
        "4a2c7b5fdcb978648158156879c2e568487c22a9fa9734c4a7cfa390de9a4eb4".to_owned(),
    ));
    let after = Some((
        true,
        1,
        24,
        "0d91ceffe3eb5604384cd9029836d3d4b15b673bb559ea9baed866baba7454b6".to_owned(),
    ));
    assert_eq!(
        cut.compare(&[at_cut.clone(), at_cut.clone()]),
        (Expect::Required, None)
    );
    let confirmed = cut.compare(&[after.clone(), after.clone()]);
    assert_eq!(confirmed, (Expect::Forbidden, None));
    let windows = |request| Windows::for_request(request, 3843..4237, 3905..3961);
    for (secondary, reason) in [(None, "missing_receipt"), (after, "inconsistent_receipts")] {
        let (class, detail) = cut.compare(&[at_cut.clone(), secondary]);
        assert_eq!((class, detail), (Expect::Unknown, Some(reason)));
        let mut coverage = Coverage::default();
        coverage.add(windows(3926..3967), confirmed.0, 1);
        assert_eq!(coverage.report()["freeze_sides"], "forbidden_only");
        coverage.add(windows(3852..3906), class, 1);
        assert_eq!(coverage.report()["timing"], "freeze_window");
        assert_eq!(coverage.report()["freeze_sides"], "unknown");
        assert_eq!(coverage.freeze_window, [0, 1, 1]);
    }
}
