// SPDX-License-Identifier: Apache-2.0
//! COMPAT-06 uses one debug executable with two advertised version ranges. STATUS
//! exposes the applied version and tablet ownership, but neither the committed
//! quota ledger nor RPC 38 grants. Keep the positive scheduling probe separate.

use super::*;
use hourwing_cluster::version::{supports_a1_quota_ledger, A1_QUOTA_CLUSTER_VERSION};
use hourwing_tablet_contract::{DEFAULT_MACRO_SEGMENTS, SLOTS_PER_GROUP, SLOTS_PER_MACRO_SEGMENT};
use std::sync::Barrier;

const OLD: &str = "peer=1..=1,cluster=1..=1";
const NEXT: &str = "peer=1..=2,cluster=1..=2";
const PRODUCT: &str = "acme:hard-cap";
const A: &str = "nslim:prod-a";
const B: &str = "nslim:prod-b";
const GROUPS: [&[&str]; 2] = [&[PRODUCT], &[A, B]];
const METRIC: &str = "quota_upgrade_probe";
const BURST: usize = 40;

// Both tablets cover half of all slots (k=32 on every route). The hot tablet
// stays on nodes 1+2. Node 3 is a voter and the second replica of tablet 2.
fn phase(nodes: &[Node], version: u16) -> (u64, Value) {
    let raised = version == A1_QUOTA_CLUSTER_VERSION;
    let label = format!("applied cluster v{version}, all three build reports and hot tablet");
    eventually(&label, || {
        let states = nodes
            .iter()
            .map(|n| n.status().ok())
            .collect::<Option<Vec<_>>>()?;
        let leader = states[0]["raft"]["leader"].as_u64()?;
        let raft = &states[nodes.iter().position(|n| n.id == leader)?]["raft"];
        for (node, state) in nodes.iter().zip(&states) {
            let local = &state["raft"];
            let applied = u16::try_from(local["cluster_version"].as_u64()?).unwrap();
            if !raised {
                assert_eq!(applied, 1, "premature raise on node {}", node.id);
            }
            let max = if node.id == 3 && !raised { 1 } else { 2 };
            let expected = json!({"min": 1, "max": max});
            let announced = &raft["builds"][node.id.to_string()]["build"];
            if applied != version
                || local["leader"] != leader
                || local["storage_nodes"] != json!([1, 2, 3])
                || local["members"] != json!([1, 2, 3])
                || announced["cluster_versions"] != expected
                || announced["peer_protocol"] != expected
            {
                return None;
            }
            assert_eq!(local["build"], *announced, "node {}", node.id);
            assert_eq!(supports_a1_quota_ledger(applied), raised);
        }
        let replica_epoch = |index: usize, tablet: u64, role: &str| {
            states[index]["storage"]["tablets"]
                .as_array()?
                .iter()
                .find(|r| r["tablet"] == tablet && r["role"] == role)?["epoch"]
                .as_u64()
        };
        let hot = replica_epoch(0, 1, "Primary")?;
        let cold = replica_epoch(1, 2, "Primary")?;
        // Planned departure may relocate the cold replica to node 1.
        let cold_ready = replica_epoch(2, 2, "Secondary") == Some(cold)
            || (raised && replica_epoch(0, 2, "Secondary") == Some(cold));
        if hot != replica_epoch(1, 1, "Secondary")? || !cold_ready {
            return None;
        }
        eprintln!(
            "cluster v{version} leader={leader} hot_epoch={hot} cold_epoch={cold} builds={}",
            raft["builds"]
        );
        Some((hot, raft["routes"].clone()))
    })
}

fn upgrade_last(node: &mut Node, config: &Path) {
    let child = node.child.as_mut().unwrap();
    assert!(Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap()
        .success());
    let exit = child.wait().unwrap();
    assert!(exit.success(), "planned stop of node {}: {exit}", node.id);
    node.start_with_options_and_env(config, false, &[], &[("HOURWING_TEST_VERSIONS", NEXT)]);
}

#[derive(Debug, Clone, Copy)]
struct WriteProbe {
    key: &'static str,
    id: u32,
    tablet: u16,
    ingress: usize,
}

struct Workload {
    routes: Value,
    timestamp: i64,
    max_active: usize,
    serial: u32,
    confirmed: BTreeMap<&'static str, BTreeSet<u32>>,
}

impl Workload {
    // Use the live RouteKey mapping and the exact two labels encoded by push().
    // Every new attempt gets a different numeric ID and its own value, even
    // when probing after a rejection. Only explicit retries reuse a request.
    fn fresh(&mut self, key: &'static str, tablet: u16, ingress: usize) -> WriteProbe {
        let scope = ScopeId(self.routes[key].as_u64().unwrap().try_into().unwrap());
        let subset =
            select_shared_macro_subset(scope, DEFAULT_MACRO_SEGMENTS, DEFAULT_MACRO_SEGMENTS)
                .unwrap();
        for _ in 0..256 {
            self.serial += 1;
            let id = self.serial;
            let labels = [
                CanonicalLabel::new("__name__", METRIC).unwrap(),
                CanonicalLabel::new("id", id.to_string()).unwrap(),
            ];
            let slot = route_shared_slot(
                scope,
                &encode_canonical_label_bytes(&labels),
                &subset,
                SLOTS_PER_MACRO_SEGMENT,
            )
            .unwrap();
            if 1 + slot.0 / (SLOTS_PER_GROUP / 2) == tablet {
                return WriteProbe {
                    key,
                    id,
                    tablet,
                    ingress,
                };
            }
        }
        panic!("could not target {key} on tablet {tablet}");
    }

    fn write(&self, nodes: &[Node], probe: WriteProbe, mixed: bool) -> bool {
        let WriteProbe {
            key,
            id,
            ingress,
            tablet,
        } = probe;
        let label = id.to_string();
        let (status, body) = push(
            &nodes[ingress],
            &format!("/r/{key}"),
            &[(METRIC, &label, self.timestamp, f64::from(id))],
        )
        .unwrap_or_else(|e| panic!("{probe:?}: {e}"));
        if status == 204 {
            return true;
        }
        let msg = String::from_utf8_lossy(&body);
        assert_eq!(status, 429, "{probe:?}: {msg}");
        let target = if key == PRODUCT {
            format!("on product \"{key}\"")
        } else {
            let sibling = if key == A { "prod-b" } else { "prod-a" };
            assert!(!msg.contains(sibling), "{probe:?}: {msg}");
            format!("on tenant \"nslim\" (product \"{key}\")")
        };
        let (reason, slice) = if self.max_active < BURST {
            (
                format!("active_series (max_active_series={})", self.max_active),
                format!(
                    "shard_limit {} (cluster_limit={})",
                    self.max_active / 2,
                    self.max_active
                ),
            )
        } else {
            (
                format!("new_series_rate (new_series_burst={BURST}, max_new_series_per_hour=0)"),
                format!(" burst={} refill_per_hour=0", BURST / 2),
            )
        };
        assert!(
            msg.contains(&reason) && msg.contains(&target),
            "{probe:?}: {msg}"
        );
        assert!(
            msg.contains(&format!("attribution_scope=local_node(node-{tablet},")),
            "{probe:?}: {msg}"
        );
        if mixed {
            assert!(msg.contains(&slice), "v1 {probe:?}: {msg}");
        }
        false
    }

    fn count(&self, keys: &[&str]) -> usize {
        keys.iter().map(|key| self.confirmed[*key].len()).sum()
    }

    fn record(&mut self, probe: WriteProbe) {
        assert!(
            self.confirmed.get_mut(probe.key).unwrap().insert(probe.id),
            "{probe:?}"
        );
    }

    // Three simultaneous ingresses, one series per POST. Neither partial
    // writes nor a second 204 for an identical request count as fresh quota.
    fn race(
        &mut self,
        nodes: &[Node],
        keys: &[&'static str],
        mixed: bool,
    ) -> [(WriteProbe, bool); 2] {
        let mut lanes = Vec::new();
        for ingress in 0..nodes.len() {
            // Stagger the three cold writes so both primaries see traffic at
            // the barrier. After the raise, send both siblings to both tablets.
            let lane: Vec<_> = (0..15)
                .map(|i| {
                    let key = keys[(i + ingress) % keys.len()];
                    let tablet = if mixed {
                        if i == 6 * ingress {
                            2
                        } else {
                            1
                        }
                    } else {
                        1 + ((i / 2 + ingress) % 2) as u16
                    };
                    self.fresh(key, tablet, ingress)
                })
                .collect();
            lanes.push(lane);
        }
        let barrier = Barrier::new(nodes.len());
        let results = thread::scope(|scope| {
            let barrier = &barrier;
            let workload = &*self;
            let workers: Vec<_> = lanes
                .iter()
                .map(|lane| {
                    scope.spawn(move || {
                        barrier.wait();
                        lane.iter()
                            .map(|&p| (p, workload.write(nodes, p, mixed)))
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            workers
                .into_iter()
                .flat_map(|worker| worker.join().unwrap())
                .collect::<Vec<_>>()
        });
        let mut admitted = [0usize; 2];
        let mut rejected = Vec::new();
        for &(probe, ok) in &results {
            if ok {
                self.record(probe);
                admitted[usize::from(probe.tablet - 1)] += 1;
            } else {
                rejected.push(probe.id);
            }
        }
        let total = self.count(keys);
        eprintln!(
            "mixed={mixed} {keys:?} fresh 204 per tablet={admitted:?} 429={} total={total} rejected_ids={rejected:?}",
            rejected.len()
        );
        assert_eq!(results.len(), 45);
        assert!(
            !rejected.is_empty() && rejected.len() < results.len(),
            "{results:?}"
        );
        let cap = BURST.min(self.max_active);
        if mixed {
            assert_eq!(admitted, [cap / 2, 3], "{keys:?}: {results:?}");
        } else {
            assert_eq!(total, cap, "{keys:?}: {results:?}");
        }
        [true, false].map(|ok| {
            let mut retry = results
                .iter()
                .find(|(_, accepted)| *accepted == ok)
                .unwrap()
                .0;
            retry.ingress = (retry.ingress + 1) % nodes.len();
            (retry, ok)
        })
    }

    fn round(&mut self, nodes: &[Node], mixed: bool) {
        let retries = GROUPS.map(|keys| self.race(nodes, keys, mixed));
        // Verify the original 204s before replaying anything that could
        // otherwise repair a missing sample. Then check a second ingress.
        self.reconcile(&nodes[1]);
        for (probe, ok) in retries.into_iter().flatten() {
            assert_eq!(self.write(nodes, probe, mixed), ok, "retry {probe:?}");
            eprintln!("mixed={mixed} exact retry {probe:?} accepted={ok}");
        }
        // A fresh request after the rejections and retries must still fail
        // while mixed, and at the global ceiling after the raise.
        for key in [PRODUCT, A, B] {
            let probe = self.fresh(key, 1, 2);
            assert!(
                !self.write(nodes, probe, mixed),
                "unexpected admission {probe:?}"
            );
        }
        self.reconcile(&nodes[2]);
    }

    fn probe_hot(&mut self, nodes: &[Node], require_growth: bool) {
        // Only a new ID beyond the static slice can show extra capacity.
        // No replays or new writes to the cold tablet during this probe.
        let mut admitted = [None; 2];
        let mut attempts = [0usize; 2];
        let mut probe = || {
            for (i, keys) in GROUPS.into_iter().enumerate() {
                if admitted[i].is_some() {
                    continue;
                }
                let n = attempts[i];
                let fresh = self.fresh(keys[n % keys.len()], 1, n % nodes.len());
                attempts[i] += 1;
                if self.write(nodes, fresh, false) {
                    self.record(fresh);
                    admitted[i] = Some(fresh.id);
                    eprintln!("v2 {keys:?} extra hot ID {fresh:?} on attempt {}", n + 1);
                } else if n == 0 {
                    eprintln!("v2 {keys:?} first fresh hot probe {fresh:?} rejected with 429");
                }
            }
            admitted.iter().all(Option::is_some)
        };
        if require_growth {
            eventually(
                "v2 admission beyond both static active slices with idle capacity",
                || probe().then_some(()),
            );
        } else {
            probe();
        }
        eprintln!("v2 [product, namespace] fresh probes={attempts:?} extra hot IDs={admitted:?}");
    }

    fn reconcile(&self, node: &Node) {
        let (status, body) = node
            .http("GET", "/api/v1/status/cardinality?window=15m&limit=20", &[])
            .unwrap();
        assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
        let response: Value = serde_json::from_slice(&body).unwrap();
        let data = &response["data"];
        assert_eq!(data["partial"], false, "{data}");
        let check = |list: &str, field: &str, key: &str, expected: usize| {
            let row = data[list]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r[field] == key)
                .unwrap_or_else(|| panic!("missing {key} in {}", data[list]));
            assert_eq!(row["active_series"], expected, "{row}");
            if key == PRODUCT || key == "nslim" {
                let quota = &row["quota"];
                assert_eq!(quota["max_active_series"], self.max_active, "{row}");
                assert_eq!(quota["new_series_burst"], BURST, "{row}");
                assert_eq!(quota["max_new_series_per_hour"], 0, "{row}");
            }
        };
        check("top_tenants", "tenant", "acme", self.count(&[PRODUCT]));
        check("top_tenants", "tenant", "nslim", self.count(&[A, B]));
        for (&key, expected) in &self.confirmed {
            assert!(!expected.is_empty(), "{key}");
            check("top_products", "product", key, expected.len());
            let path = format!("/r/{key}/api/v1/export?match%5B%5D={METRIC}");
            let (status, body) = node.http("GET", &path, &[]).unwrap();
            assert_eq!(status, 200, "{key}: {}", String::from_utf8_lossy(&body));
            let mut seen = BTreeSet::new();
            for line in std::str::from_utf8(&body).unwrap().lines() {
                let row: Value = serde_json::from_str(line).unwrap();
                let id = row["metric"]["id"]
                    .as_str()
                    .unwrap()
                    .parse::<u32>()
                    .unwrap();
                assert!(seen.insert(id), "duplicate {key}: {row}");
                assert_eq!(
                    row["metric"],
                    json!({"__name__": METRIC, "id": id.to_string()}),
                    "{key}: {row}"
                );
                assert_eq!(row["timestamps"], json!([self.timestamp]), "{key}: {row}");
                assert_eq!(row["values"].as_array().unwrap().len(), 1, "{key}: {row}");
                assert_eq!(
                    row["values"][0].as_f64(),
                    Some(f64::from(id)),
                    "{key}: {row}"
                );
            }
            assert_eq!(&seen, expected, "node {} {key}", node.id);
        }
    }
}

fn exercise(max_active: usize, require_growth: bool) {
    assert_eq!(A1_QUOTA_CLUSTER_VERSION, 2);
    let temp = tempfile::tempdir().unwrap();
    let limits = json!({
        "max_active_series": max_active,
        "new_series_burst": BURST,
        "max_new_series_per_hour": 0
    });
    let (mut nodes, _, config) = prepare_storage_cluster_named(
        temp.path(),
        json!({
            "cluster": "quota-upgrade",
            "route_key_shared_k": {(PRODUCT): 32, (A): 32, (B): 32},
            "cardinality_quotas": {
                "scopes": {(PRODUCT): limits},
                "tenants": {"nslim": limits}
            }
        }),
        3,
        2,
        |peer| json!(peer),
    );
    // Start directly in the last mixed configuration. A restarted process
    // starts with empty buckets, which would mask zero-refill admission.
    for (node, versions) in nodes.iter_mut().zip([NEXT, NEXT, OLD]) {
        node.start_with_options_and_env(
            &config,
            true,
            &[],
            &[("HOURWING_TEST_VERSIONS", versions)],
        );
    }
    wait_for_ready_ingresses(&nodes);
    for key in [PRODUCT, A, B] {
        let route = format!("/r/{key}");
        let (status, body) = after_takeover(&route, || push(&nodes[0], &route, &[]));
        assert_eq!(status, 204, "{key}: {}", String::from_utf8_lossy(&body));
    }
    let baseline = phase(&nodes, 1);
    let started = SystemTime::now();
    let mut load = Workload {
        routes: baseline.1.clone(),
        timestamp: started
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis()
            .try_into()
            .unwrap(),
        max_active,
        serial: 0,
        confirmed: [PRODUCT, A, B].map(|k| (k, BTreeSet::new())).into(),
    };

    // Each target gets 3 x 15 requests in each phase. In v1, 42 hot
    // attempts hit the exact half-slice and three cold writes leave room
    // to lend. The last old node also serves those cold writes as replica.
    load.round(&nodes, true);
    assert_eq!(
        phase(&nodes, 1),
        baseline,
        "mixed ownership or routes changed"
    );

    upgrade_last(&mut nodes[2], &config);
    wait_for_ready_ingresses(&nodes);
    assert_eq!(phase(&nodes, 2), baseline, "hot tablet or routes changed");
    load.reconcile(&nodes[2]);
    load.probe_hot(&nodes, require_growth);
    assert_eq!(phase(&nodes, 2), baseline, "hot tablet or routes changed");
    load.reconcile(&nodes[0]);

    // Both tablets now race for the same remaining budget. Count all
    // confirmed IDs since v1, including any admitted by the hot probe.
    load.round(&nodes, false);
    assert_eq!(phase(&nodes, 2), baseline, "hot tablet or routes changed");
    // Stay inside the 15-minute status window and the two-hour active
    // window, with zero token refill over the entire exercise.
    assert!(started.elapsed().unwrap() < Duration::from_secs(15 * 60));
}

#[test]
fn compat_06_w8_s12_burst_ceiling_across_last_storage_upgrade() {
    exercise(50, false);
}

#[test]
fn compat_06_active_ceiling_across_last_storage_upgrade() {
    exercise(16, false);
}

// The manifest configures static limits. The current product has no policy
// publisher for the A1 ledger. Keep a runnable, strict positive probe: until
// active slots actually move to the hot shard this must time out, even if
// every version, hard ceiling, retry and read-back assertion passes.
#[test]
#[ignore = "requires live A1 policy publication and redistribution of idle active slots"]
fn compat_06_a1_redistributes_idle_active_slots_after_raise() {
    exercise(16, true);
}
