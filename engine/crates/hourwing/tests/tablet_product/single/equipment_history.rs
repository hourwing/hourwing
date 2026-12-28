// SPDX-License-Identifier: Apache-2.0
//! Replay the equipment_history example through real product processes.
//! The server acknowledges Remote Write, isolates routes and exports raw points.
//! The client confirms the cell and grant, supplies external inventory and
//! inspection evidence, and correlates by observation time. HTTP supplies no
//! physical series ID or authenticated equipment history.

use super::*;
use hourwing_tablet_contract::equipment_history::{
    interval, Asset, Fact, HistoryError, Interval, Record,
    Resolution::{self, Conflict, Known, Unknown},
    Status::{self, Cleared, Pending},
    Timeline,
};

const FACTORY: &str = "m3-cell-a:factory";
const OTHER: &str = "m3-cell-b:factory";
const METRIC: &str = "cell_temperature_celsius";
const LABELS: [(&str, &str); 3] = [
    ("__name__", METRIC),
    ("cell_serial", "C"),
    ("issuer", "factory-1"),
];

const MINUTE: i64 = 60_000;
const NOON: i64 = 12 * 60 * MINUTE;
const DAY: Interval = interval(0, 2 * NOON);
const WINDOW: Interval = interval(NOON - 5 * MINUTE, NOON + 5 * MINUTE);
const REJECTED: i64 = NOON + 2 * MINUTE;

type Point = (i64, f64);
type Reading = (Point, Resolution<&'static str>, Resolution<Status>);

fn request(node: &Node, method: &str, path: &str, body: &[u8], expected: u16) -> Vec<u8> {
    eventually(
        &format!("{method} {path} via node {}", node.id),
        || match node.http(method, path, body) {
            Ok((status, reply)) if status == expected => Some(reply),
            Ok((503, _)) => None,
            Err(_) if method == "GET" => None,
            Err(error) => panic!("{method} {path} via node {}: {error}", node.id),
            Ok((status, reply)) => panic!(
                "{method} {path} via node {} returned {status}, expected {expected}: {}",
                node.id,
                String::from_utf8_lossy(&reply)
            ),
        },
    )
}

fn write_body(labels: &[(&str, &str)], batch: &[Point]) -> Vec<u8> {
    let samples: Vec<_> = batch
        .iter()
        .map(|&(timestamp, value)| Sample { timestamp, value })
        .collect();
    let mut raw = Vec::new();
    encode_series(&mut raw, labels, &samples);
    snappy_compress(&raw)
}

fn write_acked(node: &Node, tenant: &str, batch: &[Point], ledger: &mut Vec<Point>) {
    let path = format!("/r/{tenant}/api/v1/write");
    request(node, "POST", &path, &write_body(&LABELS, batch), 204);
    ledger.extend_from_slice(batch);
}

#[derive(Debug, PartialEq)]
struct Export {
    scope: ScopeId,
    labels: Vec<CanonicalLabel>,
    points: Vec<Point>,
}

// Resolve the route on the same ingress used for export. Scope numbers are
// local to each run and cannot be inferred from the order of tenant creation.
fn export(node: &Node, tenant: &str, ledger: &[Point], replicas: u64) -> Export {
    let scope = eventually(&format!("scope for {tenant} via node {}", node.id), || {
        let (200, body) = node.http("GET", "/api/v1/status/cluster", &[]).ok()? else {
            return None;
        };
        let status: Value = serde_json::from_slice(&body).unwrap();
        let data = &status["data"];
        assert_eq!(data["replication_factor"], replicas);
        let route = data["routes"]
            .as_array()?
            .iter()
            .find(|r| r["route_key"] == tenant)?;
        Some(ScopeId(u32::try_from(route["scope_id"].as_u64()?).unwrap()))
    });
    assert!(!scope.is_reserved());
    let path = format!("/r/{tenant}/api/v1/export?match%5B%5D={METRIC}");
    let body = request(node, "GET", &path, &[], 200);
    let mut lines = std::str::from_utf8(&body).unwrap().lines();
    let row: Value = serde_json::from_str(lines.next().expect("missing cell series")).unwrap();
    assert_eq!(lines.next(), None, "extra series in {path}");
    let mut labels: Vec<_> = row["metric"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(name, value)| CanonicalLabel::new(name.as_str(), value.as_str().unwrap()).unwrap())
        .collect();
    labels.sort();
    let pairs: Vec<_> = labels
        .iter()
        .map(|label| (label.name.as_str(), label.value.as_str()))
        .collect();
    assert_eq!(pairs, LABELS, "unexpected raw labels in {path}");
    let times = row["timestamps"].as_array().unwrap();
    let values = row["values"].as_array().unwrap();
    assert_eq!(times.len(), values.len(), "{path}");
    let points: Vec<_> = times
        .iter()
        .zip(values)
        .map(|(ms, value)| (ms.as_i64().unwrap(), value.as_f64().unwrap()))
        .collect();
    // Comparing the entire ordered vector also detects duplicates at noon.
    assert_eq!(points.as_slice(), ledger, "{path} via node {}", node.id);
    Export {
        scope,
        labels,
        points,
    }
}

impl Export {
    fn readings(
        &self,
        cell: Asset<'static>,
        window: Interval,
        records: &[Record<'static>],
    ) -> Result<Vec<Reading>, HistoryError> {
        let labels = cell
            .temperature_labels()
            .map_err(|_| HistoryError::Identity)?;
        if self.scope != cell.scope || self.labels != labels {
            return Err(HistoryError::Identity);
        }
        let timeline = Timeline::resolve(cell, DAY, window, records)?;
        let mut readings = Vec::new();
        for &point in &self.points {
            let Some((_, period)) = timeline.at(point.0) else {
                continue;
            };
            // Compare portable identities across runs only after checking both
            // the issuer and the run's own scope for each resolved pack.
            let pack = match period.pack {
                Known(pack) => {
                    assert_eq!((pack.scope, pack.issuer), (cell.scope, cell.issuer));
                    Known(pack.serial)
                }
                Unknown => Unknown,
                Conflict => Conflict,
            };
            readings.push((point, pack, period.inspection));
        }
        Ok(readings)
    }
}

fn verify_history(raw: &Export, other: &Export) -> Vec<Reading> {
    assert_ne!(raw.scope, other.scope);
    assert_eq!(raw.labels, other.labels);
    let cell = Asset {
        scope: raw.scope,
        issuer: "factory-1",
        serial: "C",
    };
    let a = Asset {
        serial: "A",
        ..cell
    };
    let b = Asset {
        serial: "B",
        ..cell
    };
    let before = interval(DAY.from_ms, NOON);
    let after = interval(NOON, DAY.until_ms);
    let record = |valid, fact| Record { cell, valid, fact };
    let installed = |pack| Fact::InstalledIn {
        pack,
        lifetime: DAY,
    };
    let history = [
        record(before, installed(a)),
        record(after, installed(b)),
        record(before, Fact::Inspection(Pending)),
        record(after, Fact::Inspection(Cleared)),
    ];

    let expected = [
        ((WINDOW.from_ms, 20.0), Known("A"), Known(Pending)),
        ((NOON - MINUTE, 25.0), Known("A"), Known(Pending)),
        ((NOON, 26.0), Known("B"), Known(Cleared)),
        ((NOON + MINUTE, 27.0), Known("B"), Known(Cleared)),
    ];
    let readings = raw.readings(cell, WINDOW, &history).unwrap();
    assert_eq!(readings, expected);
    let left = raw
        .readings(cell, interval(WINDOW.from_ms, NOON), &history)
        .unwrap();
    let right = raw
        .readings(cell, interval(NOON, WINDOW.until_ms), &history)
        .unwrap();
    assert_eq!([left, right].concat(), readings);
    let end = WINDOW.until_ms;
    assert_eq!(
        raw.readings(cell, interval(end, end + 1), &history)
            .unwrap(),
        [((end, 28.0), Known("B"), Known(Cleared))]
    );

    // Re-evaluate the same export with incomplete, conflicting and corrected
    // external records. A missing pack must not erase the inspection or point.
    let mut gap = history;
    gap[0].valid.until_ms = NOON - 2 * MINUTE;
    let mut missing = expected;
    missing[1].1 = Unknown;
    assert_eq!(raw.readings(cell, WINDOW, &gap).unwrap(), missing);

    let mut claims = history.to_vec();
    claims.extend([
        Record {
            valid: interval(NOON, NOON + MINUTE),
            ..history[0]
        },
        history[1],
    ]);
    let mut disputed = expected;
    disputed[2].1 = Conflict;
    assert_eq!(raw.readings(cell, WINDOW, &claims).unwrap(), disputed);
    claims.reverse();
    assert_eq!(raw.readings(cell, WINDOW, &claims).unwrap(), disputed);

    let mut independent = history;
    independent[1].fact = Fact::InstalledIn {
        pack: b,
        lifetime: interval(NOON + MINUTE, DAY.until_ms),
    };
    independent[2].valid.until_ms = NOON + 1;
    let mut at_noon = expected;
    at_noon[2] = ((NOON, 26.0), Unknown, Conflict);
    assert_eq!(raw.readings(cell, WINDOW, &independent).unwrap(), at_noon);
    assert_eq!(raw.readings(cell, WINDOW, &history).unwrap(), readings);

    // Matching raw labels in another tenant confer no rights to this history.
    let foreign = Asset {
        scope: other.scope,
        ..cell
    };
    assert_eq!(
        other.readings(foreign, WINDOW, &[]).unwrap(),
        [
            ((NOON - MINUTE, 91.0), Unknown, Unknown),
            ((NOON, 92.0), Unknown, Unknown),
        ]
    );
    assert_eq!(
        other.readings(cell, WINDOW, &history),
        Err(HistoryError::Identity)
    );
    assert_eq!(
        other.readings(foreign, WINDOW, &history),
        Err(HistoryError::Identity)
    );
    let foreign_pack = Asset {
        scope: other.scope,
        ..a
    };
    assert_eq!(
        raw.readings(cell, WINDOW, &[record(before, installed(foreign_pack))]),
        Err(HistoryError::Identity)
    );
    for wrong in [
        foreign,
        Asset {
            issuer: "factory-2",
            ..cell
        },
        Asset {
            serial: "D",
            ..cell
        },
    ] {
        assert_eq!(
            raw.readings(wrong, WINDOW, &[]),
            Err(HistoryError::Identity)
        );
        let mut invalid = history;
        invalid[3].cell = wrong;
        assert_eq!(
            raw.readings(cell, WINDOW, &invalid),
            Err(HistoryError::Identity)
        );
    }
    readings
}

fn replay(nodes: &[Node], replicas: u64) -> Vec<Reading> {
    wait_for_ready_ingresses(nodes);
    let ingress = |batch: usize| &nodes[batch % nodes.len()];
    let mut ledger = Vec::new();
    write_acked(
        ingress(0),
        FACTORY,
        &[
            (WINDOW.from_ms - 1, 19.0),
            (WINDOW.from_ms, 20.0),
            (NOON, 26.0),
            (NOON + MINUTE, 27.0),
        ],
        &mut ledger,
    );
    // Model the example's 12:03 arrival by waiting for the 12:01 reading's
    // acknowledgement before sending 11:59. Rotate ingresses in cluster mode.
    write_acked(ingress(1), FACTORY, &[(NOON - MINUTE, 25.0)], &mut ledger);
    write_acked(ingress(2), FACTORY, &[(WINDOW.until_ms, 28.0)], &mut ledger);
    ledger.sort_unstable_by_key(|p| p.0);

    let mut other_ledger = Vec::new();
    write_acked(
        nodes.last().unwrap(),
        OTHER,
        &[(NOON - MINUTE, 91.0), (NOON, 92.0)],
        &mut other_ledger,
    );
    // A duplicate label is a deterministic rejection. This point has no 204
    // receipt and must be absent from both tenants' complete exports.
    let mut invalid = LABELS.to_vec();
    invalid.push(("issuer", "factory-1"));
    request(
        &nodes[0],
        "POST",
        &format!("/r/{FACTORY}/api/v1/write"),
        &write_body(&invalid, &[(REJECTED, 999.0)]),
        400,
    );

    let read_back = |node: &Node| {
        (
            export(node, FACTORY, &ledger, replicas),
            export(node, OTHER, &other_ledger, replicas),
        )
    };
    let exports = read_back(&nodes[0]);
    for node in &nodes[1..] {
        assert_eq!(read_back(node), exports, "disagreement on node {}", node.id);
    }
    verify_history(&exports.0, &exports.1)
}

#[test]
fn cell_history_matches_export_in_single_and_three_node_modes() {
    let single = {
        let root = tempfile::tempdir().unwrap();
        let (mut node, server) = single_node(root.path());
        launch(&mut node, &server, "equipment-history.log");
        replay(std::slice::from_ref(&node), 1)
    };
    // The single-node process and directory have been dropped before startup.
    let root = tempfile::tempdir().unwrap();
    let (nodes, _, _) = start_nodes(root.path(), json!({"cluster": "m3-equipment-history"}));
    assert_eq!(nodes.len(), 3);
    assert_eq!(replay(&nodes, 2), single);
}
