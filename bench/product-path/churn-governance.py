#!/usr/bin/env python3
"""W8 user-visible churn governance verification and write-overhead benchmark.

Subcommands:
  truth     W8(a)+(b)+(c)+(d): independent client-side GovernanceLedger ground-truth
            verification of active series, new-series counts, changing-label churn
            attribution, tenant isolation, and per-product HTTP 429 contributor explanations.
  overhead  W8(d): 3-pair alternating ON vs OFF write throughput overhead benchmark on
            the exact same Hourwing release binary under both steady-state and 20%-churn
            workloads (pass bar: median throughput drop <= 3.0%).
"""
from __future__ import annotations

import argparse
import hashlib
import http.client
import importlib.util
import json
from pathlib import Path
import statistics
import sys
import tempfile
import time
from urllib.parse import urlencode

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from wire import write_payload  # noqa: E402


def _load(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, HERE / filename)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


ql = _load("hw_gov_ql", "query-latency.py")
cb = _load("hw_gov_cb", "churn-bench.py")


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


class GovernanceLedger:
    """Independent ground-truth tracker for multi-tenant active series and churn attribution."""

    def __init__(self) -> None:
        # (product, metric, tuple(sorted(labels))) -> True
        self.series: set[tuple[str, str, tuple[tuple[str, str], ...]]] = set()

    @staticmethod
    def tenant_of(product: str) -> str:
        return product.split(":", 1)[0]

    def record(self, product: str, rows: list[tuple[dict[str, str], int, float]]) -> int:
        added = 0
        for labels, _ts_s, _val in rows:
            metric = labels["__name__"]
            rest = tuple(sorted((k, v) for k, v in labels.items() if k != "__name__"))
            key = (product, metric, rest)
            if key not in self.series:
                self.series.add(key)
                added += 1
        return added

    def expected_counts(self) -> dict:
        by_tenant: dict[str, int] = {}
        by_product: dict[str, int] = {}
        by_metric: dict[tuple[str, str], int] = {}
        by_label: dict[str, int] = {}
        metric_label_vals: dict[tuple[str, str], dict[str, set[str]]] = {}
        metric_series_cnt: dict[tuple[str, str], int] = {}

        for product, metric, labels in self.series:
            tenant = self.tenant_of(product)
            by_tenant[tenant] = by_tenant.get(tenant, 0) + 1
            by_product[product] = by_product.get(product, 0) + 1
            by_metric[(product, metric)] = by_metric.get((product, metric), 0) + 1
            metric_series_cnt[(product, metric)] = metric_series_cnt.get((product, metric), 0) + 1
            lvals = metric_label_vals.setdefault((product, metric), {})
            for k, v in labels:
                by_label[k] = by_label.get(k, 0) + 1
                lvals.setdefault(k, set()).add(v)

        changing_labels: set[str] = set()
        static_labels: set[str] = set()
        for (_prod, _metric), lvals in metric_label_vals.items():
            for k, vals in lvals.items():
                if len(vals) > 1:
                    changing_labels.add(k)
        for k in by_label:
            if k not in changing_labels:
                static_labels.add(k)

        return {
            "total": len(self.series),
            "by_tenant": by_tenant,
            "by_product": by_product,
            "by_metric": by_metric,
            "by_label": by_label,
            "changing_labels": sorted(changing_labels),
            "static_labels": sorted(static_labels),
        }


def send_batch(port: int, path: str, rows: list[tuple[dict[str, str], int, float]]) -> tuple[int, bytes]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    headers = {
        "Content-Encoding": "snappy",
        "Content-Type": "application/x-protobuf",
        "X-Prometheus-Remote-Write-Version": "0.1.0",
    }
    try:
        payload = write_payload(rows)
        conn.request("POST", path, body=payload, headers=headers)
        resp = conn.getresponse()
        return resp.status, resp.read()
    finally:
        conn.close()


def send_all(port: int, path: str, rows: list[tuple[dict[str, str], int, float]], batch_size: int = 400) -> None:
    for i in range(0, len(rows), batch_size):
        code, body = send_batch(port, path, rows[i : i + batch_size])
        if code not in (200, 204):
            raise RuntimeError(f"POST {path} failed HTTP {code}: {body[:240]!r}")


def get_json(port: int, path: str) -> dict:
    code, body = ql.get(port, path, timeout=30)
    if code != 200:
        raise RuntimeError(f"GET {path} failed HTTP {code}: {body[:240]!r}")
    return json.loads(body)


def start_cluster(
    work: Path,
    binary: Path,
    *,
    tablets: int,
    routes: tuple[str, ...],
    quotas: dict,
    governance_enabled: bool = True,
    memory_mib: int = 1024,
    threads: int = 4,
):
    work.mkdir(parents=True, exist_ok=True)
    widths = {r: tablets for r in routes}
    ql.Cluster.create(work, tablets=tablets, route_key_shared_k=widths)
    cfg_path = work / "cluster.json"
    cfg = json.loads(cfg_path.read_text())
    cfg["cardinality_quotas"] = {
        "scopes": quotas.get("scopes", {}),
        "tenants": quotas.get("tenants", {}),
        "governance_enabled": governance_enabled,
    }
    cfg_path.write_text(json.dumps(cfg))
    args = ("--memory-budget-mib", str(memory_mib), "--retention-period", "30d")
    cluster = ql.Cluster(work, binary.resolve(), threads, server_args=args)
    cluster.start(True, "boot")
    return cluster


def parse_metric_value(metrics_text: str, name: str) -> float | None:
    prefix = name + " "
    for line in metrics_text.splitlines():
        if line.startswith(prefix):
            return float(line[len(prefix) :].strip())
    return None


def compare_against_ledger(api_data: dict, expected: dict) -> list[str]:
    """Compare `/api/v1/status/cardinality` response against independent GovernanceLedger truth."""
    errors: list[str] = []
    totals = api_data.get("totals", {})
    if totals.get("active_series") != expected["total"]:
        errors.append(f"totals.active_series={totals.get('active_series')} != {expected['total']}")
    if totals.get("new_series_in_window") != expected["total"]:
        errors.append(
            f"totals.new_series_in_window={totals.get('new_series_in_window')} != {expected['total']}"
        )
    if totals.get("attributed_new_series") != expected["total"]:
        errors.append(
            f"totals.attributed_new_series={totals.get('attributed_new_series')} != {expected['total']}"
        )

    got_tenants = {r["tenant"]: (r["active_series"], r["new_series"]) for r in api_data["top_tenants"]}
    for t, exp in expected["by_tenant"].items():
        if got_tenants.get(t) != (exp, exp):
            errors.append(f"tenant {t}: got {got_tenants.get(t)} != ({exp}, {exp})")

    got_products = {r["product"]: (r["active_series"], r["new_series"]) for r in api_data["top_products"]}
    for p, exp in expected["by_product"].items():
        if got_products.get(p) != (exp, exp):
            errors.append(f"product {p}: got {got_products.get(p)} != ({exp}, {exp})")

    got_metrics = {
        (r["product"], r["metric"]): (r["active_series"], r["new_series"])
        for r in api_data["top_metrics"]
    }
    for key, exp in expected["by_metric"].items():
        if got_metrics.get(key) != (exp, exp):
            errors.append(f"metric {key}: got {got_metrics.get(key)} != ({exp}, {exp})")

    got_labels = {r["label"]: (r["active_series"], r["new_series"]) for r in api_data["top_labels"]}
    for l, exp in expected["by_label"].items():
        if got_labels.get(l) != (exp, exp):
            errors.append(f"label {l}: got {got_labels.get(l)} != ({exp}, {exp})")

    attr_labels = [r["label"] for r in api_data["churn_attribution"]["by_label"]]
    if set(attr_labels) != set(expected["changing_labels"]):
        errors.append(
            f"attributed changing labels {attr_labels} != expected {expected['changing_labels']}"
        )
    for static_lbl in expected["static_labels"]:
        if static_lbl in attr_labels:
            errors.append(f"static label {static_lbl!r} wrongly attributed churn")
    return errors


def run_truth(args: argparse.Namespace) -> dict:
    binary = Path(args.binary).resolve()
    now_s = int(time.time()) - 30
    routes = (
        "acme:payments",
        "acme:orders",
        "beta:search",
        "acme:limited-active",
        "acme:limited-rate",
    )
    quotas = {
        "scopes": {
            "acme:payments": {"max_active_series": 50_000, "new_series_burst": 50_000, "max_new_series_per_hour": 100_000},
            "acme:orders": {"max_active_series": 50_000, "new_series_burst": 50_000, "max_new_series_per_hour": 100_000},
            "beta:search": {"max_active_series": 50_000, "new_series_burst": 50_000, "max_new_series_per_hour": 100_000},
            "acme:limited-active": {"max_active_series": 50, "new_series_burst": 500, "max_new_series_per_hour": 1000},
            "acme:limited-rate": {"max_active_series": 5000, "new_series_burst": 40, "max_new_series_per_hour": 0},
        },
        "tenants": {
            "acme": {"max_active_series": 200_000, "new_series_burst": 200_000, "max_new_series_per_hour": 400_000},
            "beta": {"max_active_series": 200_000, "new_series_burst": 200_000, "max_new_series_per_hour": 400_000},
        },
    }
    ledger = GovernanceLedger()

    with tempfile.TemporaryDirectory(prefix="hw-w8-truth-") as td:
        work = Path(td)
        cluster = start_cluster(work, binary, tablets=args.tablets, routes=routes, quotas=quotas)
        try:
            ports = list(cluster.http.values())
            # Register routes first with empty writes.
            for r in routes:
                for _ in range(30):
                    code, _ = send_batch(ports[0], f"/r/{r}/api/v1/write", [])
                    if code == 204:
                        break
                    time.sleep(0.1)

            # 1. acme:payments — 1500 series rotating `pod`
            pay_rows = [
                (
                    {"__name__": "http_requests_total", "env": "prod", "pod": f"checkout-pod-{i:04d}", "service": "checkout"},
                    now_s,
                    float(i + 1),
                )
                for i in range(1500)
            ]
            send_all(ports[0], "/r/acme:payments/api/v1/write", pay_rows)
            ledger.record("acme:payments", pay_rows)

            # Refresh 200 existing series with newer timestamp (must NOT inflate active or new counts!)
            pay_refresh = [
                (
                    {"__name__": "http_requests_total", "env": "prod", "pod": f"checkout-pod-{i:04d}", "service": "checkout"},
                    now_s + 15,
                    float(i + 2),
                )
                for i in range(200)
            ]
            send_all(ports[1], "/r/acme:payments/api/v1/write", pay_refresh)
            ledger.record("acme:payments", pay_refresh)

            # 2. acme:orders — 600 series co-rotating `pod`+`instance` + 100 series rotating `error_code`
            ord_rows = [
                (
                    {
                        "__name__": "order_latency_seconds",
                        "instance": f"10.0.{i // 256}.{i % 256}:8080",
                        "pod": f"orders-pod-{i:04d}",
                        "region": "us-east",
                    },
                    now_s,
                    float(i + 1),
                )
                for i in range(600)
            ]
            ord_err_rows = [
                (
                    {"__name__": "order_errors_total", "error_code": f"e-{i:03d}", "region": "us-east"},
                    now_s,
                    1.0,
                )
                for i in range(100)
            ]
            send_all(ports[1], "/r/acme:orders/api/v1/write", ord_rows + ord_err_rows)
            ledger.record("acme:orders", ord_rows + ord_err_rows)

            # 3. beta:search — 300 series rotating `shard`
            search_rows = [
                (
                    {"__name__": "search_qps", "cluster": "main", "env": "prod", "shard": f"s-{i:03d}"},
                    now_s,
                    1.0,
                )
                for i in range(300)
            ]
            send_all(ports[2], "/r/beta:search/api/v1/write", search_rows)
            ledger.record("beta:search", search_rows)

            expected = ledger.expected_counts()
            global_resp = get_json(ports[0], "/api/v1/status/cardinality?window=15m&limit=20")
            truth_errors = compare_against_ledger(global_resp["data"], expected)

            # Tenant-scoped isolation check
            scoped_resp = get_json(ports[2], "/r/beta:search/api/v1/status/cardinality?window=15m&limit=20")
            scoped_text = json.dumps(scoped_resp)
            isolation_ok = (
                "acme" not in scoped_text
                and "http_requests_total" not in scoped_text
                and scoped_resp["data"]["totals"]["active_series"] == 300
                and [r["label"] for r in scoped_resp["data"]["churn_attribution"]["by_label"]] == ["shard"]
            )

            # W8(b) per-product HTTP 429 explanation checks
            over_active = [
                (
                    {"__name__": "quota_active_metric", "env": "prod", "pod": f"q-pod-{i:03d}"},
                    now_s,
                    1.0,
                )
                for i in range(120)
            ]
            st_active, body_active = send_batch(ports[0], "/r/acme:limited-active/api/v1/write", over_active)
            msg_active = body_active.decode("utf-8", errors="replace")
            active_429_ok = (
                st_active == 429
                and "active_series" in msg_active
                and "max_active_series=50" in msg_active
                and "acme:limited-active" in msg_active
                and "quota_active_metric" in msg_active
                and "pod(" in msg_active
                and "env(" not in msg_active
            )

            over_rate = [
                (
                    {"__name__": "quota_rate_metric", "env": "prod", "instance": f"10.8.0.{i}:9090"},
                    now_s,
                    1.0,
                )
                for i in range(100)
            ]
            st_rate, body_rate = send_batch(ports[1], "/r/acme:limited-rate/api/v1/write", over_rate)
            msg_rate = body_rate.decode("utf-8", errors="replace")
            rate_429_ok = (
                st_rate == 429
                and "new_series_rate" in msg_rate
                and "new_series_burst=40" in msg_rate
                and "acme:limited-rate" in msg_rate
                and "quota_rate_metric" in msg_rate
                and "instance(" in msg_rate
                and "env(" not in msg_rate
            )

            # Unaffected tenant still accepts writes cleanly
            healthy_code, _ = send_batch(ports[2], "/r/beta:search/api/v1/write", search_rows[:5])
            healthy_ok = healthy_code == 204

            # Scrape /metrics for sketch_bytes & zero tenant label leak
            m_code, m_body = ql.get(ports[0], "/metrics", timeout=10)
            m_text = m_body.decode("utf-8", errors="replace") if m_code == 200 else ""
            metrics_ok = (
                m_code == 200
                and parse_metric_value(m_text, "hourwing_governance_enabled") == 1.0
                and "acme:payments" not in m_text
            )

            passed = (
                not truth_errors
                and isolation_ok
                and active_429_ok
                and rate_429_ok
                and healthy_ok
                and metrics_ok
            )
            return {
                "subcommand": "truth",
                "binary_sha256": sha256_file(binary),
                "tablets": args.tablets,
                "passed": passed,
                "truth_errors": truth_errors,
                "isolation_ok": isolation_ok,
                "active_429_ok": active_429_ok,
                "active_429_message": msg_active,
                "rate_429_ok": rate_429_ok,
                "rate_429_message": msg_rate,
                "healthy_tenant_204_ok": healthy_ok,
                "metrics_ok": metrics_ok,
                "expected_totals": {
                    "total_series": expected["total"],
                    "by_tenant": expected["by_tenant"],
                    "by_product": expected["by_product"],
                    "changing_labels": expected["changing_labels"],
                    "static_labels": expected["static_labels"],
                },
                "api_totals": global_resp["data"]["totals"],
                "api_churn_by_label": global_resp["data"]["churn_attribution"]["by_label"],
            }
        finally:
            cluster.stop()


def _measure_write_run(
    binary: Path,
    loadgen: Path,
    dataset_dir: Path,
    manifest: dict,
    *,
    governance_enabled: bool,
    tablets: int,
    concurrency: int,
    warmup_rounds: int,
    measured_rounds: int,
    memory_mib: int,
) -> dict:
    per_round = manifest["requests_per_round"]
    quotas = {
        "scopes": {
            "large": {"max_active_series": 2_000_000, "new_series_burst": 4_000_000, "max_new_series_per_hour": 8_000_000},
        },
        "tenants": {
            "large": {"max_active_series": 2_000_000, "new_series_burst": 4_000_000, "max_new_series_per_hour": 8_000_000},
        },
    }
    with tempfile.TemporaryDirectory(prefix=f"hw-w8-ovh-{'on' if governance_enabled else 'off'}-") as td:
        work = Path(td)
        cluster = start_cluster(
            work,
            binary,
            tablets=tablets,
            routes=("large",),
            quotas=quotas,
            governance_enabled=governance_enabled,
            memory_mib=memory_mib,
        )
        try:
            ports = list(cluster.http.values())
            url = f"http://127.0.0.1:{ports[0]}/r/large/api/v1/write"
            for _ in range(30):
                code, _ = send_batch(ports[0], "/r/large/api/v1/write", [])
                if code == 204:
                    break
                time.sleep(0.1)

            if warmup_rounds > 0:
                warm_res = cb.run_replay(
                    loadgen,
                    url,
                    dataset_dir,
                    work / "warmup.json",
                    concurrency=concurrency,
                    first_request=0,
                    requests=warmup_rounds * per_round,
                    threads=4,
                )
                cb.validate_replay(warm_res, manifest, 0, warmup_rounds * per_round, vm=False)

            meas_res = cb.run_replay(
                loadgen,
                url,
                dataset_dir,
                work / "measured.json",
                concurrency=concurrency,
                first_request=warmup_rounds * per_round,
                requests=measured_rounds * per_round,
                threads=4,
            )
            cb.validate_replay(
                meas_res,
                manifest,
                warmup_rounds * per_round,
                measured_rounds * per_round,
                vm=False,
            )
            gov = get_json(ports[0], "/api/v1/status/cardinality?window=15m&limit=10")["data"]
            sketch_bytes = gov["totals"]["sketch_bytes"]
            tracked_schemas = gov["totals"]["tracked_schemas"]
            active_series = gov["totals"]["active_series"]
            new_series = gov["totals"]["new_series_in_window"]
            return {
                "governance_enabled": governance_enabled,
                "samples_per_sec": round(float(meas_res["acked_samples_per_s"]), 1),
                "wall_seconds": round(float(meas_res["wall_seconds"]), 3),
                "write_p50_ms": round(float(meas_res["latency_ms"]["p50"]), 3),
                "write_p99_ms": round(float(meas_res["latency_ms"]["p99"]), 3),
                "acked_samples": int(meas_res["acked_samples"]),
                "active_series": active_series,
                "new_series_in_window": new_series,
                "tracked_schemas": tracked_schemas,
                "sketch_bytes": sketch_bytes,
            }
        finally:
            cluster.stop()


def run_overhead(args: argparse.Namespace) -> dict:
    binary = Path(args.binary).resolve()
    loadgen = Path(args.loadgen).resolve()
    now_ms = int(time.time() * 1000) - 600_000
    workloads = [
        {
            "name": "steady_20k",
            "targets": 2,
            "gauges": 8,
            "counters": 2,
            "spm": 1000,
            "warmup_rounds": 2,
            "measured_rounds": args.steady_rounds,
            "churn_every": None,
            "churn": None,
        },
        {
            "name": "churn_20pct_20k",
            "targets": 2,
            "gauges": 8,
            "counters": 2,
            "spm": 1000,
            "warmup_rounds": 2,
            "measured_rounds": args.churn_rounds,
            "churn_every": 1,
            "churn": 0.2,
        },
    ]

    results = {}
    all_pass = True
    with tempfile.TemporaryDirectory(prefix="hw-w8-datasets-") as dtd:
        droot = Path(dtd)
        for wl in workloads:
            total_rounds = wl["warmup_rounds"] + wl["measured_rounds"]
            ds_dir = droot / wl["name"]
            manifest = cb.run_loadgen_gen(
                loadgen,
                ds_dir,
                targets=wl["targets"],
                gauges=wl["gauges"],
                counters=wl["counters"],
                spm=wl["spm"],
                rounds=total_rounds,
                desired_start_ms=now_ms,
                churn_every=wl["churn_every"],
                churn=wl["churn"],
                batch=2000,
                seed=1,
                threads=4,
            )
            pairs = []
            off_sps = []
            on_sps = []
            drops_pct = []
            for p in range(args.pairs):
                order = (False, True) if p % 2 == 0 else (True, False)
                run_pair: dict[str, dict] = {}
                for enabled in order:
                    res = _measure_write_run(
                        binary,
                        loadgen,
                        ds_dir,
                        manifest,
                        governance_enabled=enabled,
                        tablets=args.tablets,
                        concurrency=args.concurrency,
                        warmup_rounds=wl["warmup_rounds"],
                        measured_rounds=wl["measured_rounds"],
                        memory_mib=args.memory_mib,
                    )
                    run_pair["on" if enabled else "off"] = res
                drop_pct = round(
                    (run_pair["off"]["samples_per_sec"] - run_pair["on"]["samples_per_sec"])
                    / max(run_pair["off"]["samples_per_sec"], 1.0)
                    * 100.0,
                    3,
                )
                off_sps.append(run_pair["off"]["samples_per_sec"])
                on_sps.append(run_pair["on"]["samples_per_sec"])
                drops_pct.append(drop_pct)
                pairs.append({"pair": p + 1, "order": "OFF->ON" if p % 2 == 0 else "ON->OFF", "drop_pct": drop_pct, **run_pair})
                print(
                    f"[{wl['name']}] pair {p+1}/{args.pairs}: OFF={run_pair['off']['samples_per_sec']:.1f} sps "
                    f"ON={run_pair['on']['samples_per_sec']:.1f} sps drop={drop_pct:+.2f}% "
                    f"sketch={run_pair['on']['sketch_bytes']}B",
                    flush=True,
                )

            med_off = statistics.median(off_sps)
            med_on = statistics.median(on_sps)
            med_drop = round(statistics.median(drops_pct), 3)
            aa_spread_pct = round((max(off_sps) - min(off_sps)) / max(med_off, 1.0) * 100.0, 3)
            passed = med_drop <= 3.0
            all_pass = all_pass and passed
            results[wl["name"]] = {
                "pairs": pairs,
                "off_sps_median": round(med_off, 1),
                "on_sps_median": round(med_on, 1),
                "drop_pct_per_pair": drops_pct,
                "drop_pct_median": med_drop,
                "off_aa_spread_pct": aa_spread_pct,
                "max_sketch_bytes": max(p["on"]["sketch_bytes"] for p in pairs),
                "pass_3pct": passed,
            }

    return {
        "subcommand": "overhead",
        "binary_sha256": sha256_file(binary),
        "loadgen_sha256": sha256_file(loadgen),
        "pairs": args.pairs,
        "tablets": args.tablets,
        "concurrency": args.concurrency,
        "passed": all_pass,
        "workloads": results,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_truth = sub.add_parser("truth", help="Independent GovernanceLedger ground-truth & 429 verification")
    p_truth.add_argument("--binary", required=True)
    p_truth.add_argument("--tablets", type=int, default=16)
    p_truth.add_argument("--out", type=Path)

    p_ovh = sub.add_parser("overhead", help="3-pair alternating ON vs OFF write throughput overhead benchmark")
    p_ovh.add_argument("--binary", required=True)
    p_ovh.add_argument("--loadgen", required=True)
    p_ovh.add_argument("--pairs", type=int, default=3)
    p_ovh.add_argument("--tablets", type=int, default=16)
    p_ovh.add_argument("--concurrency", type=int, default=16)
    p_ovh.add_argument("--steady-rounds", type=int, default=20)
    p_ovh.add_argument("--churn-rounds", type=int, default=12)
    p_ovh.add_argument("--memory-mib", type=int, default=1024)
    p_ovh.add_argument("--out", type=Path)

    args = parser.parse_args()
    result = run_truth(args) if args.cmd == "truth" else run_overhead(args)
    text = json.dumps(result, indent=2)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text + "\n")
    print(text)
    return 0 if result.get("passed") else 1


if __name__ == "__main__":
    raise SystemExit(main())
