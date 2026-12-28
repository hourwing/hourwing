"""Read-only G7-8 measurements on existing, isolated tenants. No gate is evaluated.

Run via query-latency.py external. Only 'measure --allow-external-read' uses the network.
  plan --manifest M --concurrency C --rounds R --warmup-rounds W --timeout-ms T --out P
  measure --plan P --product hourwing --endpoint http://IP:PORT --tenant ROUTE \\
          --allow-external-read --out H
  measure --plan P --product vm --endpoint http://IP:PORT --tenant ACCOUNT[:PROJECT] \\
          --allow-external-read --out V
  compare --hourwing H --vm V --out REPORT

Use the same fixed loadgen gen avalanche payload on both sides. The manifest declares
its identity. It cannot prove ingestion. Use a dedicated tenant with no other data.
Each query runs alone in synchronized waves of C fresh GETs. Latency includes connection
and full response, excludes JSON validation. This is distinct from open-loop 'measure'.
The offline comparison recomputes nearest-rank percentiles from individual valid samples.
"""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
import hashlib
import http.client
import ipaddress
import json
import math
from pathlib import Path
import re
import socket
import threading
import time
from urllib.parse import urlencode, urlsplit


class Invalid(ValueError):
    """Fixed diagnostics only. Do not echo origins, tenants or response contents."""


def require(condition, reason):
    if not condition:
        raise Invalid(reason)


def unique_keys(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs), "duplicate_key")
    return obj


def invalid_number(_):
    raise Invalid("invalid_number")


def decode(raw):
    return json.loads(raw, object_pairs_hook=unique_keys, parse_constant=invalid_number,
                      parse_float=Decimal)


def digest(obj):
    encoded = json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                         allow_nan=False).encode()
    return hashlib.sha256(encoded).hexdigest()


def is_digest(value):
    return isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value) is not None


def natural(value, minimum=1):
    return type(value) is int and value >= minimum


def freeze(manifest, schedule, query_mix):
    # Keep the workload identity, never the generator's command line or local paths.
    fields = ("format", "workload", "payloads_sha256", "seed", "start_ms", "end_ms",
              "targets", "gauges", "counters", "series_per_metric", "rounds", "active_series",
              "target_offset_step_ms", "scrape_interval_ms", "churn")
    m = {key: manifest[key] for key in fields}
    require(m["format"] == "hourwing-loadgen/1" and m["workload"] == "avalanche-v0.7.0-scraped"
            and is_digest(m["payloads_sha256"]) and m["churn"] is None, "expected fixed avalanche data")
    require(all(natural(m[k], 0) for k in fields[3:-1]), "invalid dataset dimensions")
    targets, interval = m["targets"], m["scrape_interval_ms"]
    require(targets >= 2 and m["gauges"] >= 12 and m["series_per_metric"] >= 43
            and m["rounds"] >= 2 and interval == 15000, "dataset does not cover query_mix")
    offset = interval // targets
    end = m["start_ms"] + (m["rounds"] - 1) * interval + (targets - 1) * offset
    require(m["target_offset_step_ms"] == offset and m["end_ms"] == end
            and m["active_series"] == targets * (m["gauges"] + m["counters"]) * m["series_per_metric"],
            "inconsistent dataset range or size")
    require(set(schedule) == {"concurrency", "rounds", "warmup_rounds", "timeout_ms"}
            and all(natural(v, 0 if k == "warmup_rounds" else 1) for k, v in schedule.items()),
            "invalid query schedule")

    mix = {name: (path, params) for name, path, params in query_mix(m)}
    queries, omitted = {}, {}
    for name, (path, params) in mix.items():
        # The W1 shape has only counters 0..3. Never time nonexistent counter selectors.
        counter = {"rate_by_instance": 3, "rate_pushdown": 4, "range_rate": 5}.get(name)
        if counter is not None and counter >= m["counters"]:
            omitted[name] = f"counter {counter} absent from manifest"
            continue
        kind = {"/api/v1/query": "vector", "/api/v1/query_range": "matrix",
                "/api/v1/series": "series"}[path]
        if kind == "series":
            params = dict(params, start=f"{max(m['start_ms'], end - 300000) / 1000:.3f}")
        if kind == "matrix":
            # Two scrapes for every target before the first rate evaluation.
            first = m["start_ms"] + interval + (targets - 1) * offset
            params = dict(params, start=f"{max(first, end - 3600000) / 1000:.3f}")
        queries[name] = dict(path=path, params=params, kind=kind,
                             family="label_lookup" if kind == "series" else "promql",
                             semantics="native_rate" if counter is not None else "fixed_population")
    # Include a range query without rate extrapolation differences on both product shapes.
    path, window = mix["range_rate"]
    queries["range_sum"] = dict(path=path, params=dict(window, query=mix["metric_sum"][1]["query"]),
                                 kind="matrix", family="promql", semantics="fixed_population")
    series = queries["series_api"]["params"]
    queries["label_values"] = dict(path="/api/v1/label/instance/values", family="label_lookup",
                                   kind="label_values", semantics="fixed_population",
                                   params={**series, "match[]": series["match[]"].split("{")[0]})
    for name, query in queries.items():
        query["by_instance"] = name in ("label_values", "series_api", "rate_by_instance")
        entries = targets if query["by_instance"] else 1
        points = entries if query["family"] == "promql" else 0
        if query["kind"] == "matrix":
            start, end_s, step = (Decimal(query["params"][k]) for k in ("start", "end", "step"))
            points *= 1 + int((end_s - start) // step)
        query["expected"] = dict(entries=entries, points=points)
    plan = dict(format="hourwing-query-plan/1", dataset=m, schedule=schedule,
                order=list(queries), queries=queries, omitted=omitted)
    return {**plan, "sha256": digest(plan)}


def checked_plan(raw, query_mix):
    # A plan file cannot supply a host, HTTP method, arbitrary query or API path.
    plan = freeze(raw["dataset"], raw["schedule"], query_mix)
    require(raw == plan, "plan differs from frozen query_mix or digest")
    return plan


def target(product, endpoint, tenant):
    parsed = urlsplit(endpoint)
    host, port = ipaddress.ip_address(parsed.hostname), parsed.port
    address = f"[{host}]" if host.version == 6 else str(host)
    authority = f"{address}:{port}"
    ip = getattr(host, "ipv4_mapped", None) or host
    require(port and "%" not in endpoint and endpoint == "http://" + authority
            and not (ip.is_loopback or ip.is_unspecified or ip.is_link_local or ip.is_multicast),
            "expected an explicit HTTP unicast IP and port")
    parts = tenant.split(":")
    if product == "hourwing":
        require(len(parts) <= 2 and len(tenant) <= 128 and parts[0].lower() not in ("default", "platform")
                and all(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", p)
                        and ".." not in p and not p.endswith(".") for p in parts), "invalid RouteKey")
        prefix = f"/r/{tenant}"
    else:
        require(product == "vm" and len(parts) <= 2
                and all(re.fullmatch(r"0|[1-9][0-9]{0,9}", p) and int(p) < 2**32 for p in parts),
                "invalid VM account or project")
        prefix = f"/select/{tenant}/prometheus"
    return authority, prefix


def labels(row):
    require(isinstance(row, dict) and all(k and isinstance(v, str) for k, v in row.items()),
            "invalid_labels")
    return tuple(sorted(row.items()))


def point(pair, at):
    require(isinstance(pair, list) and len(pair) == 2 and type(pair[0]) in (int, Decimal)
            and pair[0] == at, "unexpected_timestamp")
    value = pair[1]
    require(isinstance(value, str) and re.fullmatch(r"-?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?",
                                                   value) and math.isfinite(float(value)), "invalid_value")
    # Prometheus samples are doubles. Normalize representation with no tolerance.
    return str(at), float(value) or 0.0


def answer(body, query, dataset):
    doc = decode(body)
    if doc.get("status") != "success":
        raise Invalid("timeout" if doc.get("errorType") == "timeout" else "api_error")
    require(doc.get("isPartial", False) is False and not doc.get("warnings"), "partial_or_warning")
    kind, params, data = query["kind"], query["params"], doc.get("data")
    require(data is not None, "missing_result")
    promql = query["family"] == "promql"
    if promql:
        require(isinstance(data, dict) and data.get("resultType") == kind, "unexpected_result_type")
        data = data.get("result")
    require(isinstance(data, list) and data, "missing_result")
    targets = dataset["targets"]
    grouped = query["by_instance"]
    require(len(data) == query["expected"]["entries"], "unexpected_cardinality")
    entries = []
    seen = set()
    for item in data:
        if kind == "label_values":
            require(isinstance(item, str), "invalid_label_value")
            key = item
            entries.append(item)
        elif kind == "series":
            key = labels(item)
            require(item.get("__name__") == params["match[]"].split("{")[0]
                    and item.get("series_id") == "5" and item.get("cycle_id") == "0",
                    "unexpected_series")
            entries.append(key)
            key = item.get("instance")
        else:
            field = "value" if kind == "vector" else "values"
            require(isinstance(item, dict) and set(item) == {"metric", field}, "unexpected_result_type")
            metric = item["metric"]
            key = labels(metric)
            if grouped:
                require(set(metric) == {"instance"}, "unexpected_series")
                key = metric["instance"]
            elif params["query"].startswith("sum"):
                require(not metric, "unexpected_series")
            else:
                require(metric.get("__name__") == params["query"].split("{")[0]
                        and metric.get("instance") == f"avalanche-{targets // 2}:9001"
                        and metric.get("series_id") == "42" and metric.get("cycle_id") == "0",
                        "unexpected_series")
            if kind == "vector":
                values = [point(item[field], Decimal(params["time"]))]
            else:
                start, step = Decimal(params["start"]), Decimal(params["step"])
                values = item[field]
                require(isinstance(values, list) and len(values) == query["expected"]["points"],
                        "missing_points")
                values = [point(pair, start + i * step) for i, pair in enumerate(values)]
            entries.append((metric, values))
        require(key not in seen, "duplicate_result")
        seen.add(key)
    if grouped:
        require(seen == {f"avalanche-{i}:9001" for i in range(targets)}, "unexpected_population")
    # Sorting labels/rows is safe. Keep point order, all label values, times and sample values.
    entries.sort(key=lambda row: sorted(row[0].items()) if promql else row)
    return dict(sha256=digest([kind, entries]), entries=len(entries),
                points=sum(len(row[1]) for row in entries) if promql else 0)


def sample(index, barrier, authority, path, query, plan):
    timeout = plan["schedule"]["timeout_ms"]
    row = dict(id=index, status=None)
    barrier.wait()
    conn = http.client.HTTPConnection(authority, timeout=timeout / 1000)
    begin = time.monotonic_ns()
    try:
        # http.client uses no environment proxies, redirects or automatic retries.
        conn.request("GET", path)
        response = conn.getresponse()
        row["status"] = response.status
        body = response.read()
    except (socket.timeout, TimeoutError):
        row["error"] = "timeout"
    except (OSError, http.client.HTTPException):
        row["error"] = "transport"
    finally:
        row["elapsed_ns"] = time.monotonic_ns() - begin
        conn.close()
    if row["elapsed_ns"] > timeout * 1_000_000 or row["status"] in (408, 504):
        row["error"] = "timeout"
    elif "error" not in row:
        try:
            if row["status"] != 200:
                # Prometheus can return HTTP 503 with errorType=timeout.
                row["error"] = "http"
                if decode(body).get("errorType") == "timeout":
                    row["error"] = "timeout"
            else:
                row["answer"] = answer(body, query, plan["dataset"])
        except Invalid as exc:
            row.setdefault("error", str(exc))
        except (AttributeError, KeyError, TypeError, ValueError, ArithmeticError, RecursionError):
            row.setdefault("error", "malformed_response")
    return row


def phase(pool, rounds, authority, path, query, plan):
    concurrency = plan["schedule"]["concurrency"]
    rows = []
    for wave in range(rounds):
        barrier = threading.Barrier(concurrency)
        try:
            futures = [pool.submit(sample, wave * concurrency + lane, barrier, authority, path, query, plan)
                       for lane in range(concurrency)]
            rows.extend(f.result() for f in futures)
        except BaseException:
            # A partial submission must not strand a worker waiting for the rest of the wave.
            barrier.abort()
            raise
    return rows


def stats(rows, expected, timeout_ms, shape):
    require(isinstance(rows, list), "invalid samples")
    ids, latencies = set(), []
    errors, statuses, results = Counter(), Counter(), Counter()
    for row in rows:
        index, status, ns = row["id"], row["status"], row["elapsed_ns"]
        require(natural(index, 0) and index < expected and index not in ids
                and natural(ns) and (status is None or natural(status, 100) and status <= 999),
                "invalid or duplicate sample")
        ids.add(index)
        statuses[str(status) if status is not None else "no_response"] += 1
        if "error" in row:
            require("answer" not in row and isinstance(row["error"], str) and row["error"],
                    "conflicting sample evidence")
            errors[row["error"]] += 1
        else:
            result = row["answer"]
            require(status == 200 and ns <= timeout_ms * 1_000_000 and is_digest(result["sha256"])
                    and all(natural(result[k], 0) and result[k] == v for k, v in shape.items()),
                    "invalid successful sample")
            results[result["sha256"]] += 1
            latencies.append(ns)

    latencies.sort()
    n = len(latencies)
    ms = {f"p{p}": latencies[(p * n - 1) // 100] / 1_000_000 if n else None for p in (50, 95, 99)}
    return dict(planned=expected, observed=len(rows), valid=n, missing=expected - len(rows),
                statuses=dict(statuses), errors=dict(errors), timeouts=errors["timeout"],
                result_sha256_counts=dict(results), latency_ms=ms)


def summarize(cell, schedule, query):
    def part(name, rounds):
        return stats(cell.get(name, []), schedule[rounds] * schedule["concurrency"],
                     schedule["timeout_ms"], query["expected"])
    return dict(measured=part("measured", "rounds"), warmup=part("warmup", "warmup_rounds"))


def measure(plan, product, authority, prefix):
    schedule = plan["schedule"]
    receipt = dict(format="hourwing-query-receipt/1", product=product, gate_evaluated=False,
                   target_sha256=digest([authority, prefix]), plan=plan, cells={})
    with ThreadPoolExecutor(max_workers=schedule["concurrency"]) as pool:
        for name in plan["order"]:
            query = plan["queries"][name]
            path = prefix + query["path"] + "?" + urlencode(query["params"])
            args = (authority, path, query, plan)
            cell = {"warmup": phase(pool, schedule["warmup_rounds"], *args),
                    "measured": phase(pool, schedule["rounds"], *args)}
            cell["summary"] = summarize(cell, schedule, query)
            receipt["cells"][name] = cell
    return receipt


def compare(hourwing, vm, query_mix):
    plan = checked_plan(hourwing["plan"], query_mix)
    require(checked_plan(vm["plan"], query_mix) == plan, "different dataset, queries or schedule")
    inputs = {"hourwing": hourwing, "vm": vm}
    for product, receipt in inputs.items():
        require(receipt["format"] == "hourwing-query-receipt/1" and receipt["product"] == product
                and receipt["gate_evaluated"] is False and is_digest(receipt["target_sha256"])
                and isinstance(receipt["cells"], dict) and receipt["cells"].keys() <= plan["queries"].keys(),
                "unexpected receipt, product or cell")
    report = dict(format="hourwing-query-comparison/1", gate_evaluated=False, plan=plan,
                  targets={p: r["target_sha256"] for p, r in inputs.items()},
                  notes=["Dataset identity is declared, not a storage audit.",
                         "Discovery compares the complete fixed population only. Hourwing checks sample "
                         "timestamps and VM index time bounds can be coarser.",
                         "Native rate() semantics differ. No gap for rate, errors, missing or differing answers."],
                  cells={})
    for name, query in plan["queries"].items():
        # Rebuild counts, result histograms and percentiles from raw observations.
        sides = {p: summarize(r["cells"].get(name, {}), plan["schedule"], query)
                 for p, r in inputs.items()}
        hw, other = (sides[p]["measured"] for p in ("hourwing", "vm"))
        hashes = [set(s["result_sha256_counts"]) for s in (hw, other)]
        if not all(hashes):
            result = "missing"
        elif any(len(values) > 1 for values in hashes):
            result = "unstable"
        else:
            result = "equal" if hashes[0] == hashes[1] else "different"
        complete = all(part["valid"] == part["planned"] for side in sides.values() for part in side.values())
        gap = None
        if complete and result == "equal" and query["semantics"] == "fixed_population":
            gap = round(hw["latency_ms"]["p99"] - other["latency_ms"]["p99"], 6)
        report["cells"][name] = dict(family=query["family"], semantics=query["semantics"],
                                     complete=complete, observed_results=result,
                                     hourwing_minus_vm_p99_ms=gap, **sides)
    return report


class Parser(argparse.ArgumentParser):
    def error(self, message):
        super().error("invalid external arguments (see query-latency.py external --help)")


def main(argv, query_mix):
    parser = Parser(prog="query-latency.py external", description=__doc__,
                    formatter_class=argparse.RawDescriptionHelpFormatter, allow_abbrev=False)
    sub = parser.add_subparsers(dest="action", required=True)
    plan = sub.add_parser("plan", allow_abbrev=False, help="freeze query_mix and the schedule offline")
    plan.add_argument("--manifest", type=Path, required=True,
                      help="fixed 15s avalanche data, >=2 targets, >=12 gauges, >=43 series/metric, >=2 rounds")
    for flag in ("--concurrency", "--rounds", "--warmup-rounds", "--timeout-ms"):
        plan.add_argument(flag, type=int, required=True)
    live = sub.add_parser("measure", allow_abbrev=False, help="read a single explicitly approved tenant")
    live.add_argument("--allow-external-read", action="store_true", required=True)
    live.add_argument("--plan", type=Path, required=True)
    live.add_argument("--product", choices=("hourwing", "vm"), required=True)
    live.add_argument("--endpoint", metavar="http://IP:PORT", required=True)
    live.add_argument("--tenant", metavar="ROUTE_OR_ACCOUNT[:PROJECT]", required=True)
    pair = sub.add_parser("compare", allow_abbrev=False, help="compare two local receipts offline")
    pair.add_argument("--hourwing", type=Path, required=True)
    pair.add_argument("--vm", type=Path, required=True)
    for cmd in (plan, live, pair):
        cmd.add_argument("--out", type=Path, required=True, help="new local JSON file")
    flags = [arg.split("=", 1)[0] for arg in argv if arg.startswith("--")]
    if len(flags) != len(set(flags)):
        parser.error("duplicate option")
    args = parser.parse_args(argv)
    try:
        if args.action == "plan":
            schedule = dict(concurrency=args.concurrency, rounds=args.rounds,
                            warmup_rounds=args.warmup_rounds, timeout_ms=args.timeout_ms)
            result = freeze(decode(args.manifest.read_bytes()), schedule, query_mix)
        elif args.action == "compare":
            result = compare(decode(args.hourwing.read_bytes()), decode(args.vm.read_bytes()), query_mix)
        else:
            frozen = checked_plan(decode(args.plan.read_bytes()), query_mix)
            # Validate the target and reserve a fresh output before any connection.
            authority, prefix = target(args.product, args.endpoint, args.tenant)
        with args.out.open("x", encoding="utf-8") as output:
            if args.action == "measure":
                result = measure(frozen, args.product, authority, prefix)
            json.dump(result, output, indent=2, allow_nan=False)
            output.write("\n")
    except Invalid as exc:
        raise SystemExit(str(exc)) from None
    except (OSError, ValueError, KeyError, TypeError, AttributeError, ArithmeticError, RecursionError):
        raise SystemExit("invalid external input or local file error") from None
