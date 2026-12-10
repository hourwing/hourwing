"""Linux-only process sampling and offline verification of its raw counters."""
from itertools import pairwise
import os
from pathlib import Path
import subprocess


def need(ok, message):
    if not ok:
        raise ValueError(message)


def validate_timebase(t):
    need(isinstance(t, dict) and t.keys() == {"clock_ticks_per_second", "page_size_bytes"} and
         all(type(n) is int and n > 0 for n in t.values()), "invalid recorded Linux timebase")


def timebase():
    t = {"clock_ticks_per_second": os.sysconf("SC_CLK_TCK"), "page_size_bytes": os.sysconf("SC_PAGE_SIZE")}
    validate_timebase(t)
    getconf = tuple(int(subprocess.check_output(["getconf", key], text=True)) for key in ("CLK_TCK", "PAGESIZE"))
    need(tuple(t.values()) == getconf, "Linux timebase differs from getconf")
    return t


def stat_fields(line, pid):
    head, sep, tail = line.rpartition(") ")
    need(sep and head.startswith(f"{pid} ("), "unexpected Linux stat PID or format")
    after = tail.split()  # stat field 3 (state) is the first token after comm.
    need(len(after) >= 22, "truncated Linux proc stat")
    user, system, start, rss = map(int, (after[11], after[12], after[19], after[21]))
    need(min(user, system) >= 0 and start > 0 and rss > 0, "invalid Linux proc counter")
    return {"cpu_ticks": {"user": user, "system": system}, "process_start_ticks": start, "rss_pages": rss}


def process_metrics(pid, t):
    value = stat_fields(Path(f"/proc/{pid}/stat").read_text(), pid)
    return {**value, "rss_bytes": value["rss_pages"] * t["page_size_bytes"]}


def cpu_seconds(start, end, t):
    need(all(type(c[k]) is int and c[k] >= 0 for c in (start, end) for k in ("user", "system")),
         "invalid Linux CPU counters")
    need(all(end[k] >= start[k] for k in ("user", "system")), "Linux CPU counters went backwards")
    return sum(end[k] - start[k] for k in ("user", "system")) / t["clock_ticks_per_second"]


def cpu_evidence(run, plan, receipts, warmup):
    t = run["linux_timebase"]
    validate_timebase(t)
    need(t == plan["linux_timebase"], "Linux timebase differs from plan")
    start, end = (run["server_cpu_ticks"][k] for k in ("start", "end"))
    pid_start = run["server_process_start_ticks"]
    need(type(pid_start) is int and pid_start > 0, "missing recorded process identity")
    samples = [r["db"] for r in receipts]
    need(all(type(s["process_start_ticks"]) is int and s["process_start_ticks"] == pid_start and
             type(s["rss_pages"]) is int and s["rss_pages"] > 0 and
             s["rss_bytes"] == s["rss_pages"] * t["page_size_bytes"] for s in samples),
         "RSS bytes or Linux process identity differ from samples")
    ticks = [s["cpu_ticks"] for s in samples]
    for before, after in pairwise([*ticks[:warmup], start, *ticks[warmup:], end]):
        cpu_seconds(before, after, t)
    cpu = cpu_seconds(start, end, t)
    need(cpu == run["server_cpu_s_over_measured_window"], "reported CPU seconds differ from Linux ticks")
    need(max(s["rss_bytes"] for s in samples[warmup:]) == run["measured_rss_max_bytes"], "reported RSS differs")
    return cpu, {"clk_tck": t["clock_ticks_per_second"], "page_size_bytes": t["page_size_bytes"],
                 "start_ticks": start, "end_ticks": end, "process_start_ticks": pid_start}
