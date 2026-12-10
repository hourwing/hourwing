import ast
import contextlib
import csv
import io
from itertools import pairwise
import json
import os
from pathlib import Path
import re
import shutil
import statistics
from unittest.mock import Mock, patch
from common import B, CPU, G2, GT, INPUT, N, defs, original_module, require, sha

def config(c):
    src = c.rollback() if c.variant else c.main()
    driver = next(n for n in ast.parse(src).body if getattr(n,"name",None)=="lazy_driver")
    assignment, = [n for n in ast.walk(driver) if isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id=="lazy_argv" for t in n.targets)]
    launch, = [n for n in ast.walk(driver) if isinstance(n,ast.Call) and ast.unparse(n.func)=="subprocess.Popen"
               and n.args and ast.unparse(n.args[0])=="lazy_argv"]
    # Evaluate only historical argv and cwd expressions. Popen is never evaluated.
    def value(expr,env):
        return eval(compile(ast.Expression(expr),"<historical arguments>","eval"),{"__builtins__":{"str":str}},env)
    cases = ["xfs-Offline","nested/lazy-o-cache","plain"]
    valid = []
    resolutions = []
    for name in cases:
        scratch = Path("scratch")/name
        config_path = scratch/"lazy-1.toml"
        env = dict(args=N(lazyfs=Path("lazyfs")),fuse_mount=scratch/"fuse-1",root=scratch/"backend/cut-1",config=config_path)
        argv = value(assignment.value,env)
        cwd = next((value(k.value,env) for k in launch.keywords if k.arg=="cwd"),Path("."))
        token = argv[argv.index("--config-path")+1]
        valid.append("-o" not in token.lower())
        resolutions.append(cwd / token == config_path)
    c.metrics.update(paths=len(cases),unambiguous=sum(valid),resolve_to_config=sum(resolutions))
    c.eq("unambiguous_config_names",valid,[True]*3)
    c.eq("cwd_resolves_each_config",resolutions,[True]*3)
    def forbidden(*args,**kw):
        raise AssertionError("unmocked external operation")
    driver_module = defs(src,"lazy_driver",{"Linux":forbidden,"subprocess":N(Popen=forbidden,STDOUT=-2)})
    old = defs(c.test(),"ServiceChecks",{"SimpleNamespace":N,"Mock":Mock,"patch":patch,"driver":driver_module}).ServiceChecks()
    old.out, old.c = c.work,None
    c.unit(old,"test_lazyfs_loads_config_from_a_scratch_path_containing_dash_o")

def g2_fixture(c, kind, source):
    gate = original_module(source)
    medians = defs(c.get(B+"medians.py"),"loadgen verified_split run_valid",{"g2_acceptance":gate})
    env = {"g2":gate,"medians":medians}
    tests = defs(c.get(GT),"INGEST RSS PAYLOAD DIGEST START fixture_manifest fixture_loadgen fixture_replay "
                 "fixture_ingest fixture_rss AcceptanceTests",env)
    if kind=="rss":
        record = tests.fixture_rss()
        suite = tests.AcceptanceTests()
        suite.root = c.work
        suite.attach_window(record)
    else:
        record = tests.fixture_ingest()
    original_suite = tests.AcceptanceTests()
    original_suite.root = c.work
    return gate, record, original_suite

def rss(c):
    source = c.rollback() if c.variant else c.main()
    gate,r,suite = g2_fixture(c,"rss",source)
    n = r["dataset_manifest"]["active_series"]
    c.eq("good_count_problems",gate.run_problems(r),[])
    def denied(count):
        errors = gate.run_problems({**r,"series_count":count})
        require(not errors or ("series_count" in errors[0] or "aligned window" in errors[0]), "other RSS failure")
        return bool(errors)
    controls = [denied(k) for k in (n-1,n+1,True,None,float(n))]
    c.metrics.update(manifest_active=n,measured=r["series_count"],samples=r["rss_window"]["samples"],
                     median_kib=r["rss_window"]["rss_median_last_half_kib"],bad_counts_rejected=sum(controls))
    c.eq("mismatched_or_untyped_counts_rejected",controls,[True]*5)
    c.unit(suite,"test_formal_rss_requires_database_count_to_match_manifest")

def ingest(c):
    source = c.rollback() if c.variant else c.main()
    gate,r,suite = g2_fixture(c,"ingest",source)
    c.eq("accepted_clean",gate.run_problems(r),[])
    n = r["dataset_manifest"]["unique_series"]
    def denied(rec,reason):
        issues = gate.run_problems(rec)
        require(not issues or reason in issues[0],"unexpected ingest rejection")
        return bool(issues)
    mismatch = [denied({**r,"verify":dict(series_count=x,export_ok=True)},"series_count") for x in (n-1,n+1,None,True,float(n))]
    export = denied({**r,"verify":dict(series_count=n,export_ok=False)},"export")
    exits = [denied({**r,"first_stop":{"forced_kill":forced,"exit_code":code}},"graceful")
             for forced,code in [(0,0),(1,0),(0,1),(0,None)]]
    c.metrics.update(reopened=n,recorded_db_rate=r["summary"]["database_samples_per_s"],count_rejections=sum(mismatch),
                     export_failure_rejected=int(export),rejected_exit_records=sum(exits))
    c.eq("clean_exit_recognition",exits,[False,True,True,True])
    c.eq("reopened_count_and_export",mismatch+[export],[True]*6)
    c.unit(suite,"test_reopened_ingest_requires_measured_count_and_export")

def identity(c):
    src = c.main()
    check = re.search(r"if \[\[ \$BENCH_OS == Linux \]\]; then\s*#[^\n]*\n\s*(\[\[ [^\n]*? \]\]) \|\| die",src)[1]
    fallback, = re.findall(r'(\[\[ \$comm == "\$\{SYS_CMD\[0\]\}" \|\| \$comm == [^\n]*? \]\]) \|\| die',src)
    if c.variant:
        check = c.edit(check,check,fallback)
    require("-ef" in check or check==fallback,"unknown image identity operator")
    a = c.work/"a"/"fixture-image"
    b = c.work/"b"/a.name
    for f in [a,b]:
        f.parent.mkdir()
        f.write_bytes(b"same fixture bytes")
    alias = c.work/"other-name"
    os.link(a,alias)
    # Same device/inode implements shell -ef. The alternate image has even the same contents.
    def same(exe,comm):
        return os.path.samefile(exe,a) if "-ef" in check else comm==str(a) or a.name in comm
    identities = [same(a,str(a)),same(alias,str(a)),same(b,str(b))]
    require("[[ -n $st && $st != Z* ]]" in src, "unknown pid_alive classification")
    def alive(probe,st):
        return bool(probe and st and not st.startswith("Z"))
    states = [alive(True,"S"),alive(True,"Z+"),alive(True,""),alive(False,"S")]
    c.metrics.update(image_records=3,accepted_images=sum(identities),distinct_inodes=2,live_state_records=sum(states))
    c.eq("inodes_distinguish_namesakes",identities,[True,True,False])
    c.eq("exit_states",states,[True,False,False,False])

def cpu(c):
    src = c.main()
    if c.variant=="ticks":
        src = c.edit(src,'elapsed_ticks * timebase["numer"] / (timebase["denom"] * 10**9)','elapsed_ticks / 10**9')
    pilot = defs(src,"require cpu_seconds",{"WARMUP":1,"mach_timebase":None})
    audit = defs(c.get(CPU+"audit.py"),"cpu_evidence",{"pilot":pilot,"pairwise":pairwise})
    base = 2**63
    start = {"user":base,"system":base}
    end = {"user":base+2000,"system":base+400}
    converted = []
    for numer,denom in [(1,1),(125,3)]:
        tb = dict(numer=numer,denom=denom)
        s = pilot.cpu_seconds(start,end,tb)
        run = dict(mach_timebase=tb,server_cpu_ticks=dict(start=start,end=end),server_cpu_s_over_measured_window=s)
        receipts = [{"db":{"cpu_ticks":t}} for t in (start,end)]
        measured, _ = audit.cpu_evidence(run,{"mach_timebase":tb},receipts,legacy=False)
        converted.append(round(measured*1_000_000_000))
    legacy,raw = audit.cpu_evidence({"server_cpu_s_over_measured_window":0.024},{},[],legacy=True)
    c.metrics.update(elapsed_ticks=2400,converted_ns=converted,legacy_raw=raw["raw_value"],legacy_seconds=legacy)
    c.eq("integer_ticks_and_recorded_timebase_ns",converted,[2400,100000])
    c.eq("unknown_timebase_excluded",legacy,None)
    suite = defs(c.test(),"CpuEvidenceTest",{"pilot":pilot,"audit":audit,"patch":patch}).CpuEvidenceTest()
    c.unit(suite,"test_current_audit_uses_the_recorded_timebase_and_raw_integer_delta",
           "test_legacy_audit_preserves_raw_value_without_a_host_timebase")

def sampler(c):
    src = c.rollback() if c.variant=="half" else c.main()
    shell = c.get(B+"lib.sh")
    loop = shell.split("sampler_loop() {",1)[1].split("\n}",1)[0]
    phase, = re.findall(r'^\s*(phase="\$\(cat [^\n]+)',loop,re.M)
    if c.variant=="phase":
        loop = c.edit(loop,phase,"\n")
        loop = c.edit(loop,"t1=$(now_ms)","t1=$(now_ms)\n"+phase)
    if c.variant=="clock":
        loop = c.edit(loop,'next=$((next + \x24{iv%.*} * 1000))','next=$((t1 + \x24{iv%.*} * 1000))')
    before = loop.index(phase)<loop.index("rss=")
    tick = re.search(r"next=\$\(\((next|t1) \+ ",loop)[1]
    # Phase changes at 100 ms, midway through the first observation. Interval is one second.
    t = deadline = 0
    starts,phases = [],[]
    for cost in (200,350,10):
        starts.append(t)
        observed_at = t if before else t+cost
        phases.append("warm" if observed_at<100 else "paced")
        deadline = (deadline if tick=="next" else t+cost)+1000
        t = max(t+cost,deadline)
    path = c.work/"memory.csv"
    path.write_text("unix_ms,phase,rss_kib,phys_footprint_bytes,phys_footprint_peak_bytes\n"+
                    "".join(f"{ms},paced,{rss},{rss*1024},{peak}\n" for ms,rss,peak in
                            [(0,1,1100),(1,2,2100),(2,3,3100),(3,4,4100),(100,80,99000),(110,100,103000)]))
    lib = defs(src,"num stats cmd_rss_stats")
    cap = io.StringIO()
    with contextlib.redirect_stdout(cap):
        lib.cmd_rss_stats(str(path))
    paced = json.loads(cap.getvalue())["phases"]["paced"]
    half = paced["last_half"]
    c.metrics.update(csv_rows=paced["samples"],last_half_rows=half["samples"],median_kib=half["rss_kib_median"],
                     peak_bytes=paced.get("phys_footprint_peak_bytes_max"),phase_observations=phases,tick_ms=starts)
    c.eq("sampling_phase",phases,["warm","paced","paced"])
    c.eq("fixed_start_times",starts,[0,1000,2000])
    c.eq("time_weighted_boundary",[half["samples"],half["rss_kib_median"]],[2,90.0])
    c.eq("recorded_peak",paced["phys_footprint_peak_bytes_max"],103000.0)

def pairs(c):
    # The portable projection has the six original CSVs, the original time windows and equality-preserving host aliases.
    original = json.loads(c.data("pairs/original-sha256.json"))
    root = INPUT/"pairs"
    for p in sorted(root.rglob("*")):
        if p.is_file() and p.name!="original-sha256.json":
            c.data(p.relative_to(INPUT))
    base = c.work/"pairs"
    shutil.copytree(root,base)
    name = "s100000-r120"
    def read(p):
        return json.loads(p.read_bytes())
    jobs = []
    for n in (1,2,3):
        key = f"{name}-rss-run{n}"
        jobs.append(N(kind="rss-steady",dataset=name,concurrency=32,number=n,key=key,result_file=lambda n:n+".json"))
    fs = N(read=read,sha=lambda p:sha(p.read_bytes()),need=require)
    gate = original_module(c.get(G2))
    medians = defs(c.get(B+"medians.py"),"loadgen verified_split run_valid",{"g2_acceptance":gate})
    runner = N(fs=fs, g2_acceptance=gate, medians=medians, plan=N(select=lambda *args,**kwargs:jobs,SYSTEMS=("hourwing","vm")),
               accepted=lambda evidence,job:evidence/job.key)
    expected = {}
    for system in ("hourwing","vm"):
        arm_medians = []
        for job in jobs:
            arm_name = system+"-"+job.key
            raw = base/job.key/arm_name/"raw/archive"/arm_name
            window = read(raw/"rss-window.json")
            with (raw/"memory.csv").open() as stream:
                rows = [int(r["rss_kib"]) for r in csv.DictReader(stream) if r["phase"] in ("paced","client")
                        and window["last_half_from_unix_ms"]<=int(r["unix_ms"])<=window["to_unix_ms"]]
            arm_medians.append(statistics.median(rows))
        expected[system] = arm_medians
    if c.variant:
        arm = "hourwing-"+jobs[0].key
        p = base/jobs[0].key/arm/"raw/archive"/arm/"memory.csv"
        before = p.read_bytes()
        with p.open() as stream:
            reader = csv.DictReader(stream)
            header, values = reader.fieldnames,list(reader)
        with p.open("w",newline="") as stream:
            writer = csv.DictWriter(stream,fieldnames=header,lineterminator="\n")
            writer.writeheader()
            for r in values:
                if r["phase"] in ("paced","client"):
                    r["rss_kib"] = str(int(r["rss_kib"])+1)
                writer.writerow(r)
        c.overlay.append({"before_sha256":sha(before),"after_sha256":sha(p.read_bytes())})
    paired = defs(c.main(),"read_arm dataset_result")
    try:
        got = paired.dataset_result(runner,base,name,read(base/"binding.json"))
    except ValueError as e:
        if "CSV and recorded window differ" not in str(e):
            raise
        c.eq("native_csv_matches_recorded_window","CSV and recorded window differ","verified")
    c.eq("native_csv_matches_recorded_window","verified","verified")
    actual = {s:[r["median_rss_kib"] for r in arm["rounds"]] for s,arm in got["systems"].items()}
    c.eq("independent_csv_medians",actual,expected)
    pair = {s:v["median_bytes_per_series"] for s,v in got["systems"].items()}
    c.eq("three_round_medians",pair,{s:statistics.median(v)*1024/100000 for s,v in expected.items()})
    c.metrics.update(arms=6,series_per_arm=100000,archived_files_pinned=len(original),median_kib=actual,
                     median_bytes_per_series=pair,window_samples={s:[r["window_samples"] for r in v["rounds"]] for s,v in got["systems"].items()})

