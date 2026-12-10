#!/usr/bin/env python3
"""Run the local P1 fixture audit. Each phase is a new synchronous offline Python invocation."""
import sys
sys.dont_write_bytecode = True
if sys.version_info < (3, 10):
    raise SystemExit("The archived timebase check uses itertools.pairwise. Run with python3.11 -B run.py.")
import argparse
import csv
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import traceback

from common import Context, Failure, HERE, INPUT, canonical, sha
from suite import CASES, EXCLUDED, MIXED, SOURCE_PROPERTIES

def guard(root):
    def require_local(path):
        if isinstance(path,(str,bytes,os.PathLike)) and not Path(os.fsdecode(path)).resolve().is_relative_to(root):
            raise PermissionError("fixture write outside its phase directory")
    def audit(event,args):
        if event.startswith(("socket.","subprocess.","ctypes.","os.exec","os.spawn","os.posix_spawn")) or event in {
            "os.kill","os.killpg","os.system","os.fork","os.forkpty","os.startfile","os.chown",
            "resource.setrlimit","os.setuid","os.setgid"}:
            raise PermissionError("operation outside the offline fixture")
        if event=="open" and args[2] & (os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC|os.O_APPEND):
            require_local(args[0])
        elif event in {"os.mkdir","os.remove","os.rmdir","os.truncate","os.utime","os.chmod"}:
            require_local(args[0])
        elif event in {"os.rename","os.link","os.symlink"}:
            require_local(args[0])
            require_local(args[1])
    sys.addaudithook(audit)

def phase(case, variant, catalog):
    # All writes made by a historical function, including unittest/tempfile writes, stay inside this directory.
    with tempfile.TemporaryDirectory(prefix=".phase-",dir=HERE) as tmp:
        work = Path(tmp).resolve()
        tempfile.tempdir = tmp
        os.chdir(work)
        guard(work)
        c = Context(case,variant,work,catalog)
        try:
            CASES[case][0](c)
            record = {"status":"GREEN"}
            rc = 0
        except Failure as failure:
            record = {"status":"RED", **failure.detail}
            rc = 1
        except Exception as exc:
            # A setup error cannot qualify as a red control. Never expose raw exception arguments.
            stack = [{"file":Path(frame.filename).name,"line":frame.lineno,"fn":frame.name}
                     for frame in traceback.extract_tb(exc.__traceback__)[-4:]]
            record = {"status":"ERROR","error_class":type(exc).__name__,"stack":stack}
            rc = 2
        finally:
            c.close()
        record.update(metrics=c.metrics,checks=c.checks,inputs=c.inputs,overlay=c.overlay,
                      historical_unit_methods=c.unit_methods)
    print(json.dumps(record,ensure_ascii=False,sort_keys=True))
    return rc

def child(case,mode):
    cmd = [sys.executable,"-B",str(HERE/"run.py"),"--case",case,"--phase",mode]
    run = subprocess.run(cmd,cwd=HERE,capture_output=True)
    try:
        record = json.loads(run.stdout)
    except (ValueError,UnicodeError):
        record = {"status":"ERROR","error_class":"UnrecordedWorkerExit"}
    return {"mode":mode,"exit":run.returncode,**record}

def audit_one(case,catalog,code_digest):
    spec = catalog["cases"][case]
    base = {"row":spec["row"],"case":case,"id":spec["id"],"category":spec["category"],
            "original":{**catalog["files"][spec["source"]],"symbol":spec["symbol"]},
            "historical_test":{**catalog["files"][spec["test"]],"symbol":spec["test_symbol"]},
            "ledger_sha256":catalog["ledger_sha256"],"runner_sha256":code_digest}
    if case in EXCLUDED:
        return {**base,"status":"OUT_OF_SCOPE","method":"定位原 Rust 用例","boundary":EXCLUDED[case],"phases":[]}
    _,method,limit,controls = CASES[case]
    clean = child(case,"clean")
    phases = [clean]
    ok = clean["status"]=="GREEN" and clean["exit"]==0
    for variant,(key,note) in controls.items():
        red = child(case,variant)
        matched = red["status"]=="RED" and red["exit"]==1 and red.get("assertion")==key
        phases.append({**red,"expected_assertion":key,"control":note,"matched":matched})
        ok = ok and matched
    restored = child(case,"restore")
    comparable = ("metrics","checks","inputs","overlay","historical_unit_methods")
    identical = restored["status"]=="GREEN" and restored["exit"]==0 and all(
        clean.get(key)==restored.get(key) for key in comparable)
    ok = ok and identical
    phases.append({**restored,"equals_clean":identical})
    if case=="ci-input":
        status = "PARTIAL"
    elif case in SOURCE_PROPERTIES:
        status = "SOURCE_PROPERTY"
    elif case in MIXED:
        status = "MIXED"
    else:
        status = "DIRECT"
    if not ok:
        status = "UNVERIFIED"
    return {**base,"status":status,"method":method,"boundary":limit,"phases":phases}

def compact(obj):
    return json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(",",":"))

def write_all(records):
    target = HERE/"receipts"
    target.mkdir(exist_ok=True)
    buf = io.StringIO(newline="")
    table = csv.writer(buf,delimiter="\t",lineterminator="\n")
    table.writerow(["清单行","分类","ID","状态","证据类型","修复提交","历史实现及符号","原文件SHA256",
                    "用例提交","历史用例及符号","用例SHA256","clean退出","clean数值","预期断言与真实红",
                    "恢复退出","恢复数值","恢复全量逐字段等同clean","证明边界","回执","回执SHA256"])
    for record in sorted(records,key=lambda r:r["row"]):
        s,t = record["original"],record["historical_test"]
        filename = record["case"].replace(" ","-").lower()+".json"
        raw = (json.dumps(record,ensure_ascii=False,indent=2,sort_keys=True)+"\n").encode()
        (target/filename).write_bytes(raw)
        phases = record["phases"]
        clean = phases[0] if phases else {}
        restored = phases[-1] if phases else {}
        reds = [{k:phase.get(k) for k in ("mode","control","expected_assertion","assertion","expected","actual","exit","matched")}
                for phase in phases[1:-1]]
        table.writerow([record["row"],record["category"],record["id"],record["status"],record["method"],s["commit"],
                        s["path"]+"#"+s["symbol"],s["sha256"],t["commit"],t["path"]+"#"+t["symbol"],t["sha256"],
                        clean.get("exit","N/A"),compact(clean["metrics"]) if clean else "N/A",compact(reds) if reds else "N/A",
                        restored.get("exit","N/A"),compact(restored["metrics"]) if restored else "N/A",
                        restored.get("equals_clean","N/A"),record["boundary"],"receipts/"+filename,sha(raw)])
    (HERE/"results.tsv").write_bytes(buf.getvalue().encode())
    files = sorted([*HERE.glob("*.py"),*INPUT.rglob("*"),*target.glob("*.json"),HERE/"results.tsv"])
    if (HERE/"README.md").exists():
        files.append(HERE/"README.md")
    (HERE/"SHA256SUMS").write_text("".join(sha(p.read_bytes())+"  "+str(p.relative_to(HERE))+"\n" for p in files if p.is_file()))

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case",choices=sorted(set(CASES)|set(EXCLUDED)))
    parser.add_argument("--phase",help="clean, restore, or one of the case's listed negative controls (red exits 1)")
    parser.add_argument("--list",action="store_true")
    args = parser.parse_args()
    catalog = json.loads((INPUT/"origins.json").read_bytes())
    if set(catalog["cases"])!=set(CASES)|set(EXCLUDED):
        raise ValueError("suite and ledger scope disagree")
    if args.list:
        for name in catalog["cases"]:
            print(name," ".join(CASES[name][3]) if name in CASES else "OUT_OF_SCOPE")
        return 0
    if args.phase is not None:
        if args.case not in CASES or args.phase not in ("clean","restore",*CASES[args.case][3]):
            parser.error("select an executable case and one of its listed phases")
        return phase(args.case,None if args.phase in ("clean","restore") else args.phase,catalog)
    code_digest = sha(canonical({p.name:sha(p.read_bytes()) for p in sorted(HERE.glob("*.py"))}))
    records = []
    for case in ([args.case] if args.case else sorted(catalog["cases"],key=lambda k:catalog["cases"][k]["row"])):
        rec = audit_one(case,catalog,code_digest)
        records.append(rec)
        states = " ".join(f'{x["mode"]}={x["exit"]}' for x in rec["phases"])
        print(f'{rec["row"]}\t{case}\t{rec["status"]}\t{states}',flush=True)
        if rec["status"]=="UNVERIFIED":
            for p in rec["phases"]:
                if p["status"]=="ERROR" or p.get("matched") is False or (p["mode"] in ("clean","restore") and p["exit"]!=0):
                    print(" ",p["mode"],p.get("error_class") or p.get("assertion") or p["status"],p.get("stack",""),flush=True)
    if not args.case:
        write_all(records)
    return int(any(r["status"]=="UNVERIFIED" for r in records))

if __name__=="__main__":
    raise SystemExit(main())

