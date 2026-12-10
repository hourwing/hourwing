"""Read archived native and lifecycle evidence. Optional raw streams are caller-supplied."""
import csv
import json
import re
from pathlib import Path
from zipfile import ZipFile

from fixtures.materialize import json_bytes, need, sha

ROOT = Path(__file__).resolve().parents[1]


def observed(stdout,stderr,exit_code,key,phase):
    log=stdout+stderr
    def numbers(tag):
        return [list(map(int,v)) for v in re.findall(tag+rb" (\d+) (\d+) (\d+)",log)]
    seen=numbers(b"P1OBS")
    rejects=numbers(b"P1REJECT")
    red=phase=="negative"
    need(len(seen)==1,"missing unique positive observation for "+key)
    actual,base,wanted=seen[0]
    need(actual==base and wanted==base+int(red),"strict observer values differ for "+key)
    if red:
        need(exit_code==101 and rejects and rejects[0]==seen[0] and all(a==b and c==b+1 for a,b,c in rejects)
             and ("P1_ASSERT_"+key).encode() in log and b"test result: FAILED. 0 passed; 1 failed;" in log,
             "unexpected negative failure for "+key)
    else:
        need(exit_code==0 and not rejects and b"test result: ok. 1 passed; 0 failed;" in log,
             "positive test did not pass for "+key)
    return {"exit":exit_code,"observed":seen[0],"rejection_count":len(rejects),
            "stdout_sha256":sha(stdout),"stderr_sha256":sha(stderr)}


def read(path):
    return json.loads(path.read_bytes())


def check_process(root, record, spec):
    outputs={}
    for entry in record["real_processes"]:
        step=entry["step"]
        out=(root/(step+".stdout")).read_bytes();err=(root/(step+".stderr")).read_bytes()
        summary=read(root/(step+".json"))
        need(entry=={"step":step,**summary} and sha(out)==summary["stdout_sha256"] and sha(err)==summary["stderr_sha256"],
             "process output binding differs")
        outputs[step]=(entry["exit"],out,err)
    if spec["binary_role"].endswith("libtest"):
        method=spec["positive"].encode()
        need(outputs["list"][1].splitlines().count(method+b": test")==1,"test binary list differs")
        code,out,_=outputs["exact-test"]
        count=len(re.findall(rb"(?m)^test "+re.escape(method)+rb" \.\.\. ok\r?$",out))
        return {"process_exit":code,"exact_passes":count}
    help_exit,_,help_text=outputs["help"]
    if "inspect-first" not in outputs:
        return {"help_exit":help_exit,"init_exit":outputs["initialize"][0],
                "usage_observed":all(k in help_text for k in (b"--init-shards",b"--inspect-shard-store"))}
    snapshots=[]
    for step in ("inspect-first","inspect-second"):
        code,out,_=outputs[step]
        need(code==0,"inspection exit differs")
        item=json.loads(out)
        snapshots.append([item["shard"],item["role"],len(item["receipts"]),len(item["points"])])
    return {"init_exit":outputs["initialize"][0],"successful_inspections":len(snapshots),
            "same_empty_store":snapshots[0]==snapshots[1]==[0,"primary",0,0]}


def checker_phases(key, observation, spec):
    expected = spec["live_expected"]
    actual_red, expected_red = observation.copy(), expected.copy()
    delta = spec["live_control"]
    target = expected_red if delta["kind"] == "tighten" else actual_red
    target[delta["field"]] = delta["value"]
    assertion = key + ".normal_lifecycle"
    green = dict(assertion=assertion, actual=observation, expected=expected, exit=0)
    red = dict(assertion=assertion, actual=actual_red, expected=expected_red, exit=1)
    need(observation == expected and actual_red != expected_red, "record control did not distinguish the phases")
    return {"clean": green, "negative": red, "restored": green}


def verify(native_raw=None, lifecycle_raw=None):
    plan = read(ROOT / "lifecycle/plan.json")
    build = read(ROOT / "native/build.json")
    history = read(ROOT / "lifecycle/preparation.json")
    need(history["plan_sha256"] == sha((ROOT / "lifecycle/plan.json").read_bytes())
         and history["source_log_sha256"] == plan["original_log_sha256"] and history["original_log_opened"],
         "archived named test receipt differs")
    with (ROOT/"native/results.tsv").open(encoding="utf-8",newline="") as stream:
        rows=list(csv.DictReader(stream,delimiter="\t"))
    need(len(rows)==len({r["ledger_row"] for r in rows})==18,"native evidence roster differs")
    steps=processes=0
    with ZipFile(ROOT/"native/first-attempts.zip") as first:
        need(len(first.namelist())==len(set(first.namelist()))==42,"original phase roster differs")
        for row in rows:
            key=row["case"]
            raw=(ROOT/row["original_receipt"]).read_bytes()
            need(sha(raw)==row["original_sha256"],"original native or lifecycle receipt differs")
            record=json.loads(raw)
            if key in plan["cases"]:
                spec=plan["cases"][key]
                need(record["binary_sha256"]==build["lifecycle_binaries"][spec["binary_role"]] and
                     record["plan_sha256"]==sha((ROOT/"lifecycle/plan.json").read_bytes()),"process identity differs")
                values=check_process(lifecycle_raw/key,record,spec) if lifecycle_raw else record["observed"]
                need(values==record["observed"] and json_bytes(values)==json_bytes(spec["live_expected"]),"real process observation differs")
                need(history["cases"][key]["archived_test"] == spec["archived_name"]
                     and record["supplied_build_ref"] == build["ref"]
                     and row["real_process_exits"] == "/".join(str(e["exit"]) for e in record["real_processes"])
                     and json.loads(row["real_observation"]) == values, "lifecycle table differs")
                controls=checker_phases(key,values,spec)
                need(controls==record["receipt_checker_phases"],"process receipt control differs")
                processes+=len(record["real_processes"])
                continue
            repeat_bytes=(ROOT/row["independent_replay"]).read_bytes();repeat=json.loads(repeat_bytes)
            need(sha(repeat_bytes)==row["replay_sha256"] and repeat["original_receipt_sha256"]==sha(raw)
                 and record["binary_sha256"]==repeat["binary_sha256"]==build["targets"][row["target"]],"native binary or replay differs")
            need(record["row"] == repeat["row"] == int(row["ledger_row"])
                 and repeat["source"] == record["baseline_source"] and repeat["source_sha256"] == record["baseline_source_sha256"]
                 and row["real_process_exits"] == "0/101/0", "native source or table differs")
            for phase in ("clean","negative","restored"):
                source=first.read(key+"/"+phase+".json")
                need(sha(source)==record["attempt_sha256"][phase],"original phase bytes differ")
                saved=json.loads(source);old=record["phases"][phase];new=repeat["phases"][phase]
                need(all(saved[k]==v for k,v in old.items()) and old["matched"] and saved["test"]==record["test"],
                     "original phase observation differs")
                if native_raw:
                    r=native_raw/key;out=(r/(phase+".stdout")).read_bytes();err=(r/(phase+".stderr")).read_bytes()
                    code=int((r/(phase+".exit")).read_text())
                    need(observed(out,err,code,key,phase)==new==read(r/(phase+".json")),"native raw replay differs")
                a,b,c=new["observed"]
                need(new["exit"]==old["exit"]==(101 if phase=="negative" else 0) and new["observed"]==old["observed"]
                     and a==b==int(row["real_observation"]) and c==b+int(phase=="negative"),"native assertion differs")
                steps+=1
            need(repeat["phases"]["clean"]["observed"]==repeat["phases"]["restored"]["observed"],"native restoration differs")
    return {"native_rows":steps//3,"original_phase_records":steps,"independent_replay_phases":steps,
            "lifecycle_rows":len(plan["cases"]),"real_product_or_harness_invocations":processes,
            "native_raw_rehashed":bool(native_raw),"process_raw_rehashed":bool(lifecycle_raw)}
