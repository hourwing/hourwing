"""Replay offline historical fixtures and active storage projections, or verify archived evidence."""
import argparse
import csv
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace

sys.dont_write_bytecode = True
from audit import PHASES, ROOT, audit, table
from fixtures import materialize
from fixtures.materialize import git_blob, json_bytes, need, sha
from storage.archives import load_inputs


def invoke(script, *args, cwd, exits=(0,)):
    env = {k:v for k,v in os.environ.items() if not k.startswith("GIT_")}
    env.update({"GIT_ALLOW_PROTOCOL":"","GIT_NO_LAZY_FETCH":"1","GIT_OPTIONAL_LOCKS":"0",
                "GIT_NO_REPLACE_OBJECTS":"1","GIT_CONFIG_GLOBAL":os.devnull,"GIT_CONFIG_NOSYSTEM":"1",
                "PYTHONDONTWRITEBYTECODE":"1","TMPDIR":str(cwd)})
    proc = subprocess.run([sys.executable,"-B",str(script),*map(str,args)], cwd=cwd, env=env, capture_output=True)
    need(proc.returncode in exits, script.name+" did not reach its expected exit")
    return proc


def checked_fixture(args, work):
    target = work / "fixtures"
    materialize.main(SimpleNamespace(repo=args.repo, corpus=args.corpus, archive=args.fixture_archive, out=target))
    invoke(target/"run.py", cwd=work)
    invoke(ROOT/"fixtures/verify.py", target, cwd=work)
    return target / "receipts"


def portable_storage(original, digest):
    keep = ("row","key","id","category","property","level","baseline","source","original_test","baseline_source",
            "baseline_test","ledger_sha256","runner_sha256","check_sha256","boundary","negative_control","phases",
            "projected_data_sha256")
    out = {k:original[k] for k in keep if k in original}
    out["original_receipt_sha256"] = digest
    out["archived_input_sha256"] = sorted(original["original_data_sha256"].values())
    if "historical_test_evidence" in original:
        old = original["historical_test_evidence"]
        out["historical_test_evidence"] = {"source_commit":old["source_commit"],"passed_names":old["passed_names"],
                                         "input_sha256":sorted(old["original_sha256"].values())}
    return json_bytes(out)


def storage_phases(args, row, original, dataset, work):
    # The fourth pin concerns the named regression and may be in a different file or commit.
    git_blob(args.repo, original["baseline_test"])
    phases = {}
    for phase in PHASES:
        run = invoke(ROOT/"storage/phase.py","--repo",args.repo,"--case",row["case"],"--phase",phase,
                     "--data",dataset,cwd=work,exits=(1,) if phase == "negative" else (0,))
        observation = json.loads(run.stdout)
        need(observation["exit"] == run.returncode and json_bytes(observation) == json_bytes(original["phases"][phase]),
             "storage observation differs for "+row["case"]+" "+phase)
        phases[phase] = observation
    need(phases["clean"] == phases["restored"] and phases["negative"]["assertion"] == phases["clean"]["assertion"]
         and phases["negative"]["expected"] == phases["clean"]["expected"]
         and phases["negative"]["actual"] != phases["negative"]["expected"], "storage negative control differs")
    return {"row":int(row["ledger_row"]),"case":row["case"],"level":row["level"],"source":original["source"],
            "original_receipt_sha256":row["original_receipt_sha256"],"phases":phases,
            "worker_sha256":sha((ROOT/"storage/phase.py").read_bytes()),"checks_sha256":sha((ROOT/"storage/checks.py").read_bytes()),
            "historical_checks_sha256":original["check_sha256"]}


def replay(args, archive_report):
    out = args.out.resolve()
    need(args.repo.is_dir() and out.parent.is_dir() and not args.out.is_symlink() and not out.exists(),
         "choose a local repository and a fresh output directory")
    need(not any(out.is_relative_to(path) for path in (args.repo, ROOT)), "output must be outside the repository and kit")
    pins = json.loads((ROOT / "fixtures/pins.json").read_bytes())
    data = load_inputs(json.loads((ROOT / "inputs/storage.json").read_bytes()), args.raw_map)
    rows = table("cases.tsv")
    counts = [0, 0, 0]
    with tempfile.TemporaryDirectory(dir=out.parent, prefix=".legacy-") as tmp:
        work = Path(tmp)
        dataset = work / "data.json"
        dataset.write_bytes(json_bytes(data))
        fixtures = checked_fixture(args, work)
        stage = work / "output"
        stage.mkdir()
        with (stage / "results.tsv").open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream, delimiter="\t", lineterminator="\n")
            writer.writerow(["ledger_row", "case", "mode", "reference", "reference_sha256", "new_receipt", "new_sha256", "new_exits"])
            for row in rows:
                key, family = row["case"], row["family"]
                content = (ROOT / row["receipt"]).read_bytes()
                reference = json.loads(content)
                prefix = [row["ledger_row"], key, row["shipping_mode"], row["receipt"], row["receipt_sha256"]]
                if family == "storage" and args.original_receipts:
                    raw = (args.original_receipts / (key + ".json")).read_bytes()
                    digest = sha(raw)
                    need(digest == row["original_receipt_sha256"], "private original storage receipt SHA differs")
                    projected = portable_storage(json.loads(raw), digest) if row["receipt_format"] == "field-projection" else raw
                    need(projected == content, "storage reference differs from its original")
                if row["shipping_mode"] == "archive-only":
                    writer.writerow(prefix + ["", "", ""])
                    continue
                if family == "fixtures":
                    raw = (fixtures / (key + ".json")).read_bytes()
                    record = json.loads(raw)
                    need(json_bytes({**record, "runner_sha256": pins["original_runner_sha256"]}) == content,
                         "fixture differs from the original")
                    phases = record["phases"]
                elif family == "storage":
                    if key in data:
                        digest = sha(json.dumps(data[key], sort_keys=True, separators=(",", ":")).encode())
                        need(digest == reference["projected_data_sha256"], "storage projection differs")
                    record = storage_phases(args, row, reference, dataset, work)
                    raw = json_bytes(record)
                    phases = [record["phases"][p] for p in PHASES]
                else:
                    run = invoke(ROOT / "jar/check_jar.py", "--repo", args.repo, "--jar", args.jar, "--work-dir", work, cwd=work)
                    raw = run.stdout
                    record = json.loads(raw)
                    need(record["checker"] in (["sha256sum", "-c", "-"], ["shasum", "-a", "256", "-c", "-"])
                         and {**record, "checker": reference["checker"]} == reference, "JAR replay differs")
                    phases = [record["phases"][p] for p in PHASES]
                codes = [phase["exit"] for phase in phases]
                need(codes[0] == codes[-1] == 0 and codes[1:-1] and all(n == 1 for n in codes[1:-1]),
                     "unexpected replay exits")
                relative = Path("receipts") / family / (key + ".json")
                target = stage / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(raw)
                counts[0] += 1
                counts[1] += len(codes) - 2
                counts[2] += 1
                writer.writerow(prefix + [relative.as_posix(), sha(raw), "/".join(map(str, codes))])
        summary = {"mode": "offline-replay", "executed_phases": counts, "frozen_receipts_verified": len(archive_report["frozen_archive_only"]),
                   "active_archives_reextracted": bool(args.raw_map), "private_storage_originals_verified": 24 if args.original_receipts else 0,
                   "result_table_sha256": sha((stage / "results.tsv").read_bytes())}
        (stage / "summary.json").write_bytes(json_bytes(summary))
        paths = sorted(p for p in stage.rglob("*") if p.is_file())
        (stage / "SHA256SUMS").write_text("".join(sha(p.read_bytes()) + "  " + p.relative_to(stage).as_posix() + "\n" for p in paths))
        stage.rename(out)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify", action="store_true", help="check installed files and archived evidence")
    parser.add_argument("--repo", type=Path, default=Path.cwd(), help="local repository containing historical commits")
    for name in ("corpus", "jar", "out", "raw-map", "original-receipts", "native-raw", "lifecycle-raw"):
        parser.add_argument("--" + name, type=Path)
    parser.add_argument("--fixture-archive", type=Path, default=ROOT / "inputs/fixture-projections.zip")
    args = parser.parse_args()
    if not args.verify and not all((args.corpus, args.jar, args.out)):
        parser.error("choose --verify or supply --corpus, --jar and --out")
    for name, value in vars(args).items():
        if isinstance(value, Path) and name != "out":
            setattr(args, name, value.resolve())
    report = audit(args.native_raw, args.lifecycle_raw)
    if not args.verify:
        report = replay(args, report)
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (KeyError, OSError, ValueError) as exc:
        print("Verification failed. " + (str(exc) if isinstance(exc, ValueError) else type(exc).__name__), file=sys.stderr)
        raise SystemExit(1)
