import copy
import contextlib
import io
import json
import struct
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import stat
from common import COLD, O, N, defs, original_module, rejected, sha

def rotation(c):
    src = c.main()
    if c.variant:
        src = c.edit(src,'result["passed"] = check["passed"]',
                    'result["passed"] = check["passed"] and result["layout"]["status"] == "matched"')
    oracle = defs(c.get(O+"reconcile.py"), "PER_TICK sample_index compare")
    oracle.normalize = original_module(c.get(O+"normalize_export.py")).normalize
    cut = defs(c.get("tools/powerloss/service.py"),"reconcile_cut",{"oracle":oracle}).reconcile_cut
    cold = defs(src,"HEADER_SIZE COUNT POINT layout point_summary read_points",{"oracle":oracle})
    rows = [json.loads(l) for l in c.get(O+"frozen/churn.ndjson").splitlines()]
    confirmed = cold.COUNT * oracle.PER_TICK
    def record(actual, raw=None):
        if raw is None:
            raw = "".join(json.dumps({
            "metric":r["labels"], "timestamps":[r["timestamp_ms"]],
            "values":[struct.unpack(">d", bytes.fromhex(r["value_bits"]))[0]]})+"\n" for r in actual).encode()
        (c.work/"export.body").write_bytes(raw)
        def check(_scratch, point, _name):
            observed = oracle.normalize((c.work/"export.body").read_bytes())
            diff = cut(rows, observed, point["ack_count"], point["issued"])
            return {**diff,"passed":not any(diff.values()),"export":"export.body"}
        return N(rows=rows, out=c.work, check=check)
    def layout(sequence):
        wal = f"{sequence:016x}.wal"
        members = {"store/MANIFEST":{"sha256":sha(b"fixture-manifest")},"store/wal/"+wal:{"bytes":32}}
        header = struct.pack("<8sQQ8x",b"CDBWAL01",sequence,1)
        expected = {"manifest_sha256":sha(b"fixture-manifest"),"segments":{
            "0000000000000001.wal":{"bytes":32,"sequence":1,"first_lsn":1}}}
        return cold.layout(members,{"store/wal/"+wal:header},expected)
    def observe(sequence, actual):
        result = {"layout":layout(sequence)}
        cold.read_points(record(actual),c.work,result)
        return result
    full = rows[:confirmed]
    bind = json.loads(c.data("cold/binding.json"))
    raw = c.data("cold/export.body")
    ack_bytes = c.data("cold/acks.ndjson")
    c.eq("archived_input_sha256",[sha(raw),sha(ack_bytes)],[bind["export_sha256"],bind["acks_sha256"]])
    events = [json.loads(line) for line in ack_bytes.splitlines()]
    acked = [e for e in events if e["event"]=="acked"]
    prepared = [e for e in events if e["event"]=="prepared"]
    c.eq("archived_batch_binding",[(e["batch"],e["samples"],e["sha256"]) for e in acked],
         [(e["batch"],e["samples"],e["sha256"]) for e in prepared[:-1]])
    c.eq("archived_cut",[len(acked),sum(e["samples"] for e in acked),len(prepared)],[5,40,6])
    archived = {"layout":bind["archive_layout"]}
    cold.read_points(record(None,raw),c.work,archived)
    c.eq("sealed_replay_counts",archived["point_recovery"],bind["archive_counts"])
    rotated = observe(2,full)
    same = observe(1,full)
    altered = copy.deepcopy(full)
    bits = int(altered[-1]["value_bits"],16)^1
    altered[-1]["value_bits"] = f"{bits:016x}"
    wrong = observe(1,altered)
    short = observe(2,full[:-1])
    counts = [r["point_recovery"]["confirmed_points_matching_exact_value_bits"] for r in (same,rotated,wrong,short)]
    c.metrics.update(confirmed=confirmed,matched_bits=counts,rotated_layout=rotated["layout"]["status"],
                     archived_confirmed=archived["point_recovery"]["confirmed_points_matching_exact_value_bits"],
                     archived_unconfirmed=archived["point_recovery"]["unconfirmed_points_matching_exact_value_bits"],
                     archived_verdict=archived["passed"],
                     wrong_bits=wrong["check"]["wrong_bits"],short_missing=short["check"]["missing"])
    c.eq("per_point_counts",counts,[40,40,39,39])
    c.eq("legal_rotation_is_visible",rotated["layout"]["differences"],["wal_segment_names"])
    c.eq("ledger_decides_pass",[r["passed"] for r in (same,rotated,wrong,short)],[True,True,False,False])
    c.eq("archived_rotated_points_admitted",archived["passed"],True)

def preserve(c):
    src = c.main()
    if c.variant=="digest":
        src = c.edit(src,' and seal["archive_sha256"] == digest(archive)','')
    oracle = defs(c.get(O+"reconcile.py"),"sync sync_dir save line")
    cold = defs(src, "HEADER_SIZE MAX_MEMBERS MAX_STORE_BYTES MAX_ARCHIVE_BYTES ARCHIVE RECEIPT PART "
                "need safe_name signature inventory pinned_file digest preserve inspect layout",
                {"oracle":oracle,"tarfile":tarfile,"stat":stat})
    store = c.work / "source/store"
    (store/"wal").mkdir(parents=True)
    (store/"data").mkdir()
    (store/"MANIFEST").write_bytes(b"manifest")
    (store/"wal/0000000000000001.wal").write_bytes(b"invalid header")
    early_evidence = c.work/"precheck-evidence"
    early_evidence.mkdir()
    src_witness = c.data("cold/witness_cold.txt").decode()
    binding = json.loads(c.data("cold/binding.json"))
    if c.variant=="ordering":
        src_witness = c.edit(src_witness,"        snapshot = hard_cold.preserve(",
                             "        hard_cold.layout({}, {}, expected_layout)\n        snapshot = hard_cold.preserve(")
    events = []
    def recorded(name,fn):
        def call(*a,**kw):
            events.append(name)
            return fn(*a,**kw)
        return call
    def fail_layout(*args):
        raise ValueError("fixed layout stop")
    def unexpected(*args):
        events.append("open")
        raise AssertionError("unexpected Store open")
    args = N(ledger_dir=early_evidence,armed_sha256="a"*64,guest_boot_id="after",deadline_epoch=1,
             scratch=store.parent,binary=None)
    witness = defs(src_witness,"cold",{"COUNT":5,"need":cold.need,"time":N(time=lambda:0),
        "oracle":N(save=oracle.save,line=oracle.line,PER_TICK=8),
        "hard_cold":N(preserve=recorded("preserve",cold.preserve),inspect=recorded("inspect",cold.inspect),
                      layout=recorded("layout",fail_layout)),
        "read_arm":lambda *a:({"boot_id":"before","deadline_epoch":1},{}),
        "comparator":unexpected,"read_points":unexpected,"dm":N(save=lambda p,r:p.write_bytes(oracle.line(r)))})
    with patch("time.time",return_value=0), contextlib.redirect_stdout(io.StringIO()):
        exit_code = witness.cold(args,{})
    stopped = json.loads((early_evidence/"hard-result.json").read_bytes())
    has_seal = (early_evidence/cold.ARCHIVE).is_file() and (early_evidence/cold.RECEIPT).is_file()
    c.metrics.update(precheck_exit=exit_code,precheck_order=events,seal_at_precheck=int(has_seal),
                     witness_original_sha256=binding["witness_sha256"])
    c.eq("injected_layout_stopped_witness",[exit_code,stopped["error"],events.count("open")],[1,"fixed layout stop",0])
    c.eq("archive_published_before_failed_layout",has_seal,True)
    c.eq("witness_order",events,["preserve","inspect","layout"])
    evidence = c.work/"evidence"
    evidence.mkdir()
    restored = c.work/"restored"
    restored.mkdir()
    # Deterministic compression metadata makes the full receipt reproducible.
    with patch("time.time",return_value=0):
        pin = cold.preserve(store,evidence,"a"*64,"cold")
    saved,members,heads = cold.inspect(evidence,"a"*64,"cold",restore=restored)
    c.eq("archive_round_trip",saved,pin)
    for name in ["MANIFEST","wal/0000000000000001.wal"]:
        c.eq("restored_sha_"+Path(name).name,sha((restored/"store"/name).read_bytes()),sha((store/name).read_bytes()))
    c.eq("empty_directory_restored",(restored/"store/data").is_dir(),True)
    c.eq("layout_after_seal",cold.layout(members,heads,{})["status"],"unreadable")
    p = evidence/cold.ARCHIVE
    clean = p.read_bytes()
    altered = bytearray(clean)
    altered[4] ^= 1  # Gzip mtime only. Members, size and decompressed bytes stay identical.
    p.write_bytes(altered)
    caught = rejected(lambda:cold.inspect(evidence,"a"*64,"cold"),"archive/receipt binding differs")
    p.write_bytes(clean)
    c.metrics.update(members=len(members),files=sum(m["kind"]=="file" for m in members.values()),archive_bytes=len(clean),archive_sha256=sha(clean),
                     modified_sha256=sha(altered),same_size_change_rejected=int(caught))
    c.eq("sealed_digest_rejects_same_size_change",caught,True)
    c.eq("rechecked_archive",cold.inspect(evidence,"a"*64,"cold")[0],pin)
    # Original, portable unit test runs against the same selected implementation.
    tests = defs(c.test(),"hashes SnapshotChecks",{"tempfile":tempfile,"replay":cold})
    c.unit(tests.SnapshotChecks(),"test_round_trip_empty_directory_bad_header_and_changed_archive")

