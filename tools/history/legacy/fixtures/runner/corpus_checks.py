import base64
import collections
import copy
from decimal import Decimal, localcontext
import gzip
import json
from pathlib import Path
import re
import tempfile
from unittest.mock import patch
from common import INPUT, P, N, canonical, defs, inorder, original_module, rejected, require, sha

def ci(c):
    workflow = c.main()
    pins = {kind:digest for digest,kind in re.findall(r"echo '([0-9a-f]{64})  \.cache/(promql/corpus\.jsonl\.gz|tla2tools\.jar)' \| sha256sum -c -",workflow)}
    require(len(pins)==2,"unresolved workflow asset pins")
    comp = original_module(c.get(P+"compatibility.py"))
    data = c.data("corpus.jsonl.gz")
    metrics = json.loads(c.data("assets.json"))
    observed_jar = metrics["local_jar"]
    c.metrics.update(local_jar_bytes=observed_jar["bytes"],local_jar_sha256=observed_jar["sha256"],
                     workflow_jar_sha256=pins["tla2tools.jar"],local_jar_matches=observed_jar["sha256"]==pins["tla2tools.jar"])
    src = INPUT / "corpus.jsonl.gz"
    if c.variant=="gzip":
        other = bytearray(data)
        other[4] ^= 1
        src = c.work/"header-changed.gz"
        src.write_bytes(other)
    actual = sha(src.read_bytes())
    c.metrics.update(gzip_bytes=len(data),gzip_sha256=actual)
    c.eq("ci_compressed_sha256",actual,pins["promql/corpus.jsonl.gz"])
    if c.variant=="semantic":
        records = [json.loads(x) for x in gzip.decompress(data).splitlines()]
        sample = next(r for r in records if r["op"]=="case")
        sample["expr"] += " "
        src = c.work/"different-oracle.gz"
        with gzip.open(src,"wb") as f:
            for row in records:
                f.write(canonical(row))
        changed = comp.semantic_digest(records)
        refused = rejected(lambda:comp.corpus_records(src),"pinned normalized SHA-256")
        require(refused,"historical corpus reader accepted the changed semantic digest")
        c.metrics["modified_semantic_sha256"] = changed
        c.eq("ci_semantic_sha256",changed,comp.CORRECTED_SHA256)
    rows,provenance = comp.corpus_records(src)
    c.eq("ci_semantic_sha256",provenance["corpus_semantic_sha256"],comp.CORRECTED_SHA256)
    counts = collections.Counter(r["op"] for r in rows)
    c.metrics.update(loads=counts["load"],cases=counts["case"],checks=rows[-1]["checks"])
    replay = defs(c.get(P+"replay.py"),"stability_counts verified_audit GROUP_COVERAGE",
                  {**vars(comp),"collections":collections})
    suite = defs(c.test(),"FeatureGroupReplayTests",{"TemporaryDirectory":tempfile.TemporaryDirectory,"replay":replay,"patch":patch})
    test = suite.FeatureGroupReplayTests("test_frozen_corrected_gzip_is_accepted_only_as_the_same_historical_corpus")
    try:
        test.setUp()
        c.unit(test,"test_frozen_corrected_gzip_is_accepted_only_as_the_same_historical_corpus")
    finally:
        test.doCleanups()

def bounds(c):
    go = c.main()
    wire = defs(c.get(P+"native_histogram_wire.py"),"take_varint fields unsnappy")
    if c.variant:
        go = c.edit(go,"useV2 := startTimestamps != 0 || custom != 0","useV2 := startTimestamps != 0")
    # Only this restricted Go selector is evaluated. Marshal wiring is checked at its call sites.
    selector, = re.findall(r"(?m)^\s*useV2 := ([^\n]+)",go)
    clauses = selector.strip().split(" || ")
    require(set(clauses)<= {"startTimestamps != 0","custom != 0"}, "unknown Go selector")
    inorder(go,"if s.ST != 0","startTimestamps++","UsesCustomBuckets()", "custom++","useV2 :=",
            "if useV2", "writev2.FromFloatHistogram", "v2.Timeseries = append",
            "if useV2", "data, err = v2.Marshal()", "data, err = v1.Marshal()")
    def subfields(data,tag):
        return [value for f,k,value in wire.fields(data) if f==tag and k==2]
    def ints(data,tag):
        return [value for f,k,value in wire.fields(data) if f==tag and k==0]
    rows = [json.loads(s) for s in gzip.decompress(c.data("corpus.jsonl.gz")).splitlines()]
    loads = [r for r in rows if r["op"]=="load"]
    packets = samples = bounds_fields = starts = different = 0
    for r in loads:
        custom = start = 0
        if r["v2"]:
            body = wire.unsnappy(base64.b64decode(r["body"],validate=True))
            ts = subfields(body,5)
            require(bool(ts),"archived RW2 packet lacks standard timeseries field")
            for series in ts:
                start += sum(any(ints(sample,3)) for sample in subfields(series,2))
                for hist in subfields(series,3):
                    start += int(any(ints(hist,17)))
                    if ints(hist,4)==[105]:  # protobuf sint32(-53), the custom-buckets schema.
                        custom += 1
                        for values in subfields(hist,16):
                            require(len(values)%8==0,"packed custom bounds have partial fixed64")
                            bounds_fields += len(values)//8
        require((custom,start)==(r["custom_histograms"],r["start_timestamps"]),"packet and corpus counts disagree")
        packets += int(custom>0)
        samples += custom
        starts += int(start>0)
        counts = {"startTimestamps != 0":start,"custom != 0":custom}
        different += int(any(counts[q] for q in clauses)!=r["v2"])
    c.metrics.update(loads=len(loads),stored_rw2=sum(r["v2"] for r in loads),custom_loads=packets,
                     decoded_custom_histograms=samples,decoded_custom_bound_values=bounds_fields,
                     start_timestamp_loads=starts,version_mismatches=different)
    c.eq("selector_matches_archived_packets",different,0)
    c.eq("historical_custom_scope",[packets,samples,starts],[62,524,13])

def rounding(c):
    src = c.main()
    if c.variant=="tolerance":
        src = c.edit(src,"rel_tol=1e-14","rel_tol=1e-3")
    comp = original_module(c.get(P+"compatibility.py"))
    hist = json.loads(c.get(P+"export_rounding.json"))
    roundfile = c.work/"rounding.json"
    roundfile.write_bytes(canonical(hist))
    export = defs(src,"result_numbers pin_rounding write_canonical_corpus POSITIVE_DECIMAL",
                  {"gzip":gzip,"case_key":comp.case_key,"normalize_case":comp.normalize_case,"ROUNDING_DATA":roundfile})
    rows = [json.loads(line) for line in gzip.decompress(c.data("corpus.jsonl.gz")).splitlines()]
    index = {comp.case_key(r):r for r in rows if r["op"]=="case"}
    slots,drifted = 0,0
    for ref in hist:
        record = index[comp.case_key(ref)]
        comp.normalize_case(record)
        slots += sum(map(len,ref["checks"]))
        # One finite decimal in each real directive moves within the recorded tolerance.
        k,v = next(export.result_numbers(record["checks"][0]))
        with localcontext() as dc:
            dc.prec=320
            k[v]=format(Decimal(k[v])*Decimal("1.0000000000000002"),"f")
        drifted += 1
    sample = index[comp.case_key(hist[0])]
    far = copy.deepcopy(sample)
    k,v = next(export.result_numbers(far["checks"][0]))
    k[v]=format(Decimal(k[v])*Decimal("1.0000001"),"f")
    dropped = rejected(lambda:export.pin_rounding(far,hist[0]),"sample value changed")
    c.metrics.update(directives=len(hist),numeric_slots=slots,near_values=drifted,out_of_tolerance_rejected=int(dropped))
    c.eq("out_of_tolerance_is_rejected",dropped,True)
    if c.variant=="coordinate":
        # The rounding helper only rewrites numeric slots. A changed time must fail the final corpus digest.
        point, = [row["value"] for ck in sample["checks"] for row in ck["result"] if "value" in row][:1]
        point[0] += 1
    fresh = c.work/"fresh.gz"
    with gzip.open(fresh,"wb",compresslevel=1) as f:
        for row in rows:
            f.write(canonical(row))
    output = c.work/"canonical.gz"
    export.write_canonical_corpus(fresh, output)
    with gzip.open(output,"rb") as f:
        digest = comp.semantic_digest(json.loads(line) for line in f)
    c.metrics["restored_semantic_sha256"] = digest
    if c.variant=="coordinate":
        require(rejected(lambda:comp.corpus_records(output),"pinned normalized SHA-256"),"changed coordinates were admitted")
    c.eq("coordinates_and_values_match_corpus",digest,comp.CORRECTED_SHA256)
    suite = defs(c.test(),"RoundingTest",{"pin_rounding":export.pin_rounding}).RoundingTest()
    c.unit(suite,"test_restores_amounts_and_preserves_coordinates",
           "test_rejects_values_beyond_rounding_or_with_invalid_encoding",
           "test_rejects_changed_directive_or_sample_count")

