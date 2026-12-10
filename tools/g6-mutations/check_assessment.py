"""Regression checks against real full-02 receipts. Hypothetical edits exist only in memory."""
import argparse
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

import assessment as a

READ, PAYLOAD = a.read, a.payload


class Fixture:
    def __init__(self, root, cid):
        self.root, self.cid = root, cid
        self.docs, self.bytes = {}, {}
        self.summary = READ(root/"run.json")
        self.summary.update(case_ids=[cid], states={cid:self.summary["states"][cid]},
                            status="observations_ready_for_review")
        self.docs["rematch.json"] = {cid:READ(root/"rematch.json")[cid]}

    def doc(self, name):
        if name not in self.docs:
            self.docs[name] = READ(self.root/name)
        return self.docs[name]

    def original(self, target):
        return self.doc(f"historical/{self.cid}/{target}.json")

    def change_raw(self, fn):
        name = f"historical/{self.cid}/{a.MATRIX}.raw.json"
        d = READ(self.root/name)
        fn(d)
        raw = json.dumps(d).encode()
        self.bytes[name] = raw
        self.original(a.MATRIX)["matrix"].update(bytes=len(raw), sha256=a.sha(raw))
        return raw

    def score(self):
        def read(path, limit=64 << 10):
            name = path.relative_to(self.root).as_posix()
            return self.docs[name] if name in self.docs else READ(path, limit)
        def payload(path, limit):
            name = path.relative_to(self.root).as_posix()
            if name in self.bytes:
                return self.bytes[name]
            return PAYLOAD(path, limit)
        with patch.object(a, "read", read), patch.object(a, "payload", payload):
            return a.assess(self.root, self.summary)


class Checks(unittest.TestCase):
    def assert_score(self, f, code, reason=None):
        result = f.score()
        self.assertEqual(result["exit_code"], code, result)
        if reason:
            self.assertIn(reason, str(result["errors"] + result["cases"][f.cid]["errors"]))
        return result["cases"][f.cid]

    def test_completed_counterexamples(self):
        for cid, count in (("M01",3), ("M04",7), ("M06",5)):
            with self.subTest(cid=cid):
                f = Fixture(self.root, cid)
                names = sorted(s+"::"+n for s in a.TARGETS for n in f.original(s)["other_failed_tests"])
                item = self.assert_score(f, 0)
                self.assertEqual((item["historical"], item["additional_failure_count"], item["additional_failures"]),
                                 (a.MIXED, count, names))

    def test_missing_designated_matrix_red_even_with_fixed_and_extra_red(self):
        f = Fixture(self.root,"M01")
        old = f.original(a.MATRIX)
        clean = f.doc("historical/clean-64/"+a.MATRIX+".json")
        old.update(clean, build_confirmed=True)
        f.bytes["historical/M01/"+a.MATRIX+".raw.json"] = PAYLOAD(self.root/("historical/clean-64/"+a.MATRIX+".raw.json"),a.RAW_LIMIT)
        f.original("stage")["original_targets"][a.MATRIX] = "green"
        # reference_observed still says true. All three supplementary replays still hit.
        item = self.assert_score(f,1,"designated historical detector")
        self.assertEqual(item["additional_failure_count"],3)

    def test_only_a_different_named_raft_test_failed(self):
        f = Fixture(self.root,"M02")
        r = f.original(a.RAFT)
        wanted = a.DIRECT["M02"][0]
        other = next(n for n,v in r["results"].items() if v=="ok")
        r["results"].update({wanted:"ok",other:"FAILED"})
        r.update(expected_assertions=[], safe_excerpts={}, other_failed_tests=[other], panic_lines={other:1})
        item = self.assert_score(f,1,"designated historical detector")
        self.assertEqual(item["additional_failures"],[a.RAFT+"::"+other])

    def test_right_test_wrong_assertion_body(self):
        f = Fixture(self.root,"M02")
        f.original(a.RAFT)["safe_excerpts"][a.DIRECT["M02"][0]] = "fixture failed at setup"
        self.assert_score(f,1,"unknown designated Raft assertion")

    def test_missing_exact_red_or_wrong_location(self):
        for field, value in (("outcome","green"), ("panic_at_expected_assertion",False),
                             ("ran_one",False), ("matched_excerpt","different panic")):
            with self.subTest(field=field):
                f = Fixture(self.root,"M01")
                f.doc("M01.json")["mutation"][field] = value
                self.assert_score(f,1)

    def test_unknown_seed_among_recognized_ones(self):
        f = Fixture(self.root,"M01")
        def unknown(d):
            d["failures"][-1]["failure"] = "invariant violation at step 1 (write): unexpected fixture assertion"
        raw = f.change_raw(unknown)
        m = f.original(a.MATRIX)["matrix"]
        m.update(a.inspect_matrix(raw,0,64,False,"M01"))
        self.assertGreater(m["matched_count"],0)
        self.assertEqual(m["other_seed_failures"],1)
        self.assert_score(f,1,"unknown matrix failure")

    def test_wrong_fixed_assertion_is_independent(self):
        f = Fixture(self.root,"M01")
        r = f.original("seed-144")
        r.update(expected_assertions=[], safe_excerpts={}, other_failed_tests=[a.RANDOM])
        self.assert_score(f,1,"unknown random-matrix assertion")

    def test_target_errors_cannot_hide_behind_the_detector(self):
        for state in ("compile_error","timeout","incomplete","test_roster_changed"):
            with self.subTest(state=state):
                f = Fixture(self.root,"M01")
                f.original(a.TARGETS[-1])["state"] = state
                self.assert_score(f,1)
        f = Fixture(self.root,"M01")
        f.original(a.TARGETS[-1]).update(results={},summary=[["ok",0,0,0,0,0]])
        self.assert_score(f,1)

    def test_receipts_and_restoration_are_required(self):
        for where, key in (("M01.json","restored_tree_verified"), ("M01.json","restored_sha256"),
                           ("M01.json","after_test_sha256"), ("M01.json","test_sha256_restored"),
                           ("historical/M01/stage.json","readback_sha256")):
            with self.subTest(key=key):
                f = Fixture(self.root,"M01")
                del f.doc(where)[key]
                self.assert_score(f,1)
        for name in ("M01.txt","historical/M01/seed-182.raw.json"):
            f = Fixture(self.root,"M01")
            f.bytes[name] = b""
            self.assert_score(f,1)
        f = Fixture(self.root,"M01")
        f.original("seed-57")["matrix"]["sha256"] = "0"*64
        self.assert_score(f,1)

    def test_m05_requires_distinct_historical_and_early_results(self):
        self.assert_score(Fixture(self.root,"M05"),0)
        f = Fixture(self.root,"M05")
        legacy = f.doc("M05.json")["legacy_mutation"]
        legacy.update(outcome=a.RED,exit=101,named_result="FAILED",panic_at_expected_assertion=True,
                      matched_excerpt=a.M5_OLD_WITNESS)
        f.doc("M05/upstream.json")["mutant"] = a.RED
        self.assert_score(f,0)
        legacy["matched_excerpt"] = "different assertion"
        self.assert_score(f,1,"unknown M05 second-successor assertion")
        for key in ("legacy_mutation","mutation","legacy_restored_control"):
            with self.subTest(key=key):
                f = Fixture(self.root,"M05")
                f.doc("M05.json")[key]["outcome"] = "other_failure" if key != "mutation" else "green"
                self.assert_score(f,1)
        f = Fixture(self.root,"M05")
        f.doc("M05/early.json")["ledger_readback"]["mutant"]["matching_entries"] = 1
        self.assert_score(f,1)
        f = Fixture(self.root,"M05")
        r = f.original(a.RAFT)
        name = next(iter(r["results"]))
        r["results"][name] = "FAILED"
        r.update(state="tests_failed", harness_status="tests_failed",exit=101,other_failed_tests=[name],panic_lines={name:0})
        r["summary"][0][:3] = ["FAILED",len(r["results"])-1,1]
        f.original("stage")["original_targets"][a.RAFT] = "tests_failed"
        self.assert_score(f,1,"designated historical detector")

    def test_tonights_new_named_test_and_full_v1_seed_count(self):
        f = Fixture(self.root,"M01")
        name = "g6_reclaim_selection_reflects_the_disk_state_in_v2"
        clean = f.doc("historical/clean-64/"+a.MATRIX+".json")
        clean["results"][name] = "ok"
        clean["summary"][0][1] += 1
        r = f.original(a.MATRIX)
        r["results"][name] = "FAILED"
        r["summary"][0][2] += 1
        r["other_failed_tests"].append(name)
        item = self.assert_score(f,0)
        self.assertIn(a.MATRIX+"::"+name,item["additional_failures"])
        for key,value in (("seeds",1),("profile","v2")):
            with self.subTest(key=key):
                f = Fixture(self.root,"M01")
                f.change_raw(lambda d:d.update({key:value}))
                self.assert_score(f,1)

    def test_partial_and_prepare_are_nonzero(self):
        f = Fixture(self.root,"M01")
        f.summary["status"] = "initializing"
        self.assert_score(f,1,"campaign incomplete")
        f.summary["mode"] = "prepare"
        self.assertEqual(f.score()["exit_code"],1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("full02",type=Path)
    Checks.root = parser.parse_args().full02.resolve()
    result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(Checks))
    sys.exit(0 if result.wasSuccessful() else 1)
