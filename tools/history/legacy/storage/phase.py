"""Run one fixed storage assertion in one foreground Python process."""
import argparse
import json
from pathlib import Path
import sys

from checks import CHECKS

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from fixtures.materialize import git_blob


class Rejected(AssertionError):
    pass


class Case:
    def verify(self, assertion, actual, expected, **metrics):
        self.result = dict(assertion=assertion, actual=actual, expected=expected, metrics=metrics)
        if actual != expected:
            raise Rejected(assertion)


def observe(repo, key, phase, dataset):
    record = json.loads((ROOT / "evidence/storage" / (key + ".json")).read_bytes())
    c = Case()
    c.key, c.red, c.data = key, phase == "negative", dataset.get(key)
    for attr, field in (("src", "source"), ("test", "original_test"), ("base_src", "baseline_source")):
        setattr(c, attr, git_blob(repo, record[field]).decode())
    try:
        CHECKS[key](c)
        code = 0
    except Rejected:
        code = 1
    print(json.dumps({**c.result, "exit":code}, ensure_ascii=False, sort_keys=True))
    return code


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--repo", type=Path, required=True)
    p.add_argument("--data", type=Path, required=True)
    p.add_argument("--case", choices=sorted(CHECKS), required=True)
    p.add_argument("--phase", choices=["clean","negative","restored"], required=True)
    a = p.parse_args()
    raise SystemExit(observe(a.repo, a.case, a.phase, json.loads(a.data.read_bytes())))
