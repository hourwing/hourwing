"""Helpers shared by offline probes. The phase worker has no process or network access."""
import ast
import csv
import hashlib
import io
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import statistics
import struct
import types
import unittest
import zipfile

HERE = Path(__file__).resolve().parent
INPUT = HERE / "inputs"
B = "engine/bench/"
P = B + "promql/"
O = "bench/scale-oracle/"
CPU = B + "stage1-replay/churn-macos/"
COLD = "tools/powerloss/cold_replay.py"
G2 = B + "g2_acceptance.py"
GT = B + "test-g2-acceptance.py"
N = types.SimpleNamespace

def sha(data):
    return hashlib.sha256(data).hexdigest()

def canonical(obj):
    return (json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode()

def require(ok, msg):
    if not ok:
        raise ValueError(msg)

def change(text, before, after):
    if text.count(before) != 1:
        raise ValueError("mutation anchor must be unique")
    return text.replace(before, after)

def defs(text, names, env=None):
    """Execute only named original definitions. Entry points and unrelated imports are omitted."""
    tree = ast.parse(text)
    wanted = set(names.split())
    nodes, found = [], set()
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            ids = {node.name}
        elif isinstance(node, ast.Assign):
            ids = {t.id for t in ast.walk(node.targets[0]) if isinstance(t, ast.Name)}
        else:
            continue
        if ids & wanted:
            nodes.append(node)
            found.update(ids)
    require(not (wanted-found), "unresolved selected definitions: " + str(wanted-found))
    ns = dict(__name__="historical", hashlib=hashlib, io=io, json=json, re=re, os=os, math=math, csv=csv,
              Path=Path, PurePosixPath=PurePosixPath, statistics=statistics, struct=struct, unittest=unittest)
    ns.update(env or {})
    module = types.ModuleType("historical")
    module.__dict__.update(ns)
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "<pinned definitions>", "exec"), module.__dict__)
    return module

def original_module(text):
    ns = {"__name__": "historical", "__file__": "<pinned module>"}
    exec(compile(text, "<pinned module>", "exec"), ns)
    return N(**ns)

def function(text, name):
    """Isolate a Rust function by its closing brace at declaration indentation."""
    start = re.search(r"(?m)^([ \t]*)(?:(?:pub(?:\([^)]*\))?|async)\s+)*fn "+re.escape(name)+r"(?:<|\()", text)
    require(start is not None, "missing historical function " + name)
    end = re.search(r"(?m)^"+start.group(1)+r"\}\s*$", text[start.end():])
    require(end is not None, "missing end of function " + name)
    return text[start.start():start.end()+end.end()]

def inorder(text, *parts):
    at = 0
    for part in parts:
        at = text.index(part, at) + len(part)

def rejected(call, text, error=ValueError):
    try:
        call()
    except error as exc:
        if text not in str(exc):
            raise RuntimeError("unexpected rejection reason") from exc
        return True
    return False

class Failure(AssertionError):
    def __init__(self, key, expected, actual):
        self.detail = {"assertion": key, "expected": expected, "actual": actual}
        super().__init__(key)

class Context:
    def __init__(self, case, variant, work, catalog):
        self.case, self.variant, self.work = case, variant, work
        self.spec = catalog["cases"][case]
        self.files = catalog["files"]
        self.inputs, self.metrics, self.checks = {}, {}, {}
        self.overlay = []
        self.unit_methods = []
        self.z = zipfile.ZipFile(INPUT / "sources.zip")
        self.source(self.spec["source"])
        self.source(self.spec["test"])
    def close(self):
        self.z.close()
    def source(self, key):
        meta = self.files[key]
        data = self.z.read(meta["sha256"])
        require(sha(data) == meta["sha256"], "original source digest differs")
        self.inputs[key] = meta["sha256"]
        return data.decode()
    def get(self, path, rev=None):
        return self.source((rev or self.spec["rev"])+":"+path)
    def main(self, parent=False):
        key = self.spec["source"]
        if parent:
            rev, path = key.split(":",1)
            key = rev + "^:" + path
        return self.source(key)
    def test(self):
        return self.source(self.spec["test"])
    def data(self, path):
        p = INPUT / path
        raw = p.read_bytes()
        self.inputs["inputs/" + Path(path).as_posix()] = sha(raw)
        return raw
    def edit(self, text, before, after):
        edited = change(text,before,after)
        self.overlay.append({"before_sha256":sha(text.encode()),"after_sha256":sha(edited.encode())})
        return edited
    def rollback(self):
        after, before = self.main(), self.main(parent=True)
        self.overlay.append({"before_sha256":sha(after.encode()),"after_sha256":sha(before.encode())})
        return before
    def eq(self, key, actual, expected):
        self.checks[key] = actual
        if actual != expected or type(actual) is not type(expected):
            raise Failure(key, expected, actual)
    def unit(self, suite, *names):
        for name in names:
            getattr(suite,name)()
            self.unit_methods.append(type(suite).__name__+"."+name)

